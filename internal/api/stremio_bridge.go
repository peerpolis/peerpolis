package api

import (
	"context"
	"crypto/rand"
	"crypto/sha256"
	"crypto/subtle"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"net/http"
	"net/url"
	"path/filepath"
	"regexp"
	"strconv"
	"strings"

	"github.com/peerpolis/peerpolis/internal/search"
	"github.com/peerpolis/peerpolis/internal/storage"
	pbv1 "github.com/peerpolis/peerpolis/pkg/protocol/v1"
)

const (
	stremioAddonID      = "org.peerpolis.local"
	stremioAddonVersion = "1.0.0"
	stremioAddonName    = "PeerPolis Local Groups"
	stremioDefaultLimit = 50
	stremioMaxLimit     = 200
)

var (
	// ErrStremioNonLoopbackForbidden is returned if callers attempt to mount the Stremio bridge
	// on a non-loopback HTTP server.
	ErrStremioNonLoopbackForbidden = errors.New("stremio bridge: non-loopback listener is forbidden")

	seriesEpisodePattern = regexp.MustCompile(`(?i)\b(?:s(\d{1,2})e(\d{1,3})|(\d{1,2})x(\d{1,3}))\b`)
	imdbIDPattern        = regexp.MustCompile(`^tt\d{5,}(?::(\d+):(\d+))?$`)
)

// StremioCatalogProvider supplies read-only access to the local peer's joined-group FTS5
// media catalog (strictly local SQLite — never leaking private queries to external networks).
type StremioCatalogProvider interface {
	ListMediaFiles(ctx context.Context, mimePrefixes []string, limit, offset int) ([]storage.FileSearchRecord, error)
	SearchLocalFiles(ctx context.Context, matchExpr string, mimeTypePrefix string, limit, offset int) ([]storage.FileSearchRecord, error)
	GetCatalogFile(ctx context.Context, groupID string, piecesRoot []byte) (*storage.FileSearchRecord, error)
	ListByPiecesRoot(ctx context.Context, piecesRoot []byte) ([]storage.FileSearchRecord, error)
}

// RepositoryStremioCatalog adapts storage.Repository to StremioCatalogProvider.
type RepositoryStremioCatalog struct {
	repo *storage.Repository
}

// NewRepositoryStremioCatalog creates a local-only StremioCatalogProvider backed by repo.
func NewRepositoryStremioCatalog(repo *storage.Repository) *RepositoryStremioCatalog {
	return &RepositoryStremioCatalog{repo: repo}
}

func (c *RepositoryStremioCatalog) ListMediaFiles(ctx context.Context, mimePrefixes []string, limit, offset int) ([]storage.FileSearchRecord, error) {
	if c == nil || c.repo == nil {
		return nil, nil
	}
	return c.repo.ListCatalogMediaFiles(ctx, nil, mimePrefixes, limit, offset)
}

func (c *RepositoryStremioCatalog) SearchLocalFiles(ctx context.Context, matchExpr string, mimeTypePrefix string, limit, offset int) ([]storage.FileSearchRecord, error) {
	if c == nil || c.repo == nil {
		return nil, nil
	}
	return c.repo.SearchFilesFTS(ctx, matchExpr, nil, mimeTypePrefix, limit, offset)
}

func (c *RepositoryStremioCatalog) GetCatalogFile(ctx context.Context, groupID string, piecesRoot []byte) (*storage.FileSearchRecord, error) {
	if c == nil || c.repo == nil {
		return nil, storage.ErrNotFound
	}
	rec, err := c.repo.GetCatalogFileByPiecesRoot(ctx, groupID, piecesRoot)
	if err != nil {
		return nil, err
	}
	groupName := groupID
	if g, gerr := c.repo.GetGroup(ctx, groupID); gerr == nil && g != nil && g.Name != "" {
		groupName = g.Name
	}
	return &storage.FileSearchRecord{
		GroupID:         rec.GroupID,
		GroupName:       groupName,
		ManifestID:      rec.ManifestID,
		OwnerUserID:     rec.OwnerUserID,
		InfoHashV2:      rec.InfoHashV2,
		InfoHashV1:      rec.InfoHashV1,
		SwarmVisibility: rec.SwarmVisibility,
		PiecesRoot:      rec.PiecesRoot,
		RelativePath:    rec.RelativePath,
		FileName:        rec.FileName,
		SizeBytes:       rec.SizeBytes,
		MimeType:        rec.MimeType,
		Tags:            rec.Tags,
		CreatedAt:       rec.CreatedAt,
	}, nil
}

func (c *RepositoryStremioCatalog) ListByPiecesRoot(ctx context.Context, piecesRoot []byte) ([]storage.FileSearchRecord, error) {
	if c == nil || c.repo == nil {
		return nil, nil
	}
	return c.repo.ListCatalogFilesByPiecesRoot(ctx, piecesRoot)
}

// StremioBridgeConfig configures the opt-in loopback-only Stremio Addon Protocol v3 HTTP bridge.
type StremioBridgeConfig struct {
	Enabled bool
	Token   string
	BaseURL string // Loopback base URL, e.g. http://127.0.0.1:17420
	Logger  *slog.Logger
}

// GenerateStremioToken creates a cryptographically random 32-byte lowercase hex token (256 bits).
func GenerateStremioToken() (string, error) {
	buf := make([]byte, 32)
	if _, err := rand.Read(buf); err != nil {
		return "", fmt.Errorf("generate stremio token: %w", err)
	}
	return hex.EncodeToString(buf), nil
}

// StremioBridge exposes local joined-group media catalogs as a token-authenticated Stremio v3 addon
// strictly on peerpolisd's loopback HTTP listener.
type StremioBridge struct {
	enabled bool
	token   string
	baseURL string
	catalog StremioCatalogProvider
	logger  *slog.Logger
}

// NewStremioBridge initializes an opt-in StremioBridge. If Enabled is true and Token is empty,
// a 256-bit cryptographically random token is generated automatically.
func NewStremioBridge(catalog StremioCatalogProvider, cfg StremioBridgeConfig) (*StremioBridge, error) {
	logger := cfg.Logger
	if logger == nil {
		logger = slog.Default()
	}
	if !cfg.Enabled {
		return &StremioBridge{
			enabled: false,
			catalog: catalog,
			logger:  logger,
		}, nil
	}
	if catalog == nil {
		return nil, errors.New("new stremio bridge: catalog provider is required when enabled")
	}

	token := strings.TrimSpace(cfg.Token)
	if token == "" {
		var err error
		token, err = GenerateStremioToken()
		if err != nil {
			return nil, err
		}
	}
	if strings.ContainsAny(token, "/\\ \t\r\n") || strings.Contains(token, "..") {
		return nil, errors.New("new stremio bridge: token must not contain path separators, whitespace, or '..'")
	}

	return &StremioBridge{
		enabled: true,
		token:   token,
		baseURL: strings.TrimRight(strings.TrimSpace(cfg.BaseURL), "/"),
		catalog: catalog,
		logger:  logger,
	}, nil
}

// Enabled reports whether the Stremio bridge is active.
func (b *StremioBridge) Enabled() bool {
	return b != nil && b.enabled
}

// SetBaseURL updates the bound loopback HTTP base URL (e.g. after ephemeral port binding).
func (b *StremioBridge) SetBaseURL(baseURL string) {
	if b == nil {
		return
	}
	b.baseURL = strings.TrimRight(strings.TrimSpace(baseURL), "/")
}

// AddonBaseURL returns http://127.0.0.1:<port>/stremio/<token> when enabled, or empty when disabled.
func (b *StremioBridge) AddonBaseURL() string {
	if !b.Enabled() || b.baseURL == "" || b.token == "" {
		return ""
	}
	return fmt.Sprintf("%s/stremio/%s", b.baseURL, b.token)
}

// ManifestURL returns http://127.0.0.1:<port>/stremio/<token>/manifest.json when enabled, or empty.
func (b *StremioBridge) ManifestURL() string {
	base := b.AddonBaseURL()
	if base == "" {
		return ""
	}
	return base + "/manifest.json"
}

// Stremio Addon Protocol v3 JSON structures.

type stremioManifest struct {
	ID          string               `json:"id"`
	Version     string               `json:"version"`
	Name        string               `json:"name"`
	Description string               `json:"description"`
	Resources   []string             `json:"resources"`
	Types       []string             `json:"types"`
	IDPrefixes  []string             `json:"idPrefixes"`
	Catalogs    []stremioCatalogSpec `json:"catalogs"`
}

type stremioCatalogSpec struct {
	Type  string               `json:"type"`
	ID    string               `json:"id"`
	Name  string               `json:"name"`
	Extra []stremioCatalogFlag `json:"extra,omitempty"`
}

type stremioCatalogFlag struct {
	Name       string `json:"name"`
	IsRequired bool   `json:"isRequired"`
}

type stremioCatalogResponse struct {
	Metas []stremioMetaPreview `json:"metas"`
}

type stremioMetaPreview struct {
	ID          string `json:"id"`
	Type        string `json:"type"`
	Name        string `json:"name"`
	Description string `json:"description,omitempty"`
}

type stremioStreamResponse struct {
	Streams []stremioStream `json:"streams"`
}

type stremioStream struct {
	Name          string                `json:"name"`
	Title         string                `json:"title"`
	URL           string                `json:"url"`
	BehaviorHints *stremioBehaviorHints `json:"behaviorHints,omitempty"`
}

type stremioBehaviorHints struct {
	NotWebReady bool   `json:"notWebReady"`
	Filename    string `json:"filename,omitempty"`
	VideoSize   uint64 `json:"videoSize,omitempty"`
}

// ServeHTTP handles all /stremio/... routes strictly on the loopback HTTP listener.
func (b *StremioBridge) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	if !b.Enabled() {
		http.NotFound(w, r)
		return
	}

	applyStremioLoopbackCORS(w)
	if r.Method == http.MethodOptions {
		w.WriteHeader(http.StatusNoContent)
		return
	}
	if r.Method != http.MethodGet && r.Method != http.MethodHead {
		w.Header().Set("Allow", "GET, HEAD, OPTIONS")
		http.Error(w, "method not allowed", http.StatusMethodNotAllowed)
		return
	}

	// Reject raw or encoded path traversal / control characters before route splitting.
	rawPath := r.URL.EscapedPath()
	if hasPathTraversal(rawPath) || hasPathTraversal(r.URL.Path) {
		http.Error(w, "invalid path", http.StatusBadRequest)
		return
	}

	trimmed := strings.TrimPrefix(r.URL.Path, "/stremio/")
	if trimmed == "" || trimmed == r.URL.Path {
		http.Error(w, "unauthorized: missing token", http.StatusUnauthorized)
		return
	}

	// Split /stremio/<token>/<route...>
	slashIdx := strings.IndexByte(trimmed, '/')
	if slashIdx <= 0 {
		// e.g. /stremio/manifest.json (missing token) or /stremio/<token>
		if trimmed == "manifest.json" {
			http.Error(w, "unauthorized: missing token", http.StatusUnauthorized)
			return
		}
		if subtle.ConstantTimeCompare([]byte(trimmed), []byte(b.token)) != 1 {
			http.Error(w, "forbidden: invalid token", http.StatusForbidden)
			return
		}
		http.NotFound(w, r)
		return
	}

	candidateToken := trimmed[:slashIdx]
	rest := trimmed[slashIdx+1:]

	// Missing token when caller accesses /stremio/catalog/... or /stremio/stream/... directly.
	if candidateToken == "catalog" || candidateToken == "stream" || candidateToken == "manifest.json" {
		http.Error(w, "unauthorized: missing token", http.StatusUnauthorized)
		return
	}
	if subtle.ConstantTimeCompare([]byte(candidateToken), []byte(b.token)) != 1 {
		http.Error(w, "forbidden: invalid token", http.StatusForbidden)
		return
	}

	if rest == "manifest.json" {
		b.handleManifest(w, r)
		return
	}
	if strings.HasPrefix(rest, "catalog/") {
		b.handleCatalog(w, r, strings.TrimPrefix(rest, "catalog/"))
		return
	}
	if strings.HasPrefix(rest, "stream/") {
		b.handleStream(w, r, strings.TrimPrefix(rest, "stream/"))
		return
	}

	http.NotFound(w, r)
}

func (b *StremioBridge) handleManifest(w http.ResponseWriter, r *http.Request) {
	manifest := stremioManifest{
		ID:          stremioAddonID,
		Version:     stremioAddonVersion,
		Name:        stremioAddonName,
		Description: "Private and collective P2P media catalogs served locally by peerpolisd",
		Resources:   []string{"catalog", "stream"},
		Types:       []string{"movie", "series", "other"},
		IDPrefixes:  []string{"pp:", "tt"},
		Catalogs: []stremioCatalogSpec{
			{
				Type: "movie",
				ID:   "peerpolis-movies",
				Name: "PeerPolis Movies",
				Extra: []stremioCatalogFlag{
					{Name: "search", IsRequired: false},
					{Name: "skip", IsRequired: false},
				},
			},
			{
				Type: "series",
				ID:   "peerpolis-series",
				Name: "PeerPolis Series",
				Extra: []stremioCatalogFlag{
					{Name: "search", IsRequired: false},
					{Name: "skip", IsRequired: false},
				},
			},
			{
				Type: "other",
				ID:   "peerpolis-media",
				Name: "PeerPolis Media & Audio",
				Extra: []stremioCatalogFlag{
					{Name: "search", IsRequired: false},
					{Name: "skip", IsRequired: false},
				},
			},
		},
	}
	writeStremioJSON(w, r, manifest)
}

func (b *StremioBridge) handleCatalog(w http.ResponseWriter, r *http.Request, subPath string) {
	if !strings.HasSuffix(subPath, ".json") {
		http.NotFound(w, r)
		return
	}
	noExt := strings.TrimSuffix(subPath, ".json")
	parts := strings.Split(noExt, "/")
	if len(parts) < 2 || len(parts) > 3 {
		http.Error(w, "invalid catalog path", http.StatusBadRequest)
		return
	}

	mediaType := strings.ToLower(strings.TrimSpace(parts[0]))
	catalogID := strings.TrimSpace(parts[1])
	if !isSupportedStremioType(mediaType) || catalogID == "" {
		http.Error(w, "unsupported catalog type or id", http.StatusBadRequest)
		return
	}

	var (
		searchQuery string
		skip        int
	)
	if len(parts) == 3 {
		extra, err := parseStremioExtra(parts[2])
		if err != nil {
			http.Error(w, "invalid catalog extra parameters", http.StatusBadRequest)
			return
		}
		searchQuery = strings.TrimSpace(extra["search"])
		if skipStr := strings.TrimSpace(extra["skip"]); skipStr != "" {
			if n, perr := strconv.Atoi(skipStr); perr == nil && n > 0 {
				skip = n
			}
		}
	}

	var (
		records []storage.FileSearchRecord
		err     error
	)
	if searchQuery != "" {
		matchExpr := search.BuildFTS5MatchQuery(searchQuery)
		if matchExpr != "" {
			mimeFilter := ""
			if mediaType == "movie" || mediaType == "series" {
				mimeFilter = "video/"
			}
			records, err = b.catalog.SearchLocalFiles(r.Context(), matchExpr, mimeFilter, stremioMaxLimit, 0)
		}
	} else {
		mimePrefixes := []string{"video/", "audio/"}
		if mediaType == "movie" || mediaType == "series" {
			mimePrefixes = []string{"video/"}
		}
		records, err = b.catalog.ListMediaFiles(r.Context(), mimePrefixes, stremioMaxLimit, 0)
	}
	if err != nil {
		b.logger.Warn("stremio catalog query failed", "type", mediaType, "id", catalogID, "err", err)
		http.Error(w, "catalog query failed", http.StatusInternalServerError)
		return
	}

	metas := make([]stremioMetaPreview, 0, len(records))
	seen := make(map[string]struct{}, len(records))
	for _, rec := range records {
		if !isMediaRecord(rec) {
			continue
		}
		if !matchesStremioCatalogType(rec, mediaType) {
			continue
		}
		if len(rec.PiecesRoot) != sha256.Size {
			continue
		}
		id := BuildStremioItemID(rec.GroupID, hex.EncodeToString(rec.PiecesRoot))
		if _, dup := seen[id]; dup {
			continue
		}
		seen[id] = struct{}{}
		metas = append(metas, stremioMetaPreview{
			ID:          id,
			Type:        mediaType,
			Name:        displayTitleForRecord(rec),
			Description: fmt.Sprintf("%s | Group: %s | %s | %s", formatBytesHuman(rec.SizeBytes), rec.GroupName, rec.MimeType, rec.SwarmVisibility.String()),
		})
	}

	if skip > 0 {
		if skip >= len(metas) {
			metas = []stremioMetaPreview{}
		} else {
			metas = metas[skip:]
		}
	}
	if len(metas) > stremioDefaultLimit {
		metas = metas[:stremioDefaultLimit]
	}

	writeStremioJSON(w, r, stremioCatalogResponse{Metas: metas})
}

func (b *StremioBridge) handleStream(w http.ResponseWriter, r *http.Request, subPath string) {
	if !strings.HasSuffix(subPath, ".json") {
		http.NotFound(w, r)
		return
	}
	noExt := strings.TrimSuffix(subPath, ".json")
	slashIdx := strings.IndexByte(noExt, '/')
	if slashIdx <= 0 || slashIdx >= len(noExt)-1 {
		http.Error(w, "invalid stream path", http.StatusBadRequest)
		return
	}

	mediaType := strings.ToLower(strings.TrimSpace(noExt[:slashIdx]))
	rawID := noExt[slashIdx+1:]
	if !isSupportedStremioType(mediaType) || rawID == "" || strings.Contains(rawID, "/") {
		http.Error(w, "invalid stream type or id", http.StatusBadRequest)
		return
	}

	decodedID, err := url.PathUnescape(rawID)
	if err != nil || hasPathTraversal(decodedID) {
		http.Error(w, "invalid stream id", http.StatusBadRequest)
		return
	}

	records, err := b.resolveStreamRecords(r.Context(), mediaType, decodedID)
	if err != nil {
		b.logger.Warn("stremio stream resolve failed", "type", mediaType, "id", decodedID, "err", err)
		http.Error(w, "stream lookup failed", http.StatusInternalServerError)
		return
	}

	baseURL := b.baseURL
	if baseURL == "" && r.Host != "" {
		baseURL = "http://" + r.Host
	}

	streams := make([]stremioStream, 0, len(records))
	seen := make(map[string]struct{}, len(records))
	for _, rec := range records {
		if !isMediaRecord(rec) || len(rec.PiecesRoot) != sha256.Size {
			continue
		}
		piecesHex := hex.EncodeToString(rec.PiecesRoot)
		streamURL := BuildStreamURL(baseURL, rec.GroupID, piecesHex)
		if streamURL == "" {
			continue
		}
		if _, dup := seen[streamURL]; dup {
			continue
		}
		seen[streamURL] = struct{}{}

		groupLabel := rec.GroupName
		if groupLabel == "" {
			groupLabel = rec.GroupID
		}
		visTag := shortVisibilityTag(rec.SwarmVisibility)
		streams = append(streams, stremioStream{
			Name: fmt.Sprintf("PeerPolis [%s | %s]", groupLabel, visTag),
			Title: fmt.Sprintf("%s\n%s • Group: %s • %s",
				rec.FileName,
				formatBytesHuman(rec.SizeBytes),
				groupLabel,
				rec.SwarmVisibility.String(),
			),
			URL: streamURL,
			BehaviorHints: &stremioBehaviorHints{
				NotWebReady: false,
				Filename:    rec.FileName,
				VideoSize:   rec.SizeBytes,
			},
		})
	}

	writeStremioJSON(w, r, stremioStreamResponse{Streams: streams})
}

func (b *StremioBridge) resolveStreamRecords(ctx context.Context, mediaType, id string) ([]storage.FileSearchRecord, error) {
	// 1. Canonical PeerPolis Stremio ID: pp:<group_id>:<pieces_root_hex>
	if strings.HasPrefix(id, "pp:") {
		parts := strings.Split(id, ":")
		if len(parts) != 3 || parts[1] == "" || len(parts[2]) != sha256.Size*2 {
			return nil, nil
		}
		rootBytes, err := hex.DecodeString(strings.ToLower(parts[2]))
		if err != nil || len(rootBytes) != sha256.Size {
			return nil, nil
		}
		rec, err := b.catalog.GetCatalogFile(ctx, parts[1], rootBytes)
		if errors.Is(err, storage.ErrNotFound) {
			return nil, nil
		}
		if err != nil {
			return nil, err
		}
		return []storage.FileSearchRecord{*rec}, nil
	}

	// 2. Raw 64-character hex pieces_root across joined groups.
	trimmed := strings.TrimSpace(id)
	if len(trimmed) == sha256.Size*2 {
		if rootBytes, err := hex.DecodeString(strings.ToLower(trimmed)); err == nil && len(rootBytes) == sha256.Size {
			return b.catalog.ListByPiecesRoot(ctx, rootBytes)
		}
	}

	// 3. IMDb ID (tt1234567 or tt1234567:season:episode) or title/query tokens via local FTS5.
	var (
		queryText   = trimmed
		wantSeason  int
		wantEpisode int
	)
	if m := imdbIDPattern.FindStringSubmatch(trimmed); m != nil {
		baseIMDb := strings.SplitN(trimmed, ":", 2)[0]
		queryText = baseIMDb
		if m[1] != "" && m[2] != "" {
			wantSeason, _ = strconv.Atoi(m[1])
			wantEpisode, _ = strconv.Atoi(m[2])
		}
	}

	matchExpr := search.BuildFTS5MatchQuery(queryText)
	if matchExpr == "" {
		return nil, nil
	}
	mimeFilter := ""
	if mediaType == "movie" || mediaType == "series" {
		mimeFilter = "video/"
	}
	recs, err := b.catalog.SearchLocalFiles(ctx, matchExpr, mimeFilter, stremioDefaultLimit, 0)
	if err != nil {
		return nil, err
	}
	if wantSeason > 0 && wantEpisode > 0 {
		var filtered []storage.FileSearchRecord
		for _, rec := range recs {
			if matchesSeasonEpisode(rec, wantSeason, wantEpisode) {
				filtered = append(filtered, rec)
			}
		}
		return filtered, nil
	}
	return recs, nil
}

// BuildStremioItemID returns the deterministic canonical Stremio item ID pp:<group_id>:<pieces_root_hex>.
func BuildStremioItemID(groupID, piecesRootHex string) string {
	return "pp:" + groupID + ":" + strings.ToLower(piecesRootHex)
}

func applyStremioLoopbackCORS(w http.ResponseWriter) {
	w.Header().Set("Access-Control-Allow-Origin", "*")
	w.Header().Set("Access-Control-Allow-Methods", "GET, HEAD, OPTIONS")
	w.Header().Set("Access-Control-Allow-Headers", "Content-Type, Range")
	w.Header().Set("Cache-Control", "private, no-store")
	w.Header().Set("X-Content-Type-Options", "nosniff")
}

func writeStremioJSON(w http.ResponseWriter, r *http.Request, payload any) {
	raw, err := json.Marshal(payload)
	if err != nil {
		http.Error(w, "encode json failed", http.StatusInternalServerError)
		return
	}
	w.Header().Set("Content-Type", "application/json; charset=utf-8")
	w.WriteHeader(http.StatusOK)
	if r.Method == http.MethodHead {
		return
	}
	_, _ = w.Write(raw)
}

func hasPathTraversal(s string) bool {
	lower := strings.ToLower(s)
	return strings.Contains(lower, "..") ||
		strings.Contains(lower, "%2e%2e") ||
		strings.Contains(lower, "\\") ||
		strings.Contains(lower, "%5c") ||
		strings.ContainsRune(s, 0)
}

func isSupportedStremioType(t string) bool {
	return t == "movie" || t == "series" || t == "other"
}

func parseStremioExtra(raw string) (map[string]string, error) {
	out := make(map[string]string)
	for _, pair := range strings.Split(raw, "&") {
		if pair == "" {
			continue
		}
		k, v, ok := strings.Cut(pair, "=")
		if !ok || k == "" {
			return nil, errors.New("malformed extra parameter")
		}
		decodedVal, err := url.QueryUnescape(v)
		if err != nil {
			decodedVal, err = url.PathUnescape(v)
			if err != nil {
				return nil, err
			}
		}
		out[strings.ToLower(strings.TrimSpace(k))] = decodedVal
	}
	return out, nil
}

func isMediaRecord(rec storage.FileSearchRecord) bool {
	mime := strings.ToLower(strings.TrimSpace(rec.MimeType))
	if strings.HasPrefix(mime, "video/") || strings.HasPrefix(mime, "audio/") {
		return true
	}
	ext := strings.ToLower(filepath.Ext(rec.FileName))
	switch ext {
	case ".mp4", ".mkv", ".webm", ".avi", ".mov", ".m4v", ".ts", ".ogv",
		".flac", ".mp3", ".opus", ".ogg", ".m4a", ".wav", ".aac":
		return true
	default:
		return false
	}
}

func isVideoRecord(rec storage.FileSearchRecord) bool {
	mime := strings.ToLower(strings.TrimSpace(rec.MimeType))
	if strings.HasPrefix(mime, "video/") {
		return true
	}
	ext := strings.ToLower(filepath.Ext(rec.FileName))
	switch ext {
	case ".mp4", ".mkv", ".webm", ".avi", ".mov", ".m4v", ".ts", ".ogv":
		return true
	default:
		return false
	}
}

func matchesStremioCatalogType(rec storage.FileSearchRecord, mediaType string) bool {
	if mediaType == "other" {
		return isMediaRecord(rec)
	}
	if !isVideoRecord(rec) {
		return false
	}
	isSeries := isSeriesRecord(rec)
	if mediaType == "series" {
		return isSeries
	}
	// mediaType == "movie": include non-series video items.
	return !isSeries
}

func isSeriesRecord(rec storage.FileSearchRecord) bool {
	if strings.EqualFold(rec.Tags["type"], "series") || rec.Tags["episode"] != "" {
		return true
	}
	return seriesEpisodePattern.MatchString(rec.RelativePath) || seriesEpisodePattern.MatchString(rec.FileName)
}

func matchesSeasonEpisode(rec storage.FileSearchRecord, season, episode int) bool {
	if sTag, ok := rec.Tags["season"]; ok {
		if eTag, ok2 := rec.Tags["episode"]; ok2 {
			sNum, _ := strconv.Atoi(strings.TrimSpace(sTag))
			eNum, _ := strconv.Atoi(strings.TrimSpace(eTag))
			if sNum == season && eNum == episode {
				return true
			}
		}
	}
	for _, candidate := range []string{rec.FileName, rec.RelativePath} {
		m := seriesEpisodePattern.FindStringSubmatch(candidate)
		if m == nil {
			continue
		}
		var sStr, eStr string
		if m[1] != "" {
			sStr, eStr = m[1], m[2]
		} else {
			sStr, eStr = m[3], m[4]
		}
		sNum, _ := strconv.Atoi(sStr)
		eNum, _ := strconv.Atoi(eStr)
		if sNum == season && eNum == episode {
			return true
		}
	}
	return false
}

func displayTitleForRecord(rec storage.FileSearchRecord) string {
	if t := strings.TrimSpace(rec.Tags["title"]); t != "" {
		if artist := strings.TrimSpace(rec.Tags["artist"]); artist != "" {
			return artist + " - " + t
		}
		return t
	}
	ext := filepath.Ext(rec.FileName)
	base := strings.TrimSuffix(rec.FileName, ext)
	if base != "" {
		return base
	}
	return rec.FileName
}

func shortVisibilityTag(v pbv1.SwarmVisibility) string {
	switch v {
	case pbv1.SwarmVisibility_SWARM_VISIBILITY_ISOLATED:
		return "ISOLATED"
	case pbv1.SwarmVisibility_SWARM_VISIBILITY_HYBRID_RECIPROCAL:
		return "HYBRID_RECIPROCAL"
	case pbv1.SwarmVisibility_SWARM_VISIBILITY_PUBLIC_OPEN:
		return "PUBLIC_OPEN"
	default:
		return "UNKNOWN"
	}
}

func formatBytesHuman(b uint64) string {
	const (
		kib = 1024
		mib = 1024 * kib
		gib = 1024 * mib
	)
	switch {
	case b >= gib:
		return fmt.Sprintf("%.2f GiB", float64(b)/float64(gib))
	case b >= mib:
		return fmt.Sprintf("%.2f MiB", float64(b)/float64(mib))
	case b >= kib:
		return fmt.Sprintf("%.1f KiB", float64(b)/float64(kib))
	default:
		return fmt.Sprintf("%d B", b)
	}
}
