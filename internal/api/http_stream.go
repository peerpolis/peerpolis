package api

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net"
	"net/http"
	"net/url"
	"path/filepath"
	"strconv"
	"strings"
	"time"

	"github.com/peerpolis/peerpolis/internal/config"
	"github.com/peerpolis/peerpolis/internal/control"
	"github.com/peerpolis/peerpolis/internal/data"
	"github.com/peerpolis/peerpolis/internal/storage"
)

const (
	defaultHTTPShutdownTimeout = 5 * time.Second
)

// StreamOpener abstracts SwarmEngine.OpenStream for HTTP streaming and isolated unit testing.
type StreamOpener interface {
	OpenStream(ctx context.Context, groupID string, piecesRoot []byte) (io.ReadSeekCloser, data.FileMeta, error)
}

// ExternalStreamOpener abstracts SwarmEngine.OpenExternalStreamReader for strictly public
// external swarms served at /stream/external/{info_hash_hex}/{file_index}.
type ExternalStreamOpener interface {
	OpenExternalStreamReader(ctx context.Context, infoHashHex string, fileIndex int) (io.ReadSeekCloser, data.FileMeta, error)
}

// ArchiveStreamOpener abstracts the archive HTTP loopback proxy.
type ArchiveStreamOpener interface {
	OpenStreamReader(ctx context.Context, token string) (io.ReadSeekCloser, int64, string, error)
}

// YouTubeStreamOpener abstracts the YouTube Music loopback stream proxy (M20.3).
type YouTubeStreamOpener interface {
	OpenStreamReader(ctx context.Context, token string) (io.ReadSeekCloser, int64, string, error)
}

// HTTPStreamConfig configures the local HTTP/1.1 Range media streaming proxy.
type HTTPStreamConfig struct {
	ListenAddr         string
	AllowNonLoopback   bool
	AllowedCORSOrigins []string
	ShutdownTimeout    time.Duration
	Logger             *slog.Logger
}

// HTTPStreamServer exposes GET/HEAD /stream/{group_id}/{pieces_root_hex},
// GET/HEAD /stream/external/{info_hash_hex}/{file_index}, and the opt-in loopback-only
// Stremio Addon HTTP bridge (/stremio/<token>/...) with RFC 9110 Range seeking backed by
// SwarmEngine and http.ServeContent.
type HTTPStreamServer struct {
	opener           StreamOpener
	externalOpener   ExternalStreamOpener
	archiveOpener    ArchiveStreamOpener
	youtubeOpener    YouTubeStreamOpener
	stremioBridge    *StremioBridge
	allowNonLoopback bool
	server           *http.Server
	listener         net.Listener
	allowedOrigins   map[string]struct{}
	shutdownTimeout  time.Duration
	logger           *slog.Logger
}

// BuildStreamURL builds the canonical local HTTP streaming URL for (groupID, piecesRootHex).
func BuildStreamURL(baseURL, groupID, piecesRootHex string) string {
	base := strings.TrimRight(strings.TrimSpace(baseURL), "/")
	if base == "" || groupID == "" || piecesRootHex == "" {
		return ""
	}
	return fmt.Sprintf("%s/stream/%s/%s", base, url.PathEscape(groupID), piecesRootHex)
}

// BuildExternalStreamURL builds the canonical local HTTP streaming URL for an external public torrent file.
func BuildExternalStreamURL(baseURL, infoHashHex string, fileIndex int) string {
	base := strings.TrimRight(strings.TrimSpace(baseURL), "/")
	hash := strings.ToLower(strings.TrimSpace(infoHashHex))
	if base == "" || hash == "" || fileIndex < 0 {
		return ""
	}
	return fmt.Sprintf("%s/stream/external/%s/%d", base, hash, fileIndex)
}

// ValidateLoopbackAddr verifies that addr resolves strictly to a loopback host (127.0.0.1, ::1, or localhost).
func ValidateLoopbackAddr(addr string) error {
	host, _, err := net.SplitHostPort(addr)
	if err != nil {
		return fmt.Errorf("invalid listen address %q: %w", addr, err)
	}
	if host == "" {
		return fmt.Errorf("non-loopback wildcard listen address %q is forbidden by default", addr)
	}
	if strings.EqualFold(host, "localhost") {
		return nil
	}
	ip := net.ParseIP(host)
	if ip == nil || !ip.IsLoopback() {
		return fmt.Errorf("non-loopback listen address %q is forbidden (must bind to 127.0.0.1, ::1, or localhost)", addr)
	}
	return nil
}

// NewHTTPStreamServer validates loopback binding, binds the TCP listener, and initializes the
// local HTTP/1.1 Range streaming server.
func NewHTTPStreamServer(opener StreamOpener, cfg HTTPStreamConfig) (*HTTPStreamServer, error) {
	if opener == nil {
		return nil, errors.New("new http stream server: stream opener is required")
	}
	addr := strings.TrimSpace(cfg.ListenAddr)
	if addr == "" {
		addr = config.DefaultHTTPStreamAddr
	}
	if !cfg.AllowNonLoopback {
		if err := ValidateLoopbackAddr(addr); err != nil {
			return nil, fmt.Errorf("new http stream server: %w", err)
		}
	}

	lis, err := net.Listen("tcp", addr)
	if err != nil {
		return nil, fmt.Errorf("listen http stream %q: %w", addr, err)
	}

	shutdownTimeout := cfg.ShutdownTimeout
	if shutdownTimeout <= 0 {
		shutdownTimeout = defaultHTTPShutdownTimeout
	}
	logger := cfg.Logger
	if logger == nil {
		logger = slog.Default()
	}

	allowed := make(map[string]struct{}, len(cfg.AllowedCORSOrigins))
	for _, o := range cfg.AllowedCORSOrigins {
		if trimmed := strings.TrimSpace(o); trimmed != "" {
			allowed[trimmed] = struct{}{}
		}
	}

	extOpener, _ := opener.(ExternalStreamOpener)
	s := &HTTPStreamServer{
		opener:           opener,
		externalOpener:   extOpener,
		allowNonLoopback: cfg.AllowNonLoopback,
		listener:         lis,
		allowedOrigins:   allowed,
		shutdownTimeout:  shutdownTimeout,
		logger:           logger,
	}

	mux := http.NewServeMux()
	mux.HandleFunc("/stream/archive/", s.handleArchiveStream)
	mux.HandleFunc("/stream/youtube/", s.handleYouTubeStream)
	mux.HandleFunc("/stream/external/", s.handleExternalStream)
	mux.HandleFunc("/stream/", s.handleStream)
	mux.HandleFunc("/stremio/", s.handleStremio)

	s.server = &http.Server{
		Handler:           mux,
		ReadHeaderTimeout: 10 * time.Second,
	}
	return s, nil
}

// AttachArchiveStream wires the archive HTTP loopback proxy into this server.
func (s *HTTPStreamServer) AttachArchiveStream(opener ArchiveStreamOpener) {
	s.archiveOpener = opener
}

// AttachYouTubeStream wires the M20.3 YouTube Music HTTP loopback proxy into this server.
func (s *HTTPStreamServer) AttachYouTubeStream(opener YouTubeStreamOpener) {
	s.youtubeOpener = opener
}

// AttachStremioBridge mounts an opt-in StremioBridge onto this loopback HTTPStreamServer.
// Refuses attachment if AllowNonLoopback is enabled so private group catalogs can never be exposed off-host.
func (s *HTTPStreamServer) AttachStremioBridge(bridge *StremioBridge) error {
	if bridge == nil || !bridge.Enabled() {
		s.stremioBridge = nil
		return nil
	}
	if s.allowNonLoopback {
		return ErrStremioNonLoopbackForbidden
	}
	bridge.SetBaseURL(s.BaseURL())
	s.stremioBridge = bridge
	return nil
}

func (s *HTTPStreamServer) handleStremio(w http.ResponseWriter, r *http.Request) {
	if s.stremioBridge == nil || !s.stremioBridge.Enabled() {
		http.NotFound(w, r)
		return
	}
	s.stremioBridge.ServeHTTP(w, r)
}

// Addr returns the bound TCP address (useful when listening on 127.0.0.1:0 in tests).
func (s *HTTPStreamServer) Addr() string {
	return s.listener.Addr().String()
}

// BaseURL returns the http://<addr> base URL for constructing stream endpoints.
func (s *HTTPStreamServer) BaseURL() string {
	return "http://" + s.Addr()
}

// Serve serves HTTP streaming requests until ctx is canceled, then shuts down gracefully.
func (s *HTTPStreamServer) Serve(ctx context.Context) error {
	s.server.BaseContext = func(net.Listener) context.Context {
		return ctx
	}
	errCh := make(chan error, 1)
	go func() {
		if err := s.server.Serve(s.listener); err != nil && !errors.Is(err, http.ErrServerClosed) {
			errCh <- err
		}
		close(errCh)
	}()

	select {
	case <-ctx.Done():
		shutCtx, cancel := context.WithTimeout(context.Background(), s.shutdownTimeout)
		defer cancel()
		return s.Shutdown(shutCtx)
	case err := <-errCh:
		return err
	}
}

// Shutdown gracefully drains active HTTP streaming connections within ctx.
func (s *HTTPStreamServer) Shutdown(ctx context.Context) error {
	if s == nil || s.server == nil {
		return nil
	}
	return s.server.Shutdown(ctx)
}

func (s *HTTPStreamServer) handleStream(w http.ResponseWriter, r *http.Request) {
	s.applyCORSHeaders(w, r)

	if r.Method == http.MethodOptions {
		w.WriteHeader(http.StatusNoContent)
		return
	}
	if r.Method != http.MethodGet && r.Method != http.MethodHead {
		w.Header().Set("Allow", "GET, HEAD, OPTIONS")
		http.Error(w, "method not allowed", http.StatusMethodNotAllowed)
		return
	}

	// Expected path: /stream/{group_id}/{pieces_root_hex}
	trimmed := strings.TrimPrefix(r.URL.Path, "/stream/")
	parts := strings.Split(trimmed, "/")
	if len(parts) != 2 || parts[0] == "" || parts[1] == "" {
		http.Error(w, "invalid stream path: expected /stream/{group_id}/{pieces_root_hex}", http.StatusBadRequest)
		return
	}

	groupID := parts[0]
	piecesRootHex := strings.ToLower(strings.TrimSpace(parts[1]))
	if strings.Contains(groupID, "..") || len(piecesRootHex) != sha256.Size*2 {
		http.Error(w, "invalid group_id or 64-char hex pieces_root", http.StatusBadRequest)
		return
	}
	piecesRoot, err := hex.DecodeString(piecesRootHex)
	if err != nil || len(piecesRoot) != sha256.Size {
		http.Error(w, "invalid hex pieces_root", http.StatusBadRequest)
		return
	}

	reader, meta, err := s.opener.OpenStream(r.Context(), groupID, piecesRoot)
	if err != nil {
		switch {
		case errors.Is(err, context.Canceled):
			return
		case errors.Is(err, data.ErrInvalidPiecesRoot):
			http.Error(w, err.Error(), http.StatusBadRequest)
		case errors.Is(err, data.ErrUnauthorizedGroup):
			http.Error(w, "forbidden: not authorized for group", http.StatusForbidden)
		case errors.Is(err, data.ErrStreamNotFound):
			http.Error(w, "content not found in group catalog", http.StatusNotFound)
		default:
			s.logger.Warn("http stream open failed",
				"group_id", groupID,
				"pieces_root", piecesRootHex,
				"err", err,
			)
			http.Error(w, "failed to open stream", http.StatusBadGateway)
		}
		return
	}
	defer func() { _ = reader.Close() }()

	fileName := meta.FileName
	if fileName == "" {
		fileName = piecesRootHex
	}
	serveStreamContent(w, r, reader, fileName, meta.MimeType, meta.ModTime)
}

func (s *HTTPStreamServer) handleExternalStream(w http.ResponseWriter, r *http.Request) {
	s.applyCORSHeaders(w, r)

	if r.Method == http.MethodOptions {
		w.WriteHeader(http.StatusNoContent)
		return
	}
	if r.Method != http.MethodGet && r.Method != http.MethodHead {
		w.Header().Set("Allow", "GET, HEAD, OPTIONS")
		http.Error(w, "method not allowed", http.StatusMethodNotAllowed)
		return
	}
	if s.externalOpener == nil {
		http.Error(w, "external public streaming not configured", http.StatusNotImplemented)
		return
	}

	// Expected path: /stream/external/{info_hash_hex}/{file_index}
	trimmed := strings.TrimPrefix(r.URL.Path, "/stream/external/")
	parts := strings.Split(trimmed, "/")
	if len(parts) != 2 || parts[0] == "" || parts[1] == "" {
		http.Error(w, "invalid external stream path: expected /stream/external/{info_hash_hex}/{file_index}", http.StatusBadRequest)
		return
	}

	infoHashHex := strings.ToLower(strings.TrimSpace(parts[0]))
	if (len(infoHashHex) != 40 && len(infoHashHex) != 64) || strings.Contains(infoHashHex, "..") {
		http.Error(w, "invalid info_hash_hex (expected 40-char v1 or 64-char v2 hex)", http.StatusBadRequest)
		return
	}
	if _, err := hex.DecodeString(infoHashHex); err != nil {
		http.Error(w, "invalid hex info_hash_hex", http.StatusBadRequest)
		return
	}

	fileIndex, err := strconv.Atoi(parts[1])
	if err != nil || fileIndex < 0 || strconv.Itoa(fileIndex) != parts[1] {
		http.Error(w, "invalid file_index (expected non-negative integer)", http.StatusBadRequest)
		return
	}

	reader, meta, err := s.externalOpener.OpenExternalStreamReader(r.Context(), infoHashHex, fileIndex)
	if err != nil {
		switch {
		case errors.Is(err, context.Canceled):
			return
		case errors.Is(err, data.ErrInvalidExternalTorrent),
			errors.Is(err, data.ErrInvalidFileIndex),
			errors.Is(err, data.ErrInvalidDebridSource),
			errors.Is(err, data.ErrDebridSchemeNotAllowed),
			errors.Is(err, data.ErrDebridLoopbackForbidden),
			errors.Is(err, data.ErrDebridSizeMismatch):
			http.Error(w, err.Error(), http.StatusBadRequest)
		case errors.Is(err, data.ErrDebridTorrentConflict):
			http.Error(w, "external public stream conflicts with an active swarm", http.StatusConflict)
		case errors.Is(err, data.ErrExternalStreamNotFound), errors.Is(err, data.ErrDebridStreamNotFound):
			http.Error(w, "external public stream not found", http.StatusNotFound)
		case errors.Is(err, data.ErrDebridUpstream):
			http.Error(w, "debrid upstream source failed", http.StatusBadGateway)
		default:
			s.logger.Warn("http external stream open failed",
				"info_hash", infoHashHex,
				"file_index", fileIndex,
				"err", err,
			)
			http.Error(w, "failed to open external stream", http.StatusBadGateway)
		}
		return
	}
	defer func() { _ = reader.Close() }()

	fileName := meta.FileName
	if fileName == "" {
		fileName = fmt.Sprintf("%s-%d", infoHashHex, fileIndex)
	}
	if meta.TransferID != "" {
		w.Header().Set("X-PeerPolis-Transfer-Id", meta.TransferID)
	}
	serveStreamContent(w, r, reader, fileName, meta.MimeType, meta.ModTime)
}

func serveStreamContent(w http.ResponseWriter, r *http.Request, reader io.ReadSeeker, fileName, mimeType string, modTime time.Time) {
	contentType := strings.TrimSpace(mimeType)
	if contentType == "" {
		contentType = "application/octet-stream"
	}
	w.Header().Set("Content-Type", contentType)
	w.Header().Set("Accept-Ranges", "bytes")
	w.Header().Set("Cache-Control", "private, no-store")
	w.Header().Set("X-Content-Type-Options", "nosniff")
	http.ServeContent(w, r, fileName, modTime, reader)
}

func (s *HTTPStreamServer) applyCORSHeaders(w http.ResponseWriter, r *http.Request) {
	origin := strings.TrimSpace(r.Header.Get("Origin"))
	if origin == "" {
		return
	}
	if !s.isAllowedOrigin(origin) {
		return
	}
	w.Header().Set("Access-Control-Allow-Origin", origin)
	w.Header().Set("Vary", "Origin")
	w.Header().Set("Access-Control-Allow-Methods", "GET, HEAD, OPTIONS")
	w.Header().Set("Access-Control-Allow-Headers", "Range, If-Range, Content-Type")
	w.Header().Set("Access-Control-Expose-Headers", "Content-Range, Content-Length, Accept-Ranges, Content-Type")
}

func (s *HTTPStreamServer) isAllowedOrigin(origin string) bool {
	if _, ok := s.allowedOrigins[origin]; ok {
		return true
	}
	u, err := url.Parse(origin)
	if err != nil {
		return false
	}
	switch strings.ToLower(u.Scheme) {
	case "tauri", "app":
		return strings.EqualFold(u.Hostname(), "localhost")
	case "http", "https":
		host := u.Hostname()
		if strings.EqualFold(host, "localhost") {
			return true
		}
		if ip := net.ParseIP(host); ip != nil && ip.IsLoopback() {
			return true
		}
	}
	return false
}

// StreamCatalogAdapter wires storage.Repository and control.GroupManager into data.StreamCatalogProvider
// for SwarmEngine.OpenStream.
type StreamCatalogAdapter struct {
	repo *storage.Repository
	gm   *control.GroupManager
}

// NewStreamCatalogAdapter creates a StreamCatalogProvider backed by repo and gm.
func NewStreamCatalogAdapter(repo *storage.Repository, gm *control.GroupManager) *StreamCatalogAdapter {
	return &StreamCatalogAdapter{repo: repo, gm: gm}
}

// ResolveStreamFile resolves (groupID, piecesRoot) against files_catalog, local ShareMounts,
// local storage_leases, and known PrivatePEX/connected group seeders.
func (a *StreamCatalogAdapter) ResolveStreamFile(ctx context.Context, groupID string, piecesRoot []byte) (*data.StreamCatalogEntry, error) {
	if a.repo == nil {
		return nil, data.ErrStreamNotFound
	}
	rec, err := a.repo.GetCatalogFileByPiecesRoot(ctx, groupID, piecesRoot)
	if errors.Is(err, storage.ErrNotFound) {
		return nil, data.ErrStreamNotFound
	}
	if err != nil {
		return nil, err
	}

	manifest, _ := a.repo.GetManifestByInfoHash(ctx, groupID, rec.InfoHashV2)

	var localMountPath string
	if mounts, merr := a.repo.ListShareMounts(ctx, groupID); merr == nil {
		for _, m := range mounts {
			if !bytes.Equal(m.InfoHashV2, rec.InfoHashV2) {
				continue
			}
			if manifest != nil && manifest.IsDirectory {
				localMountPath = filepath.Join(m.LocalPath, filepath.FromSlash(rec.RelativePath))
			} else {
				localMountPath = m.LocalPath
			}
			break
		}
	}

	var localPoolPath string
	if leases, lerr := a.repo.GetStorageLeasesByPiecesRoot(ctx, groupID, piecesRoot); lerr == nil && len(leases) > 0 {
		localPoolPath = leases[0].LocalDiskPath
	}

	var bootstrap []data.PeerEndpoint
	if a.gm != nil {
		seen := make(map[string]struct{})
		for _, obs := range a.gm.ObservedSeeders(groupID, rec.InfoHashV2, 2*time.Hour) {
			if obs.PeerID == "" {
				continue
			}
			seen[obs.PeerID] = struct{}{}
			bootstrap = append(bootstrap, data.PeerEndpoint{
				Libp2pPeerID: obs.PeerID,
				DirectAddrs:  obs.DirectAddrs,
				IsSeeder:     true,
			})
		}
		if rec.OwnerUserID != "" {
			for _, pid := range a.gm.UserPeerIDs(rec.OwnerUserID) {
				if _, ok := seen[pid]; ok {
					continue
				}
				seen[pid] = struct{}{}
				bootstrap = append(bootstrap, data.PeerEndpoint{
					Libp2pPeerID: pid,
					IsSeeder:     true,
				})
			}
		}
	}

	return &data.StreamCatalogEntry{
		Manifest:       manifest,
		ManifestID:     rec.ManifestID,
		OwnerUserID:    rec.OwnerUserID,
		InfoHashV2:     rec.InfoHashV2,
		InfoHashV1:     rec.InfoHashV1,
		PiecesRoot:     rec.PiecesRoot,
		RelativePath:   rec.RelativePath,
		FileName:       rec.FileName,
		SizeBytes:      int64(rec.SizeBytes),
		MimeType:       rec.MimeType,
		CreatedAt:      rec.CreatedAt,
		Visibility:     rec.SwarmVisibility,
		LocalMountPath: localMountPath,
		LocalPoolPath:  localPoolPath,
		BootstrapPeers: bootstrap,
	}, nil
}

// handleArchiveStream serves an archive HTTP file through a loopback token with
// RFC 9110 Range support. Tokens are random and short-lived; the upstream URL is
// never exposed to the client.
func (s *HTTPStreamServer) handleArchiveStream(w http.ResponseWriter, r *http.Request) {
	serveLoopbackTokenStream(w, r, "/stream/archive/", "archive.bin", s.archiveOpener)
}

// handleYouTubeStream serves a YouTube Music audio stream or canonical library
// file through a loopback token with RFC 9110 Range support.
func (s *HTTPStreamServer) handleYouTubeStream(w http.ResponseWriter, r *http.Request) {
	serveLoopbackTokenStream(w, r, "/stream/youtube/", "youtube.m4a", s.youtubeOpener)
}

type tokenStreamOpener interface {
	OpenStreamReader(ctx context.Context, token string) (io.ReadSeekCloser, int64, string, error)
}

func serveLoopbackTokenStream(w http.ResponseWriter, r *http.Request, prefix, fallbackName string, opener tokenStreamOpener) {
	if opener == nil {
		http.NotFound(w, r)
		return
	}
	token := strings.TrimPrefix(r.URL.Path, prefix)
	if token == "" || strings.Contains(token, "/") || len(token) != 32 {
		http.NotFound(w, r)
		return
	}
	reader, size, mime, err := opener.OpenStreamReader(r.Context(), token)
	if err != nil {
		http.NotFound(w, r)
		return
	}
	defer reader.Close()
	if mime != "" {
		w.Header().Set("Content-Type", mime)
	}
	w.Header().Set("Accept-Ranges", "bytes")
	w.Header().Set("Cache-Control", "private, no-store")
	w.Header().Set("X-Content-Type-Options", "nosniff")
	if size <= 0 {
		http.Error(w, "stream unavailable", http.StatusBadGateway)
		return
	}
	http.ServeContent(w, r, fallbackName, time.Time{}, &sizeReadSeeker{reader: reader, size: size})
}

// sizeReadSeeker adapts a reader to http.ServeContent and reports the known size.
type sizeReadSeeker struct {
	reader io.ReadSeekCloser
	size   int64
}

func (s *sizeReadSeeker) Read(p []byte) (int, error) { return s.reader.Read(p) }
func (s *sizeReadSeeker) Seek(offset int64, whence int) (int64, error) {
	return s.reader.Seek(offset, whence)
}
func (s *sizeReadSeeker) Close() error { return s.reader.Close() }
