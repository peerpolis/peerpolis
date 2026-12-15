package library

import (
	"context"
	"crypto/sha256"
	"database/sql"
	"encoding/hex"
	"errors"
	"fmt"
	"path"
	"sort"
	"strings"
	"unicode/utf8"
)

// ProvenanceHint is the sanitized display-only download source metadata a
// client may supply when opening an external stream or pinning content. It
// never carries URLs, paths, magnets, trackers, passkeys, or tokens.
type ProvenanceHint struct {
	ProviderKind   string
	ProviderName   string
	Delivery       string
	DebridProvider string
	ReleaseTitle   string
}

// Provenance is the durable, sanitized download source recorded for one
// canonical library content item.
type Provenance struct {
	ProviderKind   string
	ProviderName   string
	Delivery       string
	DebridProvider string
	ReleaseTitle   string
	RecordedAt     int64
}

// Hint returns the display-only portion of a persisted provenance row.
func (p Provenance) Hint() ProvenanceHint {
	return ProvenanceHint{
		ProviderKind:   p.ProviderKind,
		ProviderName:   p.ProviderName,
		Delivery:       p.Delivery,
		DebridProvider: p.DebridProvider,
		ReleaseTitle:   p.ReleaseTitle,
	}
}

// SeedLink is one durable reciprocal-seeding mapping from a torrent file to a
// canonical library item.
type SeedLink struct {
	LinkID         string
	ContentID      string
	InfoHash       string
	FileIndex      int
	TorrentRelPath string
	FileSize       int64
	Origin         string
	Enabled        bool
	UploadedBytes  int64
	SeedSeconds    int64
	LastSeededAt   int64
	CreatedAt      int64
	// AbsPath is populated by Service.ListActiveSeedLinks from the canonical
	// library root. It is daemon-local and never leaves the daemon.
	AbsPath string
}

// SourceStatEntry is one per-source aggregate returned by GetSourceStats.
type SourceStatEntry struct {
	ProviderKind   string
	ProviderName   string
	Delivery       string
	DebridProvider string
	TrackCount     uint64
	TotalBytes     uint64
	LosslessTracks uint64
	LossyTracks    uint64
	HiResTracks    uint64
	AvgBitrateKbps uint32
	DominantCodec  string
	SeedingTracks  uint64
	UploadedBytes  uint64
}

// SourceStats is the read-only library source and reciprocal seeding summary.
type SourceStats struct {
	TotalTracks             uint64
	TotalBytes              uint64
	KnownProvenanceTracks   uint64
	UnknownProvenanceTracks uint64
	TotalSeedingTracks      uint64
	TotalUploadedBytes      uint64
	Sources                 []SourceStatEntry
}

var allowedProviderKinds = map[string]bool{
	"peerpolis":         true,
	"torznab":           true,
	"debrid":            true,
	"archive_org":       true,
	"youtube_music":     true,
	"http_addon":        true,
	"subprocess_plugin": true,
	"local":             true,
}

var allowedDeliveries = map[string]bool{
	"peerpolis":     true,
	"swarm":         true,
	"debrid":        true,
	"archive":       true,
	"youtube_music": true,
	"direct":        true,
}

var losslessCodecs = map[string]bool{
	"FLAC": true,
	"ALAC": true,
	"WAV":  true,
	"AIFF": true,
	"WV":   true,
	"APE":  true,
	"PCM":  true,
	"DSD":  true,
}

// NormalizeProviderKind normalizes a provider kind to the closed vocabulary;
// unknown values collapse to "".
func NormalizeProviderKind(raw string) string {
	v := strings.ToLower(strings.TrimSpace(raw))
	if allowedProviderKinds[v] {
		return v
	}
	return ""
}

// NormalizeDelivery normalizes a delivery mode to the closed vocabulary;
// unknown values collapse to "".
func NormalizeDelivery(raw string) string {
	v := strings.ToLower(strings.TrimSpace(raw))
	if allowedDeliveries[v] {
		return v
	}
	return ""
}

func defaultDeliveryForKind(kind string) string {
	switch kind {
	case "peerpolis":
		return "peerpolis"
	case "torznab":
		return "swarm"
	case "debrid":
		return "debrid"
	case "archive_org":
		return "archive"
	case "youtube_music":
		return "youtube_music"
	case "local":
		return "direct"
	case "http_addon", "subprocess_plugin":
		return "direct"
	default:
		return ""
	}
}

// NormalizeProvenanceHint sanitizes and normalizes every field in a hint.
func NormalizeProvenanceHint(h ProvenanceHint) ProvenanceHint {
	kind := NormalizeProviderKind(h.ProviderKind)
	delivery := NormalizeDelivery(h.Delivery)
	if delivery == "" && kind != "" {
		delivery = defaultDeliveryForKind(kind)
	}
	return ProvenanceHint{
		ProviderKind:   kind,
		ProviderName:   sanitizeProvenanceText(h.ProviderName, 128),
		Delivery:       delivery,
		DebridProvider: sanitizeProvenanceText(h.DebridProvider, 64),
		ReleaseTitle:   sanitizeProvenanceText(h.ReleaseTitle, 256),
	}
}

// DefaultProvenanceHint derives the baseline provenance recorded for legacy
// clients that omit an explicit hint.
func DefaultProvenanceHint(origin Origin) ProvenanceHint {
	switch strings.ToLower(strings.TrimSpace(string(origin))) {
	case "archive", "archive_org":
		return ProvenanceHint{ProviderKind: "archive_org", ProviderName: "Internet Archive", Delivery: "archive"}
	case "youtube", "youtube_music":
		return ProvenanceHint{ProviderKind: "youtube_music", ProviderName: "YouTube Music", Delivery: "youtube_music"}
	case "debrid":
		return ProvenanceHint{ProviderKind: "debrid", ProviderName: "Debrid", Delivery: "debrid"}
	case "external", "torznab", "swarm":
		return ProvenanceHint{ProviderKind: "torznab", ProviderName: "BitTorrent", Delivery: "swarm"}
	case "torrent", "peerpolis":
		return ProvenanceHint{ProviderKind: "peerpolis", ProviderName: "PeerPolis Group", Delivery: "peerpolis"}
	case "legacy_import", "local":
		return ProvenanceHint{ProviderKind: "local", ProviderName: "Local Import", Delivery: "direct"}
	default:
		return ProvenanceHint{}
	}
}

// ResolveProvenanceHint returns the explicit sanitized hint when present, or
// the baseline derived from origin when the explicit hint is empty.
func ResolveProvenanceHint(hint ProvenanceHint, origin Origin) ProvenanceHint {
	norm := NormalizeProvenanceHint(hint)
	if norm == (ProvenanceHint{}) {
		return NormalizeProvenanceHint(DefaultProvenanceHint(origin))
	}
	return norm
}

func isGenericProviderKind(v string) bool {
	switch strings.ToLower(strings.TrimSpace(v)) {
	case "", "unknown", "local":
		return true
	default:
		return false
	}
}

func isGenericProviderName(v string) bool {
	switch strings.ToLower(strings.TrimSpace(v)) {
	case "", "unknown", "local", "local library", "local import", "bittorrent", "debrid", "peerpolis group":
		return true
	default:
		return false
	}
}

func provenanceSpecificity(p Provenance) int {
	score := 0
	if !isGenericProviderKind(p.ProviderKind) {
		score++
	}
	if !isGenericProviderName(p.ProviderName) {
		score++
	}
	return score
}

// sanitizeProvenanceText strips control characters, URLs, query strings,
// passkey/token segments, filesystem path prefixes, and excess length.
func sanitizeProvenanceText(raw string, maxRunes int) string {
	if raw == "" {
		return ""
	}
	var b strings.Builder
	b.Grow(len(raw))
	for _, r := range raw {
		if r < 0x20 || r == 0x7F {
			b.WriteByte(' ')
			continue
		}
		b.WriteRune(r)
	}
	fields := strings.Fields(b.String())
	kept := make([]string, 0, len(fields))
	for _, tok := range fields {
		lower := strings.ToLower(tok)
		if containsAny(lower, "http://", "https://", "magnet:", "file://") {
			continue
		}
		if strings.Contains(tok, "/home/") || strings.Contains(tok, "/Users/") ||
			strings.HasPrefix(tok, "/home/") || strings.HasPrefix(tok, "/Users/") ||
			strings.Contains(lower, `c:\`) || strings.HasPrefix(lower, `c:\`) ||
			strings.Contains(tok, `\\`) || strings.HasPrefix(tok, `\\`) {
			continue
		}
		if idx := strings.IndexAny(tok, "?#"); idx >= 0 {
			tok = tok[:idx]
		}
		if idx := indexAnyLower(tok, "passkey=", "apikey=", "token="); idx >= 0 {
			tok = tok[:idx]
		}
		// Strip punctuation-only remnants left behind by redaction.
		tok = strings.Trim(tok, "[](){}<>\"',;|")
		if tok == "" {
			continue
		}
		kept = append(kept, tok)
	}
	out := strings.Join(kept, " ")
	if maxRunes > 0 && utf8.RuneCountInString(out) > maxRunes {
		runes := []rune(out)
		out = string(runes[:maxRunes])
	}
	return strings.TrimSpace(out)
}

func containsAny(s string, needles ...string) bool {
	for _, n := range needles {
		if strings.Contains(s, n) {
			return true
		}
	}
	return false
}

func indexAnyLower(s string, needles ...string) int {
	best := -1
	for _, n := range needles {
		if n == "" {
			continue
		}
		for i := 0; i+len(n) <= len(s); i++ {
			if strings.EqualFold(s[i:i+len(n)], n) {
				if best < 0 || i < best {
					best = i
				}
				break
			}
		}
	}
	return best
}

// ---------------------------------------------------------------- store

const provenanceColumns = `provider_kind, provider_name, delivery, debrid_provider, release_title, recorded_at`

func scanProvenance(scanner interface{ Scan(dest ...any) error }) (Provenance, error) {
	var p Provenance
	err := scanner.Scan(&p.ProviderKind, &p.ProviderName, &p.Delivery, &p.DebridProvider, &p.ReleaseTitle, &p.RecordedAt)
	return p, err
}

func (s *Store) getProvenance(ctx context.Context, contentID string) (Provenance, bool, error) {
	row := s.db.QueryRowContext(ctx,
		`SELECT `+provenanceColumns+` FROM library_item_provenance WHERE content_id = ?`, contentID)
	p, err := scanProvenance(row)
	if errors.Is(err, sql.ErrNoRows) {
		return Provenance{}, false, nil
	}
	if err != nil {
		return Provenance{}, false, fmt.Errorf("library store: get provenance %s: %w", contentID, err)
	}
	return p, true, nil
}

func (s *Store) upsertProvenance(ctx context.Context, contentID string, incoming Provenance) error {
	if contentID == "" {
		return errors.New("library store: provenance content_id is required")
	}
	existing, found, err := s.getProvenance(ctx, contentID)
	if err != nil {
		return err
	}
	if !found {
		_, err = s.db.ExecContext(ctx,
			`INSERT INTO library_item_provenance (content_id, `+provenanceColumns+`)
			 VALUES (?, ?, ?, ?, ?, ?, ?)`,
			contentID, incoming.ProviderKind, incoming.ProviderName, incoming.Delivery,
			incoming.DebridProvider, incoming.ReleaseTitle, incoming.RecordedAt)
		if err != nil {
			return fmt.Errorf("library store: insert provenance %s: %w", contentID, err)
		}
		return nil
	}
	if !shouldUpgradeProvenance(existing, incoming) {
		return nil
	}
	merged := mergeProvenance(existing, incoming)
	if merged == existing {
		return nil
	}
	_, err = s.db.ExecContext(ctx,
		`UPDATE library_item_provenance
		    SET provider_kind = ?, provider_name = ?, delivery = ?, debrid_provider = ?,
		        release_title = ?, recorded_at = ?
		  WHERE content_id = ?`,
		merged.ProviderKind, merged.ProviderName, merged.Delivery, merged.DebridProvider,
		merged.ReleaseTitle, merged.RecordedAt, contentID)
	if err != nil {
		return fmt.Errorf("library store: update provenance %s: %w", contentID, err)
	}
	return nil
}

func shouldUpgradeProvenance(existing, incoming Provenance) bool {
	incomingScore := provenanceSpecificity(incoming)
	if incomingScore == 0 {
		return false
	}
	if !isGenericProviderKind(existing.ProviderKind) && !isGenericProviderName(existing.ProviderName) {
		return false
	}
	return incomingScore > provenanceSpecificity(existing)
}

func mergeProvenance(existing, incoming Provenance) Provenance {
	out := existing
	if !isGenericProviderKind(incoming.ProviderKind) {
		out.ProviderKind = incoming.ProviderKind
	}
	if !isGenericProviderName(incoming.ProviderName) {
		out.ProviderName = incoming.ProviderName
	}
	if incoming.Delivery != "" {
		out.Delivery = incoming.Delivery
	}
	if incoming.DebridProvider != "" {
		out.DebridProvider = incoming.DebridProvider
	}
	if incoming.ReleaseTitle != "" {
		out.ReleaseTitle = incoming.ReleaseTitle
	}
	out.RecordedAt = incoming.RecordedAt
	return out
}

func normalizeSeedInfoHash(raw string) string {
	return strings.ToLower(strings.TrimSpace(raw))
}

func validSeedInfoHash(hash string) bool {
	if len(hash) != 40 && len(hash) != 64 {
		return false
	}
	_, err := hex.DecodeString(hash)
	return err == nil
}

func normalizeSeedRelPath(raw string) (string, error) {
	p := strings.TrimSpace(strings.ReplaceAll(raw, "\\", "/"))
	if p == "" || strings.ContainsRune(p, 0) {
		return "", errors.New("library store: seed link path is empty")
	}
	clean := path.Clean(p)
	if clean == "." || clean == ".." || strings.HasPrefix(clean, "../") || path.IsAbs(clean) {
		return "", fmt.Errorf("library store: unsafe seed link path %q", raw)
	}
	return clean, nil
}

func seedLinkID(contentID, infoHash string, fileIndex int) string {
	sum := sha256.Sum256([]byte(fmt.Sprintf("library-seed|%s|%s|%d", contentID, infoHash, fileIndex)))
	return "seed_" + hex.EncodeToString(sum[:12])
}

func (s *Store) upsertSeedLink(ctx context.Context, link SeedLink) (SeedLink, error) {
	link.ContentID = strings.TrimSpace(link.ContentID)
	link.InfoHash = normalizeSeedInfoHash(link.InfoHash)
	if link.ContentID == "" {
		return SeedLink{}, errors.New("library store: seed link content_id is required")
	}
	if !validSeedInfoHash(link.InfoHash) {
		return SeedLink{}, errors.New("library store: seed link info_hash must be 40-char v1 or 64-char v2 hex")
	}
	rel, err := normalizeSeedRelPath(link.TorrentRelPath)
	if err != nil {
		return SeedLink{}, err
	}
	link.TorrentRelPath = rel
	if link.FileSize <= 0 {
		return SeedLink{}, errors.New("library store: seed link file_size must be positive")
	}
	if strings.TrimSpace(link.Origin) == "" {
		link.Origin = "external"
	}
	link.Origin = strings.ToLower(strings.TrimSpace(link.Origin))
	if link.LinkID == "" {
		link.LinkID = seedLinkID(link.ContentID, link.InfoHash, link.FileIndex)
	}
	_, err = s.db.ExecContext(ctx,
		`INSERT INTO library_seed_links (
			link_id, content_id, info_hash, file_index, torrent_rel_path, file_size,
			origin, enabled, uploaded_bytes, seed_seconds, last_seeded_at, created_at
		) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
		ON CONFLICT(content_id, info_hash, file_index) DO UPDATE SET
			torrent_rel_path = excluded.torrent_rel_path,
			file_size = excluded.file_size,
			origin = CASE WHEN excluded.origin != '' THEN excluded.origin ELSE library_seed_links.origin END,
			enabled = excluded.enabled,
			uploaded_bytes = MAX(library_seed_links.uploaded_bytes, excluded.uploaded_bytes),
			seed_seconds = MAX(library_seed_links.seed_seconds, excluded.seed_seconds),
			last_seeded_at = MAX(library_seed_links.last_seeded_at, excluded.last_seeded_at)`,
		link.LinkID, link.ContentID, link.InfoHash, link.FileIndex, link.TorrentRelPath, link.FileSize,
		link.Origin, boolToInt(link.Enabled), link.UploadedBytes, link.SeedSeconds,
		link.LastSeededAt, link.CreatedAt)
	if err != nil {
		return SeedLink{}, fmt.Errorf("library store: upsert seed link %s: %w", link.ContentID, err)
	}
	return link, nil
}

func boolToInt(v bool) int {
	if v {
		return 1
	}
	return 0
}

const seedLinkColumns = `l.link_id, l.content_id, l.info_hash, l.file_index, l.torrent_rel_path,
	l.file_size, l.origin, l.enabled, l.uploaded_bytes, l.seed_seconds,
	l.last_seeded_at, l.created_at`

func scanSeedLink(scanner interface{ Scan(dest ...any) error }, extra ...any) (SeedLink, error) {
	var (
		l       SeedLink
		enabled int
	)
	dest := []any{&l.LinkID, &l.ContentID, &l.InfoHash, &l.FileIndex, &l.TorrentRelPath,
		&l.FileSize, &l.Origin, &enabled, &l.UploadedBytes, &l.SeedSeconds,
		&l.LastSeededAt, &l.CreatedAt}
	dest = append(dest, extra...)
	if err := scanner.Scan(dest...); err != nil {
		return SeedLink{}, err
	}
	l.Enabled = enabled != 0
	return l, nil
}

func (s *Store) listSeedLinksForContent(ctx context.Context, contentID string) ([]SeedLink, error) {
	rows, err := s.db.QueryContext(ctx,
		`SELECT `+seedLinkColumns+` FROM library_seed_links l
		  WHERE l.content_id = ?
		  ORDER BY l.info_hash ASC, l.file_index ASC, l.link_id ASC`, contentID)
	if err != nil {
		return nil, fmt.Errorf("library store: list seed links: %w", err)
	}
	defer func() { _ = rows.Close() }()
	var out []SeedLink
	for rows.Next() {
		l, err := scanSeedLink(rows)
		if err != nil {
			return nil, fmt.Errorf("library store: scan seed link: %w", err)
		}
		out = append(out, l)
	}
	if err := rows.Err(); err != nil {
		return nil, err
	}
	return out, nil
}

func (s *Store) listAllSeedLinks(ctx context.Context) ([]SeedLink, error) {
	rows, err := s.db.QueryContext(ctx,
		`SELECT `+seedLinkColumns+` FROM library_seed_links l
		  ORDER BY l.content_id ASC, l.info_hash ASC, l.file_index ASC, l.link_id ASC`)
	if err != nil {
		return nil, fmt.Errorf("library store: list all seed links: %w", err)
	}
	defer func() { _ = rows.Close() }()
	var out []SeedLink
	for rows.Next() {
		l, err := scanSeedLink(rows)
		if err != nil {
			return nil, fmt.Errorf("library store: scan seed link: %w", err)
		}
		out = append(out, l)
	}
	if err := rows.Err(); err != nil {
		return nil, err
	}
	return out, nil
}

func (s *Store) listActiveSeedLinks(ctx context.Context) ([]SeedLink, error) {
	rows, err := s.db.QueryContext(ctx,
		`SELECT `+seedLinkColumns+`, li.rel_path
		   FROM library_seed_links l
		   JOIN library_items li ON li.content_id = l.content_id
		  WHERE l.enabled = 1 AND li.state = 'present'
		  ORDER BY l.info_hash ASC, l.file_index ASC, l.created_at ASC, l.link_id ASC`)
	if err != nil {
		return nil, fmt.Errorf("library store: list active seed links: %w", err)
	}
	defer func() { _ = rows.Close() }()
	type row struct {
		link SeedLink
		rel  string
	}
	var rowsOut []row
	for rows.Next() {
		var rel string
		l, err := scanSeedLink(rows, &rel)
		if err != nil {
			return nil, fmt.Errorf("library store: scan active seed link: %w", err)
		}
		rowsOut = append(rowsOut, row{link: l, rel: rel})
	}
	if err := rows.Err(); err != nil {
		return nil, err
	}
	out := make([]SeedLink, 0, len(rowsOut))
	for i := range rowsOut {
		out = append(out, rowsOut[i].link)
		out[len(out)-1].AbsPath = rowsOut[i].rel
	}
	return out, nil
}

func (s *Store) findSeedLink(ctx context.Context, infoHash string, fileIndex int) (SeedLink, bool, error) {
	hash := normalizeSeedInfoHash(infoHash)
	row := s.db.QueryRowContext(ctx,
		`SELECT `+seedLinkColumns+` FROM library_seed_links l
		  WHERE l.info_hash = ? AND l.file_index = ?
		  ORDER BY l.enabled DESC, l.created_at ASC, l.link_id ASC LIMIT 1`, hash, fileIndex)
	l, err := scanSeedLink(row)
	if errors.Is(err, sql.ErrNoRows) {
		return SeedLink{}, false, nil
	}
	if err != nil {
		return SeedLink{}, false, fmt.Errorf("library store: find seed link: %w", err)
	}
	return l, true, nil
}

func (s *Store) addSeedLinkProgress(ctx context.Context, infoHash string, uploadedDelta, seedSecondsDelta, lastSeededAt int64) error {
	hash := normalizeSeedInfoHash(infoHash)
	if uploadedDelta < 0 {
		uploadedDelta = 0
	}
	if seedSecondsDelta < 0 {
		seedSecondsDelta = 0
	}
	if uploadedDelta == 0 && seedSecondsDelta == 0 {
		return nil
	}
	tx, err := s.db.BeginTx(ctx, nil)
	if err != nil {
		return fmt.Errorf("library store: begin seed progress: %w", err)
	}
	defer func() { _ = tx.Rollback() }()
	rows, err := tx.QueryContext(ctx,
		`SELECT link_id FROM library_seed_links WHERE info_hash = ? AND enabled = 1 ORDER BY link_id ASC`, hash)
	if err != nil {
		return fmt.Errorf("library store: seed progress links: %w", err)
	}
	var ids []string
	for rows.Next() {
		var id string
		if serr := rows.Scan(&id); serr != nil {
			_ = rows.Close()
			return fmt.Errorf("library store: scan seed progress link: %w", serr)
		}
		ids = append(ids, id)
	}
	if err := rows.Err(); err != nil {
		_ = rows.Close()
		return err
	}
	_ = rows.Close()
	if len(ids) == 0 {
		return nil
	}
	base := uploadedDelta / int64(len(ids))
	rem := uploadedDelta % int64(len(ids))
	for i, id := range ids {
		share := base
		if int64(i) < rem {
			share++
		}
		if _, err := tx.ExecContext(ctx,
			`UPDATE library_seed_links
			    SET uploaded_bytes = uploaded_bytes + ?,
			        seed_seconds = seed_seconds + ?,
			        last_seeded_at = MAX(last_seeded_at, ?)
			  WHERE link_id = ?`,
			share, seedSecondsDelta, lastSeededAt, id); err != nil {
			return fmt.Errorf("library store: update seed progress: %w", err)
		}
	}
	if err := tx.Commit(); err != nil {
		return fmt.Errorf("library store: commit seed progress: %w", err)
	}
	return nil
}

func (s *Store) listAllProvenance(ctx context.Context) (map[string]Provenance, error) {
	rows, err := s.db.QueryContext(ctx,
		`SELECT content_id, `+provenanceColumns+` FROM library_item_provenance`)
	if err != nil {
		return nil, fmt.Errorf("library store: list provenance: %w", err)
	}
	defer func() { _ = rows.Close() }()
	out := make(map[string]Provenance)
	for rows.Next() {
		var (
			contentID string
			p         Provenance
		)
		if err := rows.Scan(&contentID, &p.ProviderKind, &p.ProviderName, &p.Delivery,
			&p.DebridProvider, &p.ReleaseTitle, &p.RecordedAt); err != nil {
			return nil, fmt.Errorf("library store: scan provenance: %w", err)
		}
		out[contentID] = p
	}
	if err := rows.Err(); err != nil {
		return nil, err
	}
	return out, nil
}

// ---------------------------------------------------------------- service

// UpsertProvenance sanitizes hint and records it for contentID using the
// upgrade-only provenance semantics.
func (s *Service) UpsertProvenance(ctx context.Context, contentID string, hint ProvenanceHint) error {
	if s == nil || s.store == nil {
		return errors.New("library: service is not initialized")
	}
	if err := ValidateContentID(contentID); err != nil {
		return err
	}
	norm := NormalizeProvenanceHint(hint)
	p := Provenance{
		ProviderKind:   norm.ProviderKind,
		ProviderName:   norm.ProviderName,
		Delivery:       norm.Delivery,
		DebridProvider: norm.DebridProvider,
		ReleaseTitle:   norm.ReleaseTitle,
		RecordedAt:     s.now().Unix(),
	}
	return s.store.upsertProvenance(ctx, contentID, p)
}

// GetProvenance returns the persisted provenance for one item when present.
func (s *Service) GetProvenance(ctx context.Context, contentID string) (Provenance, bool, error) {
	if s == nil || s.store == nil {
		return Provenance{}, false, errors.New("library: service is not initialized")
	}
	if err := ValidateContentID(contentID); err != nil {
		return Provenance{}, false, err
	}
	return s.store.getProvenance(ctx, contentID)
}

// UpsertSeedLink records or refreshes one durable reciprocal-seeding link.
func (s *Service) UpsertSeedLink(ctx context.Context, link SeedLink) error {
	if s == nil || s.store == nil {
		return errors.New("library: service is not initialized")
	}
	if link.CreatedAt == 0 {
		link.CreatedAt = s.now().Unix()
	}
	_, err := s.store.upsertSeedLink(ctx, link)
	return err
}

// ListActiveSeedLinks returns enabled seed links whose library items are marked
// present, with AbsPath resolved relative to the active library root.
func (s *Service) ListActiveSeedLinks(ctx context.Context) ([]SeedLink, error) {
	if s == nil || s.store == nil {
		return nil, errors.New("library: service is not initialized")
	}
	links, err := s.store.listActiveSeedLinks(ctx)
	if err != nil {
		return nil, err
	}
	for i := range links {
		abs, jerr := JoinRoot(s.root, links[i].AbsPath)
		if jerr == nil {
			links[i].AbsPath = abs
		} else {
			links[i].AbsPath = ""
		}
	}
	return links, nil
}

// FindSeedLink resolves an existing seed link and its present library item by
// torrent info hash and file index.
func (s *Service) FindSeedLink(ctx context.Context, infoHash string, fileIndex int) (*SeedLink, *Item, string, bool, error) {
	if s == nil || s.store == nil {
		return nil, nil, "", false, errors.New("library: service is not initialized")
	}
	if fileIndex < 0 {
		return nil, nil, "", false, nil
	}
	link, ok, err := s.store.findSeedLink(ctx, infoHash, fileIndex)
	if err != nil || !ok {
		return nil, nil, "", false, err
	}
	it, abs, present, err := s.Resolve(ctx, Key{ContentID: link.ContentID})
	if err != nil {
		return nil, nil, "", false, err
	}
	if it == nil || !present {
		return &link, it, abs, false, nil
	}
	return &link, it, abs, true, nil
}

// AddSeedLinkProgress flushes accumulated reciprocal upload bytes and active
// seeding seconds onto every enabled link for infoHash.
func (s *Service) AddSeedLinkProgress(ctx context.Context, infoHash string, uploadedDelta, seedSecondsDelta, lastSeededAt int64) error {
	if s == nil || s.store == nil {
		return errors.New("library: service is not initialized")
	}
	return s.store.addSeedLinkProgress(ctx, infoHash, uploadedDelta, seedSecondsDelta, lastSeededAt)
}

// SetSeedActivityProvider installs the live seeding-state hook used for
// LibraryItemInfo.seeding_active and GetSourceStats. Seeding state is runtime
// only and never persisted.
func (s *Service) SetSeedActivityProvider(fn func(infoHash string) bool) {
	if s == nil {
		return
	}
	s.seedActivityMu.Lock()
	s.seedActivity = fn
	s.seedActivityMu.Unlock()
}

func (s *Service) seedLinkActive(infoHash string) bool {
	s.seedActivityMu.RLock()
	fn := s.seedActivity
	s.seedActivityMu.RUnlock()
	if fn == nil {
		return false
	}
	return fn(strings.ToLower(strings.TrimSpace(infoHash)))
}

func (s *Service) attachRuntime(ctx context.Context, it *Item) error {
	if s == nil || s.store == nil || it == nil {
		return nil
	}
	p, ok, err := s.store.getProvenance(ctx, it.ContentID)
	if err != nil {
		return err
	}
	if ok {
		cp := p
		it.Provenance = &cp
	} else {
		it.Provenance = nil
	}
	links, err := s.store.listSeedLinksForContent(ctx, it.ContentID)
	if err != nil {
		return err
	}
	var uploaded uint64
	var count uint32
	active := false
	for _, l := range links {
		if l.UploadedBytes > 0 {
			uploaded += uint64(l.UploadedBytes)
		}
		count++
		if l.Enabled && s.seedLinkActive(l.InfoHash) {
			active = true
		}
	}
	it.UploadedBytes = uploaded
	it.SeedLinksCount = count
	it.SeedingActive = active
	return nil
}

// GetSourceStats aggregates per-source track counts, quality breakdown, and
// reciprocal seeding statistics. It never returns paths, URLs, info hashes, or
// tokens.
func (s *Service) GetSourceStats(ctx context.Context) (SourceStats, error) {
	if s == nil || s.store == nil {
		return SourceStats{}, errors.New("library: service is not initialized")
	}
	items, err := s.store.ListItems(ctx)
	if err != nil {
		return SourceStats{}, err
	}
	provMap, err := s.store.listAllProvenance(ctx)
	if err != nil {
		return SourceStats{}, err
	}
	links, err := s.store.listAllSeedLinks(ctx)
	if err != nil {
		return SourceStats{}, err
	}
	type contentSeed struct {
		uploaded int64
		active   bool
	}
	seedByContent := make(map[string]*contentSeed)
	for _, l := range links {
		cs := seedByContent[l.ContentID]
		if cs == nil {
			cs = &contentSeed{}
			seedByContent[l.ContentID] = cs
		}
		if l.UploadedBytes > 0 {
			cs.uploaded += l.UploadedBytes
		}
		if l.Enabled && s.seedLinkActive(l.InfoHash) {
			cs.active = true
		}
	}

	type key struct {
		kind, name, delivery, debrid string
	}
	type acc struct {
		entry      SourceStatEntry
		bitrateSum uint64
		bitrateN   uint64
		codecs     map[string]uint64
	}
	groups := make(map[key]*acc)
	var stats SourceStats
	for i := range items {
		it := &items[i]
		stats.TotalTracks++
		if it.SizeBytes > 0 {
			stats.TotalBytes += uint64(it.SizeBytes)
		}
		prov, hasProv := provMap[it.ContentID]
		hint := ProvenanceHint{}
		if hasProv {
			hint = prov.Hint()
		}
		if hint.ProviderKind != "" || hint.ProviderName != "" {
			stats.KnownProvenanceTracks++
		} else {
			stats.UnknownProvenanceTracks++
		}
		gk := key{hint.ProviderKind, hint.ProviderName, hint.Delivery, hint.DebridProvider}
		g := groups[gk]
		if g == nil {
			g = &acc{
				entry: SourceStatEntry{
					ProviderKind:   hint.ProviderKind,
					ProviderName:   hint.ProviderName,
					Delivery:       hint.Delivery,
					DebridProvider: hint.DebridProvider,
				},
				codecs: make(map[string]uint64),
			}
			groups[gk] = g
		}
		g.entry.TrackCount++
		if it.SizeBytes > 0 {
			g.entry.TotalBytes += uint64(it.SizeBytes)
		}
		codec := strings.ToUpper(strings.TrimSpace(it.Codec))
		if codec != "" {
			g.codecs[codec]++
		}
		if losslessCodecs[codec] {
			g.entry.LosslessTracks++
			if it.SampleRateHz > 48000 || it.BitDepth > 16 {
				g.entry.HiResTracks++
			}
		} else {
			g.entry.LossyTracks++
		}
		if it.BitrateKbps > 0 {
			g.bitrateSum += uint64(it.BitrateKbps)
			g.bitrateN++
		}
		if cs := seedByContent[it.ContentID]; cs != nil {
			if cs.active {
				g.entry.SeedingTracks++
				stats.TotalSeedingTracks++
			}
			if cs.uploaded > 0 {
				g.entry.UploadedBytes += uint64(cs.uploaded)
				stats.TotalUploadedBytes += uint64(cs.uploaded)
			}
		}
	}

	out := make([]SourceStatEntry, 0, len(groups))
	for _, g := range groups {
		if g.bitrateN > 0 {
			g.entry.AvgBitrateKbps = uint32((g.bitrateSum + g.bitrateN/2) / g.bitrateN)
		}
		if best, n := dominantCodec(g.codecs); n > 0 {
			g.entry.DominantCodec = best
		}
		out = append(out, g.entry)
	}
	sort.SliceStable(out, func(i, j int) bool {
		if out[i].TrackCount != out[j].TrackCount {
			return out[i].TrackCount > out[j].TrackCount
		}
		if out[i].ProviderKind != out[j].ProviderKind {
			return out[i].ProviderKind < out[j].ProviderKind
		}
		if out[i].ProviderName != out[j].ProviderName {
			return out[i].ProviderName < out[j].ProviderName
		}
		if out[i].Delivery != out[j].Delivery {
			return out[i].Delivery < out[j].Delivery
		}
		return out[i].DebridProvider < out[j].DebridProvider
	})
	stats.Sources = out
	return stats, nil
}

func dominantCodec(counts map[string]uint64) (string, uint64) {
	var best string
	var bestN uint64
	for codec, n := range counts {
		if n > bestN || (n == bestN && (best == "" || codec < best)) {
			best, bestN = codec, n
		}
	}
	return best, bestN
}
