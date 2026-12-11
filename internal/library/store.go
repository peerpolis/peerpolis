package library

import (
	"context"
	"crypto/sha256"
	"database/sql"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"strings"
	"time"

	"github.com/peerpolis/peerpolis/internal/storage"
)

// Store is the SQLite index for library items, references, and pins.
type Store struct {
	db *sql.DB
}

// NewStore wraps an initialized daemon database.
func NewStore(db *storage.DB) (*Store, error) {
	if db == nil || db.SQL() == nil {
		return nil, errors.New("library store: database is required")
	}
	return &Store{db: db.SQL()}, nil
}

// NewStoreFromSQL is a test seam for callers that already hold a *sql.DB.
func NewStoreFromSQL(db *sql.DB) (*Store, error) {
	if db == nil {
		return nil, errors.New("library store: database is required")
	}
	return &Store{db: db}, nil
}

// ItemID derives a stable item id from the universal content identity.
func ItemID(contentID string) string {
	sum := sha256.Sum256([]byte("library-item|" + contentID))
	return "itm_" + hex.EncodeToString(sum[:12])
}

const itemColumns = `item_id, content_id, pieces_root, rel_path, size_bytes, mime_type,
	artist, album_artist, album, title, track_no, disc_no, year,
	origin, origin_ref, state, created_at, last_verified_at,
	codec, bitrate_kbps, sample_rate_hz, bit_depth, channels, duration_ms`

func scanItem(scanner interface{ Scan(dest ...any) error }) (*Item, error) {
	var (
		it  Item
		st  string
		org string
	)
	if err := scanner.Scan(
		&it.ItemID, &it.ContentID, &it.PiecesRoot, &it.RelPath, &it.SizeBytes, &it.MIMEType,
		&it.Artist, &it.AlbumArtist, &it.Album, &it.Title, &it.TrackNo, &it.DiscNo, &it.Year,
		&org, &it.OriginRef, &st, &it.CreatedAt, &it.LastVerifiedAt,
		&it.Codec, &it.BitrateKbps, &it.SampleRateHz, &it.BitDepth, &it.Channels, &it.DurationMS,
	); err != nil {
		return nil, err
	}
	it.Origin = Origin(org)
	it.State = State(st)
	return &it, nil
}

// UpsertItem inserts or refreshes one item keyed by content_id.
func (s *Store) UpsertItem(ctx context.Context, it Item) error {
	if it.ContentID == "" || it.RelPath == "" || it.SizeBytes < 0 {
		return fmt.Errorf("library store: invalid item %+v", it)
	}
	if it.ItemID == "" {
		it.ItemID = ItemID(it.ContentID)
	}
	if it.State == "" {
		it.State = StatePresent
	}
	if it.CreatedAt == 0 {
		it.CreatedAt = time.Now().UTC().Unix()
	}
	var pieces any
	if len(it.PiecesRoot) > 0 {
		pieces = it.PiecesRoot
	}
	_, err := s.db.ExecContext(ctx,
		`INSERT INTO library_items (`+itemColumns+`)
		 VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
		 ON CONFLICT(content_id) DO UPDATE SET
		     pieces_root = COALESCE(excluded.pieces_root, library_items.pieces_root),
		     rel_path = excluded.rel_path,
		     size_bytes = excluded.size_bytes,
		     mime_type = excluded.mime_type,
		     artist = excluded.artist,
		     album_artist = excluded.album_artist,
		     album = excluded.album,
		     title = excluded.title,
		     track_no = excluded.track_no,
		     disc_no = excluded.disc_no,
		     year = excluded.year,
		     origin = excluded.origin,
		     origin_ref = excluded.origin_ref,
		     state = excluded.state,
		     last_verified_at = excluded.last_verified_at,
		     codec = CASE WHEN excluded.codec != '' THEN excluded.codec ELSE library_items.codec END,
		     bitrate_kbps = CASE WHEN excluded.bitrate_kbps > 0 THEN excluded.bitrate_kbps ELSE library_items.bitrate_kbps END,
		     sample_rate_hz = CASE WHEN excluded.sample_rate_hz > 0 THEN excluded.sample_rate_hz ELSE library_items.sample_rate_hz END,
		     bit_depth = CASE WHEN excluded.bit_depth > 0 THEN excluded.bit_depth ELSE library_items.bit_depth END,
		     channels = CASE WHEN excluded.channels > 0 THEN excluded.channels ELSE library_items.channels END,
		     duration_ms = CASE WHEN excluded.duration_ms > 0 THEN excluded.duration_ms ELSE library_items.duration_ms END`,
		it.ItemID, it.ContentID, pieces, it.RelPath, it.SizeBytes, it.MIMEType,
		it.Artist, it.AlbumArtist, it.Album, it.Title, it.TrackNo, it.DiscNo, it.Year,
		string(it.Origin), it.OriginRef, string(it.State), it.CreatedAt, it.LastVerifiedAt,
		it.Codec, it.BitrateKbps, it.SampleRateHz, it.BitDepth, it.Channels, it.DurationMS,
	)
	if err != nil {
		return fmt.Errorf("library store: upsert item %s: %w", it.ContentID, err)
	}
	return nil
}

// GetItemByContentID loads one item by content identity.
func (s *Store) GetItemByContentID(ctx context.Context, contentID string) (*Item, error) {
	row := s.db.QueryRowContext(ctx,
		`SELECT `+itemColumns+` FROM library_items WHERE content_id = ?`, contentID)
	it, err := scanItem(row)
	if errors.Is(err, sql.ErrNoRows) {
		return nil, ErrItemNotFound
	}
	if err != nil {
		return nil, fmt.Errorf("library store: get item %s: %w", contentID, err)
	}
	return it, nil
}

// GetItemByPiecesRoot loads one item by BEP 52 file root.
func (s *Store) GetItemByPiecesRoot(ctx context.Context, piecesRoot []byte) (*Item, error) {
	if len(piecesRoot) == 0 {
		return nil, ErrItemNotFound
	}
	row := s.db.QueryRowContext(ctx,
		`SELECT `+itemColumns+` FROM library_items WHERE pieces_root = ?`, piecesRoot)
	it, err := scanItem(row)
	if errors.Is(err, sql.ErrNoRows) {
		return nil, ErrItemNotFound
	}
	if err != nil {
		return nil, fmt.Errorf("library store: get item by pieces_root: %w", err)
	}
	return it, nil
}

// GetItemByRelPath loads one item by its library-relative path.
func (s *Store) GetItemByRelPath(ctx context.Context, relPath string) (*Item, error) {
	row := s.db.QueryRowContext(ctx,
		`SELECT `+itemColumns+` FROM library_items WHERE rel_path = ?`, relPath)
	it, err := scanItem(row)
	if errors.Is(err, sql.ErrNoRows) {
		return nil, ErrItemNotFound
	}
	if err != nil {
		return nil, fmt.Errorf("library store: get item %s: %w", relPath, err)
	}
	return it, nil
}

// ListItems returns every item ordered by relative path.
func (s *Store) ListItems(ctx context.Context) ([]Item, error) {
	rows, err := s.db.QueryContext(ctx,
		`SELECT `+itemColumns+` FROM library_items ORDER BY rel_path ASC`)
	if err != nil {
		return nil, fmt.Errorf("library store: list items: %w", err)
	}
	defer func() { _ = rows.Close() }()
	var out []Item
	for rows.Next() {
		it, serr := scanItem(rows)
		if serr != nil {
			return nil, fmt.Errorf("library store: scan item: %w", serr)
		}
		out = append(out, *it)
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("library store: iterate items: %w", err)
	}
	return out, nil
}

// UpdateItemLocation re-attaches an item to a new path after a user move.
func (s *Store) UpdateItemLocation(ctx context.Context, contentID, relPath string, sizeBytes, verifiedAt int64) error {
	res, err := s.db.ExecContext(ctx,
		`UPDATE library_items SET rel_path = ?, size_bytes = ?, state = 'present', last_verified_at = ?
		 WHERE content_id = ?`,
		relPath, sizeBytes, verifiedAt, contentID)
	if err != nil {
		return fmt.Errorf("library store: relocate %s: %w", contentID, err)
	}
	if n, _ := res.RowsAffected(); n == 0 {
		return ErrItemNotFound
	}
	return nil
}

// UpdateItemState flips present|missing|staging without touching the path.
func (s *Store) UpdateItemState(ctx context.Context, contentID string, state State) error {
	_, err := s.db.ExecContext(ctx,
		`UPDATE library_items SET state = ? WHERE content_id = ?`, string(state), contentID)
	if err != nil {
		return fmt.Errorf("library store: state %s: %w", contentID, err)
	}
	return nil
}

// UpdateItemMetadata writes the seven editable metadata columns for one content.
// Identity (content_id, pieces_root, rel_path, size_bytes) and probe-derived quality
// are deliberately not touched: Core M36 curation never changes the bytes.
func (s *Store) UpdateItemMetadata(ctx context.Context, it *Item) error {
	if it == nil || it.ContentID == "" {
		return errors.New("library store: metadata update requires a content id")
	}
	res, err := s.db.ExecContext(ctx,
		`UPDATE library_items
		    SET artist = ?, album_artist = ?, album = ?, title = ?,
		        track_no = ?, disc_no = ?, year = ?
		  WHERE content_id = ?`,
		it.Artist, it.AlbumArtist, it.Album, it.Title,
		it.TrackNo, it.DiscNo, it.Year, it.ContentID)
	if err != nil {
		return fmt.Errorf("library store: update metadata %s: %w", it.ContentID, err)
	}
	if n, _ := res.RowsAffected(); n == 0 {
		return ErrItemNotFound
	}
	return nil
}

// ListItemsForManifest returns every item in the deterministic manifest order
// (album artist, album, disc, track, content id).
func (s *Store) ListItemsForManifest(ctx context.Context) ([]Item, error) {
	rows, err := s.db.QueryContext(ctx,
		`SELECT `+itemColumns+` FROM library_items
		  ORDER BY album_artist COLLATE NOCASE ASC, album COLLATE NOCASE ASC,
		           disc_no ASC, track_no ASC, content_id ASC`)
	if err != nil {
		return nil, fmt.Errorf("library store: list manifest items: %w", err)
	}
	defer func() { _ = rows.Close() }()
	var out []Item
	for rows.Next() {
		it, serr := scanItem(rows)
		if serr != nil {
			return nil, fmt.Errorf("library store: scan manifest item: %w", serr)
		}
		out = append(out, *it)
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("library store: iterate manifest items: %w", err)
	}
	return out, nil
}

// ListPinsOrdered returns every pin ordered by pin_id for a deterministic export.
func (s *Store) ListPinsOrdered(ctx context.Context) ([]Pin, error) {
	rows, err := s.db.QueryContext(ctx,
		`SELECT pin_id, content_id, pin_kind, scope_type, scope_id, expires_at, created_at
		   FROM library_pins ORDER BY pin_id ASC`)
	if err != nil {
		return nil, fmt.Errorf("library store: list ordered pins: %w", err)
	}
	defer func() { _ = rows.Close() }()
	var out []Pin
	for rows.Next() {
		var (
			p    Pin
			kind string
		)
		if err := rows.Scan(&p.PinID, &p.ContentID, &kind, &p.ScopeType, &p.ScopeID, &p.ExpiresAt, &p.CreatedAt); err != nil {
			return nil, fmt.Errorf("library store: scan ordered pin: %w", err)
		}
		p.PinKind = PinKind(kind)
		out = append(out, p)
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("library store: iterate ordered pins: %w", err)
	}
	return out, nil
}

// UpdateItemStateAt flips the state only while the item still points at relPath.
// It prevents a concurrent Resolve from writing a stale "missing" state after an
// audit reattached the item to a new path.
func (s *Store) UpdateItemStateAt(ctx context.Context, contentID, relPath string, state State) error {
	_, err := s.db.ExecContext(ctx,
		`UPDATE library_items SET state = ? WHERE content_id = ? AND rel_path = ?`,
		string(state), contentID, relPath)
	if err != nil {
		return fmt.Errorf("library store: state %s at %s: %w", contentID, relPath, err)
	}
	return nil
}

// DeleteItem removes one item row by content id.
func (s *Store) DeleteItem(ctx context.Context, contentID string) error {
	_, err := s.db.ExecContext(ctx, `DELETE FROM library_items WHERE content_id = ?`, contentID)
	if err != nil {
		return fmt.Errorf("library store: delete item %s: %w", contentID, err)
	}
	return nil
}

// AddRef registers a (content, kind, id) reference idempotently.
func (s *Store) AddRef(ctx context.Context, contentID, refKind, refID string, at int64) error {
	if contentID == "" || refKind == "" || refID == "" {
		return errors.New("library store: ref content_id, kind, and id are required")
	}
	if at == 0 {
		at = time.Now().UTC().Unix()
	}
	_, err := s.db.ExecContext(ctx,
		`INSERT INTO library_refs (content_id, ref_kind, ref_id, created_at)
		 VALUES (?, ?, ?, ?)
		 ON CONFLICT(content_id, ref_kind, ref_id) DO NOTHING`,
		contentID, refKind, refID, at)
	if err != nil {
		return fmt.Errorf("library store: add ref %s/%s/%s: %w", contentID, refKind, refID, err)
	}
	return nil
}

// RemoveRef deletes one reference idempotently.
func (s *Store) RemoveRef(ctx context.Context, contentID, refKind, refID string) error {
	_, err := s.db.ExecContext(ctx,
		`DELETE FROM library_refs WHERE content_id = ? AND ref_kind = ? AND ref_id = ?`,
		contentID, refKind, refID)
	if err != nil {
		return fmt.Errorf("library store: remove ref: %w", err)
	}
	return nil
}

// CountRefs returns the number of references held for content.
func (s *Store) CountRefs(ctx context.Context, contentID string) (int, error) {
	var n int
	if err := s.db.QueryRowContext(ctx,
		`SELECT COUNT(*) FROM library_refs WHERE content_id = ?`, contentID).Scan(&n); err != nil {
		return 0, fmt.Errorf("library store: count refs: %w", err)
	}
	return n, nil
}

// ListRefs returns "kind/id" pairs for one content.
func (s *Store) ListRefs(ctx context.Context, contentID string) ([]string, error) {
	rows, err := s.db.QueryContext(ctx,
		`SELECT ref_kind, ref_id FROM library_refs WHERE content_id = ? ORDER BY ref_kind, ref_id`, contentID)
	if err != nil {
		return nil, fmt.Errorf("library store: list refs: %w", err)
	}
	defer func() { _ = rows.Close() }()
	var out []string
	for rows.Next() {
		var kind, id string
		if err := rows.Scan(&kind, &id); err != nil {
			return nil, err
		}
		out = append(out, kind+"/"+id)
	}
	return out, rows.Err()
}

// ListRefContents returns every content id that currently has at least one ref.
func (s *Store) ListRefContents(ctx context.Context) ([]string, error) {
	rows, err := s.db.QueryContext(ctx,
		`SELECT DISTINCT content_id FROM library_refs ORDER BY content_id`)
	if err != nil {
		return nil, fmt.Errorf("library store: list ref contents: %w", err)
	}
	defer func() { _ = rows.Close() }()
	var out []string
	for rows.Next() {
		var id string
		if err := rows.Scan(&id); err != nil {
			return nil, err
		}
		out = append(out, id)
	}
	return out, rows.Err()
}

// UpsertPin inserts or refreshes a pin by pin_id.
func (s *Store) UpsertPin(ctx context.Context, p Pin) error {
	if p.PinID == "" || p.ContentID == "" || !p.PinKind.Valid() {
		return fmt.Errorf("library store: invalid pin %+v", p)
	}
	if p.CreatedAt == 0 {
		p.CreatedAt = time.Now().UTC().Unix()
	}
	_, err := s.db.ExecContext(ctx,
		`INSERT INTO library_pins (pin_id, content_id, pin_kind, scope_type, scope_id, expires_at, created_at)
		 VALUES (?, ?, ?, ?, ?, ?, ?)
		 ON CONFLICT(pin_id) DO UPDATE SET
		     content_id = excluded.content_id,
		     pin_kind = excluded.pin_kind,
		     scope_type = excluded.scope_type,
		     scope_id = excluded.scope_id,
		     expires_at = excluded.expires_at`,
		p.PinID, p.ContentID, string(p.PinKind), p.ScopeType, p.ScopeID, p.ExpiresAt, p.CreatedAt)
	if err != nil {
		return fmt.Errorf("library store: upsert pin %s: %w", p.PinID, err)
	}
	return nil
}

// GetPin loads one pin.
func (s *Store) GetPin(ctx context.Context, pinID string) (*Pin, error) {
	var (
		p    Pin
		kind string
	)
	err := s.db.QueryRowContext(ctx,
		`SELECT pin_id, content_id, pin_kind, scope_type, scope_id, expires_at, created_at
		 FROM library_pins WHERE pin_id = ?`, pinID).
		Scan(&p.PinID, &p.ContentID, &kind, &p.ScopeType, &p.ScopeID, &p.ExpiresAt, &p.CreatedAt)
	if errors.Is(err, sql.ErrNoRows) {
		return nil, ErrItemNotFound
	}
	if err != nil {
		return nil, fmt.Errorf("library store: get pin: %w", err)
	}
	p.PinKind = PinKind(kind)
	return &p, nil
}

// DeletePin removes one pin by id.
func (s *Store) DeletePin(ctx context.Context, pinID string) error {
	_, err := s.db.ExecContext(ctx, `DELETE FROM library_pins WHERE pin_id = ?`, pinID)
	if err != nil {
		return fmt.Errorf("library store: delete pin: %w", err)
	}
	return nil
}

// DeletePinsByContent removes every pin for one content.
func (s *Store) DeletePinsByContent(ctx context.Context, contentID string) (int, error) {
	res, err := s.db.ExecContext(ctx, `DELETE FROM library_pins WHERE content_id = ?`, contentID)
	if err != nil {
		return 0, fmt.Errorf("library store: delete pins for %s: %w", contentID, err)
	}
	n, _ := res.RowsAffected()
	return int(n), nil
}

// CountPins returns the number of pins for kind (all kinds when empty).
func (s *Store) CountPins(ctx context.Context, kind PinKind, now int64) (int, error) {
	var n int
	var err error
	if kind == "" {
		err = s.db.QueryRowContext(ctx,
			`SELECT COUNT(*) FROM library_pins WHERE expires_at = 0 OR expires_at > ?`, now).Scan(&n)
	} else {
		err = s.db.QueryRowContext(ctx,
			`SELECT COUNT(*) FROM library_pins WHERE pin_kind = ? AND (expires_at = 0 OR expires_at > ?)`,
			string(kind), now).Scan(&n)
	}
	if err != nil {
		return 0, fmt.Errorf("library store: count pins: %w", err)
	}
	return n, nil
}

// CountActivePins returns the number of unexpired pins for content.
func (s *Store) CountActivePins(ctx context.Context, contentID string, now int64) (int, error) {
	var n int
	if err := s.db.QueryRowContext(ctx,
		`SELECT COUNT(*) FROM library_pins WHERE content_id = ? AND (expires_at = 0 OR expires_at > ?)`,
		contentID, now).Scan(&n); err != nil {
		return 0, fmt.Errorf("library store: count active pins: %w", err)
	}
	return n, nil
}

// ListPins returns pins ordered newest first, with an opaque keyset cursor.
func (s *Store) ListPins(ctx context.Context, kind PinKind, cursor string, limit int) ([]Pin, string, error) {
	if limit <= 0 {
		limit = 100
	}
	var (
		rows *sql.Rows
		err  error
	)
	base := `SELECT pin_id, content_id, pin_kind, scope_type, scope_id, expires_at, created_at
	         FROM library_pins`
	args := []any{}
	where := []string{}
	if kind != "" {
		where = append(where, "pin_kind = ?")
		args = append(args, string(kind))
	}
	if cursor != "" {
		var cAt int64
		var cID string
		cerr := s.db.QueryRowContext(ctx,
			`SELECT created_at, pin_id FROM library_pins WHERE pin_id = ?`, cursor).Scan(&cAt, &cID)
		if errors.Is(cerr, sql.ErrNoRows) {
			return nil, "", fmt.Errorf("%w: cursor %q", ErrInvalidKey, cursor)
		}
		if cerr != nil {
			return nil, "", fmt.Errorf("library store: cursor: %w", cerr)
		}
		where = append(where, "(created_at < ? OR (created_at = ? AND pin_id < ?))")
		args = append(args, cAt, cAt, cID)
	}
	if len(where) > 0 {
		base += " WHERE " + strings.Join(where, " AND ")
	}
	base += " ORDER BY created_at DESC, pin_id DESC LIMIT ?"
	args = append(args, limit+1)
	rows, err = s.db.QueryContext(ctx, base, args...)
	if err != nil {
		return nil, "", fmt.Errorf("library store: list pins: %w", err)
	}
	defer func() { _ = rows.Close() }()
	var out []Pin
	for rows.Next() {
		var (
			p    Pin
			kind string
		)
		if err := rows.Scan(&p.PinID, &p.ContentID, &kind, &p.ScopeType, &p.ScopeID, &p.ExpiresAt, &p.CreatedAt); err != nil {
			return nil, "", err
		}
		p.PinKind = PinKind(kind)
		out = append(out, p)
	}
	if err := rows.Err(); err != nil {
		return nil, "", err
	}
	next := ""
	if len(out) > limit {
		next = out[limit-1].PinID
		out = out[:limit]
	}
	return out, next, nil
}

// ItemStats is the aggregate query result behind Stats.
type ItemStats struct {
	Items     uint64
	Bytes     uint64
	Missing   uint64
	Dedupe    uint64
	Prevented uint64
}

// AggregateItems computes count/bytes/missing plus logical dedupe counters.
func (s *Store) AggregateItems(ctx context.Context, now int64) (ItemStats, error) {
	var st ItemStats
	if err := s.db.QueryRowContext(ctx,
		`SELECT COUNT(*),
		        COALESCE(SUM(CASE WHEN state = 'present' THEN size_bytes ELSE 0 END), 0),
		        COALESCE(SUM(CASE WHEN state = 'missing' THEN 1 ELSE 0 END), 0)
		 FROM library_items`).Scan(&st.Items, &st.Bytes, &st.Missing); err != nil {
		return st, fmt.Errorf("library store: aggregate items: %w", err)
	}
	rows, err := s.db.QueryContext(ctx,
		`SELECT i.content_id, i.size_bytes,
		        (SELECT COUNT(*) FROM library_refs r
		            WHERE r.content_id = i.content_id AND r.ref_kind <> 'pin'),
		        (SELECT COUNT(*) FROM library_pins p WHERE p.content_id = i.content_id
		            AND (p.expires_at = 0 OR p.expires_at > ?))
		 FROM library_items i`, now)
	if err != nil {
		return st, fmt.Errorf("library store: aggregate refs: %w", err)
	}
	defer func() { _ = rows.Close() }()
	for rows.Next() {
		var (
			id   string
			size int64
			refs int
			pins int
		)
		if err := rows.Scan(&id, &size, &refs, &pins); err != nil {
			return st, err
		}
		extra := int64(refs + pins - 1)
		if extra > 0 {
			st.Dedupe += uint64(extra)
			st.Prevented += uint64(extra * size)
		}
	}
	return st, rows.Err()
}

// CountReferenceLeases counts storage leases that seed a library path in place.
func (s *Store) CountReferenceLeases(ctx context.Context) (uint64, error) {
	var n uint64
	if err := s.db.QueryRowContext(ctx,
		`SELECT COUNT(*) FROM storage_leases WHERE mode = 'reference'`).Scan(&n); err != nil {
		return 0, fmt.Errorf("library store: count reference leases: %w", err)
	}
	return n, nil
}

// ListReferenceLeases returns every reference-mode lease for drift verification.
func (s *Store) ListReferenceLeases(ctx context.Context) ([]LeaseRecord, error) {
	rows, err := s.db.QueryContext(ctx,
		`SELECT lease_id, group_id, pieces_root, lease_type, size_bytes, local_disk_path, mode, content_id
		 FROM storage_leases WHERE mode = 'reference' ORDER BY lease_id`)
	if err != nil {
		return nil, fmt.Errorf("library store: list reference leases: %w", err)
	}
	defer func() { _ = rows.Close() }()
	var out []LeaseRecord
	for rows.Next() {
		var r LeaseRecord
		if err := rows.Scan(&r.LeaseID, &r.GroupID, &r.PiecesRoot, &r.LeaseType, &r.SizeBytes,
			&r.LocalDiskPath, &r.Mode, &r.ContentID); err != nil {
			return nil, err
		}
		out = append(out, r)
	}
	return out, rows.Err()
}

// LeaseRecord mirrors one storage lease needed by consolidation.
type LeaseRecord struct {
	LeaseID       string
	GroupID       string
	PiecesRoot    []byte
	LeaseType     int
	SizeBytes     uint64
	LocalDiskPath string
	Mode          string
	ContentID     string
}

// ListCopyLeases returns every copy-mode lease for consolidation.
func (s *Store) ListCopyLeases(ctx context.Context) ([]LeaseRecord, error) {
	rows, err := s.db.QueryContext(ctx,
		`SELECT lease_id, group_id, pieces_root, lease_type, size_bytes, local_disk_path, mode, content_id
		 FROM storage_leases WHERE mode <> 'reference' ORDER BY local_disk_path, lease_id`)
	if err != nil {
		return nil, fmt.Errorf("library store: list copy leases: %w", err)
	}
	defer func() { _ = rows.Close() }()
	var out []LeaseRecord
	for rows.Next() {
		var r LeaseRecord
		if err := rows.Scan(&r.LeaseID, &r.GroupID, &r.PiecesRoot, &r.LeaseType, &r.SizeBytes,
			&r.LocalDiskPath, &r.Mode, &r.ContentID); err != nil {
			return nil, err
		}
		out = append(out, r)
	}
	return out, rows.Err()
}

// UpdateLeaseReference rewrites one lease to reference a library path in place.
func (s *Store) UpdateLeaseReference(ctx context.Context, leaseID, contentID, absPath string, sizeBytes int64) error {
	_, err := s.db.ExecContext(ctx,
		`UPDATE storage_leases SET mode = 'reference', content_id = ?, local_disk_path = ?, size_bytes = ?
		 WHERE lease_id = ?`, contentID, absPath, sizeBytes, leaseID)
	if err != nil {
		return fmt.Errorf("library store: convert lease %s: %w", leaseID, err)
	}
	return nil
}

// CountLeasesForPath counts lease rows still pointing at absPath.
func (s *Store) CountLeasesForPath(ctx context.Context, absPath string) (int, error) {
	var n int
	if err := s.db.QueryRowContext(ctx,
		`SELECT COUNT(*) FROM storage_leases WHERE local_disk_path = ?`, absPath).Scan(&n); err != nil {
		return 0, fmt.Errorf("library store: count leases for path: %w", err)
	}
	return n, nil
}

// RelPathTaken reports whether relPath is already used by an item with different
// content, using an ASCII case-insensitive comparison to protect case-folding
// filesystems from silent overwrites.
func (s *Store) RelPathTaken(ctx context.Context, relPath, allowContentID string) (bool, error) {
	var other string
	err := s.db.QueryRowContext(ctx,
		`SELECT content_id FROM library_items WHERE lower(rel_path) = lower(?) AND content_id <> ? LIMIT 1`,
		relPath, allowContentID).Scan(&other)
	if errors.Is(err, sql.ErrNoRows) {
		return false, nil
	}
	if err != nil {
		return false, fmt.Errorf("library store: check rel_path %q: %w", relPath, err)
	}
	return true, nil
}

// ListPinsByContent returns every pin recorded for one content.
func (s *Store) ListPinsByContent(ctx context.Context, contentID string) ([]Pin, error) {
	rows, err := s.db.QueryContext(ctx,
		`SELECT pin_id, content_id, pin_kind, scope_type, scope_id, expires_at, created_at
		 FROM library_pins WHERE content_id = ? ORDER BY created_at ASC, pin_id ASC`, contentID)
	if err != nil {
		return nil, fmt.Errorf("library store: list pins for %s: %w", contentID, err)
	}
	defer func() { _ = rows.Close() }()
	var out []Pin
	for rows.Next() {
		var (
			p    Pin
			kind string
		)
		if err := rows.Scan(&p.PinID, &p.ContentID, &kind, &p.ScopeType, &p.ScopeID, &p.ExpiresAt, &p.CreatedAt); err != nil {
			return nil, err
		}
		p.PinKind = PinKind(kind)
		out = append(out, p)
	}
	return out, rows.Err()
}

// CatalogMeta is the catalog metadata available for a pieces_root, used when
// consolidating a pool copy that was never indexed by the library.
type CatalogMeta struct {
	RelativePath string
	MIMEType     string
	Tags         map[string]string
}

// LookupCatalogMeta returns the newest catalog metadata for piecesRoot, if any.
func (s *Store) LookupCatalogMeta(ctx context.Context, piecesRoot []byte) (*CatalogMeta, error) {
	if len(piecesRoot) == 0 {
		return nil, ErrItemNotFound
	}
	var (
		meta     CatalogMeta
		tagsJSON string
	)
	err := s.db.QueryRowContext(ctx,
		`SELECT relative_path, mime_type, tags_json FROM files_catalog
		 WHERE pieces_root = ? ORDER BY created_at DESC, id DESC LIMIT 1`, piecesRoot).
		Scan(&meta.RelativePath, &meta.MIMEType, &tagsJSON)
	if errors.Is(err, sql.ErrNoRows) {
		return nil, ErrItemNotFound
	}
	if err != nil {
		return nil, fmt.Errorf("library store: lookup catalog meta: %w", err)
	}
	if tagsJSON != "" && tagsJSON != "{}" {
		_ = json.Unmarshal([]byte(tagsJSON), &meta.Tags)
	}
	return &meta, nil
}
