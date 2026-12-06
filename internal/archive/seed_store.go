package archive

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"strings"
	"time"
)

// UpsertSeedFile persists or refreshes one matched archive seed mapping.
func (s *Store) UpsertSeedFile(ctx context.Context, rec SeedRecord) error {
	if s == nil || s.db == nil || s.db.SQL() == nil {
		return errors.New("archive store: database is required")
	}
	rec.ContentID = strings.TrimSpace(rec.ContentID)
	rec.InfoHash = strings.ToLower(strings.TrimSpace(rec.InfoHash))
	if rec.ContentID == "" || rec.InfoHash == "" {
		return errors.New("archive store: seed content_id and info_hash are required")
	}
	if rec.State == "" {
		rec.State = "mapped"
	}
	updated := rec.UpdatedAt
	if updated.IsZero() {
		updated = time.Now().UTC()
	}
	_, err := s.db.SQL().ExecContext(ctx, `
		INSERT INTO archive_seed_files (
			content_id, job_id, identifier, info_hash, file_index, torrent_path,
			offset_bytes, size_bytes, md5, sha1, crc32, state,
			boundary_cache_path, boundary_bytes, library_rel_path, mime_type, seed_error, updated_at_ms
		) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
		ON CONFLICT(content_id, info_hash, file_index) DO UPDATE SET
			job_id = excluded.job_id,
			identifier = excluded.identifier,
			torrent_path = excluded.torrent_path,
			offset_bytes = excluded.offset_bytes,
			size_bytes = excluded.size_bytes,
			md5 = excluded.md5,
			sha1 = excluded.sha1,
			crc32 = excluded.crc32,
			state = excluded.state,
			boundary_cache_path = excluded.boundary_cache_path,
			boundary_bytes = excluded.boundary_bytes,
			library_rel_path = excluded.library_rel_path,
			mime_type = excluded.mime_type,
			seed_error = excluded.seed_error,
			updated_at_ms = excluded.updated_at_ms`,
		rec.ContentID, rec.JobID, rec.Identifier, rec.InfoHash, rec.FileIndex, rec.TorrentPath,
		rec.OffsetBytes, rec.SizeBytes, rec.MD5, rec.SHA1, rec.CRC32, rec.State,
		rec.BoundaryCachePath, rec.BoundaryBytes, rec.LibraryRelPath, rec.MimeType, rec.SeedError,
		updated.UnixMilli(),
	)
	if err != nil {
		return fmt.Errorf("archive store: upsert seed file: %w", err)
	}
	return nil
}

// ListSeedFiles returns seed records ordered by most recently updated.
func (s *Store) ListSeedFiles(ctx context.Context, state string, limit int) ([]SeedRecord, error) {
	if s == nil || s.db == nil || s.db.SQL() == nil {
		return nil, errors.New("archive store: database is required")
	}
	if limit <= 0 || limit > 10000 {
		limit = 10000
	}
	query := `SELECT content_id, job_id, identifier, info_hash, file_index, torrent_path,
		offset_bytes, size_bytes, md5, sha1, crc32, state, boundary_cache_path,
		boundary_bytes, library_rel_path, mime_type, seed_error, updated_at_ms
		FROM archive_seed_files`
	args := []any{}
	if trimmed := strings.TrimSpace(state); trimmed != "" {
		query += ` WHERE state = ?`
		args = append(args, trimmed)
	}
	query += ` ORDER BY updated_at_ms DESC LIMIT ?`
	args = append(args, limit)
	rows, err := s.db.SQL().QueryContext(ctx, query, args...)
	if err != nil {
		return nil, fmt.Errorf("archive store: list seed files: %w", err)
	}
	defer rows.Close()
	out := make([]SeedRecord, 0)
	for rows.Next() {
		var rec SeedRecord
		var updated int64
		if err := rows.Scan(&rec.ContentID, &rec.JobID, &rec.Identifier, &rec.InfoHash, &rec.FileIndex,
			&rec.TorrentPath, &rec.OffsetBytes, &rec.SizeBytes, &rec.MD5, &rec.SHA1, &rec.CRC32,
			&rec.State, &rec.BoundaryCachePath, &rec.BoundaryBytes, &rec.LibraryRelPath,
			&rec.MimeType, &rec.SeedError, &updated); err != nil {
			return nil, fmt.Errorf("archive store: scan seed file: %w", err)
		}
		rec.UpdatedAt = time.UnixMilli(updated).UTC()
		out = append(out, rec)
	}
	if err := rows.Err(); err != nil {
		return nil, err
	}
	return out, nil
}

// SetSeedFileState updates one mapping's state/error text.
func (s *Store) SetSeedFileState(ctx context.Context, contentID, infoHash string, fileIndex int, state, seedError string) error {
	if s == nil || s.db == nil || s.db.SQL() == nil {
		return errors.New("archive store: database is required")
	}
	_, err := s.db.SQL().ExecContext(ctx, `
		UPDATE archive_seed_files SET state = ?, seed_error = ?, updated_at_ms = ?
		WHERE content_id = ? AND info_hash = ? AND file_index = ?`,
		state, seedError, time.Now().UTC().UnixMilli(), contentID, strings.ToLower(strings.TrimSpace(infoHash)), fileIndex)
	if err != nil {
		return fmt.Errorf("archive store: set seed state: %w", err)
	}
	return nil
}

// DeleteSeedFilesByContentIDs removes mappings for content that was unpinned.
func (s *Store) DeleteSeedFilesByContentIDs(ctx context.Context, contentIDs []string) (int, error) {
	if s == nil || s.db == nil || s.db.SQL() == nil {
		return 0, errors.New("archive store: database is required")
	}
	total := 0
	for _, raw := range contentIDs {
		cid := strings.TrimSpace(raw)
		if cid == "" {
			continue
		}
		res, err := s.db.SQL().ExecContext(ctx, `DELETE FROM archive_seed_files WHERE content_id = ?`, cid)
		if err != nil {
			return total, fmt.Errorf("archive store: delete seed files: %w", err)
		}
		n, _ := res.RowsAffected()
		total += int(n)
	}
	return total, nil
}

// GetSeedFile returns one mapping; used by tests and diagnostics.
func (s *Store) GetSeedFile(ctx context.Context, contentID, infoHash string, fileIndex int) (SeedRecord, bool, error) {
	if s == nil || s.db == nil || s.db.SQL() == nil {
		return SeedRecord{}, false, errors.New("archive store: database is required")
	}
	var rec SeedRecord
	var updated int64
	err := s.db.SQL().QueryRowContext(ctx, `
		SELECT content_id, job_id, identifier, info_hash, file_index, torrent_path,
			offset_bytes, size_bytes, md5, sha1, crc32, state, boundary_cache_path,
			boundary_bytes, library_rel_path, mime_type, seed_error, updated_at_ms
		FROM archive_seed_files WHERE content_id = ? AND info_hash = ? AND file_index = ?`,
		contentID, strings.ToLower(strings.TrimSpace(infoHash)), fileIndex).Scan(
		&rec.ContentID, &rec.JobID, &rec.Identifier, &rec.InfoHash, &rec.FileIndex,
		&rec.TorrentPath, &rec.OffsetBytes, &rec.SizeBytes, &rec.MD5, &rec.SHA1, &rec.CRC32,
		&rec.State, &rec.BoundaryCachePath, &rec.BoundaryBytes, &rec.LibraryRelPath,
		&rec.MimeType, &rec.SeedError, &updated)
	if errors.Is(err, sql.ErrNoRows) {
		return SeedRecord{}, false, nil
	}
	if err != nil {
		return SeedRecord{}, false, err
	}
	rec.UpdatedAt = time.UnixMilli(updated).UTC()
	return rec, true, nil
}
