package youtubesource

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"strings"
	"time"

	"github.com/peerpolis/peerpolis/internal/storage"
)

// Store is the durable SQLite store for YouTube metadata cache, jobs, and files
// (migration 012_youtube_source.sql).
type Store struct {
	db *storage.DB
}

// NewStore constructs a Store backed by the daemon database.
func NewStore(db *storage.DB) *Store {
	return &Store{db: db}
}

// UpsertItem caches sanitized video metadata (never queries or stream URLs).
func (s *Store) UpsertItem(ctx context.Context, cand Candidate, expiresAt time.Time) error {
	if s == nil || s.db == nil || s.db.SQL() == nil {
		return errors.New("youtube store: database is required")
	}
	if cand.VideoID == "" {
		return errors.New("youtube store: video_id is required")
	}
	formatsJSON, err := json.Marshal(nonNilStrings(cand.AvailableFormats))
	if err != nil {
		return err
	}
	now := time.Now().UTC()
	_, err = s.db.SQL().ExecContext(ctx, `
		INSERT INTO youtube_items (
			video_id, album_id, title, artist, album, track_no, disc_no, year,
			duration_ms, thumbnail_url, is_official_music, video_type, official_album,
			formats_json, fetched_at_ms, expires_at_ms
		) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
		ON CONFLICT(video_id) DO UPDATE SET
			album_id = excluded.album_id,
			title = excluded.title,
			artist = excluded.artist,
			album = excluded.album,
			track_no = excluded.track_no,
			disc_no = excluded.disc_no,
			year = excluded.year,
			duration_ms = excluded.duration_ms,
			thumbnail_url = excluded.thumbnail_url,
			is_official_music = excluded.is_official_music,
			video_type = excluded.video_type,
			official_album = excluded.official_album,
			formats_json = excluded.formats_json,
			fetched_at_ms = excluded.fetched_at_ms,
			expires_at_ms = excluded.expires_at_ms`,
		cand.VideoID, cand.AlbumID, cand.Title, cand.Artist, cand.Album,
		cand.TrackNo, cand.DiscNo, cand.Year, cand.DurationMS, cand.ThumbnailURL,
		boolInt(cand.IsOfficialMusic), cand.VideoType, boolInt(cand.OfficialAlbum),
		string(formatsJSON), now.UnixMilli(), expiresAt.UTC().UnixMilli(),
	)
	return err
}

// GetItem returns a non-expired cached Candidate if present.
func (s *Store) GetItem(ctx context.Context, videoID string, now time.Time) (Candidate, bool, error) {
	if s == nil || s.db == nil || s.db.SQL() == nil {
		return Candidate{}, false, nil
	}
	var c Candidate
	var official, officialAlb int
	var formatsRaw string
	var expiresMS int64
	err := s.db.SQL().QueryRowContext(ctx, `
		SELECT video_id, album_id, title, artist, album, track_no, disc_no, year,
		       duration_ms, thumbnail_url, is_official_music, video_type, official_album,
		       formats_json, expires_at_ms
		FROM youtube_items WHERE video_id = ?`, videoID).
		Scan(&c.VideoID, &c.AlbumID, &c.Title, &c.Artist, &c.Album, &c.TrackNo, &c.DiscNo,
			&c.Year, &c.DurationMS, &c.ThumbnailURL, &official, &c.VideoType, &officialAlb,
			&formatsRaw, &expiresMS)
	if errors.Is(err, sql.ErrNoRows) {
		return Candidate{}, false, nil
	}
	if err != nil {
		return Candidate{}, false, err
	}
	if expiresMS > 0 && now.UTC().UnixMilli() > expiresMS {
		return Candidate{}, false, nil
	}
	c.IsOfficialMusic = official != 0
	c.OfficialAlbum = officialAlb != 0
	_ = json.Unmarshal([]byte(formatsRaw), &c.AvailableFormats)
	return c, true, nil
}

// CreateJob persists a new job and its initial file rows inside one transaction.
// Returns ErrActiveJob if the partial unique index detects an active duplicate.
func (s *Store) CreateJob(ctx context.Context, job Job) error {
	if s == nil || s.db == nil || s.db.SQL() == nil {
		return errors.New("youtube store: database is required")
	}
	selJSON, err := json.Marshal(nonNilStrings(job.Selection))
	if err != nil {
		return err
	}
	tx, err := s.db.SQL().BeginTx(ctx, nil)
	if err != nil {
		return err
	}
	defer func() { _ = tx.Rollback() }()

	_, err = tx.ExecContext(ctx, `
		INSERT INTO youtube_jobs (
			job_id, target_kind, target_id, format_pref, pin_kind, selection_json,
			state, phase, transfer_id, total_bytes, bytes_done, file_count,
			completed_count, failed_count, seed, seed_state, error_code, error_text,
			attempts, staging_dir, created_at_ms, updated_at_ms, finished_at_ms
		) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)`,
		job.JobID, job.TargetKind, job.TargetID, job.FormatPref, job.PinKind, string(selJSON),
		string(job.State), string(job.Phase), job.TransferID, job.TotalBytes, job.BytesDone,
		job.FileCount, job.CompletedCount, job.FailedCount, boolInt(job.Seed), job.SeedState,
		job.ErrorCode, redactText(job.ErrorText), job.Attempts, job.StagingDir,
		timeMillis(job.CreatedAt), timeMillis(job.UpdatedAt), timeMillis(job.FinishedAt),
	)
	if err != nil {
		if isUniqueConstraintError(err) {
			return ErrActiveJob
		}
		return fmt.Errorf("youtube store: create job: %w", err)
	}

	for _, f := range job.Files {
		if err := upsertJobFileTx(ctx, tx, f); err != nil {
			return err
		}
	}
	return tx.Commit()
}

// FindActiveJob looks up the matching active job for (targetKind, targetID, formatPref, selection).
func (s *Store) FindActiveJob(ctx context.Context, targetKind, targetID, formatPref string, selection []string) (Job, bool, error) {
	if s == nil || s.db == nil || s.db.SQL() == nil {
		return Job{}, false, nil
	}
	selJSON, err := json.Marshal(nonNilStrings(selection))
	if err != nil {
		return Job{}, false, err
	}
	row := s.db.SQL().QueryRowContext(ctx, `
		SELECT job_id, target_kind, target_id, format_pref, pin_kind, selection_json,
		       state, phase, transfer_id, total_bytes, bytes_done, file_count,
		       completed_count, failed_count, seed, seed_state, error_code, error_text,
		       attempts, staging_dir, created_at_ms, updated_at_ms, finished_at_ms
		FROM youtube_jobs
		WHERE target_kind = ? AND target_id = ? AND format_pref = ? AND selection_json = ?
		  AND state IN ('queued','running')
		LIMIT 1`, targetKind, targetID, formatPref, string(selJSON))
	job, ok, err := scanJob(row)
	if err != nil || !ok {
		return job, ok, err
	}
	if files, ferr := s.ListJobFiles(ctx, job.JobID); ferr == nil {
		job.Files = files
	}
	return job, true, nil
}

// UpdateJob updates job progress/state columns.
func (s *Store) UpdateJob(ctx context.Context, job Job) error {
	if s == nil || s.db == nil || s.db.SQL() == nil {
		return errors.New("youtube store: database is required")
	}
	_, err := s.db.SQL().ExecContext(ctx, `
		UPDATE youtube_jobs SET
			pin_kind = ?, state = ?, phase = ?, transfer_id = ?, total_bytes = ?, bytes_done = ?,
			file_count = ?, completed_count = ?, failed_count = ?, seed = ?, seed_state = ?,
			error_code = ?, error_text = ?, attempts = ?, staging_dir = ?,
			updated_at_ms = ?, finished_at_ms = ?
		WHERE job_id = ?`,
		job.PinKind, string(job.State), string(job.Phase), job.TransferID, job.TotalBytes, job.BytesDone,
		job.FileCount, job.CompletedCount, job.FailedCount, boolInt(job.Seed), job.SeedState,
		job.ErrorCode, redactText(job.ErrorText), job.Attempts, job.StagingDir,
		timeMillis(job.UpdatedAt), timeMillis(job.FinishedAt), job.JobID,
	)
	return err
}

// UpsertJobFile persists or refreshes one job file row.
func (s *Store) UpsertJobFile(ctx context.Context, f JobFile) error {
	if s == nil || s.db == nil || s.db.SQL() == nil {
		return errors.New("youtube store: database is required")
	}
	return upsertJobFileTx(ctx, s.db.SQL(), f)
}

type sqlExecer interface {
	ExecContext(ctx context.Context, query string, args ...any) (sql.Result, error)
}

func upsertJobFileTx(ctx context.Context, ex sqlExecer, f JobFile) error {
	var pieces any
	if len(f.PiecesRoot) > 0 {
		pieces = f.PiecesRoot
	}
	_, err := ex.ExecContext(ctx, `
		INSERT INTO youtube_job_files (
			job_id, video_id, state, title, artist, album, track_no, disc_no, year,
			duration_ms, format, mime_type, size_bytes, bytes_done, content_id,
			pieces_root, rel_path, abs_path, pin_id, seed_state, error_code, error_text, updated_at_ms
		) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
		ON CONFLICT(job_id, video_id) DO UPDATE SET
			state = excluded.state,
			title = excluded.title,
			artist = excluded.artist,
			album = excluded.album,
			track_no = excluded.track_no,
			disc_no = excluded.disc_no,
			year = excluded.year,
			duration_ms = excluded.duration_ms,
			format = excluded.format,
			mime_type = excluded.mime_type,
			size_bytes = excluded.size_bytes,
			bytes_done = excluded.bytes_done,
			content_id = excluded.content_id,
			pieces_root = excluded.pieces_root,
			rel_path = excluded.rel_path,
			abs_path = excluded.abs_path,
			pin_id = excluded.pin_id,
			seed_state = excluded.seed_state,
			error_code = excluded.error_code,
			error_text = excluded.error_text,
			updated_at_ms = excluded.updated_at_ms`,
		f.JobID, f.VideoID, string(f.State), f.Title, f.Artist, f.Album, f.TrackNo, f.DiscNo, f.Year,
		f.DurationMS, f.Format, f.MimeType, f.SizeBytes, f.BytesDone, f.ContentID,
		pieces, f.RelPath, f.AbsPath, f.PinID, f.SeedState, f.ErrorCode, redactText(f.ErrorText),
		timeMillis(f.UpdatedAt),
	)
	return err
}

// GetJob loads one job by ID.
func (s *Store) GetJob(ctx context.Context, jobID string) (Job, bool, error) {
	if s == nil || s.db == nil || s.db.SQL() == nil {
		return Job{}, false, nil
	}
	row := s.db.SQL().QueryRowContext(ctx, `
		SELECT job_id, target_kind, target_id, format_pref, pin_kind, selection_json,
		       state, phase, transfer_id, total_bytes, bytes_done, file_count,
		       completed_count, failed_count, seed, seed_state, error_code, error_text,
		       attempts, staging_dir, created_at_ms, updated_at_ms, finished_at_ms
		FROM youtube_jobs WHERE job_id = ?`, jobID)
	return scanJob(row)
}

// ListJobFiles loads all file rows for jobID.
func (s *Store) ListJobFiles(ctx context.Context, jobID string) ([]JobFile, error) {
	if s == nil || s.db == nil || s.db.SQL() == nil {
		return nil, nil
	}
	rows, err := s.db.SQL().QueryContext(ctx, `
		SELECT job_id, video_id, state, title, artist, album, track_no, disc_no, year,
		       duration_ms, format, mime_type, size_bytes, bytes_done, content_id,
		       pieces_root, rel_path, abs_path, pin_id, seed_state, error_code, error_text, updated_at_ms
		FROM youtube_job_files WHERE job_id = ?
		ORDER BY disc_no ASC, track_no ASC, video_id ASC`, jobID)
	if err != nil {
		return nil, err
	}
	defer func() { _ = rows.Close() }()
	out := make([]JobFile, 0)
	for rows.Next() {
		var f JobFile
		var state string
		var updated int64
		if err := rows.Scan(&f.JobID, &f.VideoID, &state, &f.Title, &f.Artist, &f.Album,
			&f.TrackNo, &f.DiscNo, &f.Year, &f.DurationMS, &f.Format, &f.MimeType,
			&f.SizeBytes, &f.BytesDone, &f.ContentID, &f.PiecesRoot, &f.RelPath,
			&f.AbsPath, &f.PinID, &f.SeedState, &f.ErrorCode, &f.ErrorText, &updated); err != nil {
			return nil, err
		}
		f.State = FileState(state)
		if updated > 0 {
			f.UpdatedAt = time.UnixMilli(updated).UTC()
		}
		out = append(out, f)
	}
	return out, rows.Err()
}

// ListJobs lists jobs ordered by update time descending, optionally filtered by state.
func (s *Store) ListJobs(ctx context.Context, state string, limit, offset int) ([]Job, int, error) {
	if s == nil || s.db == nil || s.db.SQL() == nil {
		return nil, 0, nil
	}
	if limit <= 0 || limit > 200 {
		limit = 50
	}
	if offset < 0 {
		offset = 0
	}
	where := ""
	args := make([]any, 0, 3)
	if st := strings.ToLower(strings.TrimSpace(state)); st != "" {
		where = " WHERE state = ?"
		args = append(args, st)
	}
	var total int
	if err := s.db.SQL().QueryRowContext(ctx, "SELECT COUNT(*) FROM youtube_jobs"+where, args...).Scan(&total); err != nil {
		return nil, 0, err
	}
	args = append(args, limit, offset)
	rows, err := s.db.SQL().QueryContext(ctx, `
		SELECT job_id, target_kind, target_id, format_pref, pin_kind, selection_json,
		       state, phase, transfer_id, total_bytes, bytes_done, file_count,
		       completed_count, failed_count, seed, seed_state, error_code, error_text,
		       attempts, staging_dir, created_at_ms, updated_at_ms, finished_at_ms
		FROM youtube_jobs`+where+` ORDER BY updated_at_ms DESC LIMIT ? OFFSET ?`, args...)
	if err != nil {
		return nil, 0, err
	}
	defer func() { _ = rows.Close() }()
	out := make([]Job, 0)
	for rows.Next() {
		j, ok, serr := scanJob(rows)
		if serr != nil {
			return nil, 0, serr
		}
		if ok {
			out = append(out, j)
		}
	}
	return out, total, rows.Err()
}

// DeleteJob deletes one job and its file rows.
func (s *Store) DeleteJob(ctx context.Context, jobID string) error {
	if s == nil || s.db == nil || s.db.SQL() == nil {
		return nil
	}
	tx, err := s.db.SQL().BeginTx(ctx, nil)
	if err != nil {
		return err
	}
	defer func() { _ = tx.Rollback() }()
	if _, err := tx.ExecContext(ctx, `DELETE FROM youtube_job_files WHERE job_id = ?`, jobID); err != nil {
		return err
	}
	if _, err := tx.ExecContext(ctx, `DELETE FROM youtube_jobs WHERE job_id = ?`, jobID); err != nil {
		return err
	}
	return tx.Commit()
}

// RecoverInterrupted marks stale queued/running jobs left over from a previous
// daemon run as interrupted and returns their staging directories for cleanup.
func (s *Store) RecoverInterrupted(ctx context.Context, now time.Time) ([]string, error) {
	if s == nil || s.db == nil || s.db.SQL() == nil {
		return nil, nil
	}
	rows, err := s.db.SQL().QueryContext(ctx, `
		SELECT staging_dir FROM youtube_jobs WHERE state IN ('queued','running') AND staging_dir != ''`)
	if err != nil {
		return nil, err
	}
	var dirs []string
	for rows.Next() {
		var d string
		if serr := rows.Scan(&d); serr == nil && d != "" {
			dirs = append(dirs, d)
		}
	}
	_ = rows.Close()

	nowMS := now.UTC().UnixMilli()
	if _, err := s.db.SQL().ExecContext(ctx, `
		UPDATE youtube_jobs
		SET state = 'interrupted', phase = 'done', error_code = 'daemon_restarted',
		    error_text = 'Job was interrupted by daemon restart.', updated_at_ms = ?
		WHERE state IN ('queued','running')`, nowMS); err != nil {
		return dirs, err
	}
	_, _ = s.db.SQL().ExecContext(ctx, `
		UPDATE youtube_job_files
		SET state = 'failed', error_code = 'daemon_restarted',
		    error_text = 'Job was interrupted by daemon restart.', updated_at_ms = ?
		WHERE state IN ('pending','downloading','verifying','importing')`, nowMS)
	return dirs, nil
}

// FindContentByVideoID returns the latest content_id recorded for videoID across
// completed YouTube job files whose library item is still marked present.
func (s *Store) FindContentByVideoID(ctx context.Context, videoID string) (contentID string, ok bool, err error) {
	if s == nil || s.db == nil || s.db.SQL() == nil {
		return "", false, nil
	}
	err = s.db.SQL().QueryRowContext(ctx, `
		SELECT f.content_id
		FROM youtube_job_files f
		JOIN library_items li ON li.content_id = f.content_id
		WHERE f.video_id = ? AND f.state IN ('imported','duplicate') AND f.content_id != '' AND li.state = 'present'
		ORDER BY f.updated_at_ms DESC LIMIT 1`, videoID).Scan(&contentID)
	if errors.Is(err, sql.ErrNoRows) {
		return "", false, nil
	}
	if err != nil {
		return "", false, err
	}
	return contentID, true, nil
}

// CountJobsByState counts jobs in the specified state.
func (s *Store) CountJobsByState(ctx context.Context, state JobState) (uint64, error) {
	if s == nil || s.db == nil || s.db.SQL() == nil {
		return 0, nil
	}
	var count uint64
	err := s.db.SQL().QueryRowContext(ctx, `SELECT COUNT(*) FROM youtube_jobs WHERE state = ?`, string(state)).Scan(&count)
	return count, err
}

type rowScanner interface {
	Scan(dest ...any) error
}

func scanJob(r rowScanner) (Job, bool, error) {
	var j Job
	var selJSON, state, phase string
	var seed int
	var createdMS, updatedMS, finishedMS int64
	err := r.Scan(
		&j.JobID, &j.TargetKind, &j.TargetID, &j.FormatPref, &j.PinKind, &selJSON,
		&state, &phase, &j.TransferID, &j.TotalBytes, &j.BytesDone, &j.FileCount,
		&j.CompletedCount, &j.FailedCount, &seed, &j.SeedState, &j.ErrorCode, &j.ErrorText,
		&j.Attempts, &j.StagingDir, &createdMS, &updatedMS, &finishedMS,
	)
	if errors.Is(err, sql.ErrNoRows) {
		return Job{}, false, nil
	}
	if err != nil {
		return Job{}, false, err
	}
	j.State = JobState(state)
	j.Phase = JobPhase(phase)
	j.Seed = seed != 0
	_ = json.Unmarshal([]byte(selJSON), &j.Selection)
	if createdMS > 0 {
		j.CreatedAt = time.UnixMilli(createdMS).UTC()
	}
	if updatedMS > 0 {
		j.UpdatedAt = time.UnixMilli(updatedMS).UTC()
	}
	if finishedMS > 0 {
		j.FinishedAt = time.UnixMilli(finishedMS).UTC()
	}
	return j, true, nil
}

func isUniqueConstraintError(err error) bool {
	if err == nil {
		return false
	}
	msg := strings.ToLower(err.Error())
	return strings.Contains(msg, "unique constraint") || strings.Contains(msg, "constraint failed")
}

func nonNilStrings(s []string) []string {
	if s == nil {
		return []string{}
	}
	return s
}

func boolInt(b bool) int {
	if b {
		return 1
	}
	return 0
}

func timeMillis(t time.Time) int64 {
	if t.IsZero() {
		return 0
	}
	return t.UTC().UnixMilli()
}
