package archive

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

// ErrActiveJobExists is returned by CreateJob/UpdateJob when a partial unique
// index collision proves that another non-terminal job already covers the same
// (identifier, transport, selection) tuple.
var ErrActiveJobExists = errors.New("archive: active job already exists")

// ErrJobNotFound is returned when a job row is required but absent.
var ErrJobNotFound = errors.New("archive: job not found")

// activeJobStates are the non-terminal states covered by the partial unique
// index idx_archive_jobs_active and by CountActiveJobs.
var activeJobStates = []JobState{
	JobQueued,
	JobResolving,
	JobFetching,
	JobVerifying,
	JobExtracting,
	JobImporting,
	JobSeeding,
}

// Store is the durable SQLite store for archive items, jobs and job files
// (migration 010_external_http_archive.sql).
type Store struct {
	db *storage.DB
}

// NewStore wraps an initialized daemon database.
func NewStore(db *storage.DB) *Store {
	return &Store{db: db}
}

// itemPayload is the JSON document kept in archive_items.files_json. Migration
// 010 has no dedicated columns for files, torrent/zip details, watch URL or
// provenance strings, so the full item payload is serialized here while the
// summary columns stay queryable.
type itemPayload struct {
	Files      []File      `json:"files"`
	Torrent    TorrentInfo `json:"torrent"`
	Zip        ZipInfo     `json:"zip"`
	LicenceURL string      `json:"licence_url,omitempty"`
	Rights     string      `json:"rights,omitempty"`
	PublicDate string      `json:"public_date,omitempty"`
	WatchURL   string      `json:"watch_url,omitempty"`
}

const storeItemColumns = `identifier, title, creator, mediatype, year,
	collections_json, formats_json, item_size, files_count, has_torrent,
	torrent_stale, info_hash, restricted, dark, licence_url, rights,
	public_date, files_json, fetched_at, expires_at`

// storeItemSelectColumns mirrors storeItemColumns without the cache-only
// timestamps, which Item does not carry.
const storeItemSelectColumns = `identifier, title, creator, mediatype, year,
	collections_json, formats_json, item_size, files_count, has_torrent,
	torrent_stale, info_hash, restricted, dark, licence_url, rights,
	public_date, files_json`

const storeJobColumns = `job_id, identifier, transport, pin_kind, selection_json,
	state, transfer_id, total_bytes, bytes_done, file_count, completed_count,
	failed_count, seed, seed_state, seed_bytes, error_code, error_text,
	staging_dir, cache_dir, created_at_ms, updated_at_ms, finished_at_ms`

const storeJobFileColumns = `job_id, file_name, state, format, size_bytes,
	bytes_done, content_id, rel_path, abs_path, pin_id, seedable,
	seedability_reason, seed_state, torrent_file_index, error_code,
	error_text, updated_at_ms`

type storeRowScanner interface {
	Scan(dest ...any) error
}

// UpsertItem inserts or refreshes one cached archive item. fetched_at is
// refreshed on every write; expires_at is supplied by the caller.
func (s *Store) UpsertItem(ctx context.Context, item Item, expiresAt time.Time) error {
	if s == nil || s.db == nil || s.db.SQL() == nil {
		return errors.New("archive store: database is required")
	}
	if strings.TrimSpace(item.Identifier) == "" {
		return errors.New("archive store: item identifier is required")
	}

	collections, err := storeEncodeStrings(item.Collections)
	if err != nil {
		return fmt.Errorf("archive store: encode collections for %s: %w", item.Identifier, err)
	}
	formats, err := storeEncodeStrings(item.Formats)
	if err != nil {
		return fmt.Errorf("archive store: encode formats for %s: %w", item.Identifier, err)
	}
	payload, err := json.Marshal(itemPayload{
		Files:      storeNonNilFiles(item.Files),
		Torrent:    item.Torrent,
		Zip:        item.Zip,
		LicenceURL: item.LicenceURL,
		Rights:     item.Rights,
		PublicDate: item.PublicDate,
		WatchURL:   item.WatchURL,
	})
	if err != nil {
		return fmt.Errorf("archive store: encode item %s: %w", item.Identifier, err)
	}

	now := time.Now().UTC()
	_, err = s.db.SQL().ExecContext(ctx,
		`INSERT INTO archive_items (`+storeItemColumns+`)
		 VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
		 ON CONFLICT(identifier) DO UPDATE SET
		     title = excluded.title,
		     creator = excluded.creator,
		     mediatype = excluded.mediatype,
		     year = excluded.year,
		     collections_json = excluded.collections_json,
		     formats_json = excluded.formats_json,
		     item_size = excluded.item_size,
		     files_count = excluded.files_count,
		     has_torrent = excluded.has_torrent,
		     torrent_stale = excluded.torrent_stale,
		     info_hash = excluded.info_hash,
		     restricted = excluded.restricted,
		     dark = excluded.dark,
		     licence_url = excluded.licence_url,
		     rights = excluded.rights,
		     public_date = excluded.public_date,
		     files_json = excluded.files_json,
		     fetched_at = excluded.fetched_at,
		     expires_at = excluded.expires_at`,
		item.Identifier,
		item.Title,
		item.Creator,
		item.MediaType,
		item.Year,
		collections,
		formats,
		item.ItemSize,
		item.FilesCount,
		storeBoolInt(item.Torrent.Available),
		storeBoolInt(item.Torrent.Stale),
		item.Torrent.InfoHash,
		storeBoolInt(item.Restricted),
		storeBoolInt(item.Dark),
		item.LicenceURL,
		item.Rights,
		item.PublicDate,
		string(payload),
		storeMillis(now),
		storeMillis(expiresAt),
	)
	if err != nil {
		return fmt.Errorf("archive store: upsert item %s: %w", item.Identifier, err)
	}
	return nil
}

// GetItem loads one cached archive item. The boolean is false when no row
// exists for identifier.
func (s *Store) GetItem(ctx context.Context, identifier string) (Item, bool, error) {
	if s == nil || s.db == nil || s.db.SQL() == nil {
		return Item{}, false, errors.New("archive store: database is required")
	}

	var (
		item            Item
		collectionsJSON string
		formatsJSON     string
		hasTorrent      int
		torrentStale    int
		restricted      int
		dark            int
		licenceURL      string
		rights          string
		publicDate      string
		filesJSON       string
	)
	err := s.db.SQL().QueryRowContext(ctx,
		`SELECT `+storeItemSelectColumns+` FROM archive_items WHERE identifier = ?`,
		identifier,
	).Scan(
		&item.Identifier,
		&item.Title,
		&item.Creator,
		&item.MediaType,
		&item.Year,
		&collectionsJSON,
		&formatsJSON,
		&item.ItemSize,
		&item.FilesCount,
		&hasTorrent,
		&torrentStale,
		&item.Torrent.InfoHash,
		&restricted,
		&dark,
		&licenceURL,
		&rights,
		&publicDate,
		&filesJSON,
	)
	if errors.Is(err, sql.ErrNoRows) {
		return Item{}, false, nil
	}
	if err != nil {
		return Item{}, false, fmt.Errorf("archive store: get item %s: %w", identifier, err)
	}
	if item.Collections, err = storeDecodeStrings(collectionsJSON); err != nil {
		return Item{}, false, fmt.Errorf("archive store: decode collections for %s: %w", identifier, err)
	}
	if item.Formats, err = storeDecodeStrings(formatsJSON); err != nil {
		return Item{}, false, fmt.Errorf("archive store: decode formats for %s: %w", identifier, err)
	}

	payload, err := storeDecodeItemPayload(filesJSON)
	if err != nil {
		return Item{}, false, fmt.Errorf("archive store: decode item %s: %w", identifier, err)
	}
	item.Files = payload.Files
	item.Torrent = payload.Torrent
	item.Zip = payload.Zip
	item.Restricted = storeIntBool(restricted)
	item.Dark = storeIntBool(dark)
	// The summary columns are authoritative for the fields they duplicate.
	item.Torrent.Available = storeIntBool(hasTorrent)
	item.Torrent.Stale = storeIntBool(torrentStale)
	item.LicenceURL = storeFirstNonEmpty(payload.LicenceURL, licenceURL)
	item.Rights = storeFirstNonEmpty(payload.Rights, rights)
	item.PublicDate = storeFirstNonEmpty(payload.PublicDate, publicDate)
	item.WatchURL = payload.WatchURL
	return item, true, nil
}

// CreateJob inserts one durable job. When job.Files is non-empty the initial
// per-file rows are written in the same transaction, so a started job is
// durable from its first write (later progress uses UpsertJobFile). It returns
// ErrActiveJobExists when the partial unique active index rejects a duplicate
// non-terminal job for the same (identifier, transport, selection) tuple.
func (s *Store) CreateJob(ctx context.Context, job Job) error {
	if s == nil || s.db == nil || s.db.SQL() == nil {
		return errors.New("archive store: database is required")
	}
	job.JobID = strings.TrimSpace(job.JobID)
	if job.JobID == "" {
		return errors.New("archive store: job id is required")
	}
	if strings.TrimSpace(job.Identifier) == "" {
		return errors.New("archive store: job identifier is required")
	}

	selection, err := storeEncodeStrings(job.Selection)
	if err != nil {
		return fmt.Errorf("archive store: encode selection for job %s: %w", job.JobID, err)
	}
	now := time.Now().UTC()
	createdAt := job.CreatedAt
	if createdAt.IsZero() {
		createdAt = now
	}
	updatedAt := job.UpdatedAt
	if updatedAt.IsZero() {
		updatedAt = createdAt
	}
	state := job.State
	if state == "" {
		state = JobQueued
	}

	tx, err := s.db.SQL().BeginTx(ctx, nil)
	if err != nil {
		return fmt.Errorf("archive store: create job %s: begin: %w", job.JobID, err)
	}
	defer func() { _ = tx.Rollback() }()

	_, err = tx.ExecContext(ctx,
		`INSERT INTO archive_jobs (`+storeJobColumns+`)
		 VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)`,
		job.JobID,
		job.Identifier,
		string(job.Transport),
		job.PinKind,
		selection,
		string(state),
		job.TransferID,
		job.TotalBytes,
		job.BytesDone,
		job.FileCount,
		job.CompletedCount,
		job.FailedCount,
		storeBoolInt(job.Seed),
		job.SeedState,
		job.SeedBytes,
		job.ErrorCode,
		job.ErrorText,
		job.StagingDir,
		job.CacheDir,
		storeMillis(createdAt),
		storeMillis(updatedAt),
		storeMillis(job.FinishedAt),
	)
	if err != nil {
		if storeIsActiveJobConflict(err) {
			return fmt.Errorf("archive store: create job %s: %w", job.JobID, ErrActiveJobExists)
		}
		return fmt.Errorf("archive store: create job %s: %w", job.JobID, err)
	}
	for _, f := range job.Files {
		if f.JobID == "" {
			f.JobID = job.JobID
		}
		if err := storeUpsertJobFile(ctx, tx, f); err != nil {
			return fmt.Errorf("archive store: create job %s: upsert file %s: %w", job.JobID, f.FileName, err)
		}
	}
	if err := tx.Commit(); err != nil {
		return fmt.Errorf("archive store: create job %s: commit: %w", job.JobID, err)
	}
	return nil
}

// UpdateJob rewrites every mutable column of an existing job. A zero CreatedAt
// preserves the stored creation timestamp; a zero UpdatedAt stamps now.
func (s *Store) UpdateJob(ctx context.Context, job Job) error {
	if s == nil || s.db == nil || s.db.SQL() == nil {
		return errors.New("archive store: database is required")
	}
	if job.JobID == "" {
		return errors.New("archive store: job id is required")
	}

	selection, err := storeEncodeStrings(job.Selection)
	if err != nil {
		return fmt.Errorf("archive store: encode selection for job %s: %w", job.JobID, err)
	}
	updatedAt := job.UpdatedAt
	if updatedAt.IsZero() {
		updatedAt = time.Now().UTC()
	}

	res, err := s.db.SQL().ExecContext(ctx,
		`UPDATE archive_jobs SET
		     identifier = ?,
		     transport = ?,
		     pin_kind = ?,
		     selection_json = ?,
		     state = ?,
		     transfer_id = ?,
		     total_bytes = ?,
		     bytes_done = ?,
		     file_count = ?,
		     completed_count = ?,
		     failed_count = ?,
		     seed = ?,
		     seed_state = ?,
		     seed_bytes = ?,
		     error_code = ?,
		     error_text = ?,
		     staging_dir = ?,
		     cache_dir = ?,
		     created_at_ms = CASE WHEN ? = 0 THEN created_at_ms ELSE ? END,
		     updated_at_ms = ?,
		     finished_at_ms = ?
		 WHERE job_id = ?`,
		job.Identifier,
		string(job.Transport),
		job.PinKind,
		selection,
		string(job.State),
		job.TransferID,
		job.TotalBytes,
		job.BytesDone,
		job.FileCount,
		job.CompletedCount,
		job.FailedCount,
		storeBoolInt(job.Seed),
		job.SeedState,
		job.SeedBytes,
		job.ErrorCode,
		job.ErrorText,
		job.StagingDir,
		job.CacheDir,
		storeMillis(job.CreatedAt),
		storeMillis(job.CreatedAt),
		storeMillis(updatedAt),
		storeMillis(job.FinishedAt),
		job.JobID,
	)
	if err != nil {
		if storeIsActiveJobConflict(err) {
			return fmt.Errorf("archive store: update job %s: %w", job.JobID, ErrActiveJobExists)
		}
		return fmt.Errorf("archive store: update job %s: %w", job.JobID, err)
	}
	affected, err := res.RowsAffected()
	if err != nil {
		return fmt.Errorf("archive store: update job %s: rows affected: %w", job.JobID, err)
	}
	if affected == 0 {
		return fmt.Errorf("archive store: update job %s: %w", job.JobID, ErrJobNotFound)
	}
	return nil
}

// GetJob loads one job without its per-file rows (use ListJobFiles).
func (s *Store) GetJob(ctx context.Context, jobID string) (Job, bool, error) {
	if s == nil || s.db == nil || s.db.SQL() == nil {
		return Job{}, false, errors.New("archive store: database is required")
	}
	job, err := scanStoreJob(s.db.SQL().QueryRowContext(ctx,
		`SELECT `+storeJobColumns+` FROM archive_jobs WHERE job_id = ?`, jobID))
	if errors.Is(err, sql.ErrNoRows) {
		return Job{}, false, nil
	}
	if err != nil {
		return Job{}, false, fmt.Errorf("archive store: get job %s: %w", jobID, err)
	}
	return job, true, nil
}

// ListJobs returns jobs ordered by updated_at_ms DESC, plus the total count for
// the same filter. An empty state lists every job. limit <= 0 lists all rows;
// offset < 0 is treated as zero.
func (s *Store) ListJobs(ctx context.Context, state string, limit, offset int) ([]Job, int, error) {
	if s == nil || s.db == nil || s.db.SQL() == nil {
		return nil, 0, errors.New("archive store: database is required")
	}
	if offset < 0 {
		offset = 0
	}

	where := ""
	var args []any
	if state != "" {
		where = " WHERE state = ?"
		args = append(args, state)
	}

	var total int
	if err := s.db.SQL().QueryRowContext(ctx,
		`SELECT COUNT(1) FROM archive_jobs`+where, args...,
	).Scan(&total); err != nil {
		return nil, 0, fmt.Errorf("archive store: count jobs: %w", err)
	}

	query := `SELECT ` + storeJobColumns + ` FROM archive_jobs` + where +
		` ORDER BY updated_at_ms DESC, job_id ASC`
	queryArgs := append([]any(nil), args...)
	if limit > 0 {
		query += ` LIMIT ? OFFSET ?`
		queryArgs = append(queryArgs, limit, offset)
	} else {
		query += ` LIMIT -1 OFFSET ?`
		queryArgs = append(queryArgs, offset)
	}

	rows, err := s.db.SQL().QueryContext(ctx, query, queryArgs...)
	if err != nil {
		return nil, 0, fmt.Errorf("archive store: list jobs: %w", err)
	}
	defer func() { _ = rows.Close() }()

	jobs := make([]Job, 0)
	for rows.Next() {
		job, err := scanStoreJob(rows)
		if err != nil {
			return nil, 0, fmt.Errorf("archive store: list jobs: scan: %w", err)
		}
		jobs = append(jobs, job)
	}
	if err := rows.Err(); err != nil {
		return nil, 0, fmt.Errorf("archive store: list jobs: rows: %w", err)
	}
	return jobs, total, nil
}

// UpsertJobFile inserts or refreshes one per-file job row.
func (s *Store) UpsertJobFile(ctx context.Context, f JobFile) error {
	if s == nil || s.db == nil || s.db.SQL() == nil {
		return errors.New("archive store: database is required")
	}
	if f.JobID == "" {
		return errors.New("archive store: job file: job id is required")
	}
	if f.FileName == "" {
		return errors.New("archive store: job file: file name is required")
	}
	if err := storeUpsertJobFile(ctx, s.db.SQL(), f); err != nil {
		return fmt.Errorf("archive store: upsert job file %s/%s: %w", f.JobID, f.FileName, err)
	}
	return nil
}

type storeExecer interface {
	ExecContext(ctx context.Context, query string, args ...any) (sql.Result, error)
}

func storeUpsertJobFile(ctx context.Context, exec storeExecer, f JobFile) error {
	if f.JobID == "" {
		return errors.New("job id is required")
	}
	if f.FileName == "" {
		return errors.New("file name is required")
	}
	state := f.State
	if state == "" {
		state = FilePending
	}
	updatedAt := f.UpdatedAt
	if updatedAt.IsZero() {
		updatedAt = time.Now().UTC()
	}

	_, err := exec.ExecContext(ctx,
		`INSERT INTO archive_job_files (`+storeJobFileColumns+`)
		 VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
		 ON CONFLICT(job_id, file_name) DO UPDATE SET
		     state = excluded.state,
		     format = excluded.format,
		     size_bytes = excluded.size_bytes,
		     bytes_done = excluded.bytes_done,
		     content_id = excluded.content_id,
		     rel_path = excluded.rel_path,
		     abs_path = excluded.abs_path,
		     pin_id = excluded.pin_id,
		     seedable = excluded.seedable,
		     seedability_reason = excluded.seedability_reason,
		     seed_state = excluded.seed_state,
		     torrent_file_index = excluded.torrent_file_index,
		     error_code = excluded.error_code,
		     error_text = excluded.error_text,
		     updated_at_ms = excluded.updated_at_ms`,
		f.JobID,
		f.FileName,
		string(state),
		f.Format,
		f.SizeBytes,
		f.BytesDone,
		f.ContentID,
		f.RelPath,
		f.AbsPath,
		f.PinID,
		storeBoolInt(f.Seedable),
		f.SeedabilityReason,
		f.SeedState,
		f.TorrentFileIndex,
		f.ErrorCode,
		f.ErrorText,
		storeMillis(updatedAt),
	)
	if err != nil {
		return err
	}
	return nil
}

// ListJobFiles returns every per-file row for jobID ordered by file name.
func (s *Store) ListJobFiles(ctx context.Context, jobID string) ([]JobFile, error) {
	if s == nil || s.db == nil || s.db.SQL() == nil {
		return nil, errors.New("archive store: database is required")
	}
	rows, err := s.db.SQL().QueryContext(ctx,
		`SELECT `+storeJobFileColumns+` FROM archive_job_files
		 WHERE job_id = ? ORDER BY file_name ASC`, jobID)
	if err != nil {
		return nil, fmt.Errorf("archive store: list job files %s: %w", jobID, err)
	}
	defer func() { _ = rows.Close() }()

	files := make([]JobFile, 0)
	for rows.Next() {
		f, err := scanStoreJobFile(rows)
		if err != nil {
			return nil, fmt.Errorf("archive store: list job files %s: scan: %w", jobID, err)
		}
		files = append(files, f)
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("archive store: list job files %s: rows: %w", jobID, err)
	}
	return files, nil
}

// DeleteJob removes one job and its per-file rows. It is idempotent.
func (s *Store) DeleteJob(ctx context.Context, jobID string) error {
	if s == nil || s.db == nil || s.db.SQL() == nil {
		return errors.New("archive store: database is required")
	}
	tx, err := s.db.SQL().BeginTx(ctx, nil)
	if err != nil {
		return fmt.Errorf("archive store: delete job %s: begin: %w", jobID, err)
	}
	defer func() { _ = tx.Rollback() }()

	if _, err := tx.ExecContext(ctx,
		`DELETE FROM archive_job_files WHERE job_id = ?`, jobID); err != nil {
		return fmt.Errorf("archive store: delete job %s: delete files: %w", jobID, err)
	}
	if _, err := tx.ExecContext(ctx,
		`DELETE FROM archive_jobs WHERE job_id = ?`, jobID); err != nil {
		return fmt.Errorf("archive store: delete job %s: delete job: %w", jobID, err)
	}
	if err := tx.Commit(); err != nil {
		return fmt.Errorf("archive store: delete job %s: commit: %w", jobID, err)
	}
	return nil
}

// CountActiveJobs counts non-terminal jobs (the states covered by the partial
// unique active index).
func (s *Store) CountActiveJobs(ctx context.Context) (int, error) {
	if s == nil || s.db == nil || s.db.SQL() == nil {
		return 0, errors.New("archive store: database is required")
	}
	placeholders, args := storeActiveStateFilter()
	var count int
	if err := s.db.SQL().QueryRowContext(ctx,
		`SELECT COUNT(1) FROM archive_jobs WHERE state IN (`+placeholders+`)`, args...,
	).Scan(&count); err != nil {
		return 0, fmt.Errorf("archive store: count active jobs: %w", err)
	}
	return count, nil
}

// MarkInterrupted transitions every non-terminal job to interrupted (daemon
// restart recovery) and returns the number of rows changed. It is idempotent.
func (s *Store) MarkInterrupted(ctx context.Context) (int, error) {
	if s == nil || s.db == nil || s.db.SQL() == nil {
		return 0, errors.New("archive store: database is required")
	}
	placeholders, args := storeActiveStateFilter()
	queryArgs := make([]any, 0, len(args)+2)
	queryArgs = append(queryArgs, string(JobInterrupted), storeMillis(time.Now().UTC()))
	queryArgs = append(queryArgs, args...)

	res, err := s.db.SQL().ExecContext(ctx,
		`UPDATE archive_jobs SET state = ?, updated_at_ms = ?
		 WHERE state IN (`+placeholders+`)`, queryArgs...)
	if err != nil {
		return 0, fmt.Errorf("archive store: mark interrupted: %w", err)
	}
	affected, err := res.RowsAffected()
	if err != nil {
		return 0, fmt.Errorf("archive store: mark interrupted: rows affected: %w", err)
	}
	return int(affected), nil
}

func scanStoreJob(scanner storeRowScanner) (Job, error) {
	var (
		job           Job
		transport     string
		selectionJSON string
		state         string
		seed          int
		createdAtMS   int64
		updatedAtMS   int64
		finishedAtMS  int64
	)
	if err := scanner.Scan(
		&job.JobID,
		&job.Identifier,
		&transport,
		&job.PinKind,
		&selectionJSON,
		&state,
		&job.TransferID,
		&job.TotalBytes,
		&job.BytesDone,
		&job.FileCount,
		&job.CompletedCount,
		&job.FailedCount,
		&seed,
		&job.SeedState,
		&job.SeedBytes,
		&job.ErrorCode,
		&job.ErrorText,
		&job.StagingDir,
		&job.CacheDir,
		&createdAtMS,
		&updatedAtMS,
		&finishedAtMS,
	); err != nil {
		return Job{}, err
	}
	selection, err := storeDecodeStrings(selectionJSON)
	if err != nil {
		return Job{}, fmt.Errorf("decode selection: %w", err)
	}
	job.Transport = TransportKind(transport)
	job.State = JobState(state)
	job.Selection = selection
	job.Seed = storeIntBool(seed)
	job.CreatedAt = storeFromMillis(createdAtMS)
	job.UpdatedAt = storeFromMillis(updatedAtMS)
	job.FinishedAt = storeFromMillis(finishedAtMS)
	return job, nil
}

func scanStoreJobFile(scanner storeRowScanner) (JobFile, error) {
	var (
		f           JobFile
		state       string
		seedable    int
		updatedAtMS int64
	)
	if err := scanner.Scan(
		&f.JobID,
		&f.FileName,
		&state,
		&f.Format,
		&f.SizeBytes,
		&f.BytesDone,
		&f.ContentID,
		&f.RelPath,
		&f.AbsPath,
		&f.PinID,
		&seedable,
		&f.SeedabilityReason,
		&f.SeedState,
		&f.TorrentFileIndex,
		&f.ErrorCode,
		&f.ErrorText,
		&updatedAtMS,
	); err != nil {
		return JobFile{}, err
	}
	f.State = FileState(state)
	f.Seedable = storeIntBool(seedable)
	f.UpdatedAt = storeFromMillis(updatedAtMS)
	return f, nil
}

// storeDecodeItemPayload accepts both the object payload written by UpsertItem
// and the migration default '[]' (or a bare JSON array of files), so rows
// created by older code paths still decode.
func storeDecodeItemPayload(raw string) (itemPayload, error) {
	var payload itemPayload
	trimmed := strings.TrimSpace(raw)
	if trimmed == "" {
		return payload, nil
	}
	if strings.HasPrefix(trimmed, "[") {
		if err := json.Unmarshal([]byte(trimmed), &payload.Files); err != nil {
			return itemPayload{}, err
		}
		return payload, nil
	}
	if err := json.Unmarshal([]byte(trimmed), &payload); err != nil {
		return itemPayload{}, err
	}
	return payload, nil
}

func storeEncodeStrings(values []string) (string, error) {
	if values == nil {
		return "[]", nil
	}
	encoded, err := json.Marshal(values)
	if err != nil {
		return "", err
	}
	return string(encoded), nil
}

func storeDecodeStrings(raw string) ([]string, error) {
	trimmed := strings.TrimSpace(raw)
	if trimmed == "" || trimmed == "null" {
		return []string{}, nil
	}
	var values []string
	if err := json.Unmarshal([]byte(trimmed), &values); err != nil {
		return nil, err
	}
	if values == nil {
		values = []string{}
	}
	return values, nil
}

func storeNonNilFiles(files []File) []File {
	if files == nil {
		return []File{}
	}
	return files
}

func storeActiveStateFilter() (string, []any) {
	placeholders := make([]string, len(activeJobStates))
	args := make([]any, len(activeJobStates))
	for i, state := range activeJobStates {
		placeholders[i] = "?"
		args[i] = string(state)
	}
	return strings.Join(placeholders, ","), args
}

// storeIsActiveJobConflict reports whether err is the unique-constraint
// violation produced by idx_archive_jobs_active.
func storeIsActiveJobConflict(err error) bool {
	if err == nil {
		return false
	}
	msg := strings.ToLower(err.Error())
	if !strings.Contains(msg, "unique constraint failed") {
		return false
	}
	return strings.Contains(msg, "idx_archive_jobs_active") ||
		strings.Contains(msg, "archive_jobs.identifier")
}

func storeMillis(t time.Time) int64 {
	if t.IsZero() {
		return 0
	}
	return t.UTC().UnixMilli()
}

func storeFromMillis(ms int64) time.Time {
	if ms <= 0 {
		return time.Time{}
	}
	return time.UnixMilli(ms).UTC()
}

func storeBoolInt(v bool) int {
	if v {
		return 1
	}
	return 0
}

func storeIntBool(v int) bool {
	return v != 0
}

func storeFirstNonEmpty(primary, fallback string) string {
	if primary != "" {
		return primary
	}
	return fallback
}
