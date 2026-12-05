-- Milestone 20: External HTTP source engine and archive.org provider.
-- Additive only: no existing row, column, table or index is rewritten.

CREATE TABLE IF NOT EXISTS archive_items (
    identifier       TEXT PRIMARY KEY,
    title            TEXT NOT NULL DEFAULT '',
    creator          TEXT NOT NULL DEFAULT '',
    mediatype        TEXT NOT NULL DEFAULT '',
    year             INTEGER NOT NULL DEFAULT 0,
    collections_json TEXT NOT NULL DEFAULT '[]',
    formats_json     TEXT NOT NULL DEFAULT '[]',
    item_size        INTEGER NOT NULL DEFAULT 0,
    files_count      INTEGER NOT NULL DEFAULT 0,
    has_torrent      INTEGER NOT NULL DEFAULT 0,
    torrent_stale    INTEGER NOT NULL DEFAULT 0,
    info_hash        TEXT NOT NULL DEFAULT '',
    restricted       INTEGER NOT NULL DEFAULT 0,
    dark             INTEGER NOT NULL DEFAULT 0,
    licence_url      TEXT NOT NULL DEFAULT '',
    rights           TEXT NOT NULL DEFAULT '',
    public_date      TEXT NOT NULL DEFAULT '',
    files_json       TEXT NOT NULL DEFAULT '[]',
    fetched_at       INTEGER NOT NULL,
    expires_at       INTEGER NOT NULL
);
CREATE INDEX IF NOT EXISTS idx_archive_items_expires ON archive_items(expires_at);

CREATE TABLE IF NOT EXISTS archive_jobs (
    job_id          TEXT PRIMARY KEY,
    identifier      TEXT NOT NULL,
    transport       TEXT NOT NULL,              -- torrent|http_file|http_zip
    pin_kind        TEXT NOT NULL,              -- deliberate|auto_cache
    selection_json  TEXT NOT NULL DEFAULT '[]',
    state           TEXT NOT NULL DEFAULT 'queued',
    transfer_id     TEXT NOT NULL DEFAULT '',
    total_bytes     INTEGER NOT NULL DEFAULT 0,
    bytes_done      INTEGER NOT NULL DEFAULT 0,
    file_count      INTEGER NOT NULL DEFAULT 0,
    completed_count INTEGER NOT NULL DEFAULT 0,
    failed_count    INTEGER NOT NULL DEFAULT 0,
    seed            INTEGER NOT NULL DEFAULT 0,
    seed_state      TEXT NOT NULL DEFAULT '',
    seed_bytes      INTEGER NOT NULL DEFAULT 0,
    error_code      TEXT NOT NULL DEFAULT '',
    error_text      TEXT NOT NULL DEFAULT '',
    staging_dir     TEXT NOT NULL DEFAULT '',
    cache_dir       TEXT NOT NULL DEFAULT '',
    created_at_ms   INTEGER NOT NULL,
    updated_at_ms   INTEGER NOT NULL,
    finished_at_ms  INTEGER NOT NULL DEFAULT 0
);
CREATE UNIQUE INDEX IF NOT EXISTS idx_archive_jobs_active
    ON archive_jobs(identifier, transport, selection_json)
    WHERE state IN ('queued','resolving','fetching','verifying','extracting','importing','seeding');
CREATE INDEX IF NOT EXISTS idx_archive_jobs_state ON archive_jobs(state, updated_at_ms DESC);

CREATE TABLE IF NOT EXISTS archive_job_files (
    job_id             TEXT NOT NULL,
    file_name          TEXT NOT NULL,
    state              TEXT NOT NULL DEFAULT 'pending',
    format             TEXT NOT NULL DEFAULT '',
    size_bytes         INTEGER NOT NULL DEFAULT 0,
    bytes_done         INTEGER NOT NULL DEFAULT 0,
    content_id         TEXT NOT NULL DEFAULT '',
    rel_path           TEXT NOT NULL DEFAULT '',
    abs_path           TEXT NOT NULL DEFAULT '',
    pin_id             TEXT NOT NULL DEFAULT '',
    seedable           INTEGER NOT NULL DEFAULT 0,
    seedability_reason TEXT NOT NULL DEFAULT '',
    seed_state         TEXT NOT NULL DEFAULT '',
    torrent_file_index INTEGER NOT NULL DEFAULT -1,
    error_code         TEXT NOT NULL DEFAULT '',
    error_text         TEXT NOT NULL DEFAULT '',
    updated_at_ms      INTEGER NOT NULL DEFAULT 0,
    PRIMARY KEY (job_id, file_name)
);
CREATE INDEX IF NOT EXISTS idx_archive_job_files_state ON archive_job_files(job_id, state);

CREATE TABLE IF NOT EXISTS archive_seed_files (
    content_id          TEXT NOT NULL,
    identifier          TEXT NOT NULL,
    info_hash           TEXT NOT NULL,
    file_index          INTEGER NOT NULL,
    torrent_path        TEXT NOT NULL,
    offset_bytes        INTEGER NOT NULL,
    size_bytes          INTEGER NOT NULL,
    md5                 TEXT NOT NULL DEFAULT '',
    sha1                TEXT NOT NULL DEFAULT '',
    crc32               TEXT NOT NULL DEFAULT '',
    state               TEXT NOT NULL,          -- mapped|boundary|seeding|stopped|failed
    boundary_cache_path TEXT NOT NULL DEFAULT '',
    boundary_bytes      INTEGER NOT NULL DEFAULT 0,
    updated_at_ms       INTEGER NOT NULL DEFAULT 0,
    PRIMARY KEY (content_id, info_hash, file_index)
);
CREATE INDEX IF NOT EXISTS idx_archive_seed_infohash ON archive_seed_files(info_hash, state);

-- Provenance for M20 library imports. Existing rows keep empty values; origin
-- remains a free string and archive imports use "archive_org".
ALTER TABLE library_items ADD COLUMN source_kind TEXT NOT NULL DEFAULT '';
ALTER TABLE library_items ADD COLUMN source_id TEXT NOT NULL DEFAULT '';
ALTER TABLE library_items ADD COLUMN source_path TEXT NOT NULL DEFAULT '';
ALTER TABLE library_items ADD COLUMN quality TEXT NOT NULL DEFAULT '';
ALTER TABLE library_items ADD COLUMN added_by TEXT NOT NULL DEFAULT '';
