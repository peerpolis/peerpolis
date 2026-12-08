-- Milestone 20.3: YouTube Music source engine metadata cache and durable job ledger.
-- Additive only: no existing row, column, table or index is rewritten.

CREATE TABLE IF NOT EXISTS youtube_items (
    video_id         TEXT PRIMARY KEY,
    album_id         TEXT NOT NULL DEFAULT '',
    title            TEXT NOT NULL DEFAULT '',
    artist           TEXT NOT NULL DEFAULT '',
    album            TEXT NOT NULL DEFAULT '',
    track_no         INTEGER NOT NULL DEFAULT 0,
    disc_no          INTEGER NOT NULL DEFAULT 0,
    year             INTEGER NOT NULL DEFAULT 0,
    duration_ms      INTEGER NOT NULL DEFAULT 0,
    thumbnail_url    TEXT NOT NULL DEFAULT '',
    is_official_music INTEGER NOT NULL DEFAULT 0,
    formats_json     TEXT NOT NULL DEFAULT '[]',
    fetched_at_ms    INTEGER NOT NULL,
    expires_at_ms    INTEGER NOT NULL
);
CREATE INDEX IF NOT EXISTS idx_youtube_items_expires ON youtube_items(expires_at_ms);

CREATE TABLE IF NOT EXISTS youtube_jobs (
    job_id          TEXT PRIMARY KEY,
    target_kind     TEXT NOT NULL,              -- track|album
    target_id       TEXT NOT NULL,              -- video_id or album_id
    format_pref     TEXT NOT NULL,              -- m4a_or_opus|opus|m4a|bestaudio
    pin_kind        TEXT NOT NULL,              -- deliberate|auto_cache|prefetch
    selection_json  TEXT NOT NULL DEFAULT '[]',
    state           TEXT NOT NULL DEFAULT 'queued', -- queued|running|ready|partial|error|canceled|interrupted
    phase           TEXT NOT NULL DEFAULT 'queued', -- queued|resolving|downloading|verifying|remuxing|importing|done
    transfer_id     TEXT NOT NULL DEFAULT '',
    total_bytes     INTEGER NOT NULL DEFAULT 0,
    bytes_done      INTEGER NOT NULL DEFAULT 0,
    file_count      INTEGER NOT NULL DEFAULT 0,
    completed_count INTEGER NOT NULL DEFAULT 0,
    failed_count    INTEGER NOT NULL DEFAULT 0,
    seed            INTEGER NOT NULL DEFAULT 0,
    seed_state      TEXT NOT NULL DEFAULT '',
    error_code      TEXT NOT NULL DEFAULT '',
    error_text      TEXT NOT NULL DEFAULT '',
    attempts        INTEGER NOT NULL DEFAULT 0,
    staging_dir     TEXT NOT NULL DEFAULT '',
    created_at_ms   INTEGER NOT NULL,
    updated_at_ms   INTEGER NOT NULL,
    finished_at_ms  INTEGER NOT NULL DEFAULT 0
);
CREATE UNIQUE INDEX IF NOT EXISTS idx_youtube_jobs_active
    ON youtube_jobs(target_kind, target_id, format_pref, selection_json)
    WHERE state IN ('queued','running');
CREATE INDEX IF NOT EXISTS idx_youtube_jobs_state ON youtube_jobs(state, updated_at_ms DESC);

CREATE TABLE IF NOT EXISTS youtube_job_files (
    job_id       TEXT NOT NULL,
    video_id     TEXT NOT NULL,
    state        TEXT NOT NULL DEFAULT 'pending', -- pending|downloading|verifying|importing|imported|duplicate|failed|canceled
    title        TEXT NOT NULL DEFAULT '',
    artist       TEXT NOT NULL DEFAULT '',
    album        TEXT NOT NULL DEFAULT '',
    track_no     INTEGER NOT NULL DEFAULT 0,
    disc_no      INTEGER NOT NULL DEFAULT 0,
    year         INTEGER NOT NULL DEFAULT 0,
    duration_ms  INTEGER NOT NULL DEFAULT 0,
    format       TEXT NOT NULL DEFAULT '',
    mime_type    TEXT NOT NULL DEFAULT '',
    size_bytes   INTEGER NOT NULL DEFAULT 0,
    bytes_done   INTEGER NOT NULL DEFAULT 0,
    content_id   TEXT NOT NULL DEFAULT '',
    pieces_root  BLOB,
    rel_path     TEXT NOT NULL DEFAULT '',
    abs_path     TEXT NOT NULL DEFAULT '',
    pin_id       TEXT NOT NULL DEFAULT '',
    seed_state   TEXT NOT NULL DEFAULT '',
    error_code   TEXT NOT NULL DEFAULT '',
    error_text   TEXT NOT NULL DEFAULT '',
    updated_at_ms INTEGER NOT NULL DEFAULT 0,
    PRIMARY KEY (job_id, video_id)
);
CREATE INDEX IF NOT EXISTS idx_youtube_job_files_state ON youtube_job_files(job_id, state);
CREATE INDEX IF NOT EXISTS idx_youtube_job_files_video ON youtube_job_files(video_id, state);
