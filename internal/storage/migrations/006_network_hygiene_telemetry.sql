-- Milestone 8: Bandwidth Governance Policy & Storage Hygiene Telemetry

CREATE TABLE IF NOT EXISTS bandwidth_policy (
    id                  INTEGER PRIMARY KEY CHECK (id = 1),
    global_upload_bps   INTEGER NOT NULL DEFAULT 0,
    global_download_bps INTEGER NOT NULL DEFAULT 0,
    schedules_json      TEXT NOT NULL DEFAULT '[]',
    updated_at          INTEGER NOT NULL DEFAULT 0
);

CREATE TABLE IF NOT EXISTS storage_hygiene_state (
    id                           INTEGER PRIMARY KEY CHECK (id = 1),
    last_gc_at                   INTEGER NOT NULL DEFAULT 0,
    last_gc_reclaimed_bytes      INTEGER NOT NULL DEFAULT 0,
    last_gc_reclaimed_files      INTEGER NOT NULL DEFAULT 0,
    last_audit_at                INTEGER NOT NULL DEFAULT 0,
    last_audit_corrupted_chunks  INTEGER NOT NULL DEFAULT 0,
    last_audit_repaired_chunks   INTEGER NOT NULL DEFAULT 0,
    last_audit_checked_files     INTEGER NOT NULL DEFAULT 0
);
