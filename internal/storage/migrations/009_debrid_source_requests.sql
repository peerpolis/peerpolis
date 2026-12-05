-- Milestone 18.1: Debrid Source Completion — persisted request/fill lifecycle.
-- Additive only: no existing table, row, column or index is rewritten.

CREATE TABLE IF NOT EXISTS debrid_source_requests (
    request_id           TEXT NOT NULL,
    role                 TEXT NOT NULL CHECK (role IN ('requester','owner')),
    state                TEXT NOT NULL,              -- QUEUED|FETCHING|VERIFIED|EXPIRED|FAILED|CANCELLED|REJECTED
    error_code           TEXT NOT NULL DEFAULT '',   -- closed category vocabulary only
    cancel_source        TEXT NOT NULL DEFAULT '',   -- '', 'requester', 'owner', 'restart'
    cancel_confirmed     INTEGER NOT NULL DEFAULT 0,
    provider_spend_stopped INTEGER NOT NULL DEFAULT 0,
    provider_spend_already_committed INTEGER NOT NULL DEFAULT 0,
    info_hash            TEXT NOT NULL,
    file_index           INTEGER NOT NULL,
    expected_size        INTEGER NOT NULL DEFAULT 0,
    file_path            TEXT NOT NULL DEFAULT '',   -- torrent-relative display path, never a local path
    file_size            INTEGER NOT NULL DEFAULT 0,
    mime_type            TEXT NOT NULL DEFAULT '',
    peer_id              TEXT NOT NULL DEFAULT '',   -- requester row: source peer; owner row: requester peer
    requester_user_id    TEXT NOT NULL DEFAULT '',   -- owner rows only
    requester_peer_id    TEXT NOT NULL DEFAULT '',   -- owner rows only
    fill_request_id      TEXT NOT NULL DEFAULT '',   -- requester row -> owner fill that serves it
    transfer_id          TEXT NOT NULL DEFAULT '',   -- owner rows only
    bytes_fetched        INTEGER NOT NULL DEFAULT 0,
    verified_bytes       INTEGER NOT NULL DEFAULT 0,
    retained_until_ms    INTEGER NOT NULL DEFAULT 0,
    created_at_ms        INTEGER NOT NULL,
    updated_at_ms        INTEGER NOT NULL,
    terminal_at_ms       INTEGER NOT NULL DEFAULT 0,
    fill_key             TEXT NOT NULL DEFAULT '',   -- lower(hash)||'|'||file_index
    PRIMARY KEY (request_id, role)
);

CREATE INDEX IF NOT EXISTS idx_debrid_source_role_updated
    ON debrid_source_requests(role, updated_at_ms DESC, request_id ASC);
CREATE INDEX IF NOT EXISTS idx_debrid_source_state
    ON debrid_source_requests(role, state, updated_at_ms DESC);
CREATE INDEX IF NOT EXISTS idx_debrid_source_hash
    ON debrid_source_requests(info_hash, file_index);
-- One active owner fill per (info_hash, file_index): mirrors the in-memory dedupe invariant.
CREATE UNIQUE INDEX IF NOT EXISTS idx_debrid_source_active_fill
    ON debrid_source_requests(fill_key)
    WHERE role = 'owner' AND state IN ('QUEUED','FETCHING','VERIFIED');
