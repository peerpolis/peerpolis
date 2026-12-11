-- Milestone 35: Remote Control API & Headless Web UI (additive only).
-- Tokens are stored as domain-separated SHA-256 digests; the plaintext is never
-- persisted. The audit table deliberately has no foreign key to remote_tokens so
-- revoking (or pruning) a token can never delete its audit history.

CREATE TABLE IF NOT EXISTS remote_tokens (
    token_id     TEXT PRIMARY KEY,
    label        TEXT NOT NULL,
    token_hash   TEXT NOT NULL UNIQUE,
    hash_algo    TEXT NOT NULL DEFAULT 'sha256-v1',
    created_at   INTEGER NOT NULL,
    last_used_at INTEGER NOT NULL DEFAULT 0,
    expires_at   INTEGER NOT NULL DEFAULT 0,   -- 0 = never expires
    revoked_at   INTEGER NOT NULL DEFAULT 0    -- 0 = active
);

CREATE INDEX IF NOT EXISTS idx_remote_tokens_active
    ON remote_tokens(revoked_at, expires_at);

CREATE TABLE IF NOT EXISTS remote_control_audit (
    seq         INTEGER PRIMARY KEY AUTOINCREMENT,
    occurred_at INTEGER NOT NULL,
    token_id    TEXT NOT NULL,
    token_label TEXT NOT NULL,
    action      TEXT NOT NULL,
    target      TEXT NOT NULL DEFAULT '',      -- opaque id only, never a path or title
    result      TEXT NOT NULL,
    client_ip   TEXT NOT NULL DEFAULT ''
);

CREATE INDEX IF NOT EXISTS idx_remote_control_audit_seq
    ON remote_control_audit(seq);
