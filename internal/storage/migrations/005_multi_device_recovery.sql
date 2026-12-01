-- Milestone 7: Multi-Device Identity, Revocation Tombstones & Tier 1 Social Recovery Shares

CREATE TABLE IF NOT EXISTS devices (
    device_id      TEXT PRIMARY KEY,
    user_id        TEXT NOT NULL,
    device_name    TEXT NOT NULL,
    node_pub_key   BLOB NOT NULL,
    device_pub_key BLOB NOT NULL,
    status         TEXT NOT NULL DEFAULT 'active', -- 'active' | 'revoked'
    issued_at      INTEGER NOT NULL,
    expires_at     INTEGER NOT NULL DEFAULT 0,
    revoked_at     INTEGER NOT NULL DEFAULT 0,
    cert_bytes     BLOB NOT NULL
);
CREATE INDEX IF NOT EXISTS idx_devices_user_status ON devices(user_id, status);

CREATE TABLE IF NOT EXISTS revoked_devices (
    device_id       TEXT PRIMARY KEY,
    user_id         TEXT NOT NULL,
    node_pub_key    BLOB NOT NULL,
    device_pub_key  BLOB NOT NULL,
    revocation_id   TEXT NOT NULL UNIQUE,
    reason          TEXT NOT NULL DEFAULT '',
    revoked_at      INTEGER NOT NULL,
    raw_event_bytes BLOB NOT NULL
);
CREATE INDEX IF NOT EXISTS idx_revoked_devices_user ON revoked_devices(user_id);
CREATE INDEX IF NOT EXISTS idx_revoked_devices_node_pub ON revoked_devices(node_pub_key);
CREATE INDEX IF NOT EXISTS idx_revoked_devices_dev_pub ON revoked_devices(device_pub_key);

CREATE TABLE IF NOT EXISTS social_recovery_shares (
    recovery_id       TEXT NOT NULL,
    owner_user_id     TEXT NOT NULL,
    custodian_user_id TEXT NOT NULL,
    share_index       INTEGER NOT NULL,
    threshold         INTEGER NOT NULL,
    total_shares      INTEGER NOT NULL,
    created_at        INTEGER NOT NULL,
    raw_share_bytes   BLOB NOT NULL,
    PRIMARY KEY (recovery_id, custodian_user_id, share_index)
);
CREATE INDEX IF NOT EXISTS idx_social_shares_owner ON social_recovery_shares(owner_user_id, created_at DESC);
