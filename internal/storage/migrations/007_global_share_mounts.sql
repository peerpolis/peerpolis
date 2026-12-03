-- Milestone 12: Global Shared Folders (Per-Group Overrides) & Storage Ownership
-- Additive only: no existing row, column, table or index is rewritten.

CREATE TABLE IF NOT EXISTS global_share_mounts (
    global_share_id        TEXT PRIMARY KEY,               -- hex(SHA-256("global-share|" || clean_abs_path))[:16]
    local_path             TEXT NOT NULL UNIQUE,           -- cleaned, symlink-resolved absolute path
    title                  TEXT NOT NULL DEFAULT '',
    request_proactive_seed INTEGER NOT NULL DEFAULT 0,
    created_at             INTEGER NOT NULL,               -- also pins derived manifest CreatedAt
    updated_at             INTEGER NOT NULL,
    last_indexed_at        INTEGER NOT NULL DEFAULT 0
);

CREATE TABLE IF NOT EXISTS global_share_group_states (
    global_share_id            TEXT NOT NULL REFERENCES global_share_mounts(global_share_id) ON DELETE CASCADE,
    group_id                   TEXT NOT NULL REFERENCES groups(group_id) ON DELETE CASCADE,
    enabled                    INTEGER NOT NULL DEFAULT 0,
    state                      INTEGER NOT NULL DEFAULT 0,   -- pbv1.GlobalShareMaterializationState
    exclusion_reason           INTEGER NOT NULL DEFAULT 0,   -- pbv1.GlobalShareExclusionReason
    effective_visibility       INTEGER NOT NULL DEFAULT 1,   -- pbv1.SwarmVisibility
    derived_mount_id           TEXT NOT NULL DEFAULT '',
    manifest_id                TEXT NOT NULL DEFAULT '',
    pending_revoke_manifest_id TEXT NOT NULL DEFAULT '',     -- crash-safe revocation
    info_hash_v2               BLOB,
    last_error                 TEXT NOT NULL DEFAULT '',
    materialized_at            INTEGER NOT NULL DEFAULT 0,
    updated_at                 INTEGER NOT NULL,
    PRIMARY KEY (global_share_id, group_id)
);
CREATE INDEX IF NOT EXISTS idx_gss_group ON global_share_group_states(group_id, state);

CREATE TABLE IF NOT EXISTS group_share_overrides (
    global_share_id TEXT NOT NULL REFERENCES global_share_mounts(global_share_id) ON DELETE CASCADE,
    group_id        TEXT NOT NULL REFERENCES groups(group_id) ON DELETE CASCADE,
    enabled         INTEGER NOT NULL,
    created_at      INTEGER NOT NULL,
    updated_at      INTEGER NOT NULL,
    PRIMARY KEY (global_share_id, group_id)
);
CREATE INDEX IF NOT EXISTS idx_gso_group ON group_share_overrides(group_id);

-- Observed ownership/relocation state only; paths are configured exclusively in config.toml.
CREATE TABLE IF NOT EXISTS storage_layout (
    id         INTEGER PRIMARY KEY CHECK (id = 1),
    store_uuid TEXT NOT NULL,
    pool_dir   TEXT NOT NULL,
    cache_dir  TEXT NOT NULL,
    updated_at INTEGER NOT NULL
);

-- Single provenance column: NULL = explicit AddShare/AddShareMount, non-NULL = derived.
-- SQLite allows ADD COLUMN with REFERENCES only when the DEFAULT is NULL (we comply).
ALTER TABLE share_mounts ADD COLUMN global_share_id TEXT
    REFERENCES global_share_mounts(global_share_id) ON DELETE RESTRICT;

CREATE INDEX IF NOT EXISTS idx_share_mounts_global ON share_mounts(global_share_id);
CREATE INDEX IF NOT EXISTS idx_share_mounts_infohash ON share_mounts(info_hash_v2);
CREATE UNIQUE INDEX IF NOT EXISTS idx_share_mounts_derived_unique
    ON share_mounts(global_share_id, group_id) WHERE global_share_id IS NOT NULL;
