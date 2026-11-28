-- Identities & Trusted Peers
CREATE TABLE peers (
    user_id         TEXT PRIMARY KEY,       -- Base58/Hex multihash of UserPubKey
    user_pub_key    BLOB NOT NULL UNIQUE,
    display_name    TEXT NOT NULL DEFAULT '',
    first_seen_at   INTEGER NOT NULL,
    last_seen_at    INTEGER NOT NULL
);

-- Groups (Trust Circles: Tier 0, 1, N, Public)
CREATE TABLE groups (
    group_id              TEXT PRIMARY KEY,
    name                  TEXT NOT NULL,
    tier                  INTEGER NOT NULL, -- 1=SELF, 2=DYADIC, 3=PRIVATE, 4=PUBLIC
    key_epoch             INTEGER NOT NULL DEFAULT 1,
    group_secret          BLOB,             -- NULL for Public group
    local_pool_cap_bytes  INTEGER NOT NULL DEFAULT 0, -- Local peer's donated storage limit for this group
    created_at            INTEGER NOT NULL
);

CREATE TABLE group_members (
    group_id           TEXT NOT NULL REFERENCES groups(group_id) ON DELETE CASCADE,
    user_id            TEXT NOT NULL REFERENCES peers(user_id),
    role               INTEGER NOT NULL,
    contract_accepted  INTEGER NOT NULL DEFAULT 0,
    joined_at          INTEGER NOT NULL,
    PRIMARY KEY (group_id, user_id)
);

-- Active & Historical Group Contracts
CREATE TABLE group_contracts (
    contract_id               TEXT PRIMARY KEY,
    group_id                  TEXT NOT NULL REFERENCES groups(group_id) ON DELETE CASCADE,
    version                   INTEGER NOT NULL,
    raw_protobuf              BLOB NOT NULL,
    min_pool_storage_bytes    INTEGER NOT NULL,
    allow_proactive_push      INTEGER NOT NULL,
    proactive_seed_target     INTEGER NOT NULL,
    max_proactive_push_bytes  INTEGER NOT NULL,
    redundancy_factor         INTEGER NOT NULL,
    ratio_policy              INTEGER NOT NULL,
    default_retention_seconds INTEGER NOT NULL,
    eviction_policy           INTEGER NOT NULL,
    is_active                 INTEGER NOT NULL DEFAULT 1,
    effective_at              INTEGER NOT NULL
);

-- Merkle-DAG Event Log (Control Plane State Sync)
CREATE TABLE group_events (
    event_id        TEXT PRIMARY KEY,
    group_id        TEXT NOT NULL REFERENCES groups(group_id) ON DELETE CASCADE,
    key_epoch       INTEGER NOT NULL,
    author_user_id  TEXT NOT NULL,
    event_type      TEXT NOT NULL,
    timestamp       INTEGER NOT NULL,
    raw_protobuf    BLOB NOT NULL,
    is_head         INTEGER NOT NULL DEFAULT 1 -- Tracks DAG frontier tips
);
CREATE INDEX idx_group_events_group_head ON group_events(group_id, is_head);

-- Local Shared Directories (Owner ACL Mapping)
CREATE TABLE share_mounts (
    mount_id               TEXT PRIMARY KEY,
    local_path             TEXT NOT NULL,
    group_id               TEXT NOT NULL REFERENCES groups(group_id) ON DELETE CASCADE,
    request_proactive_seed INTEGER NOT NULL DEFAULT 0, -- Push newly added files to group pool
    info_hash_v2           BLOB,
    last_indexed_at        INTEGER NOT NULL,
    UNIQUE(local_path, group_id)
);

-- Content Catalog (Readable Files Discovered Across All Joined Groups)
CREATE TABLE files_catalog (
    id              INTEGER PRIMARY KEY AUTOINCREMENT,
    manifest_id     TEXT NOT NULL,
    group_id        TEXT NOT NULL REFERENCES groups(group_id) ON DELETE CASCADE,
    owner_user_id   TEXT NOT NULL,
    info_hash_v2    BLOB NOT NULL,
    pieces_root     BLOB NOT NULL,          -- BEP 52 file root (cross-swarm dedup key)
    relative_path   TEXT NOT NULL,
    file_name       TEXT NOT NULL,
    size_bytes      INTEGER NOT NULL,
    mime_type       TEXT NOT NULL DEFAULT '',
    tags_json       TEXT NOT NULL DEFAULT '{}', -- Artist, Album, Title, Genre, etc.
    created_at      INTEGER NOT NULL,
    UNIQUE(group_id, manifest_id, relative_path)
);
CREATE INDEX idx_files_pieces_root ON files_catalog(pieces_root);
CREATE INDEX idx_files_group ON files_catalog(group_id);

-- Full-Text Search (Pull Queries)
CREATE VIRTUAL TABLE files_fts USING fts5(
    file_name,
    relative_path,
    tags_json,
    content='files_catalog',
    content_rowid='id',
    tokenize='unicode61 remove_diacritics 2'
);

CREATE TRIGGER files_catalog_ai AFTER INSERT ON files_catalog BEGIN
    INSERT INTO files_fts(rowid, file_name, relative_path, tags_json)
    VALUES (new.id, new.file_name, new.relative_path, new.tags_json);
END;

CREATE TRIGGER files_catalog_ad AFTER DELETE ON files_catalog BEGIN
    INSERT INTO files_fts(files_fts, rowid, file_name, relative_path, tags_json)
    VALUES ('delete', old.id, old.file_name, old.relative_path, old.tags_json);
END;

-- Push Channels & Releases
CREATE TABLE channels (
    channel_id      TEXT PRIMARY KEY,
    name            TEXT NOT NULL,
    description     TEXT NOT NULL DEFAULT '',
    version         INTEGER NOT NULL,
    subscribed      INTEGER NOT NULL DEFAULT 0,
    auto_seed       INTEGER NOT NULL DEFAULT 0, -- Always seed channel pushes regardless of HRW rank
    raw_protobuf    BLOB NOT NULL
);

CREATE TABLE channel_releases (
    release_id      TEXT PRIMARY KEY,
    channel_id      TEXT NOT NULL REFERENCES channels(channel_id) ON DELETE CASCADE,
    group_id        TEXT NOT NULL REFERENCES groups(group_id) ON DELETE CASCADE,
    manifest_id     TEXT NOT NULL,
    sequence_num    INTEGER NOT NULL,
    published_at    INTEGER NOT NULL,
    expires_at      INTEGER NOT NULL DEFAULT 0, -- Driven by GroupContract TTL
    raw_protobuf    BLOB NOT NULL
);

-- Collective Storage Pool Allocations & Leases (Proactive Seeding / Healing / Self-Backup)
CREATE TABLE storage_leases (
    lease_id        TEXT PRIMARY KEY,
    group_id        TEXT NOT NULL REFERENCES groups(group_id) ON DELETE CASCADE,
    info_hash_v2    BLOB NOT NULL,
    pieces_root     BLOB NOT NULL,
    lease_type      INTEGER NOT NULL, -- 0=USER_PIN, 1=PROACTIVE_POOL, 2=REDUNDANCY_HEAL, 3=CHANNEL_AUTO_SEED, 4=SELF_BACKUP
    size_bytes      INTEGER NOT NULL,
    local_disk_path TEXT NOT NULL,
    created_at      INTEGER NOT NULL,
    expires_at      INTEGER NOT NULL DEFAULT 0,
    last_served_at  INTEGER NOT NULL  -- Updated on upload activity for LRU eviction
);
CREATE INDEX idx_leases_group_type ON storage_leases(group_id, lease_type);

-- Collective Reciprocity Accounting
CREATE TABLE peer_accounting (
    group_id         TEXT NOT NULL REFERENCES groups(group_id) ON DELETE CASCADE,
    user_id          TEXT NOT NULL REFERENCES peers(user_id),
    bytes_uploaded   INTEGER NOT NULL DEFAULT 0,
    bytes_downloaded INTEGER NOT NULL DEFAULT 0,
    gb_hours_seeded  REAL NOT NULL DEFAULT 0.0,
    missed_audits    INTEGER NOT NULL DEFAULT 0,
    updated_at       INTEGER NOT NULL,
    PRIMARY KEY (group_id, user_id)
);
