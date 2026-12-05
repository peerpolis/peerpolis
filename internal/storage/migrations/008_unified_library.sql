-- Milestone 19: Unified Content Library, In-Place Seeding & Storage Deduplication
-- Additive only: no existing row, column, table or index is rewritten.

CREATE TABLE IF NOT EXISTS library_items (
    item_id          TEXT PRIMARY KEY,
    content_id       TEXT NOT NULL UNIQUE,           -- "sha256:" || hex(sha256(file bytes))
    pieces_root      BLOB,                           -- BEP 52 SHA-256 file root when known
    rel_path         TEXT NOT NULL UNIQUE,           -- POSIX path relative to the library root
    size_bytes       INTEGER NOT NULL,
    mime_type        TEXT NOT NULL DEFAULT '',
    artist           TEXT NOT NULL DEFAULT '',
    album_artist     TEXT NOT NULL DEFAULT '',
    album            TEXT NOT NULL DEFAULT '',
    title            TEXT NOT NULL DEFAULT '',
    track_no         INTEGER NOT NULL DEFAULT 0,
    disc_no          INTEGER NOT NULL DEFAULT 0,
    year             INTEGER NOT NULL DEFAULT 0,
    origin           TEXT NOT NULL,                  -- torrent|debrid|external|legacy_import
    origin_ref       TEXT NOT NULL DEFAULT '',
    state            TEXT NOT NULL DEFAULT 'present',-- present|missing|staging
    created_at       INTEGER NOT NULL,
    last_verified_at INTEGER NOT NULL DEFAULT 0
);
CREATE UNIQUE INDEX IF NOT EXISTS idx_library_pieces_root
    ON library_items(pieces_root) WHERE pieces_root IS NOT NULL;
CREATE INDEX IF NOT EXISTS idx_library_state ON library_items(state);

-- References held by manifests, playlists, active streams and pool leases.
CREATE TABLE IF NOT EXISTS library_refs (
    content_id TEXT NOT NULL,
    ref_kind   TEXT NOT NULL,
    ref_id     TEXT NOT NULL,
    created_at INTEGER NOT NULL,
    PRIMARY KEY (content_id, ref_kind, ref_id)
);
CREATE INDEX IF NOT EXISTS idx_library_refs_kind ON library_refs(ref_kind, ref_id);

-- Durable user/system pins. A content with an active pin is never evicted.
CREATE TABLE IF NOT EXISTS library_pins (
    pin_id     TEXT PRIMARY KEY,
    content_id TEXT NOT NULL,
    pin_kind   TEXT NOT NULL,                        -- deliberate|auto_cache|prefetch|pool_seed
    scope_type TEXT NOT NULL DEFAULT '',
    scope_id   TEXT NOT NULL DEFAULT '',
    expires_at INTEGER NOT NULL DEFAULT 0,           -- 0 = no expiry
    created_at INTEGER NOT NULL
);
CREATE INDEX IF NOT EXISTS idx_library_pins_content ON library_pins(content_id);
CREATE INDEX IF NOT EXISTS idx_library_pins_kind ON library_pins(pin_kind, created_at);

-- Pool leases may either copy bytes into a pool directory or reference a library file.
ALTER TABLE storage_leases ADD COLUMN mode TEXT NOT NULL DEFAULT 'copy';
ALTER TABLE storage_leases ADD COLUMN content_id TEXT NOT NULL DEFAULT '';

-- Observed library root; configured paths continue to live in config.toml.
ALTER TABLE storage_layout ADD COLUMN library_dir TEXT NOT NULL DEFAULT '';
