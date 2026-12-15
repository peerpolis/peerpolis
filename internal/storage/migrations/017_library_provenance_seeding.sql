-- Core M44: download source provenance, zero-copy external reciprocal seeding
-- links, and per-source library statistics. Additive only.

CREATE TABLE IF NOT EXISTS library_item_provenance (
    content_id      TEXT PRIMARY KEY REFERENCES library_items(content_id) ON DELETE CASCADE,
    provider_kind   TEXT NOT NULL DEFAULT '',
    provider_name   TEXT NOT NULL DEFAULT '',
    delivery        TEXT NOT NULL DEFAULT '',
    debrid_provider TEXT NOT NULL DEFAULT '',
    release_title   TEXT NOT NULL DEFAULT '',
    recorded_at     INTEGER NOT NULL DEFAULT 0
);

CREATE TABLE IF NOT EXISTS library_seed_links (
    link_id          TEXT PRIMARY KEY,
    content_id       TEXT NOT NULL REFERENCES library_items(content_id) ON DELETE CASCADE,
    info_hash        TEXT NOT NULL,
    file_index       INTEGER NOT NULL,
    torrent_rel_path TEXT NOT NULL,
    file_size        INTEGER NOT NULL,
    origin           TEXT NOT NULL DEFAULT 'external',
    enabled          INTEGER NOT NULL DEFAULT 1,
    uploaded_bytes   INTEGER NOT NULL DEFAULT 0,
    seed_seconds     INTEGER NOT NULL DEFAULT 0,
    last_seeded_at   INTEGER NOT NULL DEFAULT 0,
    created_at       INTEGER NOT NULL DEFAULT 0,
    UNIQUE(content_id, info_hash, file_index)
);

CREATE INDEX IF NOT EXISTS idx_library_seed_links_info_hash
    ON library_seed_links(info_hash, enabled);
CREATE INDEX IF NOT EXISTS idx_library_seed_links_content_id
    ON library_seed_links(content_id);
