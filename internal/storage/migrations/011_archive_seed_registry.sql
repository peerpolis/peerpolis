-- Milestone 20.2: durable archive seed registry and auto-cache accounting.
-- Additive only: existing archive rows keep working with empty defaults.

ALTER TABLE archive_seed_files ADD COLUMN job_id TEXT NOT NULL DEFAULT '';
ALTER TABLE archive_seed_files ADD COLUMN library_rel_path TEXT NOT NULL DEFAULT '';
ALTER TABLE archive_seed_files ADD COLUMN mime_type TEXT NOT NULL DEFAULT '';
ALTER TABLE archive_seed_files ADD COLUMN seed_error TEXT NOT NULL DEFAULT '';
CREATE INDEX IF NOT EXISTS idx_archive_seed_content ON archive_seed_files(content_id);

-- Auto-cache byte accounting is derived from library pins; this index keeps
-- the oldest-auto-cache eviction query cheap.
CREATE INDEX IF NOT EXISTS idx_library_pins_kind_created
    ON library_pins(pin_kind, created_at);
