-- Milestone 21: Audio Quality Metadata (codec, bitrate_kbps, sample_rate_hz, bit_depth, channels)
-- Additive only: preserves existing library items cleanly.

ALTER TABLE library_items ADD COLUMN codec TEXT NOT NULL DEFAULT '';
ALTER TABLE library_items ADD COLUMN bitrate_kbps INTEGER NOT NULL DEFAULT 0;
ALTER TABLE library_items ADD COLUMN sample_rate_hz INTEGER NOT NULL DEFAULT 0;
ALTER TABLE library_items ADD COLUMN bit_depth INTEGER NOT NULL DEFAULT 0;
ALTER TABLE library_items ADD COLUMN channels INTEGER NOT NULL DEFAULT 0;
