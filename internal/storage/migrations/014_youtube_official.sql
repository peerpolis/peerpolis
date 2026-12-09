-- Milestone 24: YouTube Music official provenance classification
-- Additive only: preserves existing youtube_items rows cleanly.

ALTER TABLE youtube_items ADD COLUMN video_type TEXT NOT NULL DEFAULT '';
ALTER TABLE youtube_items ADD COLUMN official_album INTEGER NOT NULL DEFAULT 0;
