-- Milestone 34: Media Server Interop (DLNA/UPnP AV & Subsonic-compatible API)
-- Additive only: preserves existing library items cleanly.

-- Probe-derived track duration, needed by DIDL-Lite res@duration and the
-- Subsonic song.duration/album.duration fields. The scanner already probes it
-- (media_tags.go emits duration_ms) but nothing persisted it before M34.
ALTER TABLE library_items ADD COLUMN duration_ms INTEGER NOT NULL DEFAULT 0;

-- Browse projection: artist -> album -> track grouping and in-album ordering.
CREATE INDEX IF NOT EXISTS idx_library_album
    ON library_items(album_artist, album, disc_no, track_no);
