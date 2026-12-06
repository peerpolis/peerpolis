package library

import (
	"fmt"
	"path"
	"path/filepath"
	"strings"
	"unicode"

	"golang.org/x/text/unicode/norm"
)

const (
	unknownArtist    = "Unknown Artist"
	unknownAlbum     = "Unknown Album"
	untitled         = "Untitled"
	variousArtists   = "Various Artists"
	unknownRelease   = "Unknown Release"
	otherArtist      = "_Other"
	forbiddenInName  = `/\\:*?"<>|`
	maxSanitizeRetry = len(forbiddenInName) + 4
)

// mediaExtensions lists lowered extension names treated as media for library naming.
var mediaExtensions = map[string]struct{}{
	".flac": {}, ".mp3": {}, ".opus": {}, ".ogg": {}, ".m4a": {}, ".aac": {},
	".wav": {}, ".alac": {}, ".wv": {}, ".ape": {}, ".mpc": {}, ".aiff": {},
	".aif": {}, ".dsf": {}, ".dff": {}, ".wma": {}, ".mp4": {}, ".mkv": {},
	".webm": {}, ".avi": {}, ".mov": {}, ".ts": {}, ".m4v": {}, ".m3u": {},
	".m3u8": {}, ".cue": {}, ".srt": {}, ".vtt": {}, ".jpg": {}, ".jpeg": {},
	".png": {}, ".webp": {},
}

// mimeExtensions maps common MIME types to a canonical extension.
var mimeExtensions = map[string]string{
	"audio/flac": ".flac", "audio/x-flac": ".flac", "audio/mpeg": ".mp3",
	"audio/mp3": ".mp3", "audio/ogg": ".ogg", "audio/opus": ".opus",
	"audio/mp4": ".m4a", "audio/x-m4a": ".m4a", "audio/wav": ".wav",
	"audio/x-wav": ".wav", "audio/aac": ".aac", "video/mp4": ".mp4",
	"video/webm": ".webm", "video/x-matroska": ".mkv",
}

// SanitizeComponent normalizes one path component according to the library rules:
// NFC, no control characters, forbidden separators replaced by spaces, whitespace
// collapsed, leading/trailing dots and spaces trimmed, capped at 120 UTF-8 bytes on
// a rune boundary. An empty result is returned as "" (callers apply their fallback).
func SanitizeComponent(s string) string {
	s = norm.NFC.String(s)
	var b strings.Builder
	b.Grow(len(s))
	for _, r := range s {
		switch {
		case r == '/' || r == '\\' || r == ':' || r == '*' || r == '?' ||
			r == '"' || r == '<' || r == '>' || r == '|':
			b.WriteRune(' ')
		case unicode.IsControl(r):
			b.WriteRune(' ')
		default:
			b.WriteRune(r)
		}
	}
	cleaned := strings.Join(strings.Fields(b.String()), " ")
	cleaned = strings.Trim(cleaned, " .")
	return capUTF8(cleaned, MaxComponentBytes)
}

// capUTF8 truncates s to at most max bytes without splitting a rune.
func capUTF8(s string, max int) string {
	if len(s) <= max {
		return s
	}
	cut := max
	for cut > 0 && !utf8RuneStart(s[cut]) {
		cut--
	}
	out := strings.TrimRight(s[:cut], " .")
	return out
}

// utf8RuneStart reports whether b is not a UTF-8 continuation byte.
func utf8RuneStart(b byte) bool { return b&0xC0 != 0x80 }

// sanitizeOr returns SanitizeComponent(s), or fallback when the result is empty.
func sanitizeOr(s, fallback string) string {
	if v := SanitizeComponent(s); v != "" {
		return v
	}
	return fallback
}

// AlbumArtist resolves the album artist: explicit tag, else the single common track
// artist, else "Various Artists".
func AlbumArtist(meta TrackMeta) string {
	if v := SanitizeComponent(meta.AlbumArtist); v != "" {
		return v
	}
	if v := SanitizeComponent(meta.Artist); v != "" {
		return v
	}
	return variousArtists
}

// AlbumFolder resolves the album component including the optional year bracket.
func AlbumFolder(meta TrackMeta, fallback string) string {
	album := SanitizeComponent(meta.Album)
	if album == "" {
		album = sanitizeOr(fallback, unknownAlbum)
	}
	if meta.Year > 0 {
		suffix := fmt.Sprintf(" [%d]", meta.Year)
		if len(album)+len(suffix) > MaxComponentBytes {
			album = capUTF8(album, MaxComponentBytes-len(suffix))
			if album == "" {
				album = unknownAlbum
				if len(album)+len(suffix) > MaxComponentBytes {
					album = capUTF8(album, MaxComponentBytes-len(suffix))
				}
			}
		}
		album += suffix
	}
	return album
}

// FileName resolves the on-disk file name (track prefix + title + extension).
func FileName(meta TrackMeta, src Source) string {
	title := SanitizeComponent(meta.Title)
	if title == "" {
		if stem := fileStem(src.RelPath); stem != "" {
			title = sanitizeOr(stem, untitled)
		} else {
			title = untitled
		}
	}
	name := title
	switch {
	case meta.TrackNo > 0 && meta.DiscNo > 1:
		name = fmt.Sprintf("%d-%02d - %s", meta.DiscNo, meta.TrackNo, title)
	case meta.TrackNo > 0:
		name = fmt.Sprintf("%02d - %s", meta.TrackNo, title)
	}
	return name + Extension(src.RelPath, meta.MIME)
}

// Extension returns the lowercase source extension when it is a known media
// extension, otherwise the source extension verbatim. MIME is only consulted when the
// source has no extension.
func Extension(sourceName, mime string) string {
	ext := path.Ext(filepath.ToSlash(sourceName))
	if ext != "" {
		lower := strings.ToLower(ext)
		if _, ok := mediaExtensions[lower]; ok {
			return lower
		}
		return ext
	}
	if m := strings.ToLower(strings.TrimSpace(mime)); m != "" {
		if mapped, ok := mimeExtensions[m]; ok {
			return mapped
		}
	}
	if ext := filepath.Ext(sourceName); ext != "" {
		return ext
	}
	return ""
}

// fileStem returns the source file name without its extension.
func fileStem(p string) string {
	base := path.Base(filepath.ToSlash(p))
	if base == "." || base == "/" || base == "" {
		return ""
	}
	ext := path.Ext(base)
	return strings.TrimSuffix(base, ext)
}

// TrackMetaFromTags maps media/catalog tag keys onto canonical naming metadata.
// It is the single tag-to-metadata mapping shared by the catalog pin path and the
// data-plane fill-promotion path, so a promoted fill is named exactly like an
// explicit pin of the same bytes. Tag lookup accepts both lowercase canonical keys
// and the common uppercase ID3/Vorbis variants.
func TrackMetaFromTags(tags map[string]string, relPath, mimeType string) TrackMeta {
	meta := TrackMeta{MIME: strings.TrimSpace(mimeType)}
	if len(tags) == 0 {
		return meta
	}
	pick := func(keys ...string) string {
		for _, key := range keys {
			if v := strings.TrimSpace(tags[key]); v != "" {
				return v
			}
		}
		return ""
	}
	meta.Artist = pick("artist", "ARTIST", "Album Artist", "albumartist")
	meta.AlbumArtist = pick("album_artist", "albumartist", "ALBUMARTIST", "Album Artist")
	meta.Album = pick("album", "ALBUM")
	meta.Title = pick("title", "TITLE")
	meta.TrackNo = intTag(tags, "track", "tracknumber", "TRACKNUMBER", "track_no")
	meta.DiscNo = intTag(tags, "disc", "discnumber", "DISCNUMBER", "disc_no")
	meta.Year = intTag(tags, "year", "date", "DATE", "YEAR")
	if meta.Title == "" {
		meta.Title = fileStem(relPath)
	}
	return meta
}

// CanonicalRelPath returns the POSIX relative path for one file under the library
// root. Album-shaped releases (non-empty album tag) use
// "<Album Artist>/<Album> [<Year>]/<NN - Title>.<ext>"; everything else preserves the
// human-authored torrent tree under "<Artist>/<Torrent Name>/..." or
// "_Other/<Torrent Name>/...".
func CanonicalRelPath(meta TrackMeta, src Source) (string, error) {
	if strings.TrimSpace(meta.Album) != "" {
		return albumRelPath(meta, src), nil
	}
	return nonAlbumRelPath(meta, src)
}

func albumRelPath(meta TrackMeta, src Source) string {
	artist := AlbumArtist(meta)
	album := AlbumFolder(meta, src.TorrentName)
	return path.Join(artist, album, FileName(meta, src))
}

func nonAlbumRelPath(meta TrackMeta, src Source) (string, error) {
	artist := SanitizeComponent(meta.AlbumArtist)
	if artist == "" {
		artist = SanitizeComponent(meta.Artist)
	}
	if artist == "" {
		artist = otherArtist
	}
	release := SanitizeComponent(src.TorrentName)
	if release == "" {
		release = sanitizeOr(meta.Album, unknownRelease)
	}
	rel := strings.TrimPrefix(filepath.ToSlash(src.RelPath), "/")
	rel = path.Clean(rel)
	if rel == "." || rel == ".." || strings.HasPrefix(rel, "../") {
		rel = ""
	}
	if rel == "" {
		rel = FileName(meta, src)
	}
	parts := strings.Split(rel, "/")
	clean := make([]string, 0, len(parts))
	for _, part := range parts {
		if part == "" || part == "." || part == ".." {
			continue
		}
		clean = append(clean, sanitizeOr(part, "_"))
	}
	if len(clean) == 0 {
		return "", fmt.Errorf("%w: empty non-album source path", ErrUnsafePath)
	}
	return path.Join(append([]string{artist, release}, clean...)...), nil
}

// CollisionSuffix inserts " (n)" before the file extension: "01 - Song.flac" with
// n=2 becomes "01 - Song (2).flac".
func CollisionSuffix(rel string, n int) string {
	if n <= 1 {
		return rel
	}
	dir, file := path.Split(rel)
	ext := path.Ext(file)
	base := strings.TrimSuffix(file, ext)
	return path.Join(dir, fmt.Sprintf("%s (%d)%s", base, n, ext))
}

// NormalizeRelPath rejects absolute paths, ".." segments, and empty results.
func NormalizeRelPath(rel string) (string, error) {
	slash := filepath.ToSlash(rel)
	if strings.HasPrefix(slash, "/") || filepath.IsAbs(rel) {
		return "", fmt.Errorf("%w: %q", ErrUnsafePath, rel)
	}
	clean := path.Clean(slash)
	if clean == "." || clean == "" || clean == ".." || strings.HasPrefix(clean, "../") || path.IsAbs(clean) {
		return "", fmt.Errorf("%w: %q", ErrUnsafePath, rel)
	}
	for _, part := range strings.Split(clean, "/") {
		if part == "" || part == "." || part == ".." {
			return "", fmt.Errorf("%w: %q", ErrUnsafePath, rel)
		}
	}
	return clean, nil
}

// JoinRoot resolves a POSIX relative path under root and proves it stays inside root.
func JoinRoot(root, rel string) (string, error) {
	norm, err := NormalizeRelPath(rel)
	if err != nil {
		return "", err
	}
	full := filepath.Join(root, filepath.FromSlash(norm))
	relCheck, err := filepath.Rel(root, full)
	if err != nil || relCheck == ".." || strings.HasPrefix(relCheck, ".."+string(filepath.Separator)) {
		return "", fmt.Errorf("%w: %q", ErrUnsafePath, rel)
	}
	return full, nil
}
