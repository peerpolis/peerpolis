package api

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"image"
	"image/color"
	"image/png"
	"io"
	"net/http"
	"net/url"
	"os"
	"path"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/peerpolis/peerpolis/internal/indexer"
	"github.com/peerpolis/peerpolis/internal/library"
)

// albumArtCandidates are the shared convention names (library owns the list so the
// M36 artwork writer and this reader can never disagree).
var albumArtCandidates = library.AlbumArtCandidates

var (
	mediaServerPlaceholderOnce sync.Once
	mediaServerPlaceholderPNG  []byte
)

// detectMediaMime is the extension-based fallback used when the library row has
// no MIME type.
func detectMediaMime(name string) string {
	return indexer.DetectMimeType(name)
}

// handleMedia serves one library track by opaque object id with RFC 9110 Range
// support. It never opens a swarm and never fetches missing bytes.
// setMediaCORS publishes the read-only CORS contract of the media and artwork
// faces. Cast receivers and browser-based senders fetch these resources with
// cross-origin XHR/fetch and Range; without the headers those fetches fail.
// Both routes are LAN-only, read-only and carry no credentials, so "*" is safe.
// The Subsonic /rest/ face keeps no CORS because it carries query credentials.
func setMediaCORS(w http.ResponseWriter) {
	h := w.Header()
	h.Set("Access-Control-Allow-Origin", "*")
	h.Set("Access-Control-Allow-Methods", "GET, HEAD, OPTIONS")
	h.Set("Access-Control-Allow-Headers", "Range, If-Range, Accept, Content-Type")
	h.Set("Access-Control-Expose-Headers", "Accept-Ranges, Content-Length, Content-Range, ETag")
	h.Set("Access-Control-Max-Age", "600")
	h.Set("Cross-Origin-Resource-Policy", "cross-origin")
}

func (s *MediaServer) handleMedia(w http.ResponseWriter, r *http.Request) {
	setMediaCORS(w)
	if r.Method == http.MethodOptions {
		w.WriteHeader(http.StatusNoContent)
		return
	}
	if r.Method != http.MethodGet && r.Method != http.MethodHead {
		w.Header().Set("Allow", "GET, HEAD, OPTIONS")
		http.Error(w, "method not allowed", http.StatusMethodNotAllowed)
		return
	}
	id := strings.TrimPrefix(r.URL.Path, "/media/")
	if id == "" || strings.Contains(id, "/") {
		http.NotFound(w, r)
		return
	}
	ip := clientIPString(r)
	if !s.caps.acquireStream(ip) {
		s.counters.capRejections.Add(1)
		w.Header().Set("Retry-After", "1")
		http.Error(w, "too many concurrent streams", http.StatusTooManyRequests)
		return
	}
	defer s.caps.releaseStream(ip)
	s.counters.activeStreams.Add(1)
	defer s.counters.activeStreams.Add(-1)

	item, err := s.lib.TrackByObjectID(r.Context(), id)
	if err != nil {
		http.NotFound(w, r)
		return
	}
	s.serveLibraryTrack(w, r, item)
}

// serveLibraryTrack opens the managed library file and serves it with Range/HEAD
// semantics. Every failure is a 404: missing, unsafe and unreadable are
// deliberately indistinguishable, and none of them fetches anything.
func (s *MediaServer) serveLibraryTrack(w http.ResponseWriter, r *http.Request, item *library.Item) {
	f, info, err := library.OpenLibraryFile(s.lib.Root(), item.RelPath)
	if err != nil {
		if !errors.Is(err, context.Canceled) {
			s.logger.Debug("media server: library file unavailable", "err", err)
		}
		http.NotFound(w, r)
		return
	}
	defer func() { _ = f.Close() }()

	base := path.Base(item.RelPath)
	title := strings.TrimSpace(item.Title)
	if title == "" {
		title = strings.TrimSuffix(base, path.Ext(base))
	}
	if sw, ok := w.(*mediaServerStallWriter); ok {
		sw.counter = &s.counters.bytesMedia
	}
	w.Header().Set("Content-Type", mediaServerMime(item))
	w.Header().Set("Accept-Ranges", "bytes")
	w.Header().Set("Cache-Control", "private, no-store")
	w.Header().Set("X-Content-Type-Options", "nosniff")
	w.Header().Set("Content-Disposition", "inline; filename*=UTF-8''"+url.PathEscape(safeHeaderValue(title)+path.Ext(base)))
	w.Header().Set("ETag", `"`+item.ItemID+`"`)
	http.ServeContent(w, r, base, info.ModTime(), f)
}

// handleArt serves an album image found next to the album's files, or the
// generated placeholder. It never exposes a filesystem path.
func (s *MediaServer) handleArt(w http.ResponseWriter, r *http.Request) {
	setMediaCORS(w)
	if r.Method == http.MethodOptions {
		w.WriteHeader(http.StatusNoContent)
		return
	}
	if r.Method != http.MethodGet && r.Method != http.MethodHead {
		w.Header().Set("Allow", "GET, HEAD, OPTIONS")
		http.Error(w, "method not allowed", http.StatusMethodNotAllowed)
		return
	}
	ip := clientIPString(r)
	if !s.caps.acquireAPI(ip) {
		s.counters.capRejections.Add(1)
		w.Header().Set("Retry-After", "1")
		http.Error(w, "too many concurrent requests", http.StatusTooManyRequests)
		return
	}
	defer s.caps.releaseAPI(ip)

	id := strings.TrimPrefix(r.URL.Path, "/art/")
	if id == "" || strings.Contains(id, "/") {
		s.servePlaceholderArt(w, r)
		return
	}
	if strings.HasPrefix(id, "tr") {
		item, err := s.lib.TrackByObjectID(r.Context(), id)
		if err != nil || item == nil {
			s.servePlaceholderArt(w, r)
			return
		}
		group, gerr := s.lib.AlbumByObjectID(r.Context(), library.AlbumObjectID(item.AlbumArtist, item.Album))
		if gerr != nil {
			group = library.AlbumGroup{AlbumArtist: item.AlbumArtist, Album: item.Album}
		}
		s.serveAlbumArtHTTP(w, r, group)
		return
	}
	group, err := s.lib.AlbumByObjectID(r.Context(), id)
	if err != nil {
		s.servePlaceholderArt(w, r)
		return
	}
	s.serveAlbumArtHTTP(w, r, group)
}

// serveAlbumArtHTTP serves the real image when one exists and validates, else the
// placeholder.
func (s *MediaServer) serveAlbumArtHTTP(w http.ResponseWriter, r *http.Request, group library.AlbumGroup) {
	albumID := library.AlbumObjectID(group.AlbumArtist, group.Album)
	abs, mimeType, name, modTime, size, ok := s.findAlbumArt(r, group)
	if !ok {
		if data, embMime, contentID, embOK := s.findEmbeddedArt(r.Context(), group); embOK {
			s.counters.coverFile.Add(1)
			if sw, ok := w.(*mediaServerStallWriter); ok {
				sw.counter = &s.counters.bytesArt
			}
			w.Header().Set("Content-Type", embMime)
			w.Header().Set("Cache-Control", "private, max-age=300")
			w.Header().Set("X-Content-Type-Options", "nosniff")
			w.Header().Set("ETag", `"`+"art-"+contentID+`"`)
			http.ServeContent(w, r, "cover", time.Time{}, bytes.NewReader(data))
			return
		}
		s.servePlaceholderArt(w, r)
		return
	}
	f, err := os.Open(abs)
	if err != nil {
		s.servePlaceholderArt(w, r)
		return
	}
	defer func() { _ = f.Close() }()
	if sw, ok := w.(*mediaServerStallWriter); ok {
		sw.counter = &s.counters.bytesArt
	}
	s.counters.coverFile.Add(1)
	w.Header().Set("Content-Type", mimeType)
	w.Header().Set("Cache-Control", "private, max-age=300")
	w.Header().Set("X-Content-Type-Options", "nosniff")
	w.Header().Set("ETag", mediaServerArtETag(albumID, modTime, size))
	http.ServeContent(w, r, name, modTime, f)
}

// findAlbumArt locates the first valid image in the album's directory.
func (s *MediaServer) findAlbumArt(r *http.Request, group library.AlbumGroup) (string, string, string, time.Time, int64, bool) {
	tracks, err := s.lib.AlbumTracks(r.Context(), group.AlbumArtist, group.Album)
	if err != nil || len(tracks) == 0 {
		return "", "", "", time.Time{}, 0, false
	}
	dir := libraryRelDir(&tracks[0])
	absDir, err := library.ResolveLibraryDir(s.lib.Root(), dir)
	if err != nil {
		return "", "", "", time.Time{}, 0, false
	}
	entries, err := os.ReadDir(absDir)
	if err != nil {
		return "", "", "", time.Time{}, 0, false
	}
	byLower := make(map[string]string, len(entries))
	for _, entry := range entries {
		if entry.IsDir() {
			continue
		}
		byLower[strings.ToLower(entry.Name())] = entry.Name()
	}
	for _, candidate := range albumArtCandidates {
		actual, ok := byLower[candidate]
		if !ok {
			continue
		}
		rel := path.Join(dir, actual)
		abs, serr := library.SecureFilePath(s.lib.Root(), rel)
		if serr != nil {
			continue
		}
		info, statErr := os.Stat(abs)
		if statErr != nil || !info.Mode().IsRegular() {
			continue
		}
		if s.artMaxBytes > 0 && info.Size() > s.artMaxBytes {
			continue
		}
		mimeType, ok := sniffImageMime(abs)
		if !ok {
			continue
		}
		return abs, mimeType, actual, info.ModTime(), info.Size(), true
	}
	return "", "", "", time.Time{}, 0, false
}

// sniffImageMimeBytes validates the real image format by magic bytes.
func sniffImageMimeBytes(magic []byte) (string, bool) {
	switch {
	case len(magic) >= 3 && magic[0] == 0xFF && magic[1] == 0xD8 && magic[2] == 0xFF:
		return "image/jpeg", true
	case len(magic) >= 8 && bytes.Equal(magic[:8], []byte{0x89, 'P', 'N', 'G', 0x0D, 0x0A, 0x1A, 0x0A}):
		return "image/png", true
	case len(magic) >= 12 && bytes.Equal(magic[:4], []byte("RIFF")) && bytes.Equal(magic[8:12], []byte("WEBP")):
		return "image/webp", true
	}
	return "", false
}

// sniffImageMime validates the real image format by magic bytes; a renamed .jpg
// therefore never becomes an arbitrary file read.
func sniffImageMime(abs string) (string, bool) {
	f, err := os.Open(abs)
	if err != nil {
		return "", false
	}
	defer func() { _ = f.Close() }()
	var magic [12]byte
	n, err := io.ReadFull(f, magic[:])
	if err != nil && n < 3 {
		return "", false
	}
	return sniffImageMimeBytes(magic[:n])
}

// servePlaceholderArt serves the deterministic placeholder PNG.
func (s *MediaServer) servePlaceholderArt(w http.ResponseWriter, r *http.Request) {
	s.counters.coverPlaceholder.Add(1)
	data := placeholderPNG()
	w.Header().Set("Content-Type", "image/png")
	w.Header().Set("Cache-Control", "private, max-age=300")
	w.Header().Set("X-Content-Type-Options", "nosniff")
	w.Header().Set("ETag", `"mediaserver-placeholder"`)
	http.ServeContent(w, r, "placeholder.png", time.Time{}, bytes.NewReader(data))
}

// placeholderPNG builds (once) a 300x300 dark-grey PNG with stdlib image/png.
func placeholderPNG() []byte {
	mediaServerPlaceholderOnce.Do(func() {
		const size = 300
		img := image.NewRGBA(image.Rect(0, 0, size, size))
		fill := color.RGBA{R: 38, G: 38, B: 42, A: 255}
		for y := 0; y < size; y++ {
			for x := 0; x < size; x++ {
				img.SetRGBA(x, y, fill)
			}
		}
		var buf bytes.Buffer
		if err := png.Encode(&buf, img); err != nil {
			return
		}
		mediaServerPlaceholderPNG = buf.Bytes()
	})
	if len(mediaServerPlaceholderPNG) == 0 {
		return []byte{0x89, 'P', 'N', 'G', 0x0D, 0x0A, 0x1A, 0x0A}
	}
	return mediaServerPlaceholderPNG
}

// mediaServerArtETag builds a stable ETag for a real cover image.
func mediaServerArtETag(albumID string, modTime time.Time, size int64) string {
	return fmt.Sprintf(`"art-%s-%d-%d"`, albumID, modTime.UTC().Unix(), size)
}

// artMemoryCache is a bounded in-process cache for embedded artwork. It is never
// persisted, so there is no stale-art invalidation problem; the key includes the
// content id and the file size, so replaced bytes can never be served from a stale
// entry.
type artMemoryCache struct {
	mu         sync.Mutex
	maxEntries int
	maxBytes   int64
	bytes      int64
	items      map[string]artCacheEntry
	order      []string
}

type artCacheEntry struct {
	data []byte
	mime string
}

func newArtMemoryCache(maxEntries int, maxBytes int64) *artMemoryCache {
	if maxEntries <= 0 {
		maxEntries = 64
	}
	if maxBytes <= 0 {
		maxBytes = 32 << 20
	}
	return &artMemoryCache{maxEntries: maxEntries, maxBytes: maxBytes, items: make(map[string]artCacheEntry, maxEntries)}
}

func (c *artMemoryCache) get(key string) ([]byte, string, bool) {
	if c == nil {
		return nil, "", false
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	entry, ok := c.items[key]
	if !ok {
		return nil, "", false
	}
	return entry.data, entry.mime, true
}

func (c *artMemoryCache) put(key string, data []byte, mimeType string) {
	if c == nil || len(data) == 0 {
		return
	}
	if int64(len(data)) > c.maxBytes {
		return
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	if _, exists := c.items[key]; exists {
		return
	}
	for (len(c.items) >= c.maxEntries || c.bytes+int64(len(data)) > c.maxBytes) && len(c.order) > 0 {
		oldest := c.order[0]
		c.order = c.order[1:]
		if entry, ok := c.items[oldest]; ok {
			c.bytes -= int64(len(entry.data))
			delete(c.items, oldest)
		}
	}
	c.items[key] = artCacheEntry{data: data, mime: mimeType}
	c.order = append(c.order, key)
	c.bytes += int64(len(data))
}

// findEmbeddedArt falls back to the first embedded picture of the album's tracks.
func (s *MediaServer) findEmbeddedArt(ctx context.Context, group library.AlbumGroup) ([]byte, string, string, bool) {
	tracks, err := s.lib.AlbumTracks(ctx, group.AlbumArtist, group.Album)
	if err != nil || len(tracks) == 0 {
		return nil, "", "", false
	}
	root := s.lib.Root()
	for i := range tracks {
		item := &tracks[i]
		key := item.ContentID + "|" + strconv.FormatInt(item.SizeBytes, 10)
		if data, mimeType, ok := s.artCache.get(key); ok {
			return data, mimeType, item.ContentID, true
		}
		abs, serr := library.SecureFilePath(root, item.RelPath)
		if serr != nil {
			continue
		}
		data, mimeType, ok := indexer.ExtractAlbumArt(abs, s.artMaxBytes)
		if !ok {
			continue
		}
		s.artCache.put(key, data, mimeType)
		return data, mimeType, item.ContentID, true
	}
	return nil, "", "", false
}
