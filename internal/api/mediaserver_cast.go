package api

import (
	"bytes"
	"crypto/rand"
	"encoding/hex"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"strings"
	"time"
)

const (
	castStreamDefaultTTL = 2 * time.Hour
	castStreamMaxEntries = 64
	castArtMaxBytes      = 512 << 10
	castArtMaxEntries    = 64
)

// castStreamEntry is one registered cast source. The URL is always under the
// daemon's own loopback stream base, never an arbitrary address.
type castStreamEntry struct {
	url         string
	contentType string
	expires     time.Time
}

// castArtEntry holds bounded, magic-byte-validated cover art bytes for a
// non-library cast stream.
type castArtEntry struct {
	data     []byte
	mimeType string
	expires  time.Time
	seq      uint64
}

// RegisterCastStream exposes one currently playable daemon stream to the LAN
// media server under an unguessable, expiring token. Callers pass the loopback
// stream URL the local player uses; the proxy refuses anything outside the
// daemon's own stream base (no arbitrary loopback/admin SSRF).
func (s *MediaServer) RegisterCastStream(streamURL, contentType string, ttl time.Duration) (string, time.Time, error) {
	path, _, expires, err := s.RegisterCastStreamWithArt(streamURL, contentType, ttl, nil, "")
	return path, expires, err
}

// RegisterCastStreamWithArt exposes one currently playable daemon stream and
// optional bounded cover artwork bytes to the LAN media server under
// unguessable, expiring tokens. When artBytes is empty, no artwork token is
// created and artPath is "". When artBytes is non-empty, it must be <= 512 KiB
// and match JPEG, PNG, or WebP magic bytes (artMime is advisory and ignored).
func (s *MediaServer) RegisterCastStreamWithArt(streamURL, contentType string, ttl time.Duration, artBytes []byte, _ string) (string, string, time.Time, error) {
	if s == nil || s.streamBase == "" {
		return "", "", time.Time{}, errors.New("cast stream proxy is not configured")
	}
	streamURL = strings.TrimSpace(streamURL)
	parsed, err := url.Parse(streamURL)
	if err != nil || parsed.Scheme != "http" || parsed.Host == "" || parsed.User != nil {
		return "", "", time.Time{}, errors.New("cast stream URL must be an http URL served by this daemon")
	}
	if !strings.HasPrefix(streamURL, s.streamBase+"/") || !strings.HasPrefix(parsed.Path, "/stream/") {
		return "", "", time.Time{}, errors.New("cast stream URL is outside the daemon stream base")
	}

	var sniffedArtMime string
	var copiedArt []byte
	if len(artBytes) > 0 {
		if len(artBytes) > castArtMaxBytes {
			return "", "", time.Time{}, fmt.Errorf("cast artwork exceeds maximum size of %d bytes", castArtMaxBytes)
		}
		mimeType, ok := sniffImageMimeBytes(artBytes)
		if !ok {
			return "", "", time.Time{}, errors.New("cast artwork must be a valid JPEG, PNG, or WebP image")
		}
		sniffedArtMime = mimeType
		copiedArt = append([]byte(nil), artBytes...)
	}

	if ttl <= 0 || ttl > castStreamDefaultTTL {
		ttl = castStreamDefaultTTL
	}
	tokenBytes := make([]byte, 16)
	if _, err := rand.Read(tokenBytes); err != nil {
		return "", "", time.Time{}, err
	}
	token := hex.EncodeToString(tokenBytes)

	var artToken string
	if len(copiedArt) > 0 {
		artTokenBytes := make([]byte, 16)
		if _, err := rand.Read(artTokenBytes); err != nil {
			return "", "", time.Time{}, err
		}
		artToken = hex.EncodeToString(artTokenBytes)
	}

	now := s.clock()
	expires := now.Add(ttl)

	s.castMu.Lock()
	for key, entry := range s.castStreams {
		if !now.Before(entry.expires) {
			delete(s.castStreams, key)
		}
	}
	if len(s.castStreams) >= castStreamMaxEntries {
		var oldestKey string
		var oldest time.Time
		for key, entry := range s.castStreams {
			if oldest.IsZero() || entry.expires.Before(oldest) {
				oldestKey, oldest = key, entry.expires
			}
		}
		delete(s.castStreams, oldestKey)
	}
	s.castStreams[token] = castStreamEntry{url: streamURL, contentType: strings.TrimSpace(contentType), expires: expires}

	var artPath string
	if artToken != "" {
		for key, entry := range s.castArt {
			if !now.Before(entry.expires) {
				delete(s.castArt, key)
			}
		}
		if len(s.castArt) >= castArtMaxEntries {
			var oldestKey string
			var oldest time.Time
			var oldestSeq uint64
			for key, entry := range s.castArt {
				if oldest.IsZero() || entry.expires.Before(oldest) || (entry.expires.Equal(oldest) && entry.seq < oldestSeq) {
					oldestKey, oldest, oldestSeq = key, entry.expires, entry.seq
				}
			}
			delete(s.castArt, oldestKey)
		}
		s.castArtSeq++
		s.castArt[artToken] = castArtEntry{
			data:     copiedArt,
			mimeType: sniffedArtMime,
			expires:  expires,
			seq:      s.castArtSeq,
		}
		artPath = "/cast-art/" + artToken
	}
	s.castMu.Unlock()
	return "/cast/" + token, artPath, expires, nil
}

// handleCastStream proxies a registered stream to the receiver with Range/HEAD
// pass-through. Only the daemon's own loopback stream base can ever be reached.
func (s *MediaServer) handleCastStream(w http.ResponseWriter, r *http.Request) {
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
	token := strings.TrimPrefix(r.URL.Path, "/cast/")
	if token == "" || strings.Contains(token, "/") {
		http.NotFound(w, r)
		return
	}
	s.castMu.Lock()
	entry, ok := s.castStreams[token]
	s.castMu.Unlock()
	if !ok || !s.clock().Before(entry.expires) {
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

	req, err := http.NewRequestWithContext(r.Context(), r.Method, entry.url, nil)
	if err != nil {
		http.Error(w, "cast stream unavailable", http.StatusBadGateway)
		return
	}
	if value := r.Header.Get("Range"); value != "" {
		req.Header.Set("Range", value)
	}
	if value := r.Header.Get("If-Range"); value != "" {
		req.Header.Set("If-Range", value)
	}
	res, err := s.castClient.Do(req)
	if err != nil {
		http.Error(w, "cast stream unavailable", http.StatusBadGateway)
		return
	}
	defer func() { _ = res.Body.Close() }()
	for _, header := range []string{"Content-Type", "Content-Length", "Content-Range", "Accept-Ranges", "ETag", "Last-Modified"} {
		if value := res.Header.Get(header); value != "" {
			w.Header().Set(header, value)
		}
	}
	if w.Header().Get("Content-Type") == "" && entry.contentType != "" {
		w.Header().Set("Content-Type", entry.contentType)
	}
	if sw, ok := w.(*mediaServerStallWriter); ok {
		sw.counter = &s.counters.bytesMedia
	}
	w.WriteHeader(res.StatusCode)
	if r.Method != http.MethodHead {
		_, _ = io.Copy(w, res.Body)
	}
}

// handleCastArt serves bounded, magic-byte-validated artwork registered for a
// non-library cast stream with full media CORS headers.
func (s *MediaServer) handleCastArt(w http.ResponseWriter, r *http.Request) {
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

	token := strings.TrimPrefix(r.URL.Path, "/cast-art/")
	if token == "" || strings.Contains(token, "/") {
		http.NotFound(w, r)
		return
	}
	s.castMu.Lock()
	entry, ok := s.castArt[token]
	s.castMu.Unlock()
	if !ok || !s.clock().Before(entry.expires) {
		http.NotFound(w, r)
		return
	}
	if sw, ok := w.(*mediaServerStallWriter); ok {
		sw.counter = &s.counters.bytesArt
	}
	w.Header().Set("Content-Type", entry.mimeType)
	w.Header().Set("Cache-Control", "private, max-age=300")
	w.Header().Set("X-Content-Type-Options", "nosniff")
	w.Header().Set("ETag", `"cast-art-`+token+`"`)
	http.ServeContent(w, r, "cover", time.Time{}, bytes.NewReader(entry.data))
}
