package api

import (
	"context"
	"crypto/rand"
	"encoding/hex"
	"errors"
	"io"
	"net/http"
	"net/url"
	"strings"
	"time"
)

const (
	castStreamDefaultTTL = 2 * time.Hour
	castStreamMaxEntries = 64
)

// castStreamEntry is one registered cast source. The URL is always under the
// daemon's own loopback stream base, never an arbitrary address.
type castStreamEntry struct {
	url         string
	contentType string
	expires     time.Time
}

// RegisterCastStream exposes one currently playable daemon stream to the LAN
// media server under an unguessable, expiring token. Callers pass the loopback
// stream URL the local player uses; the proxy refuses anything outside the
// daemon's own stream base (no arbitrary loopback/admin SSRF).
func (s *MediaServer) RegisterCastStream(streamURL, contentType string, ttl time.Duration) (string, time.Time, error) {
	if s == nil || s.streamBase == "" {
		return "", time.Time{}, errors.New("cast stream proxy is not configured")
	}
	streamURL = strings.TrimSpace(streamURL)
	parsed, err := url.Parse(streamURL)
	if err != nil || parsed.Scheme != "http" || parsed.Host == "" || parsed.User != nil {
		return "", time.Time{}, errors.New("cast stream URL must be an http URL served by this daemon")
	}
	if !strings.HasPrefix(streamURL, s.streamBase+"/") || !strings.HasPrefix(parsed.Path, "/stream/") {
		return "", time.Time{}, errors.New("cast stream URL is outside the daemon stream base")
	}
	if ttl <= 0 || ttl > castStreamDefaultTTL {
		ttl = castStreamDefaultTTL
	}
	tokenBytes := make([]byte, 16)
	if _, err := rand.Read(tokenBytes); err != nil {
		return "", time.Time{}, err
	}
	token := hex.EncodeToString(tokenBytes)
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
	s.castMu.Unlock()
	return "/cast/" + token, expires, nil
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

	ctx, cancel := context.WithTimeout(r.Context(), 30*time.Second)
	defer cancel()
	req, err := http.NewRequestWithContext(ctx, r.Method, entry.url, nil)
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
	w.WriteHeader(res.StatusCode)
	if r.Method != http.MethodHead {
		_, _ = io.Copy(w, res.Body)
	}
}
