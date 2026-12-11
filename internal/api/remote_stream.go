package api

import (
	"crypto/hmac"
	"crypto/rand"
	"crypto/sha256"
	"crypto/subtle"
	"encoding/base64"
	"encoding/hex"
	"errors"
	"fmt"
	"net/http"
	"net/url"
	"path"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/peerpolis/peerpolis/internal/library"
)

const (
	remoteTicketKeyBytes  = 32
	remoteTicketNonceLen  = 16 // hex chars (8 random bytes)
	remoteTicketMaxLength = 400
	remoteTicketMACBytes  = 16
	remoteTicketVersion   = "v1"
)

// remoteStreamCaps bounds concurrent console audio streams per daemon and per
// source IP. It mirrors the M34 media-server cap shape without sharing state.
type remoteStreamCaps struct {
	mu       sync.Mutex
	total    int
	byIP     map[string]int
	maxTotal int
	maxPerIP int
}

func newRemoteStreamCaps(maxTotal, maxPerIP int) *remoteStreamCaps {
	return &remoteStreamCaps{
		byIP:     make(map[string]int),
		maxTotal: maxTotal,
		maxPerIP: maxPerIP,
	}
}

func (c *remoteStreamCaps) acquire(ip string) bool {
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.total >= c.maxTotal {
		return false
	}
	if c.byIP[ip] >= c.maxPerIP {
		return false
	}
	c.total++
	c.byIP[ip]++
	return true
}

func (c *remoteStreamCaps) release(ip string) {
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.byIP[ip] <= 1 {
		delete(c.byIP, ip)
	} else {
		c.byIP[ip]--
	}
	if c.total > 0 {
		c.total--
	}
}

// newRemoteTicketKey returns a fresh per-process HMAC key. Tickets are ephemeral:
// a restart invalidates every outstanding URL.
func newRemoteTicketKey() ([]byte, error) {
	key := make([]byte, remoteTicketKeyBytes)
	if _, err := rand.Read(key); err != nil {
		return nil, fmt.Errorf("remote ticket: generate key: %w", err)
	}
	return key, nil
}

// mintRemoteTicket builds the opaque stream capability for one track and token.
func (s *RemoteServer) mintRemoteTicket(trackID, tokenID string, expiresAt int64) (string, error) {
	nonce := make([]byte, remoteTicketNonceLen/2)
	if _, err := rand.Read(nonce); err != nil {
		return "", fmt.Errorf("remote ticket: nonce: %w", err)
	}
	payload := strings.Join([]string{
		remoteTicketVersion, trackID, tokenID, strconv.FormatInt(expiresAt, 10), hex.EncodeToString(nonce),
	}, ".")
	mac := hmac.New(sha256.New, s.ticketKey)
	_, _ = mac.Write([]byte(payload))
	sig := mac.Sum(nil)[:remoteTicketMACBytes]
	return base64.RawURLEncoding.EncodeToString([]byte(payload)) + "." + hex.EncodeToString(sig), nil
}

// verifyRemoteTicket validates the MAC, expiry and shape of a ticket.
func (s *RemoteServer) verifyRemoteTicket(ticket string) (trackID, tokenID string, expiresAt int64, ok bool) {
	if len(ticket) == 0 || len(ticket) > remoteTicketMaxLength || strings.ContainsAny(ticket, "/\\ \t\r\n") {
		return "", "", 0, false
	}
	parts := strings.Split(ticket, ".")
	if len(parts) != 2 {
		return "", "", 0, false
	}
	rawPayload, err := base64.RawURLEncoding.DecodeString(parts[0])
	if err != nil {
		return "", "", 0, false
	}
	sig, err := hex.DecodeString(parts[1])
	if err != nil || len(sig) != remoteTicketMACBytes {
		return "", "", 0, false
	}
	payload := string(rawPayload)
	mac := hmac.New(sha256.New, s.ticketKey)
	_, _ = mac.Write([]byte(payload))
	expected := mac.Sum(nil)[:remoteTicketMACBytes]
	if subtle.ConstantTimeCompare(sig, expected) != 1 {
		return "", "", 0, false
	}
	fields := strings.Split(payload, ".")
	if len(fields) != 5 || fields[0] != remoteTicketVersion {
		return "", "", 0, false
	}
	exp, err := strconv.ParseInt(fields[3], 10, 64)
	if err != nil || exp <= 0 {
		return "", "", 0, false
	}
	if s.clock().UTC().Unix() >= exp {
		return "", "", 0, false
	}
	if len(fields[4]) != remoteTicketNonceLen || len(fields[1]) == 0 || len(fields[2]) == 0 {
		return "", "", 0, false
	}
	return fields[1], fields[2], exp, true
}

// handleRemoteTicketMint mints one short-lived stream URL for a track.
func (s *RemoteServer) handleRemoteTicketMint(w http.ResponseWriter, r *http.Request, id string) {
	if !requireRemoteMethod(w, r, http.MethodPost) {
		return
	}
	lib, ok := s.requireLibrary(w, r)
	if !ok {
		return
	}
	if kind, _ := library.ParseObjectID(id); kind != library.ObjectKindTrack {
		writeRemoteError(w, r, http.StatusNotFound, "not_found", "not found")
		return
	}
	ctx := r.Context()
	item, err := lib.TrackByObjectID(ctx, id)
	if err != nil {
		writeRemoteLibraryError(w, r, "get track", err)
		return
	}
	if _, err := library.SecureFilePath(lib.Root(), item.RelPath); err != nil {
		writeRemoteError(w, r, http.StatusConflict, "conflict", "track file is not available")
		return
	}
	if !s.mintLimiter.Allow() {
		s.counters.rateLimited.Add(1)
		w.Header().Set("Retry-After", "1")
		writeRemoteError(w, r, http.StatusTooManyRequests, "too_many_requests", "ticket rate limit exceeded")
		return
	}
	info, _ := remoteTokenFromContext(r)
	ip := remoteClientIPFromContext(r)
	expiresAt := s.clock().UTC().Add(s.ticketTTL).Unix()
	ticket, err := s.mintRemoteTicket(id, info.TokenID, expiresAt)
	if err != nil {
		writeRemoteError(w, r, http.StatusInternalServerError, remoteErrorCodeGeneric, "internal error")
		return
	}
	s.counters.ticketMints.Add(1)
	_ = s.tokens.Record(ctx, info.TokenID, RemoteAuditEntry{
		Action: "stream.ticket", Target: id, Result: "ok", ClientIP: ip,
	})
	writeRemoteJSON(w, r, http.StatusOK, map[string]any{
		"url":         "/s/" + ticket,
		"expires_at":  time.Unix(expiresAt, 0).UTC().Format(time.RFC3339),
		"mime_type":   mediaServerMime(item),
		"size_bytes":  item.SizeBytes,
		"duration_ms": item.DurationMS,
	})
}

// handleRemoteTicket serves the track bytes for a valid ticket with Range
// support. Every failure is a 404: invalid, expired, revoked and missing are
// deliberately indistinguishable.
func (s *RemoteServer) handleRemoteTicket(w http.ResponseWriter, r *http.Request) {
	if !requireRemoteMethod(w, r, http.MethodGet, http.MethodHead) {
		return
	}
	ticket := strings.TrimPrefix(r.URL.Path, "/s/")
	trackID, tokenID, _, ok := s.verifyRemoteTicket(ticket)
	if !ok || !s.tokens.TokenActive(tokenID) {
		writeRemoteError(w, r, http.StatusNotFound, "not_found", "not found")
		return
	}
	if s.library == nil {
		writeRemoteError(w, r, http.StatusNotFound, "not_found", "not found")
		return
	}
	item, err := s.library.TrackByObjectID(r.Context(), trackID)
	if err != nil {
		writeRemoteError(w, r, http.StatusNotFound, "not_found", "not found")
		return
	}
	ip := s.clientIP(r)
	if !s.caps.acquire(ip) {
		s.counters.rateLimited.Add(1)
		w.Header().Set("Retry-After", "1")
		writeRemoteError(w, r, http.StatusTooManyRequests, "too_many_requests", "too many concurrent streams")
		return
	}
	defer s.caps.release(ip)
	s.counters.activeStreams.Add(1)
	defer s.counters.activeStreams.Add(-1)

	f, info, err := library.OpenLibraryFile(s.library.Root(), item.RelPath)
	if err != nil {
		if !errors.Is(err, library.ErrItemNotFound) && !errors.Is(err, library.ErrUnsafePath) {
			s.logger.Debug("remote control: library file unavailable", "err", err)
		}
		writeRemoteError(w, r, http.StatusNotFound, "not_found", "not found")
		return
	}
	defer func() { _ = f.Close() }()

	base := path.Base(item.RelPath)
	title := strings.TrimSpace(item.Title)
	if title == "" {
		title = strings.TrimSuffix(base, path.Ext(base))
	}
	w.Header().Set("Content-Type", mediaServerMime(item))
	w.Header().Set("Accept-Ranges", "bytes")
	w.Header().Set("Cache-Control", "private, no-store")
	w.Header().Set("X-Content-Type-Options", "nosniff")
	w.Header().Set("Content-Disposition", "inline; filename*=UTF-8''"+url.PathEscape(safeHeaderValue(title)+path.Ext(base)))
	w.Header().Set("ETag", `"`+item.ItemID+`"`)
	http.ServeContent(w, r, base, info.ModTime(), f)
}
