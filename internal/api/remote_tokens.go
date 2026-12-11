package api

import (
	"context"
	"crypto/rand"
	"crypto/sha256"
	"crypto/subtle"
	"encoding/base64"
	"encoding/hex"
	"errors"
	"fmt"
	"log/slog"
	"sort"
	"strings"
	"sync"
	"time"
	"unicode"

	"github.com/peerpolis/peerpolis/internal/storage"
)

const (
	// RemoteTokenPrefix marks a remote-control access token.
	RemoteTokenPrefix = "ppr_v1_"
	// remoteTokenSecretBytes yields a 43-char base64url secret (256 bits).
	remoteTokenSecretBytes = 32
	// remoteTokenIDBytes yields a 16-hex-char public id.
	remoteTokenIDBytes = 8
	// remoteTokenHashDomain separates remote-token digests from every other hash.
	remoteTokenHashDomain = "peerpolis-remote-token-v1\x00"
	// remoteTokenHashAlgo is the persisted hashing scheme.
	remoteTokenHashAlgo = "sha256-v1"
	// remoteTokenMaxActive bounds concurrently usable tokens.
	remoteTokenMaxActive = 16
	// remoteTokenMaxLabelLen bounds a token label in runes.
	remoteTokenMaxLabelLen = 64
	// remoteTokenTouchInterval bounds last_used_at write amplification.
	remoteTokenTouchInterval = time.Minute
	// remoteTokenMinExpiry is the shortest accepted lifetime.
	remoteTokenMinExpiry = time.Hour
	// remoteTokenMaxExpiry is the longest accepted lifetime (365 days).
	remoteTokenMaxExpiry = 365 * 24 * time.Hour
)

var (
	// ErrRemoteTokenNotFound means no token row matches the id.
	ErrRemoteTokenNotFound = errors.New("remote token: not found")
	// ErrRemoteTokenInvalid means the label, id, secret or expiry is malformed.
	ErrRemoteTokenInvalid = errors.New("remote token: invalid request")
	// ErrRemoteTokenLimit means remoteTokenMaxActive usable tokens already exist.
	ErrRemoteTokenLimit = errors.New("remote token: active-token limit reached")
	// ErrRemoteTokensUnavailable means the token service has no repository.
	ErrRemoteTokensUnavailable = errors.New("remote tokens: store unavailable")
)

// RemoteTokenInfo is the redacted view of one token (never the secret or digest).
type RemoteTokenInfo struct {
	TokenID    string
	Label      string
	CreatedAt  int64
	LastUsedAt int64
	ExpiresAt  int64
	Revoked    bool
	Expired    bool
}

// CreatedRemoteToken pairs the create-time info with the one-time secret.
type CreatedRemoteToken struct {
	Info   RemoteTokenInfo
	Secret string
}

// RemoteAuditEntry is one control action to append to the audit log.
type RemoteAuditEntry struct {
	Action   string
	Target   string
	Result   string
	ClientIP string
}

// RemoteAuditRow is one persisted audit row.
type RemoteAuditRow struct {
	OccurredAt int64
	TokenID    string
	TokenLabel string
	Action     string
	Target     string
	Result     string
	ClientIP   string
}

// RemoteTokenStats summarizes token and audit state for status surfaces.
type RemoteTokenStats struct {
	Active    int
	Total     int
	AuditRows int64
}

type remoteTokenEntry struct {
	id         string
	label      string
	hash       string
	createdAt  int64
	lastUsedAt int64
	expiresAt  int64
	revokedAt  int64
}

// info converts an entry to its redacted view at now.
func (e *remoteTokenEntry) info(now time.Time) RemoteTokenInfo {
	return RemoteTokenInfo{
		TokenID:    e.id,
		Label:      e.label,
		CreatedAt:  e.createdAt,
		LastUsedAt: e.lastUsedAt,
		ExpiresAt:  e.expiresAt,
		Revoked:    e.revokedAt != 0,
		Expired:    e.expiresAt != 0 && now.Unix() >= e.expiresAt,
	}
}

// RemoteTokenService owns remote-control token lifecycle and the audit log. It
// keeps a process-scoped active-token snapshot so request authentication never
// touches SQLite, while the daemon remains the only writer.
type RemoteTokenService struct {
	repo      *storage.Repository
	clock     func() time.Time
	logger    *slog.Logger
	retention int

	mu        sync.RWMutex
	byID      map[string]*remoteTokenEntry
	byHash    map[string]*remoteTokenEntry
	lastTouch map[string]time.Time
	auditRows int64
	// onRevoke lets the Core M38 player registry drop a revoked controller's
	// grants, lease and queue. Called after the token is revoked, never under s.mu.
	onRevoke func(tokenID string)
}

// NewRemoteTokenService loads the current token rows into memory. It is called
// once at daemon startup; the returned service is safe for concurrent use.
func NewRemoteTokenService(repo *storage.Repository, clock func() time.Time, logger *slog.Logger, auditRetention int) (*RemoteTokenService, error) {
	if repo == nil {
		return nil, ErrRemoteTokensUnavailable
	}
	if clock == nil {
		clock = time.Now
	}
	if logger == nil {
		logger = slog.Default()
	}
	if auditRetention <= 0 {
		auditRetention = 1000
	}
	s := &RemoteTokenService{
		repo:      repo,
		clock:     clock,
		logger:    logger,
		retention: auditRetention,
		byID:      make(map[string]*remoteTokenEntry, 8),
		byHash:    make(map[string]*remoteTokenEntry, 8),
		lastTouch: make(map[string]time.Time, 8),
	}
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	rows, err := repo.ListRemoteTokens(ctx)
	if err != nil {
		return nil, fmt.Errorf("load remote tokens: %w", err)
	}
	for _, row := range rows {
		entry := &remoteTokenEntry{
			id: row.TokenID, label: row.Label, hash: row.TokenHash,
			createdAt: row.CreatedAt, lastUsedAt: row.LastUsedAt,
			expiresAt: row.ExpiresAt, revokedAt: row.RevokedAt,
		}
		s.byID[entry.id] = entry
		if entry.revokedAt == 0 {
			s.byHash[entry.hash] = entry
		}
	}
	if n, cerr := repo.CountRemoteAudit(ctx); cerr == nil {
		s.auditRows = n
	}
	return s, nil
}

// Create issues one new token. expiresIn == 0 means "never expires". When
// replaceTokenID is set, the replacement is revoked after the new token is
// durably stored (a failed revoke is logged but cannot destroy the old token).
func (s *RemoteTokenService) Create(ctx context.Context, label string, expiresIn time.Duration, replaceTokenID string) (CreatedRemoteToken, error) {
	if s == nil || s.repo == nil {
		return CreatedRemoteToken{}, ErrRemoteTokensUnavailable
	}
	label, err := normalizeRemoteTokenLabel(label)
	if err != nil {
		return CreatedRemoteToken{}, err
	}
	if expiresIn < 0 {
		return CreatedRemoteToken{}, fmt.Errorf("%w: expires_in must not be negative", ErrRemoteTokenInvalid)
	}
	if expiresIn != 0 && (expiresIn < remoteTokenMinExpiry || expiresIn > remoteTokenMaxExpiry) {
		return CreatedRemoteToken{}, fmt.Errorf("%w: expires_in must be between %s and %s", ErrRemoteTokenInvalid, remoteTokenMinExpiry, remoteTokenMaxExpiry)
	}
	replaceTokenID = strings.TrimSpace(replaceTokenID)
	replaceActive := false
	if replaceTokenID != "" {
		existing, ok := s.lookupID(replaceTokenID)
		if !ok {
			return CreatedRemoteToken{}, ErrRemoteTokenNotFound
		}
		replaceActive = !existing.info(s.clock().UTC()).Revoked && !existing.info(s.clock().UTC()).Expired
	}

	now := s.clock().UTC()
	secret, err := generateRemoteTokenSecret()
	if err != nil {
		return CreatedRemoteToken{}, err
	}
	tokenID, err := generateRemoteTokenID()
	if err != nil {
		return CreatedRemoteToken{}, err
	}
	entry := &remoteTokenEntry{
		id:        tokenID,
		label:     label,
		hash:      hashRemoteToken(secret),
		createdAt: now.Unix(),
	}
	if expiresIn > 0 {
		entry.expiresAt = now.Add(expiresIn).Unix()
	}

	s.mu.Lock()
	limit := remoteTokenMaxActive
	if replaceActive {
		// Replacing a live token keeps the active count constant.
		limit++
	}
	if s.activeCountLocked(now) >= limit {
		s.mu.Unlock()
		return CreatedRemoteToken{}, ErrRemoteTokenLimit
	}
	// Reserve the id/hash so two concurrent creates cannot collide.
	s.byID[entry.id] = entry
	s.byHash[entry.hash] = entry
	s.mu.Unlock()

	rollback := func() {
		s.mu.Lock()
		delete(s.byID, entry.id)
		delete(s.byHash, entry.hash)
		s.mu.Unlock()
	}

	if err := s.repo.CreateRemoteToken(ctx, storage.RemoteTokenRecord{
		TokenID: entry.id, Label: entry.label, TokenHash: entry.hash,
		HashAlgo: remoteTokenHashAlgo, CreatedAt: entry.createdAt,
		ExpiresAt: entry.expiresAt,
	}); err != nil {
		rollback()
		return CreatedRemoteToken{}, err
	}

	if replaceTokenID != "" {
		if _, _, rerr := s.revokeLocked(ctx, replaceTokenID); rerr != nil {
			s.logger.Error("remote token: replace revoke failed", "token_id", replaceTokenID, "err", rerr)
		}
	}

	_ = s.Record(ctx, entry.id, RemoteAuditEntry{Action: "token.create", Target: entry.id, Result: "ok"})
	return CreatedRemoteToken{Info: entry.info(now), Secret: secret}, nil
}

// List returns every token (active, expired and revoked) sorted by creation.
func (s *RemoteTokenService) List() []RemoteTokenInfo {
	if s == nil {
		return nil
	}
	s.mu.RLock()
	defer s.mu.RUnlock()
	now := s.clock().UTC()
	out := make([]RemoteTokenInfo, 0, len(s.byID))
	for _, entry := range s.byID {
		out = append(out, entry.info(now))
	}
	sort.Slice(out, func(i, j int) bool {
		if out[i].CreatedAt != out[j].CreatedAt {
			return out[i].CreatedAt < out[j].CreatedAt
		}
		return out[i].TokenID < out[j].TokenID
	})
	return out
}

// Revoke revokes one token idempotently.
func (s *RemoteTokenService) Revoke(ctx context.Context, tokenID string) (revoked, alreadyRevoked bool, err error) {
	if s == nil || s.repo == nil {
		return false, false, ErrRemoteTokensUnavailable
	}
	tokenID = strings.TrimSpace(tokenID)
	if tokenID == "" {
		return false, false, fmt.Errorf("%w: token_id is required", ErrRemoteTokenInvalid)
	}
	return s.revokeLocked(ctx, tokenID)
}

// revokeLocked performs the revoke and updates the in-memory snapshot.
func (s *RemoteTokenService) revokeLocked(ctx context.Context, tokenID string) (bool, bool, error) {
	now := s.clock().UTC().Unix()
	revoked, found, err := s.repo.RevokeRemoteToken(ctx, tokenID, now)
	if err != nil {
		return false, false, err
	}
	if !found {
		return false, false, ErrRemoteTokenNotFound
	}
	s.mu.Lock()
	if entry, ok := s.byID[tokenID]; ok {
		if entry.revokedAt == 0 {
			entry.revokedAt = now
		}
		delete(s.byHash, entry.hash)
	}
	s.mu.Unlock()
	if revoked {
		_ = s.Record(ctx, tokenID, RemoteAuditEntry{Action: "token.revoke", Target: tokenID, Result: "ok"})
		s.mu.RLock()
		hook := s.onRevoke
		s.mu.RUnlock()
		if hook != nil {
			hook(tokenID)
		}
	}
	return revoked, !revoked, nil
}

// SetRevokeHook registers a callback invoked after a successful revoke. The
// Core M38 registry uses it to invalidate that controller everywhere.
func (s *RemoteTokenService) SetRevokeHook(fn func(tokenID string)) {
	if s == nil {
		return
	}
	s.mu.Lock()
	s.onRevoke = fn
	s.mu.Unlock()
}

// Authenticate verifies a presented bearer secret. The returned info is safe to
// log; the secret is never retained.
func (s *RemoteTokenService) Authenticate(token string) (RemoteTokenInfo, bool) {
	if s == nil || len(token) == 0 || len(token) > 128 {
		return RemoteTokenInfo{}, false
	}
	if !strings.HasPrefix(token, RemoteTokenPrefix) {
		return RemoteTokenInfo{}, false
	}
	hash := hashRemoteToken(token)
	s.mu.RLock()
	entry, ok := s.byHash[hash]
	s.mu.RUnlock()
	if !ok {
		return RemoteTokenInfo{}, false
	}
	if subtle.ConstantTimeCompare([]byte(entry.hash), []byte(hash)) != 1 {
		return RemoteTokenInfo{}, false
	}
	now := s.clock().UTC()
	info := entry.info(now)
	if info.Revoked || info.Expired {
		return RemoteTokenInfo{}, false
	}
	return info, true
}

// TokenActive reports whether tokenID is still active (used by stream tickets).
func (s *RemoteTokenService) TokenActive(tokenID string) bool {
	if s == nil {
		return false
	}
	s.mu.RLock()
	entry, ok := s.byID[tokenID]
	s.mu.RUnlock()
	if !ok {
		return false
	}
	info := entry.info(s.clock().UTC())
	return !info.Revoked && !info.Expired
}

// Touch updates last_used_at at most once per minute per token.
func (s *RemoteTokenService) Touch(tokenID string) {
	if s == nil || tokenID == "" {
		return
	}
	now := s.clock().UTC()
	s.mu.Lock()
	last, ok := s.lastTouch[tokenID]
	if ok && now.Sub(last) < remoteTokenTouchInterval {
		s.mu.Unlock()
		return
	}
	entry, ok := s.byID[tokenID]
	if !ok || entry.revokedAt != 0 {
		s.mu.Unlock()
		return
	}
	s.lastTouch[tokenID] = now
	entry.lastUsedAt = now.Unix()
	s.mu.Unlock()

	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()
	if err := s.repo.TouchRemoteToken(ctx, tokenID, now.Unix()); err != nil {
		s.logger.Warn("remote token: touch failed", "token_id", tokenID, "err", err)
	}
}

// Record appends one audit row. Failures are logged and counted, never returned
// to the caller: the action already happened.
func (s *RemoteTokenService) Record(ctx context.Context, tokenID string, entry RemoteAuditEntry) error {
	if s == nil || s.repo == nil {
		return nil
	}
	label := ""
	s.mu.RLock()
	if rec, ok := s.byID[tokenID]; ok {
		label = rec.label
	}
	s.mu.RUnlock()
	if entry.Target == "" {
		entry.Target = tokenID
	}
	row := storage.RemoteAuditRecord{
		OccurredAt: s.clock().UTC().Unix(),
		TokenID:    tokenID,
		TokenLabel: label,
		Action:     entry.Action,
		Target:     entry.Target,
		Result:     entry.Result,
		ClientIP:   entry.ClientIP,
	}
	if err := s.repo.InsertRemoteAudit(ctx, row, s.retention); err != nil {
		s.logger.Error("remote token: audit insert failed", "token_id", tokenID, "action", entry.Action, "err", err)
		return err
	}
	s.mu.Lock()
	s.auditRows++
	if s.auditRows > int64(s.retention) {
		s.auditRows = int64(s.retention)
	}
	s.mu.Unlock()
	return nil
}

// RecentAudit returns the newest retained audit rows.
func (s *RemoteTokenService) RecentAudit(ctx context.Context, limit int) ([]RemoteAuditRow, error) {
	if s == nil || s.repo == nil {
		return nil, nil
	}
	rows, err := s.repo.ListRemoteAudit(ctx, limit)
	if err != nil {
		return nil, err
	}
	out := make([]RemoteAuditRow, 0, len(rows))
	for _, row := range rows {
		out = append(out, RemoteAuditRow{
			OccurredAt: row.OccurredAt, TokenID: row.TokenID, TokenLabel: row.TokenLabel,
			Action: row.Action, Target: row.Target, Result: row.Result, ClientIP: row.ClientIP,
		})
	}
	return out, nil
}

// Stats returns the token/audit counters used by diagnostics and the CLI.
func (s *RemoteTokenService) Stats() RemoteTokenStats {
	if s == nil {
		return RemoteTokenStats{}
	}
	s.mu.RLock()
	defer s.mu.RUnlock()
	now := s.clock().UTC()
	return RemoteTokenStats{
		Active:    s.activeCountLocked(now),
		Total:     len(s.byID),
		AuditRows: s.auditRows,
	}
}

func (s *RemoteTokenService) activeCountLocked(now time.Time) int {
	n := 0
	for _, entry := range s.byID {
		info := entry.info(now)
		if !info.Revoked && !info.Expired {
			n++
		}
	}
	return n
}

func (s *RemoteTokenService) lookupID(tokenID string) (*remoteTokenEntry, bool) {
	s.mu.RLock()
	defer s.mu.RUnlock()
	entry, ok := s.byID[tokenID]
	return entry, ok
}

// normalizeRemoteTokenLabel trims and validates a human label.
func normalizeRemoteTokenLabel(label string) (string, error) {
	trimmed := strings.TrimSpace(label)
	if trimmed == "" {
		return "", fmt.Errorf("%w: label is required", ErrRemoteTokenInvalid)
	}
	if n := len([]rune(trimmed)); n > remoteTokenMaxLabelLen {
		return "", fmt.Errorf("%w: label must be at most %d characters", ErrRemoteTokenInvalid, remoteTokenMaxLabelLen)
	}
	for _, r := range trimmed {
		if unicode.IsControl(r) {
			return "", fmt.Errorf("%w: label must not contain control characters", ErrRemoteTokenInvalid)
		}
	}
	return trimmed, nil
}

// generateRemoteTokenSecret returns prefix + base64url(32 random bytes).
func generateRemoteTokenSecret() (string, error) {
	raw := make([]byte, remoteTokenSecretBytes)
	if _, err := rand.Read(raw); err != nil {
		return "", fmt.Errorf("remote token: generate secret: %w", err)
	}
	return RemoteTokenPrefix + base64.RawURLEncoding.EncodeToString(raw), nil
}

// generateRemoteTokenID returns "rt_" + 16 lowercase hex chars.
func generateRemoteTokenID() (string, error) {
	raw := make([]byte, remoteTokenIDBytes)
	if _, err := rand.Read(raw); err != nil {
		return "", fmt.Errorf("remote token: generate id: %w", err)
	}
	return "rt_" + hex.EncodeToString(raw), nil
}

// hashRemoteToken is the domain-separated SHA-256 digest stored at rest.
func hashRemoteToken(token string) string {
	sum := sha256.Sum256([]byte(remoteTokenHashDomain + token))
	return hex.EncodeToString(sum[:])
}
