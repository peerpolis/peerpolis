package storage

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"path/filepath"
	"strings"
	"testing"
)

func m35OpenDB(t *testing.T) (*DB, *Repository) {
	t.Helper()
	ctx := context.Background()
	dbPath := filepath.Join(t.TempDir(), "db", "peerpolis.db")
	db, err := Open(ctx, dbPath)
	if err != nil {
		t.Fatalf("Open: %v", err)
	}
	t.Cleanup(func() { _ = db.Close(ctx) })
	if err := db.Migrate(ctx); err != nil {
		t.Fatalf("re-Migrate: %v", err)
	}
	return db, NewRepository(db)
}

func m35Hash(token string) string {
	sum := sha256.Sum256([]byte("peerpolis-remote-token-v1\x00" + token))
	return hex.EncodeToString(sum[:])
}

func TestM35StorageRemoteTokens(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	_, repo := m35OpenDB(t)

	now := int64(1_800_000_000)
	records := []RemoteTokenRecord{
		{TokenID: "rt_0000000000000001", Label: "phone", TokenHash: m35Hash("tok-a"), CreatedAt: now},
		{TokenID: "rt_0000000000000002", Label: "tablet", TokenHash: m35Hash("tok-b"), CreatedAt: now + 1, ExpiresAt: now + 3600},
	}
	for _, rec := range records {
		if err := repo.CreateRemoteToken(ctx, rec); err != nil {
			t.Fatalf("CreateRemoteToken(%s): %v", rec.TokenID, err)
		}
	}

	// Duplicate digest (different id) must be rejected by the UNIQUE index.
	if err := repo.CreateRemoteToken(ctx, RemoteTokenRecord{
		TokenID: "rt_0000000000000003", Label: "dup", TokenHash: m35Hash("tok-a"), CreatedAt: now + 2,
	}); err == nil {
		t.Fatalf("duplicate token_hash must be rejected")
	}

	list, err := repo.ListRemoteTokens(ctx)
	if err != nil {
		t.Fatalf("ListRemoteTokens: %v", err)
	}
	if len(list) != 2 || list[0].TokenID != records[0].TokenID || list[1].TokenID != records[1].TokenID {
		t.Fatalf("unexpected list: %#v", list)
	}
	if list[1].HashAlgo != "sha256-v1" {
		t.Fatalf("hash_algo default = %q, want sha256-v1", list[1].HashAlgo)
	}

	got, err := repo.GetRemoteToken(ctx, records[1].TokenID)
	if err != nil {
		t.Fatalf("GetRemoteToken: %v", err)
	}
	if got.Label != "tablet" || got.ExpiresAt != now+3600 {
		t.Fatalf("unexpected record: %#v", got)
	}
	if !got.Active(now + 1) {
		t.Fatalf("token should be active before expiry")
	}
	if got.Active(now + 3600) {
		t.Fatalf("token should be expired at expires_at")
	}

	if _, err := repo.GetRemoteToken(ctx, "rt_missing"); !errors.Is(err, ErrNotFound) {
		t.Fatalf("GetRemoteToken(missing) error = %v, want ErrNotFound", err)
	}

	revoked, found, err := repo.RevokeRemoteToken(ctx, records[0].TokenID, now+10)
	if err != nil || !revoked || !found {
		t.Fatalf("RevokeRemoteToken = (%v,%v,%v), want (true,true,nil)", revoked, found, err)
	}
	revoked, found, err = repo.RevokeRemoteToken(ctx, records[0].TokenID, now+11)
	if err != nil || revoked || !found {
		t.Fatalf("second RevokeRemoteToken = (%v,%v,%v), want (false,true,nil)", revoked, found, err)
	}
	revoked, found, err = repo.RevokeRemoteToken(ctx, "rt_missing", now+12)
	if err != nil || revoked || found {
		t.Fatalf("RevokeRemoteToken(missing) = (%v,%v,%v), want (false,false,nil)", revoked, found, err)
	}
	got, err = repo.GetRemoteToken(ctx, records[0].TokenID)
	if err != nil {
		t.Fatalf("GetRemoteToken after revoke: %v", err)
	}
	if got.RevokedAt != now+10 || got.Active(now+10) {
		t.Fatalf("revoked token must be inactive: %#v", got)
	}

	// Touch moves forward only.
	if err := repo.TouchRemoteToken(ctx, records[1].TokenID, now+50); err != nil {
		t.Fatalf("TouchRemoteToken: %v", err)
	}
	if err := repo.TouchRemoteToken(ctx, records[1].TokenID, now+40); err != nil {
		t.Fatalf("TouchRemoteToken (older): %v", err)
	}
	got, err = repo.GetRemoteToken(ctx, records[1].TokenID)
	if err != nil {
		t.Fatalf("GetRemoteToken after touch: %v", err)
	}
	if got.LastUsedAt != now+50 {
		t.Fatalf("last_used_at = %d, want %d (must not rewind)", got.LastUsedAt, now+50)
	}
}

func TestM35StorageRemoteAuditRetention(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	_, repo := m35OpenDB(t)

	for i := 0; i < 5; i++ {
		rec := RemoteAuditRecord{
			OccurredAt: int64(1_800_000_000 + i),
			TokenID:    "rt_0000000000000001",
			TokenLabel: "phone",
			Action:     "stream.ticket",
			Target:     "tr0123456789abcdef",
			Result:     "ok",
			ClientIP:   "192.168.1.20",
		}
		if err := repo.InsertRemoteAudit(ctx, rec, 3); err != nil {
			t.Fatalf("InsertRemoteAudit(%d): %v", i, err)
		}
	}
	n, err := repo.CountRemoteAudit(ctx)
	if err != nil {
		t.Fatalf("CountRemoteAudit: %v", err)
	}
	if n != 3 {
		t.Fatalf("audit rows = %d, want 3 (retention)", n)
	}
	rows, err := repo.ListRemoteAudit(ctx, 10)
	if err != nil {
		t.Fatalf("ListRemoteAudit: %v", err)
	}
	if len(rows) != 3 {
		t.Fatalf("listed %d rows, want 3", len(rows))
	}
	if rows[0].OccurredAt != 1_800_000_004 || rows[2].OccurredAt != 1_800_000_002 {
		t.Fatalf("unexpected order/content: %#v", rows)
	}

	// Shape validation.
	if err := repo.InsertRemoteAudit(ctx, RemoteAuditRecord{TokenID: "x", Action: "a", Result: "ok"}, 3); err == nil {
		t.Fatalf("audit without occurred_at must be rejected")
	}
	if err := repo.InsertRemoteAudit(ctx, RemoteAuditRecord{OccurredAt: 1, TokenID: "x", Action: "a", Result: "ok"}, 0); err == nil {
		t.Fatalf("audit without retention must be rejected")
	}
}

func TestM35StorageRemoteTokensRejectPlaintextShape(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	_, repo := m35OpenDB(t)

	// The repository refuses anything that is not a 64-char digest, so a caller
	// cannot accidentally persist the plaintext token in token_hash.
	plain := "ppr_v1_" + strings.Repeat("a", 43)
	if err := repo.CreateRemoteToken(ctx, RemoteTokenRecord{
		TokenID: "rt_0000000000000009", Label: "bad", TokenHash: plain, CreatedAt: 1,
	}); err == nil {
		t.Fatalf("plaintext token must not be accepted as token_hash")
	}
	if err := repo.CreateRemoteToken(ctx, RemoteTokenRecord{TokenID: "", Label: "x", TokenHash: m35Hash("t"), CreatedAt: 1}); err == nil {
		t.Fatalf("empty token_id must be rejected")
	}
}
