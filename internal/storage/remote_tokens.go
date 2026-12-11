package storage

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"strings"
)

// RemoteTokenRecord mirrors a row in the remote_tokens table. The plaintext
// token is never stored; TokenHash is a domain-separated SHA-256 digest.
type RemoteTokenRecord struct {
	TokenID    string
	Label      string
	TokenHash  string
	HashAlgo   string
	CreatedAt  int64
	LastUsedAt int64
	ExpiresAt  int64
	RevokedAt  int64
}

// Active reports whether the token is neither revoked nor expired at nowMS.
func (r RemoteTokenRecord) Active(nowMS int64) bool {
	if r.RevokedAt != 0 {
		return false
	}
	return r.ExpiresAt == 0 || nowMS < r.ExpiresAt
}

// RemoteAuditRecord mirrors a row in the remote_control_audit table. Target is an
// opaque id (never a path or a title) and the token secret is never present.
type RemoteAuditRecord struct {
	Seq        int64
	OccurredAt int64
	TokenID    string
	TokenLabel string
	Action     string
	Target     string
	Result     string
	ClientIP   string
}

// CreateRemoteToken inserts one token record. The caller owns generation of the
// id, label and digest; the repository enforces uniqueness and basic shape.
func (r *Repository) CreateRemoteToken(ctx context.Context, rec RemoteTokenRecord) error {
	if strings.TrimSpace(rec.TokenID) == "" || strings.TrimSpace(rec.Label) == "" {
		return errors.New("create remote token: token_id and label are required")
	}
	if len(rec.TokenHash) != 64 {
		return fmt.Errorf("create remote token: token_hash must be a 64-char sha256 hex digest")
	}
	if rec.HashAlgo == "" {
		rec.HashAlgo = "sha256-v1"
	}
	if rec.CreatedAt <= 0 {
		return errors.New("create remote token: created_at is required")
	}
	_, err := r.db.SQL().ExecContext(ctx,
		`INSERT INTO remote_tokens
		   (token_id, label, token_hash, hash_algo, created_at, last_used_at, expires_at, revoked_at)
		 VALUES (?, ?, ?, ?, ?, ?, ?, ?)`,
		rec.TokenID, rec.Label, rec.TokenHash, rec.HashAlgo,
		rec.CreatedAt, rec.LastUsedAt, rec.ExpiresAt, rec.RevokedAt,
	)
	if err != nil {
		return fmt.Errorf("create remote token %s: %w", rec.TokenID, err)
	}
	return nil
}

// ListRemoteTokens returns every token row ordered by creation time and id.
func (r *Repository) ListRemoteTokens(ctx context.Context) ([]RemoteTokenRecord, error) {
	rows, err := r.db.SQL().QueryContext(ctx,
		`SELECT token_id, label, token_hash, hash_algo, created_at, last_used_at, expires_at, revoked_at
		   FROM remote_tokens
		  ORDER BY created_at ASC, token_id ASC`,
	)
	if err != nil {
		return nil, fmt.Errorf("list remote tokens: %w", err)
	}
	defer func() { _ = rows.Close() }()

	out := make([]RemoteTokenRecord, 0, 8)
	for rows.Next() {
		var rec RemoteTokenRecord
		if err := rows.Scan(&rec.TokenID, &rec.Label, &rec.TokenHash, &rec.HashAlgo,
			&rec.CreatedAt, &rec.LastUsedAt, &rec.ExpiresAt, &rec.RevokedAt); err != nil {
			return nil, fmt.Errorf("scan remote token: %w", err)
		}
		out = append(out, rec)
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("list remote tokens: %w", err)
	}
	return out, nil
}

// GetRemoteToken returns one token row by id.
func (r *Repository) GetRemoteToken(ctx context.Context, tokenID string) (RemoteTokenRecord, error) {
	var rec RemoteTokenRecord
	err := r.db.SQL().QueryRowContext(ctx,
		`SELECT token_id, label, token_hash, hash_algo, created_at, last_used_at, expires_at, revoked_at
		   FROM remote_tokens WHERE token_id = ?`, strings.TrimSpace(tokenID),
	).Scan(&rec.TokenID, &rec.Label, &rec.TokenHash, &rec.HashAlgo,
		&rec.CreatedAt, &rec.LastUsedAt, &rec.ExpiresAt, &rec.RevokedAt)
	if errors.Is(err, sql.ErrNoRows) {
		return RemoteTokenRecord{}, ErrNotFound
	}
	if err != nil {
		return RemoteTokenRecord{}, fmt.Errorf("get remote token %s: %w", tokenID, err)
	}
	return rec, nil
}

// RevokeRemoteToken marks one token revoked. It is idempotent: revoking an
// already-revoked token returns (false, true, nil). A missing token returns
// (false, false, nil).
func (r *Repository) RevokeRemoteToken(ctx context.Context, tokenID string, atMS int64) (revoked bool, found bool, err error) {
	tokenID = strings.TrimSpace(tokenID)
	if tokenID == "" {
		return false, false, errors.New("revoke remote token: token_id is required")
	}
	if atMS <= 0 {
		return false, false, errors.New("revoke remote token: revoked_at is required")
	}
	res, err := r.db.SQL().ExecContext(ctx,
		`UPDATE remote_tokens SET revoked_at = ? WHERE token_id = ? AND revoked_at = 0`,
		atMS, tokenID,
	)
	if err != nil {
		return false, false, fmt.Errorf("revoke remote token %s: %w", tokenID, err)
	}
	if n, _ := res.RowsAffected(); n > 0 {
		return true, true, nil
	}
	if _, gerr := r.GetRemoteToken(ctx, tokenID); gerr != nil {
		if errors.Is(gerr, ErrNotFound) {
			return false, false, nil
		}
		return false, false, gerr
	}
	return false, true, nil
}

// TouchRemoteToken records the last successful use, moving the timestamp forward
// only (a stale/regressed clock can never rewind it).
func (r *Repository) TouchRemoteToken(ctx context.Context, tokenID string, atMS int64) error {
	if atMS <= 0 {
		return errors.New("touch remote token: timestamp is required")
	}
	_, err := r.db.SQL().ExecContext(ctx,
		`UPDATE remote_tokens SET last_used_at = ? WHERE token_id = ? AND last_used_at < ?`,
		atMS, strings.TrimSpace(tokenID), atMS,
	)
	if err != nil {
		return fmt.Errorf("touch remote token %s: %w", tokenID, err)
	}
	return nil
}

// InsertRemoteAudit appends one audit row and prunes the table down to the
// newest retention rows. Both statements run in one transaction.
func (r *Repository) InsertRemoteAudit(ctx context.Context, rec RemoteAuditRecord, retention int) error {
	if rec.OccurredAt <= 0 || rec.TokenID == "" || rec.Action == "" || rec.Result == "" {
		return errors.New("insert remote audit: occurred_at, token_id, action and result are required")
	}
	if retention <= 0 {
		return errors.New("insert remote audit: retention must be positive")
	}
	tx, err := r.db.SQL().BeginTx(ctx, nil)
	if err != nil {
		return fmt.Errorf("insert remote audit: begin: %w", err)
	}
	defer func() { _ = tx.Rollback() }()

	if _, err := tx.ExecContext(ctx,
		`INSERT INTO remote_control_audit
		   (occurred_at, token_id, token_label, action, target, result, client_ip)
		 VALUES (?, ?, ?, ?, ?, ?, ?)`,
		rec.OccurredAt, rec.TokenID, rec.TokenLabel, rec.Action, rec.Target, rec.Result, rec.ClientIP,
	); err != nil {
		return fmt.Errorf("insert remote audit: %w", err)
	}
	if _, err := tx.ExecContext(ctx,
		`DELETE FROM remote_control_audit
		  WHERE seq <= (SELECT COALESCE(MAX(seq), 0) - ? FROM remote_control_audit)`,
		retention,
	); err != nil {
		return fmt.Errorf("prune remote audit: %w", err)
	}
	if err := tx.Commit(); err != nil {
		return fmt.Errorf("insert remote audit: commit: %w", err)
	}
	return nil
}

// ListRemoteAudit returns the newest audit rows first, bounded by limit.
func (r *Repository) ListRemoteAudit(ctx context.Context, limit int) ([]RemoteAuditRecord, error) {
	if limit <= 0 {
		limit = 20
	}
	if limit > 200 {
		limit = 200
	}
	rows, err := r.db.SQL().QueryContext(ctx,
		`SELECT seq, occurred_at, token_id, token_label, action, target, result, client_ip
		   FROM remote_control_audit
		  ORDER BY seq DESC
		  LIMIT ?`, limit,
	)
	if err != nil {
		return nil, fmt.Errorf("list remote audit: %w", err)
	}
	defer func() { _ = rows.Close() }()

	out := make([]RemoteAuditRecord, 0, limit)
	for rows.Next() {
		var rec RemoteAuditRecord
		if err := rows.Scan(&rec.Seq, &rec.OccurredAt, &rec.TokenID, &rec.TokenLabel,
			&rec.Action, &rec.Target, &rec.Result, &rec.ClientIP); err != nil {
			return nil, fmt.Errorf("scan remote audit: %w", err)
		}
		out = append(out, rec)
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("list remote audit: %w", err)
	}
	return out, nil
}

// CountRemoteAudit returns the number of retained audit rows.
func (r *Repository) CountRemoteAudit(ctx context.Context) (int64, error) {
	var n int64
	if err := r.db.SQL().QueryRowContext(ctx,
		`SELECT COUNT(*) FROM remote_control_audit`).Scan(&n); err != nil {
		return 0, fmt.Errorf("count remote audit: %w", err)
	}
	return n, nil
}
