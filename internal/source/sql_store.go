package source

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"strings"
	"time"
)

// SQLStore persists the Debrid source lifecycle in the daemon SQLite database
// (migration 009_debrid_source_requests.sql). It is safe for concurrent use via
// the underlying single-writer database/sql pool.
type SQLStore struct {
	db *sql.DB
}

// NewSQLStore wraps an existing database handle. A nil handle is an error.
func NewSQLStore(db *sql.DB) (*SQLStore, error) {
	if db == nil {
		return nil, errors.New("source: sql store requires a database handle")
	}
	return &SQLStore{db: db}, nil
}

const recordColumns = `request_id, role, state, error_code, cancel_source,
	cancel_confirmed, provider_spend_stopped, provider_spend_already_committed,
	info_hash, file_index, expected_size, file_path, file_size, mime_type,
	peer_id, requester_user_id, requester_peer_id, fill_request_id, transfer_id,
	bytes_fetched, verified_bytes, retained_until_ms, created_at_ms, updated_at_ms,
	terminal_at_ms, fill_key`

func millis(t time.Time) int64 {
	if t.IsZero() {
		return 0
	}
	return t.UTC().UnixMilli()
}

func fromMillis(ms int64) time.Time {
	if ms <= 0 {
		return time.Time{}
	}
	return time.UnixMilli(ms).UTC()
}

func boolInt(v bool) int {
	if v {
		return 1
	}
	return 0
}

// Upsert inserts or updates one record. created_at_ms is preserved on update.
func (s *SQLStore) Upsert(ctx context.Context, rec Record) error {
	rec.RequestID = strings.TrimSpace(rec.RequestID)
	if rec.RequestID == "" || (rec.Role != RoleRequester && rec.Role != RoleOwner) {
		return errors.New("source: invalid record")
	}
	now := time.Now().UTC()
	if rec.CreatedAt.IsZero() {
		rec.CreatedAt = now
	}
	if rec.UpdatedAt.IsZero() {
		rec.UpdatedAt = now
	}
	const q = `INSERT INTO debrid_source_requests (
		` + recordColumns + `
	) VALUES (?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?)
	ON CONFLICT(request_id, role) DO UPDATE SET
		state = excluded.state,
		error_code = excluded.error_code,
		cancel_source = excluded.cancel_source,
		cancel_confirmed = excluded.cancel_confirmed,
		provider_spend_stopped = excluded.provider_spend_stopped,
		provider_spend_already_committed = excluded.provider_spend_already_committed,
		info_hash = excluded.info_hash,
		file_index = excluded.file_index,
		expected_size = excluded.expected_size,
		file_path = excluded.file_path,
		file_size = excluded.file_size,
		mime_type = excluded.mime_type,
		peer_id = excluded.peer_id,
		requester_user_id = excluded.requester_user_id,
		requester_peer_id = excluded.requester_peer_id,
		fill_request_id = excluded.fill_request_id,
		transfer_id = excluded.transfer_id,
		bytes_fetched = excluded.bytes_fetched,
		verified_bytes = excluded.verified_bytes,
		retained_until_ms = excluded.retained_until_ms,
		updated_at_ms = excluded.updated_at_ms,
		terminal_at_ms = excluded.terminal_at_ms,
		fill_key = excluded.fill_key`
	_, err := s.db.ExecContext(ctx, q,
		rec.RequestID, string(rec.Role), rec.State, rec.ErrorCode, rec.CancelSource,
		boolInt(rec.CancelConfirmed), boolInt(rec.ProviderSpendStopped), boolInt(rec.ProviderSpendAlreadyCommitted),
		rec.InfoHash, rec.FileIndex, rec.ExpectedSize, rec.FilePath, rec.FileSize, rec.MimeType,
		rec.PeerID, rec.RequesterUserID, rec.RequesterPeerID, rec.FillRequestID, rec.TransferID,
		rec.BytesFetched, rec.VerifiedBytes, millis(rec.RetainedUntil), millis(rec.CreatedAt), millis(rec.UpdatedAt),
		millis(rec.TerminalAt), rec.FillKey,
	)
	if err != nil {
		return fmt.Errorf("upsert debrid source record: %w", err)
	}
	return nil
}

// Get returns one record by id and role.
func (s *SQLStore) Get(ctx context.Context, requestID string, role Role) (*Record, error) {
	row := s.db.QueryRowContext(ctx,
		`SELECT `+recordColumns+` FROM debrid_source_requests WHERE request_id = ? AND role = ?`,
		strings.TrimSpace(requestID), string(role),
	)
	rec, err := scanRecord(row)
	if errors.Is(err, sql.ErrNoRows) {
		return nil, ErrRecordNotFound
	}
	if err != nil {
		return nil, err
	}
	return &rec, nil
}

func (s *SQLStore) List(ctx context.Context, filter ListFilter) ([]Record, string, error) {
	filter.normalize()
	var (
		where []string
		args  []any
	)
	if filter.Role != "" {
		where = append(where, "role = ?")
		args = append(args, string(filter.Role))
	}
	if len(filter.States) > 0 {
		placeholders := make([]string, 0, len(filter.States))
		for _, st := range filter.States {
			placeholders = append(placeholders, "?")
			args = append(args, st)
		}
		where = append(where, "state IN ("+strings.Join(placeholders, ",")+")")
	}
	if !filter.UpdatedSince.IsZero() {
		where = append(where, "updated_at_ms >= ?")
		args = append(args, millis(filter.UpdatedSince))
	}
	cursor, err := decodePageToken(filter.PageToken)
	if err != nil {
		return nil, "", err
	}
	if cursor != nil {
		where = append(where, `(updated_at_ms < ? OR (updated_at_ms = ? AND (request_id > ? OR (request_id = ? AND role > ?))))`)
		args = append(args, millis(cursor.UpdatedAt), millis(cursor.UpdatedAt), cursor.RequestID, cursor.RequestID, string(cursor.Role))
	}
	query := `SELECT ` + recordColumns + ` FROM debrid_source_requests`
	if len(where) > 0 {
		query += " WHERE " + strings.Join(where, " AND ")
	}
	query += " ORDER BY updated_at_ms DESC, request_id ASC, role ASC LIMIT ?"
	args = append(args, filter.Limit+1)
	rows, err := s.db.QueryContext(ctx, query, args...)
	if err != nil {
		return nil, "", fmt.Errorf("list debrid source records: %w", err)
	}
	defer func() { _ = rows.Close() }()
	out := make([]Record, 0, filter.Limit)
	for rows.Next() {
		rec, err := scanRecord(rows)
		if err != nil {
			return nil, "", err
		}
		out = append(out, rec)
	}
	if err := rows.Err(); err != nil {
		return nil, "", fmt.Errorf("list debrid source records: %w", err)
	}
	next := ""
	if len(out) > filter.Limit {
		out = out[:filter.Limit]
		next = encodePageToken(out[len(out)-1])
	}
	return out, next, nil
}

// MarkInterrupted transitions every non-terminal row to FAILED/INTERRUPTED.
func (s *SQLStore) MarkInterrupted(ctx context.Context, now time.Time) ([]Record, error) {
	tx, err := s.db.BeginTx(ctx, nil)
	if err != nil {
		return nil, fmt.Errorf("mark interrupted: begin: %w", err)
	}
	defer func() { _ = tx.Rollback() }()
	rows, err := tx.QueryContext(ctx,
		`SELECT `+recordColumns+` FROM debrid_source_requests WHERE state IN (?,?,?)`,
		stateQueued, stateFetching, stateVerified,
	)
	if err != nil {
		return nil, fmt.Errorf("mark interrupted: select: %w", err)
	}
	var owners []Record
	for rows.Next() {
		rec, err := scanRecord(rows)
		if err != nil {
			_ = rows.Close()
			return nil, err
		}
		if rec.Role == RoleOwner {
			owners = append(owners, rec)
		}
	}
	if err := rows.Close(); err != nil {
		return nil, fmt.Errorf("mark interrupted: close: %w", err)
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("mark interrupted: rows: %w", err)
	}
	nowMS := millis(now)
	if _, err := tx.ExecContext(ctx,
		`UPDATE debrid_source_requests SET
			state = ?, error_code = ?, cancel_source = 'restart',
			cancel_confirmed = 1, provider_spend_stopped = 1,
			retained_until_ms = 0, terminal_at_ms = ?, updated_at_ms = ?
		 WHERE state IN (?,?,?)`,
		stateFailed, errInterrupted, nowMS, nowMS, stateQueued, stateFetching, stateVerified,
	); err != nil {
		return nil, fmt.Errorf("mark interrupted: update: %w", err)
	}
	if err := tx.Commit(); err != nil {
		return nil, fmt.Errorf("mark interrupted: commit: %w", err)
	}
	for i := range owners {
		owners[i].State = stateFailed
		owners[i].ErrorCode = errInterrupted
		owners[i].CancelSource = "restart"
		owners[i].CancelConfirmed = true
		owners[i].ProviderSpendStopped = true
		owners[i].RetainedUntil = time.Time{}
		owners[i].TerminalAt = now
		owners[i].UpdatedAt = now
	}
	return owners, nil
}

// Prune deletes terminal rows older than olderThan and caps terminal history
// per role at perRoleMax entries.
func (s *SQLStore) Prune(ctx context.Context, olderThan time.Time, perRoleMax int) (int, error) {
	total := 0
	if !olderThan.IsZero() {
		res, err := s.db.ExecContext(ctx,
			`DELETE FROM debrid_source_requests
			 WHERE state IN (?,?,?,?) AND updated_at_ms < ?`,
			stateExpired, stateFailed, stateCancelled, stateRejected, millis(olderThan),
		)
		if err != nil {
			return total, fmt.Errorf("prune debrid source records: %w", err)
		}
		if n, err := res.RowsAffected(); err == nil {
			total += int(n)
		}
	}
	if perRoleMax > 0 {
		for _, role := range []Role{RoleRequester, RoleOwner} {
			res, err := s.db.ExecContext(ctx,
				`DELETE FROM debrid_source_requests
				 WHERE role = ? AND state IN (?,?,?,?)
				   AND rowid NOT IN (
					SELECT rowid FROM debrid_source_requests
					WHERE role = ? AND state IN (?,?,?,?)
					ORDER BY updated_at_ms DESC, request_id ASC LIMIT ?
				   )`,
				string(role), stateExpired, stateFailed, stateCancelled, stateRejected,
				string(role), stateExpired, stateFailed, stateCancelled, stateRejected, perRoleMax,
			)
			if err != nil {
				return total, fmt.Errorf("prune debrid source records: %w", err)
			}
			if n, err := res.RowsAffected(); err == nil {
				total += int(n)
			}
		}
	}
	return total, nil
}

type rowScanner interface {
	Scan(dest ...any) error
}

func scanRecord(row rowScanner) (Record, error) {
	var (
		rec                                            Record
		role                                           string
		cancelConfirmed, spendStopped, spendCommitted  int
		fileIndex                                      int64
		expectedSize, fileSize, bytesFetched, verified int64
		retainedMS, createdMS, updatedMS, terminalMS   int64
	)
	if err := row.Scan(
		&rec.RequestID, &role, &rec.State, &rec.ErrorCode, &rec.CancelSource,
		&cancelConfirmed, &spendStopped, &spendCommitted,
		&rec.InfoHash, &fileIndex, &expectedSize, &rec.FilePath, &fileSize, &rec.MimeType,
		&rec.PeerID, &rec.RequesterUserID, &rec.RequesterPeerID, &rec.FillRequestID, &rec.TransferID,
		&bytesFetched, &verified, &retainedMS, &createdMS, &updatedMS, &terminalMS, &rec.FillKey,
	); err != nil {
		return rec, err
	}
	rec.Role = Role(role)
	rec.CancelConfirmed = cancelConfirmed != 0
	rec.ProviderSpendStopped = spendStopped != 0
	rec.ProviderSpendAlreadyCommitted = spendCommitted != 0
	rec.FileIndex = int32(fileIndex)
	rec.ExpectedSize = uint64(expectedSize)
	rec.FileSize = uint64(fileSize)
	rec.BytesFetched = uint64(bytesFetched)
	rec.VerifiedBytes = uint64(verified)
	rec.RetainedUntil = fromMillis(retainedMS)
	rec.CreatedAt = fromMillis(createdMS)
	rec.UpdatedAt = fromMillis(updatedMS)
	rec.TerminalAt = fromMillis(terminalMS)
	return rec, nil
}
