package source

import (
	"context"
	"encoding/base64"
	"errors"
	"fmt"
	"sort"
	"strings"
	"sync"
	"time"
)

// Role identifies which side of the Debrid source contract a persisted record
// belongs to: the peer that asked (requester) or the peer that fills (owner).
type Role string

const (
	RoleRequester Role = "requester"
	RoleOwner     Role = "owner"
)

// ErrRecordNotFound is returned by Store implementations when no row matches.
var ErrRecordNotFound = errors.New("record not found")

// Record is one persisted requester request or owner fill. It mirrors the
// debrid_source_requests table (migration 009) and the local gRPC DTO.
type Record struct {
	RequestID string
	Role      Role
	State     string
	ErrorCode string
	// CancelSource is "", "requester", "owner", or "restart".
	CancelSource string

	CancelConfirmed               bool
	ProviderSpendStopped          bool
	ProviderSpendAlreadyCommitted bool

	InfoHash     string
	FileIndex    int32
	ExpectedSize uint64
	FilePath     string
	FileSize     uint64
	MimeType     string

	PeerID          string
	RequesterUserID string
	RequesterPeerID string

	FillRequestID string
	TransferID    string

	BytesFetched  uint64
	VerifiedBytes uint64

	RetainedUntil time.Time
	CreatedAt     time.Time
	UpdatedAt     time.Time
	TerminalAt    time.Time

	// FillKey is lower(info_hash)||"|"||file_index; it backs the partial unique
	// index that keeps one active owner fill per file.
	FillKey string
}

// Terminal reports whether the record is in a terminal state.
func (r Record) Terminal() bool {
	switch r.State {
	case stateExpired, stateFailed, stateCancelled, stateRejected:
		return true
	default:
		return false
	}
}

// ListFilter selects persisted records. Zero values select both roles, any
// state, no lower time bound, the default limit, and the first page.
type ListFilter struct {
	Role         Role
	States       []string
	UpdatedSince time.Time
	Limit        int
	PageToken    string
}

const (
	defaultListLimit = 50
	maxListLimit     = 200
)

func (f *ListFilter) normalize() {
	if f.Limit <= 0 {
		f.Limit = defaultListLimit
	}
	if f.Limit > maxListLimit {
		f.Limit = maxListLimit
	}
}

// Store persists the Debrid source lifecycle. Production uses the SQLite
// implementation; tests may use NewMemoryStore.
type Store interface {
	Upsert(ctx context.Context, rec Record) error
	Get(ctx context.Context, requestID string, role Role) (*Record, error)
	List(ctx context.Context, filter ListFilter) ([]Record, string, error)
	// MarkInterrupted transitions every non-terminal record to FAILED/INTERRUPTED
	// and returns the updated owner rows so the caller can release retention.
	MarkInterrupted(ctx context.Context, now time.Time) ([]Record, error)
	// Prune deletes terminal records older than olderThan and then caps the
	// terminal history per role at perRoleMax entries.
	Prune(ctx context.Context, olderThan time.Time, perRoleMax int) (int, error)
}

// activeStates are the non-terminal states persisted for a live request/fill.
var activeStates = []string{stateQueued, stateFetching, stateVerified}

// NewMemoryStore returns an in-memory Store for tests and for callers that do
// not wire SQLite. It is safe for concurrent use.
func NewMemoryStore() Store { return &memoryStore{records: make(map[string]Record)} }

type memoryStore struct {
	mu      sync.Mutex
	records map[string]Record
}

func memoryKey(requestID string, role Role) string { return string(role) + "\x00" + requestID }

func (m *memoryStore) Upsert(_ context.Context, rec Record) error {
	rec.RequestID = strings.TrimSpace(rec.RequestID)
	if rec.RequestID == "" || (rec.Role != RoleRequester && rec.Role != RoleOwner) {
		return errors.New("store: invalid record")
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	m.records[memoryKey(rec.RequestID, rec.Role)] = rec
	return nil
}

func (m *memoryStore) Get(_ context.Context, requestID string, role Role) (*Record, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	rec, ok := m.records[memoryKey(strings.TrimSpace(requestID), role)]
	if !ok {
		return nil, ErrRecordNotFound
	}
	return &rec, nil
}

func (m *memoryStore) List(_ context.Context, filter ListFilter) ([]Record, string, error) {
	filter.normalize()
	stateSet := make(map[string]struct{}, len(filter.States))
	for _, st := range filter.States {
		stateSet[st] = struct{}{}
	}
	m.mu.Lock()
	all := make([]Record, 0, len(m.records))
	for _, rec := range m.records {
		all = append(all, rec)
	}
	m.mu.Unlock()
	sort.Slice(all, func(i, j int) bool {
		if !all[i].UpdatedAt.Equal(all[j].UpdatedAt) {
			return all[i].UpdatedAt.After(all[j].UpdatedAt)
		}
		if all[i].RequestID != all[j].RequestID {
			return all[i].RequestID < all[j].RequestID
		}
		return all[i].Role < all[j].Role
	})
	cursor, err := decodePageToken(filter.PageToken)
	if err != nil {
		return nil, "", err
	}
	out := make([]Record, 0, filter.Limit)
	next := ""
	for _, rec := range all {
		if filter.Role != "" && rec.Role != filter.Role {
			continue
		}
		if len(stateSet) > 0 {
			if _, ok := stateSet[rec.State]; !ok {
				continue
			}
		}
		if !filter.UpdatedSince.IsZero() && rec.UpdatedAt.Before(filter.UpdatedSince) {
			continue
		}
		if cursor != nil && !afterCursor(rec, *cursor) {
			continue
		}
		if len(out) >= filter.Limit {
			next = encodePageToken(out[len(out)-1])
			break
		}
		out = append(out, rec)
	}
	return out, next, nil
}

func (m *memoryStore) MarkInterrupted(_ context.Context, now time.Time) ([]Record, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	var owners []Record
	for key, rec := range m.records {
		if rec.Terminal() {
			continue
		}
		rec.State = stateFailed
		rec.ErrorCode = errInterrupted
		rec.CancelSource = "restart"
		rec.CancelConfirmed = true
		rec.ProviderSpendStopped = true
		rec.RetainedUntil = time.Time{}
		rec.TerminalAt = now
		rec.UpdatedAt = now
		m.records[key] = rec
		if rec.Role == RoleOwner {
			owners = append(owners, rec)
		}
	}
	return owners, nil
}

func (m *memoryStore) Prune(_ context.Context, olderThan time.Time, perRoleMax int) (int, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	pruned := 0
	byRole := map[Role][]string{}
	for key, rec := range m.records {
		if !rec.Terminal() {
			continue
		}
		if !olderThan.IsZero() && rec.UpdatedAt.Before(olderThan) {
			delete(m.records, key)
			pruned++
			continue
		}
		byRole[rec.Role] = append(byRole[rec.Role], key)
	}
	if perRoleMax > 0 {
		for role, keys := range byRole {
			if len(keys) <= perRoleMax {
				continue
			}
			recs := make([]Record, 0, len(keys))
			for _, key := range keys {
				recs = append(recs, m.records[key])
			}
			sort.Slice(recs, func(i, j int) bool {
				if !recs[i].UpdatedAt.Equal(recs[j].UpdatedAt) {
					return recs[i].UpdatedAt.After(recs[j].UpdatedAt)
				}
				return recs[i].RequestID < recs[j].RequestID
			})
			for _, rec := range recs[perRoleMax:] {
				delete(m.records, memoryKey(rec.RequestID, role))
				pruned++
			}
		}
	}
	return pruned, nil
}

type listCursor struct {
	UpdatedAt time.Time
	RequestID string
	Role      Role
}

func encodePageToken(rec Record) string {
	raw := fmt.Sprintf("%d|%s|%s", rec.UpdatedAt.UnixMilli(), rec.RequestID, rec.Role)
	return base64.RawURLEncoding.EncodeToString([]byte(raw))
}

func decodePageToken(token string) (*listCursor, error) {
	token = strings.TrimSpace(token)
	if token == "" {
		return nil, nil
	}
	decoded, err := base64.RawURLEncoding.DecodeString(token)
	if err != nil {
		return nil, errors.New("store: invalid page token")
	}
	parts := strings.SplitN(string(decoded), "|", 3)
	if len(parts) != 3 {
		return nil, errors.New("store: invalid page token")
	}
	var ms int64
	if _, err := fmt.Sscanf(parts[0], "%d", &ms); err != nil {
		return nil, errors.New("store: invalid page token")
	}
	role := Role(parts[2])
	if role != RoleRequester && role != RoleOwner {
		return nil, errors.New("store: invalid page token")
	}
	return &listCursor{UpdatedAt: time.UnixMilli(ms).UTC(), RequestID: parts[1], Role: role}, nil
}

// afterCursor reports whether rec sorts strictly after cursor in
// (updated_at DESC, request_id ASC, role ASC) order.
func afterCursor(rec Record, cursor listCursor) bool {
	if !rec.UpdatedAt.Equal(cursor.UpdatedAt) {
		return rec.UpdatedAt.Before(cursor.UpdatedAt)
	}
	if rec.RequestID != cursor.RequestID {
		return rec.RequestID > cursor.RequestID
	}
	return rec.Role > cursor.Role
}
