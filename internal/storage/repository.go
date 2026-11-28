package storage

import (
	"context"
	"crypto/ed25519"
	"database/sql"
	"errors"
	"fmt"
	"sort"

	ppcrypto "github.com/peerpolis/peerpolis/internal/crypto"
	pbv1 "github.com/peerpolis/peerpolis/pkg/protocol/v1"
	"google.golang.org/protobuf/proto"
)

// ErrNotFound is returned when a requested SQLite record does not exist.
var ErrNotFound = errors.New("storage: record not found")

// PeerRecord mirrors a row in the peers table.
type PeerRecord struct {
	UserID      string
	UserPubKey  []byte
	DisplayName string
	FirstSeenAt int64
	LastSeenAt  int64
}

// GroupRecord mirrors a row in the groups table.
type GroupRecord struct {
	GroupID           string
	Name              string
	Tier              pbv1.GroupTier
	KeyEpoch          uint64
	GroupSecret       []byte
	LocalPoolCapBytes uint64
	CreatedAt         int64
}

// GroupMemberRecord mirrors a row in the group_members table.
type GroupMemberRecord struct {
	GroupID          string
	UserID           string
	Role             pbv1.GroupRole
	ContractAccepted bool
	JoinedAt         int64
}

// GroupEventRecord pairs a deserialized GroupEvent with its SQLite DAG metadata.
type GroupEventRecord struct {
	Event        *pbv1.GroupEvent
	AuthorUserID string
	IsHead       bool
}

// Repository provides parameterized SQLite persistence for Control Plane entities.
type Repository struct {
	db *DB
}

// NewRepository wraps an initialized DB handle.
func NewRepository(db *DB) *Repository {
	return &Repository{db: db}
}

// UpsertPeer inserts or updates a peer identity record.
func (r *Repository) UpsertPeer(ctx context.Context, p PeerRecord) error {
	if p.UserID == "" || len(p.UserPubKey) != ed25519.PublicKeySize {
		return fmt.Errorf("upsert peer: invalid user_id or user_pub_key")
	}
	_, err := r.db.SQL().ExecContext(
		ctx,
		`INSERT INTO peers (user_id, user_pub_key, display_name, first_seen_at, last_seen_at)
		 VALUES (?, ?, ?, ?, ?)
		 ON CONFLICT(user_id) DO UPDATE SET
		   display_name = CASE WHEN excluded.display_name <> '' THEN excluded.display_name ELSE peers.display_name END,
		   last_seen_at = MAX(peers.last_seen_at, excluded.last_seen_at)`,
		p.UserID, p.UserPubKey, p.DisplayName, p.FirstSeenAt, p.LastSeenAt,
	)
	if err != nil {
		return fmt.Errorf("upsert peer %s: %w", p.UserID, err)
	}
	return nil
}

// GetPeer retrieves a peer by UserID.
func (r *Repository) GetPeer(ctx context.Context, userID string) (*PeerRecord, error) {
	var rec PeerRecord
	err := r.db.SQL().QueryRowContext(
		ctx,
		`SELECT user_id, user_pub_key, display_name, first_seen_at, last_seen_at
		 FROM peers WHERE user_id = ?`,
		userID,
	).Scan(&rec.UserID, &rec.UserPubKey, &rec.DisplayName, &rec.FirstSeenAt, &rec.LastSeenAt)
	if errors.Is(err, sql.ErrNoRows) {
		return nil, ErrNotFound
	}
	if err != nil {
		return nil, fmt.Errorf("get peer %s: %w", userID, err)
	}
	return &rec, nil
}

// CreateGroup inserts a new group into SQLite.
func (r *Repository) CreateGroup(ctx context.Context, g GroupRecord) error {
	if g.GroupID == "" || g.Name == "" {
		return fmt.Errorf("create group: group_id and name must not be empty")
	}
	_, err := r.db.SQL().ExecContext(
		ctx,
		`INSERT INTO groups (group_id, name, tier, key_epoch, group_secret, local_pool_cap_bytes, created_at)
		 VALUES (?, ?, ?, ?, ?, ?, ?)`,
		g.GroupID, g.Name, int32(g.Tier), g.KeyEpoch, g.GroupSecret, g.LocalPoolCapBytes, g.CreatedAt,
	)
	if err != nil {
		return fmt.Errorf("create group %s: %w", g.GroupID, err)
	}
	return nil
}

// EnsureGroup inserts a group if it does not already exist.
func (r *Repository) EnsureGroup(ctx context.Context, g GroupRecord) error {
	if g.GroupID == "" || g.Name == "" {
		return fmt.Errorf("ensure group: group_id and name must not be empty")
	}
	_, err := r.db.SQL().ExecContext(
		ctx,
		`INSERT OR IGNORE INTO groups (group_id, name, tier, key_epoch, group_secret, local_pool_cap_bytes, created_at)
		 VALUES (?, ?, ?, ?, ?, ?, ?)`,
		g.GroupID, g.Name, int32(g.Tier), g.KeyEpoch, g.GroupSecret, g.LocalPoolCapBytes, g.CreatedAt,
	)
	if err != nil {
		return fmt.Errorf("ensure group %s: %w", g.GroupID, err)
	}
	return nil
}

// GetGroup retrieves a group by GroupID.
func (r *Repository) GetGroup(ctx context.Context, groupID string) (*GroupRecord, error) {
	var rec GroupRecord
	var tier int32
	err := r.db.SQL().QueryRowContext(
		ctx,
		`SELECT group_id, name, tier, key_epoch, group_secret, local_pool_cap_bytes, created_at
		 FROM groups WHERE group_id = ?`,
		groupID,
	).Scan(&rec.GroupID, &rec.Name, &tier, &rec.KeyEpoch, &rec.GroupSecret, &rec.LocalPoolCapBytes, &rec.CreatedAt)
	if errors.Is(err, sql.ErrNoRows) {
		return nil, ErrNotFound
	}
	if err != nil {
		return nil, fmt.Errorf("get group %s: %w", groupID, err)
	}
	rec.Tier = pbv1.GroupTier(tier)
	return &rec, nil
}

// ListGroups returns all persisted groups ordered deterministically by creation time and ID.
func (r *Repository) ListGroups(ctx context.Context) ([]GroupRecord, error) {
	rows, err := r.db.SQL().QueryContext(
		ctx,
		`SELECT group_id, name, tier, key_epoch, group_secret, local_pool_cap_bytes, created_at
		 FROM groups ORDER BY created_at ASC, group_id ASC`,
	)
	if err != nil {
		return nil, fmt.Errorf("list groups: %w", err)
	}
	defer func() { _ = rows.Close() }()

	var out []GroupRecord
	for rows.Next() {
		var rec GroupRecord
		var tier int32
		if err := rows.Scan(
			&rec.GroupID, &rec.Name, &tier, &rec.KeyEpoch,
			&rec.GroupSecret, &rec.LocalPoolCapBytes, &rec.CreatedAt,
		); err != nil {
			return nil, fmt.Errorf("scan group: %w", err)
		}
		rec.Tier = pbv1.GroupTier(tier)
		out = append(out, rec)
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("iterate groups: %w", err)
	}
	return out, nil
}

// UpsertGroupMember inserts or updates a member within a group.
func (r *Repository) UpsertGroupMember(ctx context.Context, m GroupMemberRecord) error {
	if m.GroupID == "" || m.UserID == "" {
		return fmt.Errorf("upsert group member: group_id and user_id must not be empty")
	}
	accepted := 0
	if m.ContractAccepted {
		accepted = 1
	}
	_, err := r.db.SQL().ExecContext(
		ctx,
		`INSERT INTO group_members (group_id, user_id, role, contract_accepted, joined_at)
		 VALUES (?, ?, ?, ?, ?)
		 ON CONFLICT(group_id, user_id) DO UPDATE SET
		   role = excluded.role,
		   contract_accepted = MAX(group_members.contract_accepted, excluded.contract_accepted)`,
		m.GroupID, m.UserID, int32(m.Role), accepted, m.JoinedAt,
	)
	if err != nil {
		return fmt.Errorf("upsert group member %s/%s: %w", m.GroupID, m.UserID, err)
	}
	return nil
}

// ListGroupMembers returns all members of a group ordered by joined_at and user_id.
func (r *Repository) ListGroupMembers(ctx context.Context, groupID string) ([]GroupMemberRecord, error) {
	rows, err := r.db.SQL().QueryContext(
		ctx,
		`SELECT group_id, user_id, role, contract_accepted, joined_at
		 FROM group_members WHERE group_id = ? ORDER BY joined_at ASC, user_id ASC`,
		groupID,
	)
	if err != nil {
		return nil, fmt.Errorf("list group members %s: %w", groupID, err)
	}
	defer func() { _ = rows.Close() }()

	var out []GroupMemberRecord
	for rows.Next() {
		var rec GroupMemberRecord
		var role int32
		var accepted int
		if err := rows.Scan(&rec.GroupID, &rec.UserID, &role, &accepted, &rec.JoinedAt); err != nil {
			return nil, fmt.Errorf("scan group member: %w", err)
		}
		rec.Role = pbv1.GroupRole(role)
		rec.ContractAccepted = accepted != 0
		out = append(out, rec)
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("iterate group members: %w", err)
	}
	return out, nil
}

// CountGroupMembers returns the number of persisted members in groupID.
func (r *Repository) CountGroupMembers(ctx context.Context, groupID string) (int, error) {
	var count int
	if err := r.db.SQL().QueryRowContext(
		ctx,
		`SELECT COUNT(1) FROM group_members WHERE group_id = ?`,
		groupID,
	).Scan(&count); err != nil {
		return 0, fmt.Errorf("count group members %s: %w", groupID, err)
	}
	return count, nil
}

// CountGroupEvents returns the number of persisted Merkle-DAG events in groupID.
func (r *Repository) CountGroupEvents(ctx context.Context, groupID string) (int, error) {
	var count int
	if err := r.db.SQL().QueryRowContext(
		ctx,
		`SELECT COUNT(1) FROM group_events WHERE group_id = ?`,
		groupID,
	).Scan(&count); err != nil {
		return 0, fmt.Errorf("count group events %s: %w", groupID, err)
	}
	return count, nil
}

// InsertGroupEvent idempotently inserts ev into group_events and deterministically updates
// group_events.is_head for both existing parents and any already-present out-of-order children.
// Returns inserted=false if event_id already exists.
func (r *Repository) InsertGroupEvent(ctx context.Context, ev *pbv1.GroupEvent, authorUserID string) (bool, error) {
	if ev == nil || ev.EventId == "" || ev.GroupId == "" {
		return false, fmt.Errorf("insert group event: invalid event")
	}
	if authorUserID == "" {
		return false, fmt.Errorf("insert group event: empty author_user_id")
	}

	raw, err := ppcrypto.MarshalDeterministic(ev)
	if err != nil {
		return false, fmt.Errorf("insert group event %s: marshal: %w", ev.EventId, err)
	}

	tx, err := r.db.SQL().BeginTx(ctx, nil)
	if err != nil {
		return false, fmt.Errorf("insert group event %s: begin tx: %w", ev.EventId, err)
	}
	defer func() { _ = tx.Rollback() }()

	var exists int
	if err := tx.QueryRowContext(
		ctx,
		`SELECT COUNT(1) FROM group_events WHERE event_id = ?`,
		ev.EventId,
	).Scan(&exists); err != nil {
		return false, fmt.Errorf("insert group event %s: check exists: %w", ev.EventId, err)
	}
	if exists > 0 {
		return false, nil
	}

	// Determine whether an already-persisted out-of-order child already cites ev.EventId as a parent.
	isHead := 1
	rows, err := tx.QueryContext(
		ctx,
		`SELECT raw_protobuf FROM group_events WHERE group_id = ?`,
		ev.GroupId,
	)
	if err != nil {
		return false, fmt.Errorf("insert group event %s: scan existing children: %w", ev.EventId, err)
	}
	for rows.Next() {
		var existingRaw []byte
		if err := rows.Scan(&existingRaw); err != nil {
			_ = rows.Close()
			return false, fmt.Errorf("insert group event %s: scan child blob: %w", ev.EventId, err)
		}
		var existingEv pbv1.GroupEvent
		if err := proto.Unmarshal(existingRaw, &existingEv); err != nil {
			_ = rows.Close()
			return false, fmt.Errorf("insert group event %s: unmarshal existing event: %w", ev.EventId, err)
		}
		for _, pid := range existingEv.ParentEventIds {
			if pid == ev.EventId {
				isHead = 0
				break
			}
		}
		if isHead == 0 {
			break
		}
	}
	if err := rows.Err(); err != nil {
		_ = rows.Close()
		return false, fmt.Errorf("insert group event %s: iterate existing children: %w", ev.EventId, err)
	}
	if err := rows.Close(); err != nil {
		return false, fmt.Errorf("insert group event %s: close child cursor: %w", ev.EventId, err)
	}

	if _, err := tx.ExecContext(
		ctx,
		`INSERT INTO group_events (event_id, group_id, key_epoch, author_user_id, event_type, timestamp, raw_protobuf, is_head)
		 VALUES (?, ?, ?, ?, ?, ?, ?, ?)`,
		ev.EventId, ev.GroupId, ev.KeyEpoch, authorUserID, ev.EventType, ev.Timestamp, raw, isHead,
	); err != nil {
		return false, fmt.Errorf("insert group event %s: insert row: %w", ev.EventId, err)
	}

	for _, parentID := range ev.ParentEventIds {
		if parentID == "" {
			continue
		}
		if _, err := tx.ExecContext(
			ctx,
			`UPDATE group_events SET is_head = 0 WHERE group_id = ? AND event_id = ?`,
			ev.GroupId, parentID,
		); err != nil {
			return false, fmt.Errorf("insert group event %s: clear parent head %s: %w", ev.EventId, parentID, err)
		}
	}

	// Deterministic M1 projection: MEMBER_UPDATE updates peers and group_members atomically.
	if ev.EventType == "MEMBER_UPDATE" && len(ev.Payload) > 0 {
		var member pbv1.GroupMember
		if err := proto.Unmarshal(ev.Payload, &member); err == nil && len(member.UserPubKey) == ed25519.PublicKeySize {
			memberUserID, derr := ppcrypto.DeriveUserID(ed25519.PublicKey(member.UserPubKey))
			if derr == nil {
				joinedAt := member.JoinedAt
				if joinedAt <= 0 {
					joinedAt = ev.Timestamp
				}
				if _, err := tx.ExecContext(
					ctx,
					`INSERT INTO peers (user_id, user_pub_key, display_name, first_seen_at, last_seen_at)
					 VALUES (?, ?, '', ?, ?)
					 ON CONFLICT(user_id) DO UPDATE SET last_seen_at = MAX(peers.last_seen_at, excluded.last_seen_at)`,
					memberUserID, member.UserPubKey, joinedAt, ev.Timestamp,
				); err != nil {
					return false, fmt.Errorf("insert group event %s: upsert member peer: %w", ev.EventId, err)
				}
				accepted := 0
				if member.ContractAccepted {
					accepted = 1
				}
				if _, err := tx.ExecContext(
					ctx,
					`INSERT INTO group_members (group_id, user_id, role, contract_accepted, joined_at)
					 VALUES (?, ?, ?, ?, ?)
					 ON CONFLICT(group_id, user_id) DO UPDATE SET
					   role = excluded.role,
					   contract_accepted = MAX(group_members.contract_accepted, excluded.contract_accepted)`,
					ev.GroupId, memberUserID, int32(member.Role), accepted, joinedAt,
				); err != nil {
					return false, fmt.Errorf("insert group event %s: upsert group member: %w", ev.EventId, err)
				}
			}
		}
	}

	if err := tx.Commit(); err != nil {
		return false, fmt.Errorf("insert group event %s: commit: %w", ev.EventId, err)
	}
	return true, nil
}

// GetGroupHeadEventIDs returns all current DAG tip event IDs (is_head = 1) sorted lexicographically.
func (r *Repository) GetGroupHeadEventIDs(ctx context.Context, groupID string) ([]string, error) {
	rows, err := r.db.SQL().QueryContext(
		ctx,
		`SELECT event_id FROM group_events WHERE group_id = ? AND is_head = 1 ORDER BY event_id ASC`,
		groupID,
	)
	if err != nil {
		return nil, fmt.Errorf("get group heads %s: %w", groupID, err)
	}
	defer func() { _ = rows.Close() }()

	var heads []string
	for rows.Next() {
		var id string
		if err := rows.Scan(&id); err != nil {
			return nil, fmt.Errorf("scan group head %s: %w", groupID, err)
		}
		heads = append(heads, id)
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("iterate group heads %s: %w", groupID, err)
	}
	return heads, nil
}

// GetGroupEventIDs returns all persisted event IDs for groupID in deterministic order.
func (r *Repository) GetGroupEventIDs(ctx context.Context, groupID string) ([]string, error) {
	rows, err := r.db.SQL().QueryContext(
		ctx,
		`SELECT event_id FROM group_events WHERE group_id = ? ORDER BY timestamp ASC, event_id ASC`,
		groupID,
	)
	if err != nil {
		return nil, fmt.Errorf("get group event ids %s: %w", groupID, err)
	}
	defer func() { _ = rows.Close() }()

	var ids []string
	for rows.Next() {
		var id string
		if err := rows.Scan(&id); err != nil {
			return nil, fmt.Errorf("scan event id %s: %w", groupID, err)
		}
		ids = append(ids, id)
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("iterate event ids %s: %w", groupID, err)
	}
	return ids, nil
}

// HasGroupEvent reports whether eventID exists in groupID.
func (r *Repository) HasGroupEvent(ctx context.Context, groupID, eventID string) (bool, error) {
	var count int
	if err := r.db.SQL().QueryRowContext(
		ctx,
		`SELECT COUNT(1) FROM group_events WHERE group_id = ? AND event_id = ?`,
		groupID, eventID,
	).Scan(&count); err != nil {
		return false, fmt.Errorf("has group event %s/%s: %w", groupID, eventID, err)
	}
	return count > 0, nil
}

// ListGroupEvents returns stored events for groupID in deterministic order (timestamp ASC, event_id ASC).
func (r *Repository) ListGroupEvents(ctx context.Context, groupID string, headsOnly bool, limit int) ([]GroupEventRecord, error) {
	var (
		rows *sql.Rows
		err  error
	)
	switch {
	case headsOnly && limit > 0:
		rows, err = r.db.SQL().QueryContext(
			ctx,
			`SELECT author_user_id, raw_protobuf, is_head
			 FROM group_events WHERE group_id = ? AND is_head = 1
			 ORDER BY timestamp ASC, event_id ASC LIMIT ?`,
			groupID, limit,
		)
	case headsOnly:
		rows, err = r.db.SQL().QueryContext(
			ctx,
			`SELECT author_user_id, raw_protobuf, is_head
			 FROM group_events WHERE group_id = ? AND is_head = 1
			 ORDER BY timestamp ASC, event_id ASC`,
			groupID,
		)
	case limit > 0:
		rows, err = r.db.SQL().QueryContext(
			ctx,
			`SELECT author_user_id, raw_protobuf, is_head
			 FROM group_events WHERE group_id = ?
			 ORDER BY timestamp ASC, event_id ASC LIMIT ?`,
			groupID, limit,
		)
	default:
		rows, err = r.db.SQL().QueryContext(
			ctx,
			`SELECT author_user_id, raw_protobuf, is_head
			 FROM group_events WHERE group_id = ?
			 ORDER BY timestamp ASC, event_id ASC`,
			groupID,
		)
	}
	if err != nil {
		return nil, fmt.Errorf("list group events %s: %w", groupID, err)
	}
	defer func() { _ = rows.Close() }()

	var out []GroupEventRecord
	for rows.Next() {
		var authorID string
		var raw []byte
		var isHeadInt int
		if err := rows.Scan(&authorID, &raw, &isHeadInt); err != nil {
			return nil, fmt.Errorf("scan group event %s: %w", groupID, err)
		}
		var ev pbv1.GroupEvent
		if err := proto.Unmarshal(raw, &ev); err != nil {
			return nil, fmt.Errorf("unmarshal group event %s: %w", groupID, err)
		}
		out = append(out, GroupEventRecord{
			Event:        &ev,
			AuthorUserID: authorID,
			IsHead:       isHeadInt != 0,
		})
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("iterate group events %s: %w", groupID, err)
	}
	return out, nil
}

// GetMissingEvents returns all local events for groupID not present in remoteKnown,
// sorted topologically (parents strictly before children) with deterministic tie-breaking.
func (r *Repository) GetMissingEvents(ctx context.Context, groupID string, remoteKnown map[string]struct{}) ([]*pbv1.GroupEvent, error) {
	allRecords, err := r.ListGroupEvents(ctx, groupID, false, 0)
	if err != nil {
		return nil, err
	}

	missingByID := make(map[string]*pbv1.GroupEvent)
	for _, rec := range allRecords {
		if _, known := remoteKnown[rec.Event.EventId]; known {
			continue
		}
		missingByID[rec.Event.EventId] = rec.Event
	}
	if len(missingByID) == 0 {
		return nil, nil
	}

	inDegree := make(map[string]int, len(missingByID))
	children := make(map[string][]string, len(missingByID))
	for id, ev := range missingByID {
		inDegree[id] = 0
		for _, pid := range ev.ParentEventIds {
			if _, inMissing := missingByID[pid]; inMissing {
				inDegree[id]++
				children[pid] = append(children[pid], id)
			}
		}
	}

	lessEvents := func(a, b string) bool {
		ea, eb := missingByID[a], missingByID[b]
		if ea.Timestamp != eb.Timestamp {
			return ea.Timestamp < eb.Timestamp
		}
		return ea.EventId < eb.EventId
	}

	var ready []string
	for id, deg := range inDegree {
		if deg == 0 {
			ready = append(ready, id)
		}
	}
	sort.Slice(ready, func(i, j int) bool { return lessEvents(ready[i], ready[j]) })

	ordered := make([]*pbv1.GroupEvent, 0, len(missingByID))
	for len(ready) > 0 {
		cur := ready[0]
		ready = ready[1:]
		ordered = append(ordered, missingByID[cur])

		for _, childID := range children[cur] {
			inDegree[childID]--
			if inDegree[childID] == 0 {
				ready = append(ready, childID)
			}
		}
		sort.Slice(ready, func(i, j int) bool { return lessEvents(ready[i], ready[j]) })
	}

	// Fallback in the unlikely case of a cycle in malformed data: append any remaining deterministically.
	if len(ordered) < len(missingByID) {
		emitted := make(map[string]struct{}, len(ordered))
		for _, ev := range ordered {
			emitted[ev.EventId] = struct{}{}
		}
		var rem []string
		for id := range missingByID {
			if _, ok := emitted[id]; !ok {
				rem = append(rem, id)
			}
		}
		sort.Slice(rem, func(i, j int) bool { return lessEvents(rem[i], rem[j]) })
		for _, id := range rem {
			ordered = append(ordered, missingByID[id])
		}
	}

	return ordered, nil
}
