package storage

import (
	"bytes"
	"context"
	"crypto/ed25519"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"path"
	"path/filepath"
	"sort"
	"strings"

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

// GroupContractRecord mirrors a row in the group_contracts table.
type GroupContractRecord struct {
	Contract *pbv1.GroupContract
	IsActive bool
}

// ShareMountRecord mirrors a row in the share_mounts table.
type ShareMountRecord struct {
	MountID              string
	LocalPath            string
	GroupID              string
	RequestProactiveSeed bool
	SwarmVisibility      pbv1.SwarmVisibility
	InfoHashV2           []byte
	InfoHashV1           []byte
	LastIndexedAt        int64
	// GlobalShareID is the provenance marker for Milestone 12 global shared folders:
	// empty for explicit AddShare/AddShareMount rows, non-empty for derived rows that
	// were materialized from a global_share_mounts entry.
	GlobalShareID string
}

// IsDerived reports whether the mount was materialized from a global share.
func (m ShareMountRecord) IsDerived() bool { return m.GlobalShareID != "" }

// shareMountColumns is the canonical SELECT list for share_mounts; keep every query in
// sync through scanShareMount so provenance can never drift between call sites.
const shareMountColumns = `mount_id, local_path, group_id, request_proactive_seed,
	        swarm_visibility, info_hash_v2, info_hash_v1, last_indexed_at, global_share_id`

func scanShareMount(scanner interface{ Scan(dest ...any) error }) (ShareMountRecord, error) {
	var (
		rec       ShareMountRecord
		proactive int
		vis       int32
		gsid      sql.NullString
	)
	if err := scanner.Scan(
		&rec.MountID, &rec.LocalPath, &rec.GroupID, &proactive,
		&vis, &rec.InfoHashV2, &rec.InfoHashV1, &rec.LastIndexedAt, &gsid,
	); err != nil {
		return ShareMountRecord{}, err
	}
	rec.RequestProactiveSeed = proactive != 0
	rec.SwarmVisibility = pbv1.SwarmVisibility(vis)
	if gsid.Valid {
		rec.GlobalShareID = gsid.String
	}
	return rec, nil
}

// CatalogManifestRecord aggregates files_catalog entries per (group_id, manifest_id).
type CatalogManifestRecord struct {
	ManifestID      string
	GroupID         string
	OwnerUserID     string
	InfoHashV2      []byte
	InfoHashV1      []byte
	SwarmVisibility pbv1.SwarmVisibility
	FileCount       int
	TotalSizeBytes  uint64
	CreatedAt       int64
}

// FileSearchRecord represents a matched file row returned from SQLite FTS5 search.
type FileSearchRecord struct {
	GroupID         string
	GroupName       string
	ManifestID      string
	OwnerUserID     string
	InfoHashV2      []byte
	InfoHashV1      []byte
	SwarmVisibility pbv1.SwarmVisibility
	PiecesRoot      []byte
	RelativePath    string
	FileName        string
	SizeBytes       uint64
	MimeType        string
	Tags            map[string]string
	CreatedAt       int64
	Rank            float64
}

// CatalogFileRecord represents a single authorized file entry in files_catalog.
type CatalogFileRecord struct {
	ManifestID      string
	GroupID         string
	OwnerUserID     string
	InfoHashV2      []byte
	InfoHashV1      []byte
	SwarmVisibility pbv1.SwarmVisibility
	PiecesRoot      []byte
	RelativePath    string
	FileName        string
	SizeBytes       uint64
	MimeType        string
	Tags            map[string]string
	CreatedAt       int64
}

// ChannelRecord pairs a persisted Channel protobuf with local subscription preferences.
type ChannelRecord struct {
	Channel        *pbv1.Channel
	Subscribed     bool
	AutoSeed       bool
	LatestSequence uint64
}

// ChannelReleaseRecord mirrors a row in the channel_releases table.
type ChannelReleaseRecord struct {
	Release     *pbv1.ChannelReleaseEvent
	GroupID     string
	ManifestID  string
	SequenceNum uint64
	PublishedAt int64
	ExpiresAt   int64
}

const (
	// Storage lease types matching SPEC.md Section 5.2 (storage_leases.lease_type).
	LeaseTypeUserPin         = 0
	LeaseTypeProactivePool   = 1
	LeaseTypeRedundancyHeal  = 2
	LeaseTypeChannelAutoSeed = 3
	LeaseTypeSelfBackup      = 4
)

const (
	// LeaseModeCopy stores a pool-owned copy of the content bytes on disk.
	LeaseModeCopy = "copy"
	// LeaseModeReference seeds an existing library file in place; it consumes no pool disk.
	LeaseModeReference = "reference"
)

// StorageLeaseRecord mirrors a row in the storage_leases table.
type StorageLeaseRecord struct {
	LeaseID       string
	GroupID       string
	InfoHashV2    []byte
	PiecesRoot    []byte
	LeaseType     int
	SizeBytes     uint64
	LocalDiskPath string
	// Mode is "copy" (pool-owned bytes) or "reference" (library file seeded in place).
	Mode string
	// ContentID is the library content identity for reference leases ("sha256:<hex>").
	ContentID    string
	CreatedAt    int64
	ExpiresAt    int64
	LastServedAt int64
	ChannelID    string
	ServeCount   uint64
}

// PeerAccountingRecord mirrors a row in the peer_accounting table.
type PeerAccountingRecord struct {
	GroupID         string
	UserID          string
	BytesUploaded   uint64
	BytesDownloaded uint64
	GBHoursSeeded   float64
	MissedAudits    uint32
	UpdatedAt       int64
}

// GroupManifestEntry pairs a published ContentManifest with optional channel provenance.
type GroupManifestEntry struct {
	GroupID              string
	Manifest             *pbv1.ContentManifest
	ChannelID            string
	ChannelSequence      uint64
	RequestProactiveSeed bool
	PublishedAt          int64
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

// UpdateGroupPoolCap updates groups.local_pool_cap_bytes for groupID.
func (r *Repository) UpdateGroupPoolCap(ctx context.Context, groupID string, capBytes uint64) error {
	if groupID == "" {
		return fmt.Errorf("update group pool cap: group_id is required")
	}
	res, err := r.db.SQL().ExecContext(
		ctx,
		`UPDATE groups SET local_pool_cap_bytes = ? WHERE group_id = ?`,
		capBytes, groupID,
	)
	if err != nil {
		return fmt.Errorf("update group pool cap %s: %w", groupID, err)
	}
	affected, err := res.RowsAffected()
	if err != nil {
		return fmt.Errorf("update group pool cap %s: rows affected: %w", groupID, err)
	}
	if affected == 0 {
		return ErrNotFound
	}
	return nil
}

// RotateGroupKey atomically updates groups.key_epoch and groups.group_secret for groupID,
// and optionally deletes revokedUserID from group_members.
func (r *Repository) RotateGroupKey(ctx context.Context, groupID string, newEpoch uint64, newSecret []byte, revokedUserID string) error {
	if groupID == "" || newEpoch == 0 || len(newSecret) != ppcrypto.GroupSecretSize {
		return fmt.Errorf("rotate group key: invalid group_id, epoch, or group_secret")
	}
	tx, err := r.db.SQL().BeginTx(ctx, nil)
	if err != nil {
		return fmt.Errorf("rotate group key %s: begin tx: %w", groupID, err)
	}
	defer func() { _ = tx.Rollback() }()

	res, err := tx.ExecContext(
		ctx,
		`UPDATE groups SET key_epoch = ?, group_secret = ? WHERE group_id = ?`,
		newEpoch, newSecret, groupID,
	)
	if err != nil {
		return fmt.Errorf("rotate group key %s: update group: %w", groupID, err)
	}
	affected, err := res.RowsAffected()
	if err != nil {
		return fmt.Errorf("rotate group key %s: rows affected: %w", groupID, err)
	}
	if affected == 0 {
		return ErrNotFound
	}
	if revokedUserID != "" {
		if _, err := tx.ExecContext(
			ctx,
			`DELETE FROM group_members WHERE group_id = ? AND user_id = ?`,
			groupID, revokedUserID,
		); err != nil {
			return fmt.Errorf("rotate group key %s: remove revoked member %s: %w", groupID, revokedUserID, err)
		}
	}
	if err := tx.Commit(); err != nil {
		return fmt.Errorf("rotate group key %s: commit: %w", groupID, err)
	}
	return nil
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

// UpsertGroupContract persists a GroupContract and marks it as the sole active contract for its group.
func (r *Repository) UpsertGroupContract(ctx context.Context, c *pbv1.GroupContract) error {
	if c == nil || c.ContractId == "" || c.GroupId == "" {
		return fmt.Errorf("upsert group contract: contract_id and group_id are required")
	}
	raw, err := ppcrypto.MarshalDeterministic(c)
	if err != nil {
		return fmt.Errorf("upsert group contract %s: marshal: %w", c.ContractId, err)
	}

	tx, err := r.db.SQL().BeginTx(ctx, nil)
	if err != nil {
		return fmt.Errorf("upsert group contract %s: begin tx: %w", c.ContractId, err)
	}
	defer func() { _ = tx.Rollback() }()

	if _, err := tx.ExecContext(
		ctx,
		`UPDATE group_contracts SET is_active = 0 WHERE group_id = ? AND contract_id <> ?`,
		c.GroupId, c.ContractId,
	); err != nil {
		return fmt.Errorf("upsert group contract %s: deactivate previous: %w", c.ContractId, err)
	}

	allowPush := 0
	if c.AllowProactivePush {
		allowPush = 1
	}
	allowBridge := 0
	if c.AllowPublicSwarmBridge {
		allowBridge = 1
	}
	defaultVis := int32(c.DefaultSwarmVisibility)
	if defaultVis == 0 {
		defaultVis = int32(pbv1.SwarmVisibility_SWARM_VISIBILITY_ISOLATED)
	}

	if _, err := tx.ExecContext(
		ctx,
		`INSERT INTO group_contracts (
			contract_id, group_id, version, raw_protobuf,
			min_pool_storage_bytes, allow_proactive_push, proactive_seed_target, max_proactive_push_bytes,
			redundancy_factor, ratio_policy, default_retention_seconds, eviction_policy,
			allow_public_swarm_bridge, default_swarm_visibility, is_active, effective_at
		) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, 1, ?)
		ON CONFLICT(contract_id) DO UPDATE SET
			version = excluded.version,
			raw_protobuf = excluded.raw_protobuf,
			min_pool_storage_bytes = excluded.min_pool_storage_bytes,
			allow_proactive_push = excluded.allow_proactive_push,
			proactive_seed_target = excluded.proactive_seed_target,
			max_proactive_push_bytes = excluded.max_proactive_push_bytes,
			redundancy_factor = excluded.redundancy_factor,
			ratio_policy = excluded.ratio_policy,
			default_retention_seconds = excluded.default_retention_seconds,
			eviction_policy = excluded.eviction_policy,
			allow_public_swarm_bridge = excluded.allow_public_swarm_bridge,
			default_swarm_visibility = excluded.default_swarm_visibility,
			is_active = 1,
			effective_at = excluded.effective_at`,
		c.ContractId, c.GroupId, c.Version, raw,
		c.MinPoolStorageBytes, allowPush, c.ProactiveSeedTarget, c.MaxProactivePushBytes,
		c.TargetRedundancyFactor, int32(c.RatioPolicy), c.DefaultRetentionSeconds, int32(c.EvictionPolicy),
		allowBridge, defaultVis, c.EffectiveAt,
	); err != nil {
		return fmt.Errorf("upsert group contract %s: insert: %w", c.ContractId, err)
	}

	if err := tx.Commit(); err != nil {
		return fmt.Errorf("upsert group contract %s: commit: %w", c.ContractId, err)
	}
	return nil
}

// GetActiveGroupContract returns the currently active GroupContract for groupID, or ErrNotFound.
func (r *Repository) GetActiveGroupContract(ctx context.Context, groupID string) (*pbv1.GroupContract, error) {
	var raw []byte
	var allowBridge int
	var defaultVis int32
	err := r.db.SQL().QueryRowContext(
		ctx,
		`SELECT raw_protobuf, allow_public_swarm_bridge, default_swarm_visibility
		 FROM group_contracts
		 WHERE group_id = ? AND is_active = 1
		 ORDER BY version DESC, effective_at DESC
		 LIMIT 1`,
		groupID,
	).Scan(&raw, &allowBridge, &defaultVis)
	if errors.Is(err, sql.ErrNoRows) {
		return nil, ErrNotFound
	}
	if err != nil {
		return nil, fmt.Errorf("get active group contract %s: %w", groupID, err)
	}

	var c pbv1.GroupContract
	if err := proto.Unmarshal(raw, &c); err != nil {
		return nil, fmt.Errorf("get active group contract %s: unmarshal: %w", groupID, err)
	}
	// Ensure columns stay consistent if protobuf came from an older schema row.
	if allowBridge != 0 {
		c.AllowPublicSwarmBridge = true
	}
	if c.DefaultSwarmVisibility == pbv1.SwarmVisibility_SWARM_VISIBILITY_UNSPECIFIED && defaultVis != 0 {
		c.DefaultSwarmVisibility = pbv1.SwarmVisibility(defaultVis)
	}
	return &c, nil
}

// UpsertShareMount inserts or updates a local ShareMount mapping (local_path, group_id).
func (r *Repository) UpsertShareMount(ctx context.Context, m ShareMountRecord) error {
	if m.MountID == "" || m.LocalPath == "" || m.GroupID == "" {
		return fmt.Errorf("upsert share mount: mount_id, local_path, and group_id are required")
	}
	cleanPath := filepath.Clean(m.LocalPath)
	proactive := 0
	if m.RequestProactiveSeed {
		proactive = 1
	}
	vis := int32(m.SwarmVisibility)
	if vis == 0 {
		vis = int32(pbv1.SwarmVisibility_SWARM_VISIBILITY_ISOLATED)
	}

	_, err := r.db.SQL().ExecContext(
		ctx,
		`INSERT INTO share_mounts (
			mount_id, local_path, group_id, request_proactive_seed,
			swarm_visibility, info_hash_v2, info_hash_v1, last_indexed_at
		) VALUES (?, ?, ?, ?, ?, ?, ?, ?)
		ON CONFLICT(local_path, group_id) DO UPDATE SET
			request_proactive_seed = excluded.request_proactive_seed,
			swarm_visibility = excluded.swarm_visibility,
			info_hash_v2 = excluded.info_hash_v2,
			info_hash_v1 = excluded.info_hash_v1,
			last_indexed_at = excluded.last_indexed_at
		-- global_share_id is intentionally NOT updated: provenance is owned by the
		-- Milestone 12 reconciler (UpsertDerivedShareMount / ClaimPathForExplicit).
		`,
		m.MountID, cleanPath, m.GroupID, proactive, vis, m.InfoHashV2, m.InfoHashV1, m.LastIndexedAt,
	)
	if err != nil {
		return fmt.Errorf("upsert share mount %s (%s): %w", cleanPath, m.GroupID, err)
	}
	return nil
}

// ListShareMounts returns persisted local share mounts, optionally filtered by groupID.
func (r *Repository) ListShareMounts(ctx context.Context, groupID string) ([]ShareMountRecord, error) {
	var (
		rows *sql.Rows
		err  error
	)
	if groupID != "" {
		rows, err = r.db.SQL().QueryContext(
			ctx,
			`SELECT `+shareMountColumns+`
			 FROM share_mounts WHERE group_id = ? ORDER BY local_path ASC, group_id ASC`,
			groupID,
		)
	} else {
		rows, err = r.db.SQL().QueryContext(
			ctx,
			`SELECT `+shareMountColumns+`
			 FROM share_mounts ORDER BY local_path ASC, group_id ASC`,
		)
	}
	if err != nil {
		return nil, fmt.Errorf("list share mounts: %w", err)
	}
	defer func() { _ = rows.Close() }()

	var out []ShareMountRecord
	for rows.Next() {
		rec, err := scanShareMount(rows)
		if err != nil {
			return nil, fmt.Errorf("scan share mount: %w", err)
		}
		out = append(out, rec)
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("iterate share mounts: %w", err)
	}
	return out, nil
}

// DeleteShareMount removes a share_mounts row by (groupID, mountID) or (groupID, localPath)
// and returns the removed record, or ErrNotFound.
func (r *Repository) DeleteShareMount(ctx context.Context, groupID, mountID, localPath string) (*ShareMountRecord, error) {
	if groupID == "" || (mountID == "" && localPath == "") {
		return nil, fmt.Errorf("delete share mount: group_id and either mount_id or local_path are required")
	}
	var (
		row *sql.Row
		err error
	)
	if mountID != "" {
		row = r.db.SQL().QueryRowContext(
			ctx,
			`SELECT `+shareMountColumns+` FROM share_mounts WHERE group_id = ? AND mount_id = ?`,
			groupID, mountID,
		)
	} else {
		cleanPath := filepath.Clean(localPath)
		row = r.db.SQL().QueryRowContext(
			ctx,
			`SELECT `+shareMountColumns+` FROM share_mounts WHERE group_id = ? AND local_path = ?`,
			groupID, cleanPath,
		)
	}
	rec, err := scanShareMount(row)
	if errors.Is(err, sql.ErrNoRows) {
		return nil, ErrNotFound
	}
	if err != nil {
		return nil, fmt.Errorf("delete share mount lookup %s: %w", groupID, err)
	}

	if _, err := r.db.SQL().ExecContext(
		ctx,
		`DELETE FROM share_mounts WHERE mount_id = ?`,
		rec.MountID,
	); err != nil {
		return nil, fmt.Errorf("delete share mount %s: %w", rec.MountID, err)
	}
	return &rec, nil
}

// ListChildMountsOtherGroups returns strict descendant mount paths under localPath that are mounted
// to a group other than groupID (and not also explicitly mounted to groupID).
func (r *Repository) ListChildMountsOtherGroups(ctx context.Context, localPath, groupID string) ([]string, error) {
	all, err := r.ListShareMounts(ctx, "")
	if err != nil {
		return nil, err
	}
	cleanRoot := filepath.Clean(localPath)

	sameGroupPaths := make(map[string]struct{})
	for _, m := range all {
		if m.GroupID == groupID {
			sameGroupPaths[filepath.Clean(m.LocalPath)] = struct{}{}
		}
	}

	seen := make(map[string]struct{})
	var excluded []string
	for _, m := range all {
		if m.GroupID == groupID {
			continue
		}
		candidate := filepath.Clean(m.LocalPath)
		if _, alsoInGroup := sameGroupPaths[candidate]; alsoInGroup {
			continue
		}
		if isStrictDescendantPath(cleanRoot, candidate) {
			if _, ok := seen[candidate]; !ok {
				seen[candidate] = struct{}{}
				excluded = append(excluded, candidate)
			}
		}
	}
	sort.Strings(excluded)
	return excluded, nil
}

// ListAncestorMountsOtherGroups returns strict ancestor ShareMountRecords for localPath belonging
// to groups other than groupID. Used to re-index parent mounts when a nested subdirectory is
// mounted exclusively to a different group.
func (r *Repository) ListAncestorMountsOtherGroups(ctx context.Context, localPath, groupID string) ([]ShareMountRecord, error) {
	all, err := r.ListShareMounts(ctx, "")
	if err != nil {
		return nil, err
	}
	cleanChild := filepath.Clean(localPath)
	var ancestors []ShareMountRecord
	for _, m := range all {
		if m.GroupID == groupID {
			continue
		}
		if isStrictDescendantPath(filepath.Clean(m.LocalPath), cleanChild) {
			ancestors = append(ancestors, m)
		}
	}
	return ancestors, nil
}

func isStrictDescendantPath(parent, child string) bool {
	if parent == child {
		return false
	}
	rel, err := filepath.Rel(parent, child)
	if err != nil {
		return false
	}
	if rel == "." || rel == ".." || strings.HasPrefix(rel, ".."+string(filepath.Separator)) {
		return false
	}
	return true
}

// IndexManifestFiles persists all FileEntry rows of manifest into files_catalog for groupID.
func (r *Repository) IndexManifestFiles(ctx context.Context, groupID, ownerUserID string, manifest *pbv1.ContentManifest) error {
	if groupID == "" || ownerUserID == "" || manifest == nil || manifest.ManifestId == "" {
		return fmt.Errorf("index manifest files: group_id, owner_user_id, and manifest are required")
	}

	tx, err := r.db.SQL().BeginTx(ctx, nil)
	if err != nil {
		return fmt.Errorf("index manifest files %s: begin tx: %w", manifest.ManifestId, err)
	}
	defer func() { _ = tx.Rollback() }()

	if _, err := tx.ExecContext(
		ctx,
		`DELETE FROM files_catalog WHERE group_id = ? AND manifest_id = ?`,
		groupID, manifest.ManifestId,
	); err != nil {
		return fmt.Errorf("index manifest files %s: clear old rows: %w", manifest.ManifestId, err)
	}

	vis := int32(manifest.SwarmVisibility)
	if vis == 0 {
		vis = int32(pbv1.SwarmVisibility_SWARM_VISIBILITY_ISOLATED)
	}

	for _, f := range manifest.Files {
		tagsJSON := "{}"
		if len(f.Tags) > 0 {
			b, merr := json.Marshal(f.Tags)
			if merr != nil {
				return fmt.Errorf("index manifest files %s: marshal tags: %w", manifest.ManifestId, merr)
			}
			tagsJSON = string(b)
		}
		fileName := path.Base(f.RelativePath)
		piecesRoot := f.PiecesRoot
		if piecesRoot == nil {
			piecesRoot = []byte{}
		}
		if _, err := tx.ExecContext(
			ctx,
			`INSERT INTO files_catalog (
				manifest_id, group_id, owner_user_id, info_hash_v2, info_hash_v1,
				swarm_visibility, pieces_root, relative_path, file_name,
				size_bytes, mime_type, tags_json, created_at
			) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)`,
			manifest.ManifestId, groupID, ownerUserID, manifest.InfoHashV2, manifest.InfoHashV1,
			vis, piecesRoot, f.RelativePath, fileName,
			f.SizeBytes, f.MimeType, tagsJSON, manifest.CreatedAt,
		); err != nil {
			return fmt.Errorf("index manifest files %s (%s): insert row: %w", manifest.ManifestId, f.RelativePath, err)
		}
	}

	if err := tx.Commit(); err != nil {
		return fmt.Errorf("index manifest files %s: commit: %w", manifest.ManifestId, err)
	}
	return nil
}

// ListCatalogManifests summarizes discovered manifests in files_catalog, optionally filtered by groupID.
func (r *Repository) ListCatalogManifests(ctx context.Context, groupID string) ([]CatalogManifestRecord, error) {
	var (
		rows *sql.Rows
		err  error
	)
	const baseQuery = `
		SELECT manifest_id, group_id, owner_user_id, info_hash_v2, info_hash_v1,
		       swarm_visibility, COUNT(1) AS file_count, COALESCE(SUM(size_bytes), 0) AS total_size,
		       MIN(created_at) AS created_at
		FROM files_catalog`
	if groupID != "" {
		rows, err = r.db.SQL().QueryContext(
			ctx,
			baseQuery+` WHERE group_id = ? GROUP BY group_id, manifest_id ORDER BY created_at DESC, manifest_id ASC`,
			groupID,
		)
	} else {
		rows, err = r.db.SQL().QueryContext(
			ctx,
			baseQuery+` GROUP BY group_id, manifest_id ORDER BY created_at DESC, manifest_id ASC`,
		)
	}
	if err != nil {
		return nil, fmt.Errorf("list catalog manifests: %w", err)
	}
	defer func() { _ = rows.Close() }()

	var out []CatalogManifestRecord
	for rows.Next() {
		var rec CatalogManifestRecord
		var vis int32
		if err := rows.Scan(
			&rec.ManifestID, &rec.GroupID, &rec.OwnerUserID,
			&rec.InfoHashV2, &rec.InfoHashV1, &vis,
			&rec.FileCount, &rec.TotalSizeBytes, &rec.CreatedAt,
		); err != nil {
			return nil, fmt.Errorf("scan catalog manifest: %w", err)
		}
		rec.SwarmVisibility = pbv1.SwarmVisibility(vis)
		out = append(out, rec)
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("iterate catalog manifests: %w", err)
	}
	return out, nil
}

// GetCatalogFileByPiecesRoot returns the newest files_catalog entry matching (groupID, piecesRoot),
// or ErrNotFound. Scoped strictly to groupID to prevent cross-group hash probing.
func (r *Repository) GetCatalogFileByPiecesRoot(ctx context.Context, groupID string, piecesRoot []byte) (*CatalogFileRecord, error) {
	if groupID == "" || len(piecesRoot) == 0 {
		return nil, ErrNotFound
	}
	var (
		rec      CatalogFileRecord
		vis      int32
		tagsJSON string
	)
	err := r.db.SQL().QueryRowContext(
		ctx,
		`SELECT manifest_id, group_id, owner_user_id, info_hash_v2, info_hash_v1,
		        swarm_visibility, pieces_root, relative_path, file_name,
		        size_bytes, mime_type, tags_json, created_at
		 FROM files_catalog
		 WHERE group_id = ? AND pieces_root = ?
		 ORDER BY created_at DESC, id DESC
		 LIMIT 1`,
		groupID, piecesRoot,
	).Scan(
		&rec.ManifestID, &rec.GroupID, &rec.OwnerUserID, &rec.InfoHashV2, &rec.InfoHashV1,
		&vis, &rec.PiecesRoot, &rec.RelativePath, &rec.FileName,
		&rec.SizeBytes, &rec.MimeType, &tagsJSON, &rec.CreatedAt,
	)
	if errors.Is(err, sql.ErrNoRows) {
		return nil, ErrNotFound
	}
	if err != nil {
		return nil, fmt.Errorf("get catalog file by pieces_root %s: %w", groupID, err)
	}
	rec.SwarmVisibility = pbv1.SwarmVisibility(vis)
	if tagsJSON != "" && tagsJSON != "{}" {
		var tags map[string]string
		if uerr := json.Unmarshal([]byte(tagsJSON), &tags); uerr == nil && len(tags) > 0 {
			rec.Tags = tags
		}
	}
	return &rec, nil
}

// GetManifestByInfoHash returns the latest published ContentManifest matching (groupID, infoHashV2)
// from the group's persisted MANIFEST_PUBLISH or CHANNEL_RELEASE event log.
func (r *Repository) GetManifestByInfoHash(ctx context.Context, groupID string, infoHashV2 []byte) (*pbv1.ContentManifest, error) {
	rows, err := r.db.SQL().QueryContext(
		ctx,
		`SELECT event_type, raw_protobuf FROM group_events
		 WHERE group_id = ? AND event_type IN ('MANIFEST_PUBLISH', 'CHANNEL_RELEASE')
		 ORDER BY timestamp DESC, event_id DESC`,
		groupID,
	)
	if err != nil {
		return nil, fmt.Errorf("get manifest by info_hash %s: %w", groupID, err)
	}
	defer func() { _ = rows.Close() }()

	for rows.Next() {
		var eventType string
		var raw []byte
		if err := rows.Scan(&eventType, &raw); err != nil {
			return nil, fmt.Errorf("scan manifest event %s: %w", groupID, err)
		}
		var ev pbv1.GroupEvent
		if err := proto.Unmarshal(raw, &ev); err != nil {
			continue
		}
		switch eventType {
		case "MANIFEST_PUBLISH":
			var m pbv1.ContentManifest
			if err := proto.Unmarshal(ev.Payload, &m); err != nil {
				continue
			}
			if bytes.Equal(m.InfoHashV2, infoHashV2) {
				return &m, nil
			}
		case "CHANNEL_RELEASE":
			var rel pbv1.ChannelReleaseEvent
			if err := proto.Unmarshal(ev.Payload, &rel); err != nil || rel.Manifest == nil {
				continue
			}
			if bytes.Equal(rel.Manifest.InfoHashV2, infoHashV2) {
				return rel.Manifest, nil
			}
		}
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("iterate manifest events %s: %w", groupID, err)
	}
	return nil, ErrNotFound
}

// GetManifestByID returns the latest published ContentManifest matching (groupID, manifestID)
// from the group's persisted MANIFEST_PUBLISH or CHANNEL_RELEASE event log.
func (r *Repository) GetManifestByID(ctx context.Context, groupID, manifestID string) (*pbv1.ContentManifest, error) {
	if groupID == "" || manifestID == "" {
		return nil, ErrNotFound
	}
	rows, err := r.db.SQL().QueryContext(
		ctx,
		`SELECT event_type, raw_protobuf FROM group_events
		 WHERE group_id = ? AND event_type IN ('MANIFEST_PUBLISH', 'CHANNEL_RELEASE')
		 ORDER BY timestamp DESC, event_id DESC`,
		groupID,
	)
	if err != nil {
		return nil, fmt.Errorf("get manifest by id %s/%s: %w", groupID, manifestID, err)
	}
	defer func() { _ = rows.Close() }()

	for rows.Next() {
		var eventType string
		var raw []byte
		if err := rows.Scan(&eventType, &raw); err != nil {
			return nil, fmt.Errorf("scan manifest event %s/%s: %w", groupID, manifestID, err)
		}
		var ev pbv1.GroupEvent
		if err := proto.Unmarshal(raw, &ev); err != nil {
			continue
		}
		switch eventType {
		case "MANIFEST_PUBLISH":
			var m pbv1.ContentManifest
			if err := proto.Unmarshal(ev.Payload, &m); err != nil {
				continue
			}
			if m.ManifestId == manifestID {
				return &m, nil
			}
		case "CHANNEL_RELEASE":
			var rel pbv1.ChannelReleaseEvent
			if err := proto.Unmarshal(ev.Payload, &rel); err != nil || rel.Manifest == nil {
				continue
			}
			if rel.Manifest.ManifestId == manifestID {
				return rel.Manifest, nil
			}
		}
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("iterate manifest events %s/%s: %w", groupID, manifestID, err)
	}
	return nil, ErrNotFound
}

// ListCatalogFilesByGroup returns all files_catalog entries indexed for groupID.
func (r *Repository) ListCatalogFilesByGroup(ctx context.Context, groupID string) ([]CatalogFileRecord, error) {
	if groupID == "" {
		return nil, nil
	}
	rows, err := r.db.SQL().QueryContext(
		ctx,
		`SELECT manifest_id, group_id, owner_user_id, info_hash_v2, info_hash_v1,
		        swarm_visibility, pieces_root, relative_path, file_name,
		        size_bytes, mime_type, tags_json, created_at
		 FROM files_catalog
		 WHERE group_id = ?
		 ORDER BY id ASC`,
		groupID,
	)
	if err != nil {
		return nil, fmt.Errorf("list catalog files %s: %w", groupID, err)
	}
	defer func() { _ = rows.Close() }()

	var out []CatalogFileRecord
	for rows.Next() {
		var (
			rec      CatalogFileRecord
			vis      int32
			tagsJSON string
		)
		if err := rows.Scan(
			&rec.ManifestID, &rec.GroupID, &rec.OwnerUserID, &rec.InfoHashV2, &rec.InfoHashV1,
			&vis, &rec.PiecesRoot, &rec.RelativePath, &rec.FileName,
			&rec.SizeBytes, &rec.MimeType, &tagsJSON, &rec.CreatedAt,
		); err != nil {
			return nil, fmt.Errorf("scan catalog file %s: %w", groupID, err)
		}
		rec.SwarmVisibility = pbv1.SwarmVisibility(vis)
		if tagsJSON != "" && tagsJSON != "{}" {
			var tags map[string]string
			if uerr := json.Unmarshal([]byte(tagsJSON), &tags); uerr == nil && len(tags) > 0 {
				rec.Tags = tags
			}
		}
		out = append(out, rec)
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("iterate catalog files %s: %w", groupID, err)
	}
	return out, nil
}

// GetGroupMember retrieves a single member record for (groupID, userID), or ErrNotFound.
func (r *Repository) GetGroupMember(ctx context.Context, groupID, userID string) (*GroupMemberRecord, error) {
	var rec GroupMemberRecord
	var role int32
	var accepted int
	err := r.db.SQL().QueryRowContext(
		ctx,
		`SELECT group_id, user_id, role, contract_accepted, joined_at
		 FROM group_members WHERE group_id = ? AND user_id = ?`,
		groupID, userID,
	).Scan(&rec.GroupID, &rec.UserID, &role, &accepted, &rec.JoinedAt)
	if errors.Is(err, sql.ErrNoRows) {
		return nil, ErrNotFound
	}
	if err != nil {
		return nil, fmt.Errorf("get group member %s/%s: %w", groupID, userID, err)
	}
	rec.Role = pbv1.GroupRole(role)
	rec.ContractAccepted = accepted != 0
	return &rec, nil
}

// DeleteManifestFiles removes all files_catalog rows for (groupID, manifestID),
// firing the files_catalog_ad trigger to keep files_fts in sync.
func (r *Repository) DeleteManifestFiles(ctx context.Context, groupID, manifestID string) error {
	if groupID == "" || manifestID == "" {
		return fmt.Errorf("delete manifest files: group_id and manifest_id are required")
	}
	if _, err := r.db.SQL().ExecContext(
		ctx,
		`DELETE FROM files_catalog WHERE group_id = ? AND manifest_id = ?`,
		groupID, manifestID,
	); err != nil {
		return fmt.Errorf("delete manifest files %s/%s: %w", groupID, manifestID, err)
	}
	return nil
}

// GetManifestOwner returns the owner_user_id of manifestID in groupID from files_catalog, or ErrNotFound.
func (r *Repository) GetManifestOwner(ctx context.Context, groupID, manifestID string) (string, error) {
	var owner string
	err := r.db.SQL().QueryRowContext(
		ctx,
		`SELECT owner_user_id FROM files_catalog WHERE group_id = ? AND manifest_id = ? LIMIT 1`,
		groupID, manifestID,
	).Scan(&owner)
	if errors.Is(err, sql.ErrNoRows) {
		return "", ErrNotFound
	}
	if err != nil {
		return "", fmt.Errorf("get manifest owner %s/%s: %w", groupID, manifestID, err)
	}
	return owner, nil
}

// SearchFilesFTS executes a parameterized SQLite FTS5 search over files_catalog joined with groups.
// matchExpr must already be sanitized for FTS5 MATCH syntax.
func (r *Repository) SearchFilesFTS(
	ctx context.Context,
	matchExpr string,
	groupIDs []string,
	mimeTypePrefix string,
	limit int,
	offset int,
) ([]FileSearchRecord, error) {
	if strings.TrimSpace(matchExpr) == "" {
		return nil, nil
	}
	if limit <= 0 {
		limit = 50
	}
	if offset < 0 {
		offset = 0
	}

	var query strings.Builder
	args := make([]any, 0, len(groupIDs)+4)

	query.WriteString(`
		SELECT c.group_id, g.name, c.manifest_id, c.owner_user_id,
		       c.info_hash_v2, c.info_hash_v1, c.swarm_visibility, c.pieces_root,
		       c.relative_path, c.file_name, c.size_bytes, c.mime_type,
		       c.tags_json, c.created_at, bm25(files_fts) AS rank
		FROM files_fts f
		JOIN files_catalog c ON c.id = f.rowid
		JOIN groups g ON g.group_id = c.group_id
		WHERE files_fts MATCH ?`)
	args = append(args, matchExpr)

	if len(groupIDs) > 0 {
		placeholders := make([]string, len(groupIDs))
		for i, gid := range groupIDs {
			placeholders[i] = "?"
			args = append(args, gid)
		}
		query.WriteString(" AND c.group_id IN (")
		query.WriteString(strings.Join(placeholders, ","))
		query.WriteString(")")
	}

	if mimeTypePrefix != "" {
		query.WriteString(" AND c.mime_type LIKE ?")
		args = append(args, mimeTypePrefix+"%")
	}

	query.WriteString(" ORDER BY rank ASC, c.created_at DESC, c.id ASC LIMIT ? OFFSET ?")
	args = append(args, limit, offset)

	rows, err := r.db.SQL().QueryContext(ctx, query.String(), args...)
	if err != nil {
		return nil, fmt.Errorf("search files fts: %w", err)
	}
	defer func() { _ = rows.Close() }()

	var out []FileSearchRecord
	for rows.Next() {
		var rec FileSearchRecord
		var vis int32
		var tagsJSON string
		if err := rows.Scan(
			&rec.GroupID, &rec.GroupName, &rec.ManifestID, &rec.OwnerUserID,
			&rec.InfoHashV2, &rec.InfoHashV1, &vis, &rec.PiecesRoot,
			&rec.RelativePath, &rec.FileName, &rec.SizeBytes, &rec.MimeType,
			&tagsJSON, &rec.CreatedAt, &rec.Rank,
		); err != nil {
			return nil, fmt.Errorf("scan search result: %w", err)
		}
		rec.SwarmVisibility = pbv1.SwarmVisibility(vis)
		if tagsJSON != "" && tagsJSON != "{}" {
			var tags map[string]string
			if uerr := json.Unmarshal([]byte(tagsJSON), &tags); uerr == nil && len(tags) > 0 {
				rec.Tags = tags
			}
		}
		out = append(out, rec)
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("iterate search results: %w", err)
	}
	return out, nil
}

// ListCatalogMediaFiles lists files_catalog rows across joined groups (or filtered by groupIDs)
// matching any of mimePrefixes (defaults to video/ and audio/ when empty), ordered newest-first.
func (r *Repository) ListCatalogMediaFiles(
	ctx context.Context,
	groupIDs []string,
	mimePrefixes []string,
	limit int,
	offset int,
) ([]FileSearchRecord, error) {
	if limit <= 0 {
		limit = 50
	}
	if offset < 0 {
		offset = 0
	}
	if len(mimePrefixes) == 0 {
		mimePrefixes = []string{"video/", "audio/"}
	}

	var query strings.Builder
	args := make([]any, 0, len(groupIDs)+len(mimePrefixes)+2)

	query.WriteString(`
		SELECT c.group_id, g.name, c.manifest_id, c.owner_user_id,
		       c.info_hash_v2, c.info_hash_v1, c.swarm_visibility, c.pieces_root,
		       c.relative_path, c.file_name, c.size_bytes, c.mime_type,
		       c.tags_json, c.created_at
		FROM files_catalog c
		JOIN groups g ON g.group_id = c.group_id
		WHERE 1=1`)

	if len(groupIDs) > 0 {
		placeholders := make([]string, len(groupIDs))
		for i, gid := range groupIDs {
			placeholders[i] = "?"
			args = append(args, gid)
		}
		query.WriteString(" AND c.group_id IN (")
		query.WriteString(strings.Join(placeholders, ","))
		query.WriteString(")")
	}

	if len(mimePrefixes) > 0 {
		clauses := make([]string, 0, len(mimePrefixes))
		for _, pfx := range mimePrefixes {
			trimmed := strings.TrimSpace(pfx)
			if trimmed == "" {
				continue
			}
			clauses = append(clauses, "c.mime_type LIKE ?")
			args = append(args, trimmed+"%")
		}
		if len(clauses) > 0 {
			query.WriteString(" AND (")
			query.WriteString(strings.Join(clauses, " OR "))
			query.WriteString(")")
		}
	}

	query.WriteString(" ORDER BY c.created_at DESC, c.id DESC LIMIT ? OFFSET ?")
	args = append(args, limit, offset)

	rows, err := r.db.SQL().QueryContext(ctx, query.String(), args...)
	if err != nil {
		return nil, fmt.Errorf("list catalog media files: %w", err)
	}
	defer func() { _ = rows.Close() }()

	return scanFileSearchRecords(rows)
}

// ListCatalogFilesByPiecesRoot returns all files_catalog entries matching piecesRoot across joined groups.
func (r *Repository) ListCatalogFilesByPiecesRoot(ctx context.Context, piecesRoot []byte) ([]FileSearchRecord, error) {
	if len(piecesRoot) == 0 {
		return nil, nil
	}
	rows, err := r.db.SQL().QueryContext(
		ctx,
		`SELECT c.group_id, g.name, c.manifest_id, c.owner_user_id,
		        c.info_hash_v2, c.info_hash_v1, c.swarm_visibility, c.pieces_root,
		        c.relative_path, c.file_name, c.size_bytes, c.mime_type,
		        c.tags_json, c.created_at
		 FROM files_catalog c
		 JOIN groups g ON g.group_id = c.group_id
		 WHERE c.pieces_root = ?
		 ORDER BY c.created_at DESC, c.id DESC`,
		piecesRoot,
	)
	if err != nil {
		return nil, fmt.Errorf("list catalog files by pieces_root: %w", err)
	}
	defer func() { _ = rows.Close() }()

	return scanFileSearchRecords(rows)
}

func scanFileSearchRecords(rows *sql.Rows) ([]FileSearchRecord, error) {
	var out []FileSearchRecord
	for rows.Next() {
		var rec FileSearchRecord
		var vis int32
		var tagsJSON string
		if err := rows.Scan(
			&rec.GroupID, &rec.GroupName, &rec.ManifestID, &rec.OwnerUserID,
			&rec.InfoHashV2, &rec.InfoHashV1, &vis, &rec.PiecesRoot,
			&rec.RelativePath, &rec.FileName, &rec.SizeBytes, &rec.MimeType,
			&tagsJSON, &rec.CreatedAt,
		); err != nil {
			return nil, fmt.Errorf("scan catalog media record: %w", err)
		}
		rec.SwarmVisibility = pbv1.SwarmVisibility(vis)
		if tagsJSON != "" && tagsJSON != "{}" {
			var tags map[string]string
			if uerr := json.Unmarshal([]byte(tagsJSON), &tags); uerr == nil && len(tags) > 0 {
				rec.Tags = tags
			}
		}
		out = append(out, rec)
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("iterate catalog media records: %w", err)
	}
	return out, nil
}

// UpsertChannel persists a verified Channel while preserving local subscribed/auto_seed preferences,
// and synchronizes channel_groups bindings for all locally joined groups.
func (r *Repository) UpsertChannel(ctx context.Context, ch *pbv1.Channel) error {
	if ch == nil || ch.ChannelId == "" || ch.Name == "" {
		return fmt.Errorf("upsert channel: channel_id and name are required")
	}
	raw, err := ppcrypto.MarshalDeterministic(ch)
	if err != nil {
		return fmt.Errorf("upsert channel %s: marshal: %w", ch.ChannelId, err)
	}

	tx, err := r.db.SQL().BeginTx(ctx, nil)
	if err != nil {
		return fmt.Errorf("upsert channel %s: begin tx: %w", ch.ChannelId, err)
	}
	defer func() { _ = tx.Rollback() }()

	if _, err := tx.ExecContext(
		ctx,
		`INSERT INTO channels (channel_id, name, description, version, subscribed, auto_seed, raw_protobuf)
		 VALUES (?, ?, ?, ?, 0, 0, ?)
		 ON CONFLICT(channel_id) DO UPDATE SET
		   name = excluded.name,
		   description = excluded.description,
		   version = excluded.version,
		   raw_protobuf = excluded.raw_protobuf`,
		ch.ChannelId, ch.Name, ch.Description, ch.Version, raw,
	); err != nil {
		return fmt.Errorf("upsert channel %s: insert: %w", ch.ChannelId, err)
	}

	if _, err := tx.ExecContext(
		ctx,
		`DELETE FROM channel_groups WHERE channel_id = ?`,
		ch.ChannelId,
	); err != nil {
		return fmt.Errorf("upsert channel %s: clear bindings: %w", ch.ChannelId, err)
	}

	seen := make(map[string]struct{}, len(ch.BoundGroupIds))
	for _, gid := range ch.BoundGroupIds {
		if gid == "" {
			continue
		}
		if _, dup := seen[gid]; dup {
			continue
		}
		seen[gid] = struct{}{}

		// Only insert bindings for groups present locally so multi-group channels respect FK constraints.
		var groupExists int
		if err := tx.QueryRowContext(
			ctx,
			`SELECT COUNT(1) FROM groups WHERE group_id = ?`,
			gid,
		).Scan(&groupExists); err != nil {
			return fmt.Errorf("upsert channel %s: check bound group %s: %w", ch.ChannelId, gid, err)
		}
		if groupExists == 0 {
			continue
		}
		if _, err := tx.ExecContext(
			ctx,
			`INSERT OR IGNORE INTO channel_groups (channel_id, group_id) VALUES (?, ?)`,
			ch.ChannelId, gid,
		); err != nil {
			return fmt.Errorf("upsert channel %s: bind group %s: %w", ch.ChannelId, gid, err)
		}
	}

	if err := tx.Commit(); err != nil {
		return fmt.Errorf("upsert channel %s: commit: %w", ch.ChannelId, err)
	}
	return nil
}

// GetChannel retrieves a persisted channel and its local subscription settings, or ErrNotFound.
func (r *Repository) GetChannel(ctx context.Context, channelID string) (*ChannelRecord, error) {
	var (
		raw        []byte
		subscribed int
		autoSeed   int
		latestSeq  uint64
	)
	err := r.db.SQL().QueryRowContext(
		ctx,
		`SELECT c.raw_protobuf, c.subscribed, c.auto_seed,
		        COALESCE((SELECT MAX(sequence_num) FROM channel_releases cr WHERE cr.channel_id = c.channel_id), 0)
		 FROM channels c
		 WHERE c.channel_id = ?`,
		channelID,
	).Scan(&raw, &subscribed, &autoSeed, &latestSeq)
	if errors.Is(err, sql.ErrNoRows) {
		return nil, ErrNotFound
	}
	if err != nil {
		return nil, fmt.Errorf("get channel %s: %w", channelID, err)
	}

	var ch pbv1.Channel
	if err := proto.Unmarshal(raw, &ch); err != nil {
		return nil, fmt.Errorf("get channel %s: unmarshal: %w", channelID, err)
	}
	return &ChannelRecord{
		Channel:        &ch,
		Subscribed:     subscribed != 0,
		AutoSeed:       autoSeed != 0,
		LatestSequence: latestSeq,
	}, nil
}

// ListChannels lists persisted channels, optionally filtered to those bound to groupID.
func (r *Repository) ListChannels(ctx context.Context, groupID string) ([]ChannelRecord, error) {
	var (
		rows *sql.Rows
		err  error
	)
	if groupID != "" {
		rows, err = r.db.SQL().QueryContext(
			ctx,
			`SELECT c.raw_protobuf, c.subscribed, c.auto_seed,
			        COALESCE((SELECT MAX(sequence_num) FROM channel_releases cr WHERE cr.channel_id = c.channel_id), 0)
			 FROM channels c
			 JOIN channel_groups cg ON cg.channel_id = c.channel_id
			 WHERE cg.group_id = ?
			 ORDER BY c.name ASC, c.channel_id ASC`,
			groupID,
		)
	} else {
		rows, err = r.db.SQL().QueryContext(
			ctx,
			`SELECT c.raw_protobuf, c.subscribed, c.auto_seed,
			        COALESCE((SELECT MAX(sequence_num) FROM channel_releases cr WHERE cr.channel_id = c.channel_id), 0)
			 FROM channels c
			 ORDER BY c.name ASC, c.channel_id ASC`,
		)
	}
	if err != nil {
		return nil, fmt.Errorf("list channels: %w", err)
	}
	defer func() { _ = rows.Close() }()

	var out []ChannelRecord
	for rows.Next() {
		var (
			raw        []byte
			subscribed int
			autoSeed   int
			latestSeq  uint64
		)
		if err := rows.Scan(&raw, &subscribed, &autoSeed, &latestSeq); err != nil {
			return nil, fmt.Errorf("scan channel: %w", err)
		}
		var ch pbv1.Channel
		if err := proto.Unmarshal(raw, &ch); err != nil {
			return nil, fmt.Errorf("unmarshal channel: %w", err)
		}
		out = append(out, ChannelRecord{
			Channel:        &ch,
			Subscribed:     subscribed != 0,
			AutoSeed:       autoSeed != 0,
			LatestSequence: latestSeq,
		})
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("iterate channels: %w", err)
	}
	return out, nil
}

// SetChannelSubscription updates local subscription and auto_seed flags for channelID.
func (r *Repository) SetChannelSubscription(ctx context.Context, channelID string, subscribed, autoSeed bool) error {
	if channelID == "" {
		return fmt.Errorf("set channel subscription: channel_id is required")
	}
	subInt := 0
	autoInt := 0
	if subscribed {
		subInt = 1
		if autoSeed {
			autoInt = 1
		}
	}
	res, err := r.db.SQL().ExecContext(
		ctx,
		`UPDATE channels SET subscribed = ?, auto_seed = ? WHERE channel_id = ?`,
		subInt, autoInt, channelID,
	)
	if err != nil {
		return fmt.Errorf("set channel subscription %s: %w", channelID, err)
	}
	affected, err := res.RowsAffected()
	if err != nil {
		return fmt.Errorf("set channel subscription %s: rows affected: %w", channelID, err)
	}
	if affected == 0 {
		return ErrNotFound
	}
	return nil
}

// InsertChannelRelease idempotently inserts a verified ChannelReleaseEvent into channel_releases.
// Returns inserted=false if release_id already exists.
func (r *Repository) InsertChannelRelease(ctx context.Context, groupID string, rel *pbv1.ChannelReleaseEvent, expiresAt int64) (bool, error) {
	if rel == nil || rel.ReleaseId == "" || rel.ChannelId == "" || rel.Manifest == nil || groupID == "" {
		return false, fmt.Errorf("insert channel release: invalid release arguments")
	}
	raw, err := ppcrypto.MarshalDeterministic(rel)
	if err != nil {
		return false, fmt.Errorf("insert channel release %s: marshal: %w", rel.ReleaseId, err)
	}
	res, err := r.db.SQL().ExecContext(
		ctx,
		`INSERT OR IGNORE INTO channel_releases (
			release_id, channel_id, group_id, manifest_id, sequence_num, published_at, expires_at, raw_protobuf
		) VALUES (?, ?, ?, ?, ?, ?, ?, ?)`,
		rel.ReleaseId, rel.ChannelId, groupID, rel.Manifest.ManifestId,
		rel.SequenceNumber, rel.PublishedAt, expiresAt, raw,
	)
	if err != nil {
		return false, fmt.Errorf("insert channel release %s: %w", rel.ReleaseId, err)
	}
	affected, err := res.RowsAffected()
	if err != nil {
		return false, fmt.Errorf("insert channel release %s: rows affected: %w", rel.ReleaseId, err)
	}
	return affected > 0, nil
}

// GetChannelRelease fetches a stored release by releaseID, or ErrNotFound.
func (r *Repository) GetChannelRelease(ctx context.Context, releaseID string) (*ChannelReleaseRecord, error) {
	var (
		rec ChannelReleaseRecord
		raw []byte
	)
	err := r.db.SQL().QueryRowContext(
		ctx,
		`SELECT group_id, manifest_id, sequence_num, published_at, expires_at, raw_protobuf
		 FROM channel_releases WHERE release_id = ?`,
		releaseID,
	).Scan(&rec.GroupID, &rec.ManifestID, &rec.SequenceNum, &rec.PublishedAt, &rec.ExpiresAt, &raw)
	if errors.Is(err, sql.ErrNoRows) {
		return nil, ErrNotFound
	}
	if err != nil {
		return nil, fmt.Errorf("get channel release %s: %w", releaseID, err)
	}
	var rel pbv1.ChannelReleaseEvent
	if err := proto.Unmarshal(raw, &rel); err != nil {
		return nil, fmt.Errorf("get channel release %s: unmarshal: %w", releaseID, err)
	}
	rec.Release = &rel
	return &rec, nil
}

// MaxChannelSequence returns the highest persisted sequence_num for channelID (0 if none yet).
func (r *Repository) MaxChannelSequence(ctx context.Context, channelID string) (uint64, error) {
	var maxSeq uint64
	if err := r.db.SQL().QueryRowContext(
		ctx,
		`SELECT COALESCE(MAX(sequence_num), 0) FROM channel_releases WHERE channel_id = ?`,
		channelID,
	).Scan(&maxSeq); err != nil {
		return 0, fmt.Errorf("max channel sequence %s: %w", channelID, err)
	}
	return maxSeq, nil
}

// ListChannelReleases returns releases for channelID ordered by newest sequence first.
func (r *Repository) ListChannelReleases(ctx context.Context, channelID string, limit int) ([]ChannelReleaseRecord, error) {
	var (
		rows *sql.Rows
		err  error
	)
	if limit > 0 {
		rows, err = r.db.SQL().QueryContext(
			ctx,
			`SELECT group_id, manifest_id, sequence_num, published_at, expires_at, raw_protobuf
			 FROM channel_releases
			 WHERE channel_id = ?
			 ORDER BY sequence_num DESC, published_at DESC, release_id ASC
			 LIMIT ?`,
			channelID, limit,
		)
	} else {
		rows, err = r.db.SQL().QueryContext(
			ctx,
			`SELECT group_id, manifest_id, sequence_num, published_at, expires_at, raw_protobuf
			 FROM channel_releases
			 WHERE channel_id = ?
			 ORDER BY sequence_num DESC, published_at DESC, release_id ASC`,
			channelID,
		)
	}
	if err != nil {
		return nil, fmt.Errorf("list channel releases %s: %w", channelID, err)
	}
	defer func() { _ = rows.Close() }()

	var out []ChannelReleaseRecord
	for rows.Next() {
		var (
			rec ChannelReleaseRecord
			raw []byte
		)
		if err := rows.Scan(&rec.GroupID, &rec.ManifestID, &rec.SequenceNum, &rec.PublishedAt, &rec.ExpiresAt, &raw); err != nil {
			return nil, fmt.Errorf("scan channel release %s: %w", channelID, err)
		}
		var rel pbv1.ChannelReleaseEvent
		if err := proto.Unmarshal(raw, &rel); err != nil {
			return nil, fmt.Errorf("unmarshal channel release %s: %w", channelID, err)
		}
		rec.Release = &rel
		out = append(out, rec)
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("iterate channel releases %s: %w", channelID, err)
	}
	return out, nil
}

// UpsertStorageLease inserts or updates a storage_leases entry.
func (r *Repository) UpsertStorageLease(ctx context.Context, l StorageLeaseRecord) error {
	if l.LeaseID == "" || l.GroupID == "" || len(l.InfoHashV2) == 0 || l.LocalDiskPath == "" {
		return fmt.Errorf("upsert storage lease: lease_id, group_id, info_hash_v2, and local_disk_path are required")
	}
	piecesRoot := l.PiecesRoot
	if piecesRoot == nil {
		piecesRoot = []byte{}
	}
	mode := l.Mode
	if mode == "" {
		mode = LeaseModeCopy
	}
	_, err := r.db.SQL().ExecContext(
		ctx,
		`INSERT INTO storage_leases (
			lease_id, group_id, info_hash_v2, pieces_root, lease_type,
			size_bytes, local_disk_path, created_at, expires_at, last_served_at,
			channel_id, serve_count, mode, content_id
		) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
		ON CONFLICT(lease_id) DO UPDATE SET
			lease_type = excluded.lease_type,
			size_bytes = excluded.size_bytes,
			local_disk_path = excluded.local_disk_path,
			expires_at = excluded.expires_at,
			last_served_at = MAX(storage_leases.last_served_at, excluded.last_served_at),
			channel_id = CASE WHEN excluded.channel_id <> '' THEN excluded.channel_id ELSE storage_leases.channel_id END,
			serve_count = MAX(storage_leases.serve_count, excluded.serve_count),
			mode = excluded.mode,
			content_id = excluded.content_id`,
		l.LeaseID, l.GroupID, l.InfoHashV2, piecesRoot, l.LeaseType,
		l.SizeBytes, filepath.Clean(l.LocalDiskPath), l.CreatedAt, l.ExpiresAt, l.LastServedAt,
		l.ChannelID, l.ServeCount, mode, l.ContentID,
	)
	if err != nil {
		return fmt.Errorf("upsert storage lease %s: %w", l.LeaseID, err)
	}
	return nil
}

// GetStorageLease retrieves a single storage lease by leaseID, or ErrNotFound.
func (r *Repository) GetStorageLease(ctx context.Context, leaseID string) (*StorageLeaseRecord, error) {
	var rec StorageLeaseRecord
	err := r.db.SQL().QueryRowContext(
		ctx,
		`SELECT lease_id, group_id, info_hash_v2, pieces_root, lease_type,
		        size_bytes, local_disk_path, created_at, expires_at, last_served_at,
		        channel_id, serve_count, mode, content_id
		 FROM storage_leases WHERE lease_id = ?`,
		leaseID,
	).Scan(
		&rec.LeaseID, &rec.GroupID, &rec.InfoHashV2, &rec.PiecesRoot, &rec.LeaseType,
		&rec.SizeBytes, &rec.LocalDiskPath, &rec.CreatedAt, &rec.ExpiresAt, &rec.LastServedAt,
		&rec.ChannelID, &rec.ServeCount, &rec.Mode, &rec.ContentID,
	)
	if errors.Is(err, sql.ErrNoRows) {
		return nil, ErrNotFound
	}
	if err != nil {
		return nil, fmt.Errorf("get storage lease %s: %w", leaseID, err)
	}
	if rec.Mode == "" {
		rec.Mode = LeaseModeCopy
	}
	return &rec, nil
}

// ListStorageLeases returns persisted storage_leases filtered by groupID and optional leaseType (-1 for all).
func (r *Repository) ListStorageLeases(ctx context.Context, groupID string, leaseType int) ([]StorageLeaseRecord, error) {
	var (
		rows *sql.Rows
		err  error
	)
	switch {
	case groupID != "" && leaseType >= 0:
		rows, err = r.db.SQL().QueryContext(
			ctx,
			`SELECT lease_id, group_id, info_hash_v2, pieces_root, lease_type,
			        size_bytes, local_disk_path, created_at, expires_at, last_served_at,
			        channel_id, serve_count, mode, content_id
			 FROM storage_leases WHERE group_id = ? AND lease_type = ?
			 ORDER BY created_at DESC, lease_id ASC`,
			groupID, leaseType,
		)
	case groupID != "":
		rows, err = r.db.SQL().QueryContext(
			ctx,
			`SELECT lease_id, group_id, info_hash_v2, pieces_root, lease_type,
			        size_bytes, local_disk_path, created_at, expires_at, last_served_at,
			        channel_id, serve_count, mode, content_id
			 FROM storage_leases WHERE group_id = ?
			 ORDER BY created_at DESC, lease_id ASC`,
			groupID,
		)
	case leaseType >= 0:
		rows, err = r.db.SQL().QueryContext(
			ctx,
			`SELECT lease_id, group_id, info_hash_v2, pieces_root, lease_type,
			        size_bytes, local_disk_path, created_at, expires_at, last_served_at,
			        channel_id, serve_count, mode, content_id
			 FROM storage_leases WHERE lease_type = ?
			 ORDER BY created_at DESC, lease_id ASC`,
			leaseType,
		)
	default:
		rows, err = r.db.SQL().QueryContext(
			ctx,
			`SELECT lease_id, group_id, info_hash_v2, pieces_root, lease_type,
			        size_bytes, local_disk_path, created_at, expires_at, last_served_at,
			        channel_id, serve_count, mode, content_id
			 FROM storage_leases
			 ORDER BY created_at DESC, lease_id ASC`,
		)
	}
	if err != nil {
		return nil, fmt.Errorf("list storage leases: %w", err)
	}
	defer func() { _ = rows.Close() }()

	return scanStorageLeases(rows)
}

// GetStorageLeasesByPiecesRoot returns all leases matching piecesRoot, optionally filtered by groupID.
func (r *Repository) GetStorageLeasesByPiecesRoot(ctx context.Context, groupID string, piecesRoot []byte) ([]StorageLeaseRecord, error) {
	var (
		rows *sql.Rows
		err  error
	)
	if groupID != "" {
		rows, err = r.db.SQL().QueryContext(
			ctx,
			`SELECT lease_id, group_id, info_hash_v2, pieces_root, lease_type,
			        size_bytes, local_disk_path, created_at, expires_at, last_served_at,
			        channel_id, serve_count, mode, content_id
			 FROM storage_leases WHERE group_id = ? AND pieces_root = ?
			 ORDER BY created_at DESC, lease_id ASC`,
			groupID, piecesRoot,
		)
	} else {
		rows, err = r.db.SQL().QueryContext(
			ctx,
			`SELECT lease_id, group_id, info_hash_v2, pieces_root, lease_type,
			        size_bytes, local_disk_path, created_at, expires_at, last_served_at,
			        channel_id, serve_count, mode, content_id
			 FROM storage_leases WHERE pieces_root = ?
			 ORDER BY created_at DESC, lease_id ASC`,
			piecesRoot,
		)
	}
	if err != nil {
		return nil, fmt.Errorf("get storage leases by pieces_root: %w", err)
	}
	defer func() { _ = rows.Close() }()
	return scanStorageLeases(rows)
}

// GetStorageLeasesByInfoHash returns all leases for (groupID, infoHashV2).
func (r *Repository) GetStorageLeasesByInfoHash(ctx context.Context, groupID string, infoHashV2 []byte) ([]StorageLeaseRecord, error) {
	rows, err := r.db.SQL().QueryContext(
		ctx,
		`SELECT lease_id, group_id, info_hash_v2, pieces_root, lease_type,
		        size_bytes, local_disk_path, created_at, expires_at, last_served_at,
		        channel_id, serve_count, mode, content_id
		 FROM storage_leases WHERE group_id = ? AND info_hash_v2 = ?
		 ORDER BY lease_id ASC`,
		groupID, infoHashV2,
	)
	if err != nil {
		return nil, fmt.Errorf("get storage leases by info_hash %s: %w", groupID, err)
	}
	defer func() { _ = rows.Close() }()
	return scanStorageLeases(rows)
}

// DeleteStorageLease removes a single lease row by leaseID.
func (r *Repository) DeleteStorageLease(ctx context.Context, leaseID string) error {
	if leaseID == "" {
		return fmt.Errorf("delete storage lease: lease_id is required")
	}
	if _, err := r.db.SQL().ExecContext(
		ctx,
		`DELETE FROM storage_leases WHERE lease_id = ?`,
		leaseID,
	); err != nil {
		return fmt.Errorf("delete storage lease %s: %w", leaseID, err)
	}
	return nil
}

// DeleteStorageLeasesByInfoHash removes all lease rows for (groupID, infoHashV2).
func (r *Repository) DeleteStorageLeasesByInfoHash(ctx context.Context, groupID string, infoHashV2 []byte) error {
	if groupID == "" || len(infoHashV2) == 0 {
		return fmt.Errorf("delete storage leases by info_hash: group_id and info_hash_v2 are required")
	}
	if _, err := r.db.SQL().ExecContext(
		ctx,
		`DELETE FROM storage_leases WHERE group_id = ? AND info_hash_v2 = ?`,
		groupID, infoHashV2,
	); err != nil {
		return fmt.Errorf("delete storage leases %s: %w", groupID, err)
	}
	return nil
}

// TouchStorageLeaseServed updates last_served_at and increments serve_count for all leases matching (groupID, infoHashV2).
func (r *Repository) TouchStorageLeaseServed(ctx context.Context, groupID string, infoHashV2 []byte, servedAt int64, delta uint64) error {
	if groupID == "" || len(infoHashV2) == 0 {
		return fmt.Errorf("touch storage lease: group_id and info_hash_v2 are required")
	}
	if delta == 0 {
		delta = 1
	}
	if _, err := r.db.SQL().ExecContext(
		ctx,
		`UPDATE storage_leases
		 SET last_served_at = MAX(last_served_at, ?),
		     serve_count = serve_count + ?
		 WHERE group_id = ? AND info_hash_v2 = ?`,
		servedAt, delta, groupID, infoHashV2,
	); err != nil {
		return fmt.Errorf("touch storage lease %s: %w", groupID, err)
	}
	return nil
}

// SumGroupPoolBytes returns total allocated bytes for collective pool leases
// (PROACTIVE_POOL, REDUNDANCY_HEAL, CHANNEL_AUTO_SEED) in groupID. Reference-mode
// leases seed library files in place and consume no pool disk, so they are excluded.
func (r *Repository) SumGroupPoolBytes(ctx context.Context, groupID string) (uint64, error) {
	var total uint64
	if err := r.db.SQL().QueryRowContext(
		ctx,
		`SELECT COALESCE(SUM(size_bytes), 0)
		 FROM storage_leases
		 WHERE group_id = ? AND lease_type IN (?, ?, ?) AND mode <> ?`,
		groupID, LeaseTypeProactivePool, LeaseTypeRedundancyHeal, LeaseTypeChannelAutoSeed,
		LeaseModeReference,
	).Scan(&total); err != nil {
		return 0, fmt.Errorf("sum group pool bytes %s: %w", groupID, err)
	}
	return total, nil
}

// CountPiecesRootReferences returns the number of storage_leases rows referencing piecesRoot across all groups.
func (r *Repository) CountPiecesRootReferences(ctx context.Context, piecesRoot []byte) (int, error) {
	if len(piecesRoot) == 0 {
		return 0, nil
	}
	var count int
	if err := r.db.SQL().QueryRowContext(
		ctx,
		`SELECT COUNT(1) FROM storage_leases WHERE pieces_root = ?`,
		piecesRoot,
	).Scan(&count); err != nil {
		return 0, fmt.Errorf("count pieces_root references: %w", err)
	}
	return count, nil
}

func scanStorageLeases(rows *sql.Rows) ([]StorageLeaseRecord, error) {
	var out []StorageLeaseRecord
	for rows.Next() {
		var rec StorageLeaseRecord
		if err := rows.Scan(
			&rec.LeaseID, &rec.GroupID, &rec.InfoHashV2, &rec.PiecesRoot, &rec.LeaseType,
			&rec.SizeBytes, &rec.LocalDiskPath, &rec.CreatedAt, &rec.ExpiresAt, &rec.LastServedAt,
			&rec.ChannelID, &rec.ServeCount, &rec.Mode, &rec.ContentID,
		); err != nil {
			return nil, fmt.Errorf("scan storage lease: %w", err)
		}
		if rec.Mode == "" {
			rec.Mode = LeaseModeCopy
		}
		out = append(out, rec)
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("iterate storage leases: %w", err)
	}
	return out, nil
}

// ListGroupManifests returns the latest published ContentManifests (from MANIFEST_PUBLISH and CHANNEL_RELEASE)
// for groupID, deduplicated by info_hash_v2 and excluding manifests whose files were revoked from files_catalog.
func (r *Repository) ListGroupManifests(ctx context.Context, groupID string) ([]GroupManifestEntry, error) {
	rows, err := r.db.SQL().QueryContext(
		ctx,
		`SELECT event_type, timestamp, raw_protobuf FROM group_events
		 WHERE group_id = ? AND event_type IN ('MANIFEST_PUBLISH', 'CHANNEL_RELEASE')
		 ORDER BY timestamp DESC, event_id DESC`,
		groupID,
	)
	if err != nil {
		return nil, fmt.Errorf("list group manifests %s: %w", groupID, err)
	}
	defer func() { _ = rows.Close() }()

	seen := make(map[string]struct{})
	var out []GroupManifestEntry
	for rows.Next() {
		var (
			eventType string
			ts        int64
			raw       []byte
		)
		if err := rows.Scan(&eventType, &ts, &raw); err != nil {
			return nil, fmt.Errorf("scan group manifest event %s: %w", groupID, err)
		}
		var ev pbv1.GroupEvent
		if err := proto.Unmarshal(raw, &ev); err != nil {
			continue
		}
		switch eventType {
		case "MANIFEST_PUBLISH":
			var m pbv1.ContentManifest
			if err := proto.Unmarshal(ev.Payload, &m); err != nil || len(m.InfoHashV2) == 0 {
				continue
			}
			key := string(m.InfoHashV2)
			if _, dup := seen[key]; dup {
				continue
			}
			seen[key] = struct{}{}
			pubAt := m.CreatedAt
			if pubAt <= 0 {
				pubAt = ts
			}
			out = append(out, GroupManifestEntry{
				GroupID:              groupID,
				Manifest:             &m,
				RequestProactiveSeed: m.RequestProactiveSeed,
				PublishedAt:          pubAt,
			})
		case "CHANNEL_RELEASE":
			var rel pbv1.ChannelReleaseEvent
			if err := proto.Unmarshal(ev.Payload, &rel); err != nil || rel.Manifest == nil || len(rel.Manifest.InfoHashV2) == 0 {
				continue
			}
			key := string(rel.Manifest.InfoHashV2)
			if _, dup := seen[key]; dup {
				continue
			}
			seen[key] = struct{}{}
			pubAt := rel.PublishedAt
			if pubAt <= 0 {
				pubAt = ts
			}
			out = append(out, GroupManifestEntry{
				GroupID:              groupID,
				Manifest:             rel.Manifest,
				ChannelID:            rel.ChannelId,
				ChannelSequence:      rel.SequenceNumber,
				RequestProactiveSeed: rel.RequestProactiveSeed || rel.Manifest.RequestProactiveSeed,
				PublishedAt:          pubAt,
			})
		}
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("iterate group manifest events %s: %w", groupID, err)
	}
	return out, nil
}

// GetPeerAccounting retrieves the peer_accounting row for (groupID, userID), or ErrNotFound.
func (r *Repository) GetPeerAccounting(ctx context.Context, groupID, userID string) (*PeerAccountingRecord, error) {
	var rec PeerAccountingRecord
	err := r.db.SQL().QueryRowContext(
		ctx,
		`SELECT group_id, user_id, bytes_uploaded, bytes_downloaded, gb_hours_seeded, missed_audits, updated_at
		 FROM peer_accounting WHERE group_id = ? AND user_id = ?`,
		groupID, userID,
	).Scan(
		&rec.GroupID, &rec.UserID, &rec.BytesUploaded, &rec.BytesDownloaded,
		&rec.GBHoursSeeded, &rec.MissedAudits, &rec.UpdatedAt,
	)
	if errors.Is(err, sql.ErrNoRows) {
		return nil, ErrNotFound
	}
	if err != nil {
		return nil, fmt.Errorf("get peer accounting %s/%s: %w", groupID, userID, err)
	}
	return &rec, nil
}

// ListPeerAccounting returns all peer_accounting rows for groupID ordered by user_id.
func (r *Repository) ListPeerAccounting(ctx context.Context, groupID string) ([]PeerAccountingRecord, error) {
	rows, err := r.db.SQL().QueryContext(
		ctx,
		`SELECT group_id, user_id, bytes_uploaded, bytes_downloaded, gb_hours_seeded, missed_audits, updated_at
		 FROM peer_accounting WHERE group_id = ? ORDER BY user_id ASC`,
		groupID,
	)
	if err != nil {
		return nil, fmt.Errorf("list peer accounting %s: %w", groupID, err)
	}
	defer func() { _ = rows.Close() }()

	var out []PeerAccountingRecord
	for rows.Next() {
		var rec PeerAccountingRecord
		if err := rows.Scan(
			&rec.GroupID, &rec.UserID, &rec.BytesUploaded, &rec.BytesDownloaded,
			&rec.GBHoursSeeded, &rec.MissedAudits, &rec.UpdatedAt,
		); err != nil {
			return nil, fmt.Errorf("scan peer accounting %s: %w", groupID, err)
		}
		out = append(out, rec)
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("iterate peer accounting %s: %w", groupID, err)
	}
	return out, nil
}

// AddPeerTransferBytes atomically adds upload and download byte deltas to peer_accounting.
func (r *Repository) AddPeerTransferBytes(ctx context.Context, groupID, userID string, uploadedDelta, downloadedDelta uint64, updatedAt int64) error {
	if groupID == "" || userID == "" {
		return fmt.Errorf("add peer transfer bytes: group_id and user_id are required")
	}
	_, err := r.db.SQL().ExecContext(
		ctx,
		`INSERT INTO peer_accounting (group_id, user_id, bytes_uploaded, bytes_downloaded, gb_hours_seeded, missed_audits, updated_at)
		 VALUES (?, ?, ?, ?, 0.0, 0, ?)
		 ON CONFLICT(group_id, user_id) DO UPDATE SET
		   bytes_uploaded = peer_accounting.bytes_uploaded + excluded.bytes_uploaded,
		   bytes_downloaded = peer_accounting.bytes_downloaded + excluded.bytes_downloaded,
		   updated_at = MAX(peer_accounting.updated_at, excluded.updated_at)`,
		groupID, userID, uploadedDelta, downloadedDelta, updatedAt,
	)
	if err != nil {
		return fmt.Errorf("add peer transfer bytes %s/%s: %w", groupID, userID, err)
	}
	return nil
}

// AddPeerGBHours atomically accrues gb_hours_seeded in peer_accounting.
func (r *Repository) AddPeerGBHours(ctx context.Context, groupID, userID string, gbHoursDelta float64, updatedAt int64) error {
	if groupID == "" || userID == "" {
		return fmt.Errorf("add peer gb hours: group_id and user_id are required")
	}
	if gbHoursDelta <= 0 {
		return nil
	}
	_, err := r.db.SQL().ExecContext(
		ctx,
		`INSERT INTO peer_accounting (group_id, user_id, bytes_uploaded, bytes_downloaded, gb_hours_seeded, missed_audits, updated_at)
		 VALUES (?, ?, 0, 0, ?, 0, ?)
		 ON CONFLICT(group_id, user_id) DO UPDATE SET
		   gb_hours_seeded = peer_accounting.gb_hours_seeded + excluded.gb_hours_seeded,
		   updated_at = MAX(peer_accounting.updated_at, excluded.updated_at)`,
		groupID, userID, gbHoursDelta, updatedAt,
	)
	if err != nil {
		return fmt.Errorf("add peer gb hours %s/%s: %w", groupID, userID, err)
	}
	return nil
}

// IncrementMissedAudits atomically increments missed_audits for (groupID, userID) and returns the new total.
func (r *Repository) IncrementMissedAudits(ctx context.Context, groupID, userID string, updatedAt int64) (uint32, error) {
	if groupID == "" || userID == "" {
		return 0, fmt.Errorf("increment missed audits: group_id and user_id are required")
	}
	if _, err := r.db.SQL().ExecContext(
		ctx,
		`INSERT INTO peer_accounting (group_id, user_id, bytes_uploaded, bytes_downloaded, gb_hours_seeded, missed_audits, updated_at)
		 VALUES (?, ?, 0, 0, 0.0, 1, ?)
		 ON CONFLICT(group_id, user_id) DO UPDATE SET
		   missed_audits = peer_accounting.missed_audits + 1,
		   updated_at = MAX(peer_accounting.updated_at, excluded.updated_at)`,
		groupID, userID, updatedAt,
	); err != nil {
		return 0, fmt.Errorf("increment missed audits %s/%s: %w", groupID, userID, err)
	}
	rec, err := r.GetPeerAccounting(ctx, groupID, userID)
	if err != nil {
		return 0, err
	}
	return rec.MissedAudits, nil
}

// SetMissedAudits updates missed_audits to at least count (used when ingesting verified AUDIT_REVOCATION events).
func (r *Repository) SetMissedAudits(ctx context.Context, groupID, userID string, missed uint32, resetGBHours bool, updatedAt int64) error {
	if groupID == "" || userID == "" {
		return fmt.Errorf("set missed audits: group_id and user_id are required")
	}
	if resetGBHours {
		_, err := r.db.SQL().ExecContext(
			ctx,
			`INSERT INTO peer_accounting (group_id, user_id, bytes_uploaded, bytes_downloaded, gb_hours_seeded, missed_audits, updated_at)
			 VALUES (?, ?, 0, 0, 0.0, ?, ?)
			 ON CONFLICT(group_id, user_id) DO UPDATE SET
			   missed_audits = MAX(peer_accounting.missed_audits, excluded.missed_audits),
			   gb_hours_seeded = 0.0,
			   updated_at = MAX(peer_accounting.updated_at, excluded.updated_at)`,
			groupID, userID, missed, updatedAt,
		)
		if err != nil {
			return fmt.Errorf("set missed audits %s/%s: %w", groupID, userID, err)
		}
		return nil
	}
	_, err := r.db.SQL().ExecContext(
		ctx,
		`INSERT INTO peer_accounting (group_id, user_id, bytes_uploaded, bytes_downloaded, gb_hours_seeded, missed_audits, updated_at)
		 VALUES (?, ?, 0, 0, 0.0, ?, ?)
		 ON CONFLICT(group_id, user_id) DO UPDATE SET
		   missed_audits = MAX(peer_accounting.missed_audits, excluded.missed_audits),
		   updated_at = MAX(peer_accounting.updated_at, excluded.updated_at)`,
		groupID, userID, missed, updatedAt,
	)
	if err != nil {
		return fmt.Errorf("set missed audits %s/%s: %w", groupID, userID, err)
	}
	return nil
}

// ResetMissedAudits resets missed_audits to 0 on a clean Proof-of-Storage verification.
func (r *Repository) ResetMissedAudits(ctx context.Context, groupID, userID string, updatedAt int64) error {
	if groupID == "" || userID == "" {
		return fmt.Errorf("reset missed audits: group_id and user_id are required")
	}
	_, err := r.db.SQL().ExecContext(
		ctx,
		`INSERT INTO peer_accounting (group_id, user_id, bytes_uploaded, bytes_downloaded, gb_hours_seeded, missed_audits, updated_at)
		 VALUES (?, ?, 0, 0, 0.0, 0, ?)
		 ON CONFLICT(group_id, user_id) DO UPDATE SET
		   missed_audits = 0,
		   updated_at = MAX(peer_accounting.updated_at, excluded.updated_at)`,
		groupID, userID, updatedAt,
	)
	if err != nil {
		return fmt.Errorf("reset missed audits %s/%s: %w", groupID, userID, err)
	}
	return nil
}
