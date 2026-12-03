package storage

import (
	"context"
	"crypto/sha256"
	"database/sql"
	"encoding/hex"
	"errors"
	"fmt"
	"path/filepath"
	"strings"
	"time"

	pbv1 "github.com/peerpolis/peerpolis/pkg/protocol/v1"
)

var (
	// ErrGlobalShareNotFound is returned when a global share row does not exist.
	ErrGlobalShareNotFound = errors.New("storage: global share not found")
	// ErrGlobalShareHasDerivedMounts is returned when deleting a global share that still has
	// materialized per-group mounts. The reconciler must remove those first (FK ON DELETE RESTRICT).
	ErrGlobalShareHasDerivedMounts = errors.New("storage: global share still has derived mounts")
	// ErrGlobalShareShadowed is returned when a derived mount insert collides with an explicit mount.
	ErrGlobalShareShadowed = errors.New("storage: path is explicitly mounted in this group")
)

const globalShareColumns = `global_share_id, local_path, title, request_proactive_seed,
	created_at, updated_at, last_indexed_at`

const globalShareStateColumns = `global_share_id, group_id, enabled, state, exclusion_reason,
	effective_visibility, derived_mount_id, manifest_id, pending_revoke_manifest_id,
	info_hash_v2, last_error, materialized_at, updated_at`

// GlobalShareRecord mirrors a row in the global_share_mounts table.
type GlobalShareRecord struct {
	GlobalShareID        string
	LocalPath            string
	Title                string
	RequestProactiveSeed bool
	CreatedAt            int64
	UpdatedAt            int64
	LastIndexedAt        int64
}

// GroupShareOverrideRecord mirrors a row in the group_share_overrides table.
type GroupShareOverrideRecord struct {
	GlobalShareID string
	GroupID       string
	Enabled       bool
	CreatedAt     int64
	UpdatedAt     int64
}

// GlobalShareGroupStateRecord mirrors a row in global_share_group_states. Overridden is computed
// from group_share_overrides and is never stored itself.
type GlobalShareGroupStateRecord struct {
	GlobalShareID           string
	GroupID                 string
	Enabled                 bool
	Overridden              bool
	State                   pbv1.GlobalShareMaterializationState
	ExclusionReason         pbv1.GlobalShareExclusionReason
	EffectiveVisibility     pbv1.SwarmVisibility
	DerivedMountID          string
	ManifestID              string
	PendingRevokeManifestID string
	InfoHashV2              []byte
	LastError               string
	MaterializedAt          int64
	UpdatedAt               int64
}

// DeriveGlobalShareID returns the deterministic identifier for a cleaned absolute share path.
func DeriveGlobalShareID(cleanAbsPath string) string {
	sum := sha256.Sum256([]byte("global-share|" + filepath.Clean(cleanAbsPath)))
	return hex.EncodeToString(sum[:16])
}

// DeriveDerivedMountID returns the deterministic mount_id for a global share materialized into a
// group. It lives in a separate namespace from deriveMountID so derived-mount cleanup can never
// alias (and therefore delete) a user's explicit ShareMount row.
func DeriveDerivedMountID(globalShareID, groupID string) string {
	sum := sha256.Sum256([]byte("global|" + globalShareID + "|" + groupID))
	return hex.EncodeToString(sum[:16])
}

func scanGlobalShare(scanner interface{ Scan(dest ...any) error }) (GlobalShareRecord, error) {
	var (
		rec       GlobalShareRecord
		proactive int
	)
	if err := scanner.Scan(
		&rec.GlobalShareID, &rec.LocalPath, &rec.Title, &proactive,
		&rec.CreatedAt, &rec.UpdatedAt, &rec.LastIndexedAt,
	); err != nil {
		return GlobalShareRecord{}, err
	}
	rec.RequestProactiveSeed = proactive != 0
	return rec, nil
}

// UpsertGlobalShareMount inserts or updates a global share keyed by its deterministic ID.
// created_at is preserved across updates so derived manifest IDs stay stable.
func (r *Repository) UpsertGlobalShareMount(ctx context.Context, rec GlobalShareRecord) (*GlobalShareRecord, error) {
	if rec.GlobalShareID == "" || rec.LocalPath == "" {
		return nil, fmt.Errorf("upsert global share: global_share_id and local_path are required")
	}
	cleanPath := filepath.Clean(rec.LocalPath)
	if rec.GlobalShareID != DeriveGlobalShareID(cleanPath) {
		return nil, fmt.Errorf("upsert global share: global_share_id does not match local_path")
	}
	proactive := 0
	if rec.RequestProactiveSeed {
		proactive = 1
	}
	now := rec.UpdatedAt
	if now == 0 {
		now = time.Now().UTC().Unix()
	}
	created := rec.CreatedAt
	if created == 0 {
		created = now
	}
	if _, err := r.db.SQL().ExecContext(
		ctx,
		`INSERT INTO global_share_mounts (
			global_share_id, local_path, title, request_proactive_seed,
			created_at, updated_at, last_indexed_at
		) VALUES (?, ?, ?, ?, ?, ?, ?)
		ON CONFLICT(global_share_id) DO UPDATE SET
			local_path = excluded.local_path,
			title = excluded.title,
			request_proactive_seed = excluded.request_proactive_seed,
			updated_at = excluded.updated_at,
			last_indexed_at = excluded.last_indexed_at`,
		rec.GlobalShareID, cleanPath, rec.Title, proactive, created, now, rec.LastIndexedAt,
	); err != nil {
		return nil, fmt.Errorf("upsert global share %s: %w", cleanPath, err)
	}
	return r.GetGlobalShareMount(ctx, rec.GlobalShareID)
}

// GetGlobalShareMount loads a global share by ID.
func (r *Repository) GetGlobalShareMount(ctx context.Context, globalShareID string) (*GlobalShareRecord, error) {
	row := r.db.SQL().QueryRowContext(
		ctx,
		`SELECT `+globalShareColumns+` FROM global_share_mounts WHERE global_share_id = ?`,
		globalShareID,
	)
	rec, err := scanGlobalShare(row)
	if errors.Is(err, sql.ErrNoRows) {
		return nil, ErrGlobalShareNotFound
	}
	if err != nil {
		return nil, fmt.Errorf("get global share %s: %w", globalShareID, err)
	}
	return &rec, nil
}

// GetGlobalShareMountByPath loads a global share by cleaned absolute path.
func (r *Repository) GetGlobalShareMountByPath(ctx context.Context, cleanAbsPath string) (*GlobalShareRecord, error) {
	row := r.db.SQL().QueryRowContext(
		ctx,
		`SELECT `+globalShareColumns+` FROM global_share_mounts WHERE local_path = ?`,
		filepath.Clean(cleanAbsPath),
	)
	rec, err := scanGlobalShare(row)
	if errors.Is(err, sql.ErrNoRows) {
		return nil, ErrGlobalShareNotFound
	}
	if err != nil {
		return nil, fmt.Errorf("get global share by path %s: %w", cleanAbsPath, err)
	}
	return &rec, nil
}

// ListGlobalShareMounts returns all global shares ordered deterministically.
func (r *Repository) ListGlobalShareMounts(ctx context.Context) ([]GlobalShareRecord, error) {
	rows, err := r.db.SQL().QueryContext(
		ctx,
		`SELECT `+globalShareColumns+` FROM global_share_mounts ORDER BY created_at ASC, global_share_id ASC`,
	)
	if err != nil {
		return nil, fmt.Errorf("list global shares: %w", err)
	}
	defer func() { _ = rows.Close() }()

	var out []GlobalShareRecord
	for rows.Next() {
		rec, err := scanGlobalShare(rows)
		if err != nil {
			return nil, fmt.Errorf("scan global share: %w", err)
		}
		out = append(out, rec)
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("iterate global shares: %w", err)
	}
	return out, nil
}

// DeleteGlobalShareMount removes a global share that has no remaining derived mounts.
func (r *Repository) DeleteGlobalShareMount(ctx context.Context, globalShareID string) (*GlobalShareRecord, error) {
	rec, err := r.GetGlobalShareMount(ctx, globalShareID)
	if err != nil {
		return nil, err
	}
	var derived int
	if err := r.db.SQL().QueryRowContext(
		ctx,
		`SELECT COUNT(1) FROM share_mounts WHERE global_share_id = ?`,
		globalShareID,
	).Scan(&derived); err != nil {
		return nil, fmt.Errorf("delete global share %s: count derived: %w", globalShareID, err)
	}
	if derived > 0 {
		return nil, fmt.Errorf("%w: %d derived mount(s)", ErrGlobalShareHasDerivedMounts, derived)
	}
	if _, err := r.db.SQL().ExecContext(
		ctx,
		`DELETE FROM global_share_mounts WHERE global_share_id = ?`,
		globalShareID,
	); err != nil {
		return nil, fmt.Errorf("delete global share %s: %w", globalShareID, err)
	}
	return rec, nil
}

// TouchGlobalShareIndexed records the last successful materialization time for a global share.
func (r *Repository) TouchGlobalShareIndexed(ctx context.Context, globalShareID string, at int64) error {
	res, err := r.db.SQL().ExecContext(
		ctx,
		`UPDATE global_share_mounts SET last_indexed_at = ? WHERE global_share_id = ?`,
		at, globalShareID,
	)
	if err != nil {
		return fmt.Errorf("touch global share %s: %w", globalShareID, err)
	}
	affected, err := res.RowsAffected()
	if err != nil {
		return fmt.Errorf("touch global share %s: rows affected: %w", globalShareID, err)
	}
	if affected == 0 {
		return ErrGlobalShareNotFound
	}
	return nil
}

// SetGroupShareOverride records the per-group enable/disable intent for a global share.
func (r *Repository) SetGroupShareOverride(ctx context.Context, globalShareID, groupID string, enabled bool, at int64) error {
	if globalShareID == "" || groupID == "" {
		return fmt.Errorf("set group share override: global_share_id and group_id are required")
	}
	if at == 0 {
		at = time.Now().UTC().Unix()
	}
	flag := 0
	if enabled {
		flag = 1
	}
	if _, err := r.db.SQL().ExecContext(
		ctx,
		`INSERT INTO group_share_overrides (global_share_id, group_id, enabled, created_at, updated_at)
		 VALUES (?, ?, ?, ?, ?)
		 ON CONFLICT(global_share_id, group_id) DO UPDATE SET
		     enabled = excluded.enabled,
		     updated_at = excluded.updated_at`,
		globalShareID, groupID, flag, at, at,
	); err != nil {
		return fmt.Errorf("set group share override %s/%s: %w", globalShareID, groupID, err)
	}
	return nil
}

// GetGroupShareOverride returns the override row, or ErrNotFound.
func (r *Repository) GetGroupShareOverride(ctx context.Context, globalShareID, groupID string) (*GroupShareOverrideRecord, error) {
	var (
		rec     GroupShareOverrideRecord
		enabled int
	)
	err := r.db.SQL().QueryRowContext(
		ctx,
		`SELECT global_share_id, group_id, enabled, created_at, updated_at
		 FROM group_share_overrides WHERE global_share_id = ? AND group_id = ?`,
		globalShareID, groupID,
	).Scan(&rec.GlobalShareID, &rec.GroupID, &enabled, &rec.CreatedAt, &rec.UpdatedAt)
	if errors.Is(err, sql.ErrNoRows) {
		return nil, ErrNotFound
	}
	if err != nil {
		return nil, fmt.Errorf("get group share override %s/%s: %w", globalShareID, groupID, err)
	}
	rec.Enabled = enabled != 0
	return &rec, nil
}

// DeleteGroupShareOverride removes an override row, returning ErrNotFound when absent.
func (r *Repository) DeleteGroupShareOverride(ctx context.Context, globalShareID, groupID string) error {
	res, err := r.db.SQL().ExecContext(
		ctx,
		`DELETE FROM group_share_overrides WHERE global_share_id = ? AND group_id = ?`,
		globalShareID, groupID,
	)
	if err != nil {
		return fmt.Errorf("delete group share override %s/%s: %w", globalShareID, groupID, err)
	}
	affected, err := res.RowsAffected()
	if err != nil {
		return fmt.Errorf("delete group share override %s/%s: rows affected: %w", globalShareID, groupID, err)
	}
	if affected == 0 {
		return ErrNotFound
	}
	return nil
}

func scanGlobalShareState(scanner interface{ Scan(dest ...any) error }) (GlobalShareGroupStateRecord, error) {
	var (
		rec        GlobalShareGroupStateRecord
		enabled    int
		state      int32
		reason     int32
		visibility int32
		overridden int
	)
	if err := scanner.Scan(
		&rec.GlobalShareID, &rec.GroupID, &enabled, &state, &reason,
		&visibility, &rec.DerivedMountID, &rec.ManifestID, &rec.PendingRevokeManifestID,
		&rec.InfoHashV2, &rec.LastError, &rec.MaterializedAt, &rec.UpdatedAt, &overridden,
	); err != nil {
		return GlobalShareGroupStateRecord{}, err
	}
	rec.Enabled = enabled != 0
	rec.Overridden = overridden > 0
	rec.State = pbv1.GlobalShareMaterializationState(state)
	rec.ExclusionReason = pbv1.GlobalShareExclusionReason(reason)
	rec.EffectiveVisibility = pbv1.SwarmVisibility(visibility)
	return rec, nil
}

// UpsertGlobalShareGroupState persists the per-(share, group) materialization state.
func (r *Repository) UpsertGlobalShareGroupState(ctx context.Context, st GlobalShareGroupStateRecord) error {
	if st.GlobalShareID == "" || st.GroupID == "" {
		return fmt.Errorf("upsert global share state: global_share_id and group_id are required")
	}
	enabled := 0
	if st.Enabled {
		enabled = 1
	}
	visibility := int32(st.EffectiveVisibility)
	if visibility == 0 {
		visibility = int32(pbv1.SwarmVisibility_SWARM_VISIBILITY_ISOLATED)
	}
	updatedAt := st.UpdatedAt
	if updatedAt == 0 {
		updatedAt = time.Now().UTC().Unix()
	}
	if _, err := r.db.SQL().ExecContext(
		ctx,
		`INSERT INTO global_share_group_states (
			global_share_id, group_id, enabled, state, exclusion_reason,
			effective_visibility, derived_mount_id, manifest_id, pending_revoke_manifest_id,
			info_hash_v2, last_error, materialized_at, updated_at
		) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
		ON CONFLICT(global_share_id, group_id) DO UPDATE SET
			enabled = excluded.enabled,
			state = excluded.state,
			exclusion_reason = excluded.exclusion_reason,
			effective_visibility = excluded.effective_visibility,
			derived_mount_id = excluded.derived_mount_id,
			manifest_id = excluded.manifest_id,
			pending_revoke_manifest_id = excluded.pending_revoke_manifest_id,
			info_hash_v2 = excluded.info_hash_v2,
			last_error = excluded.last_error,
			materialized_at = excluded.materialized_at,
			updated_at = excluded.updated_at`,
		st.GlobalShareID, st.GroupID, enabled, int32(st.State), int32(st.ExclusionReason),
		visibility, st.DerivedMountID, st.ManifestID, st.PendingRevokeManifestID,
		st.InfoHashV2, st.LastError, st.MaterializedAt, updatedAt,
	); err != nil {
		return fmt.Errorf("upsert global share state %s/%s: %w", st.GlobalShareID, st.GroupID, err)
	}
	return nil
}

// GetGlobalShareGroupState loads one materialization state row.
func (r *Repository) GetGlobalShareGroupState(ctx context.Context, globalShareID, groupID string) (*GlobalShareGroupStateRecord, error) {
	row := r.db.SQL().QueryRowContext(
		ctx,
		`SELECT s.global_share_id, s.group_id, s.enabled, s.state, s.exclusion_reason,
		        s.effective_visibility, s.derived_mount_id, s.manifest_id,
		        s.pending_revoke_manifest_id, s.info_hash_v2, s.last_error,
		        s.materialized_at, s.updated_at,
		        CASE WHEN o.global_share_id IS NULL THEN 0 ELSE 1 END
		 FROM global_share_group_states s
		 LEFT JOIN group_share_overrides o
		        ON o.global_share_id = s.global_share_id AND o.group_id = s.group_id
		 WHERE s.global_share_id = ? AND s.group_id = ?`,
		globalShareID, groupID,
	)
	rec, err := scanGlobalShareState(row)
	if errors.Is(err, sql.ErrNoRows) {
		return nil, ErrNotFound
	}
	if err != nil {
		return nil, fmt.Errorf("get global share state %s/%s: %w", globalShareID, groupID, err)
	}
	return &rec, nil
}

// ListGlobalShareGroupStates returns all materialization states for a global share.
func (r *Repository) ListGlobalShareGroupStates(ctx context.Context, globalShareID string) ([]GlobalShareGroupStateRecord, error) {
	rows, err := r.db.SQL().QueryContext(
		ctx,
		`SELECT s.global_share_id, s.group_id, s.enabled, s.state, s.exclusion_reason,
		        s.effective_visibility, s.derived_mount_id, s.manifest_id,
		        s.pending_revoke_manifest_id, s.info_hash_v2, s.last_error,
		        s.materialized_at, s.updated_at,
		        CASE WHEN o.global_share_id IS NULL THEN 0 ELSE 1 END
		 FROM global_share_group_states s
		 LEFT JOIN group_share_overrides o
		        ON o.global_share_id = s.global_share_id AND o.group_id = s.group_id
		 WHERE s.global_share_id = ?
		 ORDER BY s.group_id ASC`,
		globalShareID,
	)
	if err != nil {
		return nil, fmt.Errorf("list global share states %s: %w", globalShareID, err)
	}
	defer func() { _ = rows.Close() }()

	var out []GlobalShareGroupStateRecord
	for rows.Next() {
		rec, err := scanGlobalShareState(rows)
		if err != nil {
			return nil, fmt.Errorf("scan global share state: %w", err)
		}
		out = append(out, rec)
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("iterate global share states: %w", err)
	}
	return out, nil
}

// DeleteGlobalShareGroupState removes one materialization state row.
func (r *Repository) DeleteGlobalShareGroupState(ctx context.Context, globalShareID, groupID string) error {
	if _, err := r.db.SQL().ExecContext(
		ctx,
		`DELETE FROM global_share_group_states WHERE global_share_id = ? AND group_id = ?`,
		globalShareID, groupID,
	); err != nil {
		return fmt.Errorf("delete global share state %s/%s: %w", globalShareID, groupID, err)
	}
	return nil
}

// UpsertDerivedShareMount inserts/updates a derived (global-share materialized) mount row.
// It refuses to convert an existing explicit row into a derived row.
func (r *Repository) UpsertDerivedShareMount(ctx context.Context, m ShareMountRecord) error {
	if m.GlobalShareID == "" || m.GroupID == "" || m.LocalPath == "" || m.MountID == "" {
		return fmt.Errorf("upsert derived share mount: mount_id, local_path, group_id, global_share_id are required")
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
	res, err := r.db.SQL().ExecContext(
		ctx,
		`INSERT INTO share_mounts (
			mount_id, local_path, group_id, request_proactive_seed,
			swarm_visibility, info_hash_v2, info_hash_v1, last_indexed_at, global_share_id
		) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?)
		ON CONFLICT(local_path, group_id) DO UPDATE SET
			request_proactive_seed = excluded.request_proactive_seed,
			swarm_visibility = excluded.swarm_visibility,
			info_hash_v2 = excluded.info_hash_v2,
			info_hash_v1 = excluded.info_hash_v1,
			last_indexed_at = excluded.last_indexed_at
		WHERE share_mounts.global_share_id IS NOT NULL`,
		m.MountID, cleanPath, m.GroupID, proactive, vis, m.InfoHashV2, m.InfoHashV1, m.LastIndexedAt, m.GlobalShareID,
	)
	if err != nil {
		return fmt.Errorf("upsert derived share mount %s (%s): %w", cleanPath, m.GroupID, err)
	}
	affected, err := res.RowsAffected()
	if err != nil {
		return fmt.Errorf("upsert derived share mount %s (%s): rows affected: %w", cleanPath, m.GroupID, err)
	}
	if affected == 0 {
		return ErrGlobalShareShadowed
	}
	return nil
}

// DeleteDerivedShareMount deletes the derived mount for (globalShareID, groupID) and returns it.
func (r *Repository) DeleteDerivedShareMount(ctx context.Context, globalShareID, groupID string) (*ShareMountRecord, error) {
	row := r.db.SQL().QueryRowContext(
		ctx,
		`SELECT `+shareMountColumns+` FROM share_mounts WHERE global_share_id = ? AND group_id = ?`,
		globalShareID, groupID,
	)
	rec, err := scanShareMount(row)
	if errors.Is(err, sql.ErrNoRows) {
		return nil, ErrNotFound
	}
	if err != nil {
		return nil, fmt.Errorf("delete derived share mount %s/%s: %w", globalShareID, groupID, err)
	}
	if _, err := r.db.SQL().ExecContext(
		ctx,
		`DELETE FROM share_mounts WHERE global_share_id = ? AND group_id = ?`,
		globalShareID, groupID,
	); err != nil {
		return nil, fmt.Errorf("delete derived share mount %s/%s: %w", globalShareID, groupID, err)
	}
	return &rec, nil
}

// ListDerivedShareMounts returns every derived mount for a global share.
func (r *Repository) ListDerivedShareMounts(ctx context.Context, globalShareID string) ([]ShareMountRecord, error) {
	rows, err := r.db.SQL().QueryContext(
		ctx,
		`SELECT `+shareMountColumns+` FROM share_mounts WHERE global_share_id = ? ORDER BY group_id ASC`,
		globalShareID,
	)
	if err != nil {
		return nil, fmt.Errorf("list derived share mounts %s: %w", globalShareID, err)
	}
	defer func() { _ = rows.Close() }()

	var out []ShareMountRecord
	for rows.Next() {
		rec, err := scanShareMount(rows)
		if err != nil {
			return nil, fmt.Errorf("scan derived share mount: %w", err)
		}
		out = append(out, rec)
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("iterate derived share mounts: %w", err)
	}
	return out, nil
}

// HasExplicitShareMount reports whether a user-registered explicit mount exists for (path, group).
func (r *Repository) HasExplicitShareMount(ctx context.Context, localPath, groupID string) (bool, error) {
	var count int
	if err := r.db.SQL().QueryRowContext(
		ctx,
		`SELECT COUNT(1) FROM share_mounts
		 WHERE local_path = ? AND group_id = ? AND global_share_id IS NULL`,
		filepath.Clean(localPath), groupID,
	).Scan(&count); err != nil {
		return false, fmt.Errorf("has explicit share mount %s (%s): %w", localPath, groupID, err)
	}
	return count > 0, nil
}

// ClaimPathForExplicit converts a derived mount row into an explicit one inside a transaction,
// updating the shadowed global-share state and returning the previously published manifest ID
// (so the caller can revoke the stale derived manifest after publishing the explicit one).
func (r *Repository) ClaimPathForExplicit(ctx context.Context, m ShareMountRecord) (string, error) {
	if m.GroupID == "" || m.LocalPath == "" || m.MountID == "" {
		return "", fmt.Errorf("claim path for explicit: mount_id, group_id, and local_path are required")
	}
	cleanPath := filepath.Clean(m.LocalPath)
	tx, err := r.db.SQL().BeginTx(ctx, nil)
	if err != nil {
		return "", fmt.Errorf("claim path %s: begin tx: %w", cleanPath, err)
	}
	defer func() { _ = tx.Rollback() }()

	var derivedShareID sql.NullString
	err = tx.QueryRowContext(
		ctx,
		`SELECT global_share_id FROM share_mounts WHERE local_path = ? AND group_id = ?`,
		cleanPath, m.GroupID,
	).Scan(&derivedShareID)
	if err != nil && !errors.Is(err, sql.ErrNoRows) {
		return "", fmt.Errorf("claim path %s: lookup existing mount: %w", cleanPath, err)
	}

	prevManifestID := ""
	if derivedShareID.Valid && derivedShareID.String != "" {
		var manifestID sql.NullString
		if qerr := tx.QueryRowContext(
			ctx,
			`SELECT manifest_id FROM global_share_group_states WHERE global_share_id = ? AND group_id = ?`,
			derivedShareID.String, m.GroupID,
		).Scan(&manifestID); qerr != nil && !errors.Is(qerr, sql.ErrNoRows) {
			return "", fmt.Errorf("claim path %s: lookup derived state: %w", cleanPath, qerr)
		}
		if manifestID.Valid {
			prevManifestID = manifestID.String
		}
		if _, derr := tx.ExecContext(
			ctx,
			`DELETE FROM share_mounts WHERE global_share_id = ? AND group_id = ?`,
			derivedShareID.String, m.GroupID,
		); derr != nil {
			return "", fmt.Errorf("claim path %s: delete derived mount: %w", cleanPath, derr)
		}
		if _, serr := tx.ExecContext(
			ctx,
			`UPDATE global_share_group_states
			 SET enabled = 0, state = ?, exclusion_reason = ?, derived_mount_id = '',
			     manifest_id = '', pending_revoke_manifest_id = ?, info_hash_v2 = NULL,
			     updated_at = ?
			 WHERE global_share_id = ? AND group_id = ?`,
			int32(pbv1.GlobalShareMaterializationState_GLOBAL_SHARE_MATERIALIZATION_STATE_EXCLUDED),
			int32(pbv1.GlobalShareExclusionReason_GLOBAL_SHARE_EXCLUSION_REASON_SHADOWED_BY_EXPLICIT_MOUNT),
			prevManifestID, time.Now().UTC().Unix(), derivedShareID.String, m.GroupID,
		); serr != nil {
			return "", fmt.Errorf("claim path %s: shadow derived state: %w", cleanPath, serr)
		}
	}

	proactive := 0
	if m.RequestProactiveSeed {
		proactive = 1
	}
	vis := int32(m.SwarmVisibility)
	if vis == 0 {
		vis = int32(pbv1.SwarmVisibility_SWARM_VISIBILITY_ISOLATED)
	}
	if _, ierr := tx.ExecContext(
		ctx,
		`INSERT INTO share_mounts (
			mount_id, local_path, group_id, request_proactive_seed,
			swarm_visibility, info_hash_v2, info_hash_v1, last_indexed_at, global_share_id
		) VALUES (?, ?, ?, ?, ?, ?, ?, ?, NULL)
		ON CONFLICT(local_path, group_id) DO UPDATE SET
			mount_id = excluded.mount_id,
			request_proactive_seed = excluded.request_proactive_seed,
			swarm_visibility = excluded.swarm_visibility,
			info_hash_v2 = excluded.info_hash_v2,
			info_hash_v1 = excluded.info_hash_v1,
			last_indexed_at = excluded.last_indexed_at,
			global_share_id = NULL`,
		m.MountID, cleanPath, m.GroupID, proactive, vis, m.InfoHashV2, m.InfoHashV1, m.LastIndexedAt,
	); ierr != nil {
		return "", fmt.Errorf("claim path %s: insert explicit mount: %w", cleanPath, ierr)
	}
	if cerr := tx.Commit(); cerr != nil {
		return "", fmt.Errorf("claim path %s: commit: %w", cleanPath, cerr)
	}
	return prevManifestID, nil
}

// HasManifestFiles reports whether files_catalog currently holds rows for (groupID, manifestID).
func (r *Repository) HasManifestFiles(ctx context.Context, groupID, manifestID string) (bool, error) {
	if groupID == "" || manifestID == "" {
		return false, nil
	}
	var count int
	if err := r.db.SQL().QueryRowContext(
		ctx,
		`SELECT COUNT(1) FROM files_catalog WHERE group_id = ? AND manifest_id = ?`,
		groupID, manifestID,
	).Scan(&count); err != nil {
		return false, fmt.Errorf("has manifest files %s/%s: %w", groupID, manifestID, err)
	}
	return count > 0, nil
}

// CountShareMountsByInfoHash counts mounts sharing info_hash_v2 in groupID, excluding excludeMountID.
func (r *Repository) CountShareMountsByInfoHash(ctx context.Context, groupID string, infoHashV2 []byte, excludeMountID string) (int, error) {
	var count int
	if err := r.db.SQL().QueryRowContext(
		ctx,
		`SELECT COUNT(1) FROM share_mounts
		 WHERE group_id = ? AND info_hash_v2 = ? AND mount_id <> ?`,
		groupID, infoHashV2, excludeMountID,
	).Scan(&count); err != nil {
		return 0, fmt.Errorf("count share mounts by info hash %s: %w", groupID, err)
	}
	return count, nil
}

// CountOtherGroupIsolatedMountsByInfoHash counts ISOLATED mounts of the same content in other groups.
func (r *Repository) CountOtherGroupIsolatedMountsByInfoHash(ctx context.Context, infoHashV2 []byte, excludeGroupID string) (int, error) {
	var count int
	if err := r.db.SQL().QueryRowContext(
		ctx,
		`SELECT COUNT(1) FROM share_mounts
		 WHERE info_hash_v2 = ? AND group_id <> ? AND swarm_visibility = ?`,
		infoHashV2, excludeGroupID, int32(pbv1.SwarmVisibility_SWARM_VISIBILITY_ISOLATED),
	).Scan(&count); err != nil {
		return 0, fmt.Errorf("count isolated mounts for info hash: %w", err)
	}
	return count, nil
}

// SumDetachedLeaseBytes sums leases whose local_disk_path lies outside poolRoot (relocation debt).
func (r *Repository) SumDetachedLeaseBytes(ctx context.Context, poolRoot string) (uint64, error) {
	leases, err := r.ListStorageLeases(ctx, "", -1)
	if err != nil {
		return 0, err
	}
	cleanRoot := filepath.Clean(poolRoot)
	var total uint64
	for _, l := range leases {
		if l.LocalDiskPath == "" {
			continue
		}
		if !pathWithinRoot(cleanRoot, filepath.Clean(l.LocalDiskPath)) {
			total += l.SizeBytes
		}
	}
	return total, nil
}

func pathWithinRoot(root, candidate string) bool {
	if root == "" || candidate == "" {
		return false
	}
	root = filepath.Clean(root)
	candidate = filepath.Clean(candidate)
	if root == candidate {
		return true
	}
	rel, err := filepath.Rel(root, candidate)
	if err != nil {
		return false
	}
	return rel != ".." && !strings.HasPrefix(rel, ".."+string(filepath.Separator))
}

// CountOtherGroupBridgedMountsByInfoHash counts non-ISOLATED mounts of the same content in other groups.
func (r *Repository) CountOtherGroupBridgedMountsByInfoHash(ctx context.Context, infoHashV2 []byte, excludeGroupID string) (int, error) {
	var count int
	if err := r.db.SQL().QueryRowContext(
		ctx,
		`SELECT COUNT(1) FROM share_mounts
		 WHERE info_hash_v2 = ? AND group_id <> ? AND swarm_visibility <> ?`,
		infoHashV2, excludeGroupID, int32(pbv1.SwarmVisibility_SWARM_VISIBILITY_ISOLATED),
	).Scan(&count); err != nil {
		return 0, fmt.Errorf("count bridged mounts for info hash: %w", err)
	}
	return count, nil
}
