package storage

import (
	"context"
	"crypto/ed25519"
	"database/sql"
	"errors"
	"fmt"

	ppcrypto "github.com/peerpolis/peerpolis/internal/crypto"
	pbv1 "github.com/peerpolis/peerpolis/pkg/protocol/v1"
	"google.golang.org/protobuf/proto"
)

const (
	// DeviceStatusActive marks a linked device as currently authorized.
	DeviceStatusActive = "active"
	// DeviceStatusRevoked marks a linked device as permanently revoked.
	DeviceStatusRevoked = "revoked"
)

// DeviceRecord mirrors a row in the devices table.
type DeviceRecord struct {
	DeviceID     string
	UserID       string
	DeviceName   string
	NodePubKey   []byte
	DevicePubKey []byte
	Status       string
	IssuedAt     int64
	ExpiresAt    int64
	RevokedAt    int64
	CertBytes    []byte
}

// Certificate unmarshals the persisted DeviceCertificate bytes.
func (d DeviceRecord) Certificate() (*pbv1.DeviceCertificate, error) {
	if len(d.CertBytes) == 0 {
		return nil, errors.New("device record: empty cert_bytes")
	}
	var cert pbv1.DeviceCertificate
	if err := proto.Unmarshal(d.CertBytes, &cert); err != nil {
		return nil, fmt.Errorf("device record: unmarshal cert: %w", err)
	}
	return &cert, nil
}

// RevokedDeviceRecord mirrors a row in the revoked_devices tombstone table.
type RevokedDeviceRecord struct {
	DeviceID      string
	UserID        string
	NodePubKey    []byte
	DevicePubKey  []byte
	RevocationID  string
	Reason        string
	RevokedAt     int64
	RawEventBytes []byte
}

// SocialRecoveryShareRecord mirrors a row in the social_recovery_shares custodian table.
type SocialRecoveryShareRecord struct {
	RecoveryID      string
	OwnerUserID     string
	CustodianUserID string
	ShareIndex      uint32
	Threshold       uint32
	TotalShares     uint32
	CreatedAt       int64
	RawShareBytes   []byte
}

// UpsertDevice inserts or updates a linked device row in SQLite.
// Once a device is marked revoked, status remains 'revoked' monotonically.
func (r *Repository) UpsertDevice(ctx context.Context, d DeviceRecord) error {
	if d.DeviceID == "" || d.UserID == "" || d.DeviceName == "" {
		return fmt.Errorf("upsert device: device_id, user_id, and device_name are required")
	}
	if len(d.NodePubKey) != ed25519.PublicKeySize {
		return fmt.Errorf("upsert device: invalid node_pub_key length %d", len(d.NodePubKey))
	}
	devPub := d.DevicePubKey
	if len(devPub) == 0 {
		devPub = d.NodePubKey
	}
	if len(devPub) != ed25519.PublicKeySize {
		return fmt.Errorf("upsert device: invalid device_pub_key length %d", len(devPub))
	}
	status := d.Status
	if status == "" {
		status = DeviceStatusActive
	}
	if status != DeviceStatusActive && status != DeviceStatusRevoked {
		return fmt.Errorf("upsert device: invalid status %q", status)
	}

	_, err := r.db.SQL().ExecContext(
		ctx,
		`INSERT INTO devices (
			device_id, user_id, device_name, node_pub_key, device_pub_key,
			status, issued_at, expires_at, revoked_at, cert_bytes
		) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
		ON CONFLICT(device_id) DO UPDATE SET
			device_name = excluded.device_name,
			node_pub_key = excluded.node_pub_key,
			device_pub_key = excluded.device_pub_key,
			status = CASE WHEN devices.status = 'revoked' THEN 'revoked' ELSE excluded.status END,
			issued_at = excluded.issued_at,
			expires_at = excluded.expires_at,
			revoked_at = CASE WHEN devices.revoked_at > 0 THEN devices.revoked_at ELSE excluded.revoked_at END,
			cert_bytes = excluded.cert_bytes`,
		d.DeviceID, d.UserID, d.DeviceName, d.NodePubKey, devPub,
		status, d.IssuedAt, d.ExpiresAt, d.RevokedAt, d.CertBytes,
	)
	if err != nil {
		return fmt.Errorf("upsert device %s: %w", d.DeviceID, err)
	}
	return nil
}

// GetDevice retrieves a linked device by device_id.
func (r *Repository) GetDevice(ctx context.Context, deviceID string) (*DeviceRecord, error) {
	if deviceID == "" {
		return nil, ErrNotFound
	}
	var rec DeviceRecord
	err := r.db.SQL().QueryRowContext(
		ctx,
		`SELECT device_id, user_id, device_name, node_pub_key, device_pub_key,
		        status, issued_at, expires_at, revoked_at, cert_bytes
		 FROM devices WHERE device_id = ?`,
		deviceID,
	).Scan(
		&rec.DeviceID, &rec.UserID, &rec.DeviceName, &rec.NodePubKey, &rec.DevicePubKey,
		&rec.Status, &rec.IssuedAt, &rec.ExpiresAt, &rec.RevokedAt, &rec.CertBytes,
	)
	if errors.Is(err, sql.ErrNoRows) {
		return nil, ErrNotFound
	}
	if err != nil {
		return nil, fmt.Errorf("get device %s: %w", deviceID, err)
	}
	return &rec, nil
}

// ListDevices lists linked devices for userID (or all users when userID == ""),
// optionally excluding revoked devices.
func (r *Repository) ListDevices(ctx context.Context, userID string, includeRevoked bool) ([]DeviceRecord, error) {
	var (
		rows *sql.Rows
		err  error
	)
	switch {
	case userID != "" && includeRevoked:
		rows, err = r.db.SQL().QueryContext(
			ctx,
			`SELECT device_id, user_id, device_name, node_pub_key, device_pub_key,
			        status, issued_at, expires_at, revoked_at, cert_bytes
			 FROM devices WHERE user_id = ?
			 ORDER BY issued_at ASC, device_id ASC`,
			userID,
		)
	case userID != "" && !includeRevoked:
		rows, err = r.db.SQL().QueryContext(
			ctx,
			`SELECT device_id, user_id, device_name, node_pub_key, device_pub_key,
			        status, issued_at, expires_at, revoked_at, cert_bytes
			 FROM devices WHERE user_id = ? AND status = ?
			 ORDER BY issued_at ASC, device_id ASC`,
			userID, DeviceStatusActive,
		)
	case includeRevoked:
		rows, err = r.db.SQL().QueryContext(
			ctx,
			`SELECT device_id, user_id, device_name, node_pub_key, device_pub_key,
			        status, issued_at, expires_at, revoked_at, cert_bytes
			 FROM devices
			 ORDER BY issued_at ASC, device_id ASC`,
		)
	default:
		rows, err = r.db.SQL().QueryContext(
			ctx,
			`SELECT device_id, user_id, device_name, node_pub_key, device_pub_key,
			        status, issued_at, expires_at, revoked_at, cert_bytes
			 FROM devices WHERE status = ?
			 ORDER BY issued_at ASC, device_id ASC`,
			DeviceStatusActive,
		)
	}
	if err != nil {
		return nil, fmt.Errorf("list devices: %w", err)
	}
	defer func() { _ = rows.Close() }()

	var out []DeviceRecord
	for rows.Next() {
		var rec DeviceRecord
		if err := rows.Scan(
			&rec.DeviceID, &rec.UserID, &rec.DeviceName, &rec.NodePubKey, &rec.DevicePubKey,
			&rec.Status, &rec.IssuedAt, &rec.ExpiresAt, &rec.RevokedAt, &rec.CertBytes,
		); err != nil {
			return nil, fmt.Errorf("scan device: %w", err)
		}
		out = append(out, rec)
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("iterate devices: %w", err)
	}
	return out, nil
}

// MarkDeviceRevoked transitions a row in devices (if present) to status='revoked'
// and atomically upserts its signed tombstone into revoked_devices.
func (r *Repository) MarkDeviceRevoked(ctx context.Context, rev *pbv1.DeviceRevocationEvent) error {
	if rev == nil || rev.RevokedDeviceId == "" || rev.RevocationId == "" {
		return fmt.Errorf("mark device revoked: invalid revocation event")
	}
	if len(rev.UserPubKey) != ed25519.PublicKeySize {
		return fmt.Errorf("mark device revoked: invalid user_pub_key length %d", len(rev.UserPubKey))
	}
	userID, err := ppcrypto.DeriveUserID(ed25519.PublicKey(rev.UserPubKey))
	if err != nil {
		return fmt.Errorf("mark device revoked: derive user_id: %w", err)
	}
	raw, err := ppcrypto.MarshalDeterministic(rev)
	if err != nil {
		return fmt.Errorf("mark device revoked: marshal: %w", err)
	}
	nodePub := rev.RevokedNodePubKey
	devPub := rev.RevokedDevicePubKey
	if len(devPub) == 0 {
		devPub = nodePub
	}

	tx, err := r.db.SQL().BeginTx(ctx, nil)
	if err != nil {
		return fmt.Errorf("mark device revoked %s: begin tx: %w", rev.RevokedDeviceId, err)
	}
	defer func() { _ = tx.Rollback() }()

	if _, err := tx.ExecContext(
		ctx,
		`UPDATE devices SET status = ?, revoked_at = CASE WHEN revoked_at > 0 THEN revoked_at ELSE ? END
		 WHERE device_id = ?`,
		DeviceStatusRevoked, rev.RevokedAt, rev.RevokedDeviceId,
	); err != nil {
		return fmt.Errorf("mark device revoked %s: update devices: %w", rev.RevokedDeviceId, err)
	}

	if _, err := tx.ExecContext(
		ctx,
		`INSERT INTO revoked_devices (
			device_id, user_id, node_pub_key, device_pub_key,
			revocation_id, reason, revoked_at, raw_event_bytes
		) VALUES (?, ?, ?, ?, ?, ?, ?, ?)
		ON CONFLICT(device_id) DO NOTHING`,
		rev.RevokedDeviceId, userID, nodePub, devPub,
		rev.RevocationId, rev.Reason, rev.RevokedAt, raw,
	); err != nil {
		return fmt.Errorf("mark device revoked %s: upsert tombstone: %w", rev.RevokedDeviceId, err)
	}

	if err := tx.Commit(); err != nil {
		return fmt.Errorf("mark device revoked %s: commit: %w", rev.RevokedDeviceId, err)
	}
	return nil
}

// IsDeviceRevoked reports whether deviceID exists in the revoked_devices tombstone table.
func (r *Repository) IsDeviceRevoked(ctx context.Context, deviceID string) (bool, error) {
	if deviceID == "" {
		return false, nil
	}
	var count int
	if err := r.db.SQL().QueryRowContext(
		ctx,
		`SELECT COUNT(1) FROM revoked_devices WHERE device_id = ?`,
		deviceID,
	).Scan(&count); err != nil {
		return false, fmt.Errorf("is device revoked %s: %w", deviceID, err)
	}
	return count > 0, nil
}

// IsDevicePubKeyRevoked reports whether an Ed25519 node_pub_key or device_pub_key is revoked.
func (r *Repository) IsDevicePubKeyRevoked(ctx context.Context, pubKey []byte) (bool, error) {
	if len(pubKey) != ed25519.PublicKeySize {
		return false, nil
	}
	var count int
	if err := r.db.SQL().QueryRowContext(
		ctx,
		`SELECT COUNT(1) FROM revoked_devices WHERE node_pub_key = ? OR device_pub_key = ?`,
		pubKey, pubKey,
	).Scan(&count); err != nil {
		return false, fmt.Errorf("is device pubkey revoked: %w", err)
	}
	return count > 0, nil
}

// ListRevokedDevices returns all persisted device revocation tombstones ordered by revoked_at.
func (r *Repository) ListRevokedDevices(ctx context.Context, userID string) ([]RevokedDeviceRecord, error) {
	var (
		rows *sql.Rows
		err  error
	)
	if userID != "" {
		rows, err = r.db.SQL().QueryContext(
			ctx,
			`SELECT device_id, user_id, node_pub_key, device_pub_key,
			        revocation_id, reason, revoked_at, raw_event_bytes
			 FROM revoked_devices WHERE user_id = ?
			 ORDER BY revoked_at ASC, device_id ASC`,
			userID,
		)
	} else {
		rows, err = r.db.SQL().QueryContext(
			ctx,
			`SELECT device_id, user_id, node_pub_key, device_pub_key,
			        revocation_id, reason, revoked_at, raw_event_bytes
			 FROM revoked_devices
			 ORDER BY revoked_at ASC, device_id ASC`,
		)
	}
	if err != nil {
		return nil, fmt.Errorf("list revoked devices: %w", err)
	}
	defer func() { _ = rows.Close() }()

	var out []RevokedDeviceRecord
	for rows.Next() {
		var rec RevokedDeviceRecord
		if err := rows.Scan(
			&rec.DeviceID, &rec.UserID, &rec.NodePubKey, &rec.DevicePubKey,
			&rec.RevocationID, &rec.Reason, &rec.RevokedAt, &rec.RawEventBytes,
		); err != nil {
			return nil, fmt.Errorf("scan revoked device: %w", err)
		}
		out = append(out, rec)
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("iterate revoked devices: %w", err)
	}
	return out, nil
}

// UpsertSocialRecoveryShare persists a verified custodian SocialRecoveryShare envelope in SQLite.
func (r *Repository) UpsertSocialRecoveryShare(ctx context.Context, share *pbv1.SocialRecoveryShare) error {
	if share == nil || share.RecoveryId == "" || share.OwnerUserId == "" || share.CustodianUserId == "" {
		return fmt.Errorf("upsert social recovery share: missing required identifiers")
	}
	if share.ShareIndex == 0 || share.ShareIndex > 255 {
		return fmt.Errorf("upsert social recovery share: invalid share_index %d", share.ShareIndex)
	}
	if share.Threshold < 2 || share.TotalShares < share.Threshold {
		return fmt.Errorf("upsert social recovery share: invalid threshold %d/%d", share.Threshold, share.TotalShares)
	}
	raw, err := ppcrypto.MarshalDeterministic(share)
	if err != nil {
		return fmt.Errorf("upsert social recovery share: marshal: %w", err)
	}
	_, err = r.db.SQL().ExecContext(
		ctx,
		`INSERT INTO social_recovery_shares (
			recovery_id, owner_user_id, custodian_user_id, share_index,
			threshold, total_shares, created_at, raw_share_bytes
		) VALUES (?, ?, ?, ?, ?, ?, ?, ?)
		ON CONFLICT(recovery_id, custodian_user_id, share_index) DO UPDATE SET
			threshold = excluded.threshold,
			total_shares = excluded.total_shares,
			created_at = excluded.created_at,
			raw_share_bytes = excluded.raw_share_bytes`,
		share.RecoveryId, share.OwnerUserId, share.CustodianUserId, share.ShareIndex,
		share.Threshold, share.TotalShares, share.CreatedAt, raw,
	)
	if err != nil {
		return fmt.Errorf("upsert social recovery share %s: %w", share.RecoveryId, err)
	}
	return nil
}

// GetSocialRecoveryShare retrieves a custodian's stored SocialRecoveryShare for ownerUserID.
// When recoveryID is empty, the most recently created share for (ownerUserID, custodianUserID) is returned.
func (r *Repository) GetSocialRecoveryShare(ctx context.Context, ownerUserID, custodianUserID, recoveryID string) (*pbv1.SocialRecoveryShare, error) {
	if ownerUserID == "" || custodianUserID == "" {
		return nil, ErrNotFound
	}
	var raw []byte
	var err error
	if recoveryID != "" {
		err = r.db.SQL().QueryRowContext(
			ctx,
			`SELECT raw_share_bytes FROM social_recovery_shares
			 WHERE owner_user_id = ? AND custodian_user_id = ? AND recovery_id = ?
			 ORDER BY created_at DESC LIMIT 1`,
			ownerUserID, custodianUserID, recoveryID,
		).Scan(&raw)
	} else {
		err = r.db.SQL().QueryRowContext(
			ctx,
			`SELECT raw_share_bytes FROM social_recovery_shares
			 WHERE owner_user_id = ? AND custodian_user_id = ?
			 ORDER BY created_at DESC, recovery_id DESC LIMIT 1`,
			ownerUserID, custodianUserID,
		).Scan(&raw)
	}
	if errors.Is(err, sql.ErrNoRows) {
		return nil, ErrNotFound
	}
	if err != nil {
		return nil, fmt.Errorf("get social recovery share: %w", err)
	}
	var share pbv1.SocialRecoveryShare
	if err := proto.Unmarshal(raw, &share); err != nil {
		return nil, fmt.Errorf("unmarshal social recovery share: %w", err)
	}
	return &share, nil
}

// ListSocialRecoveryShares lists all stored custodian shares for custodianUserID (or all if empty).
func (r *Repository) ListSocialRecoveryShares(ctx context.Context, custodianUserID string) ([]SocialRecoveryShareRecord, error) {
	var (
		rows *sql.Rows
		err  error
	)
	if custodianUserID != "" {
		rows, err = r.db.SQL().QueryContext(
			ctx,
			`SELECT recovery_id, owner_user_id, custodian_user_id, share_index,
			        threshold, total_shares, created_at, raw_share_bytes
			 FROM social_recovery_shares WHERE custodian_user_id = ?
			 ORDER BY created_at DESC, recovery_id ASC`,
			custodianUserID,
		)
	} else {
		rows, err = r.db.SQL().QueryContext(
			ctx,
			`SELECT recovery_id, owner_user_id, custodian_user_id, share_index,
			        threshold, total_shares, created_at, raw_share_bytes
			 FROM social_recovery_shares
			 ORDER BY created_at DESC, recovery_id ASC`,
		)
	}
	if err != nil {
		return nil, fmt.Errorf("list social recovery shares: %w", err)
	}
	defer func() { _ = rows.Close() }()

	var out []SocialRecoveryShareRecord
	for rows.Next() {
		var rec SocialRecoveryShareRecord
		if err := rows.Scan(
			&rec.RecoveryID, &rec.OwnerUserID, &rec.CustodianUserID, &rec.ShareIndex,
			&rec.Threshold, &rec.TotalShares, &rec.CreatedAt, &rec.RawShareBytes,
		); err != nil {
			return nil, fmt.Errorf("scan social recovery share: %w", err)
		}
		out = append(out, rec)
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("iterate social recovery shares: %w", err)
	}
	return out, nil
}

// IsDyadicPeer reports whether localUserID and peerUserID share at least one Tier 1 (GROUP_TIER_DYADIC) group.
func (r *Repository) IsDyadicPeer(ctx context.Context, localUserID, peerUserID string) (bool, error) {
	if localUserID == "" || peerUserID == "" || localUserID == peerUserID {
		return false, nil
	}
	var count int
	if err := r.db.SQL().QueryRowContext(
		ctx,
		`SELECT COUNT(1)
		 FROM groups g
		 JOIN group_members m1 ON m1.group_id = g.group_id AND m1.user_id = ?
		 JOIN group_members m2 ON m2.group_id = g.group_id AND m2.user_id = ?
		 WHERE g.tier = ?`,
		localUserID, peerUserID, int32(pbv1.GroupTier_GROUP_TIER_DYADIC),
	).Scan(&count); err != nil {
		return false, fmt.Errorf("is dyadic peer %s/%s: %w", localUserID, peerUserID, err)
	}
	return count > 0, nil
}
