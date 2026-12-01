package identity

import (
	"bytes"
	"context"
	"crypto/ed25519"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"
	"log/slog"
	"strings"
	"time"

	ppcrypto "github.com/peerpolis/peerpolis/internal/crypto"
	"github.com/peerpolis/peerpolis/internal/storage"
	pbv1 "github.com/peerpolis/peerpolis/pkg/protocol/v1"
	"google.golang.org/protobuf/proto"
)

const (
	// GroupEventTypeDeviceRevoke is the Merkle-DAG GroupEvent type carrying a signed DeviceRevocationEvent.
	GroupEventTypeDeviceRevoke = "DEVICE_REVOKE"
	// GroupEventTypeKeyRotation is the Merkle-DAG GroupEvent type carrying a GroupKeyRotationPayload.
	GroupEventTypeKeyRotation = "KEY_ROTATION"
)

// ErrDeviceRevoked is returned when an inbound event, sync handshake, or PEX announcement
// originates from a revoked device.
var ErrDeviceRevoked = errors.New("identity: device has been revoked")

// RevocationCoordinator abstracts Control Plane propagation and automatic group key rotation
// without introducing circular package imports between internal/identity and internal/control.
type RevocationCoordinator interface {
	PropagateDeviceRevocation(ctx context.Context, rev *pbv1.DeviceRevocationEvent) (groupsNotified uint32, groupsRotated uint32, err error)
}

// ComputeDeviceRevocationID returns the hex SHA-256 of canonical DeviceRevocationEvent fields
// (with revocation_id and signature zeroed).
func ComputeDeviceRevocationID(ev *pbv1.DeviceRevocationEvent) (string, error) {
	if ev == nil {
		return "", errors.New("compute revocation_id: nil event")
	}
	cloned, ok := proto.Clone(ev).(*pbv1.DeviceRevocationEvent)
	if !ok {
		return "", errors.New("compute revocation_id: unexpected clone type")
	}
	cloned.RevocationId = ""
	cloned.Signature = nil
	raw, err := ppcrypto.MarshalDeterministic(cloned)
	if err != nil {
		return "", fmt.Errorf("compute revocation_id: %w", err)
	}
	sum := sha256.Sum256(raw)
	return hex.EncodeToString(sum[:]), nil
}

// BuildAndSignDeviceRevocation constructs and signs a DeviceRevocationEvent revoking targetDevice
// using the local root UserKey.
func BuildAndSignDeviceRevocation(
	id *ppcrypto.Identity,
	targetDevice storage.DeviceRecord,
	reason string,
	now time.Time,
) (*pbv1.DeviceRevocationEvent, error) {
	if id == nil {
		return nil, errors.New("build device revocation: nil identity")
	}
	if !id.HasRootKey() {
		return nil, errors.New("build device revocation: root user key is required to revoke devices")
	}
	if targetDevice.DeviceID == "" {
		return nil, errors.New("build device revocation: empty target device_id")
	}
	if targetDevice.UserID != "" && targetDevice.UserID != id.UserID() {
		return nil, errors.New("build device revocation: cannot revoke device belonging to another user")
	}
	if len(targetDevice.NodePubKey) != ed25519.PublicKeySize {
		return nil, fmt.Errorf("build device revocation: invalid node_pub_key length %d", len(targetDevice.NodePubKey))
	}
	devPub := targetDevice.DevicePubKey
	if len(devPub) == 0 {
		devPub = targetDevice.NodePubKey
	}
	if len(devPub) != ed25519.PublicKeySize {
		return nil, fmt.Errorf("build device revocation: invalid device_pub_key length %d", len(devPub))
	}

	userPub := id.UserPublicKey()
	ev := &pbv1.DeviceRevocationEvent{
		UserPubKey:          userPub,
		RevokedDeviceId:     targetDevice.DeviceID,
		RevokedNodePubKey:   append([]byte(nil), targetDevice.NodePubKey...),
		RevokedDevicePubKey: append([]byte(nil), devPub...),
		Reason:              strings.TrimSpace(reason),
		RevokedAt:           now.UTC().Unix(),
		SignerPubKey:        append([]byte(nil), userPub...),
	}
	revID, err := ComputeDeviceRevocationID(ev)
	if err != nil {
		return nil, fmt.Errorf("build device revocation: %w", err)
	}
	ev.RevocationId = revID

	canonical, err := canonicalDeviceRevocationBytes(ev)
	if err != nil {
		return nil, fmt.Errorf("build device revocation: %w", err)
	}
	sig, err := id.SignAsUser(canonical)
	if err != nil {
		return nil, fmt.Errorf("build device revocation: sign: %w", err)
	}
	ev.Signature = sig
	return ev, nil
}

func canonicalDeviceRevocationBytes(ev *pbv1.DeviceRevocationEvent) ([]byte, error) {
	cloned, ok := proto.Clone(ev).(*pbv1.DeviceRevocationEvent)
	if !ok {
		return nil, errors.New("canonical device revocation: unexpected clone type")
	}
	cloned.Signature = nil
	return ppcrypto.MarshalDeterministic(cloned)
}

// VerifyDeviceRevocationEvent validates structural fields, canonical device_id derivation,
// revocation_id hash, root authorization (signer_pub_key == user_pub_key), and Ed25519 signature.
func VerifyDeviceRevocationEvent(ev *pbv1.DeviceRevocationEvent) error {
	if ev == nil {
		return errors.New("verify device revocation: nil event")
	}
	if len(ev.UserPubKey) != ed25519.PublicKeySize {
		return errors.New("verify device revocation: invalid user_pub_key length")
	}
	if len(ev.SignerPubKey) != ed25519.PublicKeySize {
		return errors.New("verify device revocation: invalid signer_pub_key length")
	}
	if !bytes.Equal(ev.SignerPubKey, ev.UserPubKey) {
		return errors.New("verify device revocation: signer_pub_key must match root user_pub_key")
	}
	if len(ev.RevokedNodePubKey) != ed25519.PublicKeySize {
		return errors.New("verify device revocation: invalid revoked_node_pub_key length")
	}
	if len(ev.RevokedDevicePubKey) != 0 && len(ev.RevokedDevicePubKey) != ed25519.PublicKeySize {
		return errors.New("verify device revocation: invalid revoked_device_pub_key length")
	}
	derivedID, err := ppcrypto.DeriveNodeID(ed25519.PublicKey(ev.RevokedNodePubKey))
	if err != nil {
		return fmt.Errorf("verify device revocation: %w", err)
	}
	if ev.RevokedDeviceId == "" || ev.RevokedDeviceId != derivedID {
		return fmt.Errorf("verify device revocation: revoked_device_id %q does not match node_pub_key %q", ev.RevokedDeviceId, derivedID)
	}
	if ev.RevokedAt <= 0 {
		return errors.New("verify device revocation: non-positive revoked_at")
	}
	if len(ev.Signature) != ed25519.SignatureSize {
		return errors.New("verify device revocation: invalid signature length")
	}

	expectedID, err := ComputeDeviceRevocationID(ev)
	if err != nil {
		return fmt.Errorf("verify device revocation: %w", err)
	}
	if ev.RevocationId != expectedID {
		return fmt.Errorf("verify device revocation: revocation_id mismatch (got %q, want %q)", ev.RevocationId, expectedID)
	}

	canonical, err := canonicalDeviceRevocationBytes(ev)
	if err != nil {
		return fmt.Errorf("verify device revocation: %w", err)
	}
	if !ed25519.Verify(ed25519.PublicKey(ev.SignerPubKey), canonical, ev.Signature) {
		return errors.New("verify device revocation: invalid signature")
	}
	return nil
}

// RevocationService manages device listing, revocation event issuance, persistence, and propagation.
type RevocationService struct {
	identity    *ppcrypto.Identity
	repo        *storage.Repository
	coordinator RevocationCoordinator
	clock       func() time.Time
	logger      *slog.Logger
}

// NewRevocationService constructs a RevocationService backed by SQLite and an optional Control Plane coordinator.
func NewRevocationService(
	id *ppcrypto.Identity,
	repo *storage.Repository,
	coordinator RevocationCoordinator,
	clock func() time.Time,
	logger *slog.Logger,
) *RevocationService {
	if clock == nil {
		clock = time.Now
	}
	if logger == nil {
		logger = slog.Default()
	}
	return &RevocationService{
		identity:    id,
		repo:        repo,
		coordinator: coordinator,
		clock:       clock,
		logger:      logger,
	}
}

// ListDevices returns all linked devices for the local UserID as protobuf DeviceRecords.
func (rs *RevocationService) ListDevices(ctx context.Context, includeRevoked bool) ([]*pbv1.DeviceRecord, error) {
	records, err := rs.repo.ListDevices(ctx, rs.identity.UserID(), includeRevoked)
	if err != nil {
		return nil, fmt.Errorf("list devices: %w", err)
	}
	out := make([]*pbv1.DeviceRecord, 0, len(records))
	for _, rec := range records {
		cert, _ := rec.Certificate()
		st := pbv1.DeviceStatus_DEVICE_STATUS_ACTIVE
		if rec.Status == storage.DeviceStatusRevoked {
			st = pbv1.DeviceStatus_DEVICE_STATUS_REVOKED
		}
		out = append(out, &pbv1.DeviceRecord{
			DeviceId:     rec.DeviceID,
			UserId:       rec.UserID,
			DeviceName:   rec.DeviceName,
			NodePubKey:   append([]byte(nil), rec.NodePubKey...),
			DevicePubKey: append([]byte(nil), rec.DevicePubKey...),
			Status:       st,
			IssuedAt:     rec.IssuedAt,
			ExpiresAt:    rec.ExpiresAt,
			RevokedAt:    rec.RevokedAt,
			Certificate:  cert,
		})
	}
	return out, nil
}

// RevokeDevice builds and signs a DeviceRevocationEvent for deviceID, persists the tombstone locally,
// propagates it across Tier 0 and all joined groups, and triggers automatic group key rotation.
func (rs *RevocationService) RevokeDevice(
	ctx context.Context,
	deviceID string,
	reason string,
) (*pbv1.DeviceRevocationEvent, uint32, uint32, error) {
	trimmed := strings.TrimSpace(deviceID)
	if trimmed == "" {
		return nil, 0, 0, errors.New("revoke device: device_id is required")
	}
	if trimmed == rs.identity.DeviceID() {
		return nil, 0, 0, errors.New("revoke device: cannot revoke the currently active root device")
	}
	if !rs.identity.HasRootKey() {
		return nil, 0, 0, errors.New("revoke device: root user key is required to revoke devices")
	}

	target, err := rs.repo.GetDevice(ctx, trimmed)
	if err != nil {
		return nil, 0, 0, fmt.Errorf("revoke device %s: %w", trimmed, err)
	}
	if target.UserID != rs.identity.UserID() {
		return nil, 0, 0, errors.New("revoke device: target device does not belong to local user")
	}

	rev, err := BuildAndSignDeviceRevocation(rs.identity, *target, reason, rs.clock())
	if err != nil {
		return nil, 0, 0, err
	}
	if err := VerifyDeviceRevocationEvent(rev); err != nil {
		return nil, 0, 0, fmt.Errorf("revoke device: self-verify: %w", err)
	}

	if err := rs.repo.MarkDeviceRevoked(ctx, rev); err != nil {
		return nil, 0, 0, fmt.Errorf("revoke device %s: persist tombstone: %w", trimmed, err)
	}

	var notified, rotated uint32
	if rs.coordinator != nil {
		notified, rotated, err = rs.coordinator.PropagateDeviceRevocation(ctx, rev)
		if err != nil {
			return rev, notified, rotated, fmt.Errorf("revoke device %s: propagate: %w", trimmed, err)
		}
	}

	rs.logger.Info("revoked linked device",
		"device_id", rev.RevokedDeviceId,
		"revocation_id", rev.RevocationId,
		"groups_notified", notified,
		"groups_rotated", rotated,
	)
	return rev, notified, rotated, nil
}
