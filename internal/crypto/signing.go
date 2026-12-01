package crypto

import (
	"bytes"
	"crypto/ed25519"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"
	"time"

	pbv1 "github.com/peerpolis/peerpolis/pkg/protocol/v1"
	"google.golang.org/protobuf/proto"
)

var deterministicMarshalOpts = proto.MarshalOptions{Deterministic: true}

// MarshalDeterministic serializes a Protobuf message deterministically.
func MarshalDeterministic(msg proto.Message) ([]byte, error) {
	if msg == nil {
		return nil, errors.New("marshal deterministic: nil message")
	}
	b, err := deterministicMarshalOpts.Marshal(msg)
	if err != nil {
		return nil, fmt.Errorf("marshal deterministic: %w", err)
	}
	return b, nil
}

// CanonicalDeviceCertBytes returns deterministic bytes for DeviceCertificate with user_signature zeroed.
func CanonicalDeviceCertBytes(cert *pbv1.DeviceCertificate) ([]byte, error) {
	if cert == nil {
		return nil, errors.New("canonical device cert: nil certificate")
	}
	cloned, ok := proto.Clone(cert).(*pbv1.DeviceCertificate)
	if !ok {
		return nil, errors.New("canonical device cert: unexpected clone type")
	}
	cloned.UserSignature = nil
	return MarshalDeterministic(cloned)
}

// ComputeGroupEventID returns the hex SHA-256 of canonical GroupEvent fields
// (with event_id, signature, and device_signature zeroed).
func ComputeGroupEventID(ev *pbv1.GroupEvent) (string, error) {
	if ev == nil {
		return "", errors.New("compute event_id: nil group event")
	}
	cloned, ok := proto.Clone(ev).(*pbv1.GroupEvent)
	if !ok {
		return "", errors.New("compute event_id: unexpected clone type")
	}
	cloned.EventId = ""
	cloned.Signature = nil
	cloned.DeviceSignature = nil
	b, err := MarshalDeterministic(cloned)
	if err != nil {
		return "", fmt.Errorf("compute event_id: %w", err)
	}
	sum := sha256.Sum256(b)
	return hex.EncodeToString(sum[:]), nil
}

func canonicalGroupEventSigningBytes(ev *pbv1.GroupEvent) ([]byte, error) {
	cloned, ok := proto.Clone(ev).(*pbv1.GroupEvent)
	if !ok {
		return nil, errors.New("canonical group event: unexpected clone type")
	}
	cloned.Signature = nil
	cloned.DeviceSignature = nil
	return MarshalDeterministic(cloned)
}

// SignGroupEvent populates ev.EventId and signs ev deterministically with priv.
func SignGroupEvent(priv ed25519.PrivateKey, ev *pbv1.GroupEvent) error {
	if len(priv) != ed25519.PrivateKeySize {
		return errors.New("sign group event: invalid ed25519 private key length")
	}
	if ev == nil {
		return errors.New("sign group event: nil group event")
	}

	ev.AuthorUserKey = append([]byte(nil), priv.Public().(ed25519.PublicKey)...)
	eventID, err := ComputeGroupEventID(ev)
	if err != nil {
		return fmt.Errorf("sign group event: %w", err)
	}
	ev.EventId = eventID

	canonical, err := canonicalGroupEventSigningBytes(ev)
	if err != nil {
		return fmt.Errorf("sign group event: %w", err)
	}
	ev.Signature = ed25519.Sign(priv, canonical)
	return nil
}

// SignGroupEventWithDevice signs ev with both the root userPriv and the authoring device's
// delegated key, attaching author_device_id and author_device_cert for multi-device attribution.
func SignGroupEventWithDevice(
	userPriv ed25519.PrivateKey,
	devicePriv ed25519.PrivateKey,
	cert *pbv1.DeviceCertificate,
	ev *pbv1.GroupEvent,
) error {
	if len(userPriv) != ed25519.PrivateKeySize {
		return errors.New("sign group event with device: invalid user private key length")
	}
	if ev == nil {
		return errors.New("sign group event with device: nil group event")
	}
	if cert != nil && len(devicePriv) == ed25519.PrivateKeySize {
		devID, err := EffectiveDeviceID(cert)
		if err != nil {
			return fmt.Errorf("sign group event with device: %w", err)
		}
		ev.AuthorDeviceId = devID
		ev.AuthorDeviceCert = proto.Clone(cert).(*pbv1.DeviceCertificate)
	}
	ev.AuthorUserKey = append([]byte(nil), userPriv.Public().(ed25519.PublicKey)...)
	eventID, err := ComputeGroupEventID(ev)
	if err != nil {
		return fmt.Errorf("sign group event with device: %w", err)
	}
	ev.EventId = eventID

	canonical, err := canonicalGroupEventSigningBytes(ev)
	if err != nil {
		return fmt.Errorf("sign group event with device: %w", err)
	}
	ev.Signature = ed25519.Sign(userPriv, canonical)
	if cert != nil && len(devicePriv) == ed25519.PrivateKeySize {
		ev.DeviceSignature = ed25519.Sign(devicePriv, canonical)
	}
	return nil
}

// SignGroupEventDelegated signs ev on a paired/delegated device (without root userPriv) using
// devicePriv and its root-signed DeviceCertificate.
func SignGroupEventDelegated(
	devicePriv ed25519.PrivateKey,
	cert *pbv1.DeviceCertificate,
	ev *pbv1.GroupEvent,
) error {
	if len(devicePriv) != ed25519.PrivateKeySize {
		return errors.New("sign group event delegated: invalid device private key length")
	}
	if cert == nil || len(cert.UserPubKey) != ed25519.PublicKeySize {
		return errors.New("sign group event delegated: valid device certificate is required")
	}
	if ev == nil {
		return errors.New("sign group event delegated: nil group event")
	}
	devID, err := EffectiveDeviceID(cert)
	if err != nil {
		return fmt.Errorf("sign group event delegated: %w", err)
	}
	ev.AuthorUserKey = append([]byte(nil), cert.UserPubKey...)
	ev.AuthorDeviceId = devID
	ev.AuthorDeviceCert = proto.Clone(cert).(*pbv1.DeviceCertificate)
	ev.Signature = nil

	eventID, err := ComputeGroupEventID(ev)
	if err != nil {
		return fmt.Errorf("sign group event delegated: %w", err)
	}
	ev.EventId = eventID

	canonical, err := canonicalGroupEventSigningBytes(ev)
	if err != nil {
		return fmt.Errorf("sign group event delegated: %w", err)
	}
	ev.DeviceSignature = ed25519.Sign(devicePriv, canonical)
	return nil
}

// VerifyGroupEvent validates ev.EventId and verifies all attached signatures:
// root ev.Signature against ev.AuthorUserKey, and/or delegated ev.DeviceSignature against
// a root-signed ev.AuthorDeviceCert bound to ev.AuthorUserKey.
func VerifyGroupEvent(ev *pbv1.GroupEvent) error {
	if ev == nil {
		return errors.New("verify group event: nil group event")
	}
	if len(ev.AuthorUserKey) != ed25519.PublicKeySize {
		return errors.New("verify group event: invalid author_user_key length")
	}

	hasRootSig := len(ev.Signature) > 0
	hasDeviceProof := len(ev.DeviceSignature) > 0 || ev.AuthorDeviceCert != nil || ev.AuthorDeviceId != ""
	if !hasRootSig && !hasDeviceProof {
		return errors.New("verify group event: missing signature")
	}

	expectedID, err := ComputeGroupEventID(ev)
	if err != nil {
		return fmt.Errorf("verify group event: %w", err)
	}
	if ev.EventId != expectedID {
		return fmt.Errorf("verify group event: event_id mismatch (got %q, want %q)", ev.EventId, expectedID)
	}

	canonical, err := canonicalGroupEventSigningBytes(ev)
	if err != nil {
		return fmt.Errorf("verify group event: %w", err)
	}

	if hasRootSig {
		if len(ev.Signature) != ed25519.SignatureSize {
			return errors.New("verify group event: invalid signature length")
		}
		if !ed25519.Verify(ed25519.PublicKey(ev.AuthorUserKey), canonical, ev.Signature) {
			return errors.New("verify group event: invalid signature")
		}
	}

	if hasDeviceProof {
		if ev.AuthorDeviceCert == nil {
			return errors.New("verify group event: missing author_device_cert")
		}
		if len(ev.DeviceSignature) != ed25519.SignatureSize {
			return errors.New("verify group event: invalid device_signature length")
		}
		if err := VerifyDeviceCertificate(ev.AuthorDeviceCert, time.Time{}); err != nil {
			return fmt.Errorf("verify group event: invalid author_device_cert: %w", err)
		}
		if !bytes.Equal(ev.AuthorDeviceCert.UserPubKey, ev.AuthorUserKey) {
			return errors.New("verify group event: author_device_cert user_pub_key mismatch")
		}
		derivedDevID, err := EffectiveDeviceID(ev.AuthorDeviceCert)
		if err != nil {
			return fmt.Errorf("verify group event: %w", err)
		}
		if ev.AuthorDeviceId != "" && ev.AuthorDeviceId != derivedDevID {
			return fmt.Errorf("verify group event: author_device_id %q does not match certificate %q", ev.AuthorDeviceId, derivedDevID)
		}
		devPub := EffectiveDevicePubKey(ev.AuthorDeviceCert)
		if !ed25519.Verify(devPub, canonical, ev.DeviceSignature) {
			return errors.New("verify group event: invalid device_signature")
		}
	}

	return nil
}

// ComputeManifestID returns the hex SHA-256 of the canonical ContentManifest body.
func ComputeManifestID(m *pbv1.ContentManifest) (string, error) {
	if m == nil {
		return "", errors.New("compute manifest_id: nil content manifest")
	}
	cloned, ok := proto.Clone(m).(*pbv1.ContentManifest)
	if !ok {
		return "", errors.New("compute manifest_id: unexpected clone type")
	}
	cloned.ManifestId = ""
	cloned.OwnerSignature = nil
	b, err := MarshalDeterministic(cloned)
	if err != nil {
		return "", fmt.Errorf("compute manifest_id: %w", err)
	}
	sum := sha256.Sum256(b)
	return hex.EncodeToString(sum[:]), nil
}

// SignContentManifest populates m.ManifestId and signs m deterministically with priv.
func SignContentManifest(priv ed25519.PrivateKey, m *pbv1.ContentManifest) error {
	if len(priv) != ed25519.PrivateKeySize {
		return errors.New("sign content manifest: invalid ed25519 private key length")
	}
	if m == nil {
		return errors.New("sign content manifest: nil content manifest")
	}

	m.OwnerUserKey = append([]byte(nil), priv.Public().(ed25519.PublicKey)...)
	manifestID, err := ComputeManifestID(m)
	if err != nil {
		return fmt.Errorf("sign content manifest: %w", err)
	}
	m.ManifestId = manifestID

	cloned, ok := proto.Clone(m).(*pbv1.ContentManifest)
	if !ok {
		return errors.New("sign content manifest: unexpected clone type")
	}
	cloned.OwnerSignature = nil

	canonical, err := MarshalDeterministic(cloned)
	if err != nil {
		return fmt.Errorf("sign content manifest: %w", err)
	}
	m.OwnerSignature = ed25519.Sign(priv, canonical)
	return nil
}

// VerifyContentManifest validates m.ManifestId and m.OwnerSignature against m.OwnerUserKey.
func VerifyContentManifest(m *pbv1.ContentManifest) error {
	if m == nil {
		return errors.New("verify content manifest: nil content manifest")
	}
	if len(m.OwnerUserKey) != ed25519.PublicKeySize {
		return errors.New("verify content manifest: invalid owner_user_key length")
	}
	if len(m.OwnerSignature) != ed25519.SignatureSize {
		return errors.New("verify content manifest: invalid owner_signature length")
	}

	expectedID, err := ComputeManifestID(m)
	if err != nil {
		return fmt.Errorf("verify content manifest: %w", err)
	}
	if m.ManifestId != expectedID {
		return fmt.Errorf("verify content manifest: manifest_id mismatch (got %q, want %q)", m.ManifestId, expectedID)
	}

	cloned, ok := proto.Clone(m).(*pbv1.ContentManifest)
	if !ok {
		return errors.New("verify content manifest: unexpected clone type")
	}
	cloned.OwnerSignature = nil

	canonical, err := MarshalDeterministic(cloned)
	if err != nil {
		return fmt.Errorf("verify content manifest: %w", err)
	}
	if !ed25519.Verify(ed25519.PublicKey(m.OwnerUserKey), canonical, m.OwnerSignature) {
		return errors.New("verify content manifest: invalid signature")
	}
	return nil
}

// SignGroupContract signs a GroupContract deterministically with the admin's Ed25519 key.
func SignGroupContract(adminPriv ed25519.PrivateKey, c *pbv1.GroupContract) error {
	if len(adminPriv) != ed25519.PrivateKeySize {
		return errors.New("sign group contract: invalid ed25519 private key length")
	}
	if c == nil {
		return errors.New("sign group contract: nil contract")
	}

	cloned, ok := proto.Clone(c).(*pbv1.GroupContract)
	if !ok {
		return errors.New("sign group contract: unexpected clone type")
	}
	cloned.AdminSignature = nil

	canonical, err := MarshalDeterministic(cloned)
	if err != nil {
		return fmt.Errorf("sign group contract: %w", err)
	}
	c.AdminSignature = ed25519.Sign(adminPriv, canonical)
	return nil
}

// VerifyGroupContract validates c.AdminSignature using adminPub.
func VerifyGroupContract(adminPub ed25519.PublicKey, c *pbv1.GroupContract) error {
	if len(adminPub) != ed25519.PublicKeySize {
		return errors.New("verify group contract: invalid admin public key length")
	}
	if c == nil {
		return errors.New("verify group contract: nil contract")
	}
	if len(c.AdminSignature) != ed25519.SignatureSize {
		return errors.New("verify group contract: invalid signature length")
	}

	cloned, ok := proto.Clone(c).(*pbv1.GroupContract)
	if !ok {
		return errors.New("verify group contract: unexpected clone type")
	}
	cloned.AdminSignature = nil

	canonical, err := MarshalDeterministic(cloned)
	if err != nil {
		return fmt.Errorf("verify group contract: %w", err)
	}
	if !ed25519.Verify(adminPub, canonical, c.AdminSignature) {
		return errors.New("verify group contract: invalid signature")
	}
	return nil
}

// SignPrivatePEXAnnouncement signs ann deterministically with the device's Ed25519 NodeKey.
func SignPrivatePEXAnnouncement(nodePriv ed25519.PrivateKey, ann *pbv1.PrivatePEXAnnouncement) error {
	if len(nodePriv) != ed25519.PrivateKeySize {
		return errors.New("sign private pex: invalid ed25519 private key length")
	}
	if ann == nil {
		return errors.New("sign private pex: nil announcement")
	}

	cloned, ok := proto.Clone(ann).(*pbv1.PrivatePEXAnnouncement)
	if !ok {
		return errors.New("sign private pex: unexpected clone type")
	}
	cloned.Signature = nil

	canonical, err := MarshalDeterministic(cloned)
	if err != nil {
		return fmt.Errorf("sign private pex: %w", err)
	}
	ann.Signature = ed25519.Sign(nodePriv, canonical)
	return nil
}

// VerifyPrivatePEXAnnouncement validates ann.Signature using nodePub (extracted from libp2p_peer_id).
func VerifyPrivatePEXAnnouncement(nodePub ed25519.PublicKey, ann *pbv1.PrivatePEXAnnouncement) error {
	if len(nodePub) != ed25519.PublicKeySize {
		return errors.New("verify private pex: invalid node public key length")
	}
	if ann == nil {
		return errors.New("verify private pex: nil announcement")
	}
	if len(ann.Signature) != ed25519.SignatureSize {
		return errors.New("verify private pex: invalid signature length")
	}
	if ann.GroupId == "" {
		return errors.New("verify private pex: empty group_id")
	}
	if len(ann.InfoHashV2) != sha256.Size {
		return fmt.Errorf("verify private pex: invalid info_hash_v2 length %d", len(ann.InfoHashV2))
	}
	if ann.Libp2PPeerId == "" {
		return errors.New("verify private pex: empty libp2p_peer_id")
	}

	cloned, ok := proto.Clone(ann).(*pbv1.PrivatePEXAnnouncement)
	if !ok {
		return errors.New("verify private pex: unexpected clone type")
	}
	cloned.Signature = nil

	canonical, err := MarshalDeterministic(cloned)
	if err != nil {
		return fmt.Errorf("verify private pex: %w", err)
	}
	if !ed25519.Verify(nodePub, canonical, ann.Signature) {
		return errors.New("verify private pex: invalid signature")
	}
	return nil
}

// HasMaintainerKey reports whether pubKey appears in maintainers.
func HasMaintainerKey(maintainers [][]byte, pubKey []byte) bool {
	if len(pubKey) != ed25519.PublicKeySize {
		return false
	}
	for _, k := range maintainers {
		if bytes.Equal(k, pubKey) {
			return true
		}
	}
	return false
}

// SignChannel signs ch deterministically with priv (after zeroing ch.Signature).
func SignChannel(priv ed25519.PrivateKey, ch *pbv1.Channel) error {
	if len(priv) != ed25519.PrivateKeySize {
		return errors.New("sign channel: invalid ed25519 private key length")
	}
	if ch == nil {
		return errors.New("sign channel: nil channel")
	}
	if ch.ChannelId == "" {
		return errors.New("sign channel: channel_id must not be empty")
	}
	if ch.Name == "" {
		return errors.New("sign channel: name must not be empty")
	}
	if ch.Version == 0 {
		return errors.New("sign channel: version must be >= 1")
	}
	if len(ch.BoundGroupIds) == 0 {
		return errors.New("sign channel: at least one bound_group_id is required")
	}
	if len(ch.MaintainerPubKeys) == 0 {
		return errors.New("sign channel: at least one maintainer_pub_key is required")
	}
	for i, k := range ch.MaintainerPubKeys {
		if len(k) != ed25519.PublicKeySize {
			return fmt.Errorf("sign channel: maintainer_pub_keys[%d] invalid length %d", i, len(k))
		}
	}

	cloned, ok := proto.Clone(ch).(*pbv1.Channel)
	if !ok {
		return errors.New("sign channel: unexpected clone type")
	}
	cloned.Signature = nil

	canonical, err := MarshalDeterministic(cloned)
	if err != nil {
		return fmt.Errorf("sign channel: %w", err)
	}
	ch.Signature = ed25519.Sign(priv, canonical)
	return nil
}

// VerifyChannel validates ch's structural fields and verifies ch.Signature against signerPub.
func VerifyChannel(signerPub ed25519.PublicKey, ch *pbv1.Channel) error {
	if len(signerPub) != ed25519.PublicKeySize {
		return errors.New("verify channel: invalid signer public key length")
	}
	if ch == nil {
		return errors.New("verify channel: nil channel")
	}
	if ch.ChannelId == "" {
		return errors.New("verify channel: empty channel_id")
	}
	if ch.Name == "" {
		return errors.New("verify channel: empty name")
	}
	if ch.Version == 0 {
		return errors.New("verify channel: version must be >= 1")
	}
	if len(ch.BoundGroupIds) == 0 {
		return errors.New("verify channel: empty bound_group_ids")
	}
	if len(ch.MaintainerPubKeys) == 0 {
		return errors.New("verify channel: empty maintainer_pub_keys")
	}
	for i, k := range ch.MaintainerPubKeys {
		if len(k) != ed25519.PublicKeySize {
			return fmt.Errorf("verify channel: maintainer_pub_keys[%d] invalid length %d", i, len(k))
		}
	}
	if len(ch.Signature) != ed25519.SignatureSize {
		return errors.New("verify channel: invalid signature length")
	}

	cloned, ok := proto.Clone(ch).(*pbv1.Channel)
	if !ok {
		return errors.New("verify channel: unexpected clone type")
	}
	cloned.Signature = nil

	canonical, err := MarshalDeterministic(cloned)
	if err != nil {
		return fmt.Errorf("verify channel: %w", err)
	}
	if !ed25519.Verify(signerPub, canonical, ch.Signature) {
		return errors.New("verify channel: invalid signature")
	}
	return nil
}

// ComputeChannelReleaseID returns the hex SHA-256 of the canonical ChannelReleaseEvent body
// with release_id and maintainer_signature zeroed.
func ComputeChannelReleaseID(rel *pbv1.ChannelReleaseEvent) (string, error) {
	if rel == nil {
		return "", errors.New("compute release_id: nil channel release")
	}
	cloned, ok := proto.Clone(rel).(*pbv1.ChannelReleaseEvent)
	if !ok {
		return "", errors.New("compute release_id: unexpected clone type")
	}
	cloned.ReleaseId = ""
	cloned.MaintainerSignature = nil

	b, err := MarshalDeterministic(cloned)
	if err != nil {
		return "", fmt.Errorf("compute release_id: %w", err)
	}
	sum := sha256.Sum256(b)
	return hex.EncodeToString(sum[:]), nil
}

// SignChannelRelease populates rel.MaintainerPubKey, rel.ReleaseId, and rel.MaintainerSignature deterministically.
func SignChannelRelease(priv ed25519.PrivateKey, rel *pbv1.ChannelReleaseEvent) error {
	if len(priv) != ed25519.PrivateKeySize {
		return errors.New("sign channel release: invalid ed25519 private key length")
	}
	if rel == nil {
		return errors.New("sign channel release: nil channel release")
	}
	if rel.ChannelId == "" {
		return errors.New("sign channel release: empty channel_id")
	}
	if rel.SequenceNumber == 0 {
		return errors.New("sign channel release: sequence_number must be >= 1")
	}
	if rel.Manifest == nil {
		return errors.New("sign channel release: nil manifest")
	}

	rel.MaintainerPubKey = append([]byte(nil), priv.Public().(ed25519.PublicKey)...)
	releaseID, err := ComputeChannelReleaseID(rel)
	if err != nil {
		return fmt.Errorf("sign channel release: %w", err)
	}
	rel.ReleaseId = releaseID

	cloned, ok := proto.Clone(rel).(*pbv1.ChannelReleaseEvent)
	if !ok {
		return errors.New("sign channel release: unexpected clone type")
	}
	cloned.MaintainerSignature = nil

	canonical, err := MarshalDeterministic(cloned)
	if err != nil {
		return fmt.Errorf("sign channel release: %w", err)
	}
	rel.MaintainerSignature = ed25519.Sign(priv, canonical)
	return nil
}

// VerifyChannelRelease verifies rel's release_id, maintainer authorization against activeChannel,
// deterministic Ed25519 signature, and embedded ContentManifest signature/ownership.
func VerifyChannelRelease(rel *pbv1.ChannelReleaseEvent, activeChannel *pbv1.Channel) error {
	if rel == nil {
		return errors.New("verify channel release: nil channel release")
	}
	if activeChannel == nil {
		return errors.New("verify channel release: nil active channel")
	}
	if rel.ChannelId == "" || rel.ChannelId != activeChannel.ChannelId {
		return fmt.Errorf("verify channel release: channel_id mismatch (got %q, want %q)", rel.ChannelId, activeChannel.ChannelId)
	}
	if rel.SequenceNumber == 0 {
		return errors.New("verify channel release: sequence_number must be >= 1")
	}
	if len(rel.MaintainerPubKey) != ed25519.PublicKeySize {
		return errors.New("verify channel release: invalid maintainer_pub_key length")
	}
	if len(rel.MaintainerSignature) != ed25519.SignatureSize {
		return errors.New("verify channel release: invalid maintainer_signature length")
	}
	if !HasMaintainerKey(activeChannel.MaintainerPubKeys, rel.MaintainerPubKey) {
		return errors.New("verify channel release: maintainer_pub_key is not authorized for channel")
	}
	if rel.Manifest == nil {
		return errors.New("verify channel release: nil manifest")
	}
	if err := VerifyContentManifest(rel.Manifest); err != nil {
		return fmt.Errorf("verify channel release: invalid manifest: %w", err)
	}
	if !bytes.Equal(rel.Manifest.OwnerUserKey, rel.MaintainerPubKey) {
		return errors.New("verify channel release: manifest owner_user_key does not match maintainer_pub_key")
	}

	expectedID, err := ComputeChannelReleaseID(rel)
	if err != nil {
		return fmt.Errorf("verify channel release: %w", err)
	}
	if rel.ReleaseId != expectedID {
		return fmt.Errorf("verify channel release: release_id mismatch (got %q, want %q)", rel.ReleaseId, expectedID)
	}

	cloned, ok := proto.Clone(rel).(*pbv1.ChannelReleaseEvent)
	if !ok {
		return errors.New("verify channel release: unexpected clone type")
	}
	cloned.MaintainerSignature = nil

	canonical, err := MarshalDeterministic(cloned)
	if err != nil {
		return fmt.Errorf("verify channel release: %w", err)
	}
	if !ed25519.Verify(ed25519.PublicKey(rel.MaintainerPubKey), canonical, rel.MaintainerSignature) {
		return errors.New("verify channel release: invalid maintainer signature")
	}
	return nil
}

// ComputeStorageAuditProof computes SHA256(nonce || rawBlockBytes) per SPEC.md Section 3 & 4.4.7.
func ComputeStorageAuditProof(nonce, rawBlockBytes []byte) []byte {
	h := sha256.New()
	_, _ = h.Write(nonce)
	_, _ = h.Write(rawBlockBytes)
	return h.Sum(nil)
}

// SignStorageAuditResponse signs resp deterministically with priv after zeroing resp.ResponderSignature.
func SignStorageAuditResponse(priv ed25519.PrivateKey, resp *pbv1.StorageAuditResponse) error {
	if len(priv) != ed25519.PrivateKeySize {
		return errors.New("sign storage audit response: invalid ed25519 private key length")
	}
	if resp == nil {
		return errors.New("sign storage audit response: nil response")
	}
	if resp.ChallengeId == "" {
		return errors.New("sign storage audit response: empty challenge_id")
	}
	if len(resp.ProofHash) != sha256.Size {
		return fmt.Errorf("sign storage audit response: invalid proof_hash length %d", len(resp.ProofHash))
	}

	cloned, ok := proto.Clone(resp).(*pbv1.StorageAuditResponse)
	if !ok {
		return errors.New("sign storage audit response: unexpected clone type")
	}
	cloned.ResponderSignature = nil

	canonical, err := MarshalDeterministic(cloned)
	if err != nil {
		return fmt.Errorf("sign storage audit response: %w", err)
	}
	resp.ResponderSignature = ed25519.Sign(priv, canonical)
	return nil
}

// VerifyStorageAuditResponse validates resp.ResponderSignature against responderPub.
func VerifyStorageAuditResponse(responderPub ed25519.PublicKey, resp *pbv1.StorageAuditResponse) error {
	if len(responderPub) != ed25519.PublicKeySize {
		return errors.New("verify storage audit response: invalid responder public key length")
	}
	if resp == nil {
		return errors.New("verify storage audit response: nil response")
	}
	if resp.ChallengeId == "" {
		return errors.New("verify storage audit response: empty challenge_id")
	}
	if len(resp.ProofHash) != sha256.Size {
		return fmt.Errorf("verify storage audit response: invalid proof_hash length %d", len(resp.ProofHash))
	}
	if len(resp.ResponderSignature) != ed25519.SignatureSize {
		return errors.New("verify storage audit response: invalid signature length")
	}

	cloned, ok := proto.Clone(resp).(*pbv1.StorageAuditResponse)
	if !ok {
		return errors.New("verify storage audit response: unexpected clone type")
	}
	cloned.ResponderSignature = nil

	canonical, err := MarshalDeterministic(cloned)
	if err != nil {
		return fmt.Errorf("verify storage audit response: %w", err)
	}
	if !ed25519.Verify(responderPub, canonical, resp.ResponderSignature) {
		return errors.New("verify storage audit response: invalid signature")
	}
	return nil
}

// SignBloomFilterSummary signs summary deterministically with the leaf device's Ed25519 NodeKey
// after zeroing summary.Signature.
func SignBloomFilterSummary(nodePriv ed25519.PrivateKey, summary *pbv1.BloomFilterSummary) error {
	if len(nodePriv) != ed25519.PrivateKeySize {
		return errors.New("sign bloom filter summary: invalid ed25519 private key length")
	}
	if summary == nil {
		return errors.New("sign bloom filter summary: nil summary")
	}
	if summary.GroupId == "" {
		return errors.New("sign bloom filter summary: empty group_id")
	}
	if summary.PeerId == "" {
		return errors.New("sign bloom filter summary: empty peer_id")
	}
	if summary.NumBits == 0 || summary.NumHashes == 0 {
		return errors.New("sign bloom filter summary: num_bits and num_hashes must be positive")
	}

	cloned, ok := proto.Clone(summary).(*pbv1.BloomFilterSummary)
	if !ok {
		return errors.New("sign bloom filter summary: unexpected clone type")
	}
	cloned.Signature = nil

	canonical, err := MarshalDeterministic(cloned)
	if err != nil {
		return fmt.Errorf("sign bloom filter summary: %w", err)
	}
	summary.Signature = ed25519.Sign(nodePriv, canonical)
	return nil
}

// VerifyBloomFilterSummary validates summary.Signature against nodePub (extracted from peer_id).
func VerifyBloomFilterSummary(nodePub ed25519.PublicKey, summary *pbv1.BloomFilterSummary) error {
	if len(nodePub) != ed25519.PublicKeySize {
		return errors.New("verify bloom filter summary: invalid node public key length")
	}
	if summary == nil {
		return errors.New("verify bloom filter summary: nil summary")
	}
	if summary.GroupId == "" {
		return errors.New("verify bloom filter summary: empty group_id")
	}
	if summary.PeerId == "" {
		return errors.New("verify bloom filter summary: empty peer_id")
	}
	if summary.NumBits == 0 || summary.NumHashes == 0 {
		return errors.New("verify bloom filter summary: num_bits and num_hashes must be positive")
	}
	expectedBytes := int((summary.NumBits + 7) / 8)
	if len(summary.Bitset) != expectedBytes {
		return fmt.Errorf("verify bloom filter summary: bitset length %d does not match num_bits %d", len(summary.Bitset), summary.NumBits)
	}
	if len(summary.Signature) != ed25519.SignatureSize {
		return errors.New("verify bloom filter summary: invalid signature length")
	}

	cloned, ok := proto.Clone(summary).(*pbv1.BloomFilterSummary)
	if !ok {
		return errors.New("verify bloom filter summary: unexpected clone type")
	}
	cloned.Signature = nil

	canonical, err := MarshalDeterministic(cloned)
	if err != nil {
		return fmt.Errorf("verify bloom filter summary: %w", err)
	}
	if !ed25519.Verify(nodePub, canonical, summary.Signature) {
		return errors.New("verify bloom filter summary: invalid signature")
	}
	return nil
}

// SignSessionEnvelope populates sender identity fields from cert and signs env deterministically
// with devicePriv (after zeroing env.Signature).
func SignSessionEnvelope(
	devicePriv ed25519.PrivateKey,
	cert *pbv1.DeviceCertificate,
	env *pbv1.SessionEnvelope,
) error {
	if len(devicePriv) != ed25519.PrivateKeySize {
		return errors.New("sign session envelope: invalid ed25519 device private key length")
	}
	if cert == nil || len(cert.UserPubKey) != ed25519.PublicKeySize {
		return errors.New("sign session envelope: valid device certificate is required")
	}
	if env == nil {
		return errors.New("sign session envelope: nil session envelope")
	}
	if env.GroupId == "" {
		return errors.New("sign session envelope: empty group_id")
	}
	if env.SessionId == "" {
		return errors.New("sign session envelope: empty session_id")
	}
	if env.Kind == pbv1.SessionFrameKind_SESSION_FRAME_KIND_UNSPECIFIED {
		return errors.New("sign session envelope: unspecified frame kind")
	}

	userID, err := DeriveUserID(ed25519.PublicKey(cert.UserPubKey))
	if err != nil {
		return fmt.Errorf("sign session envelope: %w", err)
	}
	devID, err := EffectiveDeviceID(cert)
	if err != nil {
		return fmt.Errorf("sign session envelope: %w", err)
	}
	devPub := devicePriv.Public().(ed25519.PublicKey)
	if !bytes.Equal(EffectiveDevicePubKey(cert), devPub) {
		return errors.New("sign session envelope: device private key does not match certificate")
	}

	env.SenderUserId = userID
	env.SenderDeviceId = devID
	env.SenderUserPubKey = append([]byte(nil), cert.UserPubKey...)
	env.SenderDeviceCert = proto.Clone(cert).(*pbv1.DeviceCertificate)
	env.Signature = nil

	canonical, err := MarshalDeterministic(env)
	if err != nil {
		return fmt.Errorf("sign session envelope: %w", err)
	}
	env.Signature = ed25519.Sign(devicePriv, canonical)
	return nil
}

// VerifySessionEnvelope validates structural fields, root-signed DeviceCertificate binding,
// UserID/DeviceID consistency, and the Ed25519 device signature over deterministic canonical bytes.
func VerifySessionEnvelope(env *pbv1.SessionEnvelope, now time.Time) error {
	if env == nil {
		return errors.New("verify session envelope: nil session envelope")
	}
	if env.GroupId == "" {
		return errors.New("verify session envelope: empty group_id")
	}
	if env.SessionId == "" {
		return errors.New("verify session envelope: empty session_id")
	}
	if env.Kind == pbv1.SessionFrameKind_SESSION_FRAME_KIND_UNSPECIFIED {
		return errors.New("verify session envelope: unspecified frame kind")
	}
	if env.SenderPeerId == "" {
		return errors.New("verify session envelope: empty sender_peer_id")
	}
	if env.SenderDeviceCert == nil {
		return errors.New("verify session envelope: missing sender_device_cert")
	}
	if err := VerifyDeviceCertificate(env.SenderDeviceCert, now); err != nil {
		return fmt.Errorf("verify session envelope: invalid sender_device_cert: %w", err)
	}
	if len(env.SenderUserPubKey) != ed25519.PublicKeySize || !bytes.Equal(env.SenderUserPubKey, env.SenderDeviceCert.UserPubKey) {
		return errors.New("verify session envelope: sender_user_pub_key does not match certificate")
	}
	derivedUserID, err := DeriveUserID(ed25519.PublicKey(env.SenderUserPubKey))
	if err != nil {
		return fmt.Errorf("verify session envelope: %w", err)
	}
	if env.SenderUserId != derivedUserID {
		return fmt.Errorf("verify session envelope: sender_user_id %q does not match certificate %q", env.SenderUserId, derivedUserID)
	}
	derivedDevID, err := EffectiveDeviceID(env.SenderDeviceCert)
	if err != nil {
		return fmt.Errorf("verify session envelope: %w", err)
	}
	if env.SenderDeviceId != derivedDevID {
		return fmt.Errorf("verify session envelope: sender_device_id %q does not match certificate %q", env.SenderDeviceId, derivedDevID)
	}
	if len(env.Signature) != ed25519.SignatureSize {
		return errors.New("verify session envelope: invalid signature length")
	}

	cloned, ok := proto.Clone(env).(*pbv1.SessionEnvelope)
	if !ok {
		return errors.New("verify session envelope: unexpected clone type")
	}
	cloned.Signature = nil
	canonical, err := MarshalDeterministic(cloned)
	if err != nil {
		return fmt.Errorf("verify session envelope: %w", err)
	}
	devPub := EffectiveDevicePubKey(env.SenderDeviceCert)
	if !ed25519.Verify(devPub, canonical, env.Signature) {
		return errors.New("verify session envelope: invalid signature")
	}
	return nil
}
