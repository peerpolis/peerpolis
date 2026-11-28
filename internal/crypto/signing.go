package crypto

import (
	"crypto/ed25519"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"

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

// ComputeGroupEventID returns the hex SHA-256 of fields 2-8 of GroupEvent.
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
	b, err := MarshalDeterministic(cloned)
	if err != nil {
		return "", fmt.Errorf("compute event_id: %w", err)
	}
	sum := sha256.Sum256(b)
	return hex.EncodeToString(sum[:]), nil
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

	cloned, ok := proto.Clone(ev).(*pbv1.GroupEvent)
	if !ok {
		return errors.New("sign group event: unexpected clone type")
	}
	cloned.Signature = nil

	canonical, err := MarshalDeterministic(cloned)
	if err != nil {
		return fmt.Errorf("sign group event: %w", err)
	}
	ev.Signature = ed25519.Sign(priv, canonical)
	return nil
}

// VerifyGroupEvent validates ev.EventId and ev.Signature against ev.AuthorUserKey.
func VerifyGroupEvent(ev *pbv1.GroupEvent) error {
	if ev == nil {
		return errors.New("verify group event: nil group event")
	}
	if len(ev.AuthorUserKey) != ed25519.PublicKeySize {
		return errors.New("verify group event: invalid author_user_key length")
	}
	if len(ev.Signature) != ed25519.SignatureSize {
		return errors.New("verify group event: invalid signature length")
	}

	expectedID, err := ComputeGroupEventID(ev)
	if err != nil {
		return fmt.Errorf("verify group event: %w", err)
	}
	if ev.EventId != expectedID {
		return fmt.Errorf("verify group event: event_id mismatch (got %q, want %q)", ev.EventId, expectedID)
	}

	cloned, ok := proto.Clone(ev).(*pbv1.GroupEvent)
	if !ok {
		return errors.New("verify group event: unexpected clone type")
	}
	cloned.Signature = nil

	canonical, err := MarshalDeterministic(cloned)
	if err != nil {
		return fmt.Errorf("verify group event: %w", err)
	}
	if !ed25519.Verify(ed25519.PublicKey(ev.AuthorUserKey), canonical, ev.Signature) {
		return errors.New("verify group event: invalid signature")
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
