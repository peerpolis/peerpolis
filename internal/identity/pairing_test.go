package identity

import (
	"bytes"
	"crypto/ecdh"
	"crypto/rand"
	"strings"
	"testing"
	"time"

	ppcrypto "github.com/peerpolis/peerpolis/internal/crypto"
	pbv1 "github.com/peerpolis/peerpolis/pkg/protocol/v1"
)

func TestPairingSASTranscriptBindingAndMITMRejection(t *testing.T) {
	t.Parallel()

	now := time.Date(2026, 12, 1, 12, 0, 0, 0, time.UTC)
	hostID, err := ppcrypto.GenerateIdentity("host-laptop", now, 0)
	if err != nil {
		t.Fatalf("GenerateIdentity host: %v", err)
	}
	joinerID, err := ppcrypto.GenerateIdentity("joiner-phone", now, 0)
	if err != nil {
		t.Fatalf("GenerateIdentity joiner: %v", err)
	}

	hostEphem, err := ecdh.X25519().GenerateKey(rand.Reader)
	if err != nil {
		t.Fatalf("generate host ephemeral x25519: %v", err)
	}
	joinerEphem, err := ecdh.X25519().GenerateKey(rand.Reader)
	if err != nil {
		t.Fatalf("generate joiner ephemeral x25519: %v", err)
	}

	// 1. Honest handshake: both peers compute identical shared secret, SAS, and AEAD key.
	sharedHost, err := hostEphem.ECDH(joinerEphem.PublicKey())
	if err != nil {
		t.Fatalf("host ECDH: %v", err)
	}
	sharedJoiner, err := joinerEphem.ECDH(hostEphem.PublicKey())
	if err != nil {
		t.Fatalf("joiner ECDH: %v", err)
	}

	in := PairingTranscriptInputs{
		SessionID:          "sess-honest-001",
		HostPeerID:         "12D3KooWHostPeer",
		JoinerPeerID:       "12D3KooWJoinerPeer",
		HostEphemeralPub:   hostEphem.PublicKey().Bytes(),
		JoinerEphemeralPub: joinerEphem.PublicKey().Bytes(),
		HostUserPubKey:     hostID.UserPublicKey(),
		JoinerNodePubKey:   joinerID.NodePublicKey(),
	}

	matHost, err := DerivePairingMaterial(in, sharedHost)
	if err != nil {
		t.Fatalf("DerivePairingMaterial host: %v", err)
	}
	matJoiner, err := DerivePairingMaterial(in, sharedJoiner)
	if err != nil {
		t.Fatalf("DerivePairingMaterial joiner: %v", err)
	}

	if matHost.SASNumeric != matJoiner.SASNumeric {
		t.Fatalf("honest numeric SAS mismatch: host=%q joiner=%q", matHost.SASNumeric, matJoiner.SASNumeric)
	}
	if matHost.SASWords != matJoiner.SASWords {
		t.Fatalf("honest word SAS mismatch: host=%q joiner=%q", matHost.SASWords, matJoiner.SASWords)
	}
	if len(strings.Fields(matHost.SASWords)) != 4 {
		t.Fatalf("expected 4 SAS words, got %q", matHost.SASWords)
	}
	if !bytes.Equal(matHost.AEADKey[:], matJoiner.AEADKey[:]) {
		t.Fatal("honest peers derived different AEAD keys")
	}

	// Bundle sealed by Host must decrypt cleanly on honest Joiner.
	bundlePayload := &pbv1.PairingBundlePayload{
		DeviceCertificate: hostID.DeviceCertificate(),
		DeviceKeySeed:     bytes.Repeat([]byte{0x42}, 32),
		SelfGroupId:       "self-grp-1",
		SelfGroupSecret:   bytes.Repeat([]byte{0x24}, 32),
	}
	sealed, err := SealPairingBundle(in.SessionID, matHost.AEADKey, matHost.TranscriptHash, bundlePayload)
	if err != nil {
		t.Fatalf("SealPairingBundle: %v", err)
	}
	opened, err := OpenPairingBundle(matJoiner.AEADKey, matJoiner.TranscriptHash, sealed)
	if err != nil {
		t.Fatalf("OpenPairingBundle honest: %v", err)
	}
	if !bytes.Equal(opened.DeviceKeySeed, bundlePayload.DeviceKeySeed) {
		t.Fatal("decrypted pairing bundle seed mismatch")
	}

	// 2. MITM attack: attacker intercepts handshake and substitutes its own ephemeral X25519 keys.
	mitmToHost, err := ecdh.X25519().GenerateKey(rand.Reader)
	if err != nil {
		t.Fatalf("generate mitm host key: %v", err)
	}
	mitmToJoiner, err := ecdh.X25519().GenerateKey(rand.Reader)
	if err != nil {
		t.Fatalf("generate mitm joiner key: %v", err)
	}

	sharedHostMITM, err := hostEphem.ECDH(mitmToHost.PublicKey())
	if err != nil {
		t.Fatalf("host-mitm ECDH: %v", err)
	}
	sharedJoinerMITM, err := joinerEphem.ECDH(mitmToJoiner.PublicKey())
	if err != nil {
		t.Fatalf("joiner-mitm ECDH: %v", err)
	}

	inHostView := in
	inHostView.JoinerEphemeralPub = mitmToHost.PublicKey().Bytes()
	inJoinerView := in
	inJoinerView.HostEphemeralPub = mitmToJoiner.PublicKey().Bytes()

	matHostMITM, err := DerivePairingMaterial(inHostView, sharedHostMITM)
	if err != nil {
		t.Fatalf("DerivePairingMaterial host MITM view: %v", err)
	}
	matJoinerMITM, err := DerivePairingMaterial(inJoinerView, sharedJoinerMITM)
	if err != nil {
		t.Fatalf("DerivePairingMaterial joiner MITM view: %v", err)
	}

	if matHostMITM.SASNumeric == matJoinerMITM.SASNumeric && matHostMITM.SASWords == matJoinerMITM.SASWords {
		t.Fatalf("MITM key substitution unexpectedly produced identical SAS: %q / %q", matHostMITM.SASNumeric, matHostMITM.SASWords)
	}
	if bytes.Equal(matHostMITM.AEADKey[:], matJoinerMITM.AEADKey[:]) {
		t.Fatal("MITM views unexpectedly derived identical AEAD keys")
	}

	// Bundle sealed under Host's MITM key MUST fail AEAD decryption on Joiner.
	mitmSealed, err := SealPairingBundle(in.SessionID, matHostMITM.AEADKey, matHostMITM.TranscriptHash, bundlePayload)
	if err != nil {
		t.Fatalf("SealPairingBundle MITM: %v", err)
	}
	if _, err := OpenPairingBundle(matJoinerMITM.AEADKey, matJoinerMITM.TranscriptHash, mitmSealed); err == nil {
		t.Fatal("expected AEAD decryption failure under MITM transcript mismatch")
	}

	// Tampered ciphertext under honest key must also fail AEAD authentication.
	tampered := &pbv1.PairingBundle{
		SessionId:  sealed.SessionId,
		Nonce:      append([]byte(nil), sealed.Nonce...),
		Ciphertext: append([]byte(nil), sealed.Ciphertext...),
	}
	tampered.Ciphertext[0] ^= 0xFF
	if _, err := OpenPairingBundle(matJoiner.AEADKey, matJoiner.TranscriptHash, tampered); err == nil {
		t.Fatal("expected tampered PairingBundle to fail AEAD authentication")
	}
}

func TestPairingURIRoundTripAndASCIIQR(t *testing.T) {
	t.Parallel()

	token := bytes.Repeat([]byte{0xAB}, 16)
	addrs := []string{"/ip4/127.0.0.1/tcp/4001/p2p/12D3KooWExamplePeerID1234567890"}
	expires := time.Now().UTC().Add(5 * time.Minute).Unix()

	uri, err := EncodePairingURI("session-abc-123", token, addrs, expires)
	if err != nil {
		t.Fatalf("EncodePairingURI: %v", err)
	}
	if !strings.HasPrefix(uri, "peerpolis://pair?v=1&d=") {
		t.Fatalf("unexpected pairing URI format: %q", uri)
	}

	parsed, gotToken, err := ParsePairingURI(uri)
	if err != nil {
		t.Fatalf("ParsePairingURI: %v", err)
	}
	if parsed.SessionID != "session-abc-123" || !bytes.Equal(gotToken, token) || parsed.ExpiresAt != expires || len(parsed.HostAddrs) != 1 {
		t.Fatalf("parsed URI mismatch: %+v", parsed)
	}

	qr, err := RenderASCIIQR(uri)
	if err != nil {
		t.Fatalf("RenderASCIIQR(%d bytes): %v", len(uri), err)
	}
	if !strings.Contains(qr, "█") || strings.Count(qr, "\n") < 10 {
		t.Fatalf("expected multi-line block QR output, got %q", qr)
	}

	// Invalid URIs must be rejected.
	if _, _, err := ParsePairingURI("peerpolis://other?v=1&d=abc"); err == nil {
		t.Fatal("expected unsupported URI host to fail")
	}
	if _, _, err := ParsePairingURI("peerpolis://pair?v=99&d=abc"); err == nil {
		t.Fatal("expected unsupported URI version to fail")
	}
}
