package reach

import (
	"bufio"
	"bytes"
	"testing"
	"time"

	ppcrypto "github.com/peerpolis/peerpolis/internal/crypto"
)

func TestM161ProtocolCanonicalTargetsOrdering(t *testing.T) {
	a := []wireTarget{
		{Kind: "public_bt_tcp", IP: "203.0.113.7", Port: 42000},
		{Kind: "libp2p_tcp", IP: "203.0.113.7", Port: 4001},
	}
	b := []wireTarget{
		{Kind: "libp2p_tcp", IP: "203.0.113.7", Port: 4001},
		{Kind: "public_bt_tcp", IP: "203.0.113.7", Port: 42000},
	}
	if canonicalTargets(a) != canonicalTargets(b) {
		t.Fatalf("canonical targets differ: %q vs %q", canonicalTargets(a), canonicalTargets(b))
	}
	if got, want := canonicalTargets(a), "libp2p_tcp|203.0.113.7|4001;public_bt_tcp|203.0.113.7|42000;"; got != want {
		t.Fatalf("canonical targets = %q, want %q", got, want)
	}
}

func TestM161ProtocolFrameRoundTrip(t *testing.T) {
	var buf bytes.Buffer
	hello := wireHello{Versions: []uint32{1}, DeviceCert: []byte("cert"), ClientNonce: []byte("nonce"), IssuedAtMS: 42}
	if err := writeFrame(&buf, wireTypeHello, hello); err != nil {
		t.Fatalf("writeFrame: %v", err)
	}
	typ, payload, err := readFrame(bufio.NewReader(&buf))
	if err != nil {
		t.Fatalf("readFrame: %v", err)
	}
	if typ != wireTypeHello {
		t.Fatalf("type = %q", typ)
	}
	decoded, err := decodePayload[wireHello](payload)
	if err != nil {
		t.Fatalf("decode: %v", err)
	}
	if string(decoded.DeviceCert) != "cert" || decoded.IssuedAtMS != 42 {
		t.Fatalf("decoded = %+v", decoded)
	}
}

func TestM161ProtocolSignaturePayloadBindsNoncesAndTargets(t *testing.T) {
	targets := []wireTarget{{Kind: "libp2p_tcp", IP: "203.0.113.7", Port: 4001}}
	base := requestSignaturePayload([]byte("client"), []byte("server"), targets)
	if bytes.Equal(base, requestSignaturePayload([]byte("client"), []byte("other"), targets)) {
		t.Fatal("request payload does not bind server nonce")
	}
	other := []wireTarget{{Kind: "libp2p_tcp", IP: "203.0.113.7", Port: 4002}}
	if bytes.Equal(base, requestSignaturePayload([]byte("client"), []byte("server"), other)) {
		t.Fatal("request payload does not bind targets")
	}
	results := []wireTargetResult{{Kind: "libp2p_tcp", IP: "203.0.113.7", Port: 4001, State: "open", LatencyMS: 10}}
	rb := resultSignaturePayload([]byte("client"), []byte("server"), "probe-peer", results)
	if bytes.Equal(rb, resultSignaturePayload([]byte("client"), []byte("server"), "other-peer", results)) {
		t.Fatal("result payload does not bind probe peer id")
	}
}

func TestM161ProtocolSignatureRoundTripAndTamper(t *testing.T) {
	id, err := ppcrypto.GenerateIdentity("reach-sign", time.Now().UTC(), 0)
	if err != nil {
		t.Fatalf("GenerateIdentity: %v", err)
	}
	targets := []wireTarget{{Kind: "libp2p_tcp", IP: "203.0.113.7", Port: 4001}}
	payload := requestSignaturePayload([]byte("client"), []byte("server"), targets)
	sig, err := id.SignDomain(signatureDomain, payload)
	if err != nil {
		t.Fatalf("SignDomain: %v", err)
	}
	if err := ppcrypto.VerifyDomainSignature(id.DeviceCertificate(), signatureDomain, payload, sig); err != nil {
		t.Fatalf("VerifyDomainSignature: %v", err)
	}
	tampered := requestSignaturePayload([]byte("client"), []byte("server"), []wireTarget{{Kind: "libp2p_tcp", IP: "203.0.113.7", Port: 4002}})
	if err := ppcrypto.VerifyDomainSignature(id.DeviceCertificate(), signatureDomain, tampered, sig); err == nil {
		t.Fatal("tampered request payload accepted")
	}
	// Cross-protocol reuse must fail because the domain is part of the signed bytes.
	if err := ppcrypto.VerifyDomainSignature(id.DeviceCertificate(), "peerpolis/debrid/1.0.0", payload, sig); err == nil {
		t.Fatal("signature accepted under a different protocol domain")
	}
}
