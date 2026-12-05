package crypto

import (
	"crypto/ed25519"
	"errors"

	pbv1 "github.com/peerpolis/peerpolis/pkg/protocol/v1"
)

// SignDomain signs a domain-separated payload with this identity's device
// signing key (the delegated device key when present, otherwise the node key).
// The domain is mixed into the signed bytes so signatures cannot be replayed
// across protocols.
func (id *Identity) SignDomain(domain string, payload []byte) ([]byte, error) {
	if id == nil {
		return nil, errors.New("sign domain: nil identity")
	}
	if domain == "" {
		return nil, errors.New("sign domain: empty domain")
	}
	id.mu.RLock()
	key := id.devicePriv
	if len(key) != ed25519.PrivateKeySize {
		key = id.nodePriv
	}
	key = append(ed25519.PrivateKey(nil), key...)
	id.mu.RUnlock()
	if len(key) != ed25519.PrivateKeySize {
		return nil, errors.New("sign domain: no signing key")
	}
	return ed25519.Sign(key, domainSeparated(domain, payload)), nil
}

// VerifyDomainSignature verifies sig over a domain-separated payload using the
// effective device public key of cert.
func VerifyDomainSignature(cert *pbv1.DeviceCertificate, domain string, payload, sig []byte) error {
	if cert == nil {
		return errors.New("verify domain signature: missing certificate")
	}
	if domain == "" || len(sig) != ed25519.SignatureSize {
		return errors.New("verify domain signature: invalid signature")
	}
	pub := EffectiveDevicePubKey(cert)
	if len(pub) != ed25519.PublicKeySize {
		return errors.New("verify domain signature: invalid public key")
	}
	if !ed25519.Verify(pub, domainSeparated(domain, payload), sig) {
		return errors.New("verify domain signature: signature mismatch")
	}
	return nil
}

func domainSeparated(domain string, payload []byte) []byte {
	out := make([]byte, 0, len(domain)+1+len(payload))
	out = append(out, domain...)
	out = append(out, 0)
	out = append(out, payload...)
	return out
}

// SigningKeyID returns the effective device public key (informational).
func SigningKeyID(cert *pbv1.DeviceCertificate) []byte {
	if cert == nil {
		return nil
	}
	return append([]byte(nil), EffectiveDevicePubKey(cert)...)
}
