package crypto

import (
	"testing"
	"time"
)

func TestSignDomainRoundTripAndTamperRejection(t *testing.T) {
	id, err := GenerateIdentity("signer", time.Now().UTC(), 0)
	if err != nil {
		t.Fatalf("GenerateIdentity: %v", err)
	}
	payload := []byte("source-ad-payload")
	sig, err := id.SignDomain("peerpolis/source-ad/v1", payload)
	if err != nil {
		t.Fatalf("SignDomain: %v", err)
	}
	if err := VerifyDomainSignature(id.DeviceCertificate(), "peerpolis/source-ad/v1", payload, sig); err != nil {
		t.Fatalf("verify: %v", err)
	}
	if err := VerifyDomainSignature(id.DeviceCertificate(), "other/domain", payload, sig); err == nil {
		t.Fatal("cross-domain replay accepted")
	}
	if err := VerifyDomainSignature(id.DeviceCertificate(), "peerpolis/source-ad/v1", []byte("tampered"), sig); err == nil {
		t.Fatal("tampered payload accepted")
	}
}
