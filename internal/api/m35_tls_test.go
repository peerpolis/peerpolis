package api

import (
	"context"
	"crypto/ecdsa"
	"crypto/elliptic"
	"crypto/rand"
	"crypto/tls"
	"crypto/x509"
	"crypto/x509/pkix"
	"encoding/pem"
	"math/big"
	"net"
	"net/http"
	"os"
	"path/filepath"
	"testing"
	"time"
)

func m35WriteSelfSignedCert(t *testing.T) (certPath, keyPath string) {
	t.Helper()
	dir := t.TempDir()
	priv, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	if err != nil {
		t.Fatalf("generate key: %v", err)
	}
	template := x509.Certificate{
		SerialNumber:          big.NewInt(1),
		Subject:               pkix.Name{CommonName: "peerpolis-remote-test"},
		NotBefore:             time.Now().Add(-time.Hour),
		NotAfter:              time.Now().Add(time.Hour),
		KeyUsage:              x509.KeyUsageDigitalSignature | x509.KeyUsageCertSign,
		ExtKeyUsage:           []x509.ExtKeyUsage{x509.ExtKeyUsageServerAuth},
		BasicConstraintsValid: true,
		IsCA:                  true,
		DNSNames:              []string{"localhost"},
		IPAddresses:           []net.IP{net.ParseIP("127.0.0.1")},
	}
	der, err := x509.CreateCertificate(rand.Reader, &template, &template, &priv.PublicKey, priv)
	if err != nil {
		t.Fatalf("create certificate: %v", err)
	}
	keyDER, err := x509.MarshalECPrivateKey(priv)
	if err != nil {
		t.Fatalf("marshal key: %v", err)
	}
	certPath = filepath.Join(dir, "cert.pem")
	keyPath = filepath.Join(dir, "key.pem")
	if err := os.WriteFile(certPath, pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: der}), 0o600); err != nil {
		t.Fatalf("write cert: %v", err)
	}
	if err := os.WriteFile(keyPath, pem.EncodeToMemory(&pem.Block{Type: "EC PRIVATE KEY", Bytes: keyDER}), 0o600); err != nil {
		t.Fatalf("write key: %v", err)
	}
	return certPath, keyPath
}

func TestM35TLSListener(t *testing.T) {
	certPath, keyPath := m35WriteSelfSignedCert(t)

	// A lone certificate or key is refused at construction.
	if _, err := NewRemoteServer(RemoteServerOptions{
		Bind: "127.0.0.1:0", TLSCert: certPath,
		Daemon: newM35FakeDaemon(), Library: newM35FakeLibrary(t), Tokens: m35MustTokens(t),
	}); err == nil {
		t.Fatalf("certificate without key must be rejected")
	}

	tokens := m35MustTokens(t)
	srv, err := NewRemoteServer(RemoteServerOptions{
		Bind: "127.0.0.1:0", TLSCert: certPath, TLSKey: keyPath,
		Daemon: newM35FakeDaemon(), Library: newM35FakeLibrary(t), Tokens: tokens,
	})
	if err != nil {
		t.Fatalf("NewRemoteServer TLS: %v", err)
	}
	runCtx, cancel := context.WithCancel(context.Background())
	done := make(chan struct{})
	go func() {
		_ = srv.Serve(runCtx)
		close(done)
	}()
	t.Cleanup(func() {
		cancel()
		select {
		case <-done:
		case <-time.After(3 * time.Second):
		}
	})
	if !srv.Status().TLSEnabled {
		t.Fatalf("status does not report TLS")
	}

	client := &http.Client{
		Timeout:   3 * time.Second,
		Transport: &http.Transport{TLSClientConfig: &tls.Config{InsecureSkipVerify: true}}, //nolint:gosec // self-signed test certificate
	}
	deadline := time.Now().Add(3 * time.Second)
	var resp *http.Response
	for {
		resp, err = client.Get("https://" + srv.Addr() + "/")
		if err == nil {
			break
		}
		if time.Now().After(deadline) {
			t.Fatalf("TLS console did not become ready: %v", err)
		}
		time.Sleep(10 * time.Millisecond)
	}
	defer func() { _ = resp.Body.Close() }()
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("TLS GET / status = %d", resp.StatusCode)
	}
	if resp.TLS == nil {
		t.Fatalf("connection is not TLS")
	}
}

func m35MustTokens(t *testing.T) *RemoteTokenService {
	t.Helper()
	svc, _, _ := m35NewTokenService(t)
	if _, err := svc.Create(context.Background(), "phone", 0, ""); err != nil {
		t.Fatalf("create token: %v", err)
	}
	return svc
}
