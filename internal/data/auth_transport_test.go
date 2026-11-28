package data

import (
	"bytes"
	"context"
	"crypto/rand"
	"errors"
	"io"
	"net"
	"testing"
	"time"

	"github.com/peerpolis/peerpolis/internal/control"
	ppcrypto "github.com/peerpolis/peerpolis/internal/crypto"
)

func TestAuthTransportPreambleValidationTCP(t *testing.T) {
	t.Parallel()

	groupSecret, err := ppcrypto.GenerateGroupSecret()
	if err != nil {
		t.Fatalf("GenerateGroupSecret: %v", err)
	}
	wrongSecret, err := ppcrypto.GenerateGroupSecret()
	if err != nil {
		t.Fatalf("GenerateGroupSecret wrong: %v", err)
	}

	infoHashV2 := make([]byte, 32)
	_, _ = rand.Read(infoHashV2)

	validToken := ppcrypto.DeriveSwarmAuthToken(groupSecret, infoHashV2)
	wrongGroupToken := ppcrypto.DeriveSwarmAuthToken(wrongSecret, infoHashV2)

	serverTransport, err := NewAuthTransport(nil, AuthTransportConfig{
		DirectListenAddr: "127.0.0.1:0",
	})
	if err != nil {
		t.Fatalf("NewAuthTransport: %v", err)
	}
	defer func() { _ = serverTransport.Close() }()

	if err := serverTransport.RegisterSwarm("group-1", infoHashV2, validToken); err != nil {
		t.Fatalf("RegisterSwarm: %v", err)
	}

	// 1. Valid SwarmAuthToken succeeds and passes post-handshake BT payload cleanly.
	t.Run("valid token accepted", func(t *testing.T) {
		rawConn, err := net.DialTimeout("tcp", serverTransport.DirectAddr(), 2*time.Second)
		if err != nil {
			t.Fatalf("dial direct: %v", err)
		}
		defer func() { _ = rawConn.Close() }()

		if err := performClientAuthHandshake(rawConn, infoHashV2, validToken); err != nil {
			t.Fatalf("performClientAuthHandshake failed: %v", err)
		}

		acceptedCh := make(chan net.Conn, 1)
		go func() {
			c, aerr := serverTransport.Accept()
			if aerr == nil {
				acceptedCh <- c
			}
		}()

		var serverConn net.Conn
		select {
		case serverConn = <-acceptedCh:
			defer func() { _ = serverConn.Close() }()
		case <-time.After(2 * time.Second):
			t.Fatalf("timed out waiting for server Accept()")
		}

		payload := []byte("\x13BitTorrent protocol-test-payload")
		if _, err := rawConn.Write(payload); err != nil {
			t.Fatalf("write payload: %v", err)
		}
		got := make([]byte, len(payload))
		if _, err := io.ReadFull(serverConn, got); err != nil {
			t.Fatalf("read payload: %v", err)
		}
		if !bytes.Equal(got, payload) {
			t.Fatalf("payload mismatch: got %q, want %q", got, payload)
		}
	})

	// 2. Wrong-group token is rejected immediately with 0 BT bytes returned.
	t.Run("wrong group token rejected", func(t *testing.T) {
		rawConn, err := net.DialTimeout("tcp", serverTransport.DirectAddr(), 2*time.Second)
		if err != nil {
			t.Fatalf("dial direct: %v", err)
		}
		defer func() { _ = rawConn.Close() }()

		err = performClientAuthHandshake(rawConn, infoHashV2, wrongGroupToken)
		if !errors.Is(err, ErrAuthRejected) {
			t.Fatalf("expected ErrAuthRejected for wrong-group token, got %v", err)
		}
	})

	// 3. Tampered token byte is rejected immediately.
	t.Run("tampered token rejected", func(t *testing.T) {
		tampered := append([]byte(nil), validToken...)
		tampered[0] ^= 0xFF

		rawConn, err := net.DialTimeout("tcp", serverTransport.DirectAddr(), 2*time.Second)
		if err != nil {
			t.Fatalf("dial direct: %v", err)
		}
		defer func() { _ = rawConn.Close() }()

		err = performClientAuthHandshake(rawConn, infoHashV2, tampered)
		if !errors.Is(err, ErrAuthRejected) {
			t.Fatalf("expected ErrAuthRejected for tampered token, got %v", err)
		}
	})

	// 4. Raw standard BitTorrent handshake (unauthorized plain client) is dropped with 0 bytes returned.
	t.Run("raw bittorrent handshake rejected", func(t *testing.T) {
		rawConn, err := net.DialTimeout("tcp", serverTransport.DirectAddr(), 2*time.Second)
		if err != nil {
			t.Fatalf("dial direct: %v", err)
		}
		defer func() { _ = rawConn.Close() }()
		_ = rawConn.SetDeadline(time.Now().Add(2 * time.Second))

		btHandshake := make([]byte, 68)
		btHandshake[0] = 19
		copy(btHandshake[1:20], "BitTorrent protocol")
		copy(btHandshake[28:48], infoHashV2[:20])
		if _, err := rawConn.Write(btHandshake); err != nil {
			t.Fatalf("write raw bt handshake: %v", err)
		}

		respBuf := make([]byte, 68)
		n, rerr := rawConn.Read(respBuf)
		if n != 0 || rerr == nil {
			t.Fatalf("expected immediate close with 0 bytes on raw BT handshake, got n=%d err=%v", n, rerr)
		}
	})
}

func TestAuthTransportLibp2pStreamBridge(t *testing.T) {
	t.Parallel()
	ctx := context.Background()

	idA, err := ppcrypto.GenerateIdentity("bt-stream-a", time.Now(), 0)
	if err != nil {
		t.Fatalf("GenerateIdentity A: %v", err)
	}
	idB, err := ppcrypto.GenerateIdentity("bt-stream-b", time.Now(), 0)
	if err != nil {
		t.Fatalf("GenerateIdentity B: %v", err)
	}

	hostA, err := control.NewHost(ctx, idA, control.HostConfig{
		ListenAddrs: []string{"/ip4/127.0.0.1/tcp/0"},
	})
	if err != nil {
		t.Fatalf("NewHost A: %v", err)
	}
	defer func() { _ = hostA.Close() }()

	hostB, err := control.NewHost(ctx, idB, control.HostConfig{
		ListenAddrs: []string{"/ip4/127.0.0.1/tcp/0"},
	})
	if err != nil {
		t.Fatalf("NewHost B: %v", err)
	}
	defer func() { _ = hostB.Close() }()

	if _, err := hostB.ConnectMultiaddr(ctx, hostA.FullAddrs()[0]); err != nil {
		t.Fatalf("connect B -> A: %v", err)
	}

	authA, err := NewAuthTransport(hostA.Raw(), AuthTransportConfig{})
	if err != nil {
		t.Fatalf("NewAuthTransport A: %v", err)
	}
	defer func() { _ = authA.Close() }()

	authB, err := NewAuthTransport(hostB.Raw(), AuthTransportConfig{})
	if err != nil {
		t.Fatalf("NewAuthTransport B: %v", err)
	}
	defer func() { _ = authB.Close() }()

	groupSecret, _ := ppcrypto.GenerateGroupSecret()
	infoHashV2 := make([]byte, 32)
	_, _ = rand.Read(infoHashV2)
	token := ppcrypto.DeriveSwarmAuthToken(groupSecret, infoHashV2)

	if err := authA.RegisterSwarm("group-stream", infoHashV2, token); err != nil {
		t.Fatalf("RegisterSwarm A: %v", err)
	}

	vaddr, err := authB.RegisterPeerRoute("group-stream", infoHashV2, token, PeerEndpoint{
		Libp2pPeerID: hostA.PeerID().String(),
	})
	if err != nil {
		t.Fatalf("RegisterPeerRoute B: %v", err)
	}

	dialConn, err := authB.Dial(ctx, vaddr.String())
	if err != nil {
		t.Fatalf("authB.Dial over /peerpolis/bt/1.0.0: %v", err)
	}
	defer func() { _ = dialConn.Close() }()

	acceptConn, err := authA.Accept()
	if err != nil {
		t.Fatalf("authA.Accept: %v", err)
	}
	defer func() { _ = acceptConn.Close() }()

	want := []byte("authenticated-bep52-stream-ok")
	if _, err := dialConn.Write(want); err != nil {
		t.Fatalf("write over streamConn: %v", err)
	}
	got := make([]byte, len(want))
	if _, err := io.ReadFull(acceptConn, got); err != nil {
		t.Fatalf("read over streamConn: %v", err)
	}
	if !bytes.Equal(got, want) {
		t.Fatalf("stream payload mismatch: got %q, want %q", got, want)
	}
}
