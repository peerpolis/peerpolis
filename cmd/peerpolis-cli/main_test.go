package main

import (
	"bytes"
	"context"
	"encoding/json"
	"io"
	"log/slog"
	"strings"
	"testing"
	"time"

	"github.com/peerpolis/peerpolis/pkg/node"
	pbv1 "github.com/peerpolis/peerpolis/pkg/protocol/v1"
)

func startCLITestNode(t *testing.T, name string) *node.Node {
	t.Helper()
	ctx := context.Background()
	n, err := node.New(ctx, node.Config{
		DataDir:                t.TempDir(),
		GRPCAddr:               "127.0.0.1:0",
		HTTPStreamAddr:         "127.0.0.1:0",
		P2PAddrs:               []string{"/ip4/127.0.0.1/tcp/0"},
		PrivateDirectAddr:      "127.0.0.1:0",
		PublicListenAddr:       "127.0.0.1:0",
		DeviceName:             name,
		Passphrase:             "cli-test-passphrase",
		DisableMDNS:            true,
		DisableDHT:             true,
		DisableNAT:             true,
		DisablePublicBTNetwork: true,
		Logger:                 slog.New(slog.NewTextHandler(io.Discard, nil)),
	})
	if err != nil {
		t.Fatalf("node.New(%s): %v", name, err)
	}
	if err := n.Start(ctx); err != nil {
		_ = n.Stop(ctx)
		t.Fatalf("node.Start(%s): %v", name, err)
	}
	t.Cleanup(func() {
		shutCtx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
		defer cancel()
		_ = n.Stop(shutCtx)
	})
	return n
}

func TestCLIMilestone7DeviceAndIdentityCommands(t *testing.T) {
	nodeA := startCLITestNode(t, "cli-host")
	nodeB := startCLITestNode(t, "cli-joiner")

	// 1. Export mnemonic from nodeA and verify 24 words.
	var out bytes.Buffer
	if err := run([]string{"--addr", nodeA.GRPCAddr(), "--json", "identity", "export-mnemonic"}, &out); err != nil {
		t.Fatalf("identity export-mnemonic: %v", err)
	}
	var exp pbv1.ExportMnemonicResponse
	if err := json.Unmarshal(out.Bytes(), &exp); err != nil {
		t.Fatalf("decode export-mnemonic JSON: %v", err)
	}
	if len(strings.Fields(exp.GetMnemonic())) != 24 || exp.GetUserId() != nodeA.UserID() {
		t.Fatalf("unexpected export-mnemonic output: %+v", &exp)
	}

	// 2. Pair nodeA -> nodeB via CLI commands.
	out.Reset()
	if err := run([]string{"--addr", nodeA.GRPCAddr(), "--json", "device", "pair", "--ttl", "2m", "--name", "cli-host"}, &out); err != nil {
		t.Fatalf("device pair: %v", err)
	}
	var pairSess pbv1.PairingSessionInfo
	if err := json.Unmarshal(out.Bytes(), &pairSess); err != nil {
		t.Fatalf("decode device pair JSON: %v", err)
	}
	if pairSess.GetPairingUri() == "" || pairSess.GetSessionId() == "" {
		t.Fatalf("missing pairing URI or session ID: %+v", &pairSess)
	}

	out.Reset()
	if err := run([]string{"--addr", nodeB.GRPCAddr(), "--json", "device", "join", pairSess.GetPairingUri(), "--name", "cli-phone"}, &out); err != nil {
		t.Fatalf("device join: %v", err)
	}
	var joinSess pbv1.PairingSessionInfo
	if err := json.Unmarshal(out.Bytes(), &joinSess); err != nil {
		t.Fatalf("decode device join JSON: %v", err)
	}
	if joinSess.GetSasNumeric() == "" {
		t.Fatalf("expected non-empty SAS from device join: %+v", &joinSess)
	}

	out.Reset()
	if err := run([]string{"--addr", nodeA.GRPCAddr(), "--json", "device", "confirm", "--session", pairSess.GetSessionId(), "--sas", joinSess.GetSasNumeric()}, &out); err != nil {
		t.Fatalf("device confirm: %v", err)
	}

	// 3. List devices on nodeA and revoke nodeB.
	out.Reset()
	if err := run([]string{"--addr", nodeA.GRPCAddr(), "device", "list"}, &out); err != nil {
		t.Fatalf("device list: %v", err)
	}
	if !strings.Contains(out.String(), nodeB.DeviceID()) {
		t.Fatalf("expected device list to contain %s, got:\n%s", nodeB.DeviceID(), out.String())
	}

	out.Reset()
	if err := run([]string{"--addr", nodeA.GRPCAddr(), "device", "revoke", "--device", nodeB.DeviceID(), "--reason", "cli-test"}, &out); err != nil {
		t.Fatalf("device revoke: %v", err)
	}
	if !strings.Contains(out.String(), "revoked device="+nodeB.DeviceID()) {
		t.Fatalf("unexpected device revoke output: %s", out.String())
	}

	// 4. Recover mnemonic on a fresh third node via CLI.
	nodeC := startCLITestNode(t, "cli-recover")
	out.Reset()
	if err := run([]string{"--addr", nodeC.GRPCAddr(), "identity", "recover", "--mnemonic", exp.GetMnemonic(), "--device-name", "cli-restored"}, &out); err != nil {
		t.Fatalf("identity recover: %v", err)
	}
	if !strings.Contains(out.String(), "recovered user_id="+nodeA.UserID()) {
		t.Fatalf("unexpected identity recover output: %s", out.String())
	}
}
