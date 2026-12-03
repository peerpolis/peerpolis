package main

import (
	"bytes"
	"context"
	"encoding/json"
	"io"
	"log/slog"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/peerpolis/peerpolis/internal/config"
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

func TestCLIMilestone8DiagGCAuditBandwidth(t *testing.T) {
	n := startCLITestNode(t, "cli-m8")

	// 1. bandwidth get (default unlimited)
	var out bytes.Buffer
	if err := run([]string{"--addr", n.GRPCAddr(), "--json", "bandwidth", "get"}, &out); err != nil {
		t.Fatalf("bandwidth get: %v", err)
	}
	var pol pbv1.BandwidthPolicy
	if err := json.Unmarshal(out.Bytes(), &pol); err != nil {
		t.Fatalf("decode bandwidth get JSON: %v", err)
	}
	if pol.GetUploadBps() != 0 || pol.GetDownloadBps() != 0 {
		t.Fatalf("expected default unlimited bandwidth policy, got %+v", &pol)
	}

	// 2. bandwidth set below reciprocity floor fails cleanly
	out.Reset()
	if err := run([]string{"--addr", n.GRPCAddr(), "bandwidth", "set", "--upload-bps", "1024"}, &out); err == nil {
		t.Fatal("expected error for below-floor upload cap via CLI")
	}

	// 3. bandwidth set valid global caps + schedule JSON
	out.Reset()
	schedJSON := `[{"days_of_week":[1,2,3,4,5],"start_minute":540,"end_minute":1020,"use_utc":true,"upload_bps":65536,"download_bps":131072,"label":"workday"}]`
	if err := run([]string{
		"--addr", n.GRPCAddr(),
		"bandwidth", "set",
		"--upload-bps", "131072",
		"--download-bps", "262144",
		"--schedule", schedJSON,
	}, &out); err != nil {
		t.Fatalf("bandwidth set: %v", err)
	}
	if !strings.Contains(out.String(), "global_upload_bps=131072") || !strings.Contains(out.String(), "workday") {
		t.Fatalf("unexpected bandwidth set output:\n%s", out.String())
	}

	// 4. gc run --dry-run and live gc run
	out.Reset()
	if err := run([]string{"--addr", n.GRPCAddr(), "gc", "run", "--dry-run"}, &out); err != nil {
		t.Fatalf("gc run --dry-run: %v", err)
	}
	if !strings.Contains(out.String(), "dry_run=true") {
		t.Fatalf("unexpected gc dry-run output: %s", out.String())
	}

	out.Reset()
	if err := run([]string{"--addr", n.GRPCAddr(), "--json", "gc", "run"}, &out); err != nil {
		t.Fatalf("gc run: %v", err)
	}
	var gcResp pbv1.RunStorageGCResponse
	if err := json.Unmarshal(out.Bytes(), &gcResp); err != nil {
		t.Fatalf("decode gc run JSON: %v", err)
	}
	if gcResp.GetCompletedAt() <= 0 {
		t.Fatalf("expected CompletedAt > 0 from gc run, got %+v", &gcResp)
	}

	// 5. audit run
	out.Reset()
	if err := run([]string{"--addr", n.GRPCAddr(), "audit", "run", "--no-repair"}, &out); err != nil {
		t.Fatalf("audit run: %v", err)
	}
	if !strings.Contains(out.String(), "corrupted_chunks=0") {
		t.Fatalf("unexpected audit run output: %s", out.String())
	}

	// 6. diag (both text and JSON)
	out.Reset()
	if err := run([]string{"--addr", n.GRPCAddr(), "diag"}, &out); err != nil {
		t.Fatalf("diag text: %v", err)
	}
	if !strings.Contains(out.String(), "nat_reachability=") || !strings.Contains(out.String(), "global_upload_bps=131072") {
		t.Fatalf("unexpected diag text output:\n%s", out.String())
	}

	out.Reset()
	if err := run([]string{"--addr", n.GRPCAddr(), "--json", "diag"}, &out); err != nil {
		t.Fatalf("diag json: %v", err)
	}
	var diagResp pbv1.GetDiagnosticsResponse
	if err := json.Unmarshal(out.Bytes(), &diagResp); err != nil {
		t.Fatalf("decode diag JSON: %v", err)
	}
	if diagResp.GetLastGcAt() <= 0 || diagResp.GetLastAuditAt() <= 0 {
		t.Fatalf("expected LastGcAt and LastAuditAt > 0 in diag JSON: %+v", &diagResp)
	}
}

func TestCLIMilestone9SessionAndStremio(t *testing.T) {
	// Node with Stremio disabled by default.
	nDisabled := startCLITestNode(t, "cli-m9-disabled")

	var out bytes.Buffer
	if err := run([]string{"--addr", nDisabled.GRPCAddr(), "stremio", "url"}, &out); err != nil {
		t.Fatalf("stremio url (disabled): %v", err)
	}
	if !strings.Contains(out.String(), "stremio_bridge=disabled") {
		t.Fatalf("expected disabled stremio message, got: %s", out.String())
	}

	// Node with Stremio enabled.
	ctx := context.Background()
	nEnabled, err := node.New(ctx, node.Config{
		DataDir:                t.TempDir(),
		GRPCAddr:               "127.0.0.1:0",
		HTTPStreamAddr:         "127.0.0.1:0",
		P2PAddrs:               []string{"/ip4/127.0.0.1/tcp/0"},
		PrivateDirectAddr:      "127.0.0.1:0",
		PublicListenAddr:       "127.0.0.1:0",
		DeviceName:             "cli-m9-enabled",
		Passphrase:             "cli-test-passphrase",
		DisableMDNS:            true,
		DisableDHT:             true,
		DisableNAT:             true,
		DisablePublicBTNetwork: true,
		EnableStremioBridge:    true,
		StremioToken:           "cli-test-stremio-token-123456",
		Logger:                 slog.New(slog.NewTextHandler(io.Discard, nil)),
	})
	if err != nil {
		t.Fatalf("node.New enabled: %v", err)
	}
	if err := nEnabled.Start(ctx); err != nil {
		_ = nEnabled.Stop(ctx)
		t.Fatalf("node.Start enabled: %v", err)
	}
	t.Cleanup(func() {
		shutCtx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
		defer cancel()
		_ = nEnabled.Stop(shutCtx)
	})

	out.Reset()
	if err := run([]string{"--addr", nEnabled.GRPCAddr(), "stremio", "url"}, &out); err != nil {
		t.Fatalf("stremio url (enabled): %v", err)
	}
	if !strings.Contains(out.String(), "/stremio/cli-test-stremio-token-123456/manifest.json") {
		t.Fatalf("unexpected stremio manifest URL: %s", out.String())
	}

	// Create a group, join session, send commands, inspect status, and leave via CLI.
	out.Reset()
	if err := run([]string{"--addr", nEnabled.GRPCAddr(), "--json", "group", "create", "--name", "cli-party"}, &out); err != nil {
		t.Fatalf("group create: %v", err)
	}
	var grp pbv1.GroupSummary
	if err := json.Unmarshal(out.Bytes(), &grp); err != nil {
		t.Fatalf("unmarshal group summary: %v", err)
	}
	gid := grp.GetGroupId()

	out.Reset()
	if err := run([]string{"--addr", nEnabled.GRPCAddr(), "session", "join", "--group", gid, "--name", "DJ"}, &out); err != nil {
		t.Fatalf("session join: %v", err)
	}
	if !strings.Contains(out.String(), "group="+gid) {
		t.Fatalf("unexpected session join output: %s", out.String())
	}

	out.Reset()
	if err := run([]string{"--addr", nEnabled.GRPCAddr(), "session", "cmd", "--group", gid, "--type", "set-track", "--title", "Blue in Green", "--artist", "Miles Davis", "--duration-ms", "327000"}, &out); err != nil {
		t.Fatalf("session cmd set-track: %v", err)
	}
	if !strings.Contains(out.String(), `track="Blue in Green"`) {
		t.Fatalf("unexpected set-track output: %s", out.String())
	}

	out.Reset()
	if err := run([]string{"--addr", nEnabled.GRPCAddr(), "session", "cmd", "--group", gid, "--type", "play"}, &out); err != nil {
		t.Fatalf("session cmd play: %v", err)
	}
	if !strings.Contains(out.String(), "playing=true") {
		t.Fatalf("unexpected play output: %s", out.String())
	}

	out.Reset()
	if err := run([]string{"--addr", nEnabled.GRPCAddr(), "--json", "session", "status", "--group", gid}, &out); err != nil {
		t.Fatalf("session status: %v", err)
	}
	var sessResp pbv1.GetGroupSessionResponse
	if err := json.Unmarshal(out.Bytes(), &sessResp); err != nil {
		t.Fatalf("unmarshal session status JSON: %v", err)
	}
	if !sessResp.GetActive() || !sessResp.GetState().GetIsPlaying() || sessResp.GetState().GetVersion() != 2 {
		t.Fatalf("unexpected session status JSON: %+v", &sessResp)
	}

	out.Reset()
	if err := run([]string{"--addr", nEnabled.GRPCAddr(), "session", "leave", "--group", gid}, &out); err != nil {
		t.Fatalf("session leave: %v", err)
	}
	if !strings.Contains(out.String(), "left=true") {
		t.Fatalf("unexpected session leave output: %s", out.String())
	}
}

func TestCLIMilestone11TransfersCommands(t *testing.T) {
	n := startCLITestNode(t, "cli-m11")

	var out bytes.Buffer
	if err := run([]string{"--addr", n.GRPCAddr(), "transfers", "list"}, &out); err != nil {
		t.Fatalf("transfers list: %v", err)
	}
	if !strings.Contains(out.String(), "no active transfers") {
		t.Fatalf("unexpected transfers list output: %s", out.String())
	}

	out.Reset()
	if err := run([]string{"--addr", n.GRPCAddr(), "--json", "transfers", "list", "--kind", "debrid"}, &out); err != nil {
		t.Fatalf("transfers list --json: %v", err)
	}
	if strings.TrimSpace(out.String()) != "[]" {
		t.Fatalf("expected empty JSON transfer list, got: %s", out.String())
	}

	if err := run([]string{"--addr", n.GRPCAddr(), "transfers"}, &out); err == nil {
		t.Fatal("expected usage error for missing transfers subcommand")
	}
	if err := run([]string{"--addr", n.GRPCAddr(), "transfers", "bogus"}, &out); err == nil {
		t.Fatal("expected error for unknown transfers subcommand")
	}
	if err := run([]string{"--addr", n.GRPCAddr(), "transfers", "list", "--kind", "bogus"}, &out); err == nil {
		t.Fatal("expected error for unknown --kind filter")
	}
}

func TestCLIStorageResetOffline(t *testing.T) {
	dataDir := t.TempDir()
	paths, err := config.ResolvePaths(dataDir)
	if err != nil {
		t.Fatalf("ResolvePaths: %v", err)
	}
	// Seed a broken override that would make the daemon refuse to start.
	if err := os.MkdirAll(filepath.Dir(paths.ConfigPath), 0o750); err != nil {
		t.Fatalf("mkdir config dir: %v", err)
	}
	if err := os.WriteFile(paths.ConfigPath, []byte("[storage]\npool_dir = \"/nonexistent/peerpolis-pool\"\n"), 0o600); err != nil {
		t.Fatalf("write config: %v", err)
	}

	var out bytes.Buffer
	if err := run([]string{"storage", "reset", "--config", paths.ConfigPath}, &out); err != nil {
		t.Fatalf("storage reset: %v", err)
	}
	overrides, err := config.ReadStoragePathsFile(paths.ConfigPath)
	if err != nil {
		t.Fatalf("ReadStoragePathsFile: %v", err)
	}
	if overrides.GroupPoolDir != "" || overrides.StreamCacheDir != "" {
		t.Fatalf("reset should clear overrides, got %+v", overrides)
	}
	if !strings.Contains(out.String(), "pool_dir=") {
		t.Fatalf("unexpected output: %s", out.String())
	}
}
