package node

import (
	"context"
	"crypto/md5" //nolint:gosec // Subsonic token auth is defined as md5(password+salt).
	"crypto/sha256"
	"encoding/hex"
	"fmt"
	"io"
	"log/slog"
	"net/http"
	"net/url"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/peerpolis/peerpolis/internal/api"
	"github.com/peerpolis/peerpolis/internal/library"
	pbv1 "github.com/peerpolis/peerpolis/pkg/protocol/v1"
	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"
)

// TestM34MediaServerEndToEnd proves the M34 wiring: config -> library -> media
// server -> real HTTP Subsonic + media Range playback through an embedded node.
func TestM34MediaServerEndToEnd(t *testing.T) {
	dataDir := t.TempDir()
	libDir := t.TempDir() // must start empty so the library root can be claimed
	username := "peerpolis"
	password := "e2e-media-password"

	key, err := api.GenerateMediaServerKey()
	if err != nil {
		t.Fatalf("GenerateMediaServerKey: %v", err)
	}
	keyPath := filepath.Join(dataDir, api.DefaultMediaServerKeyFileName)
	if err := api.WriteMediaServerKey(keyPath, key); err != nil {
		t.Fatalf("WriteMediaServerKey: %v", err)
	}
	sealed, err := api.SealMediaServerPassword(password, username, key)
	if err != nil {
		t.Fatalf("SealMediaServerPassword: %v", err)
	}
	configPath := filepath.Join(dataDir, "config.toml")
	configText := fmt.Sprintf(`[storage]
library_dir = %q

[mediaserver]
enabled = true
bind = "127.0.0.1:0"
allow_lan = false
dlna = false
subsonic = true
username = %q
password_sealed = %q
key_file = %q
`, libDir, username, sealed, keyPath)
	if err := os.WriteFile(configPath, []byte(configText), 0o600); err != nil {
		t.Fatalf("write config: %v", err)
	}

	ctx := context.Background()
	n, err := New(ctx, Config{
		DataDir:                dataDir,
		GRPCAddr:               "127.0.0.1:0",
		HTTPStreamAddr:         "127.0.0.1:0",
		P2PAddrs:               []string{"/ip4/127.0.0.1/tcp/0"},
		PrivateDirectAddr:      "127.0.0.1:0",
		PublicListenAddr:       "127.0.0.1:0",
		DeviceName:             "m34-e2e",
		Passphrase:             "m34-e2e-hermetic-passphrase",
		DisableMDNS:            true,
		DisableDHT:             true,
		DisableNAT:             true,
		DisablePublicBTNetwork: true,
		Logger:                 slog.New(slog.NewTextHandler(io.Discard, nil)),
	})
	if err != nil {
		t.Fatalf("node.New: %v", err)
	}
	if err := n.Start(ctx); err != nil {
		_ = n.Stop(ctx)
		t.Fatalf("node.Start: %v", err)
	}
	t.Cleanup(func() {
		shutCtx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
		defer cancel()
		_ = n.Stop(shutCtx)
	})

	status, ok := n.MediaServerStatus()
	if !ok || !status.Enabled {
		t.Fatalf("media server is not running: %+v", status)
	}
	if !status.SubsonicEnabled || status.DLNAEnabled {
		t.Fatalf("unexpected face flags: %+v", status)
	}
	if !status.CredentialConfigured || status.Username != username {
		t.Fatalf("credential status=%+v", status)
	}
	baseURL := n.MediaServerURL()
	if !strings.HasPrefix(baseURL, "http://127.0.0.1:") {
		t.Fatalf("MediaServerURL=%q", baseURL)
	}

	// Index one real file through the daemon's own gRPC surface.
	trackBytes := make([]byte, 4096)
	for i := range trackBytes {
		trackBytes[i] = byte((i*17 + 3) & 0xFF)
	}
	trackPath := filepath.Join(libDir, "Miles Davis", "Kind of Blue", "01 So What.flac")
	if err := os.MkdirAll(filepath.Dir(trackPath), 0o750); err != nil {
		t.Fatalf("mkdir: %v", err)
	}
	if err := os.WriteFile(trackPath, trackBytes, 0o600); err != nil {
		t.Fatalf("write track: %v", err)
	}

	conn, err := grpc.NewClient("passthrough:///"+n.GRPCAddr(), grpc.WithTransportCredentials(insecure.NewCredentials()))
	if err != nil {
		t.Fatalf("grpc.NewClient: %v", err)
	}
	defer func() { _ = conn.Close() }()
	client := pbv1.NewDaemonServiceClient(conn)

	scanResp, err := client.ScanLibraryRoot(ctx, &pbv1.ScanLibraryRootRequest{})
	if err != nil {
		t.Fatalf("ScanLibraryRoot: %v", err)
	}
	if scanResp.GetScanned() == 0 {
		t.Fatalf("scan indexed no files: %+v", scanResp)
	}

	info, err := client.GetMediaServerInfo(ctx, &pbv1.GetMediaServerInfoRequest{})
	if err != nil {
		t.Fatalf("GetMediaServerInfo: %v", err)
	}
	if !info.GetStatus().GetEnabled() || info.GetStatus().GetBind() == "" {
		t.Fatalf("GetMediaServerInfo status=%+v", info.GetStatus())
	}

	// Subsonic browse over real HTTP with token auth.
	sum := sha256.Sum256(trackBytes)
	contentID := "sha256:" + hex.EncodeToString(sum[:])
	trackID := library.TrackObjectID(contentID)
	salt := "e2esalt"
	query := url.Values{
		"u": {username},
		"v": {"1.16.1"},
		"c": {"m34-e2e"},
		"s": {salt},
		"t": {fmt.Sprintf("%x", md5.Sum([]byte(password+salt)))},
	}
	resp, err := http.Get(baseURL + "/rest/getArtists.view?" + query.Encode())
	if err != nil {
		t.Fatalf("getArtists: %v", err)
	}
	body, _ := io.ReadAll(resp.Body)
	_ = resp.Body.Close()
	if resp.StatusCode != http.StatusOK || !strings.Contains(string(body), "Miles Davis") {
		t.Fatalf("getArtists status=%d body=%s", resp.StatusCode, body)
	}

	// Range playback of the indexed file, straight from disk.
	req, _ := http.NewRequest(http.MethodGet, baseURL+"/media/"+trackID, nil)
	req.Header.Set("Range", "bytes=100-199")
	mediaResp, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Fatalf("media range request: %v", err)
	}
	rangeBody, _ := io.ReadAll(mediaResp.Body)
	_ = mediaResp.Body.Close()
	if mediaResp.StatusCode != http.StatusPartialContent {
		t.Fatalf("media range status=%d", mediaResp.StatusCode)
	}
	if string(rangeBody) != string(trackBytes[100:200]) {
		t.Fatalf("media range bytes mismatch")
	}

	// DLNA is disabled in this configuration, so its routes are absent.
	descResp, err := http.Get(baseURL + "/dlna/desc.xml")
	if err != nil {
		t.Fatalf("desc request: %v", err)
	}
	_ = descResp.Body.Close()
	if descResp.StatusCode != http.StatusNotFound {
		t.Fatalf("dlna disabled but desc.xml returned %d", descResp.StatusCode)
	}
}
