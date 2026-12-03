package node

import (
	"context"
	"io"
	"log/slog"
	"os"
	"path/filepath"
	"strings"
	"testing"
)

func TestM13InvalidExtraTrackersFailBeforeSideEffects(t *testing.T) {
	dataDir := t.TempDir()
	configPath := filepath.Join(dataDir, "config.toml")
	const raw = `[data_plane]
extra_trackers = ["https://user:SUPERSECRET@tracker.invalid/announce/passkey"]
`
	if err := os.WriteFile(configPath, []byte(raw), 0o600); err != nil {
		t.Fatalf("write config: %v", err)
	}

	_, err := New(context.Background(), Config{
		DataDir:    dataDir,
		Passphrase: "m13-hermetic-passphrase",
		Logger:     slog.New(slog.NewTextHandler(io.Discard, nil)),
	})
	if err == nil {
		t.Fatal("expected invalid extra_trackers to fail startup")
	}
	if !strings.Contains(err.Error(), "extra trackers") {
		t.Fatalf("error = %v, want extra trackers context", err)
	}
	for _, secret := range []string{"SUPERSECRET", "tracker.invalid", "/announce", "passkey", "user:"} {
		if strings.Contains(err.Error(), secret) {
			t.Fatalf("startup error leaked %q: %v", secret, err)
		}
	}

	for _, dir := range []string{"db", "identity", "storage", "manifests"} {
		if _, statErr := os.Stat(filepath.Join(dataDir, dir)); !os.IsNotExist(statErr) {
			t.Fatalf("startup created %s before rejecting config (err=%v)", dir, statErr)
		}
	}
}
