package config

import (
	"os"
	"path/filepath"
	"testing"
)

func TestConfigPathsAndTOMLRoundTrip(t *testing.T) {
	xdgDir := t.TempDir()
	t.Setenv("XDG_DATA_HOME", xdgDir)

	paths, err := ResolvePaths("")
	if err != nil {
		t.Fatalf("ResolvePaths with XDG_DATA_HOME: %v", err)
	}

	wantBase := filepath.Join(xdgDir, "peerpolis")
	if paths.DataDir != wantBase {
		t.Fatalf("DataDir = %q, want %q", paths.DataDir, wantBase)
	}
	if paths.UserKeyPath != filepath.Join(wantBase, "identity", "user.key.enc") {
		t.Fatalf("UserKeyPath = %q", paths.UserKeyPath)
	}
	if paths.NodeKeyPath != filepath.Join(wantBase, "identity", "node.key") {
		t.Fatalf("NodeKeyPath = %q", paths.NodeKeyPath)
	}
	if paths.DeviceCertPath != filepath.Join(wantBase, "identity", "device.cert.pb") {
		t.Fatalf("DeviceCertPath = %q", paths.DeviceCertPath)
	}
	if paths.DBPath != filepath.Join(wantBase, "db", "peerpolis.db") {
		t.Fatalf("DBPath = %q", paths.DBPath)
	}
	if paths.GroupPoolDir != filepath.Join(wantBase, "storage", "group_pool") {
		t.Fatalf("GroupPoolDir = %q", paths.GroupPoolDir)
	}

	if err := paths.EnsureDirs(); err != nil {
		t.Fatalf("EnsureDirs: %v", err)
	}

	for _, dir := range []string{
		paths.DataDir,
		paths.IdentityDir,
		paths.DBDir,
		paths.StorageDir,
		paths.ManifestsDir,
		paths.GroupPoolDir,
		paths.StreamCacheDir,
	} {
		info, err := os.Stat(dir)
		if err != nil {
			t.Fatalf("stat %q: %v", dir, err)
		}
		if !info.IsDir() {
			t.Fatalf("%q is not a directory", dir)
		}
	}

	// Missing config file should return defaults cleanly.
	defCfg, err := Load(paths.ConfigPath)
	if err != nil {
		t.Fatalf("Load missing config: %v", err)
	}
	if defCfg.Listen.HTTPStreamAddr != DefaultHTTPStreamAddr {
		t.Fatalf("HTTPStreamAddr = %q, want %q", defCfg.Listen.HTTPStreamAddr, DefaultHTTPStreamAddr)
	}

	// Save custom config and reload.
	custom := DefaultConfig()
	custom.Listen.HTTPStreamAddr = "127.0.0.1:19999"
	custom.Storage.DefaultPoolCapBytes = 10 * 1024 * 1024 * 1024
	custom.Storage.PerGroupPoolCaps["jazz_collectors"] = 5 * 1024 * 1024 * 1024
	custom.Bandwidth.MaxUploadBytesPerSec = 2 * 1024 * 1024

	if err := Save(paths.ConfigPath, custom); err != nil {
		t.Fatalf("Save config: %v", err)
	}

	loaded, err := Load(paths.ConfigPath)
	if err != nil {
		t.Fatalf("Load saved config: %v", err)
	}
	if loaded.Listen.HTTPStreamAddr != custom.Listen.HTTPStreamAddr {
		t.Fatalf("loaded HTTPStreamAddr = %q, want %q", loaded.Listen.HTTPStreamAddr, custom.Listen.HTTPStreamAddr)
	}
	if loaded.Storage.DefaultPoolCapBytes != custom.Storage.DefaultPoolCapBytes {
		t.Fatalf("loaded DefaultPoolCapBytes = %d, want %d", loaded.Storage.DefaultPoolCapBytes, custom.Storage.DefaultPoolCapBytes)
	}
	if loaded.Storage.PerGroupPoolCaps["jazz_collectors"] != custom.Storage.PerGroupPoolCaps["jazz_collectors"] {
		t.Fatalf("loaded PerGroupPoolCaps mismatch: got %d", loaded.Storage.PerGroupPoolCaps["jazz_collectors"])
	}
	if loaded.Bandwidth.MaxUploadBytesPerSec != custom.Bandwidth.MaxUploadBytesPerSec {
		t.Fatalf("loaded MaxUploadBytesPerSec = %d, want %d", loaded.Bandwidth.MaxUploadBytesPerSec, custom.Bandwidth.MaxUploadBytesPerSec)
	}
}
