package config

import (
	"bytes"
	"errors"
	"os"
	"path/filepath"
	"reflect"
	"strings"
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

func TestM13ExtraTrackersTOML(t *testing.T) {
	t.Parallel()

	if got := DefaultConfig().DataPlane.ExtraTrackers; len(got) != 0 {
		t.Fatalf("DefaultConfig extra_trackers = %v, want empty", got)
	}

	dir := t.TempDir()
	path := filepath.Join(dir, "config.toml")
	const raw = `[data_plane]
extra_trackers = [
  "http://127.0.0.1:8080/announce",
  "udp://tracker.invalid:6969/announce",
]
`
	if err := os.WriteFile(path, []byte(raw), 0o600); err != nil {
		t.Fatalf("write config: %v", err)
	}
	cfg, err := Load(path)
	if err != nil {
		t.Fatalf("Load: %v", err)
	}
	want := []string{"http://127.0.0.1:8080/announce", "udp://tracker.invalid:6969/announce"}
	if strings.Join(cfg.DataPlane.ExtraTrackers, ",") != strings.Join(want, ",") {
		t.Fatalf("extra_trackers = %v, want %v", cfg.DataPlane.ExtraTrackers, want)
	}

	cfg.Listen.HTTPStreamAddr = "127.0.0.1:19998"
	if err := Save(path, cfg); err != nil {
		t.Fatalf("Save: %v", err)
	}
	reloaded, err := Load(path)
	if err != nil {
		t.Fatalf("Load saved: %v", err)
	}
	if strings.Join(reloaded.DataPlane.ExtraTrackers, ",") != strings.Join(want, ",") {
		t.Fatalf("reloaded extra_trackers = %v, want %v", reloaded.DataPlane.ExtraTrackers, want)
	}

	// A config written by an older daemon without the key must load with an empty list.
	oldPath := filepath.Join(dir, "old.toml")
	if err := os.WriteFile(oldPath, []byte("[data_plane]\nenable_public_trackers = true\n"), 0o600); err != nil {
		t.Fatalf("write old config: %v", err)
	}
	old, err := Load(oldPath)
	if err != nil {
		t.Fatalf("Load old: %v", err)
	}
	if len(old.DataPlane.ExtraTrackers) != 0 {
		t.Fatalf("old config extra_trackers = %v, want empty", old.DataPlane.ExtraTrackers)
	}
}

func TestResolvePathsWithOverrides(t *testing.T) {
	base := t.TempDir()

	basePaths, err := ResolvePaths(base)
	if err != nil {
		t.Fatalf("ResolvePaths: %v", err)
	}

	// An empty override set must behave exactly like ResolvePaths.
	emptyOverrides, err := ResolvePathsWithOverrides(base, StoragePathOverrides{})
	if err != nil {
		t.Fatalf("ResolvePathsWithOverrides(empty): %v", err)
	}
	if !reflect.DeepEqual(basePaths, emptyOverrides) {
		t.Fatalf("empty overrides resolved %+v, want %+v", emptyOverrides, basePaths)
	}

	poolDir := filepath.Join(base, "other-disk", "peer-pool")
	cacheDir := filepath.Join(base, "scratch", "stream-cache")
	got, err := ResolvePathsWithOverrides(base, StoragePathOverrides{
		// A trailing separator must be cleaned like filepath.Clean.
		GroupPoolDir:   poolDir + string(os.PathSeparator),
		StreamCacheDir: cacheDir,
	})
	if err != nil {
		t.Fatalf("ResolvePathsWithOverrides: %v", err)
	}
	if got.GroupPoolDir != poolDir {
		t.Fatalf("GroupPoolDir = %q, want %q", got.GroupPoolDir, poolDir)
	}
	if got.StreamCacheDir != cacheDir {
		t.Fatalf("StreamCacheDir = %q, want %q", got.StreamCacheDir, cacheDir)
	}
	if got.DataDir != basePaths.DataDir {
		t.Fatalf("DataDir = %q, want unchanged %q", got.DataDir, basePaths.DataDir)
	}
	if got.StorageDir != basePaths.StorageDir || got.DBPath != basePaths.DBPath ||
		got.IdentityDir != basePaths.IdentityDir || got.ConfigPath != basePaths.ConfigPath {
		t.Fatalf("overrides changed unrelated paths: %+v", got)
	}

	if ov := basePaths.StorageOverrides(); ov != (StoragePathOverrides{}) {
		t.Fatalf("default paths report overrides %+v, want none", ov)
	}
	if ov := got.StorageOverrides(); ov != (StoragePathOverrides{GroupPoolDir: poolDir, StreamCacheDir: cacheDir}) {
		t.Fatalf("StorageOverrides = %+v, want pool=%q cache=%q", ov, poolDir, cacheDir)
	}

	cfg := DefaultConfig()
	cfg.Storage.PoolDir = poolDir
	cfg.Storage.CacheDir = cacheDir
	if ov := cfg.StoragePathOverrides(); ov != (StoragePathOverrides{GroupPoolDir: poolDir, StreamCacheDir: cacheDir}) {
		t.Fatalf("Config.StoragePathOverrides = %+v, want pool=%q cache=%q", ov, poolDir, cacheDir)
	}

	relativeCases := []struct {
		name string
		key  string
		ov   StoragePathOverrides
	}{
		{name: "pool relative", key: "storage.pool_dir", ov: StoragePathOverrides{GroupPoolDir: "relative/pool"}},
		{name: "cache relative", key: "storage.cache_dir", ov: StoragePathOverrides{StreamCacheDir: "./cache"}},
	}
	for _, tc := range relativeCases {
		t.Run(tc.name, func(t *testing.T) {
			_, err := ResolvePathsWithOverrides(base, tc.ov)
			if err == nil {
				t.Fatalf("ResolvePathsWithOverrides accepted a relative override")
			}
			if !errors.Is(err, errStoragePathNotAbsolute) {
				t.Fatalf("error %v does not wrap errStoragePathNotAbsolute", err)
			}
			if !strings.Contains(err.Error(), tc.key) {
				t.Fatalf("error %q does not mention %q", err, tc.key)
			}
			if !strings.Contains(err.Error(), "must be absolute") {
				t.Fatalf("error %q does not say the path must be absolute", err)
			}
		})
	}
}

func TestPatchStoragePathsFile(t *testing.T) {
	const preImageLF = `# PeerPolis configuration
# Leading comments must survive byte-for-byte.

listen = { grpc_addr = "127.0.0.1:17421" }

[storage]
default_pool_cap_bytes = 1073741824
pool_dir = "/old/pool" # keep this comment
stream_cache_max_bytes = 536870912
cache_dir = "/old/cache"
per_group_pool_caps = { jazz = 1024 }

# Trailing comment inside the storage table.

[future]
enabled = true
label = "untouched"

[[bandwidth.schedules]]
days_of_week = [1, 2, 3]
upload_bps = 1048576

[[bandwidth.schedules]]
days_of_week = [4, 5]
upload_bps = 2097152
`
	pre := []byte(strings.ReplaceAll(preImageLF, "\n", "\r\n"))

	wantLF := strings.Replace(preImageLF, `pool_dir = "/old/pool"`, `pool_dir = "/mnt/big disk/peer pool"`, 1)
	wantLF = strings.Replace(wantLF, `cache_dir = "/old/cache"`, `cache_dir = "/mnt/ssd/cache"`, 1)
	want := []byte(strings.ReplaceAll(wantLF, "\n", "\r\n"))

	t.Run("patch preserves unrelated bytes", func(t *testing.T) {
		path := filepath.Join(t.TempDir(), "config.toml")
		if err := os.WriteFile(path, pre, 0o644); err != nil {
			t.Fatalf("write config: %v", err)
		}

		before, err := ReadStoragePathsFile(path)
		if err != nil {
			t.Fatalf("ReadStoragePathsFile before patch: %v", err)
		}
		if before.GroupPoolDir != "/old/pool" || before.StreamCacheDir != "/old/cache" {
			t.Fatalf("pre-image overrides = %+v", before)
		}

		poolDir := "/mnt/big disk/peer pool"
		cacheDir := "/mnt/ssd/cache"
		if err := PatchStoragePathsFile(path, StoragePathPatch{PoolDir: &poolDir, CacheDir: &cacheDir}); err != nil {
			t.Fatalf("PatchStoragePathsFile: %v", err)
		}

		got, err := os.ReadFile(path)
		if err != nil {
			t.Fatalf("read patched config: %v", err)
		}
		if !bytes.Equal(got, want) {
			t.Fatalf("patched config mismatch:\n--- got ---\n%q\n--- want ---\n%q", got, want)
		}

		overrides, err := ReadStoragePathsFile(path)
		if err != nil {
			t.Fatalf("ReadStoragePathsFile after patch: %v", err)
		}
		if overrides.GroupPoolDir != poolDir || overrides.StreamCacheDir != cacheDir {
			t.Fatalf("patched overrides = %+v, want pool=%q cache=%q", overrides, poolDir, cacheDir)
		}

		backup, err := os.ReadFile(path + ".bak")
		if err != nil {
			t.Fatalf("read backup: %v", err)
		}
		if !bytes.Equal(backup, pre) {
			t.Fatalf("backup does not equal pre-image:\n--- got ---\n%q\n--- want ---\n%q", backup, pre)
		}

		info, err := os.Stat(path)
		if err != nil {
			t.Fatalf("stat patched config: %v", err)
		}
		if perm := info.Mode().Perm(); perm != 0o644 {
			t.Fatalf("patched config mode = %o, want 644", perm)
		}

		// Patching the same values again must be byte-idempotent.
		if err := PatchStoragePathsFile(path, StoragePathPatch{PoolDir: &poolDir, CacheDir: &cacheDir}); err != nil {
			t.Fatalf("second PatchStoragePathsFile: %v", err)
		}
		again, err := os.ReadFile(path)
		if err != nil {
			t.Fatalf("read config after second patch: %v", err)
		}
		if !bytes.Equal(again, want) {
			t.Fatalf("second patch changed the document:\n--- got ---\n%q\n--- want ---\n%q", again, want)
		}
	})

	t.Run("append when storage table is absent", func(t *testing.T) {
		path := filepath.Join(t.TempDir(), "config.toml")
		original := []byte("listen = { grpc_addr = \"127.0.0.1:17421\" }\n")
		if err := os.WriteFile(path, original, 0o644); err != nil {
			t.Fatalf("write config: %v", err)
		}

		poolDir := "/custom/pool"
		cacheDir := "/custom/cache"
		if err := PatchStoragePathsFile(path, StoragePathPatch{PoolDir: &poolDir, CacheDir: &cacheDir}); err != nil {
			t.Fatalf("PatchStoragePathsFile: %v", err)
		}

		got, err := os.ReadFile(path)
		if err != nil {
			t.Fatalf("read patched config: %v", err)
		}
		want := string(original) + "[storage]\npool_dir = \"/custom/pool\"\ncache_dir = \"/custom/cache\"\n"
		if string(got) != want {
			t.Fatalf("appended config = %q, want %q", got, want)
		}

		overrides, err := ReadStoragePathsFile(path)
		if err != nil {
			t.Fatalf("ReadStoragePathsFile: %v", err)
		}
		if overrides.GroupPoolDir != poolDir || overrides.StreamCacheDir != cacheDir {
			t.Fatalf("appended overrides = %+v", overrides)
		}
	})

	t.Run("insert missing keys into existing storage table", func(t *testing.T) {
		path := filepath.Join(t.TempDir(), "config.toml")
		original := "[storage]\nother = 1\n\n# trailing comment inside the table\n\n[future]\nx = 1\n"
		if err := os.WriteFile(path, []byte(original), 0o644); err != nil {
			t.Fatalf("write config: %v", err)
		}

		poolDir := `/mnt/weird\dir/"quoted" pool`
		if err := PatchStoragePathsFile(path, StoragePathPatch{PoolDir: &poolDir}); err != nil {
			t.Fatalf("PatchStoragePathsFile: %v", err)
		}

		got, err := os.ReadFile(path)
		if err != nil {
			t.Fatalf("read patched config: %v", err)
		}
		want := "[storage]\nother = 1\n" +
			`pool_dir = "/mnt/weird\\dir/\"quoted\" pool"` + "\n\n" +
			"# trailing comment inside the table\n\n[future]\nx = 1\n"
		if string(got) != want {
			t.Fatalf("inserted config = %q, want %q", got, want)
		}

		overrides, err := ReadStoragePathsFile(path)
		if err != nil {
			t.Fatalf("ReadStoragePathsFile: %v", err)
		}
		if overrides.GroupPoolDir != poolDir {
			t.Fatalf("inserted overrides = %+v, want pool=%q", overrides, poolDir)
		}
		if overrides.StreamCacheDir != "" {
			t.Fatalf("unpatched cache_dir = %q, want empty", overrides.StreamCacheDir)
		}
	})

	t.Run("create missing file with 0600", func(t *testing.T) {
		path := filepath.Join(t.TempDir(), "nested", "deeper", "config.toml")
		poolDir := "/created/pool"
		if err := PatchStoragePathsFile(path, StoragePathPatch{PoolDir: &poolDir}); err != nil {
			t.Fatalf("PatchStoragePathsFile: %v", err)
		}

		info, err := os.Stat(path)
		if err != nil {
			t.Fatalf("stat created config: %v", err)
		}
		if perm := info.Mode().Perm(); perm != 0o600 {
			t.Fatalf("created config mode = %o, want 600", perm)
		}
		if _, err := os.Stat(filepath.Dir(path)); err != nil {
			t.Fatalf("parent directory not created: %v", err)
		}
		if _, err := os.Stat(path + ".bak"); !errors.Is(err, os.ErrNotExist) {
			t.Fatalf("backup created for a new file: %v", err)
		}

		overrides, err := ReadStoragePathsFile(path)
		if err != nil {
			t.Fatalf("ReadStoragePathsFile: %v", err)
		}
		if overrides.GroupPoolDir != poolDir || overrides.StreamCacheDir != "" {
			t.Fatalf("created overrides = %+v", overrides)
		}

		missing, err := ReadStoragePathsFile(filepath.Join(t.TempDir(), "absent.toml"))
		if err != nil {
			t.Fatalf("ReadStoragePathsFile(missing): %v", err)
		}
		if missing != (StoragePathOverrides{}) {
			t.Fatalf("missing file overrides = %+v, want zero", missing)
		}
	})
}

func TestPatchStoragePathsFileRejectsNothing(t *testing.T) {
	path := filepath.Join(t.TempDir(), "config.toml")
	original := []byte("[storage]\npool_dir = \"/a\"\ncache_dir = \"/b\"\n")
	if err := os.WriteFile(path, original, 0o644); err != nil {
		t.Fatalf("write config: %v", err)
	}

	if err := PatchStoragePathsFile(path, StoragePathPatch{}); err != nil {
		t.Fatalf("PatchStoragePathsFile(no-op): %v", err)
	}

	got, err := os.ReadFile(path)
	if err != nil {
		t.Fatalf("read config: %v", err)
	}
	if !bytes.Equal(got, original) {
		t.Fatalf("no-op patch changed the file: %q, want %q", got, original)
	}
	if _, err := os.Stat(path + ".bak"); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("no-op patch created a backup: %v", err)
	}
}

func TestM19LibraryDirDefaultsOverrideAndPatch(t *testing.T) {
	t.Parallel()

	base := t.TempDir()
	paths, err := ResolvePaths(base)
	if err != nil {
		t.Fatalf("ResolvePaths: %v", err)
	}
	if want := filepath.Join(base, "library"); paths.LibraryDir != want {
		t.Fatalf("LibraryDir = %q, want %q", paths.LibraryDir, want)
	}
	if err := paths.EnsureDirs(); err != nil {
		t.Fatalf("EnsureDirs: %v", err)
	}
	if info, err := os.Stat(paths.LibraryDir); err != nil || !info.IsDir() {
		t.Fatalf("LibraryDir not created: %v", err)
	}

	override := filepath.Join(t.TempDir(), "custom-library")
	paths, err = ResolvePathsWithOverrides(base, StoragePathOverrides{LibraryDir: override})
	if err != nil {
		t.Fatalf("ResolvePathsWithOverrides: %v", err)
	}
	if paths.LibraryDir != override {
		t.Fatalf("LibraryDir override = %q, want %q", paths.LibraryDir, override)
	}
	if got := paths.StorageOverrides().LibraryDir; got != override {
		t.Fatalf("StorageOverrides().LibraryDir = %q, want %q", got, override)
	}

	cfgPath := filepath.Join(t.TempDir(), "config.toml")
	if err := PatchStoragePathsFile(cfgPath, StoragePathPatch{LibraryDir: &override}); err != nil {
		t.Fatalf("PatchStoragePathsFile: %v", err)
	}
	ov, err := ReadStoragePathsFile(cfgPath)
	if err != nil {
		t.Fatalf("ReadStoragePathsFile: %v", err)
	}
	if ov.LibraryDir != override {
		t.Fatalf("read LibraryDir = %q, want %q", ov.LibraryDir, override)
	}

	cfg := DefaultConfig()
	cfg.Storage.LibraryDir = override
	if err := Save(cfgPath, cfg); err != nil {
		t.Fatalf("Save: %v", err)
	}
	loaded, err := Load(cfgPath)
	if err != nil {
		t.Fatalf("Load: %v", err)
	}
	if loaded.Storage.LibraryDir != override {
		t.Fatalf("loaded LibraryDir = %q, want %q", loaded.Storage.LibraryDir, override)
	}
}
