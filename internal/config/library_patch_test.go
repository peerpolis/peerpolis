package config

import (
	"bytes"
	"errors"
	"os"
	"path/filepath"
	"strings"
	"testing"
)

func TestPatchLibraryConfigFilePreservesCommentsAndOtherTables(t *testing.T) {
	t.Parallel()
	path := filepath.Join(t.TempDir(), "config.toml")
	initial := "# PeerPolis config header\r\n" +
		"[storage]\r\n" +
		"pool_dir = \"/srv/pool\"\r\n" +
		"library_dir = \"/srv/library\"\r\n" +
		"\r\n" +
		"[library]\r\n" +
		"# Keep user comments and key order\r\n" +
		"auto_promote = true # inline note\r\n" +
		"auto_promote_origins = [\"debrid\"]\r\n" +
		"\r\n" +
		"[archive]\r\n" +
		"enabled = true\r\n"

	if err := os.WriteFile(path, []byte(initial), 0o600); err != nil {
		t.Fatalf("write config: %v", err)
	}

	cfg := LibraryConfig{
		AutoPromote:               false,
		AutoPromoteOrigins:        []string{"external", "debrid"},
		AutoPromoteMaxFileBytes:   1 << 30,
		AutoPromoteMaxAlbumBytes:  4 << 30,
		AutoPromoteMaxTotalBytes:  8 << 30,
		AutoPromoteMinFreeBytes:   512 << 20,
		AutoPromoteMinFreePercent: 10,
		AutoPromotePinKind:        "auto_cache",
	}
	if err := PatchLibraryConfigFile(path, cfg); err != nil {
		t.Fatalf("patch library config: %v", err)
	}

	raw, err := os.ReadFile(path)
	if err != nil {
		t.Fatalf("read patched config: %v", err)
	}
	text := string(raw)
	if !strings.Contains(text, "\r\n") {
		t.Fatal("expected CRLF line endings to be preserved")
	}
	for _, want := range []string{
		"# PeerPolis config header",
		"[storage]",
		`library_dir = "/srv/library"`,
		"# Keep user comments and key order",
		"auto_promote = false # inline note",
		`auto_promote_origins = ["debrid", "external"]`,
		"auto_promote_max_file_bytes = 1073741824",
		"auto_promote_max_album_bytes = 4294967296",
		"auto_promote_max_total_bytes = 8589934592",
		"auto_promote_min_free_bytes = 536870912",
		"auto_promote_min_free_percent = 10",
		`auto_promote_pin_kind = "auto_cache"`,
		"[archive]\r\nenabled = true",
	} {
		if !strings.Contains(text, want) {
			t.Fatalf("patched config missing %q:\n%s", want, text)
		}
	}

	loaded, err := Load(path)
	if err != nil {
		t.Fatalf("load patched config: %v", err)
	}
	if loaded.Library.AutoPromote || loaded.Library.AutoPromoteMaxTotalBytes != 8<<30 {
		t.Fatalf("loaded library = %+v", loaded.Library)
	}
	if loaded.Archive.AutoCacheMaxTotalBytes != 8<<30 {
		t.Fatalf("archive budget = %d, want unified 8 GiB", loaded.Archive.AutoCacheMaxTotalBytes)
	}
}

func TestPatchLibraryConfigFileAppendsMissingTable(t *testing.T) {
	t.Parallel()
	path := filepath.Join(t.TempDir(), "config.toml")
	if err := os.WriteFile(path, []byte("[network]\nenable_public_dht = false"), 0o600); err != nil {
		t.Fatalf("write config: %v", err)
	}
	cfg := DefaultLibraryConfig()
	cfg.AutoPromoteMaxTotalBytes = 12 << 30
	if err := PatchLibraryConfigFile(path, cfg); err != nil {
		t.Fatalf("patch missing table: %v", err)
	}
	raw, err := os.ReadFile(path)
	if err != nil {
		t.Fatalf("read config: %v", err)
	}
	text := string(raw)
	if !strings.Contains(text, "[library]") || !strings.Contains(text, "auto_promote_max_total_bytes = 12884901888") {
		t.Fatalf("missing [library] table:\n%s", text)
	}
	if strings.HasSuffix(text, "\n") {
		t.Fatalf("expected original lack of trailing newline to be preserved:\n%q", text)
	}
}

func TestPatchLibraryConfigFileRejectsInvalidWithoutTouchingFile(t *testing.T) {
	t.Parallel()
	path := filepath.Join(t.TempDir(), "config.toml")
	original := []byte("# original\n[library]\nauto_promote = true\n")
	if err := os.WriteFile(path, original, 0o600); err != nil {
		t.Fatalf("write config: %v", err)
	}

	cases := []struct {
		name string
		cfg  LibraryConfig
	}{
		{
			name: "unsupported origin",
			cfg:  LibraryConfig{AutoPromoteOrigins: []string{"torrent"}, AutoPromotePinKind: "auto_cache"},
		},
		{
			name: "unsupported pin kind",
			cfg:  LibraryConfig{AutoPromoteOrigins: []string{"debrid"}, AutoPromotePinKind: "deliberate"},
		},
		{
			name: "min_free_percent > 50",
			cfg:  LibraryConfig{AutoPromoteMinFreePercent: 51},
		},
		{
			name: "max_file > max_album",
			cfg: LibraryConfig{
				AutoPromoteMaxFileBytes:  200,
				AutoPromoteMaxAlbumBytes: 100,
				AutoPromoteMaxTotalBytes: 300,
			},
		},
		{
			name: "max_album > max_total",
			cfg: LibraryConfig{
				AutoPromoteMaxFileBytes:  50,
				AutoPromoteMaxAlbumBytes: 200,
				AutoPromoteMaxTotalBytes: 100,
			},
		},
	}
	for _, tc := range cases {
		if err := PatchLibraryConfigFile(path, tc.cfg); err == nil {
			t.Fatalf("%s: expected validation error", tc.name)
		}
	}
	after, err := os.ReadFile(path)
	if err != nil {
		t.Fatalf("read after invalid patches: %v", err)
	}
	if !bytes.Equal(after, original) {
		t.Fatalf("invalid patch mutated file: %q", after)
	}
	if _, err := os.Stat(path + ".bak"); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("invalid patch created backup: %v", err)
	}
}

func TestLoadUnifiesAutoCacheBudgetWithLegacyAdoption(t *testing.T) {
	t.Parallel()

	t.Run("legacy archive budget adopted when library budget absent", func(t *testing.T) {
		t.Parallel()
		path := filepath.Join(t.TempDir(), "config.toml")
		body := `[library]
auto_promote = true

[archive]
auto_cache_enabled = true
auto_cache_max_album_bytes = 4294967296
auto_cache_max_total_bytes = 32212254720
`
		if err := os.WriteFile(path, []byte(body), 0o600); err != nil {
			t.Fatalf("write config: %v", err)
		}
		cfg, err := Load(path)
		if err != nil {
			t.Fatalf("load: %v", err)
		}
		const want = uint64(32212254720)
		if cfg.Library.AutoPromoteMaxTotalBytes != want || cfg.Archive.AutoCacheMaxTotalBytes != want {
			t.Fatalf("budgets library=%d archive=%d, want %d",
				cfg.Library.AutoPromoteMaxTotalBytes, cfg.Archive.AutoCacheMaxTotalBytes, want)
		}
	})

	t.Run("library budget wins over archive budget when both defined", func(t *testing.T) {
		t.Parallel()
		path := filepath.Join(t.TempDir(), "config.toml")
		body := `[library]
auto_promote_max_album_bytes = 2147483648
auto_promote_max_total_bytes = 16106127360

[archive]
auto_cache_enabled = true
auto_cache_max_album_bytes = 2147483648
auto_cache_max_total_bytes = 107374182400
`
		if err := os.WriteFile(path, []byte(body), 0o600); err != nil {
			t.Fatalf("write config: %v", err)
		}
		cfg, err := Load(path)
		if err != nil {
			t.Fatalf("load: %v", err)
		}
		const want = uint64(16106127360)
		if cfg.Library.AutoPromoteMaxTotalBytes != want || cfg.Archive.AutoCacheMaxTotalBytes != want {
			t.Fatalf("budgets library=%d archive=%d, want %d",
				cfg.Library.AutoPromoteMaxTotalBytes, cfg.Archive.AutoCacheMaxTotalBytes, want)
		}
	})

	t.Run("cross-section validation checks archive album cap only when auto_cache_enabled", func(t *testing.T) {
		t.Parallel()
		path := filepath.Join(t.TempDir(), "config.toml")
		disabled := `[library]
auto_promote_max_file_bytes = 1073741824
auto_promote_max_album_bytes = 2147483648
auto_promote_max_total_bytes = 4294967296

[archive]
auto_cache_enabled = false
auto_cache_max_album_bytes = 10737418240
`
		if err := os.WriteFile(path, []byte(disabled), 0o600); err != nil {
			t.Fatalf("write disabled config: %v", err)
		}
		if _, err := Load(path); err != nil {
			t.Fatalf("disabled archive auto_cache should allow default album cap: %v", err)
		}

		enabled := strings.Replace(disabled, "auto_cache_enabled = false", "auto_cache_enabled = true", 1)
		if err := os.WriteFile(path, []byte(enabled), 0o600); err != nil {
			t.Fatalf("write enabled config: %v", err)
		}
		if _, err := Load(path); err == nil {
			t.Fatal("expected error when archive.auto_cache_enabled=true and archive.auto_cache_max_album_bytes > library.auto_promote_max_total_bytes")
		}
	})
}
