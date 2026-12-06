package config

import (
	"os"
	"path/filepath"
	"strings"
	"testing"
)

func TestDefaultLibraryConfig(t *testing.T) {
	t.Parallel()
	cfg := DefaultLibraryConfig()
	if !cfg.AutoPromote {
		t.Fatal("auto_promote must default to true")
	}
	if len(cfg.AutoPromoteOrigins) != 2 || cfg.AutoPromoteOrigins[0] != "debrid" || cfg.AutoPromoteOrigins[1] != "external" {
		t.Fatalf("origins = %v", cfg.AutoPromoteOrigins)
	}
	if cfg.AutoPromoteMaxFileBytes != 2<<30 || cfg.AutoPromoteMaxAlbumBytes != 10<<30 || cfg.AutoPromoteMaxTotalBytes != 20<<30 {
		t.Fatalf("unexpected caps: %+v", cfg)
	}
	if cfg.AutoPromoteMinFreeBytes != 2<<30 || cfg.AutoPromoteMinFreePercent != 5 {
		t.Fatalf("unexpected disk guard: %+v", cfg)
	}
	if cfg.AutoPromotePinKind != "auto_cache" {
		t.Fatalf("pin kind = %q", cfg.AutoPromotePinKind)
	}
}

func TestLibraryConfigNormalizeAndValidate(t *testing.T) {
	t.Parallel()
	cfg := LibraryConfig{
		AutoPromote:        true,
		AutoPromoteOrigins: []string{" External ", "debrid", "external", ""},
	}
	cfg.Normalize()
	if len(cfg.AutoPromoteOrigins) != 2 || cfg.AutoPromoteOrigins[0] != "debrid" || cfg.AutoPromoteOrigins[1] != "external" {
		t.Fatalf("normalized origins = %v", cfg.AutoPromoteOrigins)
	}
	if cfg.AutoPromoteMaxFileBytes == 0 || cfg.AutoPromotePinKind != "auto_cache" {
		t.Fatalf("normalize left zero values: %+v", cfg)
	}
	if err := cfg.Validate(); err != nil {
		t.Fatalf("validate default-ish config: %v", err)
	}
	bad := LibraryConfig{AutoPromoteOrigins: []string{"torrent"}, AutoPromotePinKind: "auto_cache"}
	if err := bad.Validate(); err == nil {
		t.Fatal("unsupported origin accepted")
	}
	bad = LibraryConfig{AutoPromoteOrigins: []string{"debrid"}, AutoPromotePinKind: "deliberate"}
	if err := bad.Validate(); err == nil {
		t.Fatal("unsupported pin kind accepted")
	}
	bad = LibraryConfig{
		AutoPromoteOrigins:       []string{"debrid"},
		AutoPromotePinKind:       "auto_cache",
		AutoPromoteMaxFileBytes:  20,
		AutoPromoteMaxAlbumBytes: 10,
	}
	if err := bad.Validate(); err == nil {
		t.Fatal("file cap above album cap accepted")
	}
	bad = LibraryConfig{
		AutoPromoteOrigins:       []string{"debrid"},
		AutoPromotePinKind:       "auto_cache",
		AutoPromoteMaxAlbumBytes: 20,
		AutoPromoteMaxTotalBytes: 10,
	}
	if err := bad.Validate(); err == nil {
		t.Fatal("album cap above total cap accepted")
	}
}

func TestLibraryConfigLoadsFromTOML(t *testing.T) {
	t.Parallel()
	dir := t.TempDir()
	path := filepath.Join(dir, "config.toml")
	body := `[library]
auto_promote = false
auto_promote_origins = ["debrid"]
auto_promote_max_file_bytes = 1048576
`
	if err := os.WriteFile(path, []byte(body), 0o600); err != nil {
		t.Fatalf("write config: %v", err)
	}
	cfg, err := Load(path)
	if err != nil {
		t.Fatalf("load: %v", err)
	}
	if cfg.Library.AutoPromote {
		t.Fatal("explicit auto_promote=false was not respected")
	}
	if len(cfg.Library.AutoPromoteOrigins) != 1 || cfg.Library.AutoPromoteOrigins[0] != "debrid" {
		t.Fatalf("origins = %v", cfg.Library.AutoPromoteOrigins)
	}
	if cfg.Library.AutoPromoteMaxFileBytes != 1048576 {
		t.Fatalf("file cap = %d", cfg.Library.AutoPromoteMaxFileBytes)
	}
	// Unset caps normalize to defaults.
	if cfg.Library.AutoPromoteMaxAlbumBytes != DefaultLibraryAutoPromoteMaxAlbumBytes {
		t.Fatalf("album cap = %d, want default", cfg.Library.AutoPromoteMaxAlbumBytes)
	}
	if !strings.Contains(body, "auto_promote") {
		t.Fatal("unreachable")
	}
}
