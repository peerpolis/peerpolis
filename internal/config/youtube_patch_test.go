package config

import (
	"os"
	"path/filepath"
	"strings"
	"testing"
)

func TestYouTubeConfigNormalizeAndValidate(t *testing.T) {
	cfg := DefaultConfig()
	cfg.Normalize()
	if err := cfg.Validate(); err != nil {
		t.Fatalf("DefaultConfig.Validate: %v", err)
	}
	if cfg.YouTube.Enabled {
		t.Fatalf("expected YouTube.Enabled default false")
	}
	if cfg.YouTube.PreferredFormat != DefaultYouTubePreferredFormat {
		t.Fatalf("PreferredFormat = %q, want %q", cfg.YouTube.PreferredFormat, DefaultYouTubePreferredFormat)
	}
	if cfg.YouTube.PreferredFormat != "opus" {
		t.Fatalf("default PreferredFormat = %q, want opus", cfg.YouTube.PreferredFormat)
	}
	if !cfg.YouTube.PreferOfficialMusic || !cfg.YouTube.RejectUnofficialLive || !cfg.YouTube.UseYouTubeMusicAPI {
		t.Fatalf("expected M24 official music defaults enabled, got %+v", cfg.YouTube)
	}

	badRel := cfg
	badRel.YouTube.BinaryPath = "relative/yt-dlp"
	if err := badRel.Validate(); err == nil {
		t.Fatalf("expected error for relative binary_path")
	}

	badFmt := cfg
	badFmt.YouTube.PreferredFormat = "wav_lossless"
	if err := badFmt.Validate(); err == nil {
		t.Fatalf("expected error for invalid preferred_format")
	}

	badBudget := cfg
	badBudget.YouTube.Enabled = true
	badBudget.YouTube.AutoCacheEnabled = true
	badBudget.YouTube.AutoCacheMaxAlbumBytes = badBudget.Library.AutoPromoteMaxTotalBytes + 1
	if err := badBudget.Validate(); err == nil {
		t.Fatalf("expected error when youtube.auto_cache_max_album_bytes exceeds library.auto_promote_max_total_bytes")
	}
}

func TestPatchYouTubeConfigFilePreservesCommentsAndOtherTables(t *testing.T) {
	dir := t.TempDir()
	path := filepath.Join(dir, "config.toml")
	initial := "# Leading comment\n" +
		"[library]\n" +
		"auto_promote = true\n" +
		"auto_promote_max_total_bytes = 21474836480\n\n" +
		"[youtube]\n" +
		"# Keep this comment\n" +
		"enabled = false\n" +
		"preferred_format = \"m4a_or_opus\"\n"
	if err := os.WriteFile(path, []byte(initial), 0o600); err != nil {
		t.Fatalf("write initial config: %v", err)
	}

	yt := DefaultYouTubeConfig()
	yt.Enabled = true
	yt.PreferredFormat = "opus"
	yt.SearchLimit = 12
	yt.PreferOfficialMusic = false
	yt.RejectUnofficialLive = false
	yt.UseYouTubeMusicAPI = true
	if err := PatchYouTubeConfigFile(path, yt); err != nil {
		t.Fatalf("PatchYouTubeConfigFile: %v", err)
	}

	raw, err := os.ReadFile(path)
	if err != nil {
		t.Fatalf("read patched config: %v", err)
	}
	text := string(raw)
	if !strings.Contains(text, "# Leading comment") || !strings.Contains(text, "# Keep this comment") {
		t.Fatalf("expected comments preserved, got:\n%s", text)
	}
	loaded, err := Load(path)
	if err != nil {
		t.Fatalf("Load patched config: %v", err)
	}
	if !loaded.YouTube.Enabled || loaded.YouTube.PreferredFormat != "opus" || loaded.YouTube.SearchLimit != 12 {
		t.Fatalf("unexpected loaded YouTube config: %+v", loaded.YouTube)
	}
	if loaded.YouTube.PreferOfficialMusic || loaded.YouTube.RejectUnofficialLive || !loaded.YouTube.UseYouTubeMusicAPI {
		t.Fatalf("unexpected M24 YouTube flags after reload: %+v", loaded.YouTube)
	}
	if !loaded.Library.AutoPromote || loaded.Library.AutoPromoteMaxTotalBytes != 21474836480 {
		t.Fatalf("expected [library] preserved, got: %+v", loaded.Library)
	}
}
