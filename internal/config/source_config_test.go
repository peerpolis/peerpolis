package config

import (
	"os"
	"path/filepath"
	"testing"
)

func TestSourceConfigDefaultsAndValidation(t *testing.T) {
	cfg := DefaultConfig()
	cfg.Source.Normalize()
	if err := cfg.Source.Validate(); err != nil {
		t.Fatalf("default source config invalid: %v", err)
	}
	if cfg.Source.Enabled {
		t.Fatalf("source role must default off")
	}
	if cfg.Source.Policy != "open" {
		t.Fatalf("default policy = %q", cfg.Source.Policy)
	}

	bad := DefaultConfig().Source
	bad.Policy = "everyone"
	bad.Normalize()
	if err := bad.Validate(); err == nil {
		t.Fatalf("expected invalid policy error")
	}
}

func TestSourceConfigTOMLRoundTrip(t *testing.T) {
	dir := t.TempDir()
	path := filepath.Join(dir, "config.toml")
	raw := `
[source]
enabled = true
policy = "allowlist"
allowlist = ["user-a"]
max_concurrent_fills = 2
queue_size = 8
requests_per_minute = 1
max_requests_per_day = 5
daily_budget_bytes = 1048576
daily_max_fills = 3
retention_seconds = 600
max_file_bytes = 2097152
max_cache_bytes = 4194304
fill_timeout_seconds = 120
`
	if err := os.WriteFile(path, []byte(raw), 0o600); err != nil {
		t.Fatalf("write config: %v", err)
	}
	cfg, err := Load(path)
	if err != nil {
		t.Fatalf("Load: %v", err)
	}
	if !cfg.Source.Enabled || cfg.Source.Policy != "allowlist" {
		t.Fatalf("unexpected source config: %+v", cfg.Source)
	}
	if len(cfg.Source.Allowlist) != 1 || cfg.Source.Allowlist[0] != "user-a" {
		t.Fatalf("allowlist = %v", cfg.Source.Allowlist)
	}
	if cfg.Source.MaxConcurrentFills != 2 || cfg.Source.QueueSize != 8 {
		t.Fatalf("bounds not loaded: %+v", cfg.Source)
	}
}
