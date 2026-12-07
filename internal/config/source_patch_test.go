package config

import (
	"os"
	"path/filepath"
	"strings"
	"testing"
)

func TestPatchSourceConfigFilePreservesOtherContent(t *testing.T) {
	path := filepath.Join(t.TempDir(), "config.toml")
	initial := `# PeerPolis daemon config (user comment)
[storage]
pool_dir = "/srv/pool"

[source]
# source role is off by default
enabled = false
policy = "open"

[network]
enable_public_dht = true
`
	if err := os.WriteFile(path, []byte(initial), 0o600); err != nil {
		t.Fatalf("write config: %v", err)
	}
	cfg := SourceConfig{
		Enabled:                  true,
		Policy:                   "allowlist",
		Allowlist:                []string{"user-a", "user-b"},
		MaxFileBytes:             1 << 30,
		MaxConcurrentFills:       2,
		QueueSize:                8,
		RequestsPerMinute:        3,
		MaxRequestsPerDay:        40,
		DailyBudgetBytes:         5 << 30,
		DailyMaxFills:            10,
		RetentionSeconds:         3600,
		MaxCacheBytes:            2 << 30,
		FillTimeoutSeconds:       600,
		VerificationGraceSeconds: 120,
		HistoryRetentionSeconds:  86400,
		HistoryMaxEntries:        100,
	}
	cfg.Normalize()
	if err := cfg.Validate(); err != nil {
		t.Fatalf("validate: %v", err)
	}
	if err := PatchSourceConfigFile(path, cfg); err != nil {
		t.Fatalf("patch: %v", err)
	}
	raw, err := os.ReadFile(path)
	if err != nil {
		t.Fatalf("read: %v", err)
	}
	text := string(raw)
	for _, want := range []string{
		"# PeerPolis daemon config (user comment)",
		"[storage]",
		`pool_dir = "/srv/pool"`,
		"[network]",
		"enable_public_dht = true",
		"enabled = true",
		`policy = "allowlist"`,
		`allowlist = ["user-a", "user-b"]`,
		"max_file_bytes = 1073741824",
		"verification_grace_seconds = 120",
		"discover_global = false",
		"advertise_global = false",
	} {
		if !strings.Contains(text, want) {
			t.Fatalf("patched config missing %q:\n%s", want, text)
		}
	}
	loaded, err := Load(path)
	if err != nil {
		t.Fatalf("load: %v", err)
	}
	if !loaded.Source.Enabled || loaded.Source.Policy != "allowlist" || len(loaded.Source.Allowlist) != 2 {
		t.Fatalf("loaded source = %+v", loaded.Source)
	}
}

func TestPatchSourceConfigFileAppendsMissingTable(t *testing.T) {
	path := filepath.Join(t.TempDir(), "config.toml")
	if err := os.WriteFile(path, []byte("[network]\nenable_public_dht = false"), 0o600); err != nil {
		t.Fatalf("write config: %v", err)
	}
	cfg := SourceConfig{Enabled: false, Policy: "open"}
	cfg.Normalize()
	if err := PatchSourceConfigFile(path, cfg); err != nil {
		t.Fatalf("patch: %v", err)
	}
	raw, _ := os.ReadFile(path)
	text := string(raw)
	if !strings.Contains(text, "[source]") || !strings.Contains(text, "enabled = false") {
		t.Fatalf("source table not appended:\n%s", text)
	}
	if !strings.HasSuffix(text, "advertise_groups = []") {
		t.Fatalf("unexpected trailing newline/content:\n%s", text)
	}
}

func TestPatchSourceDiscoveryConfigFilePreservesPendingConfigKeys(t *testing.T) {
	path := filepath.Join(t.TempDir(), "config.toml")
	// Simulate a pending config.set: policy/limits already written to disk but
	// not yet applied to the running daemon.
	pending := SourceConfig{
		Enabled: true, Policy: "allowlist", Allowlist: []string{"user-a"},
		MaxFileBytes: 1 << 30, MaxConcurrentFills: 3, QueueSize: 9,
		RequestsPerMinute: 4, MaxRequestsPerDay: 50, DailyBudgetBytes: 2 << 30,
		DailyMaxFills: 11, RetentionSeconds: 7200, MaxCacheBytes: 1 << 30,
		FillTimeoutSeconds: 900, VerificationGraceSeconds: 240,
		HistoryRetentionSeconds: 86400, HistoryMaxEntries: 500,
	}
	pending.Normalize()
	if err := PatchSourceConfigFile(path, pending); err != nil {
		t.Fatalf("seed pending config: %v", err)
	}
	settings := SourceDiscoverySettings{DiscoverGlobal: true, DiscoveryGroups: []string{"g1"}}
	if err := PatchSourceDiscoveryConfigFile(path, settings); err != nil {
		t.Fatalf("patch discovery: %v", err)
	}
	loaded, err := Load(path)
	if err != nil {
		t.Fatalf("load: %v", err)
	}
	if !loaded.Source.Enabled || loaded.Source.Policy != "allowlist" ||
		loaded.Source.MaxConcurrentFills != 3 || loaded.Source.QueueSize != 9 ||
		len(loaded.Source.Allowlist) != 1 || loaded.Source.Allowlist[0] != "user-a" {
		t.Fatalf("pending config keys were reverted: %+v", loaded.Source)
	}
	if !loaded.Source.DiscoverGlobal || len(loaded.Source.DiscoveryGroups) != 1 ||
		loaded.Source.DiscoveryGroups[0] != "g1" || loaded.Source.AdvertiseGlobal {
		t.Fatalf("discovery keys not patched: %+v", loaded.Source)
	}
}
