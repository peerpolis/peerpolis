package config

import (
	"os"
	"path/filepath"
	"strings"
	"testing"
)

func TestM30AuditConfigValidatesInterval(t *testing.T) {
	base := DefaultLibraryConfig()
	for _, tc := range []struct {
		seconds uint64
		valid   bool
	}{
		{0, true},
		{MinLibraryAuditIntervalSeconds, true},
		{MaxLibraryAuditIntervalSeconds, true},
		{1, false},
		{MinLibraryAuditIntervalSeconds - 1, false},
		{MaxLibraryAuditIntervalSeconds + 1, false},
	} {
		cfg := base
		cfg.AuditIntervalSeconds = tc.seconds
		err := cfg.Validate()
		if tc.valid && err != nil {
			t.Fatalf("interval %d rejected: %v", tc.seconds, err)
		}
		if !tc.valid && err == nil {
			t.Fatalf("interval %d accepted", tc.seconds)
		}
	}
}

func TestM30AuditPatchPreservesInterval(t *testing.T) {
	path := filepath.Join(t.TempDir(), "config.toml")
	const original = "[library]\naudit_interval_seconds = 3600\n"
	if err := os.WriteFile(path, []byte(original), 0o640); err != nil {
		t.Fatalf("write config: %v", err)
	}
	cfg := DefaultLibraryConfig()
	if err := PatchLibraryConfigFile(path, cfg); err != nil {
		t.Fatalf("PatchLibraryConfigFile: %v", err)
	}
	data, err := os.ReadFile(path)
	if err != nil {
		t.Fatalf("read config: %v", err)
	}
	text := string(data)
	if !strings.Contains(text, "audit_interval_seconds = 3600") {
		t.Fatalf("patch removed audit interval:\n%s", text)
	}
}
