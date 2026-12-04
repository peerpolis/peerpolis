package config

import (
	"os"
	"path/filepath"
	"strings"
	"testing"
)

func TestM16ConfigPortMappingDefaults(t *testing.T) {
	cfg := DefaultConfig()
	if cfg.Network.PortMapping != "auto" || cfg.Network.PortMappingLeaseSeconds != 3600 {
		t.Fatalf("defaults = (%q,%d), want (auto,3600)", cfg.Network.PortMapping, cfg.Network.PortMappingLeaseSeconds)
	}
}

func TestM16ConfigPortMappingNormalize(t *testing.T) {
	cases := []struct {
		in        NetworkConfig
		wantMode  string
		wantLease int
	}{
		{NetworkConfig{}, "auto", 3600},
		{NetworkConfig{PortMapping: " UPNP "}, "upnp", 3600},
		{NetworkConfig{PortMapping: "NATPMP", PortMappingLeaseSeconds: 120}, "natpmp", 120},
		{NetworkConfig{PortMapping: "off", PortMappingLeaseSeconds: 86400}, "off", 86400},
	}
	for _, tc := range cases {
		c := tc.in
		c.Normalize()
		if c.PortMapping != tc.wantMode || c.PortMappingLeaseSeconds != tc.wantLease {
			t.Fatalf("Normalize(%+v) = (%q,%d), want (%q,%d)", tc.in, c.PortMapping, c.PortMappingLeaseSeconds, tc.wantMode, tc.wantLease)
		}
		if err := c.Validate(); err != nil {
			t.Fatalf("Validate(%+v): %v", c, err)
		}
	}
}

func TestM16ConfigPortMappingValidation(t *testing.T) {
	for _, mode := range []string{"bogus", "garbage"} {
		c := DefaultConfig().Network
		c.PortMapping = mode
		c.Normalize()
		if err := c.Validate(); err == nil || !strings.Contains(err.Error(), "network.port_mapping") {
			t.Fatalf("Validate(mode=%q) = %v, want network.port_mapping error", mode, err)
		}
	}
	for _, lease := range []int{59, 86401, -5} {
		c := DefaultConfig().Network
		c.PortMappingLeaseSeconds = lease
		c.Normalize()
		if err := c.Validate(); err == nil || !strings.Contains(err.Error(), "port_mapping_lease_seconds") {
			t.Fatalf("Validate(lease=%d) = %v, want range error", lease, err)
		}
	}
}

func TestM16ConfigPortMappingLoad(t *testing.T) {
	dir := t.TempDir()
	path := filepath.Join(dir, "config.toml")
	if err := os.WriteFile(path, []byte("[network]\nport_mapping = \"off\"\nport_mapping_lease_seconds = 90\n"), 0o600); err != nil {
		t.Fatalf("write config: %v", err)
	}
	cfg, err := Load(path)
	if err != nil {
		t.Fatalf("Load: %v", err)
	}
	if cfg.Network.PortMapping != "off" || cfg.Network.PortMappingLeaseSeconds != 90 {
		t.Fatalf("loaded = (%q,%d)", cfg.Network.PortMapping, cfg.Network.PortMappingLeaseSeconds)
	}

	bad := filepath.Join(dir, "bad.toml")
	if err := os.WriteFile(bad, []byte("[network]\nport_mapping = \"bogus\"\n"), 0o600); err != nil {
		t.Fatalf("write bad config: %v", err)
	}
	if _, err := Load(bad); err == nil {
		t.Fatalf("Load accepted invalid port_mapping")
	}
}
