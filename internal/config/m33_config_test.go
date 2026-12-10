package config

import (
	"os"
	"path/filepath"
	"strings"
	"testing"
)

// TestM33ConfigBackwardCompatibility: a pre-M33 config.toml must load unchanged
// and keep every new control disabled, so an upgrade never changes behaviour.
func TestM33ConfigBackwardCompatibility(t *testing.T) {
	dir := t.TempDir()
	path := filepath.Join(dir, "config.toml")
	legacy := `
[listen]
grpc_addr = "127.0.0.1:17421"
http_stream_addr = "127.0.0.1:17420"

[bandwidth]
max_upload_bytes_per_sec = 0
max_download_bytes_per_sec = 0

[network]
port_mapping = "off"

[data_plane]
enable_public_dht = true
enable_public_trackers = true
`
	if err := os.WriteFile(path, []byte(legacy), 0o600); err != nil {
		t.Fatalf("write legacy config: %v", err)
	}
	cfg, err := Load(path)
	if err != nil {
		t.Fatalf("load legacy config: %v", err)
	}
	if cfg.Network.Proxy.Enabled {
		t.Fatal("m33 proxy must default to disabled")
	}
	if cfg.Network.Proxy.KillSwitch {
		t.Fatal("m33 kill switch must default to disabled")
	}
	if cfg.Network.Filter.Mode != "off" {
		t.Fatalf("m33 filter mode = %q, want off", cfg.Network.Filter.Mode)
	}
	if cfg.Transfer.OpenQueue.MaxWaitMS != DefaultOpenQueueMaxWaitMS {
		t.Fatalf("m33 queue wait = %d, want %d", cfg.Transfer.OpenQueue.MaxWaitMS, DefaultOpenQueueMaxWaitMS)
	}
	if cfg.Transfer.OpenQueue.MaxDepth != DefaultOpenQueueMaxDepth {
		t.Fatalf("m33 queue depth = %d, want %d", cfg.Transfer.OpenQueue.MaxDepth, DefaultOpenQueueMaxDepth)
	}
	if cfg.Transfer.SeedGoals.Enabled {
		t.Fatal("m33 seed goals must default to disabled")
	}
	if cfg.Transfer.Limits.PerPeerUploadBps != 0 || cfg.Transfer.Limits.PerTransferDownloadBps != 0 {
		t.Fatal("m33 transfer limits must default to unlimited")
	}
	if cfg.Network.Proxy.HealthIntervalSeconds != DefaultProxyHealthIntervalSeconds {
		t.Fatalf("m33 health interval = %d", cfg.Network.Proxy.HealthIntervalSeconds)
	}
}

// TestM33ConfigValidationMatrix covers every new key: accepted shapes and the
// snapshots that must fail closed.
func TestM33ConfigValidationMatrix(t *testing.T) {
	validCIDRFile := filepath.Join(t.TempDir(), "cidrs.txt")
	if err := os.WriteFile(validCIDRFile, []byte("203.0.113.0/24\n"), 0o600); err != nil {
		t.Fatalf("write cidr file: %v", err)
	}
	loosePasswordFile := filepath.Join(t.TempDir(), "loose.txt")
	if err := os.WriteFile(loosePasswordFile, []byte("secret\n"), 0o644); err != nil {
		t.Fatalf("write loose password file: %v", err)
	}
	strictPasswordFile := filepath.Join(t.TempDir(), "strict.txt")
	if err := os.WriteFile(strictPasswordFile, []byte("secret\n"), 0o600); err != nil {
		t.Fatalf("write strict password file: %v", err)
	}

	base := func() Config {
		cfg := DefaultConfig()
		cfg.Normalize()
		return cfg
	}

	tests := []struct {
		name    string
		mutate  func(*Config)
		wantErr string
	}{
		{
			name:   "proxy disabled by default",
			mutate: func(c *Config) {},
		},
		{
			name: "proxy enabled needs a url",
			mutate: func(c *Config) {
				c.Network.Proxy.Enabled = true
			},
			wantErr: "network.proxy.url",
		},
		{
			name: "proxy rejects inline credentials",
			mutate: func(c *Config) {
				c.Network.Proxy.Enabled = true
				c.Network.Proxy.URL = "socks5://user:pass@127.0.0.1:1080"
			},
			wantErr: "inline credentials",
		},
		{
			name: "proxy rejects https",
			mutate: func(c *Config) {
				c.Network.Proxy.Enabled = true
				c.Network.Proxy.URL = "https://127.0.0.1:8443"
			},
			wantErr: "scheme",
		},
		{
			name: "kill switch requires an enabled proxy",
			mutate: func(c *Config) {
				c.Network.Proxy.KillSwitch = true
			},
			wantErr: "kill_switch",
		},
		{
			name: "socks5 proxy with kill switch is valid",
			mutate: func(c *Config) {
				c.Network.Proxy.Enabled = true
				c.Network.Proxy.URL = "socks5h://127.0.0.1:9050"
				c.Network.Proxy.KillSwitch = true
				c.Network.Proxy.PasswordFile = strictPasswordFile
			},
		},
		{
			name: "password file must not be world readable",
			mutate: func(c *Config) {
				c.Network.Proxy.Enabled = true
				c.Network.Proxy.URL = "socks5://127.0.0.1:1080"
				c.Network.Proxy.PasswordFile = loosePasswordFile
			},
			wantErr: "group/world readable",
		},
		{
			name: "filter mode is validated",
			mutate: func(c *Config) {
				c.Network.Filter.Mode = "bogus"
			},
			wantErr: "network.filter.mode",
		},
		{
			name: "filter needs entries when active",
			mutate: func(c *Config) {
				c.Network.Filter.Mode = "deny"
			},
			wantErr: "at least one CIDR",
		},
		{
			name: "filter rejects a bad CIDR",
			mutate: func(c *Config) {
				c.Network.Filter.Mode = "deny"
				c.Network.Filter.CIDRs = []string{"not-a-cidr"}
			},
			wantErr: "network.filter.cidrs",
		},
		{
			name: "filter accepts a file",
			mutate: func(c *Config) {
				c.Network.Filter.Mode = "deny"
				c.Network.Filter.File = validCIDRFile
			},
		},
		{
			name: "filter rejects a missing file",
			mutate: func(c *Config) {
				c.Network.Filter.Mode = "deny"
				c.Network.Filter.File = filepath.Join(t.TempDir(), "absent.txt")
			},
			wantErr: "network.filter.file",
		},
		{
			name: "transfer upload floor is enforced",
			mutate: func(c *Config) {
				c.Transfer.Limits.PerPeerUploadBps = 1024
			},
			wantErr: "16 KiB",
		},
		{
			name: "plane upload floor is enforced",
			mutate: func(c *Config) {
				c.Transfer.Limits.PrivateUploadBps = 4096
			},
			wantErr: "16 KiB",
		},
		{
			name: "transfer limits accept the floor",
			mutate: func(c *Config) {
				c.Transfer.Limits.PerPeerUploadBps = 16 * 1024
				c.Transfer.Limits.PublicDownloadBps = 1024 * 1024
			},
		},
		{
			name: "open queue wait is bounded",
			mutate: func(c *Config) {
				c.Transfer.OpenQueue.MaxWaitMS = MaxOpenQueueMaxWaitMS + 1
			},
			wantErr: "max_wait_ms",
		},
		{
			name: "open queue depth is bounded",
			mutate: func(c *Config) {
				c.Transfer.OpenQueue.MaxDepth = MaxOpenQueueMaxDepth + 1
			},
			wantErr: "max_depth",
		},
		{
			name: "seed goal mode is validated",
			mutate: func(c *Config) {
				c.Transfer.SeedGoals.Mode = "sometimes"
			},
			wantErr: "seed_goals.mode",
		},
		{
			name: "enabled seed goal needs a threshold",
			mutate: func(c *Config) {
				c.Transfer.SeedGoals.Enabled = true
			},
			wantErr: "ratio > 0 or time_seconds > 0",
		},
		{
			name: "both mode needs both thresholds",
			mutate: func(c *Config) {
				c.Transfer.SeedGoals.Enabled = true
				c.Transfer.SeedGoals.Mode = "both"
				c.Transfer.SeedGoals.Ratio = 2
			},
			wantErr: "mode both",
		},
		{
			name: "valid seed goal",
			mutate: func(c *Config) {
				c.Transfer.SeedGoals.Enabled = true
				c.Transfer.SeedGoals.Mode = "either"
				c.Transfer.SeedGoals.Ratio = 2
				c.Transfer.SeedGoals.TimeSeconds = 86400
			},
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			cfg := base()
			tc.mutate(&cfg)
			cfg.Normalize()
			err := cfg.Validate()
			if tc.wantErr == "" {
				if err != nil {
					t.Fatalf("unexpected error: %v", err)
				}
				return
			}
			if err == nil {
				t.Fatalf("expected an error containing %q", tc.wantErr)
			}
			if !strings.Contains(err.Error(), tc.wantErr) {
				t.Fatalf("error %q does not contain %q", err, tc.wantErr)
			}
		})
	}
}

// TestM33ConfigRoundTrip proves the new sections survive Save/Load with the
// same values and that Save never gains a plaintext credential field.
func TestM33ConfigRoundTrip(t *testing.T) {
	cfg := DefaultConfig()
	cfg.Network.Proxy.Enabled = true
	cfg.Network.Proxy.URL = "socks5://127.0.0.1:1080"
	cfg.Network.Proxy.KillSwitch = true
	secretFile := filepath.Join(t.TempDir(), "proxy-secret")
	if err := os.WriteFile(secretFile, []byte("s3cret\n"), 0o600); err != nil {
		t.Fatalf("write proxy secret: %v", err)
	}
	cfg.Network.Proxy.PasswordFile = secretFile
	cfg.Network.Filter.Mode = "deny"
	cfg.Network.Filter.CIDRs = []string{"203.0.113.0/24"}
	cfg.Transfer.Limits.PerPeerDownloadBps = 512 * 1024
	cfg.Transfer.SeedGoals.Enabled = true
	cfg.Transfer.SeedGoals.Mode = "ratio"
	cfg.Transfer.SeedGoals.Ratio = 1.5
	cfg.Normalize()

	path := filepath.Join(t.TempDir(), "config.toml")
	if err := Save(path, cfg); err != nil {
		t.Fatalf("save config: %v", err)
	}
	raw, err := os.ReadFile(path)
	if err != nil {
		t.Fatalf("read saved config: %v", err)
	}
	if strings.Contains(string(raw), "password =") {
		t.Fatal("saved config contains a plaintext password field")
	}
	loaded, err := Load(path)
	if err != nil {
		t.Fatalf("reload config: %v", err)
	}
	if loaded.Network.Proxy.URL != cfg.Network.Proxy.URL || !loaded.Network.Proxy.KillSwitch {
		t.Fatalf("proxy round trip = %+v", loaded.Network.Proxy)
	}
	if loaded.Network.Filter.Mode != "deny" || len(loaded.Network.Filter.CIDRs) != 1 {
		t.Fatalf("filter round trip = %+v", loaded.Network.Filter)
	}
	if loaded.Transfer.Limits.PerPeerDownloadBps != 512*1024 {
		t.Fatalf("limit round trip = %d", loaded.Transfer.Limits.PerPeerDownloadBps)
	}
	if !loaded.Transfer.SeedGoals.Enabled || loaded.Transfer.SeedGoals.Ratio != 1.5 {
		t.Fatalf("seed goal round trip = %+v", loaded.Transfer.SeedGoals)
	}
}
