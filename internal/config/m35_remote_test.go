package config

import (
	"os"
	"path/filepath"
	"strings"
	"testing"
)

func TestM35RemoteConfigDefaultsAreInert(t *testing.T) {
	t.Parallel()

	cfg := DefaultConfig()
	cfg.Normalize()
	if cfg.Remote.Enabled {
		t.Fatalf("remote control must be disabled by default")
	}
	if cfg.Remote.Bind != DefaultRemoteAddr {
		t.Fatalf("remote.bind = %q, want %q", cfg.Remote.Bind, DefaultRemoteAddr)
	}
	if cfg.Remote.AllowLAN || cfg.Remote.AllowWildcardBind {
		t.Fatalf("remote allow_lan / allow_wildcard_bind must default to false")
	}
	if cfg.Remote.TicketTTLSeconds != DefaultRemoteTicketTTLSeconds {
		t.Fatalf("remote.ticket_ttl_seconds = %d, want %d", cfg.Remote.TicketTTLSeconds, DefaultRemoteTicketTTLSeconds)
	}
	if err := cfg.Validate(); err != nil {
		t.Fatalf("default config must validate: %v", err)
	}
}

func TestM35RemoteConfigValidation(t *testing.T) {
	t.Parallel()

	base := func() RemoteConfig {
		c := DefaultRemoteConfig()
		c.Enabled = true
		return c
	}

	tests := []struct {
		name    string
		mutate  func(*RemoteConfig)
		wantErr string
	}{
		{name: "loopback", mutate: func(c *RemoteConfig) {}},
		{name: "loopback localhost", mutate: func(c *RemoteConfig) { c.Bind = "localhost:17425" }},
		{name: "bind malformed", mutate: func(c *RemoteConfig) { c.Bind = "not-an-address" }, wantErr: "remote.bind"},
		{name: "non loopback without allow_lan", mutate: func(c *RemoteConfig) { c.Bind = "192.168.1.10:17425" }, wantErr: "requires remote.allow_lan"},
		{name: "non loopback with allow_lan", mutate: func(c *RemoteConfig) { c.Bind = "192.168.1.10:17425"; c.AllowLAN = true }},
		{name: "wildcard without flags", mutate: func(c *RemoteConfig) { c.Bind = "0.0.0.0:17425" }, wantErr: "wildcard bind requires"},
		{name: "wildcard with allow_lan only", mutate: func(c *RemoteConfig) { c.Bind = "0.0.0.0:17425"; c.AllowLAN = true }, wantErr: "wildcard bind requires"},
		{name: "wildcard fully allowed", mutate: func(c *RemoteConfig) { c.Bind = "0.0.0.0:17425"; c.AllowLAN = true; c.AllowWildcardBind = true }},
		{name: "wildcard flag without allow_lan", mutate: func(c *RemoteConfig) { c.AllowWildcardBind = true }, wantErr: "allow_wildcard_bind requires"},
		{name: "tls cert only", mutate: func(c *RemoteConfig) { c.TLSCert = "/tmp/cert.pem" }, wantErr: "must be set together"},
		{name: "tls key only", mutate: func(c *RemoteConfig) { c.TLSKey = "/tmp/key.pem" }, wantErr: "must be set together"},
		{name: "timeout too small", mutate: func(c *RemoteConfig) { c.RequestTimeoutSeconds = 1 }, wantErr: "request_timeout_seconds"},
		{name: "body too small", mutate: func(c *RemoteConfig) { c.MaxBodyBytes = 12 }, wantErr: "max_body_bytes"},
		{name: "body too large", mutate: func(c *RemoteConfig) { c.MaxBodyBytes = MaxRemoteBodyBytes + 1 }, wantErr: "max_body_bytes"},
		{name: "rate zero", mutate: func(c *RemoteConfig) { c.RequestsPerSecond = 0 }, wantErr: "requests_per_second"},
		{name: "burst zero", mutate: func(c *RemoteConfig) { c.RequestsBurst = 0 }, wantErr: "requests_burst"},
		{name: "auth budget zero", mutate: func(c *RemoteConfig) { c.AuthFailuresPerMinute = 0 }, wantErr: "auth_failures_per_minute"},
		{name: "ttl too short", mutate: func(c *RemoteConfig) { c.TicketTTLSeconds = 30 }, wantErr: "ticket_ttl_seconds"},
		{name: "ttl too long", mutate: func(c *RemoteConfig) { c.TicketTTLSeconds = 3600 }, wantErr: "ticket_ttl_seconds"},
		{name: "streams zero", mutate: func(c *RemoteConfig) { c.MaxStreams = 0 }, wantErr: "max_streams"},
		{name: "per client above total", mutate: func(c *RemoteConfig) { c.MaxStreamsPerClient = c.MaxStreams + 1 }, wantErr: "max_streams_per_client"},
		{name: "audit retention too small", mutate: func(c *RemoteConfig) { c.AuditRetention = 1 }, wantErr: "audit_retention"},
		{name: "bad cidr", mutate: func(c *RemoteConfig) { c.AllowCIDRs = []string{"not-a-cidr"} }, wantErr: "allow_cidrs"},
		{name: "bad host", mutate: func(c *RemoteConfig) { c.AllowedHosts = []string{"bad host/path"} }, wantErr: "allowed_hosts"},
	}
	for _, tc := range tests {
		tc := tc
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			c := base()
			tc.mutate(&c)
			err := c.Validate()
			if tc.wantErr == "" {
				if err != nil {
					t.Fatalf("unexpected error: %v", err)
				}
				return
			}
			if err == nil || !strings.Contains(err.Error(), tc.wantErr) {
				t.Fatalf("error = %v, want substring %q", err, tc.wantErr)
			}
		})
	}
}

func TestM35RemoteDisabledIsInert(t *testing.T) {
	t.Parallel()

	// A disabled console ignores semantic values entirely; only the structural
	// bind field is checked, so an old config with unusual values cannot brick
	// the daemon.
	c := RemoteConfig{
		Enabled:               false,
		Bind:                  "127.0.0.1:17425",
		TicketTTLSeconds:      1,
		MaxStreams:            -4,
		AuthFailuresPerMinute: 0,
	}
	if err := c.Validate(); err != nil {
		t.Fatalf("disabled remote config must be inert: %v", err)
	}
}

func TestM35RemoteNormalizeAndLoad(t *testing.T) {
	t.Parallel()

	var c RemoteConfig
	c.Normalize()
	if c.Bind != DefaultRemoteAddr || c.RequestTimeoutSeconds != DefaultRemoteRequestTimeoutSeconds ||
		c.MaxBodyBytes != DefaultRemoteMaxBodyBytes || c.TicketTTLSeconds != DefaultRemoteTicketTTLSeconds ||
		c.MaxStreams != DefaultRemoteMaxStreams || c.AuditRetention != DefaultRemoteAuditRetention {
		t.Fatalf("normalize did not fill defaults: %+v", c)
	}
	c.AllowCIDRs = []string{" 192.168.0.0/16 ", "", "192.168.0.0/16"}
	c.AllowedHosts = []string{" NAS.Local ", "", "nas.local"}
	c.Normalize()
	if len(c.AllowCIDRs) != 1 || c.AllowCIDRs[0] != "192.168.0.0/16" {
		t.Fatalf("allow_cidrs not normalized: %#v", c.AllowCIDRs)
	}
	if len(c.AllowedHosts) != 1 || c.AllowedHosts[0] != "nas.local" {
		t.Fatalf("allowed_hosts not normalized: %#v", c.AllowedHosts)
	}

	dir := t.TempDir()
	path := filepath.Join(dir, "config.toml")
	body := `
[remote]
enabled = true
bind = "127.0.0.1:17425"
allow_lan = false
ticket_ttl_seconds = 120
allowed_hosts = ["my-nas.local"]
`
	if err := os.WriteFile(path, []byte(body), 0o600); err != nil {
		t.Fatalf("write config: %v", err)
	}
	cfg, err := Load(path)
	if err != nil {
		t.Fatalf("Load: %v", err)
	}
	if !cfg.Remote.Enabled || cfg.Remote.TicketTTLSeconds != 120 {
		t.Fatalf("remote section not loaded: %+v", cfg.Remote)
	}
	if len(cfg.Remote.AllowedHosts) != 1 || cfg.Remote.AllowedHosts[0] != "my-nas.local" {
		t.Fatalf("allowed_hosts not loaded: %#v", cfg.Remote.AllowedHosts)
	}
	if cfg.Remote.MaxBodyBytes != DefaultRemoteMaxBodyBytes {
		t.Fatalf("normalize defaults not applied on Load: %+v", cfg.Remote)
	}
}

func TestM35RemoteLoadRejectsLANWithoutLoopback(t *testing.T) {
	t.Parallel()

	dir := t.TempDir()
	path := filepath.Join(dir, "config.toml")
	body := `
[remote]
enabled = true
bind = "192.168.1.10:17425"
`
	if err := os.WriteFile(path, []byte(body), 0o600); err != nil {
		t.Fatalf("write config: %v", err)
	}
	if _, err := Load(path); err == nil || !strings.Contains(err.Error(), "remote.bind") {
		t.Fatalf("Load error = %v, want remote.bind rejection", err)
	}
}
