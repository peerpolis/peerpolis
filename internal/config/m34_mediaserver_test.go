package config

import (
	"encoding/base64"
	"net"
	"os"
	"path/filepath"
	"strings"
	"testing"
)

// TestM34DefaultEnabledForCasting pins the casting-ready defaults: the desktop
// client can hand a track to a Chromecast without any manual [mediaserver] edit,
// while the surface stays LAN-gated and read-only.
func TestM34DefaultEnabledForCasting(t *testing.T) {
	cfg := DefaultConfig()
	ms := cfg.MediaServer
	if !ms.Enabled {
		t.Fatalf("media server must be enabled by default for casting")
	}
	if !ms.AllowLAN {
		t.Fatalf("allow_lan must default to true")
	}
	if ms.DLNA {
		t.Fatalf("dlna must default to false; Chromecast only needs HTTP")
	}
	if !ms.Subsonic {
		t.Fatalf("the Subsonic face should default on")
	}
	host, _, err := net.SplitHostPort(ms.Bind)
	if err != nil {
		t.Fatalf("default bind %q: %v", ms.Bind, err)
	}
	if ip := net.ParseIP(host); ip == nil || !ip.IsUnspecified() {
		t.Fatalf("default media-server bind %q is not a wildcard LAN bind", ms.Bind)
	}
	if ms.PasswordSealed != "" {
		t.Fatalf("default credential must be empty")
	}
	if err := cfg.MediaServer.Validate(); err != nil {
		t.Fatalf("default media-server config must validate: %v", err)
	}
	if DefaultMediaServerAddr != "0.0.0.0:0" {
		t.Fatalf("default media-server addr changed to %q", DefaultMediaServerAddr)
	}

	// The single disable switch still turns the whole surface inert.
	off := DefaultConfig()
	off.MediaServer.Enabled = false
	if err := off.MediaServer.Validate(); err != nil {
		t.Fatalf("disabled media server must validate: %v", err)
	}
}

// TestM34ConfigValidationMatrix covers every validation branch.
func TestM34ConfigValidationMatrix(t *testing.T) {
	base := func() MediaServerConfig {
		c := DefaultMediaServerConfig()
		c.Enabled = true
		// Keep the matrix on a loopback bind so each case exercises exactly the
		// field it names.
		c.AllowLAN = false
		c.Bind = "127.0.0.1:17424"
		return c
	}
	cases := []struct {
		name string
		cfg  MediaServerConfig
		want string
	}{
		{
			name: "dlna without allow_lan",
			cfg:  func() MediaServerConfig { c := base(); c.DLNA = true; return c }(),
			want: "requires mediaserver.allow_lan",
		},
		{
			name: "no faces enabled",
			cfg:  func() MediaServerConfig { c := base(); c.Subsonic = false; return c }(),
			want: "at least one of dlna or subsonic",
		},
		{
			name: "non-loopback bind without allow_lan",
			cfg:  func() MediaServerConfig { c := base(); c.Bind = "192.168.1.10:17424"; return c }(),
			want: "non-loopback bind requires",
		},
		{
			name: "wildcard bind without allow_lan",
			cfg:  func() MediaServerConfig { c := base(); c.Bind = "0.0.0.0:17424"; return c }(),
			want: "non-loopback bind requires",
		},
		{
			name: "malformed bind",
			cfg:  func() MediaServerConfig { c := base(); c.Bind = "not-an-address"; return c }(),
			want: "mediaserver.bind",
		},
		{
			name: "bad cidr",
			cfg:  func() MediaServerConfig { c := base(); c.AllowCIDRs = []string{"192.168.1.0/99"}; return c }(),
			want: "allow_cidrs",
		},
		{
			name: "per-client above global",
			cfg:  func() MediaServerConfig { c := base(); c.MaxStreams = 2; c.MaxStreamsPerClient = 3; return c }(),
			want: "max_streams_per_client",
		},
		{
			name: "zero global streams",
			cfg:  func() MediaServerConfig { c := base(); c.MaxStreams = 0; return c }(),
			want: "max_streams",
		},
		{
			name: "bad sealed payload",
			cfg:  func() MediaServerConfig { c := base(); c.PasswordSealed = "v1:zzzz"; return c }(),
			want: "password_sealed",
		},
		{
			name: "invalid username",
			cfg:  func() MediaServerConfig { c := base(); c.Username = "bad user!"; return c }(),
			want: "username",
		},
		{
			name: "art too large",
			cfg:  func() MediaServerConfig { c := base(); c.ArtMaxBytes = MaxMediaServerArtBytes + 1; return c }(),
			want: "art_max_bytes",
		},
		{
			name: "art negative",
			cfg:  func() MediaServerConfig { c := base(); c.ArtMaxBytes = -1; return c }(),
			want: "art_max_bytes",
		},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			err := tc.cfg.Validate()
			if err == nil {
				t.Fatalf("expected an error")
			}
			if !strings.Contains(err.Error(), tc.want) {
				t.Fatalf("error %q does not contain %q", err.Error(), tc.want)
			}
		})
	}

	// Valid combinations.
	valid := []MediaServerConfig{
		DefaultMediaServerConfig(),
		func() MediaServerConfig { c := base(); return c }(),
		func() MediaServerConfig {
			c := base()
			c.AllowLAN = true
			c.Bind = "0.0.0.0:17424"
			c.DLNA = true
			return c
		}(),
		func() MediaServerConfig {
			c := base()
			c.AllowLAN = true
			c.Bind = "192.168.1.10:17424"
			c.DLNA = true
			return c
		}(),
		func() MediaServerConfig { c := base(); c.AllowCIDRs = []string{"203.0.113.0/24"}; return c }(),
	}
	for i, cfg := range valid {
		if err := cfg.Validate(); err != nil {
			t.Fatalf("valid case %d rejected: %v", i, err)
		}
	}
}

// TestM34ConfigBackwardCompatibility proves a pre-M34 config loads unchanged and
// that unrelated tables keep their values.
func TestM34ConfigBackwardCompatibility(t *testing.T) {
	dir := t.TempDir()
	path := filepath.Join(dir, "config.toml")
	const pre = `# hand-written config, comments must survive
[library]
auto_promote = true
auto_promote_max_file_bytes = 1048576

[listen]
p2p_addrs = ["/ip4/127.0.0.1/tcp/0"]
`
	if err := os.WriteFile(path, []byte(pre), 0o600); err != nil {
		t.Fatalf("write config: %v", err)
	}
	cfg, err := Load(path)
	if err != nil {
		t.Fatalf("Load pre-M34 config: %v", err)
	}
	if !cfg.MediaServer.Enabled {
		t.Fatalf("media server should be enabled for a pre-M34 config (casting default)")
	}
	if cfg.MediaServer.Bind != DefaultMediaServerAddr {
		t.Fatalf("bind=%q, want default %q", cfg.MediaServer.Bind, DefaultMediaServerAddr)
	}
	if !cfg.Library.AutoPromote {
		t.Fatalf("library.auto_promote was not preserved")
	}
	if cfg.Library.AutoPromoteMaxFileBytes != 1048576 {
		t.Fatalf("library.auto_promote_max_file_bytes=%d", cfg.Library.AutoPromoteMaxFileBytes)
	}
	if len(cfg.Listen.P2PAddrs) != 1 || cfg.Listen.P2PAddrs[0] != "/ip4/127.0.0.1/tcp/0" {
		t.Fatalf("listen.p2p_addrs was not preserved: %v", cfg.Listen.P2PAddrs)
	}

	// Patching credentials preserves the hand-written file byte-for-byte around
	// the [mediaserver] table.
	// A structurally valid v1 payload is enough here: Patch validates the format,
	// while internal/api's own test covers the AES-GCM round-trip.
	sealed := "v1:" + base64.RawURLEncoding.EncodeToString(make([]byte, 32))
	if err := PatchMediaServerCredentials(path, "peerpolis", sealed, filepath.Join(dir, "mediaserver.key")); err != nil {
		t.Fatalf("PatchMediaServerCredentials: %v", err)
	}
	patched, err := os.ReadFile(path)
	if err != nil {
		t.Fatalf("read patched config: %v", err)
	}
	text := string(patched)
	for _, want := range []string{
		"# hand-written config, comments must survive",
		"[library]",
		"auto_promote = true",
		`[mediaserver]`,
		`username = "peerpolis"`,
		`password_sealed = "v1:`,
		`key_file = "`,
	} {
		if !strings.Contains(text, want) {
			t.Fatalf("patched config missing %q:\n%s", want, text)
		}
	}
	reloaded, err := Load(path)
	if err != nil {
		t.Fatalf("Load patched config: %v", err)
	}
	if reloaded.MediaServer.PasswordSealed == "" {
		t.Fatalf("password_sealed was not persisted")
	}
	if !reloaded.Library.AutoPromote {
		t.Fatalf("library configuration was lost while patching")
	}
}
