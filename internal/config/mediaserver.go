package config

import (
	"encoding/base64"
	"fmt"
	"net"
	"net/netip"
	"strings"
)

// Core M34 media-server defaults. The server is enabled by default so the
// desktop client can cast to Chromecast/Google TV; it stays read-only,
// LAN-gated, and the media/art faces stay tokenless. Set
// [mediaserver] enabled = false to turn the whole surface off.
const (
	// DefaultMediaServerAddr is the default media-server HTTP bind (LAN, ephemeral
	// port so several daemons on one host never collide; the status RPC reports
	// the bound port).
	DefaultMediaServerAddr = "0.0.0.0:0"
	// DefaultMediaServerUsername is the Subsonic-compatible username.
	DefaultMediaServerUsername = "peerpolis"
	// DefaultMediaServerMaxStreams bounds concurrent media streams per daemon.
	DefaultMediaServerMaxStreams = 64
	// DefaultMediaServerMaxStreamsPerClient bounds concurrent streams per source IP.
	DefaultMediaServerMaxStreamsPerClient = 4
	// DefaultMediaServerMaxAPIRequestsPerClient bounds concurrent browse requests per source IP.
	DefaultMediaServerMaxAPIRequestsPerClient = 8
	// DefaultMediaServerArtMaxBytes caps a real album image; larger art falls back
	// to the generated placeholder.
	DefaultMediaServerArtMaxBytes int64 = 8 << 20
	// MaxMediaServerArtBytes is the hard upper bound accepted from configuration.
	MaxMediaServerArtBytes int64 = 64 << 20
	// MediaServerSealedPrefix marks the reversible (AES-256-GCM) password blob.
	MediaServerSealedPrefix = "v1:"
)

// MediaServerConfig configures the opt-in DLNA/UPnP AV and Subsonic-compatible
// media-server faces (Core M34). All fields are restart-only: the listener and
// the credential are resolved once at startup.
type MediaServerConfig struct {
	// Enabled is the single disable switch. When false nothing binds and nothing
	// is announced.
	Enabled bool `toml:"enabled"`
	// Bind is the HTTP listen address for both protocol faces.
	Bind string `toml:"bind"`
	// AllowLAN enables the local-network peer gate. A non-loopback bind requires it.
	AllowLAN bool `toml:"allow_lan"`
	// DLNA enables UPnP/SSDP discovery + ContentDirectory browse. Requires AllowLAN.
	DLNA bool `toml:"dlna"`
	// Subsonic enables the /rest Subsonic-compatible subset.
	Subsonic bool `toml:"subsonic"`
	// Username is the Subsonic username and the AEAD additional-data component.
	Username string `toml:"username"`
	// PasswordSealed is the reversibly sealed media password: "v1:" + base64url(nonce||ciphertext).
	// It is never logged and never returned by any RPC.
	PasswordSealed string `toml:"password_sealed"`
	// KeyFile overrides the AES key file path (default <config dir>/mediaserver.key).
	KeyFile string `toml:"key_file"`
	// DisplayName is the DLNA friendly name; empty means "PeerPolis (<hostname>)".
	DisplayName string `toml:"display_name"`
	// AllowCIDRs are extra CIDRs accepted beyond loopback/RFC1918/ULA/link-local.
	AllowCIDRs []string `toml:"allow_cidrs"`
	// MaxStreams bounds concurrent media streams per daemon.
	MaxStreams int `toml:"max_streams"`
	// MaxStreamsPerClient bounds concurrent media streams per source IP.
	MaxStreamsPerClient int `toml:"max_streams_per_client"`
	// MaxAPIRequestsPerClient bounds concurrent browse/API requests per source IP.
	MaxAPIRequestsPerClient int `toml:"max_api_requests_per_client"`
	// ArtMaxBytes caps a served album image; larger art uses the placeholder.
	ArtMaxBytes int64 `toml:"art_max_bytes"`
}

// DefaultMediaServerConfig returns the casting-ready defaults: enabled, bound
// to the LAN and gated to loopback/RFC1918/ULA/link-local peers. The DLNA face
// stays off (Chromecast only needs the HTTP media/art faces).
func DefaultMediaServerConfig() MediaServerConfig {
	return MediaServerConfig{
		Enabled:                 true,
		Bind:                    DefaultMediaServerAddr,
		AllowLAN:                true,
		DLNA:                    false,
		Subsonic:                true,
		Username:                DefaultMediaServerUsername,
		PasswordSealed:          "",
		KeyFile:                 "",
		DisplayName:             "",
		AllowCIDRs:              []string{},
		MaxStreams:              DefaultMediaServerMaxStreams,
		MaxStreamsPerClient:     DefaultMediaServerMaxStreamsPerClient,
		MaxAPIRequestsPerClient: DefaultMediaServerMaxAPIRequestsPerClient,
		ArtMaxBytes:             DefaultMediaServerArtMaxBytes,
	}
}

// Normalize fills media-server defaults without rewriting the user's file.
func (c *MediaServerConfig) Normalize() {
	if strings.TrimSpace(c.Bind) == "" {
		c.Bind = DefaultMediaServerAddr
	}
	if strings.TrimSpace(c.Username) == "" {
		c.Username = DefaultMediaServerUsername
	}
	if c.MaxStreams <= 0 {
		c.MaxStreams = DefaultMediaServerMaxStreams
	}
	if c.MaxStreamsPerClient <= 0 {
		c.MaxStreamsPerClient = DefaultMediaServerMaxStreamsPerClient
	}
	if c.MaxAPIRequestsPerClient <= 0 {
		c.MaxAPIRequestsPerClient = DefaultMediaServerMaxAPIRequestsPerClient
	}
	if c.ArtMaxBytes <= 0 {
		c.ArtMaxBytes = DefaultMediaServerArtMaxBytes
	}
	c.AllowCIDRs = normalizeCIDRStrings(c.AllowCIDRs)
}

// normalizeCIDRStrings trims and de-duplicates CIDR strings in order.
func normalizeCIDRStrings(in []string) []string {
	if len(in) == 0 {
		return []string{}
	}
	out := make([]string, 0, len(in))
	seen := make(map[string]struct{}, len(in))
	for _, raw := range in {
		trimmed := strings.TrimSpace(raw)
		if trimmed == "" {
			continue
		}
		if _, ok := seen[trimmed]; ok {
			continue
		}
		seen[trimmed] = struct{}{}
		out = append(out, trimmed)
	}
	return out
}

// Validate rejects media-server configurations that cannot be served safely or
// at all. A disabled media server is inert and only its structural fields are
// checked.
func (c MediaServerConfig) Validate() error {
	host, _, err := net.SplitHostPort(strings.TrimSpace(c.Bind))
	if err != nil {
		return fmt.Errorf("mediaserver.bind %q: %w", c.Bind, err)
	}
	if host == "" && !c.AllowLAN {
		return fmt.Errorf("mediaserver.bind %q: wildcard bind requires mediaserver.allow_lan", c.Bind)
	}
	if !c.Enabled {
		return nil
	}
	if !c.AllowLAN {
		if err := validateMediaServerLoopbackHost(host); err != nil {
			return err
		}
	}
	if c.DLNA && !c.AllowLAN {
		return fmt.Errorf("mediaserver.dlna requires mediaserver.allow_lan: a loopback LOCATION is unreachable by a TV")
	}
	if !c.DLNA && !c.Subsonic {
		return fmt.Errorf("mediaserver: at least one of dlna or subsonic must be enabled")
	}
	if name := strings.TrimSpace(c.Username); name == "" || len(name) > 64 || !isMediaServerUsername(name) {
		return fmt.Errorf("mediaserver.username %q: must match [A-Za-z0-9._-]{1,64}", c.Username)
	}
	if sealed := strings.TrimSpace(c.PasswordSealed); sealed != "" {
		if err := validateMediaServerSealed(sealed); err != nil {
			return err
		}
	}
	if c.MaxStreams < 1 || c.MaxStreams > 1024 {
		return fmt.Errorf("mediaserver.max_streams %d: must be within 1..1024", c.MaxStreams)
	}
	if c.MaxStreamsPerClient < 1 || c.MaxStreamsPerClient > c.MaxStreams {
		return fmt.Errorf("mediaserver.max_streams_per_client %d: must be within 1..max_streams (%d)", c.MaxStreamsPerClient, c.MaxStreams)
	}
	if c.MaxAPIRequestsPerClient < 1 || c.MaxAPIRequestsPerClient > 256 {
		return fmt.Errorf("mediaserver.max_api_requests_per_client %d: must be within 1..256", c.MaxAPIRequestsPerClient)
	}
	if c.ArtMaxBytes < 0 || c.ArtMaxBytes > MaxMediaServerArtBytes {
		return fmt.Errorf("mediaserver.art_max_bytes %d: must be within 0..%d", c.ArtMaxBytes, MaxMediaServerArtBytes)
	}
	for _, raw := range c.AllowCIDRs {
		if _, err := netip.ParsePrefix(strings.TrimSpace(raw)); err != nil {
			return fmt.Errorf("mediaserver.allow_cidrs %q: %w", raw, err)
		}
	}
	return nil
}

// validateMediaServerLoopbackHost enforces the loopback-only bind contract.
func validateMediaServerLoopbackHost(host string) error {
	if host == "" {
		return fmt.Errorf("mediaserver.bind: wildcard bind requires mediaserver.allow_lan")
	}
	if strings.EqualFold(host, "localhost") {
		return nil
	}
	ip := net.ParseIP(host)
	if ip == nil || !ip.IsLoopback() {
		return fmt.Errorf("mediaserver.bind %q: non-loopback bind requires mediaserver.allow_lan", host)
	}
	return nil
}

// isMediaServerUsername reports whether name matches [A-Za-z0-9._-]{1,64}.
func isMediaServerUsername(name string) bool {
	if name == "" || len(name) > 64 {
		return false
	}
	for i := 0; i < len(name); i++ {
		c := name[i]
		switch {
		case c >= 'a' && c <= 'z', c >= 'A' && c <= 'Z', c >= '0' && c <= '9':
		case c == '.', c == '_', c == '-':
		default:
			return false
		}
	}
	return true
}

// validateMediaServerSealed structurally validates a "v1:" password blob. The AEAD
// open itself happens at startup, where the key is available.
func validateMediaServerSealed(sealed string) error {
	if !strings.HasPrefix(sealed, MediaServerSealedPrefix) {
		return fmt.Errorf("mediaserver.password_sealed: must start with %q", MediaServerSealedPrefix)
	}
	raw, err := base64.RawURLEncoding.DecodeString(strings.TrimPrefix(sealed, MediaServerSealedPrefix))
	if err != nil {
		return fmt.Errorf("mediaserver.password_sealed: invalid base64url payload: %w", err)
	}
	// 12-byte nonce + ciphertext (>= 16-byte GCM tag).
	if len(raw) < 12+16 {
		return fmt.Errorf("mediaserver.password_sealed: payload too short")
	}
	return nil
}
