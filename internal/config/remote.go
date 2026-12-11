package config

import (
	"fmt"
	"net"
	"net/netip"
	"strings"
)

// Core M35 remote-control defaults. The remote-control console is a separate,
// opt-in HTTP surface: every default keeps it inert and loopback-only.
const (
	// DefaultRemoteAddr is the default control-console HTTP bind (loopback only).
	DefaultRemoteAddr = "127.0.0.1:17425"
	// DefaultRemoteRequestTimeoutSeconds bounds one control request end to end.
	DefaultRemoteRequestTimeoutSeconds = 30
	// DefaultRemoteMaxBodyBytes caps a JSON request body (16 KiB).
	DefaultRemoteMaxBodyBytes = 16384
	// DefaultRemoteRequestsPerSecond is the per-token/per-IP request budget.
	DefaultRemoteRequestsPerSecond = 10
	// DefaultRemoteRequestsBurst is the per-token/per-IP burst allowance.
	DefaultRemoteRequestsBurst = 20
	// DefaultRemoteAuthFailuresPerMinute is the per-IP failed-auth budget.
	DefaultRemoteAuthFailuresPerMinute = 10
	// DefaultRemoteTicketTTLSeconds is the stream-ticket lifetime (5 minutes).
	DefaultRemoteTicketTTLSeconds = 300
	// DefaultRemoteMaxStreams bounds concurrent control-console audio streams.
	DefaultRemoteMaxStreams = 8
	// DefaultRemoteMaxStreamsPerClient bounds concurrent streams per source IP.
	DefaultRemoteMaxStreamsPerClient = 2
	// DefaultRemoteAuditRetention is how many audit rows are kept.
	DefaultRemoteAuditRetention = 1000

	// MinRemoteTicketTTLSeconds is the shortest accepted stream-ticket lifetime.
	MinRemoteTicketTTLSeconds = 60
	// MaxRemoteTicketTTLSeconds is the longest accepted stream-ticket lifetime.
	MaxRemoteTicketTTLSeconds = 900
	// MaxRemoteBodyBytes is the hard upper bound accepted from configuration.
	MaxRemoteBodyBytes = 1 << 20
	// MaxRemoteStreams is the hard upper bound on concurrent streams.
	MaxRemoteStreams = 64
	// MaxRemoteAuditRetention is the hard upper bound on retained audit rows.
	MaxRemoteAuditRetention = 10000
	// MinRemoteAuditRetention is the smallest accepted audit retention.
	MinRemoteAuditRetention = 100
	// MaxRemoteRequestTimeoutSeconds caps one request's timeout.
	MaxRemoteRequestTimeoutSeconds = 300
	// MinRemoteRequestTimeoutSeconds is the shortest accepted request timeout.
	MinRemoteRequestTimeoutSeconds = 5
)

// RemoteConfig configures the opt-in, token-authenticated HTTP control console
// (Core M35). All fields are restart-only: the listener, TLS material and the
// active-token snapshot are resolved once at startup.
type RemoteConfig struct {
	// Enabled is the single disable switch. When false nothing binds.
	Enabled bool `toml:"enabled"`
	// Bind is the HTTP listen address for the console.
	Bind string `toml:"bind"`
	// AllowLAN enables the local-network peer gate. A non-loopback bind requires it.
	AllowLAN bool `toml:"allow_lan"`
	// AllowWildcardBind permits 0.0.0.0/:: binds. It requires AllowLAN as well.
	AllowWildcardBind bool `toml:"allow_wildcard_bind"`
	// AllowCIDRs are extra peer CIDRs accepted beyond loopback/RFC1918/ULA/link-local.
	AllowCIDRs []string `toml:"allow_cidrs"`
	// AllowedHosts are extra Host header values (needed behind a reverse proxy).
	AllowedHosts []string `toml:"allowed_hosts"`
	// TLSCert and TLSKey are optional PEM paths. Both or neither must be set.
	TLSCert string `toml:"tls_cert"`
	TLSKey  string `toml:"tls_key"`
	// TrustForwardedHeaders honors X-Forwarded-For only from a loopback peer.
	TrustForwardedHeaders bool `toml:"trust_forwarded_headers"`
	// RequestTimeoutSeconds bounds one control request end to end.
	RequestTimeoutSeconds int `toml:"request_timeout_seconds"`
	// MaxBodyBytes caps a JSON request body.
	MaxBodyBytes int `toml:"max_body_bytes"`
	// RequestsPerSecond is the per-token/per-IP request budget.
	RequestsPerSecond int `toml:"requests_per_second"`
	// RequestsBurst is the per-token/per-IP burst allowance.
	RequestsBurst int `toml:"requests_burst"`
	// AuthFailuresPerMinute is the per-IP failed-auth budget.
	AuthFailuresPerMinute int `toml:"auth_failures_per_minute"`
	// TicketTTLSeconds is the stream-ticket lifetime.
	TicketTTLSeconds int `toml:"ticket_ttl_seconds"`
	// MaxStreams bounds concurrent console audio streams per daemon.
	MaxStreams int `toml:"max_streams"`
	// MaxStreamsPerClient bounds concurrent console audio streams per source IP.
	MaxStreamsPerClient int `toml:"max_streams_per_client"`
	// AuditRetention is how many remote-control audit rows are retained.
	AuditRetention int `toml:"audit_retention"`
}

// DefaultRemoteConfig returns the inert, loopback-only defaults.
func DefaultRemoteConfig() RemoteConfig {
	return RemoteConfig{
		Enabled:               false,
		Bind:                  DefaultRemoteAddr,
		AllowLAN:              false,
		AllowWildcardBind:     false,
		AllowCIDRs:            []string{},
		AllowedHosts:          []string{},
		TLSCert:               "",
		TLSKey:                "",
		TrustForwardedHeaders: false,
		RequestTimeoutSeconds: DefaultRemoteRequestTimeoutSeconds,
		MaxBodyBytes:          DefaultRemoteMaxBodyBytes,
		RequestsPerSecond:     DefaultRemoteRequestsPerSecond,
		RequestsBurst:         DefaultRemoteRequestsBurst,
		AuthFailuresPerMinute: DefaultRemoteAuthFailuresPerMinute,
		TicketTTLSeconds:      DefaultRemoteTicketTTLSeconds,
		MaxStreams:            DefaultRemoteMaxStreams,
		MaxStreamsPerClient:   DefaultRemoteMaxStreamsPerClient,
		AuditRetention:        DefaultRemoteAuditRetention,
	}
}

// Normalize fills remote-control defaults without rewriting the user's file.
func (c *RemoteConfig) Normalize() {
	if strings.TrimSpace(c.Bind) == "" {
		c.Bind = DefaultRemoteAddr
	}
	if c.RequestTimeoutSeconds <= 0 {
		c.RequestTimeoutSeconds = DefaultRemoteRequestTimeoutSeconds
	}
	if c.MaxBodyBytes <= 0 {
		c.MaxBodyBytes = DefaultRemoteMaxBodyBytes
	}
	if c.RequestsPerSecond <= 0 {
		c.RequestsPerSecond = DefaultRemoteRequestsPerSecond
	}
	if c.RequestsBurst <= 0 {
		c.RequestsBurst = DefaultRemoteRequestsBurst
	}
	if c.AuthFailuresPerMinute <= 0 {
		c.AuthFailuresPerMinute = DefaultRemoteAuthFailuresPerMinute
	}
	if c.TicketTTLSeconds <= 0 {
		c.TicketTTLSeconds = DefaultRemoteTicketTTLSeconds
	}
	if c.MaxStreams <= 0 {
		c.MaxStreams = DefaultRemoteMaxStreams
	}
	if c.MaxStreamsPerClient <= 0 {
		c.MaxStreamsPerClient = DefaultRemoteMaxStreamsPerClient
	}
	if c.AuditRetention <= 0 {
		c.AuditRetention = DefaultRemoteAuditRetention
	}
	c.AllowCIDRs = normalizeCIDRStrings(c.AllowCIDRs)
	c.AllowedHosts = normalizeRemoteHosts(c.AllowedHosts)
}

// normalizeRemoteHosts trims, lowercases and de-duplicates Host allowlist entries.
func normalizeRemoteHosts(in []string) []string {
	if len(in) == 0 {
		return []string{}
	}
	out := make([]string, 0, len(in))
	seen := make(map[string]struct{}, len(in))
	for _, raw := range in {
		trimmed := strings.ToLower(strings.TrimSpace(raw))
		if trimmed == "" {
			continue
		}
		// Accept "nas.local:17425" and "[::1]" spellings; only the host name is
		// matched against the request Host header at runtime.
		if host, _, err := net.SplitHostPort(trimmed); err == nil {
			trimmed = host
		}
		trimmed = strings.Trim(trimmed, "[]")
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

// Validate rejects remote-control configurations that cannot be served safely or
// at all. A disabled console is inert and only its structural fields are checked.
func (c RemoteConfig) Validate() error {
	host, _, err := net.SplitHostPort(strings.TrimSpace(c.Bind))
	if err != nil {
		return fmt.Errorf("remote.bind %q: %w", c.Bind, err)
	}
	if remoteIsWildcardHost(host) && !(c.AllowLAN && c.AllowWildcardBind) {
		return fmt.Errorf("remote.bind %q: wildcard bind requires remote.allow_lan and remote.allow_wildcard_bind", c.Bind)
	}
	if !c.Enabled {
		return nil
	}
	if !c.AllowLAN {
		if err := validateRemoteLoopbackHost(host); err != nil {
			return err
		}
	}
	if c.AllowWildcardBind && !c.AllowLAN {
		return fmt.Errorf("remote.allow_wildcard_bind requires remote.allow_lan")
	}
	cert := strings.TrimSpace(c.TLSCert)
	key := strings.TrimSpace(c.TLSKey)
	if (cert == "") != (key == "") {
		return fmt.Errorf("remote.tls_cert and remote.tls_key must be set together")
	}
	if c.RequestTimeoutSeconds < MinRemoteRequestTimeoutSeconds || c.RequestTimeoutSeconds > MaxRemoteRequestTimeoutSeconds {
		return fmt.Errorf("remote.request_timeout_seconds %d: must be within %d..%d", c.RequestTimeoutSeconds, MinRemoteRequestTimeoutSeconds, MaxRemoteRequestTimeoutSeconds)
	}
	if c.MaxBodyBytes < 1024 || c.MaxBodyBytes > MaxRemoteBodyBytes {
		return fmt.Errorf("remote.max_body_bytes %d: must be within 1024..%d", c.MaxBodyBytes, MaxRemoteBodyBytes)
	}
	if c.RequestsPerSecond < 1 || c.RequestsPerSecond > 1000 {
		return fmt.Errorf("remote.requests_per_second %d: must be within 1..1000", c.RequestsPerSecond)
	}
	if c.RequestsBurst < 1 || c.RequestsBurst > 10000 {
		return fmt.Errorf("remote.requests_burst %d: must be within 1..10000", c.RequestsBurst)
	}
	if c.AuthFailuresPerMinute < 1 || c.AuthFailuresPerMinute > 1000 {
		return fmt.Errorf("remote.auth_failures_per_minute %d: must be within 1..1000", c.AuthFailuresPerMinute)
	}
	if c.TicketTTLSeconds < MinRemoteTicketTTLSeconds || c.TicketTTLSeconds > MaxRemoteTicketTTLSeconds {
		return fmt.Errorf("remote.ticket_ttl_seconds %d: must be within %d..%d", c.TicketTTLSeconds, MinRemoteTicketTTLSeconds, MaxRemoteTicketTTLSeconds)
	}
	if c.MaxStreams < 1 || c.MaxStreams > MaxRemoteStreams {
		return fmt.Errorf("remote.max_streams %d: must be within 1..%d", c.MaxStreams, MaxRemoteStreams)
	}
	if c.MaxStreamsPerClient < 1 || c.MaxStreamsPerClient > c.MaxStreams {
		return fmt.Errorf("remote.max_streams_per_client %d: must be within 1..max_streams (%d)", c.MaxStreamsPerClient, c.MaxStreams)
	}
	if c.AuditRetention < MinRemoteAuditRetention || c.AuditRetention > MaxRemoteAuditRetention {
		return fmt.Errorf("remote.audit_retention %d: must be within %d..%d", c.AuditRetention, MinRemoteAuditRetention, MaxRemoteAuditRetention)
	}
	for _, raw := range c.AllowCIDRs {
		if _, err := netip.ParsePrefix(strings.TrimSpace(raw)); err != nil {
			return fmt.Errorf("remote.allow_cidrs %q: %w", raw, err)
		}
	}
	for _, raw := range c.AllowedHosts {
		hostname := strings.TrimSpace(raw)
		if hostname == "" || len(hostname) > 253 || strings.ContainsAny(hostname, " \t\r\n/\\") {
			return fmt.Errorf("remote.allowed_hosts %q: invalid host name", raw)
		}
	}
	return nil
}

// remoteIsWildcardHost reports whether host binds every interface.
func remoteIsWildcardHost(host string) bool {
	switch strings.TrimSpace(host) {
	case "", "0.0.0.0", "::":
		return true
	default:
		return false
	}
}

// validateRemoteLoopbackHost enforces the loopback-only bind contract.
func validateRemoteLoopbackHost(host string) error {
	if host == "" {
		return fmt.Errorf("remote.bind: wildcard bind requires remote.allow_lan and remote.allow_wildcard_bind")
	}
	if strings.EqualFold(host, "localhost") {
		return nil
	}
	ip := net.ParseIP(host)
	if ip == nil || !ip.IsLoopback() {
		return fmt.Errorf("remote.bind %q: non-loopback bind requires remote.allow_lan", host)
	}
	return nil
}
