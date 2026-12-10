package network

import (
	"bufio"
	"context"
	"encoding/base64"
	"errors"
	"fmt"
	"log/slog"
	"net"
	"net/http"
	"net/netip"
	"net/url"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	xproxy "golang.org/x/net/proxy"
)

// ProxyKind is the wire protocol spoken to the proxy.
type ProxyKind string

const (
	// ProxyKindSOCKS5 tunnels every TCP stream through SOCKS5 (RFC 1928/1929).
	ProxyKindSOCKS5 ProxyKind = "socks5"
	// ProxyKindHTTP tunnels every TCP stream through HTTP CONNECT.
	ProxyKindHTTP ProxyKind = "http"
)

// Proxy health states reported to diagnostics and the CLI.
const (
	ProxyStateUnconfigured = "unconfigured"
	ProxyStateStarting     = "starting"
	ProxyStateHealthy      = "healthy"
	ProxyStateDegraded     = "degraded"
	ProxyStateDown         = "down"
	ProxyStateBypass       = "bypass"
)

var (
	// ErrProxyUnavailable is returned when the kill switch is engaged because the
	// proxy is down. The caller must never retry this dial directly.
	ErrProxyUnavailable = errors.New("proxy unavailable: refusing to fall back to a direct connection")
	// ErrProxyTargetUnsupported is returned for targets the proxy cannot carry
	// (for example an IPv6 peer with an IPv4-only proxy).
	ErrProxyTargetUnsupported = errors.New("proxy: target address not supported")
	// ErrProxyNotConfigured indicates a dial attempt without an active target.
	ErrProxyNotConfigured = errors.New("proxy: no active target configured")
	// ErrInvalidProxyURL indicates an unsupported scheme, a missing port, or
	// inline credentials in the URL.
	ErrInvalidProxyURL = errors.New("proxy: invalid url")
)

// Default proxy health tuning.
const (
	DefaultProxyHealthInterval = 5 * time.Second
	DefaultProxyHealthTimeout  = 2 * time.Second
	DefaultProxyFailureCount   = 3
	DefaultProxyRecoverMax     = 30 * time.Second
)

// ProxyConfig configures the M33 egress proxy.
type ProxyConfig struct {
	// Enabled is derived from the configuration; a disabled proxy never dials.
	Enabled bool
	// URL is socks5://, socks5h:// or http:// with no userinfo.
	URL string
	// Username is the proxy account name (not a secret).
	Username string
	// Password is the proxy password. It is never logged, returned, or persisted.
	Password string
	// KillSwitch makes proxy unavailability fail closed on every plane.
	KillSwitch bool
	// AutoRecover re-arms automatically after a successful probe.
	AutoRecover bool
	// DisableIPv6Targets refuses IPv6 peer targets (recommended with an IPv4 proxy).
	DisableIPv6Targets bool
	// FailureThreshold is the number of consecutive failures that trips `down`.
	FailureThreshold int
	// HealthInterval is the probe cadence.
	HealthInterval time.Duration
	// HealthTimeout bounds one probe (and one proxy dial attempt to the proxy).
	HealthTimeout time.Duration
	// RecoverBackoffMax caps the exponential probe backoff.
	RecoverBackoffMax time.Duration
	// ProbeTarget is the CONNECT target used by the HTTP proxy health probe.
	// When empty the HTTP probe is a bare TCP connect.
	ProbeTarget string

	Clock  func() time.Time
	Logger *slog.Logger
	// ProbeFn overrides the health probe (hermetic tests).
	ProbeFn func(ctx context.Context, timeout time.Duration) error
	// DirectDial is used ONLY to reach the proxy itself. It is never used for a peer.
	DirectDial func(ctx context.Context, network, addr string) (net.Conn, error)
}

type proxyTarget struct {
	kind   ProxyKind
	addr   string
	user   string
	pass   string
	header string
}

// Proxy is the daemon's single egress tunnel. Every proxied dial goes through
// DialContext, which is also the process's health gate: while the kill switch is
// engaged and the proxy is down, no socket to any peer is ever created.
type Proxy struct {
	enabled            bool
	killSwitch         atomic.Bool
	autoRecover        atomic.Bool
	disableIPv6Targets atomic.Bool
	failureThreshold   int
	healthInterval     time.Duration
	healthTimeout      time.Duration
	recoverBackoffMax  time.Duration
	probeTarget        string
	clock              func() time.Time
	logger             *slog.Logger
	probeFn            func(ctx context.Context, timeout time.Duration) error
	directDial         func(ctx context.Context, network, addr string) (net.Conn, error)

	target atomic.Pointer[proxyTarget]

	mu           sync.Mutex
	probed       bool
	failures     int
	lastProbeAt  time.Time
	lastError    string
	lastSuccess  time.Time
	dials        atomic.Uint64
	dialFailures atomic.Uint64
	refusals     atomic.Uint64
}

// ParseProxyURL validates and normalizes a proxy URL. Inline credentials are
// rejected so a password can never end up in a config sample, a log line, or a
// diagnostics payload.
func ParseProxyURL(raw string) (ProxyKind, string, error) {
	trimmed := strings.TrimSpace(raw)
	if trimmed == "" {
		return "", "", fmt.Errorf("%w: empty", ErrInvalidProxyURL)
	}
	parsed, err := url.Parse(trimmed)
	if err != nil {
		return "", "", fmt.Errorf("%w: %v", ErrInvalidProxyURL, err)
	}
	if parsed.User != nil {
		return "", "", fmt.Errorf("%w: inline credentials are not allowed; use username/password_file", ErrInvalidProxyURL)
	}
	var kind ProxyKind
	switch strings.ToLower(parsed.Scheme) {
	case "socks5", "socks5h":
		kind = ProxyKindSOCKS5
	case "http":
		kind = ProxyKindHTTP
	default:
		return "", "", fmt.Errorf("%w: scheme %q (expected socks5, socks5h, or http)", ErrInvalidProxyURL, parsed.Scheme)
	}
	host := parsed.Hostname()
	port := parsed.Port()
	if host == "" || port == "" {
		return "", "", fmt.Errorf("%w: %q needs an explicit host:port", ErrInvalidProxyURL, trimmed)
	}
	return kind, net.JoinHostPort(host, port), nil
}

// NewProxy builds the proxy. An invalid URL is a startup error (fail-closed).
func NewProxy(cfg ProxyConfig) (*Proxy, error) {
	clock := cfg.Clock
	if clock == nil {
		clock = time.Now
	}
	logger := cfg.Logger
	if logger == nil {
		logger = slog.Default()
	}
	p := &Proxy{
		enabled:           cfg.Enabled,
		failureThreshold:  cfg.FailureThreshold,
		healthInterval:    cfg.HealthInterval,
		healthTimeout:     cfg.HealthTimeout,
		recoverBackoffMax: cfg.RecoverBackoffMax,
		probeTarget:       strings.TrimSpace(cfg.ProbeTarget),
		clock:             clock,
		logger:            logger,
		probeFn:           cfg.ProbeFn,
		directDial:        cfg.DirectDial,
	}
	p.killSwitch.Store(cfg.KillSwitch)
	p.autoRecover.Store(cfg.AutoRecover)
	p.disableIPv6Targets.Store(cfg.DisableIPv6Targets)
	if p.failureThreshold <= 0 {
		p.failureThreshold = DefaultProxyFailureCount
	}
	if p.healthInterval <= 0 {
		p.healthInterval = DefaultProxyHealthInterval
	}
	if p.healthTimeout <= 0 {
		p.healthTimeout = DefaultProxyHealthTimeout
	}
	if p.recoverBackoffMax <= 0 {
		p.recoverBackoffMax = DefaultProxyRecoverMax
	}
	if p.directDial == nil {
		p.directDial = (&net.Dialer{}).DialContext
	}
	if p.probeFn == nil {
		p.probeFn = p.protocolProbe
	}
	if cfg.Enabled {
		if err := p.SetTarget(cfg.URL, cfg.Username, cfg.Password); err != nil {
			return nil, err
		}
	}
	return p, nil
}

// SetTarget swaps the active proxy target (live). Credentials stay in memory.
func (p *Proxy) SetTarget(rawURL, username, password string) error {
	if p == nil {
		return nil
	}
	kind, addr, err := ParseProxyURL(rawURL)
	if err != nil {
		return err
	}
	header := ""
	if username != "" || password != "" {
		header = "Basic " + base64.StdEncoding.EncodeToString([]byte(username+":"+password))
	}
	p.target.Store(&proxyTarget{kind: kind, addr: addr, user: username, pass: password, header: header})
	return nil
}

// SetPassword updates the in-memory password without touching the URL.
func (p *Proxy) SetPassword(username, password string) error {
	if p == nil {
		return nil
	}
	t := p.target.Load()
	if t == nil {
		return ErrProxyNotConfigured
	}
	header := ""
	if username != "" || password != "" {
		header = "Basic " + base64.StdEncoding.EncodeToString([]byte(username+":"+password))
	}
	clone := &proxyTarget{kind: t.kind, addr: t.addr, user: username, pass: password, header: header}
	p.target.Store(clone)
	return nil
}

// Enabled reports whether a proxy is configured.
func (p *Proxy) Enabled() bool { return p != nil && p.enabled }

// KillSwitch reports whether fail-closed is armed.
func (p *Proxy) KillSwitch() bool { return p != nil && p.killSwitch.Load() }

// AutoRecover reports whether a successful probe re-arms automatically.
func (p *Proxy) AutoRecover() bool { return p != nil && p.autoRecover.Load() }

// SetKillSwitch arms or disarms fail-closed mode at runtime.
func (p *Proxy) SetKillSwitch(armed bool) {
	if p == nil {
		return
	}
	p.killSwitch.Store(armed)
}

// SetAutoRecover toggles automatic re-arm after a successful probe.
func (p *Proxy) SetAutoRecover(enabled bool) {
	if p == nil {
		return
	}
	p.autoRecover.Store(enabled)
}

// SetDisableIPv6Targets toggles refusal of IPv6 peer targets.
func (p *Proxy) SetDisableIPv6Targets(disabled bool) {
	if p == nil {
		return
	}
	p.disableIPv6Targets.Store(disabled)
}

// DisableIPv6Targets reports the current IPv6 target policy.
func (p *Proxy) DisableIPv6Targets() bool { return p != nil && p.disableIPv6Targets.Load() }

// Address returns the proxy host:port (never credentials).
func (p *Proxy) Address() string {
	if p == nil {
		return ""
	}
	t := p.target.Load()
	if t == nil {
		return ""
	}
	return t.addr
}

// Kind returns the configured proxy protocol.
func (p *Proxy) Kind() ProxyKind {
	if p == nil {
		return ""
	}
	t := p.target.Load()
	if t == nil {
		return ""
	}
	return t.kind
}

// RedactedURL is the only URL shape allowed to leave the process:
// scheme://host:port with no userinfo, path, query, or fragment.
func (p *Proxy) RedactedURL() string {
	if p == nil || !p.enabled {
		return ""
	}
	t := p.target.Load()
	if t == nil {
		return ""
	}
	return string(t.kind) + "://" + t.addr
}

// CredentialsConfigured reports whether a proxy account is configured without
// revealing it.
func (p *Proxy) CredentialsConfigured() bool {
	if p == nil {
		return false
	}
	t := p.target.Load()
	return t != nil && t.header != ""
}

// State returns the live proxy health state.
func (p *Proxy) State() string {
	if p == nil || !p.enabled {
		return ProxyStateUnconfigured
	}
	p.mu.Lock()
	defer p.mu.Unlock()
	return p.stateLocked()
}

func (p *Proxy) stateLocked() string {
	if !p.probed {
		return ProxyStateStarting
	}
	if p.failures == 0 {
		return ProxyStateHealthy
	}
	if p.failures >= p.failureThreshold {
		// With the kill switch off the daemon keeps attempting per-dial (and
		// refusing to go direct), which is a distinct observable state.
		if !p.KillSwitch() {
			return ProxyStateBypass
		}
		return ProxyStateDown
	}
	return ProxyStateDegraded
}

// Engaged reports whether the fail-closed gate is active right now.
func (p *Proxy) Engaged() bool {
	if p == nil || !p.enabled || !p.KillSwitch() {
		return false
	}
	p.mu.Lock()
	defer p.mu.Unlock()
	return p.failures >= p.failureThreshold
}

// Snapshot returns bounded health counters for diagnostics.
type ProxySnapshot struct {
	State               string
	LastProbeAt         int64
	LastSuccessAt       int64
	ConsecutiveFailures int
	LastError           string
	DialsTotal          uint64
	DialFailuresTotal   uint64
	RefusalsTotal       uint64
}

// Snapshot reports the health counters.
func (p *Proxy) Snapshot() ProxySnapshot {
	if p == nil {
		return ProxySnapshot{State: ProxyStateUnconfigured}
	}
	p.mu.Lock()
	defer p.mu.Unlock()
	snap := ProxySnapshot{
		State:               p.stateLocked(),
		ConsecutiveFailures: p.failures,
		LastError:           p.lastError,
		DialsTotal:          p.dials.Load(),
		DialFailuresTotal:   p.dialFailures.Load(),
		RefusalsTotal:       p.refusals.Load(),
	}
	if !p.lastProbeAt.IsZero() {
		snap.LastProbeAt = p.lastProbeAt.Unix()
	}
	if !p.lastSuccess.IsZero() {
		snap.LastSuccessAt = p.lastSuccess.Unix()
	}
	return snap
}

// RecordSuccess marks the proxy healthy (hysteresis: one success clears failures).
func (p *Proxy) RecordSuccess() {
	if p == nil {
		return
	}
	p.mu.Lock()
	wasDown := p.failures >= p.failureThreshold
	p.failures = 0
	p.probed = true
	p.lastError = ""
	p.lastSuccess = p.clock().UTC()
	p.lastProbeAt = p.lastSuccess
	p.mu.Unlock()
	if wasDown {
		p.logger.Info("proxy recovered; fail-closed gate released",
			"proxy_host", p.Address(), "proxy_kind", string(p.Kind()))
	}
}

// RecordFailure records one failed probe or dial and trips `down` at the threshold.
func (p *Proxy) RecordFailure(category string) {
	if p == nil {
		return
	}
	p.mu.Lock()
	p.failures++
	// A failed dial is as informative as a failed probe: the state machine must
	// leave `starting` on the first failure, otherwise `Engaged` would stay false.
	p.probed = true
	tripped := p.failures == p.failureThreshold
	p.lastError = category
	p.lastProbeAt = p.clock().UTC()
	p.mu.Unlock()
	if tripped {
		p.logger.Warn("proxy unreachable; fail-closed gate engaged",
			"proxy_host", p.Address(), "proxy_kind", string(p.Kind()),
			"error_category", category, "threshold", p.failureThreshold)
	}
}

// ProbeOnce runs one health probe and updates the state machine.
func (p *Proxy) ProbeOnce(ctx context.Context) error {
	if p == nil || !p.enabled {
		return nil
	}
	err := p.probeFn(ctx, p.healthTimeout)
	if err != nil {
		p.RecordFailure(categorizeProxyError(err))
		return err
	}
	p.RecordSuccess()
	return nil
}

// Run probes on the configured cadence with exponential backoff while failing,
// until ctx is canceled. It never stops while the proxy is down, because
// automatic recovery is the default.
func (p *Proxy) Run(ctx context.Context) error {
	if p == nil || !p.enabled {
		<-ctx.Done()
		return nil
	}
	backoff := p.healthInterval
	for {
		select {
		case <-ctx.Done():
			return nil
		case <-time.After(backoff):
		}
		err := p.ProbeOnce(ctx)
		if err != nil {
			backoff *= 2
			if backoff > p.recoverBackoffMax {
				backoff = p.recoverBackoffMax
			}
			continue
		}
		backoff = p.healthInterval
	}
}

// DialContext opens a TCP tunnel to addr through the proxy. It is the only
// egress path when the proxy is enabled: there is no direct fallback branch.
func (p *Proxy) DialContext(ctx context.Context, network, addr string) (net.Conn, error) {
	if p == nil || !p.enabled {
		return nil, ErrProxyNotConfigured
	}
	if network != "" && network != "tcp" && network != "tcp4" && network != "tcp6" {
		return nil, fmt.Errorf("%w: network %q", ErrProxyTargetUnsupported, network)
	}
	if p.Engaged() {
		p.refusals.Add(1)
		return nil, ErrProxyUnavailable
	}
	t := p.target.Load()
	if t == nil {
		return nil, ErrProxyNotConfigured
	}
	if p.DisableIPv6Targets() {
		if isIPv6Target(addr) {
			return nil, fmt.Errorf("%w: IPv6 target %s", ErrProxyTargetUnsupported, sanitizeTarget(addr))
		}
	}
	p.dials.Add(1)
	var (
		conn net.Conn
		err  error
	)
	switch t.kind {
	case ProxyKindSOCKS5:
		conn, err = p.dialSOCKS5(ctx, t, addr)
	case ProxyKindHTTP:
		conn, err = p.dialHTTPConnect(ctx, t, addr)
	default:
		err = fmt.Errorf("%w: kind %q", ErrInvalidProxyURL, t.kind)
	}
	if err != nil {
		p.dialFailures.Add(1)
		p.RecordFailure(categorizeProxyError(err))
		return nil, err
	}
	p.RecordSuccess()
	return conn, nil
}

// Dial implements the dialer shape used by anacrolix/torrent helpers.
func (p *Proxy) Dial(network, addr string) (net.Conn, error) {
	return p.DialContext(context.Background(), network, addr)
}

func (p *Proxy) dialSOCKS5(ctx context.Context, t *proxyTarget, addr string) (net.Conn, error) {
	var auth *xproxy.Auth
	if t.header != "" {
		auth = &xproxy.Auth{User: t.user, Password: t.pass}
	}
	dialer, err := xproxy.SOCKS5("tcp", t.addr, auth, xproxy.Dialer(directDialer{p: p}))
	if err != nil {
		return nil, fmt.Errorf("proxy: build socks5 dialer: %w", err)
	}
	// The address is passed through unresolved: x/net sends a domain-name ATYP
	// for hostnames, so DNS is resolved by the proxy and never leaks locally.
	if cd, ok := dialer.(xproxy.ContextDialer); ok {
		return cd.DialContext(ctx, "tcp", addr)
	}
	type result struct {
		conn net.Conn
		err  error
	}
	ch := make(chan result, 1)
	go func() {
		conn, derr := dialer.Dial("tcp", addr)
		ch <- result{conn: conn, err: derr}
	}()
	select {
	case <-ctx.Done():
		return nil, ctx.Err()
	case r := <-ch:
		return r.conn, r.err
	}
}

// directDialer adapts the proxy's own dial function to x/net's Dialer interface.
// It only ever connects to the proxy address.
type directDialer struct{ p *Proxy }

func (d directDialer) Dial(network, addr string) (net.Conn, error) {
	return d.DialContext(context.Background(), network, addr)
}

func (d directDialer) DialContext(ctx context.Context, network, addr string) (net.Conn, error) {
	dial := (&net.Dialer{}).DialContext
	if d.p != nil && d.p.directDial != nil {
		dial = d.p.directDial
	}
	return dial(ctx, network, addr)
}

func (p *Proxy) dialHTTPConnect(ctx context.Context, t *proxyTarget, addr string) (net.Conn, error) {
	conn, err := p.directDial(ctx, "tcp", t.addr)
	if err != nil {
		return nil, fmt.Errorf("proxy: connect %s: %w", t.addr, err)
	}
	// The CONNECT target is the hostname:port verbatim, so DNS happens at the proxy.
	request := "CONNECT " + addr + " HTTP/1.1\r\nHost: " + addr + "\r\n"
	if t.header != "" {
		request += "Proxy-Authorization: " + t.header + "\r\n"
	}
	request += "\r\n"
	if _, err := conn.Write([]byte(request)); err != nil {
		_ = conn.Close()
		return nil, fmt.Errorf("proxy: write CONNECT: %w", err)
	}
	br := bufio.NewReader(conn)
	resp, err := http.ReadResponse(br, &http.Request{Method: http.MethodConnect})
	if err != nil {
		_ = conn.Close()
		return nil, fmt.Errorf("proxy: read CONNECT response: %w", err)
	}
	if resp.StatusCode != http.StatusOK {
		_ = conn.Close()
		return nil, fmt.Errorf("proxy: CONNECT %s: status %d", addr, resp.StatusCode)
	}
	if br.Buffered() > 0 {
		return &bufferedConn{Conn: conn, r: br}, nil
	}
	return conn, nil
}

// bufferedConn preserves bytes already read by the CONNECT response reader.
type bufferedConn struct {
	net.Conn
	r *bufio.Reader
}

func (c *bufferedConn) Read(b []byte) (int, error) { return c.r.Read(b) }

// protocolProbe performs a proxy handshake without opening a peer connection:
// SOCKS5 method negotiation for socks5 and (optionally) a CONNECT for http.
func (p *Proxy) protocolProbe(ctx context.Context, timeout time.Duration) error {
	t := p.target.Load()
	if t == nil {
		return ErrProxyNotConfigured
	}
	probeCtx, cancel := context.WithTimeout(ctx, timeout)
	defer cancel()
	conn, err := p.directDial(probeCtx, "tcp", t.addr)
	if err != nil {
		return fmt.Errorf("proxy: probe connect: %w", err)
	}
	defer func() { _ = conn.Close() }()
	_ = conn.SetDeadline(time.Now().Add(timeout))
	switch t.kind {
	case ProxyKindSOCKS5:
		greeting := []byte{0x05, 0x01, 0x00}
		if t.header != "" {
			greeting = []byte{0x05, 0x02, 0x00, 0x02}
		}
		if _, err := conn.Write(greeting); err != nil {
			return fmt.Errorf("proxy: probe greeting: %w", err)
		}
		reply := make([]byte, 2)
		if _, err := ioReadFull(conn, reply); err != nil {
			return fmt.Errorf("proxy: probe reply: %w", err)
		}
		if reply[0] != 0x05 || reply[1] == 0xFF {
			return fmt.Errorf("proxy: probe rejected method %d", reply[1])
		}
		return nil
	case ProxyKindHTTP:
		if p.probeTarget == "" {
			return nil
		}
		request := "CONNECT " + p.probeTarget + " HTTP/1.1\r\nHost: " + p.probeTarget + "\r\n"
		if t.header != "" {
			request += "Proxy-Authorization: " + t.header + "\r\n"
		}
		request += "\r\n"
		if _, err := conn.Write([]byte(request)); err != nil {
			return fmt.Errorf("proxy: probe CONNECT: %w", err)
		}
		br := bufio.NewReader(conn)
		resp, err := http.ReadResponse(br, &http.Request{Method: http.MethodConnect})
		if err != nil {
			return fmt.Errorf("proxy: probe response: %w", err)
		}
		if resp.StatusCode != http.StatusOK {
			return fmt.Errorf("proxy: probe status %d", resp.StatusCode)
		}
		return nil
	default:
		return fmt.Errorf("%w: kind %q", ErrInvalidProxyURL, t.kind)
	}
}

func ioReadFull(conn net.Conn, buf []byte) (int, error) {
	total := 0
	for total < len(buf) {
		n, err := conn.Read(buf[total:])
		total += n
		if err != nil {
			return total, err
		}
	}
	return total, nil
}

func isIPv6Target(addr string) bool {
	host, _, err := net.SplitHostPort(addr)
	if err != nil {
		return false
	}
	parsed, err := netip.ParseAddr(host)
	if err != nil {
		return false
	}
	return parsed.Is6() && !parsed.Is4In6()
}

// sanitizeTarget strips any userinfo-shaped prefix before a target reaches a log.
func sanitizeTarget(addr string) string {
	if at := strings.LastIndex(addr, "@"); at >= 0 {
		return addr[at+1:]
	}
	return addr
}

// categorizeProxyError maps a dial/probe error to the fixed diagnostics vocabulary.
func categorizeProxyError(err error) string {
	if err == nil {
		return ""
	}
	msg := strings.ToLower(err.Error())
	switch {
	case errors.Is(err, context.DeadlineExceeded), strings.Contains(msg, "timeout"), strings.Contains(msg, "deadline"):
		return "timeout"
	case errors.Is(err, ErrProxyUnavailable):
		return "refused"
	case errors.Is(err, ErrProxyTargetUnsupported):
		return "unsupported_target"
	case strings.Contains(msg, "status 401"), strings.Contains(msg, "status 403"), strings.Contains(msg, "auth"):
		return "auth_rejected"
	case strings.Contains(msg, "connection refused"):
		return "connection_refused"
	case strings.Contains(msg, "no such host"), strings.Contains(msg, "not known"):
		return "dns"
	default:
		return "transport"
	}
}

// CategorizeProxyError exposes the fixed proxy error vocabulary to diagnostics.
func CategorizeProxyError(err error) string { return categorizeProxyError(err) }
