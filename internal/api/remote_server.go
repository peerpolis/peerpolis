package api

import (
	"context"
	"crypto/rand"
	"crypto/tls"
	"encoding/hex"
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

	"github.com/peerpolis/peerpolis/internal/config"
	"github.com/peerpolis/peerpolis/internal/diag"
	pbv1 "github.com/peerpolis/peerpolis/pkg/protocol/v1"
	"golang.org/x/time/rate"
)

const (
	remoteShutdownTimeout     = 5 * time.Second
	remoteReadHeaderTimeout   = 5 * time.Second
	remoteReadTimeout         = 15 * time.Second
	remoteIdleTimeout         = 60 * time.Second
	remoteMaxHeaderBytes      = 16 << 10
	remoteMaxRequestLineBytes = 1024
	remoteRequestIDBytes      = 8

	remoteGlobalRequestsPerSecond = 100
	remoteGlobalBurst             = 200
	remoteTicketMintsPerSecond    = 2
	remoteTicketMintsBurst        = 4
	remoteStallTimeout            = 90 * time.Second

	remoteDefaultAuditRetention = 1000
)

type remoteTokenContextKey struct{}

// RemoteStatus is the redacted console status exposed by gRPC, diagnostics and
// the CLI. It never carries a token, digest or stream ticket.
type RemoteStatus struct {
	Enabled           bool
	Bind              string
	LANURLs           []string
	TLSEnabled        bool
	LANExposed        bool
	TokensActive      uint32
	TokensTotal       uint32
	RequestsTotal     uint64
	AuthFailuresTotal uint64
	RateLimitedTotal  uint64
	TicketMintsTotal  uint64
	ActiveStreams     uint32
	AuditRows         uint32
	StartedAt         int64
	// Core M38 player registry counters.
	PlayersOnline          uint32
	PlayerCommandsTotal    uint64
	PlayerCommandsRejected uint64
	PlayerCommandsExpired  uint64
	PlayerQueueDepth       uint32
}

// ToProto maps the redacted status to its wire form.
func (r RemoteStatus) ToProto() *pbv1.RemoteControlStatus {
	return &pbv1.RemoteControlStatus{
		Enabled:                     r.Enabled,
		Bind:                        r.Bind,
		LanUrls:                     append([]string(nil), r.LANURLs...),
		TlsEnabled:                  r.TLSEnabled,
		LanExposed:                  r.LANExposed,
		TokensActive:                r.TokensActive,
		TokensTotal:                 r.TokensTotal,
		RequestsTotal:               r.RequestsTotal,
		AuthFailuresTotal:           r.AuthFailuresTotal,
		RateLimitedTotal:            r.RateLimitedTotal,
		TicketMintsTotal:            r.TicketMintsTotal,
		ActiveStreams:               r.ActiveStreams,
		AuditRows:                   r.AuditRows,
		StartedAt:                   r.StartedAt,
		PlayersOnline:               r.PlayersOnline,
		PlayerCommandsTotal:         r.PlayerCommandsTotal,
		PlayerCommandsRejectedTotal: r.PlayerCommandsRejected,
		PlayerCommandsExpiredTotal:  r.PlayerCommandsExpired,
		PlayerQueueDepthTotal:       r.PlayerQueueDepth,
	}
}

// RemoteServerOptions configures the opt-in, token-authenticated HTTP console.
type RemoteServerOptions struct {
	Bind                  string
	AllowLAN              bool
	AllowWildcardBind     bool
	AllowCIDRs            []string
	AllowedHosts          []string
	TLSCert               string
	TLSKey                string
	TrustForwardedHeaders bool
	RequestTimeout        time.Duration
	MaxBodyBytes          int
	RequestsPerSecond     int
	RequestsBurst         int
	AuthFailuresPerMinute int
	TicketTTL             time.Duration
	MaxStreams            int
	MaxStreamsPerClient   int

	Daemon  remoteDaemon
	Library remoteLibrary
	Tokens  *RemoteTokenService
	// Players is the Core M38 player registry. Nil keeps the console scoped to
	// browser-local playback (the M35 behaviour).
	Players *RemotePlayerRegistry
	Logger  *slog.Logger
	Clock   func() time.Time
	// Test seam: when set, the write-deadline refresher is skipped.
	StallTimeout time.Duration
}

type remoteCounters struct {
	requests       atomic.Uint64
	apiRequests    atomic.Uint64
	staticRequests atomic.Uint64
	streamRequests atomic.Uint64
	authFailures   atomic.Uint64
	rateLimited    atomic.Uint64
	ticketMints    atomic.Uint64
	activeStreams  atomic.Int64
}

// RemoteServer is the token-authenticated HTTP JSON control console and the
// short-lived stream-ticket byte server.
type RemoteServer struct {
	bind           string
	allowLAN       bool
	lanExposed     bool
	allowedHosts   map[string]struct{}
	lanURLs        []string
	tlsEnabled     bool
	tlsCert        string
	tlsKey         string
	trustProxy     bool
	maxBodyBytes   int64
	requestBudget  int
	requestBurst   int
	ticketTTL      time.Duration
	requestTimeout time.Duration
	stall          time.Duration
	startedAt      time.Time
	allowCIDRs     []netip.Prefix

	daemon  remoteDaemon
	library remoteLibrary
	tokens  *RemoteTokenService
	players *RemotePlayerRegistry
	logger  *slog.Logger
	clock   func() time.Time

	throttle      *authFailureThrottle
	globalLimiter *rate.Limiter
	mintLimiter   *rate.Limiter
	caps          *remoteStreamCaps
	ticketKey     []byte

	limiterMu sync.Mutex
	limiters  map[string]*rate.Limiter

	counters remoteCounters

	listener        net.Listener
	server          *http.Server
	shutdownTimeout time.Duration
	shutdownOnce    sync.Once
}

// NewRemoteServer validates the exposure configuration, binds the TCP listener
// (fail-fast) and initializes the security middleware.
func NewRemoteServer(opts RemoteServerOptions) (*RemoteServer, error) {
	if opts.Daemon == nil {
		return nil, errors.New("new remote server: daemon backend is required")
	}
	if opts.Tokens == nil {
		return nil, errors.New("new remote server: token service is required")
	}
	bind := strings.TrimSpace(opts.Bind)
	if bind == "" {
		bind = config.DefaultRemoteAddr
	}
	host, _, err := net.SplitHostPort(bind)
	if err != nil {
		return nil, fmt.Errorf("new remote server: invalid bind %q: %w", bind, err)
	}
	wildcard := host == "" || host == "0.0.0.0" || host == "::"
	if !opts.AllowLAN {
		if err := ValidateLoopbackAddr(bind); err != nil {
			return nil, fmt.Errorf("new remote server: %w", err)
		}
	} else if wildcard && !opts.AllowWildcardBind {
		return nil, fmt.Errorf("new remote server: wildcard bind %q requires allow_wildcard_bind", bind)
	}

	cert := strings.TrimSpace(opts.TLSCert)
	key := strings.TrimSpace(opts.TLSKey)
	if (cert == "") != (key == "") {
		return nil, errors.New("new remote server: tls_cert and tls_key must be set together")
	}
	if cert != "" {
		if _, err := tls.LoadX509KeyPair(cert, key); err != nil {
			return nil, fmt.Errorf("new remote server: load tls key pair: %w", err)
		}
	}
	if opts.AllowLAN && !remoteBindIsLoopback(host) && opts.Tokens.Stats().Active == 0 {
		return nil, errors.New("new remote server: a non-loopback console requires an active token; run `peerpolis-cli remote token create --label phone` first")
	}

	logger := opts.Logger
	if logger == nil {
		logger = slog.Default()
	}
	clock := opts.Clock
	if clock == nil {
		clock = time.Now
	}

	lis, err := net.Listen("tcp", bind)
	if err != nil {
		return nil, fmt.Errorf("listen remote control %q: %w", bind, err)
	}

	maxBody := opts.MaxBodyBytes
	if maxBody <= 0 {
		maxBody = config.DefaultRemoteMaxBodyBytes
	}
	ratePerSecond := opts.RequestsPerSecond
	if ratePerSecond <= 0 {
		ratePerSecond = config.DefaultRemoteRequestsPerSecond
	}
	burst := opts.RequestsBurst
	if burst <= 0 {
		burst = config.DefaultRemoteRequestsBurst
	}
	authFailures := opts.AuthFailuresPerMinute
	if authFailures <= 0 {
		authFailures = config.DefaultRemoteAuthFailuresPerMinute
	}
	ticketTTL := opts.TicketTTL
	if ticketTTL <= 0 {
		ticketTTL = time.Duration(config.DefaultRemoteTicketTTLSeconds) * time.Second
	}
	maxStreams := opts.MaxStreams
	if maxStreams <= 0 {
		maxStreams = config.DefaultRemoteMaxStreams
	}
	maxPerClient := opts.MaxStreamsPerClient
	if maxPerClient <= 0 {
		maxPerClient = config.DefaultRemoteMaxStreamsPerClient
	}
	stall := opts.StallTimeout
	if stall <= 0 {
		stall = remoteStallTimeout
	}
	requestTimeout := opts.RequestTimeout
	if requestTimeout <= 0 {
		requestTimeout = time.Duration(config.DefaultRemoteRequestTimeoutSeconds) * time.Second
	}

	s := &RemoteServer{
		bind:            bind,
		allowLAN:        opts.AllowLAN,
		lanExposed:      opts.AllowLAN && !remoteBindIsLoopback(host),
		tlsEnabled:      cert != "",
		tlsCert:         cert,
		tlsKey:          key,
		trustProxy:      opts.TrustForwardedHeaders,
		maxBodyBytes:    int64(maxBody),
		requestBudget:   ratePerSecond,
		requestBurst:    burst,
		ticketTTL:       ticketTTL,
		requestTimeout:  requestTimeout,
		stall:           stall,
		startedAt:       clock().UTC(),
		daemon:          opts.Daemon,
		library:         opts.Library,
		tokens:          opts.Tokens,
		players:         opts.Players,
		logger:          logger,
		clock:           clock,
		throttle:        newAuthFailureThrottle(authFailures, time.Minute, clock),
		globalLimiter:   rate.NewLimiter(rate.Limit(remoteGlobalRequestsPerSecond), remoteGlobalBurst),
		mintLimiter:     rate.NewLimiter(rate.Limit(remoteTicketMintsPerSecond), remoteTicketMintsBurst),
		caps:            newRemoteStreamCaps(maxStreams, maxPerClient),
		limiters:        make(map[string]*rate.Limiter, 16),
		listener:        lis,
		shutdownTimeout: remoteShutdownTimeout,
	}
	if s.ticketKey, err = newRemoteTicketKey(); err != nil {
		_ = lis.Close()
		return nil, err
	}
	s.lanURLs = remoteLANURLs(bind, lis.Addr().String())
	if s.tlsEnabled {
		for i := range s.lanURLs {
			s.lanURLs[i] = "https://" + strings.TrimPrefix(s.lanURLs[i], "http://")
		}
	}

	s.allowedHosts = make(map[string]struct{}, 8)
	for _, h := range []string{"localhost", "127.0.0.1", "::1"} {
		s.allowedHosts[h] = struct{}{}
	}
	if h := remoteHostOnly(bind); h != "" {
		s.allowedHosts[h] = struct{}{}
	}
	for _, raw := range opts.AllowedHosts {
		if h := strings.ToLower(strings.TrimSpace(raw)); h != "" {
			s.allowedHosts[h] = struct{}{}
		}
	}
	for _, raw := range s.lanURLs {
		if u, uerr := url.Parse(raw); uerr == nil {
			if h := strings.ToLower(u.Hostname()); h != "" {
				s.allowedHosts[h] = struct{}{}
			}
		}
	}
	for _, raw := range opts.AllowCIDRs {
		prefix, perr := netip.ParsePrefix(strings.TrimSpace(raw))
		if perr != nil {
			_ = lis.Close()
			return nil, fmt.Errorf("new remote server: allow_cidrs %q: %w", raw, perr)
		}
		s.allowCIDRs = append(s.allowCIDRs, prefix)
	}

	mux := http.NewServeMux()
	mux.HandleFunc("/", s.ServeHTTP)
	s.server = &http.Server{
		Handler:           mux,
		ReadHeaderTimeout: remoteReadHeaderTimeout,
		ReadTimeout:       remoteReadTimeout,
		IdleTimeout:       remoteIdleTimeout,
		MaxHeaderBytes:    remoteMaxHeaderBytes,
	}
	return s, nil
}

// Addr returns the bound TCP address.
func (s *RemoteServer) Addr() string {
	if s == nil || s.listener == nil {
		return ""
	}
	return s.listener.Addr().String()
}

// LANURLs returns one http(s)://<lan-ip>:<port> URL per non-loopback IPv4
// interface. It is empty on a loopback-only bind.
func (s *RemoteServer) LANURLs() []string {
	if s == nil {
		return nil
	}
	return append([]string(nil), s.lanURLs...)
}

// Status returns the redacted console status.
func (s *RemoteServer) Status() RemoteStatus {
	if s == nil {
		return RemoteStatus{}
	}
	stats := s.tokens.Stats()
	ps := RemotePlayerStatus{}
	if s.players != nil {
		ps = s.players.Status()
	}
	return RemoteStatus{
		Enabled:                true,
		Bind:                   s.Addr(),
		LANURLs:                s.LANURLs(),
		TLSEnabled:             s.tlsEnabled,
		LANExposed:             s.lanExposed,
		TokensActive:           uint32(stats.Active),
		TokensTotal:            uint32(stats.Total),
		RequestsTotal:          s.counters.requests.Load(),
		AuthFailuresTotal:      s.counters.authFailures.Load(),
		RateLimitedTotal:       s.counters.rateLimited.Load(),
		TicketMintsTotal:       s.counters.ticketMints.Load(),
		ActiveStreams:          uint32(s.counters.activeStreams.Load()),
		AuditRows:              uint32(stats.AuditRows),
		StartedAt:              s.startedAt.Unix(),
		PlayersOnline:          ps.PlayersOnline,
		PlayerCommandsTotal:    ps.CommandsTotal,
		PlayerCommandsRejected: ps.CommandsRejected,
		PlayerCommandsExpired:  ps.CommandsExpired,
		PlayerQueueDepth:       ps.QueueDepthTotal,
	}
}

// RemoteControlTelemetry implements diag.RemoteControlTelemetryProvider.
func (s *RemoteServer) RemoteControlTelemetry() diag.RemoteControlTelemetrySnapshot {
	st := s.Status()
	return diag.RemoteControlTelemetrySnapshot{
		Enabled:                st.Enabled,
		Bind:                   st.Bind,
		LANURLs:                st.LANURLs,
		TLSEnabled:             st.TLSEnabled,
		LANExposed:             st.LANExposed,
		TokensActive:           st.TokensActive,
		TokensTotal:            st.TokensTotal,
		RequestsTotal:          st.RequestsTotal,
		AuthFailuresTotal:      st.AuthFailuresTotal,
		RateLimitedTotal:       st.RateLimitedTotal,
		TicketMintsTotal:       st.TicketMintsTotal,
		ActiveStreams:          st.ActiveStreams,
		AuditRows:              st.AuditRows,
		StartedAt:              st.StartedAt,
		PlayersOnline:          st.PlayersOnline,
		PlayerCommandsTotal:    st.PlayerCommandsTotal,
		PlayerCommandsRejected: st.PlayerCommandsRejected,
		PlayerCommandsExpired:  st.PlayerCommandsExpired,
		PlayerQueueDepth:       st.PlayerQueueDepth,
	}
}

// Serve serves the console until ctx is canceled, then drains gracefully.
func (s *RemoteServer) Serve(ctx context.Context) error {
	if s == nil || s.server == nil {
		return nil
	}
	s.server.BaseContext = func(net.Listener) context.Context { return ctx }
	errCh := make(chan error, 1)
	go func() {
		var err error
		if s.tlsEnabled {
			err = s.server.ServeTLS(s.listener, s.tlsCert, s.tlsKey)
		} else {
			err = s.server.Serve(s.listener)
		}
		if err != nil && !errors.Is(err, http.ErrServerClosed) {
			errCh <- err
		}
		close(errCh)
	}()

	select {
	case <-ctx.Done():
		shutCtx, cancel := context.WithTimeout(context.Background(), s.shutdownTimeout)
		defer cancel()
		return s.server.Shutdown(shutCtx)
	case err := <-errCh:
		return err
	}
}

// Shutdown drains active connections within ctx.
func (s *RemoteServer) Shutdown(ctx context.Context) error {
	if s == nil || s.server == nil {
		return nil
	}
	err := s.server.Shutdown(ctx)
	// Shutdown only closes listeners that Serve registered; closing explicitly
	// also releases a bound-but-never-served listener (tests and early aborts).
	if s.listener != nil {
		_ = s.listener.Close()
	}
	return err
}

// remoteRequestIDKey carries the per-request correlation id.
type remoteRequestIDKey struct{}

// ServeHTTP is the single entry point: security headers, request id, Host gate,
// global rate limit, authentication for /api/v1, then route dispatch.
func (s *RemoteServer) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	requestID := newRemoteRequestID()
	ctx := context.WithValue(r.Context(), remoteRequestIDKey{}, requestID)
	r = r.WithContext(ctx)
	w.Header().Set("X-Request-Id", requestID)

	setRemoteSecurityHeaders(w)
	w.Header().Set("Cache-Control", "no-store")

	s.counters.requests.Add(1)

	if len(r.RequestURI) > remoteMaxRequestLineBytes {
		writeRemoteError(w, r, http.StatusRequestURITooLong, "invalid_request", "request URI too long")
		return
	}
	if !s.hostAllowed(r.Host) {
		writeRemoteError(w, r, http.StatusBadRequest, "invalid_host", "unrecognized Host header")
		return
	}
	if !s.globalLimiter.Allow() {
		s.counters.rateLimited.Add(1)
		w.Header().Set("Retry-After", "1")
		writeRemoteError(w, r, http.StatusTooManyRequests, "too_many_requests", "request rate limit exceeded")
		return
	}
	if s.allowLAN {
		peer, ok := remotePeerIP(r)
		if !ok || !s.peerAllowed(peer) {
			writeRemoteError(w, r, http.StatusForbidden, "forbidden", "peer is not on the local network")
			return
		}
	}

	path := r.URL.Path
	if path == "/api/v1" || strings.HasPrefix(path, "/api/v1/") {
		if r.Method == http.MethodPost && !s.mutationOriginAllowed(r) {
			writeRemoteError(w, r, http.StatusForbidden, "forbidden", "cross-site mutation blocked")
			return
		}
		s.counters.apiRequests.Add(1)
		info, ip, ok := s.authenticate(w, r)
		if !ok {
			return
		}
		if !s.allowTokenRequest(info.TokenID, ip) {
			s.counters.rateLimited.Add(1)
			w.Header().Set("Retry-After", "1")
			writeRemoteError(w, r, http.StatusTooManyRequests, "too_many_requests", "request rate limit exceeded")
			return
		}
		s.tokens.Touch(info.TokenID)
		ctx = context.WithValue(r.Context(), remoteTokenContextKey{}, info)
		ctx = context.WithValue(ctx, remoteClientIPContextKey{}, ip)
		if s.requestTimeout > 0 {
			timeoutCtx, cancel := context.WithTimeout(ctx, s.requestTimeout)
			defer cancel()
			ctx = timeoutCtx
		}
		r = r.WithContext(ctx)
		s.dispatchAPI(w, r)
		return
	}

	switch {
	case path == "/":
		s.counters.staticRequests.Add(1)
		s.serveUIIndex(w, r)
	case path == "/assets/app.js":
		s.counters.staticRequests.Add(1)
		s.serveUIAsset(w, r, "app.js")
	case path == "/assets/app.css":
		s.counters.staticRequests.Add(1)
		s.serveUIAsset(w, r, "app.css")
	case strings.HasPrefix(path, "/s/"):
		s.counters.streamRequests.Add(1)
		s.handleRemoteTicket(w, r)
	default:
		writeRemoteError(w, r, http.StatusNotFound, "not_found", "not found")
	}
}

// dispatchAPI routes an authenticated /api/v1 request.
func (s *RemoteServer) dispatchAPI(w http.ResponseWriter, r *http.Request) {
	path := r.URL.Path
	switch {
	case path == "/api/v1/status":
		s.handleRemoteStatus(w, r)
	case path == "/api/v1/players":
		s.handleRemotePlayers(w, r)
	case strings.HasPrefix(path, remotePlayerPathPrefix):
		s.dispatchRemotePlayer(w, r)
	case path == "/api/v1/library/artists":
		s.handleRemoteArtists(w, r)
	case path == "/api/v1/library/albums":
		s.handleRemoteAlbums(w, r)
	case strings.HasPrefix(path, "/api/v1/library/albums/"):
		id := strings.TrimPrefix(path, "/api/v1/library/albums/")
		if id == "" || strings.Contains(id, "/") {
			writeRemoteError(w, r, http.StatusNotFound, "not_found", "not found")
			return
		}
		s.handleRemoteAlbum(w, r, id)
	case strings.HasPrefix(path, "/api/v1/library/tracks/"):
		rest := strings.TrimPrefix(path, "/api/v1/library/tracks/")
		if strings.HasSuffix(rest, "/ticket") {
			id := strings.TrimSuffix(rest, "/ticket")
			if id == "" || strings.Contains(id, "/") {
				writeRemoteError(w, r, http.StatusNotFound, "not_found", "not found")
				return
			}
			s.handleRemoteTicketMint(w, r, id)
			return
		}
		if rest == "" || strings.Contains(rest, "/") {
			writeRemoteError(w, r, http.StatusNotFound, "not_found", "not found")
			return
		}
		s.handleRemoteTrack(w, r, rest)
	case path == "/api/v1/transfers":
		s.handleRemoteTransfers(w, r)
	case strings.HasPrefix(path, "/api/v1/transfers/"):
		rest := strings.TrimPrefix(path, "/api/v1/transfers/")
		if strings.HasSuffix(rest, "/close") {
			id := strings.TrimSuffix(rest, "/close")
			if id == "" || strings.Contains(id, "/") {
				writeRemoteError(w, r, http.StatusNotFound, "not_found", "not found")
				return
			}
			s.handleRemoteTransferClose(w, r, id)
			return
		}
		if rest == "" || strings.Contains(rest, "/") {
			writeRemoteError(w, r, http.StatusNotFound, "not_found", "not found")
			return
		}
		s.handleRemoteTransfer(w, r, rest)
	default:
		writeRemoteError(w, r, http.StatusNotFound, "not_found", "not found")
	}
}

// peerAllowed applies loopback/RFC1918/ULA/link-local plus configured CIDRs.
func (s *RemoteServer) peerAllowed(ip netip.Addr) bool {
	if ip.IsLoopback() || ip.IsPrivate() || ip.IsLinkLocalUnicast() {
		return true
	}
	for _, prefix := range s.allowCIDRs {
		if prefix.Contains(ip) {
			return true
		}
	}
	return false
}

// mutationOriginAllowed rejects cross-site POSTs. Bearer auth already makes
// classic CSRF impossible; this is defense in depth for a malicious page that
// somehow obtained a token.
func (s *RemoteServer) mutationOriginAllowed(r *http.Request) bool {
	if strings.EqualFold(strings.TrimSpace(r.Header.Get("Sec-Fetch-Site")), "cross-site") {
		return false
	}
	origin := strings.TrimSpace(r.Header.Get("Origin"))
	if origin == "" {
		return true
	}
	u, err := url.Parse(origin)
	if err != nil || (u.Scheme != "http" && u.Scheme != "https") {
		return false
	}
	if strings.EqualFold(u.Host, r.Host) {
		return true
	}
	_, trusted := s.allowedHosts[strings.ToLower(u.Hostname())]
	return trusted
}

// authenticate validates the bearer token and applies the per-IP failure budget.
func (s *RemoteServer) authenticate(w http.ResponseWriter, r *http.Request) (RemoteTokenInfo, string, bool) {
	ip := s.clientIP(r)
	if !s.throttle.allow(ip) {
		s.counters.rateLimited.Add(1)
		w.Header().Set("Retry-After", "60")
		writeRemoteError(w, r, http.StatusTooManyRequests, "too_many_requests", "too many failed attempts")
		return RemoteTokenInfo{}, ip, false
	}
	if _, ok := r.URL.Query()["token"]; ok {
		s.counters.authFailures.Add(1)
		s.throttle.noteFailure(ip)
		writeRemoteError(w, r, http.StatusUnauthorized, "unauthorized", "tokens are not accepted in the query string")
		return RemoteTokenInfo{}, ip, false
	}
	if _, ok := r.URL.Query()["access_token"]; ok {
		s.counters.authFailures.Add(1)
		s.throttle.noteFailure(ip)
		writeRemoteError(w, r, http.StatusUnauthorized, "unauthorized", "tokens are not accepted in the query string")
		return RemoteTokenInfo{}, ip, false
	}
	token, ok := remoteBearerToken(r)
	if !ok {
		s.counters.authFailures.Add(1)
		s.throttle.noteFailure(ip)
		w.Header().Set("WWW-Authenticate", "Bearer")
		writeRemoteError(w, r, http.StatusUnauthorized, "unauthorized", "missing or invalid access token")
		return RemoteTokenInfo{}, ip, false
	}
	info, ok := s.tokens.Authenticate(token)
	if !ok {
		s.counters.authFailures.Add(1)
		s.throttle.noteFailure(ip)
		s.logger.Warn("remote control: authentication failed",
			"ip", ip, "request_id", remoteRequestID(r))
		w.Header().Set("WWW-Authenticate", "Bearer")
		writeRemoteError(w, r, http.StatusUnauthorized, "unauthorized", "missing or invalid access token")
		return RemoteTokenInfo{}, ip, false
	}
	s.throttle.reset(ip)
	return info, ip, true
}

// allowTokenRequest applies the per-token/per-IP request budget.
func (s *RemoteServer) allowTokenRequest(tokenID, ip string) bool {
	key := tokenID + "|" + ip
	s.limiterMu.Lock()
	lim := s.limiters[key]
	if lim == nil {
		if len(s.limiters) > 512 {
			// Bounded memory: a long-lived console with many clients resets its
			// limiter map instead of growing without bound.
			s.limiters = make(map[string]*rate.Limiter, 16)
		}
		lim = rate.NewLimiter(rate.Limit(s.requestBudget), s.requestBurst)
		s.limiters[key] = lim
	}
	s.limiterMu.Unlock()
	return lim.Allow()
}

// hostAllowed enforces the DNS-rebinding Host allowlist.
func (s *RemoteServer) hostAllowed(hostport string) bool {
	host := remoteHostOnly(hostport)
	if host == "" {
		return false
	}
	if _, ok := s.allowedHosts[host]; ok {
		return true
	}
	// A bind host of localhost also accepts resolved loopback spellings.
	return false
}

// clientIP resolves the peer address, honoring X-Forwarded-For only when the
// operator opted in and the direct peer is loopback.
func (s *RemoteServer) clientIP(r *http.Request) string {
	if s.trustProxy {
		if peer, ok := remotePeerIP(r); ok && peer.IsLoopback() {
			if xff := strings.TrimSpace(r.Header.Get("X-Forwarded-For")); xff != "" {
				first := strings.TrimSpace(strings.Split(xff, ",")[0])
				if addr, err := netip.ParseAddr(first); err == nil {
					return addr.Unmap().String()
				}
			}
		}
	}
	if peer, ok := remotePeerIP(r); ok {
		return peer.String()
	}
	return ""
}

// setRemoteSecurityHeaders applies the console security policy to every reply,
// including errors and 304 responses.
func setRemoteSecurityHeaders(w http.ResponseWriter) {
	h := w.Header()
	h.Set("Content-Security-Policy", "default-src 'none'; script-src 'self'; style-src 'self'; img-src 'self' data:; media-src 'self' blob:; connect-src 'self'; font-src 'self'; base-uri 'none'; form-action 'none'; frame-ancestors 'none'")
	h.Set("X-Frame-Options", "DENY")
	h.Set("X-Content-Type-Options", "nosniff")
	h.Set("Referrer-Policy", "no-referrer")
	h.Set("Permissions-Policy", "camera=(), microphone=(), geolocation=(), payment=(), usb=()")
	h.Set("Cross-Origin-Opener-Policy", "same-origin")
	h.Set("Cross-Origin-Resource-Policy", "same-origin")
}

// remoteBearerToken extracts exactly one Bearer credential.
func remoteBearerToken(r *http.Request) (string, bool) {
	values := r.Header.Values("Authorization")
	if len(values) != 1 {
		return "", false
	}
	parts := strings.Fields(values[0])
	if len(parts) != 2 || !strings.EqualFold(parts[0], "bearer") {
		return "", false
	}
	token := parts[1]
	if len(token) == 0 || len(token) > 128 {
		return "", false
	}
	return token, true
}

// remotePeerIP parses the direct peer address from RemoteAddr only.
func remotePeerIP(r *http.Request) (netip.Addr, bool) {
	if r == nil {
		return netip.Addr{}, false
	}
	host := strings.TrimSpace(r.RemoteAddr)
	if h, _, err := net.SplitHostPort(host); err == nil {
		host = h
	}
	host = strings.Trim(host, "[]")
	addr, err := netip.ParseAddr(host)
	if err != nil {
		return netip.Addr{}, false
	}
	return addr.Unmap(), true
}

// remoteHostOnly strips a port and brackets, lowercasing the result.
func remoteHostOnly(hostport string) string {
	hostport = strings.TrimSpace(hostport)
	if hostport == "" {
		return ""
	}
	if h, _, err := net.SplitHostPort(hostport); err == nil {
		hostport = h
	}
	hostport = strings.Trim(hostport, "[]")
	return strings.ToLower(hostport)
}

// remoteBindIsLoopback reports whether a bind host is loopback-only.
func remoteBindIsLoopback(host string) bool {
	if strings.EqualFold(strings.TrimSpace(host), "localhost") {
		return true
	}
	if host == "" {
		return false
	}
	ip := net.ParseIP(strings.Trim(host, "[]"))
	return ip != nil && ip.IsLoopback()
}

// remoteLANURLs mirrors the M34 media-server URL discovery: a concrete LAN bind
// yields exactly that URL; a loopback/wildcard bind yields one URL per
// non-loopback IPv4 interface.
func remoteLANURLs(bind, boundAddr string) []string {
	_, port, err := net.SplitHostPort(boundAddr)
	if err != nil || port == "" {
		return nil
	}
	host, _, _ := net.SplitHostPort(bind)
	host = strings.Trim(host, "[]")
	if host != "" && host != "0.0.0.0" && host != "::" {
		if ip := net.ParseIP(host); ip != nil && !ip.IsLoopback() {
			return []string{"http://" + net.JoinHostPort(host, port)}
		}
		return nil
	}
	seen := make(map[string]struct{}, 4)
	out := make([]string, 0, 4)
	addrs, aerr := net.InterfaceAddrs()
	if aerr != nil {
		return nil
	}
	for _, addr := range addrs {
		ipNet, ok := addr.(*net.IPNet)
		if !ok || ipNet.IP == nil {
			continue
		}
		ip := ipNet.IP.To4()
		if ip == nil || ip.IsLoopback() || ip.IsLinkLocalUnicast() || ip.IsUnspecified() {
			continue
		}
		u := "http://" + net.JoinHostPort(ip.String(), port)
		if _, dup := seen[u]; dup {
			continue
		}
		seen[u] = struct{}{}
		out = append(out, u)
	}
	return out
}

// remoteRequestID returns the correlation id stored by ServeHTTP.
func remoteRequestID(r *http.Request) string {
	if r == nil {
		return ""
	}
	if id, ok := r.Context().Value(remoteRequestIDKey{}).(string); ok {
		return id
	}
	return ""
}

func newRemoteRequestID() string {
	raw := make([]byte, remoteRequestIDBytes)
	if _, err := rand.Read(raw); err != nil {
		return "unknown"
	}
	return hex.EncodeToString(raw)
}

// remoteTokenFromContext returns the authenticated token info.
func remoteTokenFromContext(r *http.Request) (RemoteTokenInfo, bool) {
	if r == nil {
		return RemoteTokenInfo{}, false
	}
	info, ok := r.Context().Value(remoteTokenContextKey{}).(RemoteTokenInfo)
	return info, ok
}

// remoteClientIPContextKey carries the resolved client IP for audit rows.
type remoteClientIPContextKey struct{}

// remoteClientIPFromContext returns the resolved client IP.
func remoteClientIPFromContext(r *http.Request) string {
	if r == nil {
		return ""
	}
	if ip, ok := r.Context().Value(remoteClientIPContextKey{}).(string); ok {
		return ip
	}
	return ""
}
