package api

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"
	"log/slog"
	"net"
	"net/http"
	"net/netip"
	"os"
	"path/filepath"
	"sort"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/peerpolis/peerpolis/internal/config"
	"github.com/peerpolis/peerpolis/internal/diag"
	"github.com/peerpolis/peerpolis/internal/library"
	ppnet "github.com/peerpolis/peerpolis/internal/network"
)

const (
	mediaServerShutdownTimeout = 5 * time.Second
	mediaServerReadHeader      = 10 * time.Second
	mediaServerReadTimeout     = 30 * time.Second
	mediaServerIdleTimeout     = 60 * time.Second
	mediaServerMaxHeaderBytes  = 32 << 10
	mediaServerMaxSOAPBody     = 256 << 10
	mediaServerStallTimeout    = 90 * time.Second
	mediaServerPageLimit       = 1000
)

// MediaServerLibrary is the read-only projection the media server needs. It is
// satisfied by NewLibraryMediaSource and never exposes a mutable library API.
type MediaServerLibrary interface {
	AlbumGroups(ctx context.Context) ([]library.AlbumGroup, error)
	Artists(ctx context.Context) ([]library.ArtistGroup, error)
	ArtistAlbums(ctx context.Context, albumArtist string) ([]library.AlbumGroup, error)
	AlbumTracks(ctx context.Context, albumArtist, album string) ([]library.Item, error)
	AlbumByObjectID(ctx context.Context, objectID string) (library.AlbumGroup, error)
	ArtistByObjectID(ctx context.Context, objectID string) (string, error)
	TrackByObjectID(ctx context.Context, objectID string) (*library.Item, error)
	SystemUpdateID(ctx context.Context) (uint32, error)
	Root() string
}

// libraryMediaSource adapts the unified library service to MediaServerLibrary.
type libraryMediaSource struct {
	browse *library.BrowseIndex
	root   string
}

// NewLibraryMediaSource builds the read-only browse projection over svc.
func NewLibraryMediaSource(svc *library.Service) MediaServerLibrary {
	if svc == nil {
		return nil
	}
	return &libraryMediaSource{browse: library.NewBrowseIndex(svc.Store()), root: svc.Root()}
}

func (l *libraryMediaSource) AlbumGroups(ctx context.Context) ([]library.AlbumGroup, error) {
	return l.browse.AlbumGroups(ctx)
}

func (l *libraryMediaSource) Artists(ctx context.Context) ([]library.ArtistGroup, error) {
	return l.browse.Artists(ctx)
}

func (l *libraryMediaSource) ArtistAlbums(ctx context.Context, albumArtist string) ([]library.AlbumGroup, error) {
	return l.browse.ArtistAlbums(ctx, albumArtist)
}

func (l *libraryMediaSource) AlbumTracks(ctx context.Context, albumArtist, album string) ([]library.Item, error) {
	return l.browse.AlbumTracks(ctx, albumArtist, album)
}

func (l *libraryMediaSource) AlbumByObjectID(ctx context.Context, objectID string) (library.AlbumGroup, error) {
	return l.browse.AlbumByObjectID(ctx, objectID)
}

func (l *libraryMediaSource) ArtistByObjectID(ctx context.Context, objectID string) (string, error) {
	return l.browse.ArtistByObjectID(ctx, objectID)
}

func (l *libraryMediaSource) TrackByObjectID(ctx context.Context, objectID string) (*library.Item, error) {
	return l.browse.TrackByObjectID(ctx, objectID)
}

func (l *libraryMediaSource) SystemUpdateID(ctx context.Context) (uint32, error) {
	return l.browse.SystemUpdateID(ctx)
}

func (l *libraryMediaSource) Root() string { return l.root }

// MediaServerOptions configures the opt-in, local-network-only media server.
type MediaServerOptions struct {
	Bind                    string
	AllowLAN                bool
	DLNA                    bool
	Subsonic                bool
	Username                string
	PasswordSealed          string
	KeyFile                 string
	ConfigDir               string
	DisplayName             string
	AllowCIDRs              []string
	MaxStreams              int
	MaxStreamsPerClient     int
	MaxAPIRequestsPerClient int
	ArtMaxBytes             int64
	DeviceID                string
	Library                 MediaServerLibrary
	Logger                  *slog.Logger
	// StreamBaseURL is the daemon's loopback HTTP stream base
	// (http://127.0.0.1:PORT). Cast source registration only accepts URLs under
	// this base, never arbitrary loopback/admin services.
	StreamBaseURL string

	// Test seams.
	StallTimeout time.Duration
	Clock        func() time.Time
	SSDP         SSDPTransport // injected transport; nil uses a real UDP socket
	DisableSSDP  bool
}

// MediaServerStatus is the redacted status exposed by gRPC/diagnostics/CLI.
type MediaServerStatus struct {
	Enabled              bool
	Bind                 string
	LANURLs              []string
	DLNAEnabled          bool
	SubsonicEnabled      bool
	CredentialConfigured bool
	Username             string
	DisplayName          string
	ActiveStreams        uint32
	RequestsTotal        uint64
	BytesServedTotal     uint64
}

// mediaServerCounters holds process-scoped, redacted-safe counters.
type mediaServerCounters struct {
	requests         atomic.Uint64
	requestsDLNA     atomic.Uint64
	requestsSubsonic atomic.Uint64
	requestsMedia    atomic.Uint64
	requestsArt      atomic.Uint64
	bytesMedia       atomic.Uint64
	bytesArt         atomic.Uint64
	activeStreams    atomic.Int64
	authFailures     atomic.Uint64
	authThrottled    atomic.Uint64
	nonLocal         atomic.Uint64
	capRejections    atomic.Uint64
	ssdpIn           atomic.Uint64
	ssdpOut          atomic.Uint64
	ssdpMalformed    atomic.Uint64
	coverFile        atomic.Uint64
	coverPlaceholder atomic.Uint64
}

// MediaServer is the read-only DLNA/UPnP AV + Subsonic-compatible HTTP face.
type MediaServer struct {
	bind        string
	allowLAN    bool
	dlna        bool
	subsonic    bool
	displayName string
	udn         string
	lib         MediaServerLibrary
	cred        mediaServerCredential
	throttle    *authFailureThrottle
	cidrs       []netip.Prefix
	caps        *mediaServerCaps
	counters    mediaServerCounters
	artMaxBytes int64
	artCache    *artMemoryCache
	streamBase  string
	castMu      sync.Mutex
	castStreams map[string]castStreamEntry
	castArt     map[string]castArtEntry
	castArtSeq  uint64
	castClient  *http.Client
	stall       time.Duration
	clock       func() time.Time
	logger      *slog.Logger

	listener        net.Listener
	server          *http.Server
	ssdp            SSDPTransport
	ownsSSDP        bool
	ssdpErr         error
	ssdpStopOnce    sync.Once
	shutdownOnce    sync.Once
	shutdownTimeout time.Duration
}

// NewMediaServer validates the configuration, binds the TCP listener (fail-fast)
// and resolves the credential. SSDP is attached best-effort: a TV that cannot
// discover us must never take the daemon down.
func NewMediaServer(opts MediaServerOptions) (*MediaServer, error) {
	if opts.Library == nil {
		return nil, errors.New("new media server: library projection is required")
	}
	bind := strings.TrimSpace(opts.Bind)
	if bind == "" {
		bind = config.DefaultMediaServerAddr
	}
	if !opts.AllowLAN {
		if err := ValidateLoopbackAddr(bind); err != nil {
			return nil, fmt.Errorf("new media server: %w", err)
		}
	}
	if opts.DLNA && !opts.AllowLAN {
		return nil, errors.New("new media server: dlna requires allow_lan (a loopback LOCATION is unreachable by a TV)")
	}
	if !opts.DLNA && !opts.Subsonic {
		return nil, errors.New("new media server: at least one of dlna or subsonic must be enabled")
	}

	logger := opts.Logger
	if logger == nil {
		logger = slog.Default()
	}
	lis, err := net.Listen("tcp", bind)
	if err != nil {
		return nil, fmt.Errorf("listen media server %q: %w", bind, err)
	}
	streamBase := strings.TrimRight(strings.TrimSpace(opts.StreamBaseURL), "/")
	s := &MediaServer{
		bind:        bind,
		streamBase:  streamBase,
		castStreams: make(map[string]castStreamEntry),
		castArt:     make(map[string]castArtEntry),
		castClient: &http.Client{
			Timeout: 0,
			Transport: &http.Transport{
				Proxy: nil,
				DialContext: (&net.Dialer{
					Timeout: 5 * time.Second,
				}).DialContext,
				ResponseHeaderTimeout: 15 * time.Second,
				DisableCompression:    true,
			},
			CheckRedirect: func(*http.Request, []*http.Request) error {
				return http.ErrUseLastResponse
			},
		},
		allowLAN:        opts.AllowLAN,
		dlna:            opts.DLNA,
		subsonic:        opts.Subsonic,
		displayName:     mediaServerDisplayName(opts.DisplayName),
		udn:             mediaServerUDN(opts.DeviceID),
		lib:             opts.Library,
		artMaxBytes:     opts.ArtMaxBytes,
		artCache:        newArtMemoryCache(64, 32<<20),
		stall:           opts.StallTimeout,
		clock:           opts.Clock,
		logger:          logger,
		listener:        lis,
		shutdownTimeout: mediaServerShutdownTimeout,
	}
	if s.artMaxBytes <= 0 {
		s.artMaxBytes = config.DefaultMediaServerArtMaxBytes
	}
	if s.stall <= 0 {
		s.stall = mediaServerStallTimeout
	}
	if s.clock == nil {
		s.clock = time.Now
	}
	maxStreams := opts.MaxStreams
	if maxStreams <= 0 {
		maxStreams = config.DefaultMediaServerMaxStreams
	}
	maxPerClient := opts.MaxStreamsPerClient
	if maxPerClient <= 0 {
		maxPerClient = config.DefaultMediaServerMaxStreamsPerClient
	}
	maxAPI := opts.MaxAPIRequestsPerClient
	if maxAPI <= 0 {
		maxAPI = config.DefaultMediaServerMaxAPIRequestsPerClient
	}
	s.caps = newMediaServerCaps(maxStreams, maxPerClient, maxAPI)
	for _, raw := range opts.AllowCIDRs {
		prefixes, perr := ppnet.ParseCIDRs([]string{raw})
		if perr != nil {
			_ = lis.Close()
			return nil, fmt.Errorf("new media server: allow_cidrs %q: %w", raw, perr)
		}
		s.cidrs = append(s.cidrs, prefixes...)
	}

	cred, cerr := resolveMediaServerCredential(opts.Username, opts.PasswordSealed, opts.KeyFile, opts.ConfigDir)
	if cerr != nil {
		_ = lis.Close()
		return nil, fmt.Errorf("new media server: %w", cerr)
	}
	s.cred = cred
	s.throttle = newAuthFailureThrottle(mediaServerAuthFailureLimit, mediaServerAuthFailureWindow, s.clock)

	mux := http.NewServeMux()
	mux.HandleFunc("/dlna/desc.xml", s.handleDescription)
	mux.HandleFunc("/dlna/scpd/", s.handleSCPD)
	mux.HandleFunc("/dlna/ctl/", s.handleControl)
	mux.HandleFunc("/media/", s.handleMedia)
	mux.HandleFunc("/cast/", s.handleCastStream)
	mux.HandleFunc("/cast-art/", s.handleCastArt)
	mux.HandleFunc("/art/", s.handleArt)
	mux.HandleFunc("/rest/", s.handleSubsonic)
	s.server = &http.Server{
		Handler:           s.guard(mux),
		ReadHeaderTimeout: mediaServerReadHeader,
		ReadTimeout:       mediaServerReadTimeout,
		IdleTimeout:       mediaServerIdleTimeout,
		MaxHeaderBytes:    mediaServerMaxHeaderBytes,
	}

	if s.dlna && !opts.DisableSSDP {
		if opts.SSDP != nil {
			s.ssdp = opts.SSDP
		} else if transport, terr := newUDPSDPTransport(nil); terr == nil {
			s.ssdp = transport
			s.ownsSSDP = true
		} else {
			s.ssdpErr = terr
			logger.Warn("media server: SSDP unavailable; DLNA discovery degraded to direct URL",
				"err", terr)
		}
	}
	return s, nil
}

// Addr returns the bound TCP address.
func (s *MediaServer) Addr() string {
	if s == nil || s.listener == nil {
		return ""
	}
	return s.listener.Addr().String()
}

// BaseURL returns the http://<addr> base URL for the bound address.
func (s *MediaServer) BaseURL() string {
	addr := s.Addr()
	if addr == "" {
		return ""
	}
	return "http://" + addr
}

// DescriptionURL returns the loopback/first-reachable UPnP device description URL.
func (s *MediaServer) DescriptionURL() string {
	if urls := s.LANURLs(); len(urls) > 0 {
		return urls[0] + "/dlna/desc.xml"
	}
	if base := s.BaseURL(); base != "" {
		return base + "/dlna/desc.xml"
	}
	return ""
}

// SubsonicBaseURL returns the /rest base URL a Subsonic client should configure.
func (s *MediaServer) SubsonicBaseURL() string {
	if urls := s.LANURLs(); len(urls) > 0 {
		return urls[0] + "/rest"
	}
	if base := s.BaseURL(); base != "" {
		return base + "/rest"
	}
	return ""
}

// lanIfaceCandidate represents one candidate non-loopback IPv4 interface for
// LAN URL advertisement.
type lanIfaceCandidate struct {
	Name string
	IP   string
}

// isVirtualInterfaceName reports whether name matches a container bridge,
// hypervisor bridge, or VPN/tunnel interface that should rank behind physical
// LAN interfaces.
func isVirtualInterfaceName(name string) bool {
	lower := strings.ToLower(strings.TrimSpace(name))
	for _, prefix := range []string{
		"docker",
		"virbr",
		"br-",
		"veth",
		"cni",
		"flannel",
		"podman",
		"tailscale",
		"wg",
		"tun",
		"tap",
		"utun",
		"zt",
		"lxc",
		"lxd",
		"vboxnet",
		"vmnet",
	} {
		if strings.HasPrefix(lower, prefix) {
			return true
		}
	}
	return false
}

// rankLANInterfaces orders candidate LAN interface IPs so physical/routable
// interfaces precede virtual bridges and tunnels, with deterministic
// tie-breaking and IP deduplication.
func rankLANInterfaces(ifaces []lanIfaceCandidate) []string {
	if len(ifaces) == 0 {
		return nil
	}
	ranked := make([]lanIfaceCandidate, 0, len(ifaces))
	for _, cand := range ifaces {
		ip := strings.TrimSpace(cand.IP)
		if ip == "" {
			continue
		}
		ranked = append(ranked, lanIfaceCandidate{
			Name: strings.TrimSpace(cand.Name),
			IP:   ip,
		})
	}
	sort.SliceStable(ranked, func(i, j int) bool {
		vi := isVirtualInterfaceName(ranked[i].Name)
		vj := isVirtualInterfaceName(ranked[j].Name)
		if vi != vj {
			return !vi
		}
		if ranked[i].Name != ranked[j].Name {
			return ranked[i].Name < ranked[j].Name
		}
		return ranked[i].IP < ranked[j].IP
	})
	seen := make(map[string]struct{}, len(ranked))
	out := make([]string, 0, len(ranked))
	for _, cand := range ranked {
		if _, dup := seen[cand.IP]; dup {
			continue
		}
		seen[cand.IP] = struct{}{}
		out = append(out, cand.IP)
	}
	return out
}

// LANURLs returns one http://<lan-ip>:<port> URL per non-loopback IPv4 interface,
// ranking physical LAN interfaces ahead of virtual bridges and tunnels.
// It is empty when the listener is bound to loopback or a specific LAN address is
// already known (then it contains exactly that address).
func (s *MediaServer) LANURLs() []string {
	if s == nil || s.listener == nil {
		return nil
	}
	_, port, err := net.SplitHostPort(s.listener.Addr().String())
	if err != nil || port == "" {
		return nil
	}
	host, _, _ := net.SplitHostPort(s.bind)
	if host != "" && host != "0.0.0.0" && host != "::" {
		if ip := net.ParseIP(host); ip != nil && !ip.IsLoopback() {
			return []string{"http://" + net.JoinHostPort(host, port)}
		}
		return nil
	}
	ifaces, ierr := net.Interfaces()
	if ierr != nil {
		return nil
	}
	var candidates []lanIfaceCandidate
	for _, iface := range ifaces {
		if iface.Flags&net.FlagUp == 0 || iface.Flags&net.FlagLoopback != 0 {
			continue
		}
		addrs, aerr := iface.Addrs()
		if aerr != nil {
			continue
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
			candidates = append(candidates, lanIfaceCandidate{
				Name: iface.Name,
				IP:   ip.String(),
			})
		}
	}
	ips := rankLANInterfaces(candidates)
	out := make([]string, 0, len(ips))
	for _, ip := range ips {
		out = append(out, "http://"+net.JoinHostPort(ip, port))
	}
	return out
}

// Status returns the redacted media-server status.
func (s *MediaServer) Status() MediaServerStatus {
	if s == nil {
		return MediaServerStatus{}
	}
	return MediaServerStatus{
		Enabled:              true,
		Bind:                 s.Addr(),
		LANURLs:              s.LANURLs(),
		DLNAEnabled:          s.dlna && s.ssdp != nil,
		SubsonicEnabled:      s.subsonic,
		CredentialConfigured: s.cred.configured,
		Username:             s.cred.username,
		DisplayName:          s.displayName,
		ActiveStreams:        uint32(s.counters.activeStreams.Load()),
		RequestsTotal:        s.counters.requests.Load(),
		BytesServedTotal:     s.counters.bytesMedia.Load() + s.counters.bytesArt.Load(),
	}
}

// MediaServerTelemetry implements diag.MediaServerTelemetryProvider.
func (s *MediaServer) MediaServerTelemetry() diag.MediaServerTelemetrySnapshot {
	st := s.Status()
	return diag.MediaServerTelemetrySnapshot{
		Enabled:              st.Enabled,
		Bind:                 st.Bind,
		LANURLs:              st.LANURLs,
		DLNAEnabled:          st.DLNAEnabled,
		SubsonicEnabled:      st.SubsonicEnabled,
		CredentialConfigured: st.CredentialConfigured,
		Username:             st.Username,
		DisplayName:          st.DisplayName,
		ActiveStreams:        st.ActiveStreams,
		RequestsTotal:        st.RequestsTotal,
		BytesServedTotal:     st.BytesServedTotal,
		AuthFailuresTotal:    s.counters.authFailures.Load() + s.counters.authThrottled.Load(),
		SSDPPacketsTotal:     s.counters.ssdpIn.Load() + s.counters.ssdpOut.Load(),
	}
}

// Serve serves both protocol faces until ctx is canceled, then drains and stops
// SSDP (ssdp:byebye) before shutting the HTTP listener down.
func (s *MediaServer) Serve(ctx context.Context) error {
	s.server.BaseContext = func(net.Listener) context.Context { return ctx }
	errCh := make(chan error, 1)
	go func() {
		if err := s.server.Serve(s.listener); err != nil && !errors.Is(err, http.ErrServerClosed) {
			errCh <- err
		}
		close(errCh)
	}()

	ssdpDone := make(chan struct{})
	if s.ssdp != nil {
		go func() {
			defer close(ssdpDone)
			s.runSSDP(ctx)
		}()
	} else {
		close(ssdpDone)
	}

	select {
	case <-ctx.Done():
		<-ssdpDone
		shutCtx, cancel := context.WithTimeout(context.Background(), s.shutdownTimeout)
		defer cancel()
		return s.server.Shutdown(shutCtx)
	case err := <-errCh:
		if s.ssdp != nil {
			s.stopSSDP()
			<-ssdpDone
		}
		return err
	}
}

// Shutdown stops discovery and drains active connections within ctx.
func (s *MediaServer) Shutdown(ctx context.Context) error {
	if s == nil || s.server == nil {
		return nil
	}
	s.shutdownOnce.Do(func() {
		s.stopSSDP()
	})
	return s.server.Shutdown(ctx)
}

// guard enforces the local-network peer gate for every route and counts requests.
func (s *MediaServer) guard(next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		ip, ok := mediaServerRemoteIP(r)
		if !ok || !s.peerAllowed(ip) {
			s.counters.nonLocal.Add(1)
			if strings.HasPrefix(r.URL.Path, "/rest/") {
				writeSubsonicErrorStatus(w, r, http.StatusForbidden,
					subsonicErrNotAuthorized, "peer is not on the local network")
				return
			}
			http.Error(w, "forbidden: peer is not on the local network", http.StatusForbidden)
			return
		}
		s.counters.requests.Add(1)
		switch {
		case strings.HasPrefix(r.URL.Path, "/rest/"):
			s.counters.requestsSubsonic.Add(1)
		case strings.HasPrefix(r.URL.Path, "/media/"), strings.HasPrefix(r.URL.Path, "/cast/"):
			s.counters.requestsMedia.Add(1)
		case strings.HasPrefix(r.URL.Path, "/art/"), strings.HasPrefix(r.URL.Path, "/cast-art/"):
			s.counters.requestsArt.Add(1)
		default:
			s.counters.requestsDLNA.Add(1)
		}
		next.ServeHTTP(&mediaServerStallWriter{ResponseWriter: w, stall: s.stall}, r)
	})
}

// peerAllowed applies loopback/RFC1918/ULA/link-local plus configured CIDRs.
func (s *MediaServer) peerAllowed(ip netip.Addr) bool {
	if ip.IsLoopback() || ip.IsPrivate() || ip.IsLinkLocalUnicast() {
		return true
	}
	for _, prefix := range s.cidrs {
		if prefix.Contains(ip) {
			return true
		}
	}
	return false
}

// mediaServerRemoteIP extracts the peer address from RemoteAddr only. Forwarded
// headers are never trusted: there is no proxy in front of this listener.
func mediaServerRemoteIP(r *http.Request) (netip.Addr, bool) {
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

// mediaServerDisplayName returns the configured DLNA friendly name or a
// hostname-derived default.
func mediaServerDisplayName(configured string) string {
	if trimmed := strings.TrimSpace(configured); trimmed != "" {
		return trimmed
	}
	host, err := os.Hostname()
	if err != nil || strings.TrimSpace(host) == "" {
		return "PeerPolis"
	}
	return fmt.Sprintf("PeerPolis (%s)", host)
}

// mediaServerUDN derives a stable UUID-shaped UDN from the device identity. It is
// one-way, so it never publishes the node's multihash device id.
func mediaServerUDN(deviceID string) string {
	sum := sha256.Sum256([]byte("peerpolis-dlna-udn|" + deviceID))
	var b [16]byte
	copy(b[:], sum[:16])
	b[6] = (b[6] & 0x0f) | 0x50 // RFC 4122 version 5
	b[8] = (b[8] & 0x3f) | 0x80 // RFC 4122 variant
	return fmt.Sprintf("uuid:%s-%s-%s-%s-%s",
		hex.EncodeToString(b[0:4]), hex.EncodeToString(b[4:6]),
		hex.EncodeToString(b[6:8]), hex.EncodeToString(b[8:10]),
		hex.EncodeToString(b[10:16]))
}

// mediaServerCaps bounds concurrent streams and browse requests per source IP.
type mediaServerCaps struct {
	mu           sync.Mutex
	streams      int
	streamsByIP  map[string]int
	apiByIP      map[string]int
	maxStreams   int
	maxPerClient int
	maxAPI       int
}

func newMediaServerCaps(maxStreams, maxPerClient, maxAPI int) *mediaServerCaps {
	return &mediaServerCaps{
		streamsByIP:  make(map[string]int),
		apiByIP:      make(map[string]int),
		maxStreams:   maxStreams,
		maxPerClient: maxPerClient,
		maxAPI:       maxAPI,
	}
}

func (c *mediaServerCaps) acquireStream(ip string) bool {
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.streams >= c.maxStreams {
		return false
	}
	if c.streamsByIP[ip] >= c.maxPerClient {
		return false
	}
	c.streams++
	c.streamsByIP[ip]++
	return true
}

func (c *mediaServerCaps) releaseStream(ip string) {
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.streamsByIP[ip] <= 1 {
		delete(c.streamsByIP, ip)
	} else {
		c.streamsByIP[ip]--
	}
	if c.streams > 0 {
		c.streams--
	}
}

func (c *mediaServerCaps) acquireAPI(ip string) bool {
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.apiByIP[ip] >= c.maxAPI {
		return false
	}
	c.apiByIP[ip]++
	return true
}

func (c *mediaServerCaps) releaseAPI(ip string) {
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.apiByIP[ip] <= 1 {
		delete(c.apiByIP, ip)
	} else {
		c.apiByIP[ip]--
	}
}

// mediaServerStallWriter aborts a connection that stops making progress and
// counts the bytes actually written.
type mediaServerStallWriter struct {
	http.ResponseWriter
	stall   time.Duration
	lastSet time.Time
	counter *atomic.Uint64
}

func (w *mediaServerStallWriter) Write(b []byte) (int, error) {
	if w.stall > 0 {
		now := time.Now()
		if w.lastSet.IsZero() || now.Sub(w.lastSet) > w.stall/2 {
			_ = http.NewResponseController(w.ResponseWriter).SetWriteDeadline(now.Add(w.stall))
			w.lastSet = now
		}
	}
	n, err := w.ResponseWriter.Write(b)
	if w.counter != nil && n > 0 {
		w.counter.Add(uint64(n))
	}
	return n, err
}

// Unwrap lets http.NewResponseController reach the underlying writer.
func (w *mediaServerStallWriter) Unwrap() http.ResponseWriter { return w.ResponseWriter }

// clientIPString returns the peer IP for cap accounting, or "" when unknown.
func clientIPString(r *http.Request) string {
	addr, ok := mediaServerRemoteIP(r)
	if !ok {
		return ""
	}
	return addr.String()
}

// mediaServerMime resolves the best Content-Type for an item.
func mediaServerMime(it *library.Item) string {
	if mime := strings.TrimSpace(it.MIMEType); mime != "" {
		return mime
	}
	if mime := detectMediaMime(it.RelPath); mime != "" {
		return mime
	}
	return "application/octet-stream"
}

// safeHeaderValue strips control characters from a value before it is placed in a
// response header.
func safeHeaderValue(value string) string {
	return strings.Map(func(r rune) rune {
		if r == '\r' || r == '\n' || r == 0 {
			return -1
		}
		return r
	}, value)
}

// libraryRelDir returns the POSIX directory of an item's relative path.
func libraryRelDir(it *library.Item) string {
	dir := filepath.ToSlash(filepath.Dir(it.RelPath))
	if dir == "." {
		return ""
	}
	return dir
}
