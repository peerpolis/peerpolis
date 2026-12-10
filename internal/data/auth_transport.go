package data

import (
	"context"
	"crypto/hmac"
	"crypto/rand"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net"
	"sync"
	"sync/atomic"
	"time"

	"github.com/libp2p/go-libp2p/core/host"
	"github.com/libp2p/go-libp2p/core/network"
	"github.com/libp2p/go-libp2p/core/peer"
	"github.com/libp2p/go-libp2p/core/protocol"
	ppnet "github.com/peerpolis/peerpolis/internal/network"
)

const (
	// BTProtocolID is the registered libp2p stream protocol for authenticated ISOLATED BitTorrent v2 traffic.
	BTProtocolID protocol.ID = "/peerpolis/bt/1.0.0"

	authTokenSize        = sha256.Size // 32 bytes
	authNonceSize        = 32          // 32 bytes
	authPreambleSize     = authTokenSize + authNonceSize
	authServerReplySize  = authNonceSize + sha256.Size
	authHandshakeTimeout = 5 * time.Second
)

var (
	// ErrAuthRejected indicates an unauthorized or invalid SwarmAuthToken handshake.
	ErrAuthRejected = errors.New("auth transport: swarm auth token rejected")
	// ErrUnknownRoute indicates a dial attempt to an unregistered virtual peer address.
	ErrUnknownRoute = errors.New("auth transport: unknown peer route")
)

// PeerEndpoint identifies a group peer discovered via encrypted PrivatePEXAnnouncement.
type PeerEndpoint struct {
	Libp2pPeerID string
	DirectAddrs  []string
	IsSeeder     bool
}

// PeerAdmissionFunc checks whether an authenticated private group peer (libp2p PeerID)
// is permitted to download/leech under the group's RatioPolicy (e.g. STRICT_RATIO).
// Applies EXCLUSIVELY to privateClient / AuthTransport; publicClient never uses it.
type PeerAdmissionFunc func(ctx context.Context, groupID string, remotePeerID string) (bool, error)

type registeredSwarm struct {
	groupID    string
	infoHashV2 []byte
	token      []byte
}

type peerRoute struct {
	virtualAddr *net.TCPAddr
	groupID     string
	infoHashV2  []byte
	token       []byte
	endpoint    PeerEndpoint
}

// AuthTransportConfig configures the authenticated transport layer for privateClient (ISOLATED swarms).
type AuthTransportConfig struct {
	// DirectListenAddr optionally binds a direct TCP listener guarded by the SwarmAuthToken preamble
	// (e.g. "127.0.0.1:0"). Empty disables the direct TCP listener (libp2p /peerpolis/bt/1.0.0 only).
	DirectListenAddr string
	// ProxyOnly (Core M33) removes the direct TCP dial fallback: isolated peers are
	// reachable only through the authenticated libp2p stream, which rides the
	// proxied TCP transport, so a proxied daemon never dials a peer directly.
	ProxyOnly bool
	// Limits (Core M33) paces private-plane connections with the composed
	// per-peer / per-transfer / per-plane / global caps. Nil keeps M2 behaviour.
	Limits *ppnet.Limits
	Logger *slog.Logger
}

// AuthTransport implements torrent.Dialer and torrent.Listener for privateClient, enforcing
// mutual SwarmAuthToken authentication over both /peerpolis/bt/1.0.0 libp2p streams and optional
// direct TCP sockets before a single BitTorrent protocol byte is exchanged.
type AuthTransport struct {
	libp2pHost host.Host
	directLis  net.Listener
	logger     *slog.Logger

	ctx    context.Context
	cancel context.CancelFunc
	wg     sync.WaitGroup

	acceptCh chan net.Conn
	localAdr *net.TCPAddr

	mu           sync.RWMutex
	swarms       map[string]registeredSwarm // key: groupID + "|" + hex(infoHashV2)
	routesByAddr map[string]peerRoute       // key: virtualAddr.String()
	routesByKey  map[string]*net.TCPAddr    // key: groupID + "|" + hex(infoHashV2) + "|" + peerKey
	admissionFn  PeerAdmissionFunc
	limits       *ppnet.Limits
	proxyOnly    bool
	closed       bool

	nextOutID atomic.Uint32
	nextInID  atomic.Uint32
}

// NewAuthTransport initializes AuthTransport, attaches the /peerpolis/bt/1.0.0 stream handler
// to libp2pHost (when non-nil), and optionally starts the SwarmAuthToken-gated direct TCP listener.
func NewAuthTransport(libp2pHost host.Host, cfg AuthTransportConfig) (*AuthTransport, error) {
	logger := cfg.Logger
	if logger == nil {
		logger = slog.Default()
	}

	ctx, cancel := context.WithCancel(context.Background())
	t := &AuthTransport{
		libp2pHost:   libp2pHost,
		logger:       logger,
		ctx:          ctx,
		cancel:       cancel,
		acceptCh:     make(chan net.Conn, 64),
		localAdr:     &net.TCPAddr{IP: net.IPv4(127, 64, 0, 1), Port: 17430},
		swarms:       make(map[string]registeredSwarm),
		routesByAddr: make(map[string]peerRoute),
		routesByKey:  make(map[string]*net.TCPAddr),
		limits:       cfg.Limits,
		proxyOnly:    cfg.ProxyOnly,
	}

	if cfg.DirectListenAddr != "" {
		lis, err := net.Listen("tcp", cfg.DirectListenAddr)
		if err != nil {
			cancel()
			return nil, fmt.Errorf("auth transport: listen direct tcp %q: %w", cfg.DirectListenAddr, err)
		}
		t.directLis = lis
		if tcpAddr, ok := lis.Addr().(*net.TCPAddr); ok {
			t.localAdr = tcpAddr
		}
		t.wg.Add(1)
		go t.acceptDirectLoop()
	}

	if libp2pHost != nil {
		libp2pHost.SetStreamHandler(BTProtocolID, t.handleLibp2pStream)
	}

	return t, nil
}

// DirectAddr returns the bound host:port of the SwarmAuthToken-gated direct TCP listener, if enabled.
func (t *AuthTransport) DirectAddr() string {
	if t.directLis == nil {
		return ""
	}
	return t.directLis.Addr().String()
}

// DirectAddrs returns a slice containing DirectAddr if enabled, or nil otherwise.
func (t *AuthTransport) DirectAddrs() []string {
	if a := t.DirectAddr(); a != "" {
		return []string{a}
	}
	return nil
}

// SetPeerAdmissionFunc installs an optional admission check (e.g. ContractEngine.ValidateDownloadAllowed)
// invoked on authenticated inbound private /peerpolis/bt/1.0.0 streams.
func (t *AuthTransport) SetPeerAdmissionFunc(fn PeerAdmissionFunc) {
	t.mu.Lock()
	defer t.mu.Unlock()
	t.admissionFn = fn
}

// RegisterSwarm registers an authorized ISOLATED swarm's SwarmAuthToken so inbound connections
// presenting this token are accepted into privateClient.
func (t *AuthTransport) RegisterSwarm(groupID string, infoHashV2, swarmAuthToken []byte) error {
	if groupID == "" || len(infoHashV2) != sha256.Size || len(swarmAuthToken) != authTokenSize {
		return errors.New("auth transport: register swarm requires group_id, 32-byte info_hash_v2, and 32-byte token")
	}
	key := swarmKey(groupID, infoHashV2)
	t.mu.Lock()
	defer t.mu.Unlock()
	t.swarms[key] = registeredSwarm{
		groupID:    groupID,
		infoHashV2: append([]byte(nil), infoHashV2...),
		token:      append([]byte(nil), swarmAuthToken...),
	}
	return nil
}

// UnregisterSwarm removes an isolated swarm from the accepted token registry and purges its routes.
func (t *AuthTransport) UnregisterSwarm(groupID string, infoHashV2 []byte) {
	key := swarmKey(groupID, infoHashV2)
	prefix := key + "|"

	t.mu.Lock()
	defer t.mu.Unlock()
	delete(t.swarms, key)
	for rk, vaddr := range t.routesByKey {
		if len(rk) >= len(prefix) && rk[:len(prefix)] == prefix {
			delete(t.routesByAddr, vaddr.String())
			delete(t.routesByKey, rk)
		}
	}
}

// RegisterPeerRoute maps a PrivatePEX-discovered peer endpoint for an ISOLATED swarm to a
// deterministic virtual *net.TCPAddr that privateClient's Dialer routes through AuthTransport.
func (t *AuthTransport) RegisterPeerRoute(
	groupID string,
	infoHashV2 []byte,
	swarmAuthToken []byte,
	ep PeerEndpoint,
) (*net.TCPAddr, error) {
	if groupID == "" || len(infoHashV2) != sha256.Size || len(swarmAuthToken) != authTokenSize {
		return nil, errors.New("auth transport: invalid swarm credentials for peer route")
	}
	if ep.Libp2pPeerID == "" && len(ep.DirectAddrs) == 0 {
		return nil, errors.New("auth transport: peer endpoint has neither libp2p_peer_id nor direct_addrs")
	}

	peerKey := ep.Libp2pPeerID
	if peerKey == "" {
		peerKey = ep.DirectAddrs[0]
	}
	rk := swarmKey(groupID, infoHashV2) + "|" + peerKey

	t.mu.Lock()
	defer t.mu.Unlock()

	if existing, ok := t.routesByKey[rk]; ok {
		// Refresh direct_addrs if updated.
		t.routesByAddr[existing.String()] = peerRoute{
			virtualAddr: existing,
			groupID:     groupID,
			infoHashV2:  append([]byte(nil), infoHashV2...),
			token:       append([]byte(nil), swarmAuthToken...),
			endpoint: PeerEndpoint{
				Libp2pPeerID: ep.Libp2pPeerID,
				DirectAddrs:  append([]string(nil), ep.DirectAddrs...),
				IsSeeder:     ep.IsSeeder,
			},
		}
		return existing, nil
	}

	vaddr := t.allocateVirtualAddr(64, t.nextOutID.Add(1))
	t.routesByKey[rk] = vaddr
	t.routesByAddr[vaddr.String()] = peerRoute{
		virtualAddr: vaddr,
		groupID:     groupID,
		infoHashV2:  append([]byte(nil), infoHashV2...),
		token:       append([]byte(nil), swarmAuthToken...),
		endpoint: PeerEndpoint{
			Libp2pPeerID: ep.Libp2pPeerID,
			DirectAddrs:  append([]string(nil), ep.DirectAddrs...),
			IsSeeder:     ep.IsSeeder,
		},
	}
	return vaddr, nil
}

func (t *AuthTransport) allocateVirtualAddr(secondOctet byte, seq uint32) *net.TCPAddr {
	// Maps seq into 127.<secondOctet>.<third>.<fourth>:<port> on loopback without colliding with 0/255.
	third := byte((seq >> 8) & 0xFF)
	fourth := byte((seq & 0xFE) | 0x01)
	port := 20000 + int(seq%40000)
	return &net.TCPAddr{
		IP:   net.IPv4(127, secondOctet, third, fourth),
		Port: port,
	}
}

// DialerNetwork implements torrent.Dialer.
func (t *AuthTransport) DialerNetwork() string {
	return "tcp"
}

// Dial implements torrent.Dialer for privateClient. It dials only registered isolated peer routes
// via /peerpolis/bt/1.0.0 (primary) or direct SwarmAuthToken-gated TCP (fallback), running the
// mutual SwarmAuthToken handshake before returning the net.Conn to anacrolix/torrent.
func (t *AuthTransport) Dial(ctx context.Context, addr string) (net.Conn, error) {
	t.mu.RLock()
	closed := t.closed
	route, ok := t.routesByAddr[addr]
	t.mu.RUnlock()
	if closed {
		return nil, net.ErrClosed
	}
	if !ok {
		return nil, fmt.Errorf("%w: %s", ErrUnknownRoute, addr)
	}

	var lastErr error

	// 1. Primary: libp2p /peerpolis/bt/1.0.0 authenticated stream.
	if t.libp2pHost != nil && route.endpoint.Libp2pPeerID != "" {
		pid, err := peer.Decode(route.endpoint.Libp2pPeerID)
		if err != nil {
			lastErr = fmt.Errorf("decode peer_id %q: %w", route.endpoint.Libp2pPeerID, err)
		} else if pid != t.libp2pHost.ID() {
			// Permit Circuit Relay v2 limited connections so isolated BEP 52 swarms work for
			// symmetric-NAT peers. Opening directly with the allow-limited context avoids blocking
			// in NewStream when the only available connection is a relayed one.
			streamCtx := network.WithAllowLimitedConn(ctx, "peerpolis-bt")
			s, err := t.libp2pHost.NewStream(streamCtx, pid, BTProtocolID)
			if err != nil {
				lastErr = fmt.Errorf("open %s to %s: %w", BTProtocolID, pid.String(), err)
			} else {
				conn := newStreamConn(s, t.localAdr, route.virtualAddr)
				if err := performClientAuthHandshake(conn, route.infoHashV2, route.token); err != nil {
					_ = s.Reset()
					lastErr = err
				} else {
					if paced := t.pacePrivateConn(conn); paced != nil {
						return paced, nil
					}
					return conn, nil
				}
			}
		}
	}

	// Core M33: a proxied daemon must not create a direct socket to a peer. The
	// authenticated libp2p stream above is proxied transitively, so with ProxyOnly
	// there is no fallback at all.
	if t.proxyOnly {
		if lastErr == nil {
			lastErr = errors.New("auth transport: direct dial disabled (proxy-only mode)")
		}
		return nil, fmt.Errorf("%w: %s: %v", ErrUnknownRoute, addr, lastErr)
	}

	// 2. Fallback: direct TCP dial with identical SwarmAuthToken preamble.
	dialer := &net.Dialer{Timeout: authHandshakeTimeout}
	for _, directAddr := range route.endpoint.DirectAddrs {
		rawConn, err := dialer.DialContext(ctx, "tcp", directAddr)
		if err != nil {
			lastErr = fmt.Errorf("dial direct %s: %w", directAddr, err)
			continue
		}
		if err := performClientAuthHandshake(rawConn, route.infoHashV2, route.token); err != nil {
			_ = rawConn.Close()
			lastErr = err
			continue
		}
		wrapped := net.Conn(&virtualAddrConn{
			Conn:       rawConn,
			localAddr:  t.localAdr,
			remoteAddr: route.virtualAddr,
		})
		if paced := t.pacePrivateConn(wrapped); paced != nil {
			return paced, nil
		}
		return wrapped, nil
	}

	if lastErr == nil {
		lastErr = errors.New("auth transport: no reachable endpoint for peer")
	}
	return nil, lastErr
}

// pacePrivateConn applies the composed M33 private-plane caps to one peer
// connection. A nil result means "unlimited, use the connection unchanged".
func (t *AuthTransport) pacePrivateConn(conn net.Conn) net.Conn {
	if t == nil || t.limits == nil || conn == nil {
		return nil
	}
	pacer := t.limits.NewConnPacer(ppnet.ClassPeer, ppnet.PlanePrivate)
	if pacer == nil {
		return nil
	}
	return pacer.Wrap(conn)
}

// Accept implements torrent.Listener for privateClient, yielding only connections that passed
// the SwarmAuthToken handshake.
func (t *AuthTransport) Accept() (net.Conn, error) {
	select {
	case conn, ok := <-t.acceptCh:
		if !ok {
			return nil, net.ErrClosed
		}
		return conn, nil
	case <-t.ctx.Done():
		return nil, net.ErrClosed
	}
}

// Addr implements torrent.Listener.
func (t *AuthTransport) Addr() net.Addr {
	return t.localAdr
}

func (t *AuthTransport) acceptDirectLoop() {
	defer t.wg.Done()
	for {
		rawConn, err := t.directLis.Accept()
		if err != nil {
			return
		}
		t.wg.Add(1)
		go func(c net.Conn) {
			defer t.wg.Done()
			t.handleInboundConn(c, "direct-tcp", c.RemoteAddr().String(), nil)
		}(rawConn)
	}
}

func (t *AuthTransport) handleLibp2pStream(s network.Stream) {
	remotePeer := s.Conn().RemotePeer().String()
	vRemote := t.allocateVirtualAddr(65, t.nextInID.Add(1))
	conn := newStreamConn(s, t.localAdr, vRemote)
	t.handleInboundConn(conn, "libp2p", remotePeer, func() {
		_ = s.Reset()
	})
}

func (t *AuthTransport) handleInboundConn(conn net.Conn, transportKind, remoteLabel string, onReject func()) {
	sw, err := t.performServerAuthHandshake(conn)
	if err != nil {
		t.logger.Debug("auth transport: rejected unauthorized peer",
			"transport", transportKind,
			"remote", remoteLabel,
			"err", err,
		)
		if onReject != nil {
			onReject()
		} else {
			_ = conn.Close()
		}
		return
	}

	// Enforce private group reciprocity admission (STRICT_RATIO) on authenticated libp2p peers.
	t.mu.RLock()
	admitFn := t.admissionFn
	t.mu.RUnlock()
	if admitFn != nil && transportKind == "libp2p" && remoteLabel != "" {
		admitCtx, cancel := context.WithTimeout(t.ctx, authHandshakeTimeout)
		allowed, aerr := admitFn(admitCtx, sw.groupID, remoteLabel)
		cancel()
		if aerr != nil || !allowed {
			t.logger.Info("auth transport: rejected peer by group reciprocity policy",
				"group_id", sw.groupID,
				"remote", remoteLabel,
				"allowed", allowed,
				"err", aerr,
			)
			if onReject != nil {
				onReject()
			} else {
				_ = conn.Close()
			}
			return
		}
	}

	// Wrap direct TCP conns with synthetic loopback address if needed so privateClient accepts cleanly.
	accepted := conn
	if _, ok := conn.(*streamConn); !ok {
		vRemote := t.allocateVirtualAddr(65, t.nextInID.Add(1))
		accepted = &virtualAddrConn{
			Conn:       conn,
			localAddr:  t.localAdr,
			remoteAddr: vRemote,
		}
	}

	select {
	case t.acceptCh <- accepted:
		t.logger.Debug("auth transport: accepted authenticated isolated peer",
			"transport", transportKind,
			"group_id", sw.groupID,
			"remote", remoteLabel,
		)
	case <-t.ctx.Done():
		_ = accepted.Close()
	}
}

func (t *AuthTransport) matchRegisteredSwarm(candidateToken []byte) (registeredSwarm, bool) {
	if len(candidateToken) != authTokenSize {
		return registeredSwarm{}, false
	}
	t.mu.RLock()
	defer t.mu.RUnlock()

	var matched registeredSwarm
	found := false
	for _, sw := range t.swarms {
		if hmac.Equal(sw.token, candidateToken) {
			matched = sw
			found = true
		}
	}
	return matched, found
}

// performClientAuthHandshake executes the initiator side of the mutual SwarmAuthToken handshake:
//  1. Initiator -> Responder (64B): SwarmAuthToken(32B) || ClientNonce(32B)
//  2. Responder -> Initiator (64B): ServerNonce(32B) || HMAC-SHA256(SwarmAuthToken, domain || ClientNonce || ServerNonce || InfoHashV2)
func performClientAuthHandshake(conn net.Conn, infoHashV2, token []byte) error {
	if len(infoHashV2) != sha256.Size || len(token) != authTokenSize {
		return errors.New("auth handshake client: invalid info_hash_v2 or token length")
	}
	if err := conn.SetDeadline(time.Now().Add(authHandshakeTimeout)); err != nil {
		return fmt.Errorf("auth handshake client: set deadline: %w", err)
	}
	defer func() { _ = conn.SetDeadline(time.Time{}) }()

	var preamble [authPreambleSize]byte
	copy(preamble[:authTokenSize], token)
	clientNonce := preamble[authTokenSize:]
	if _, err := rand.Read(clientNonce); err != nil {
		return fmt.Errorf("auth handshake client: generate nonce: %w", err)
	}

	if err := writeAll(conn, preamble[:]); err != nil {
		return fmt.Errorf("auth handshake client: write preamble: %w", err)
	}

	var reply [authServerReplySize]byte
	if _, err := io.ReadFull(conn, reply[:]); err != nil {
		return fmt.Errorf("%w: read server proof: %v", ErrAuthRejected, err)
	}

	serverNonce := reply[:authNonceSize]
	serverMAC := reply[authNonceSize:]
	expectedMAC := computeServerAuthMAC(token, clientNonce, serverNonce, infoHashV2)
	if !hmac.Equal(expectedMAC, serverMAC) {
		return fmt.Errorf("%w: invalid server MAC", ErrAuthRejected)
	}
	return nil
}

// performServerAuthHandshake executes the responder side of the mutual SwarmAuthToken handshake.
// Any unknown token, wrong group, truncated preamble, or raw "\x13BitTorrent protocol" header
// fails constant-time verification immediately with 0 BitTorrent bytes exchanged.
func (t *AuthTransport) performServerAuthHandshake(conn net.Conn) (registeredSwarm, error) {
	if err := conn.SetDeadline(time.Now().Add(authHandshakeTimeout)); err != nil {
		return registeredSwarm{}, fmt.Errorf("auth handshake server: set deadline: %w", err)
	}
	defer func() { _ = conn.SetDeadline(time.Time{}) }()

	var preamble [authPreambleSize]byte
	if _, err := io.ReadFull(conn, preamble[:]); err != nil {
		return registeredSwarm{}, fmt.Errorf("%w: read preamble: %v", ErrAuthRejected, err)
	}

	candidateToken := preamble[:authTokenSize]
	clientNonce := preamble[authTokenSize:]

	sw, ok := t.matchRegisteredSwarm(candidateToken)
	if !ok {
		return registeredSwarm{}, ErrAuthRejected
	}

	var reply [authServerReplySize]byte
	serverNonce := reply[:authNonceSize]
	if _, err := rand.Read(serverNonce); err != nil {
		return registeredSwarm{}, fmt.Errorf("auth handshake server: generate nonce: %w", err)
	}
	mac := computeServerAuthMAC(sw.token, clientNonce, serverNonce, sw.infoHashV2)
	copy(reply[authNonceSize:], mac)

	if err := writeAll(conn, reply[:]); err != nil {
		return registeredSwarm{}, fmt.Errorf("auth handshake server: write proof: %w", err)
	}
	return sw, nil
}

func computeServerAuthMAC(token, clientNonce, serverNonce, infoHashV2 []byte) []byte {
	mac := hmac.New(sha256.New, token)
	_, _ = mac.Write([]byte("peerpolis:bt:v1:srv:"))
	_, _ = mac.Write(clientNonce)
	_, _ = mac.Write(serverNonce)
	_, _ = mac.Write(infoHashV2)
	return mac.Sum(nil)
}

func writeAll(w io.Writer, b []byte) error {
	for len(b) > 0 {
		n, err := w.Write(b)
		if err != nil {
			return err
		}
		b = b[n:]
	}
	return nil
}

func swarmKey(groupID string, infoHashV2 []byte) string {
	return groupID + "|" + hex.EncodeToString(infoHashV2)
}

// Close stops the /peerpolis/bt/1.0.0 handler, closes the optional direct TCP listener,
// drains queued connections, and wakes Accept().
func (t *AuthTransport) Close() error {
	t.mu.Lock()
	if t.closed {
		t.mu.Unlock()
		return nil
	}
	t.closed = true
	t.mu.Unlock()

	if t.libp2pHost != nil {
		t.libp2pHost.RemoveStreamHandler(BTProtocolID)
	}
	t.cancel()

	var err error
	if t.directLis != nil {
		err = t.directLis.Close()
	}
	t.wg.Wait()

	for {
		select {
		case c := <-t.acceptCh:
			_ = c.Close()
		default:
			return err
		}
	}
}

// streamConn adapts a libp2p network.Stream to net.Conn with synthetic TCP addresses
// compatible with anacrolix/torrent peer tracking.
type streamConn struct {
	network.Stream
	localAddr  net.Addr
	remoteAddr net.Addr
}

func newStreamConn(s network.Stream, localAddr, remoteAddr net.Addr) *streamConn {
	return &streamConn{
		Stream:     s,
		localAddr:  localAddr,
		remoteAddr: remoteAddr,
	}
}

func (c *streamConn) LocalAddr() net.Addr  { return c.localAddr }
func (c *streamConn) RemoteAddr() net.Addr { return c.remoteAddr }

type virtualAddrConn struct {
	net.Conn
	localAddr  net.Addr
	remoteAddr net.Addr
}

func (c *virtualAddrConn) LocalAddr() net.Addr  { return c.localAddr }
func (c *virtualAddrConn) RemoteAddr() net.Addr { return c.remoteAddr }
