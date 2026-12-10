package network

import (
	"context"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"math"
	"sync"
	"time"

	"github.com/libp2p/go-libp2p/core/connmgr"
	libp2pcrypto "github.com/libp2p/go-libp2p/core/crypto"
	libp2pnet "github.com/libp2p/go-libp2p/core/network"
	"github.com/libp2p/go-libp2p/core/peer"
	"github.com/libp2p/go-libp2p/core/pnet"
	"github.com/libp2p/go-libp2p/core/transport"
	libp2pquic "github.com/libp2p/go-libp2p/p2p/transport/quic"
	"github.com/libp2p/go-libp2p/p2p/transport/quicreuse"
	"github.com/libp2p/go-libp2p/p2p/transport/tcp"
	"github.com/libp2p/go-libp2p/p2p/transport/tcpreuse"
	ma "github.com/multiformats/go-multiaddr"
	pbv1 "github.com/peerpolis/peerpolis/pkg/protocol/v1"
	"golang.org/x/time/rate"
	"google.golang.org/protobuf/proto"
)

const (
	// MinUploadCapBytesPerSec enforces the Public Reciprocity Principle floor (16 KiB/s)
	// whenever a non-zero upload cap is configured. 0 means unlimited (rate.Inf).
	MinUploadCapBytesPerSec uint64 = 16 * 1024

	// DefaultTorrentUploadBurst ensures anacrolix/torrent PeerConn.upload ReserveN
	// never panics on standard 16 KiB (or up to 128 KiB) BitTorrent chunk requests.
	DefaultTorrentUploadBurst = 128 * 1024
	// DefaultTorrentDownloadBurst ensures anacrolix/torrent rateLimitedReader always
	// has a safe positive burst above 16 KiB chunk reads.
	DefaultTorrentDownloadBurst = 64 * 1024
	// DefaultLibp2pBurst keeps control-plane handshakes and AutoNAT/Relay signaling responsive.
	DefaultLibp2pBurst = 64 * 1024

	// DefaultBandwidthEvalInterval is the default schedule re-evaluation cadence.
	DefaultBandwidthEvalInterval = 15 * time.Second

	minutesPerDay = 24 * 60
)

var (
	// ErrUploadFloorViolation is returned when a policy requests a non-zero upload cap below MinUploadCapBytesPerSec.
	ErrUploadFloorViolation = fmt.Errorf("bandwidth policy: non-zero upload_bps must be at least %d bytes/sec (16 KiB/s) to preserve reciprocity", MinUploadCapBytesPerSec)
	// ErrInvalidBandwidthWindow is returned when a BandwidthWindow has invalid days or minute-of-day bounds.
	ErrInvalidBandwidthWindow = errors.New("bandwidth policy: invalid schedule window")
)

// BandwidthGovernorConfig configures BandwidthGovernor initialization and schedule cadence.
type BandwidthGovernorConfig struct {
	InitialPolicy *pbv1.BandwidthPolicy
	EvalInterval  time.Duration
	Clock         func() time.Time
	Logger        *slog.Logger
	OnChange      func(uploadBps, downloadBps uint64, activeLabel string)
}

// BandwidthGovernor enforces global and time-windowed upload/download caps dynamically across
// both go-libp2p transports/streams and SwarmEngine (privateClient & publicClient) using pure-Go
// token buckets without recreating clients or dropping active swarms.
type BandwidthGovernor struct {
	torrentUp   *rate.Limiter
	torrentDown *rate.Limiter
	libp2pUp    *rate.Limiter
	libp2pDown  *rate.Limiter

	evalInterval time.Duration
	clock        func() time.Time
	logger       *slog.Logger
	onChange     func(uploadBps, downloadBps uint64, activeLabel string)

	mu            sync.RWMutex
	policy        *pbv1.BandwidthPolicy
	effectiveUp   uint64
	effectiveDown uint64
	activeLabel   string
}

// ValidatePolicy validates global and scheduled bandwidth settings, enforcing the strict
// non-zero upload reciprocity floor (>= 16 KiB/s) while allowing 0 = unlimited.
func ValidatePolicy(p *pbv1.BandwidthPolicy) error {
	if p == nil {
		return nil
	}
	if p.UploadBps > 0 && p.UploadBps < MinUploadCapBytesPerSec {
		return fmt.Errorf("%w: global upload_bps=%d", ErrUploadFloorViolation, p.UploadBps)
	}
	for i, w := range p.Schedules {
		if w == nil {
			return fmt.Errorf("%w: schedule[%d] is nil", ErrInvalidBandwidthWindow, i)
		}
		if w.StartMinute >= minutesPerDay || w.EndMinute >= minutesPerDay {
			return fmt.Errorf("%w: schedule[%d] start_minute (%d) and end_minute (%d) must be in [0, 1439]",
				ErrInvalidBandwidthWindow, i, w.StartMinute, w.EndMinute)
		}
		if w.StartMinute == w.EndMinute {
			return fmt.Errorf("%w: schedule[%d] start_minute and end_minute must differ (%d)",
				ErrInvalidBandwidthWindow, i, w.StartMinute)
		}
		for _, d := range w.DaysOfWeek {
			if d > 6 {
				return fmt.Errorf("%w: schedule[%d] invalid day_of_week %d (expected 0=Sun..6=Sat)",
					ErrInvalidBandwidthWindow, i, d)
			}
		}
		if w.UploadBps > 0 && w.UploadBps < MinUploadCapBytesPerSec {
			return fmt.Errorf("%w: schedule[%d] upload_bps=%d", ErrUploadFloorViolation, i, w.UploadBps)
		}
	}
	return nil
}

// ClampUploadCap preserves 0 (unlimited) and defensively clamps any non-zero upload cap below
// MinUploadCapBytesPerSec up to MinUploadCapBytesPerSec so leech-only upload rates are impossible.
func ClampUploadCap(bps uint64) uint64 {
	if bps == 0 {
		return 0
	}
	if bps < MinUploadCapBytesPerSec {
		return MinUploadCapBytesPerSec
	}
	return bps
}

// EvaluatePolicyAt evaluates policy at timestamp now, returning the active (uploadBps, downloadBps, windowLabel).
// Supports weekday filters, local vs UTC wall-clock evaluation, and overnight wrap-around windows
// where start_minute > end_minute (e.g. 23:00-06:00).
func EvaluatePolicyAt(p *pbv1.BandwidthPolicy, now time.Time) (uploadBps, downloadBps uint64, label string) {
	if p == nil {
		return 0, 0, "global"
	}
	for i, w := range p.Schedules {
		if w == nil || w.StartMinute >= minutesPerDay || w.EndMinute >= minutesPerDay || w.StartMinute == w.EndMinute {
			continue
		}
		if windowMatches(w, now) {
			lbl := w.Label
			if lbl == "" {
				lbl = fmt.Sprintf("window-%d", i)
			}
			return ClampUploadCap(w.UploadBps), w.DownloadBps, lbl
		}
	}
	return ClampUploadCap(p.UploadBps), p.DownloadBps, "global"
}

func windowMatches(w *pbv1.BandwidthWindow, now time.Time) bool {
	t := now
	if w.UseUtc {
		t = now.UTC()
	}
	minute := uint32(t.Hour()*60 + t.Minute())
	today := uint32(t.Weekday())
	yesterday := (today + 6) % 7

	if w.StartMinute < w.EndMinute {
		return dayMatches(w.DaysOfWeek, today) && minute >= w.StartMinute && minute < w.EndMinute
	}
	// Overnight wrap-around (e.g. 23:00-06:00):
	//   - [start, 24:00) belongs to today's weekday schedule
	//   - [00:00, end)   continues yesterday's weekday schedule across midnight
	if minute >= w.StartMinute && dayMatches(w.DaysOfWeek, today) {
		return true
	}
	if minute < w.EndMinute && dayMatches(w.DaysOfWeek, yesterday) {
		return true
	}
	return false
}

func dayMatches(days []uint32, weekday uint32) bool {
	if len(days) == 0 {
		return true
	}
	for _, d := range days {
		if d == weekday {
			return true
		}
	}
	return false
}

// NewBandwidthGovernor creates a BandwidthGovernor with non-nil rate limiters ready for immediate
// wiring into both SwarmEngine and go-libp2p transports.
func NewBandwidthGovernor(cfg BandwidthGovernorConfig) (*BandwidthGovernor, error) {
	evalInterval := cfg.EvalInterval
	if evalInterval <= 0 {
		evalInterval = DefaultBandwidthEvalInterval
	}
	clock := cfg.Clock
	if clock == nil {
		clock = time.Now
	}
	logger := cfg.Logger
	if logger == nil {
		logger = slog.Default()
	}

	var initial *pbv1.BandwidthPolicy
	if cfg.InitialPolicy != nil {
		initial = sanitizeClampedPolicy(cfg.InitialPolicy)
	} else {
		initial = &pbv1.BandwidthPolicy{}
	}

	g := &BandwidthGovernor{
		torrentUp:    rate.NewLimiter(rate.Inf, DefaultTorrentUploadBurst),
		torrentDown:  rate.NewLimiter(rate.Inf, DefaultTorrentDownloadBurst),
		libp2pUp:     rate.NewLimiter(rate.Inf, DefaultLibp2pBurst),
		libp2pDown:   rate.NewLimiter(rate.Inf, DefaultLibp2pBurst),
		evalInterval: evalInterval,
		clock:        clock,
		logger:       logger,
		onChange:     cfg.OnChange,
		policy:       initial,
		activeLabel:  "global",
	}
	g.EvaluateNow()
	return g, nil
}

// SetPolicy strictly validates p (rejecting non-zero upload caps < 16 KiB/s), updates the active
// policy, immediately recalculates and applies effective limits in-place, and returns the live snapshot.
func (g *BandwidthGovernor) SetPolicy(p *pbv1.BandwidthPolicy) (*pbv1.BandwidthPolicy, error) {
	if p == nil {
		p = &pbv1.BandwidthPolicy{}
	}
	if err := ValidatePolicy(p); err != nil {
		return nil, err
	}

	cloned := proto.Clone(p).(*pbv1.BandwidthPolicy)
	cloned.UpdatedAt = g.clock().UTC().Unix()
	cloned.EffectiveUploadBps = 0
	cloned.EffectiveDownloadBps = 0
	cloned.ActiveWindowLabel = ""

	g.mu.Lock()
	g.policy = cloned
	g.mu.Unlock()

	g.EvaluateNow()
	return g.Policy(), nil
}

// Policy returns a thread-safe clone of the configured policy annotated with live effective limits.
func (g *BandwidthGovernor) Policy() *pbv1.BandwidthPolicy {
	g.mu.RLock()
	defer g.mu.RUnlock()

	out := &pbv1.BandwidthPolicy{}
	if g.policy != nil {
		out = proto.Clone(g.policy).(*pbv1.BandwidthPolicy)
	}
	out.EffectiveUploadBps = g.effectiveUp
	out.EffectiveDownloadBps = g.effectiveDown
	out.ActiveWindowLabel = g.activeLabel
	return out
}

// EffectiveLimits returns the currently enforced (uploadBps, downloadBps, activeWindowLabel).
func (g *BandwidthGovernor) EffectiveLimits() (uploadBps, downloadBps uint64, label string) {
	g.mu.RLock()
	defer g.mu.RUnlock()
	return g.effectiveUp, g.effectiveDown, g.activeLabel
}

// EvaluateNow evaluates the active policy against the governor clock and applies any cap changes
// atomically to both SwarmEngine and libp2p token-bucket limiters.
func (g *BandwidthGovernor) EvaluateNow() {
	now := g.clock()

	g.mu.Lock()
	up, down, label := EvaluatePolicyAt(g.policy, now)
	changed := up != g.effectiveUp || down != g.effectiveDown || label != g.activeLabel
	g.effectiveUp = up
	g.effectiveDown = down
	g.activeLabel = label
	cb := g.onChange
	g.mu.Unlock()

	applyLimiterRate(g.torrentUp, up, DefaultTorrentUploadBurst, 1<<20)
	applyLimiterRate(g.torrentDown, down, DefaultTorrentDownloadBurst, 1<<20)
	applyLimiterRate(g.libp2pUp, up, DefaultLibp2pBurst, 512*1024)
	applyLimiterRate(g.libp2pDown, down, DefaultLibp2pBurst, 512*1024)

	if changed {
		g.logger.Info("bandwidth governor applied effective limits",
			"window", label,
			"upload_bps", up,
			"download_bps", down,
		)
		if cb != nil {
			cb(up, down, label)
		}
	}
}

// Run periodically evaluates bandwidth schedules until ctx is canceled.
func (g *BandwidthGovernor) Run(ctx context.Context) error {
	g.EvaluateNow()
	ticker := time.NewTicker(g.evalInterval)
	defer ticker.Stop()
	for {
		select {
		case <-ctx.Done():
			return nil
		case <-ticker.C:
			g.EvaluateNow()
		}
	}
}

// TorrentUploadLimiter returns the shared dynamic upload limiter wired to privateClient and publicClient.
func (g *BandwidthGovernor) TorrentUploadLimiter() *rate.Limiter {
	return g.torrentUp
}

// TorrentDownloadLimiter returns the shared dynamic download limiter wired to privateClient and publicClient.
func (g *BandwidthGovernor) TorrentDownloadLimiter() *rate.Limiter {
	return g.torrentDown
}

// Libp2pUploadLimiter returns the dynamic upload limiter used by wrapped libp2p transports and streams.
func (g *BandwidthGovernor) Libp2pUploadLimiter() *rate.Limiter {
	return g.libp2pUp
}

// Libp2pDownloadLimiter returns the dynamic download limiter used by wrapped libp2p transports and streams.
func (g *BandwidthGovernor) Libp2pDownloadLimiter() *rate.Limiter {
	return g.libp2pDown
}

// WrapReader wraps r with the governor's dynamic download token bucket.
func (g *BandwidthGovernor) WrapReader(ctx context.Context, r io.Reader) io.Reader {
	if ctx == nil {
		ctx = context.Background()
	}
	return &throttledReader{ctx: ctx, r: r, limiter: g.libp2pDown}
}

// WrapWriter wraps w with the governor's dynamic upload token bucket.
func (g *BandwidthGovernor) WrapWriter(ctx context.Context, w io.Writer) io.Writer {
	if ctx == nil {
		ctx = context.Background()
	}
	return &throttledWriter{ctx: ctx, w: w, limiter: g.libp2pUp}
}

// WrapTCPTransport constructs a standard go-libp2p TCP transport wrapped with dynamic stream rate limiting.
// Extra tcp.Option values (for example the exclusive M33 proxy dialer) are passed through.
func (g *BandwidthGovernor) WrapTCPTransport(
	upgrader transport.Upgrader,
	rcmgr libp2pnet.ResourceManager,
	sharedTCP *tcpreuse.ConnMgr,
	opts ...tcp.Option,
) (transport.Transport, error) {
	inner, err := tcp.NewTCPTransport(upgrader, rcmgr, sharedTCP, opts...)
	if err != nil {
		return nil, err
	}
	return &rateLimitedTransport{
		inner:   inner,
		upLim:   g.libp2pUp,
		downLim: g.libp2pDown,
	}, nil
}

// WrapQUICTransport constructs a standard go-libp2p QUIC transport wrapped with dynamic stream rate limiting.
func (g *BandwidthGovernor) WrapQUICTransport(
	key libp2pcrypto.PrivKey,
	connManager *quicreuse.ConnManager,
	psk pnet.PSK,
	gater connmgr.ConnectionGater,
	rcmgr libp2pnet.ResourceManager,
) (transport.Transport, error) {
	inner, err := libp2pquic.NewTransport(key, connManager, psk, gater, rcmgr)
	if err != nil {
		return nil, err
	}
	return &rateLimitedTransport{
		inner:   inner,
		upLim:   g.libp2pUp,
		downLim: g.libp2pDown,
	}, nil
}

func applyLimiterRate(l *rate.Limiter, bps uint64, minBurst, maxBurst int) {
	if l == nil {
		return
	}
	if bps == 0 {
		l.SetBurst(maxBurst)
		l.SetLimit(rate.Inf)
		return
	}
	burst := minBurst
	if bps < uint64(math.MaxInt) {
		// Allow up to ~0.25s of burst clamped between [minBurst, maxBurst] for smooth pacing
		// while always satisfying anacrolix/torrent minimum chunk burst invariants.
		quarter := int(bps / 4)
		if quarter > burst {
			burst = quarter
		}
	}
	if burst > maxBurst {
		burst = maxBurst
	}
	if burst < minBurst {
		burst = minBurst
	}
	l.SetBurst(burst)
	l.SetLimit(rate.Limit(bps))
}

func sanitizeClampedPolicy(p *pbv1.BandwidthPolicy) *pbv1.BandwidthPolicy {
	cloned := proto.Clone(p).(*pbv1.BandwidthPolicy)
	cloned.UploadBps = ClampUploadCap(cloned.UploadBps)
	for _, w := range cloned.Schedules {
		if w != nil {
			w.UploadBps = ClampUploadCap(w.UploadBps)
		}
	}
	return cloned
}

func pacingChunkSize(l *rate.Limiter) int {
	burst := l.Burst()
	if burst <= 0 {
		burst = 4096
	}
	lim := l.Limit()
	if lim == rate.Inf {
		return burst
	}
	// Target <= 100ms per token wait slice so dynamic policy changes and cancellation react quickly.
	slice := int(float64(lim) / 10.0)
	if slice < 4096 {
		slice = 4096
	}
	if slice > burst {
		slice = burst
	}
	return slice
}

func waitLimiterTokens(ctx context.Context, l *rate.Limiter, n int) error {
	if n <= 0 || l == nil || l.Limit() == rate.Inf {
		return nil
	}
	for remaining := n; remaining > 0; {
		if l.Limit() == rate.Inf {
			return nil
		}
		chunk := pacingChunkSize(l)
		if chunk > remaining {
			chunk = remaining
		}
		if err := l.WaitN(ctx, chunk); err != nil {
			return err
		}
		remaining -= chunk
	}
	return nil
}

type throttledReader struct {
	ctx     context.Context
	r       io.Reader
	limiter *rate.Limiter
}

func (tr *throttledReader) Read(p []byte) (int, error) {
	if tr.limiter == nil || tr.limiter.Limit() == rate.Inf {
		return tr.r.Read(p)
	}
	maxChunk := pacingChunkSize(tr.limiter)
	if len(p) > maxChunk {
		p = p[:maxChunk]
	}
	n, err := tr.r.Read(p)
	if n > 0 {
		if werr := waitLimiterTokens(tr.ctx, tr.limiter, n); werr != nil && err == nil {
			return n, werr
		}
	}
	return n, err
}

type throttledWriter struct {
	ctx     context.Context
	w       io.Writer
	limiter *rate.Limiter
}

func (tw *throttledWriter) Write(p []byte) (int, error) {
	if tw.limiter == nil || tw.limiter.Limit() == rate.Inf {
		return tw.w.Write(p)
	}
	total := 0
	for len(p) > 0 {
		if tw.limiter.Limit() == rate.Inf {
			n, err := tw.w.Write(p)
			return total + n, err
		}
		chunk := pacingChunkSize(tw.limiter)
		if chunk > len(p) {
			chunk = len(p)
		}
		if err := waitLimiterTokens(tw.ctx, tw.limiter, chunk); err != nil {
			return total, err
		}
		n, err := tw.w.Write(p[:chunk])
		total += n
		if err != nil {
			return total, err
		}
		p = p[n:]
	}
	return total, nil
}

// rateLimitedTransport wraps a libp2p transport.Transport so every MuxedStream opened or accepted
// respects BandwidthGovernor's dynamic libp2p upload/download rate limiters.
type rateLimitedTransport struct {
	inner   transport.Transport
	upLim   *rate.Limiter
	downLim *rate.Limiter
}

var (
	_ transport.Transport = (*rateLimitedTransport)(nil)
	_ io.Closer           = (*rateLimitedTransport)(nil)
)

func (t *rateLimitedTransport) Dial(ctx context.Context, raddr ma.Multiaddr, p peer.ID) (transport.CapableConn, error) {
	c, err := t.inner.Dial(ctx, raddr, p)
	if err != nil {
		return nil, err
	}
	return &rateLimitedCapableConn{
		CapableConn: c,
		tpt:         t,
		upLim:       t.upLim,
		downLim:     t.downLim,
	}, nil
}

func (t *rateLimitedTransport) CanDial(addr ma.Multiaddr) bool {
	return t.inner.CanDial(addr)
}

func (t *rateLimitedTransport) Listen(laddr ma.Multiaddr) (transport.Listener, error) {
	lis, err := t.inner.Listen(laddr)
	if err != nil {
		return nil, err
	}
	return &rateLimitedListener{
		Listener: lis,
		tpt:      t,
		upLim:    t.upLim,
		downLim:  t.downLim,
	}, nil
}

func (t *rateLimitedTransport) Protocols() []int {
	return t.inner.Protocols()
}

func (t *rateLimitedTransport) Proxy() bool {
	return t.inner.Proxy()
}

func (t *rateLimitedTransport) Close() error {
	if closer, ok := t.inner.(io.Closer); ok {
		return closer.Close()
	}
	return nil
}

type rateLimitedListener struct {
	transport.Listener
	tpt     *rateLimitedTransport
	upLim   *rate.Limiter
	downLim *rate.Limiter
}

func (l *rateLimitedListener) Accept() (transport.CapableConn, error) {
	c, err := l.Listener.Accept()
	if err != nil {
		return nil, err
	}
	return &rateLimitedCapableConn{
		CapableConn: c,
		tpt:         l.tpt,
		upLim:       l.upLim,
		downLim:     l.downLim,
	}, nil
}

type rateLimitedCapableConn struct {
	transport.CapableConn
	tpt     *rateLimitedTransport
	upLim   *rate.Limiter
	downLim *rate.Limiter
}

func (c *rateLimitedCapableConn) Transport() transport.Transport {
	return c.tpt
}

func (c *rateLimitedCapableConn) OpenStream(ctx context.Context) (libp2pnet.MuxedStream, error) {
	s, err := c.CapableConn.OpenStream(ctx)
	if err != nil {
		return nil, err
	}
	return &rateLimitedMuxedStream{
		MuxedStream: s,
		upLim:       c.upLim,
		downLim:     c.downLim,
	}, nil
}

func (c *rateLimitedCapableConn) AcceptStream() (libp2pnet.MuxedStream, error) {
	s, err := c.CapableConn.AcceptStream()
	if err != nil {
		return nil, err
	}
	return &rateLimitedMuxedStream{
		MuxedStream: s,
		upLim:       c.upLim,
		downLim:     c.downLim,
	}, nil
}

type rateLimitedMuxedStream struct {
	libp2pnet.MuxedStream
	upLim   *rate.Limiter
	downLim *rate.Limiter
}

func (s *rateLimitedMuxedStream) Read(p []byte) (int, error) {
	if s.downLim == nil || s.downLim.Limit() == rate.Inf {
		return s.MuxedStream.Read(p)
	}
	maxChunk := pacingChunkSize(s.downLim)
	if len(p) > maxChunk {
		p = p[:maxChunk]
	}
	n, err := s.MuxedStream.Read(p)
	if n > 0 {
		_ = waitLimiterTokens(context.Background(), s.downLim, n)
	}
	return n, err
}

func (s *rateLimitedMuxedStream) Write(p []byte) (int, error) {
	if s.upLim == nil || s.upLim.Limit() == rate.Inf {
		return s.MuxedStream.Write(p)
	}
	total := 0
	for len(p) > 0 {
		if s.upLim.Limit() == rate.Inf {
			n, err := s.MuxedStream.Write(p)
			return total + n, err
		}
		chunk := pacingChunkSize(s.upLim)
		if chunk > len(p) {
			chunk = len(p)
		}
		_ = waitLimiterTokens(context.Background(), s.upLim, chunk)
		n, err := s.MuxedStream.Write(p[:chunk])
		total += n
		if err != nil {
			return total, err
		}
		p = p[n:]
	}
	return total, nil
}
