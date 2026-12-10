package network

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"net"
	"sync"

	"golang.org/x/time/rate"
)

// Class identifies a bandwidth-limit scope in the Core M33 composition model.
type Class string

const (
	// ClassGlobal is the existing BandwidthGovernor value (global caps + schedules).
	ClassGlobal Class = "global"
	// ClassPlane is a per-client-plane cap ("private" or "public").
	ClassPlane Class = "plane"
	// ClassTransfer is a per-transfer cap (info_hash for BitTorrent-backed
	// transfers, transfer_id for transfers the daemon pumps itself).
	ClassTransfer Class = "transfer"
	// ClassPeer is a per-remote-address cap.
	ClassPeer Class = "peer"
)

// ErrInvalidLimitPlane indicates a plane name that is neither private nor public.
var ErrInvalidLimitPlane = errors.New("network limits: unknown plane")

// Plane names used as ClassPlane keys and as [transfer.limits] plane caps.
const (
	// PlanePrivate is the ISOLATED client plane (privateClient / AuthTransport).
	PlanePrivate = "private"
	// PlanePublic is the HYBRID_RECIPROCAL / PUBLIC_OPEN client plane.
	PlanePublic = "public"
)

// Spec is an upload/download cap pair. Zero means unlimited.
type Spec struct {
	UploadBps   uint64
	DownloadBps uint64
}

// IsZero reports whether both directions are unlimited.
func (s Spec) IsZero() bool { return s.UploadBps == 0 && s.DownloadBps == 0 }

// ValidateSpec enforces the Public Reciprocity floor on upload caps: zero
// (unlimited) or at least MinUploadCapBytesPerSec, exactly like ValidatePolicy.
func ValidateSpec(key string, s Spec) error {
	if s.UploadBps > 0 && s.UploadBps < MinUploadCapBytesPerSec {
		return fmt.Errorf("%w: %s upload_bps=%d", ErrUploadFloorViolation, key, s.UploadBps)
	}
	return nil
}

// PlaneOf validates and normalizes a plane name.
func PlaneOf(plane string) (string, error) {
	switch plane {
	case PlanePrivate:
		return PlanePrivate, nil
	case PlanePublic:
		return PlanePublic, nil
	default:
		return "", fmt.Errorf("%w: %q", ErrInvalidLimitPlane, plane)
	}
}

// Policy is the mutable M33 limit configuration: everything except the global
// caps and schedules, which stay owned by BandwidthGovernor.
type Policy struct {
	Planes      map[string]Spec
	PerTransfer Spec
	PerPeer     Spec
}

// Validate checks every spec against the reciprocity floor.
func (p Policy) Validate() error {
	if err := ValidateSpec("per_transfer", p.PerTransfer); err != nil {
		return err
	}
	if err := ValidateSpec("per_peer", p.PerPeer); err != nil {
		return err
	}
	for plane, spec := range p.Planes {
		if _, err := PlaneOf(plane); err != nil {
			return err
		}
		if err := ValidateSpec("plane."+plane, spec); err != nil {
			return err
		}
	}
	return nil
}

// GlobalLimits is the subset of BandwidthGovernor the composition model needs.
// The governor stays the single owner of global caps and schedule evaluation.
type GlobalLimits interface {
	EffectiveLimits() (uploadBps, downloadBps uint64, label string)
}

// Limits composes the M33 per-plane/per-transfer/per-peer caps with the global
// governor value. The effective value for a byte path is the minimum of every
// non-zero value in the chain, with the reciprocity floor applied last.
//
// "Stricter wins" is also structural: every gate is a token bucket applied in
// series on the same bytes, so a resolver bug can never raise throughput above
// any individual gate.
type Limits struct {
	global GlobalLimits
	logger *slog.Logger

	mu     sync.RWMutex
	policy Policy
	pacers map[*ConnPacer]struct{}
}

// NewLimits builds a Limits composing global with policy.
func NewLimits(global GlobalLimits, policy Policy, logger *slog.Logger) *Limits {
	if logger == nil {
		logger = slog.Default()
	}
	if policy.Planes == nil {
		policy.Planes = map[string]Spec{}
	}
	return &Limits{
		global: global,
		logger: logger,
		policy: policy,
		pacers: make(map[*ConnPacer]struct{}),
	}
}

// SetPolicy validates and installs policy, then re-applies every live pacer so
// a change is observable within one telemetry tick without dropping a connection.
func (l *Limits) SetPolicy(policy Policy) error {
	if l == nil {
		return nil
	}
	if policy.Planes == nil {
		policy.Planes = map[string]Spec{}
	}
	if err := policy.Validate(); err != nil {
		return err
	}
	l.mu.Lock()
	l.policy = policy
	pacers := make([]*ConnPacer, 0, len(l.pacers))
	for p := range l.pacers {
		pacers = append(pacers, p)
	}
	l.mu.Unlock()
	for _, p := range pacers {
		p.refresh()
	}
	l.logger.Info("network limits applied",
		"per_transfer_upload_bps", policy.PerTransfer.UploadBps,
		"per_transfer_download_bps", policy.PerTransfer.DownloadBps,
		"per_peer_upload_bps", policy.PerPeer.UploadBps,
		"per_peer_download_bps", policy.PerPeer.DownloadBps,
		"planes", len(policy.Planes),
	)
	return nil
}

// Policy returns the current M33 limit policy.
func (l *Limits) Policy() Policy {
	if l == nil {
		return Policy{Planes: map[string]Spec{}}
	}
	l.mu.RLock()
	defer l.mu.RUnlock()
	out := Policy{PerTransfer: l.policy.PerTransfer, PerPeer: l.policy.PerPeer, Planes: map[string]Spec{}}
	for k, v := range l.policy.Planes {
		out.Planes[k] = v
	}
	return out
}

// GlobalSpec returns the governor's currently effective global caps.
func (l *Limits) GlobalSpec() Spec {
	if l == nil || l.global == nil {
		return Spec{}
	}
	up, down, _ := l.global.EffectiveLimits()
	return Spec{UploadBps: up, DownloadBps: down}
}

// Resolve returns the effective caps for class on plane (planes are ignored for
// class global). The chain is min(peer, transfer, plane, global) over the
// non-zero values, then the upload floor is applied.
func (l *Limits) Resolve(class Class, plane string) Spec {
	var chain []Spec
	if l == nil {
		return Spec{}
	}
	pol := l.Policy()
	switch class {
	case ClassGlobal:
		return ClampSpec(l.GlobalSpec())
	case ClassPlane:
		chain = append(chain, pol.Planes[plane])
	case ClassTransfer:
		chain = append(chain, pol.PerTransfer, pol.Planes[plane])
	case ClassPeer:
		chain = append(chain, pol.PerPeer, pol.Planes[plane])
	default:
		return ClampSpec(l.GlobalSpec())
	}
	chain = append(chain, l.GlobalSpec())
	return ClampSpec(MinSpecs(chain...))
}

// ClampSpec applies the reciprocity floor to a resolved upload cap.
func ClampSpec(s Spec) Spec {
	return Spec{UploadBps: ClampUploadCap(s.UploadBps), DownloadBps: s.DownloadBps}
}

// MinSpecs returns the per-direction minimum over the non-zero specs. A zero
// value means unlimited, so it never constrains the result.
func MinSpecs(specs ...Spec) Spec {
	out := Spec{}
	for _, s := range specs {
		if s.UploadBps > 0 && (out.UploadBps == 0 || s.UploadBps < out.UploadBps) {
			out.UploadBps = s.UploadBps
		}
		if s.DownloadBps > 0 && (out.DownloadBps == 0 || s.DownloadBps < out.DownloadBps) {
			out.DownloadBps = s.DownloadBps
		}
	}
	return out
}

// ConnPacer paces one connection against the composed limits for its class.
// Every connection owns its own token buckets, so a per-peer or per-transfer
// cap is enforced without touching the client-wide limiter anacrolix owns.
type ConnPacer struct {
	limits *Limits
	class  Class
	plane  string

	mu   sync.Mutex
	up   *rate.Limiter
	down *rate.Limiter
	once sync.Once
}

// NewConnPacer returns a live pacer for class/plane and registers it for policy
// refresh. Callers must Close it when the connection ends.
func (l *Limits) NewConnPacer(class Class, plane string) *ConnPacer {
	spec := l.Resolve(class, plane)
	p := &ConnPacer{
		limits: l,
		class:  class,
		plane:  plane,
		up:     newPacedLimiter(spec.UploadBps, DefaultTorrentUploadBurst, 1<<20),
		down:   newPacedLimiter(spec.DownloadBps, DefaultTorrentDownloadBurst, 1<<20),
	}
	l.mu.Lock()
	l.pacers[p] = struct{}{}
	l.mu.Unlock()
	return p
}

// refresh re-resolves the composed caps and updates the live token buckets.
func (p *ConnPacer) refresh() {
	if p == nil || p.limits == nil {
		return
	}
	spec := p.limits.Resolve(p.class, p.plane)
	p.mu.Lock()
	applyLimiterRate(p.up, spec.UploadBps, DefaultTorrentUploadBurst, 1<<20)
	applyLimiterRate(p.down, spec.DownloadBps, DefaultTorrentDownloadBurst, 1<<20)
	p.mu.Unlock()
}

// DownloadLimiter exposes the composed download bucket so a transfer that pumps
// its own bytes (for example a Debrid HTTPS fetch) can share the per-transfer cap.
func (p *ConnPacer) DownloadLimiter() *rate.Limiter {
	if p == nil {
		return nil
	}
	p.mu.Lock()
	defer p.mu.Unlock()
	return p.down
}

// UploadLimiter exposes the composed upload bucket.
func (p *ConnPacer) UploadLimiter() *rate.Limiter {
	if p == nil {
		return nil
	}
	p.mu.Lock()
	defer p.mu.Unlock()
	return p.up
}

// Close unregisters the pacer. It is safe to call more than once.
func (p *ConnPacer) Close() {
	if p == nil || p.limits == nil {
		return
	}
	p.once.Do(func() {
		p.limits.mu.Lock()
		delete(p.limits.pacers, p)
		p.limits.mu.Unlock()
	})
}

// Wrap returns c paced by this pacer. The returned conn must be closed to
// unregister the pacer.
func (p *ConnPacer) Wrap(c net.Conn) net.Conn {
	if c == nil {
		return nil
	}
	if p == nil {
		return c
	}
	p.mu.Lock()
	up, down := p.up, p.down
	p.mu.Unlock()
	if (up == nil || up.Limit() == rate.Inf) && (down == nil || down.Limit() == rate.Inf) {
		return &pacerReleasingConn{Conn: c, pacer: p}
	}
	ctx, cancel := context.WithCancel(context.Background())
	return &meteredConn{Conn: c, up: up, down: down, ctx: ctx, cancel: cancel, pacer: p}
}

func newPacedLimiter(bps uint64, minBurst, maxBurst int) *rate.Limiter {
	l := rate.NewLimiter(rate.Inf, minBurst)
	applyLimiterRate(l, bps, minBurst, maxBurst)
	return l
}

// pacerReleasingConn releases the pacer on Close for unlimited connections.
type pacerReleasingConn struct {
	net.Conn
	pacer *ConnPacer
}

func (c *pacerReleasingConn) Close() error {
	err := c.Conn.Close()
	c.pacer.Close()
	return err
}

// limitCount reports how many pacers are live (diagnostics/tests only).
func (l *Limits) limitCount() int {
	if l == nil {
		return 0
	}
	l.mu.RLock()
	defer l.mu.RUnlock()
	return len(l.pacers)
}
