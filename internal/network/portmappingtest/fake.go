// Package portmappingtest provides scriptable fakes for port-mapping tests.
// It is an internal test helper; production code never imports it.
package portmappingtest

import (
	"context"
	"net/netip"
	"sync"
	"time"

	ppnet "github.com/peerpolis/peerpolis/internal/network"
)

// Call records one gateway operation for assertions.
type Call struct {
	Op            string
	Transport     ppnet.MappingTransport
	InternalIP    netip.Addr
	InternalPort  uint16
	ExternalPort  uint16
	PreferredPort uint16
	Lease         time.Duration
}

// FakeGateway is a scriptable ppnet.Gateway.
type FakeGateway struct {
	mu sync.Mutex

	ProtocolValue   ppnet.PortMappingProtocol
	ExternalIPValue netip.Addr
	LeaseValue      time.Duration
	AddErr          error
	DeleteErr       error
	ExternalIPErr   error
	// AddErrorsByPort scripts AddMapping failures for specific preferred ports.
	AddErrorsByPort map[uint16]error
	// MappedExternalPort optionally rewrites the granted external port.
	MappedExternalPort map[uint16]uint16
	// BlockAdd, when non-nil, makes AddMapping wait until the channel is
	// closed/receives. It intentionally ignores context cancellation to model
	// a non-cancelable NAT-PMP RPC in shutdown tests.
	BlockAdd chan struct{}
	// OwnershipUnsupported makes VerifyMapping/DeleteMapping report
	// ErrOwnershipUnsupported.
	OwnershipUnsupported bool

	addCalls      []Call
	deleteCalls   []Call
	verifyCalls   []Call
	externalCalls int
	closed        bool
	mappings      map[string]Call
}

var _ ppnet.Gateway = (*FakeGateway)(nil)

// NewFakeGateway creates a fake gateway for the given protocol.
func NewFakeGateway(protocol ppnet.PortMappingProtocol) *FakeGateway {
	return &FakeGateway{
		ProtocolValue:   protocol,
		ExternalIPValue: netip.MustParseAddr("203.0.113.7"),
		LeaseValue:      time.Hour,
		mappings:        make(map[string]Call),
	}
}

// Protocol returns the configured gateway protocol.
func (g *FakeGateway) Protocol() ppnet.PortMappingProtocol { return g.ProtocolValue }

// ExternalIP returns the configured external IP.
func (g *FakeGateway) ExternalIP(ctx context.Context) (netip.Addr, error) {
	g.mu.Lock()
	defer g.mu.Unlock()
	g.externalCalls++
	if g.ExternalIPErr != nil {
		return netip.Addr{}, g.ExternalIPErr
	}
	return g.ExternalIPValue, nil
}

// AddMapping records and optionally scripts a mapping attempt.
func (g *FakeGateway) AddMapping(ctx context.Context, req ppnet.AddMappingRequest) (ppnet.AddedMapping, error) {
	g.mu.Lock()
	block := g.BlockAdd
	g.mu.Unlock()
	if block != nil {
		<-block
	}
	g.mu.Lock()
	defer g.mu.Unlock()
	g.addCalls = append(g.addCalls, Call{
		Op:            "add",
		Transport:     req.Transport,
		InternalIP:    req.InternalIP,
		InternalPort:  req.InternalPort,
		PreferredPort: req.PreferredExternalPort,
		Lease:         req.Lease,
	})
	if err := g.AddErrorsByPort[req.PreferredExternalPort]; err != nil {
		return ppnet.AddedMapping{}, err
	}
	if g.AddErr != nil {
		return ppnet.AddedMapping{}, g.AddErr
	}
	externalPort := req.PreferredExternalPort
	if mapped, ok := g.MappedExternalPort[externalPort]; ok {
		externalPort = mapped
	}
	added := ppnet.AddedMapping{
		ExternalPort: externalPort,
		ExternalIP:   g.ExternalIPValue,
		Lease:        g.LeaseValue,
	}
	g.mappings[mappingKey(req.Transport, externalPort)] = Call{
		Op: "add", Transport: req.Transport, InternalIP: req.InternalIP,
		InternalPort: req.InternalPort, ExternalPort: externalPort,
	}
	return added, nil
}

// DeleteMapping records a delete attempt.
func (g *FakeGateway) DeleteMapping(ctx context.Context, req ppnet.DeleteMappingRequest) error {
	g.mu.Lock()
	defer g.mu.Unlock()
	g.deleteCalls = append(g.deleteCalls, Call{
		Op: "delete", Transport: req.Transport, InternalIP: req.InternalIP,
		InternalPort: req.InternalPort, ExternalPort: req.ExternalPort,
	})
	if g.OwnershipUnsupported {
		return ppnet.ErrOwnershipUnsupported
	}
	if g.DeleteErr != nil {
		return g.DeleteErr
	}
	delete(g.mappings, mappingKey(req.Transport, req.ExternalPort))
	return nil
}

// VerifyMapping reports ownership for recorded mappings (or a scripted result).
func (g *FakeGateway) VerifyMapping(ctx context.Context, req ppnet.DeleteMappingRequest) (bool, error) {
	g.mu.Lock()
	defer g.mu.Unlock()
	g.verifyCalls = append(g.verifyCalls, Call{
		Op: "verify", Transport: req.Transport, InternalIP: req.InternalIP,
		InternalPort: req.InternalPort, ExternalPort: req.ExternalPort,
	})
	if g.OwnershipUnsupported {
		return false, ppnet.ErrOwnershipUnsupported
	}
	_, ok := g.mappings[mappingKey(req.Transport, req.ExternalPort)]
	return ok, nil
}

// Close marks the gateway closed.
func (g *FakeGateway) Close() error {
	g.mu.Lock()
	defer g.mu.Unlock()
	g.closed = true
	return nil
}

// SetExternalIP changes the advertised external IP.
func (g *FakeGateway) SetExternalIP(ip netip.Addr) {
	g.mu.Lock()
	defer g.mu.Unlock()
	g.ExternalIPValue = ip
}

// SetAddError scripts all subsequent adds to fail.
func (g *FakeGateway) SetAddError(err error) {
	g.mu.Lock()
	defer g.mu.Unlock()
	g.AddErr = err
}

// SetLease changes the gateway-reported lease duration.
func (g *FakeGateway) SetLease(lease time.Duration) {
	g.mu.Lock()
	defer g.mu.Unlock()
	g.LeaseValue = lease
}

// AddCalls returns a copy of recorded add calls.
func (g *FakeGateway) AddCalls() []Call {
	g.mu.Lock()
	defer g.mu.Unlock()
	return append([]Call(nil), g.addCalls...)
}

// DeleteCalls returns a copy of recorded delete calls.
func (g *FakeGateway) DeleteCalls() []Call {
	g.mu.Lock()
	defer g.mu.Unlock()
	return append([]Call(nil), g.deleteCalls...)
}

// ExternalCallCount returns the number of ExternalIP calls.
func (g *FakeGateway) ExternalCallCount() int {
	g.mu.Lock()
	defer g.mu.Unlock()
	return g.externalCalls
}

// Closed reports whether Close was called.
func (g *FakeGateway) Closed() bool {
	g.mu.Lock()
	defer g.mu.Unlock()
	return g.closed
}

func mappingKey(transport ppnet.MappingTransport, externalPort uint16) string {
	return string(transport) + ":" + itoa(externalPort)
}

func itoa(v uint16) string {
	if v == 0 {
		return "0"
	}
	var buf [5]byte
	i := len(buf)
	for v > 0 {
		i--
		buf[i] = byte('0' + v%10)
		v /= 10
	}
	return string(buf[i:])
}

// FakeDiscoverer returns a scripted gateway.
type FakeDiscoverer struct {
	ProtocolValue ppnet.PortMappingProtocol
	Gateway       ppnet.Gateway
	Err           error

	mu    sync.Mutex
	calls int
}

var _ ppnet.Discoverer = (*FakeDiscoverer)(nil)

// NewFakeDiscoverer creates a discoverer that returns gw (or err).
func NewFakeDiscoverer(protocol ppnet.PortMappingProtocol, gw ppnet.Gateway, err error) *FakeDiscoverer {
	return &FakeDiscoverer{ProtocolValue: protocol, Gateway: gw, Err: err}
}

// Protocol returns the discoverer protocol.
func (d *FakeDiscoverer) Protocol() ppnet.PortMappingProtocol { return d.ProtocolValue }

// Discover returns the scripted gateway or error.
func (d *FakeDiscoverer) Discover(context.Context) (ppnet.Gateway, error) {
	d.mu.Lock()
	defer d.mu.Unlock()
	d.calls++
	if d.Err != nil {
		return nil, d.Err
	}
	return d.Gateway, nil
}

// Calls returns the discover call count.
func (d *FakeDiscoverer) Calls() int {
	d.mu.Lock()
	defer d.mu.Unlock()
	return d.calls
}

// FakeTargetSource is a mutable ppnet.TargetSource.
type FakeTargetSource struct {
	mu      sync.Mutex
	targets []ppnet.PortMappingTarget
	err     error
}

var _ ppnet.TargetSource = (*FakeTargetSource)(nil)

// NewFakeTargetSource creates a target source with the given targets.
func NewFakeTargetSource(targets ...ppnet.PortMappingTarget) *FakeTargetSource {
	return &FakeTargetSource{targets: append([]ppnet.PortMappingTarget(nil), targets...)}
}

// Set replaces the target list.
func (s *FakeTargetSource) Set(targets ...ppnet.PortMappingTarget) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.targets = append([]ppnet.PortMappingTarget(nil), targets...)
}

// SetError scripts a target-scan error.
func (s *FakeTargetSource) SetError(err error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.err = err
}

// Targets returns the current targets.
func (s *FakeTargetSource) Targets(context.Context) ([]ppnet.PortMappingTarget, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.err != nil {
		return nil, s.err
	}
	return append([]ppnet.PortMappingTarget(nil), s.targets...), nil
}

// Target builds a concrete target for tests.
func Target(plane ppnet.MappingPlane, transport ppnet.MappingTransport, port uint16, ip string) ppnet.PortMappingTarget {
	t := ppnet.PortMappingTarget{
		Plane:        plane,
		Transport:    transport,
		InternalPort: port,
		Description:  ppnet.PortMappingDescription,
	}
	if ip != "" {
		t.InternalIP = netip.MustParseAddr(ip)
	}
	return t
}

// StaticRoute returns a RouteResolver with a fixed gateway/source.
func StaticRoute(gateway, source string) ppnet.RouteResolver {
	return staticRoute{gateway: netip.MustParseAddr(gateway), source: netip.MustParseAddr(source)}
}

type staticRoute struct {
	gateway netip.Addr
	source  netip.Addr
}

// DefaultRoute returns the fixed route.
func (r staticRoute) DefaultRoute(context.Context) (netip.Addr, netip.Addr, error) {
	return r.gateway, r.source, nil
}
