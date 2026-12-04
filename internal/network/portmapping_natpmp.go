package network

import (
	"context"
	"errors"
	"fmt"
	"net"
	"net/netip"
	"strings"
	"time"

	natpmp "github.com/jackpal/go-nat-pmp"
)

const (
	defaultNATPMPTimeout = 3 * time.Second
	defaultNATPMPLease   = time.Hour
)

// NATPMPDiscoverer discovers the IPv4 default gateway and creates a NAT-PMP
// gateway client bound to the default-route source address.
type NATPMPDiscoverer struct {
	route   RouteResolver
	timeout time.Duration
}

// NewNATPMPDiscoverer creates a NAT-PMP discoverer. A nil resolver uses
// go-netroute; a zero timeout uses 3s.
func NewNATPMPDiscoverer(route RouteResolver, timeout time.Duration) *NATPMPDiscoverer {
	if route == nil {
		route = NewNetrouteResolver()
	}
	if timeout <= 0 {
		timeout = defaultNATPMPTimeout
	}
	return &NATPMPDiscoverer{route: route, timeout: timeout}
}

// Protocol returns natpmp.
func (d *NATPMPDiscoverer) Protocol() PortMappingProtocol { return PortMappingProtocolNATPMP }

// Discover locates the default gateway and verifies NAT-PMP reachability.
func (d *NATPMPDiscoverer) Discover(ctx context.Context) (Gateway, error) {
	gatewayIP, sourceIP, err := d.route.DefaultRoute(ctx)
	if err != nil {
		return nil, fmt.Errorf("%w: %v", ErrNoGateway, err)
	}
	client := newNATPMPClient(gatewayIP, sourceIP, d.timeout)
	result, err := client.GetExternalAddress()
	if err != nil {
		return nil, fmt.Errorf("%w: natpmp: %v", ErrNoGateway, sanitizeNATPMPError(err))
	}
	extIP := netip.AddrFrom4(result.ExternalIPAddress)
	return &natpmpGateway{
		client:    client,
		gatewayIP: gatewayIP,
		sourceIP:  sourceIP,
		external:  extIP,
		timeout:   d.timeout,
	}, nil
}

type natpmpGateway struct {
	client    *natpmp.Client
	gatewayIP netip.Addr
	sourceIP  netip.Addr
	external  netip.Addr
	timeout   time.Duration
}

// Protocol returns natpmp.
func (g *natpmpGateway) Protocol() PortMappingProtocol { return PortMappingProtocolNATPMP }

// ExternalIP queries the gateway's current external address.
func (g *natpmpGateway) ExternalIP(_ context.Context) (netip.Addr, error) {
	result, err := g.client.GetExternalAddress()
	if err != nil {
		return netip.Addr{}, classifyNATPMPError(err)
	}
	g.external = netip.AddrFrom4(result.ExternalIPAddress)
	return g.external, nil
}

// AddMapping creates or refreshes a NAT-PMP mapping.
func (g *natpmpGateway) AddMapping(_ context.Context, req AddMappingRequest) (AddedMapping, error) {
	leaseSeconds := int(req.Lease / time.Second)
	if leaseSeconds <= 0 {
		leaseSeconds = int(defaultNATPMPLease / time.Second)
	}
	result, err := g.client.AddPortMapping(
		string(req.Transport),
		int(req.InternalPort),
		int(req.PreferredExternalPort),
		leaseSeconds,
	)
	if err != nil {
		return AddedMapping{}, classifyNATPMPError(err)
	}
	return AddedMapping{
		ExternalPort: result.MappedExternalPort,
		ExternalIP:   g.external,
		Lease:        time.Duration(result.PortMappingLifetimeInSeconds) * time.Second,
	}, nil
}

// DeleteMapping removes a NAT-PMP mapping (lifetime 0 per RFC 6886).
func (g *natpmpGateway) DeleteMapping(_ context.Context, req DeleteMappingRequest) error {
	if _, err := g.client.AddPortMapping(string(req.Transport), int(req.InternalPort), 0, 0); err != nil {
		return classifyNATPMPError(err)
	}
	return nil
}

// VerifyMapping is unsupported by NAT-PMP.
func (g *natpmpGateway) VerifyMapping(context.Context, DeleteMappingRequest) (bool, error) {
	return false, ErrOwnershipUnsupported
}

// Close is a no-op for the stateless NAT-PMP client.
func (g *natpmpGateway) Close() error { return nil }

func newNATPMPClient(gateway, source netip.Addr, timeout time.Duration) *natpmp.Client {
	var gatewayIP, sourceIP net.IP
	if gateway.IsValid() {
		gatewayIP = net.IP(gateway.AsSlice())
	}
	if source.IsValid() {
		sourceIP = net.IP(source.AsSlice())
	}
	if sourceIP != nil {
		return natpmp.NewClientWithLocalAndTimeout(gatewayIP, sourceIP, timeout)
	}
	return natpmp.NewClientWithTimeout(gatewayIP, timeout)
}

func classifyNATPMPError(err error) error {
	if err == nil {
		return nil
	}
	msg := strings.ToLower(err.Error())
	switch {
	case strings.Contains(msg, "not authorized"), strings.Contains(msg, "refused"):
		return fmt.Errorf("%w: %s", ErrAuthRequired, sanitizeNATPMPError(err))
	case strings.Contains(msg, "unsupported version"), strings.Contains(msg, "unsupported opcode"),
		strings.Contains(msg, "pcp"):
		return fmt.Errorf("%w: %s", ErrUnsupported, sanitizeNATPMPError(err))
	case strings.Contains(msg, "network failure"), strings.Contains(msg, "out of resources"):
		return fmt.Errorf("%w: %s", ErrGatewayUnreachable, sanitizeNATPMPError(err))
	case errors.Is(err, context.DeadlineExceeded):
		return fmt.Errorf("%w: timeout", ErrGatewayUnreachable)
	default:
		var netErr net.Error
		if errors.As(err, &netErr) && netErr.Timeout() {
			return fmt.Errorf("%w: timeout", ErrGatewayUnreachable)
		}
		return fmt.Errorf("%w: %s", ErrGatewayRejected, sanitizeNATPMPError(err))
	}
}

func sanitizeNATPMPError(err error) string {
	return SanitizeErrorText(err.Error())
}
