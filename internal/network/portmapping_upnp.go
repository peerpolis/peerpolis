package network

import (
	"context"
	"errors"
	"fmt"
	"net/netip"
	"net/url"
	"strings"
	"time"

	"github.com/huin/goupnp"
	"github.com/huin/goupnp/dcps/internetgateway1"
	"github.com/huin/goupnp/dcps/internetgateway2"
	"github.com/huin/goupnp/soap"
	"github.com/huin/goupnp/ssdp"
)

const (
	defaultUPnPDiscoverTimeout = 7 * time.Second
	upnpProtocolTCP            = "TCP"
	upnpProtocolUDP            = "UDP"
)

// IGDDevice is a discovered UPnP Internet Gateway Device description.
type IGDDevice struct {
	DescriptionURL *url.URL
	LocalIP        netip.Addr
}

// IGDEnumerator discovers UPnP IGD description URLs. It is injectable so
// tests never touch SSDP multicast.
type IGDEnumerator interface {
	Enumerate(ctx context.Context) ([]IGDDevice, error)
}

// SSDPEnumerator is the production IGDEnumerator backed by goupnp's SSDP search.
type SSDPEnumerator struct {
	timeout time.Duration
}

// NewSSDPEnumerator creates the production SSDP enumerator.
func NewSSDPEnumerator(timeout time.Duration) *SSDPEnumerator {
	if timeout <= 0 {
		timeout = defaultUPnPDiscoverTimeout
	}
	return &SSDPEnumerator{timeout: timeout}
}

// Enumerate searches for IGD devices with a bounded overall timeout.
func (e *SSDPEnumerator) Enumerate(ctx context.Context) ([]IGDDevice, error) {
	searchCtx, cancel := context.WithTimeout(ctx, e.timeout)
	defer cancel()

	var devices []IGDDevice
	seen := make(map[string]struct{})
	appendDevice := func(dev goupnp.MaybeRootDevice) {
		if dev.Err != nil || dev.Location == nil {
			return
		}
		key := dev.Location.String()
		if _, dup := seen[key]; dup {
			return
		}
		seen[key] = struct{}{}
		var local netip.Addr
		if dev.LocalAddr != nil {
			local = ipToAddr(dev.LocalAddr)
		}
		devices = append(devices, IGDDevice{DescriptionURL: dev.Location, LocalIP: local})
	}

	for _, target := range []string{
		internetgateway2.URN_WANConnectionDevice_2,
		internetgateway1.URN_WANConnectionDevice_1,
	} {
		found, err := goupnp.DiscoverDevicesCtx(searchCtx, target)
		if err != nil {
			continue
		}
		for _, dev := range found {
			appendDevice(dev)
		}
	}
	if len(devices) == 0 {
		// Last-resort broad search for routers that do not answer targeted queries.
		found, err := goupnp.DiscoverDevicesCtx(searchCtx, ssdp.SSDPAll)
		if err == nil {
			for _, dev := range found {
				if dev.Root == nil || !isIGDDevice(dev.Root) {
					continue
				}
				appendDevice(dev)
			}
		}
	}
	if len(devices) == 0 {
		return nil, ErrNoGateway
	}
	return devices, nil
}

func isIGDDevice(root *goupnp.RootDevice) bool {
	if root == nil {
		return false
	}
	deviceType := strings.ToLower(root.Device.DeviceType)
	if strings.Contains(deviceType, "internetgatewaydevice") || strings.Contains(deviceType, "wanconnectiondevice") {
		return true
	}
	found := false
	root.Device.VisitServices(func(srv *goupnp.Service) {
		if isWANServiceURN(srv.ServiceType) {
			found = true
		}
	})
	return found
}

func isWANServiceURN(urn string) bool {
	lower := strings.ToLower(urn)
	return strings.Contains(lower, "wanipconnection") || strings.Contains(lower, "wanpppconnection")
}

// upnpService is the subset of generated IGD service clients we use.
type upnpService interface {
	AddPortMappingCtx(ctx context.Context, remoteHost string, externalPort uint16, protocol string, internalPort uint16, internalClient string, enabled bool, description string, leaseDuration uint32) error
	DeletePortMappingCtx(ctx context.Context, remoteHost string, externalPort uint16, protocol string) error
	GetExternalIPAddressCtx(ctx context.Context) (string, error)
	GetSpecificPortMappingEntryCtx(ctx context.Context, remoteHost string, externalPort uint16, protocol string) (internalPort uint16, internalClient string, enabled bool, description string, leaseDuration uint32, err error)
}

var upnpServiceURNs = []string{
	internetgateway2.URN_WANIPConnection_2,
	internetgateway2.URN_WANIPConnection_1,
	internetgateway2.URN_WANPPPConnection_1,
}

// UPnPDiscoverer builds a UPnP gateway from injected enumeration results.
type UPnPDiscoverer struct {
	enumerator IGDEnumerator
	route      RouteResolver
}

// NewUPnPDiscoverer creates a UPnP discoverer. A nil enumerator uses SSDP; a
// nil route uses go-netroute.
func NewUPnPDiscoverer(enumerator IGDEnumerator, route RouteResolver) *UPnPDiscoverer {
	if enumerator == nil {
		enumerator = NewSSDPEnumerator(defaultUPnPDiscoverTimeout)
	}
	if route == nil {
		route = NewNetrouteResolver()
	}
	return &UPnPDiscoverer{enumerator: enumerator, route: route}
}

// Protocol returns upnp.
func (d *UPnPDiscoverer) Protocol() PortMappingProtocol { return PortMappingProtocolUPnP }

// Discover enumerates IGDs and returns the first usable gateway.
func (d *UPnPDiscoverer) Discover(ctx context.Context) (Gateway, error) {
	devices, err := d.enumerator.Enumerate(ctx)
	if err != nil {
		return nil, fmt.Errorf("%w: upnp enumeration: %v", ErrNoGateway, SanitizeErrorText(err.Error()))
	}
	routeSource := netip.Addr{}
	if _, src, rerr := d.route.DefaultRoute(ctx); rerr == nil {
		routeSource = src
	}
	var errs []string
	for _, dev := range devices {
		gw, gerr := newUPnPGateway(ctx, dev, routeSource)
		if gerr == nil {
			return gw, nil
		}
		errs = append(errs, SanitizeErrorText(gerr.Error()))
	}
	if len(errs) == 0 {
		return nil, ErrNoGateway
	}
	return nil, fmt.Errorf("%w: upnp: %s", ErrNoGateway, strings.Join(errs, "; "))
}

type upnpGateway struct {
	service     upnpService
	localIP     netip.Addr
	description string
}

func newUPnPGateway(ctx context.Context, dev IGDDevice, routeSource netip.Addr) (Gateway, error) {
	if dev.DescriptionURL == nil {
		return nil, fmt.Errorf("%w: missing description URL", ErrNoGateway)
	}
	for _, urn := range upnpServiceURNs {
		clients, err := goupnp.NewServiceClientsByURLCtx(ctx, dev.DescriptionURL, urn)
		if err != nil || len(clients) == 0 {
			continue
		}
		svc := upnpServiceForURN(urn, clients[0])
		if svc == nil {
			continue
		}
		local := dev.LocalIP
		if !local.IsValid() || local.IsLoopback() {
			local = routeSource
		}
		return &upnpGateway{service: svc, localIP: local, description: PortMappingDescription}, nil
	}
	return nil, fmt.Errorf("%w: no WANIPConnection/WANPPPConnection service", ErrNoGateway)
}

func upnpServiceForURN(urn string, client goupnp.ServiceClient) upnpService {
	switch urn {
	case internetgateway2.URN_WANIPConnection_2:
		return &internetgateway2.WANIPConnection2{ServiceClient: client}
	case internetgateway2.URN_WANIPConnection_1:
		return &internetgateway2.WANIPConnection1{ServiceClient: client}
	case internetgateway2.URN_WANPPPConnection_1:
		return &internetgateway2.WANPPPConnection1{ServiceClient: client}
	default:
		return nil
	}
}

// Protocol returns upnp.
func (g *upnpGateway) Protocol() PortMappingProtocol { return PortMappingProtocolUPnP }

// ExternalIP queries the gateway's external IPv4 address.
func (g *upnpGateway) ExternalIP(ctx context.Context) (netip.Addr, error) {
	raw, err := g.service.GetExternalIPAddressCtx(ctx)
	if err != nil {
		return netip.Addr{}, classifyUPnPError(err)
	}
	addr, perr := netip.ParseAddr(strings.TrimSpace(raw))
	if perr != nil || !addr.IsValid() {
		return netip.Addr{}, fmt.Errorf("%w: invalid external IP", ErrGatewayRejected)
	}
	return addr.Unmap(), nil
}

// AddMapping creates or refreshes a UPnP mapping, handling permanent-lease
// routers and pre-existing foreign entries.
func (g *upnpGateway) AddMapping(ctx context.Context, req AddMappingRequest) (AddedMapping, error) {
	internalIP := req.InternalIP
	if !internalIP.IsValid() || internalIP.IsUnspecified() {
		internalIP = g.localIP
	}
	if !internalIP.IsValid() || internalIP.IsLoopback() {
		return AddedMapping{}, fmt.Errorf("%w: no internal client IP", ErrGatewayRejected)
	}
	externalPort := req.PreferredExternalPort
	if externalPort == 0 {
		externalPort = req.InternalPort
	}
	protocol := upnpProtocol(req.Transport)
	description := req.Description
	if description == "" {
		description = g.description
	}

	// Ownership pre-check: never overwrite a mapping owned by another host.
	if existingIP, existingPort, _, _, _, verr := g.specificEntry(ctx, req.Transport, externalPort); verr == nil {
		ours := sameIP(existingIP, internalIP) && existingPort == req.InternalPort
		if !ours {
			return AddedMapping{}, fmt.Errorf("%w: external port %d owned by another host", ErrPortConflict, externalPort)
		}
	} else if !errors.Is(verr, ErrNoSuchMapping) && !errors.Is(verr, ErrUnsupported) &&
		!errors.Is(verr, ErrOwnershipUnsupported) {
		return AddedMapping{}, verr
	}

	leaseSeconds := uint32(req.Lease / time.Second)
	addErr := g.service.AddPortMappingCtx(ctx, "", externalPort, protocol, req.InternalPort, internalIP.String(), true, description, leaseSeconds)
	if addErr != nil {
		classified := classifyUPnPError(addErr)
		if errors.Is(classified, ErrPermanentLeaseRequired) {
			// IGD:1 routers often only support permanent leases.
			addErr = g.service.AddPortMappingCtx(ctx, "", externalPort, protocol, req.InternalPort, internalIP.String(), true, description, 0)
			if addErr == nil {
				return g.addedMapping(ctx, externalPort, internalIP, req, 0)
			}
			classified = classifyUPnPError(addErr)
		}
		return AddedMapping{}, classified
	}
	return g.addedMapping(ctx, externalPort, internalIP, req, req.Lease)
}

func (g *upnpGateway) addedMapping(ctx context.Context, externalPort uint16, internalIP netip.Addr, req AddMappingRequest, requested time.Duration) (AddedMapping, error) {
	lease := requested
	// Prefer the gateway-reported lease when the router honors finite leases.
	if ip, port, _, _, reported, err := g.specificEntry(ctx, req.Transport, externalPort); err == nil {
		if ip == internalIP && port == req.InternalPort && reported > 0 {
			lease = time.Duration(reported) * time.Second
		}
	}
	extIP, ierr := g.ExternalIP(ctx)
	if ierr != nil {
		extIP = netip.Addr{}
	}
	return AddedMapping{ExternalPort: externalPort, ExternalIP: extIP, Lease: lease}, nil
}

// DeleteMapping removes a UPnP mapping only after verifying ownership.
func (g *upnpGateway) DeleteMapping(ctx context.Context, req DeleteMappingRequest) error {
	owned, err := g.VerifyMapping(ctx, req)
	if errors.Is(err, ErrOwnershipUnsupported) {
		return ErrOwnershipUnsupported
	}
	if err != nil && !errors.Is(err, ErrNoSuchMapping) {
		return err
	}
	if !owned {
		return nil
	}
	if derr := g.service.DeletePortMappingCtx(ctx, "", req.ExternalPort, upnpProtocol(req.Transport)); derr != nil {
		return classifyUPnPError(derr)
	}
	return nil
}

// VerifyMapping checks whether the gateway mapping points to our listener.
func (g *upnpGateway) VerifyMapping(ctx context.Context, req DeleteMappingRequest) (bool, error) {
	ip, port, _, _, _, err := g.specificEntry(ctx, req.Transport, req.ExternalPort)
	if err != nil {
		if errors.Is(err, ErrNoSuchMapping) {
			return false, nil
		}
		if errors.Is(err, ErrUnsupported) || errors.Is(err, ErrOwnershipUnsupported) {
			return false, ErrOwnershipUnsupported
		}
		return false, err
	}
	if req.InternalPort != 0 && port != req.InternalPort {
		return false, nil
	}
	if req.InternalIP.IsValid() && !sameIP(ip, req.InternalIP) {
		return false, nil
	}
	return true, nil
}

func (g *upnpGateway) specificEntry(ctx context.Context, transport MappingTransport, externalPort uint16) (netip.Addr, uint16, bool, string, uint32, error) {
	internalPort, client, enabled, desc, lease, err := g.service.GetSpecificPortMappingEntryCtx(ctx, "", externalPort, upnpProtocol(transport))
	if err != nil {
		return netip.Addr{}, 0, false, "", 0, classifyUPnPError(err)
	}
	addr, perr := netip.ParseAddr(strings.TrimSpace(client))
	if perr != nil {
		addr = netip.Addr{}
	}
	return addr, internalPort, enabled, desc, lease, nil
}

// Close is a no-op for the stateless UPnP SOAP client.
func (g *upnpGateway) Close() error { return nil }

func upnpProtocol(t MappingTransport) string {
	if t == MappingTransportUDP {
		return upnpProtocolUDP
	}
	return upnpProtocolTCP
}

func sameIP(a, b netip.Addr) bool {
	if !a.IsValid() || !b.IsValid() {
		return false
	}
	return a.Unmap() == b.Unmap()
}

func classifyUPnPError(err error) error {
	if err == nil {
		return nil
	}
	var fault *soap.SOAPFaultError
	if errors.As(err, &fault) {
		switch fault.Detail.UPnPError.Errorcode {
		case 718:
			return fmt.Errorf("%w: %s", ErrPortConflict, SanitizeErrorText(err.Error()))
		case 725:
			return fmt.Errorf("%w: permanent lease required", ErrPermanentLeaseRequired)
		case 714:
			return fmt.Errorf("%w: %s", ErrNoSuchMapping, SanitizeErrorText(err.Error()))
		case 606:
			return fmt.Errorf("%w: %s", ErrAuthRequired, SanitizeErrorText(err.Error()))
		case 402:
			return fmt.Errorf("%w: %s", ErrGatewayRejected, SanitizeErrorText(err.Error()))
		case 401, 501:
			return fmt.Errorf("%w: %s", ErrUnsupported, SanitizeErrorText(err.Error()))
		}
	}
	msg := strings.ToLower(err.Error())
	switch {
	case strings.Contains(msg, "401"), strings.Contains(msg, "403"),
		strings.Contains(msg, "not authorized"):
		return fmt.Errorf("%w: %s", ErrAuthRequired, SanitizeErrorText(err.Error()))
	case strings.Contains(msg, "connection refused"), strings.Contains(msg, "no route"),
		strings.Contains(msg, "timeout"), strings.Contains(msg, "deadline"):
		return fmt.Errorf("%w: %s", ErrGatewayUnreachable, SanitizeErrorText(err.Error()))
	case strings.Contains(msg, "not implemented"), strings.Contains(msg, "invalid action"),
		strings.Contains(msg, "501"):
		return fmt.Errorf("%w: %s", ErrOwnershipUnsupported, SanitizeErrorText(err.Error()))
	default:
		return fmt.Errorf("%w: %s", ErrGatewayRejected, SanitizeErrorText(err.Error()))
	}
}
