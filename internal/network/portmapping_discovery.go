package network

import "time"

// DefaultDiscoverers builds the production discoverer chain for a resolved
// mapping mode. Construction performs no network I/O; discovery is lazy.
func DefaultDiscoverers(mode PortMappingMode, route RouteResolver, enumerator IGDEnumerator, natpmpTimeout, upnpTimeout time.Duration) []Discoverer {
	if mode == PortMappingModeOff {
		return nil
	}
	natpmp := NewNATPMPDiscoverer(route, natpmpTimeout)
	upnp := NewUPnPDiscoverer(enumerator, route)
	switch mode {
	case PortMappingModeUPnP:
		return []Discoverer{upnp}
	case PortMappingModeNATPMP:
		return []Discoverer{natpmp}
	default:
		return []Discoverer{natpmp, upnp}
	}
}
