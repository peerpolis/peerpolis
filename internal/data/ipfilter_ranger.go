package data

import (
	"net"

	"github.com/anacrolix/torrent/iplist"
	ppnet "github.com/peerpolis/peerpolis/internal/network"
)

// ipFilterRanger adapts the Core M33 CIDR filter to the anacrolix/torrent
// blocklist interface.
//
// ClientConfig.IPBlocklist is the only filter hook anacrolix exposes, and it is
// consulted before a peer is added (torrent.go:376), before an outbound dial
// (torrent.go:3183), on inbound accept (client.go:673) and by the mainline DHT
// (client.go:579). Reading the filter through an atomic snapshot is what makes
// live reload possible without recreating a client: the Ranger identity never
// changes, only the policy behind it.
type ipFilterRanger struct {
	filter *ppnet.Filter
}

// newIPFilterRanger returns nil when no filter is configured so the client keeps
// its exact pre-M33 behaviour (IPBlocklist stays nil).
func newIPFilterRanger(filter *ppnet.Filter) iplist.Ranger {
	if filter == nil {
		return nil
	}
	return &ipFilterRanger{filter: filter}
}

// Lookup reports whether ip is blocked. A negative decision from the filter is
// returned as a one-address Range; anacrolix only inspects the boolean.
func (r *ipFilterRanger) Lookup(ip net.IP) (iplist.Range, bool) {
	if r == nil || r.filter == nil || !r.filter.Active() {
		return iplist.Range{}, false
	}
	if r.filter.AllowedIP(ip) {
		return iplist.Range{}, false
	}
	return iplist.Range{First: ip, Last: ip, Description: "peerpolis M33 ip filter"}, true
}

// NumRanges reports the active entry count (diagnostics only).
func (r *ipFilterRanger) NumRanges() int {
	if r == nil || r.filter == nil {
		return 0
	}
	return len(r.filter.Snapshot().Entries)
}

var _ iplist.Ranger = (*ipFilterRanger)(nil)
