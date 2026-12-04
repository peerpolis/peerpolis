package network_test

import (
	"context"
	"encoding/binary"
	"errors"
	"net"
	"net/netip"
	"sync"
	"testing"
	"time"

	ppnet "github.com/peerpolis/peerpolis/internal/network"
	"github.com/peerpolis/peerpolis/internal/network/portmappingtest"
)

// fakeNATPMPRouter is a minimal RFC 6886 server for hermetic tests.
type fakeNATPMPRouter struct {
	conn *net.UDPConn

	mu            sync.Mutex
	externalIP    [4]byte
	lifetime      uint32
	grantedPort   func(requested uint16) uint16
	adds          []uint16
	deletes       []uint16
	discoverCalls int
}

func startFakeNATPMPRouter(t *testing.T) *fakeNATPMPRouter {
	t.Helper()
	conn, err := net.ListenUDP("udp4", &net.UDPAddr{IP: net.IPv4(127, 0, 0, 1), Port: 5351})
	if err != nil {
		t.Skipf("NAT-PMP loopback port 5351 unavailable: %v", err)
	}
	r := &fakeNATPMPRouter{
		conn:       conn,
		externalIP: [4]byte{203, 0, 113, 7},
		lifetime:   45,
		grantedPort: func(requested uint16) uint16 {
			return requested
		},
	}
	go r.serve()
	t.Cleanup(func() { _ = conn.Close() })
	return r
}

func (r *fakeNATPMPRouter) serve() {
	buf := make([]byte, 64)
	for {
		n, addr, err := r.conn.ReadFromUDP(buf)
		if err != nil {
			return
		}
		if n < 2 {
			continue
		}
		req := append([]byte(nil), buf[:n]...)
		switch req[1] {
		case 0:
			r.mu.Lock()
			r.discoverCalls++
			ext := r.externalIP
			r.mu.Unlock()
			resp := make([]byte, 12)
			resp[1] = 128
			binary.BigEndian.PutUint32(resp[4:8], 1)
			copy(resp[8:12], ext[:])
			_, _ = r.conn.WriteToUDP(resp, addr)
		case 1, 2:
			internal := binary.BigEndian.Uint16(req[4:6])
			requested := binary.BigEndian.Uint16(req[6:8])
			lifetime := binary.BigEndian.Uint32(req[8:12])
			r.mu.Lock()
			var granted uint16
			if lifetime == 0 || requested == 0 {
				r.deletes = append(r.deletes, internal)
			} else {
				granted = r.grantedPort(requested)
				r.adds = append(r.adds, granted)
			}
			respLifetime := r.lifetime
			ext := r.externalIP
			r.mu.Unlock()
			resp := make([]byte, 16)
			resp[1] = req[1] | 0x80
			binary.BigEndian.PutUint32(resp[4:8], 2)
			binary.BigEndian.PutUint16(resp[8:10], internal)
			binary.BigEndian.PutUint16(resp[10:12], granted)
			if granted == 0 {
				binary.BigEndian.PutUint32(resp[12:16], 0)
				_ = ext
			} else {
				binary.BigEndian.PutUint32(resp[12:16], respLifetime)
			}
			_, _ = r.conn.WriteToUDP(resp, addr)
		}
	}
}

func (r *fakeNATPMPRouter) setGrantedPort(fn func(uint16) uint16) {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.grantedPort = fn
}

func TestNATPMPGatewayLoopbackServer(t *testing.T) {
	router := startFakeNATPMPRouter(t)
	disc := ppnet.NewNATPMPDiscoverer(portmappingtest.StaticRoute("127.0.0.1", "127.0.0.1"), 500*time.Millisecond)

	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	gw, err := disc.Discover(ctx)
	if err != nil {
		t.Fatalf("Discover: %v", err)
	}
	defer func() { _ = gw.Close() }()
	if gw.Protocol() != ppnet.PortMappingProtocolNATPMP {
		t.Fatalf("protocol = %s", gw.Protocol())
	}
	ip, err := gw.ExternalIP(ctx)
	if err != nil {
		t.Fatalf("ExternalIP: %v", err)
	}
	if ip.String() != "203.0.113.7" {
		t.Fatalf("external IP = %s", ip)
	}

	added, err := gw.AddMapping(ctx, ppnet.AddMappingRequest{
		Transport:             ppnet.MappingTransportTCP,
		InternalIP:            netip.MustParseAddr("127.0.0.1"),
		InternalPort:          4001,
		PreferredExternalPort: 4001,
		Lease:                 time.Minute,
	})
	if err != nil {
		t.Fatalf("AddMapping: %v", err)
	}
	if added.ExternalPort != 4001 {
		t.Fatalf("external port = %d, want 4001", added.ExternalPort)
	}
	if added.Lease != 45*time.Second {
		t.Fatalf("gateway-reported lease = %v, want 45s", added.Lease)
	}

	// Router-assigned different external port is accepted and reported.
	router.setGrantedPort(func(uint16) uint16 { return 5001 })
	added2, err := gw.AddMapping(ctx, ppnet.AddMappingRequest{
		Transport:             ppnet.MappingTransportUDP,
		InternalIP:            netip.MustParseAddr("127.0.0.1"),
		InternalPort:          4001,
		PreferredExternalPort: 4001,
		Lease:                 time.Minute,
	})
	if err != nil {
		t.Fatalf("AddMapping(second): %v", err)
	}
	if added2.ExternalPort != 5001 {
		t.Fatalf("router-assigned external port = %d, want 5001", added2.ExternalPort)
	}

	if err := gw.DeleteMapping(ctx, ppnet.DeleteMappingRequest{
		Transport:    ppnet.MappingTransportTCP,
		InternalIP:   netip.MustParseAddr("127.0.0.1"),
		InternalPort: 4001,
		ExternalPort: 4001,
	}); err != nil {
		t.Fatalf("DeleteMapping: %v", err)
	}
	router.mu.Lock()
	defer router.mu.Unlock()
	if len(router.adds) != 2 || len(router.deletes) != 1 {
		t.Fatalf("router calls: adds=%v deletes=%v", router.adds, router.deletes)
	}
}

func TestNATPMPDiscoveryNoGateway(t *testing.T) {
	disc := ppnet.NewNATPMPDiscoverer(portmappingtest.StaticRoute("127.0.0.2", "127.0.0.1"), 100*time.Millisecond)
	ctx, cancel := context.WithTimeout(context.Background(), time.Second)
	defer cancel()
	_, err := disc.Discover(ctx)
	if err == nil || !errors.Is(err, ppnet.ErrNoGateway) {
		t.Fatalf("Discover error = %v, want ErrNoGateway", err)
	}
}
