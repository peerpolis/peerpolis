package api

import (
	"net"
	"net/http"
	"net/netip"
	"os"
	"strings"
	"sync"
	"testing"
	"time"
)

// fakeSSDPTransport is a channel-backed SSDPTransport. No test ever touches
// 239.255.255.250.
type fakeSSDPTransport struct {
	mu        sync.Mutex
	inbound   chan []byte
	writes    [][]byte
	closed    chan struct{}
	closeOnce sync.Once
	ifaceIP   netip.Addr
}

func newFakeSSDPTransport() *fakeSSDPTransport {
	return &fakeSSDPTransport{
		inbound: make(chan []byte, 32),
		closed:  make(chan struct{}),
		ifaceIP: netip.MustParseAddr("192.168.1.10"),
	}
}

func (f *fakeSSDPTransport) ReadFrom(b []byte) (int, net.Addr, int, error) {
	select {
	case pkt := <-f.inbound:
		n := copy(b, pkt)
		return n, &net.UDPAddr{IP: net.IPv4(192, 168, 1, 50), Port: 50000}, 2, nil
	case <-f.closed:
		return 0, nil, 0, net.ErrClosed
	case <-time.After(5 * time.Millisecond):
		return 0, nil, 0, os.ErrDeadlineExceeded
	}
}

func (f *fakeSSDPTransport) WriteTo(b []byte, dst net.Addr, ifIndex int) (int, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	select {
	case <-f.closed:
		return 0, net.ErrClosed
	default:
	}
	f.writes = append(f.writes, append([]byte(nil), b...))
	return len(b), nil
}

func (f *fakeSSDPTransport) SetReadDeadline(time.Time) error { return nil }

func (f *fakeSSDPTransport) Close() error {
	f.closeOnce.Do(func() { close(f.closed) })
	return nil
}

func (f *fakeSSDPTransport) InterfaceIPv4(int) (netip.Addr, bool) { return f.ifaceIP, true }

func (f *fakeSSDPTransport) MulticastInterfaces() []int { return []int{2} }

// snapshot returns a copy of everything written so far.
func (f *fakeSSDPTransport) snapshot() []string {
	f.mu.Lock()
	defer f.mu.Unlock()
	out := make([]string, 0, len(f.writes))
	for _, w := range f.writes {
		out = append(out, string(w))
	}
	return out
}

// countMatching counts written datagrams containing needle.
func (f *fakeSSDPTransport) countMatching(needle string) int {
	n := 0
	for _, w := range f.snapshot() {
		if strings.Contains(w, needle) {
			n++
		}
	}
	return n
}

// TestM34SSDPRespondsToSearchAndAnnounces proves the five-pair advertisement set,
// M-SEARCH replies with an interface-correct LOCATION, and ssdp:byebye.
func TestM34SSDPRespondsToSearchAndAnnounces(t *testing.T) {
	lib, _ := standardLibrary(t)
	fake := newFakeSSDPTransport()
	f := startMediaServer(t, lib, func(o *MediaServerOptions) {
		o.DisableSSDP = false
		o.SSDP = fake
	})
	if !f.server.Status().DLNAEnabled {
		t.Fatalf("DLNA should be reported enabled with a transport")
	}

	// Startup announcements: two rounds of five alive NOTIFYs.
	if !waitForCondition(t, 3*time.Second, func() bool {
		return fake.countMatching("ssdp:alive") >= 10
	}) {
		t.Fatalf("expected at least 10 ssdp:alive announcements, got %d", fake.countMatching("ssdp:alive"))
	}
	alive := fake.snapshot()[0]
	bodyContainsAll(t, alive,
		"NOTIFY * HTTP/1.1",
		"HOST: 239.255.255.250:1900",
		"CACHE-CONTROL: max-age=1800",
		"NT: uuid:",
		"NTS: ssdp:alive",
		"USN: uuid:",
		"LOCATION: http://192.168.1.10:",
		"/dlna/desc.xml",
	)

	// ssdp:all gets the full five-pair reply set.
	fake.inbound <- []byte("M-SEARCH * HTTP/1.1\r\nHOST: 239.255.255.250:1900\r\nMAN: \"ssdp:discover\"\r\nMX: 1\r\nST: ssdp:all\r\n\r\n")
	if !waitForCondition(t, 3*time.Second, func() bool {
		return fake.countMatching("HTTP/1.1 200 OK") >= 5
	}) {
		t.Fatalf("expected 5 M-SEARCH replies, got %d", fake.countMatching("HTTP/1.1 200 OK"))
	}
	replies := fake.snapshot()
	var searchReplies []string
	for _, w := range replies {
		if strings.HasPrefix(w, "HTTP/1.1 200 OK") {
			searchReplies = append(searchReplies, w)
		}
	}
	var sawDevice, sawRoot, sawCDS, sawCM, sawUUID bool
	for _, reply := range searchReplies {
		bodyContainsAll(t, reply, "EXT:", "SERVER:", "CACHE-CONTROL: max-age=1800", "USN: uuid:")
		switch {
		case strings.Contains(reply, "ST: upnp:rootdevice"):
			sawRoot = true
		case strings.Contains(reply, "ST: urn:schemas-upnp-org:device:MediaServer:1"):
			sawDevice = true
		case strings.Contains(reply, "ST: urn:schemas-upnp-org:service:ContentDirectory:1"):
			sawCDS = true
		case strings.Contains(reply, "ST: urn:schemas-upnp-org:service:ConnectionManager:1"):
			sawCM = true
		case strings.Contains(reply, "ST: uuid:"):
			sawUUID = true
		}
	}
	if !sawDevice || !sawRoot || !sawCDS || !sawCM || !sawUUID {
		t.Fatalf("missing advertisement pairs: dev=%t root=%t cds=%t cm=%t uuid=%t",
			sawDevice, sawRoot, sawCDS, sawCM, sawUUID)
	}

	// A targeted ST gets exactly one reply.
	before := fake.countMatching("HTTP/1.1 200 OK")
	fake.inbound <- []byte("M-SEARCH * HTTP/1.1\r\nHOST: 239.255.255.250:1900\r\nMAN: \"ssdp:discover\"\r\nMX: 1\r\nST: urn:schemas-upnp-org:device:MediaServer:1\r\n\r\n")
	if !waitForCondition(t, 3*time.Second, func() bool {
		return fake.countMatching("HTTP/1.1 200 OK") >= before+1
	}) {
		t.Fatalf("targeted M-SEARCH produced no reply")
	}
	time.Sleep(100 * time.Millisecond)
	if got := fake.countMatching("HTTP/1.1 200 OK"); got != before+1 {
		t.Fatalf("targeted M-SEARCH produced %d replies, want 1", got-before)
	}

	// Graceful shutdown sends ssdp:byebye for every pair.
	f.stop()
	if !waitForCondition(t, 2*time.Second, func() bool {
		return fake.countMatching("ssdp:byebye") >= 5
	}) {
		t.Fatalf("expected at least 5 ssdp:byebye datagrams, got %d", fake.countMatching("ssdp:byebye"))
	}
}

// TestM34SSDPMalformedPacketsIgnored proves malformed datagrams are dropped and
// counted without a reply or a panic.
func TestM34SSDPMalformedPacketsIgnored(t *testing.T) {
	lib, _ := standardLibrary(t)
	fake := newFakeSSDPTransport()
	f := startMediaServer(t, lib, func(o *MediaServerOptions) {
		o.DisableSSDP = false
		o.SSDP = fake
	})
	// Wait for the startup announcements so they are not confused with replies.
	if !waitForCondition(t, 3*time.Second, func() bool {
		return fake.countMatching("ssdp:alive") >= 10
	}) {
		t.Fatalf("startup announcements missing")
	}
	before := fake.countMatching("HTTP/1.1 200 OK")
	payloads := [][]byte{
		[]byte("garbage"),
		[]byte("M-SEARCH * HTTP/1.1\r\nHOST: 239.255.255.250:1900\r\nMX: 1\r\n\r\n"),                  // no MAN/ST
		[]byte("M-SEARCH * HTTP/1.1\r\nHOST: 239.255.255.250:1900\r\nMAN: \"ssdp:discover\"\r\n\r\n"), // no ST
		[]byte("M-SEARCH * HTTP/1.1\r\nHOST: 239.255.255.250:1900\r\nMAN: ssdp:discover\r\nST: ssdp:all\r\n\r\n"),
		[]byte(strings.Repeat("A", 4000)),
		[]byte{},
	}
	for _, payload := range payloads {
		fake.inbound <- payload
	}
	time.Sleep(200 * time.Millisecond)
	if got := fake.countMatching("HTTP/1.1 200 OK"); got != before {
		t.Fatalf("malformed M-SEARCH produced %d replies", got-before)
	}
	telemetry := f.server.MediaServerTelemetry()
	if telemetry.SSDPPacketsTotal == 0 {
		t.Fatalf("SSDP packet counters were not updated")
	}
}

// TestM34SSDPUnavailableDegrades proves the documented degradation: without a
// discovery transport the HTTP faces keep working and the status is truthful.
func TestM34SSDPUnavailableDegrades(t *testing.T) {
	lib, _ := standardLibrary(t)
	f := startMediaServer(t, lib, nil) // DisableSSDP = true
	if f.server.Status().DLNAEnabled {
		t.Fatalf("DLNA discovery must be reported off when no SSDP transport exists")
	}
	resp, err := http.Get(f.baseURL + "/dlna/desc.xml")
	if err != nil {
		t.Fatalf("GET desc.xml: %v", err)
	}
	_ = resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("description status=%d", resp.StatusCode)
	}
	_, body := getSubsonic(t, f, "ping", subsonicAuthValues("", "aa11", nil))
	if !strings.Contains(string(body), `status="ok"`) {
		t.Fatalf("subsonic face should keep working: %s", body)
	}
}
