package api

import (
	"context"
	"errors"
	"fmt"
	"net"
	"net/netip"
	"os"
	"runtime"
	"strings"
	"sync"
	"time"

	"golang.org/x/net/ipv4"
)

const (
	ssdpMulticastAddr     = "239.255.255.250:1900"
	ssdpMaxAgeSeconds     = 1800
	ssdpAnnounceInterval  = 900 * time.Second
	ssdpReadSlice         = 500 * time.Millisecond
	ssdpMaxDatagram       = 4096
	mediaServerDeviceType = "urn:schemas-upnp-org:device:MediaServer:1"
	mediaServerCDSType    = "urn:schemas-upnp-org:service:ContentDirectory:1"
	mediaServerCMType     = "urn:schemas-upnp-org:service:ConnectionManager:1"
)

// SSDPTransport is the hermetic seam over the UDP multicast socket. Production
// uses udpSSDPTransport; tests inject a channel-backed fake so no test ever sends
// a datagram to 239.255.255.250.
type SSDPTransport interface {
	ReadFrom(b []byte) (n int, addr net.Addr, ifIndex int, err error)
	WriteTo(b []byte, dst net.Addr, ifIndex int) (n int, err error)
	SetReadDeadline(t time.Time) error
	Close() error
	InterfaceIPv4(ifIndex int) (netip.Addr, bool)
	MulticastInterfaces() []int
}

// ssdpTarget is one NT/USN advertisement pair.
type ssdpTarget struct {
	NT  string
	USN string
}

// udpSSDPTransport is the real UDP/multicast implementation.
type udpSSDPTransport struct {
	conn    *net.UDPConn
	pc      *ipv4.PacketConn
	ifaces  []int
	ipByIf  map[int]netip.Addr
	closeMu sync.Mutex
	closed  bool
}

// newUDPSDPTransport binds UDP :1900 and joins the SSDP multicast group. It
// returns an error when no interface could be joined, so the caller can degrade
// to direct URLs instead of advertising an unreachable LOCATION.
func newUDPSDPTransport(ifaces []net.Interface) (*udpSSDPTransport, error) {
	conn, err := net.ListenUDP("udp4", &net.UDPAddr{IP: net.IPv4zero, Port: 1900})
	if err != nil {
		return nil, fmt.Errorf("mediaserver ssdp: listen udp :1900: %w", err)
	}
	pc := ipv4.NewPacketConn(conn)
	group := &net.UDPAddr{IP: net.IPv4(239, 255, 255, 250), Port: 1900}

	candidates := ifaces
	if candidates == nil {
		candidates, err = net.Interfaces()
		if err != nil {
			_ = conn.Close()
			return nil, fmt.Errorf("mediaserver ssdp: list interfaces: %w", err)
		}
	}
	t := &udpSSDPTransport{conn: conn, pc: pc, ipByIf: make(map[int]netip.Addr)}
	joined := 0
	for i := range candidates {
		ifi := candidates[i]
		if ifi.Flags&net.FlagUp == 0 || ifi.Flags&net.FlagMulticast == 0 {
			continue
		}
		ip, ok := interfaceIPv4(&ifi)
		if !ok {
			continue
		}
		if jerr := pc.JoinGroup(&ifi, group); jerr != nil {
			continue
		}
		joined++
		t.ifaces = append(t.ifaces, ifi.Index)
		t.ipByIf[ifi.Index] = ip
	}
	if joined == 0 {
		_ = conn.Close()
		return nil, errors.New("mediaserver ssdp: no multicast-capable IPv4 interface to join")
	}
	return t, nil
}

// interfaceIPv4 returns the first IPv4 address of ifi.
func interfaceIPv4(ifi *net.Interface) (netip.Addr, bool) {
	addrs, err := ifi.Addrs()
	if err != nil {
		return netip.Addr{}, false
	}
	for _, addr := range addrs {
		ipNet, ok := addr.(*net.IPNet)
		if !ok || ipNet.IP == nil {
			continue
		}
		ip4 := ipNet.IP.To4()
		if ip4 == nil || ip4.IsLoopback() || ip4.IsUnspecified() {
			continue
		}
		parsed, perr := netip.ParseAddr(ip4.String())
		if perr != nil {
			continue
		}
		return parsed, true
	}
	return netip.Addr{}, false
}

func (t *udpSSDPTransport) ReadFrom(b []byte) (int, net.Addr, int, error) {
	n, cm, src, err := t.pc.ReadFrom(b)
	ifIndex := 0
	if cm != nil {
		ifIndex = cm.IfIndex
	}
	return n, src, ifIndex, err
}

func (t *udpSSDPTransport) WriteTo(b []byte, dst net.Addr, ifIndex int) (int, error) {
	var cm *ipv4.ControlMessage
	if ifIndex > 0 {
		cm = &ipv4.ControlMessage{IfIndex: ifIndex}
	}
	return t.pc.WriteTo(b, cm, dst)
}

func (t *udpSSDPTransport) SetReadDeadline(deadline time.Time) error {
	return t.conn.SetReadDeadline(deadline)
}

func (t *udpSSDPTransport) Close() error {
	t.closeMu.Lock()
	defer t.closeMu.Unlock()
	if t.closed {
		return nil
	}
	t.closed = true
	return t.conn.Close()
}

func (t *udpSSDPTransport) InterfaceIPv4(ifIndex int) (netip.Addr, bool) {
	ip, ok := t.ipByIf[ifIndex]
	return ip, ok
}

func (t *udpSSDPTransport) MulticastInterfaces() []int {
	return append([]int(nil), t.ifaces...)
}

// ssdpTargets returns the five advertisements of a MediaServer:1 device directly
// under rootdevice plus its two services.
func (s *MediaServer) ssdpTargets() []ssdpTarget {
	udn := s.udn
	return []ssdpTarget{
		{NT: udn, USN: udn},
		{NT: "upnp:rootdevice", USN: udn + "::upnp:rootdevice"},
		{NT: mediaServerDeviceType, USN: udn + "::" + mediaServerDeviceType},
		{NT: mediaServerCDSType, USN: udn + "::" + mediaServerCDSType},
		{NT: mediaServerCMType, USN: udn + "::" + mediaServerCMType},
	}
}

// ssdpTargetsForST matches a search target; ssdp:all returns every pair.
func (s *MediaServer) ssdpTargetsForST(st string) []ssdpTarget {
	st = strings.TrimSpace(st)
	if strings.EqualFold(st, "ssdp:all") {
		return s.ssdpTargets()
	}
	for _, target := range s.ssdpTargets() {
		if strings.EqualFold(target.NT, st) {
			return []ssdpTarget{target}
		}
	}
	return nil
}

// ssdpLocation builds the interface-specific absolute description URL. A loopback
// address is never advertised.
func (s *MediaServer) ssdpLocation(ifIndex int) string {
	_, port, err := net.SplitHostPort(s.listener.Addr().String())
	if err != nil || port == "" {
		return ""
	}
	if s.ssdp != nil {
		if ip, ok := s.ssdp.InterfaceIPv4(ifIndex); ok && !ip.IsLoopback() && !ip.IsUnspecified() {
			return "http://" + net.JoinHostPort(ip.String(), port)
		}
	}
	host, _, _ := net.SplitHostPort(s.bind)
	if ip := net.ParseIP(host); ip != nil && !ip.IsLoopback() && !ip.IsUnspecified() {
		return "http://" + net.JoinHostPort(host, port)
	}
	return ""
}

// ssdpServerHeader is the UPnP SERVER header value.
func ssdpServerHeader() string {
	return fmt.Sprintf("%s/%s UPnP/1.0 DLNADOC/1.50 PeerPolis/%s", runtime.GOOS, runtime.GOARCH, versionShortString())
}

// handleSSDPDatagram answers one M-SEARCH, ignoring malformed datagrams.
func (s *MediaServer) handleSSDPDatagram(data []byte, src net.Addr, ifIndex int) {
	text := string(data)
	if !strings.HasPrefix(strings.ToUpper(text), "M-SEARCH ") {
		s.counters.ssdpMalformed.Add(1)
		return
	}
	headers := parseSSDPHeaders(text)
	if !strings.EqualFold(strings.TrimSpace(headers["MAN"]), `"ssdp:discover"`) {
		s.counters.ssdpMalformed.Add(1)
		return
	}
	st := strings.TrimSpace(headers["ST"])
	if st == "" || src == nil {
		s.counters.ssdpMalformed.Add(1)
		return
	}
	targets := s.ssdpTargetsForST(st)
	if len(targets) == 0 {
		return
	}
	location := s.ssdpLocation(ifIndex)
	if location == "" {
		return
	}
	for _, target := range targets {
		s.writeSSDPResponse(src, ifIndex, location, target)
	}
}

// parseSSDPHeaders parses a CRLF message into an upper-cased header map.
func parseSSDPHeaders(text string) map[string]string {
	lines := strings.Split(strings.ReplaceAll(text, "\r\n", "\n"), "\n")
	headers := make(map[string]string, len(lines))
	for i, line := range lines {
		if i == 0 {
			continue
		}
		line = strings.TrimSpace(line)
		if line == "" {
			continue
		}
		key, value, ok := strings.Cut(line, ":")
		if !ok {
			continue
		}
		headers[strings.ToUpper(strings.TrimSpace(key))] = strings.TrimSpace(value)
	}
	return headers
}

// writeSSDPResponse sends one unicast M-SEARCH reply from the :1900 socket.
func (s *MediaServer) writeSSDPResponse(dst net.Addr, ifIndex int, location string, target ssdpTarget) {
	payload := "HTTP/1.1 200 OK\r\n" +
		fmt.Sprintf("CACHE-CONTROL: max-age=%d\r\n", ssdpMaxAgeSeconds) +
		"DATE: " + time.Now().UTC().Format(httpTimeFormat) + "\r\n" +
		"EXT:\r\n" +
		"LOCATION: " + location + "/dlna/desc.xml\r\n" +
		"SERVER: " + ssdpServerHeader() + "\r\n" +
		"ST: " + target.NT + "\r\n" +
		"USN: " + target.USN + "\r\n" +
		"\r\n"
	if _, err := s.ssdp.WriteTo([]byte(payload), dst, ifIndex); err != nil {
		s.logger.Debug("media server: ssdp response failed", "err", err)
		return
	}
	s.counters.ssdpOut.Add(1)
}

// announceSSDP multicasts ssdp:alive or ssdp:byebye for every target on every
// joined interface.
func (s *MediaServer) announceSSDP(nts string) {
	if s.ssdp == nil {
		return
	}
	dst := &net.UDPAddr{IP: net.IPv4(239, 255, 255, 250), Port: 1900}
	for _, ifIndex := range s.ssdp.MulticastInterfaces() {
		location := s.ssdpLocation(ifIndex)
		if location == "" {
			continue
		}
		for _, target := range s.ssdpTargets() {
			payload := "NOTIFY * HTTP/1.1\r\n" +
				"HOST: " + ssdpMulticastAddr + "\r\n"
			if nts == "ssdp:alive" {
				payload += fmt.Sprintf("CACHE-CONTROL: max-age=%d\r\n", ssdpMaxAgeSeconds) +
					"LOCATION: " + location + "/dlna/desc.xml\r\n" +
					"SERVER: " + ssdpServerHeader() + "\r\n"
			}
			payload += "NT: " + target.NT + "\r\n" +
				"NTS: " + nts + "\r\n" +
				"USN: " + target.USN + "\r\n" +
				"\r\n"
			if _, err := s.ssdp.WriteTo([]byte(payload), dst, ifIndex); err != nil {
				s.logger.Debug("media server: ssdp announce failed", "err", err)
				continue
			}
			s.counters.ssdpOut.Add(1)
		}
	}
}

// httpTimeFormat is the RFC 1123 GMT date format required by SSDP.
const httpTimeFormat = "Mon, 02 Jan 2006 15:04:05 GMT"

// runSSDP announces presence, answers M-SEARCH in a loop, re-announces before the
// advertisement expires and sends ssdp:byebye before closing.
func (s *MediaServer) runSSDP(ctx context.Context) {
	defer s.stopSSDP()
	s.announceSSDP("ssdp:alive")
	s.announceSSDP("ssdp:alive")
	nextAnnounce := time.Now().Add(ssdpAnnounceInterval)
	buf := make([]byte, ssdpMaxDatagram)
	for {
		if ctx.Err() != nil {
			return
		}
		if time.Now().After(nextAnnounce) {
			s.announceSSDP("ssdp:alive")
			nextAnnounce = time.Now().Add(ssdpAnnounceInterval)
		}
		if err := s.ssdp.SetReadDeadline(time.Now().Add(ssdpReadSlice)); err != nil {
			return
		}
		n, src, ifIndex, err := s.ssdp.ReadFrom(buf)
		if err != nil {
			if errors.Is(err, os.ErrDeadlineExceeded) {
				continue
			}
			if errors.Is(err, net.ErrClosed) || ctx.Err() != nil {
				return
			}
			s.logger.Debug("media server: ssdp read failed", "err", err)
			time.Sleep(10 * time.Millisecond)
			continue
		}
		s.counters.ssdpIn.Add(1)
		s.handleSSDPDatagram(buf[:n], src, ifIndex)
	}
}

// stopSSDP sends ssdp:byebye once and closes the transport.
func (s *MediaServer) stopSSDP() {
	if s == nil || s.ssdp == nil {
		return
	}
	s.ssdpStopOnce.Do(func() {
		s.announceSSDP("ssdp:byebye")
		if s.ownsSSDP {
			_ = s.ssdp.Close()
		}
	})
}
