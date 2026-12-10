package network

import (
	"bufio"
	"context"
	"encoding/binary"
	"errors"
	"fmt"
	"io"
	"net"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

// ---------------------------------------------------------------------------
// Hermetic fake proxies. Both servers bind 127.0.0.1:0 and never reach the
// internet, so these tests are parallel-safe and offline.
// ---------------------------------------------------------------------------

type fakeProxyLog struct {
	mu      sync.Mutex
	targets []string
	auths   []string
}

func (l *fakeProxyLog) record(target, auth string) {
	l.mu.Lock()
	l.targets = append(l.targets, target)
	l.auths = append(l.auths, auth)
	l.mu.Unlock()
}

func (l *fakeProxyLog) Targets() []string {
	l.mu.Lock()
	defer l.mu.Unlock()
	return append([]string(nil), l.targets...)
}

func (l *fakeProxyLog) Auths() []string {
	l.mu.Lock()
	defer l.mu.Unlock()
	return append([]string(nil), l.auths...)
}

// startFakeSOCKS5 runs a minimal RFC 1928/1929 server. When method is 0xFF the
// server rejects every offered auth method.
func startFakeSOCKS5(t *testing.T, rejectAuth bool) (string, *fakeProxyLog, func()) {
	t.Helper()
	lis, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("fake socks5 listen: %v", err)
	}
	log := &fakeProxyLog{}
	var wg sync.WaitGroup
	go func() {
		for {
			conn, err := lis.Accept()
			if err != nil {
				return
			}
			wg.Add(1)
			go func() {
				defer wg.Done()
				defer func() { _ = conn.Close() }()
				handleFakeSOCKS5(conn, log, rejectAuth)
			}()
		}
	}()
	stop := func() {
		_ = lis.Close()
		wg.Wait()
	}
	return lis.Addr().String(), log, stop
}

func handleFakeSOCKS5(conn net.Conn, log *fakeProxyLog, rejectAuth bool) {
	_ = conn.SetDeadline(time.Now().Add(5 * time.Second))
	header := make([]byte, 2)
	if _, err := io.ReadFull(conn, header); err != nil || header[0] != 0x05 {
		return
	}
	methods := make([]byte, int(header[1]))
	if _, err := io.ReadFull(conn, methods); err != nil {
		return
	}
	if rejectAuth {
		_, _ = conn.Write([]byte{0x05, 0xFF})
		return
	}
	method := byte(0x00)
	for _, m := range methods {
		if m == 0x02 {
			method = 0x02
			break
		}
	}
	_, _ = conn.Write([]byte{0x05, method})
	if method == 0x02 {
		// username/password sub-negotiation (RFC 1929)
		ver := make([]byte, 1)
		if _, err := io.ReadFull(conn, ver); err != nil {
			return
		}
		ulen := make([]byte, 1)
		if _, err := io.ReadFull(conn, ulen); err != nil {
			return
		}
		user := make([]byte, int(ulen[0]))
		if _, err := io.ReadFull(conn, user); err != nil {
			return
		}
		plen := make([]byte, 1)
		if _, err := io.ReadFull(conn, plen); err != nil {
			return
		}
		pass := make([]byte, int(plen[0]))
		if _, err := io.ReadFull(conn, pass); err != nil {
			return
		}
		log.record("", "socks5:"+string(user)+":"+string(pass))
		_, _ = conn.Write([]byte{0x01, 0x00})
	}

	req := make([]byte, 4)
	if _, err := io.ReadFull(conn, req); err != nil || req[0] != 0x05 || req[1] != 0x01 {
		return
	}
	var host string
	switch req[3] {
	case 0x01: // IPv4
		raw := make([]byte, 4)
		if _, err := io.ReadFull(conn, raw); err != nil {
			return
		}
		host = net.IP(raw).String()
	case 0x03: // domain name: the whole point of the remote-DNS test
		length := make([]byte, 1)
		if _, err := io.ReadFull(conn, length); err != nil {
			return
		}
		raw := make([]byte, int(length[0]))
		if _, err := io.ReadFull(conn, raw); err != nil {
			return
		}
		host = string(raw)
	case 0x04: // IPv6
		raw := make([]byte, 16)
		if _, err := io.ReadFull(conn, raw); err != nil {
			return
		}
		host = net.IP(raw).String()
	default:
		return
	}
	portRaw := make([]byte, 2)
	if _, err := io.ReadFull(conn, portRaw); err != nil {
		return
	}
	port := binary.BigEndian.Uint16(portRaw)
	target := net.JoinHostPort(host, fmt.Sprintf("%d", port))
	log.record(target, "")

	// Tunnel to a loopback target; refuse otherwise so a test never dials out.
	ip := net.ParseIP(host)
	if ip == nil || !ip.IsLoopback() {
		_, _ = conn.Write([]byte{0x05, 0x04, 0x00, 0x01, 0, 0, 0, 0, 0, 0})
		return
	}
	upstream, err := net.DialTimeout("tcp", target, 2*time.Second)
	if err != nil {
		_, _ = conn.Write([]byte{0x05, 0x05, 0x00, 0x01, 0, 0, 0, 0, 0, 0})
		return
	}
	defer func() { _ = upstream.Close() }()
	_, _ = conn.Write([]byte{0x05, 0x00, 0x00, 0x01, 0, 0, 0, 0, 0, 0})
	_ = conn.SetDeadline(time.Time{})
	done := make(chan struct{}, 2)
	go func() { _, _ = io.Copy(upstream, conn); done <- struct{}{} }()
	go func() { _, _ = io.Copy(conn, upstream); done <- struct{}{} }()
	<-done
}

// startFakeHTTPConnect runs a minimal CONNECT proxy.
func startFakeHTTPConnect(t *testing.T, status int) (string, *fakeProxyLog, func()) {
	t.Helper()
	lis, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("fake http proxy listen: %v", err)
	}
	log := &fakeProxyLog{}
	var wg sync.WaitGroup
	go func() {
		for {
			conn, err := lis.Accept()
			if err != nil {
				return
			}
			wg.Add(1)
			go func() {
				defer wg.Done()
				defer func() { _ = conn.Close() }()
				_ = conn.SetDeadline(time.Now().Add(5 * time.Second))
				reader := bufio.NewReader(conn)
				requestLine, err := reader.ReadString('\n')
				if err != nil {
					return
				}
				fields := strings.Fields(strings.TrimSpace(requestLine))
				if len(fields) < 2 || fields[0] != "CONNECT" {
					return
				}
				target := fields[1]
				auth := ""
				for {
					line, err := reader.ReadString('\n')
					if err != nil {
						return
					}
					trimmed := strings.TrimSpace(line)
					if trimmed == "" {
						break
					}
					if strings.HasPrefix(strings.ToLower(trimmed), "proxy-authorization:") {
						auth = strings.TrimSpace(strings.SplitN(trimmed, ":", 2)[1])
					}
				}
				log.record(target, auth)
				if status != 200 {
					_, _ = conn.Write([]byte(fmt.Sprintf("HTTP/1.1 %d Denied\r\nContent-Length: 0\r\n\r\n", status)))
					return
				}
				upstream, err := net.DialTimeout("tcp", target, 2*time.Second)
				if err != nil {
					_, _ = conn.Write([]byte("HTTP/1.1 502 Bad Gateway\r\nContent-Length: 0\r\n\r\n"))
					return
				}
				defer func() { _ = upstream.Close() }()
				_, _ = conn.Write([]byte("HTTP/1.1 200 Connection established\r\n\r\n"))
				_ = conn.SetDeadline(time.Time{})
				done := make(chan struct{}, 2)
				go func() { _, _ = io.Copy(upstream, reader); done <- struct{}{} }()
				go func() { _, _ = io.Copy(conn, upstream); done <- struct{}{} }()
				<-done
			}()
		}
	}()
	stop := func() {
		_ = lis.Close()
		wg.Wait()
	}
	return lis.Addr().String(), log, stop
}

// startEchoServer returns a loopback TCP server that echoes one line.
func startEchoServer(t *testing.T) (string, func()) {
	t.Helper()
	lis, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("echo listen: %v", err)
	}
	go func() {
		for {
			conn, err := lis.Accept()
			if err != nil {
				return
			}
			go func() {
				defer func() { _ = conn.Close() }()
				_, _ = io.Copy(conn, conn)
			}()
		}
	}()
	return lis.Addr().String(), func() { _ = lis.Close() }
}

func TestM33ProxySocks5WireProtocol(t *testing.T) {
	proxyAddr, log, stop := startFakeSOCKS5(t, false)
	defer stop()
	echoAddr, stopEcho := startEchoServer(t)
	defer stopEcho()

	proxy, err := NewProxy(ProxyConfig{
		Enabled:            true,
		URL:                "socks5://" + proxyAddr,
		Username:           "alice",
		Password:           "s3cret",
		DisableIPv6Targets: true,
	})
	if err != nil {
		t.Fatalf("m33 new socks5 proxy: %v", err)
	}

	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	conn, err := proxy.DialContext(ctx, "tcp", echoAddr)
	if err != nil {
		t.Fatalf("m33 socks5 dial: %v", err)
	}
	defer func() { _ = conn.Close() }()
	if _, err := conn.Write([]byte("ping\n")); err != nil {
		t.Fatalf("m33 socks5 write: %v", err)
	}
	buf := make([]byte, 5)
	if _, err := io.ReadFull(conn, buf); err != nil {
		t.Fatalf("m33 socks5 read: %v", err)
	}
	if string(buf) != "ping\n" {
		t.Fatalf("m33 socks5 echo = %q", buf)
	}
	if got := log.Auths(); len(got) == 0 || !strings.Contains(got[0], "alice") {
		t.Fatalf("m33 socks5 auth not negotiated: %v", got)
	}

	// A hostname target must be forwarded unresolved (domain-name ATYP), which is
	// what keeps DNS at the proxy and never leaks a local lookup.
	if _, err := proxy.DialContext(ctx, "tcp", "tracker.invalid:443"); err == nil {
		// The fake answers "host unreachable"; the dial error is expected. What
		// matters is the target the proxy received.
		t.Log("m33 hostname dial returned an error (expected: fake refuses non-loopback)")
	}
	targets := log.Targets()
	if len(targets) == 0 || targets[len(targets)-1] != "tracker.invalid:443" {
		t.Fatalf("m33 socks5 target forwarded as %v, want tracker.invalid:443 (unresolved)", targets)
	}

	// IPv6 targets are refused before any proxy dial when configured.
	before := len(log.Targets())
	if _, err := proxy.DialContext(ctx, "tcp", "[2001:db8::1]:6881"); !errors.Is(err, ErrProxyTargetUnsupported) {
		t.Fatalf("m33 ipv6 target error = %v, want ErrProxyTargetUnsupported", err)
	}
	if len(log.Targets()) != before {
		t.Fatalf("m33 ipv6 target reached the proxy")
	}

	// The redacted URL never contains credentials.
	if got := proxy.RedactedURL(); strings.Contains(got, "alice") || strings.Contains(got, "s3cret") {
		t.Fatalf("m33 redacted url leaked credentials: %q", got)
	}
	if got := proxy.RedactedURL(); got != "socks5://"+proxyAddr {
		t.Fatalf("m33 redacted url = %q, want socks5://%s", got, proxyAddr)
	}
}

func TestM33ProxyBasicAuthAndCONNECT(t *testing.T) {
	proxyAddr, log, stop := startFakeHTTPConnect(t, 200)
	defer stop()
	echoAddr, stopEcho := startEchoServer(t)
	defer stopEcho()

	proxy, err := NewProxy(ProxyConfig{
		Enabled:  true,
		URL:      "http://" + proxyAddr,
		Username: "bob",
		Password: "hunter2",
	})
	if err != nil {
		t.Fatalf("m33 new http proxy: %v", err)
	}
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	conn, err := proxy.DialContext(ctx, "tcp", echoAddr)
	if err != nil {
		t.Fatalf("m33 http connect dial: %v", err)
	}
	defer func() { _ = conn.Close() }()
	if _, err := conn.Write([]byte("hi\n")); err != nil {
		t.Fatalf("m33 http connect write: %v", err)
	}
	buf := make([]byte, 3)
	if _, err := io.ReadFull(conn, buf); err != nil {
		t.Fatalf("m33 http connect read: %v", err)
	}
	auths := log.Auths()
	if len(auths) == 0 || !strings.HasPrefix(auths[0], "Basic ") {
		t.Fatalf("m33 http connect auth header missing: %v", auths)
	}

	// A non-200 CONNECT is a failure, never a fallback.
	deniedAddr, _, stopDenied := startFakeHTTPConnect(t, 407)
	defer stopDenied()
	denied, err := NewProxy(ProxyConfig{Enabled: true, URL: "http://" + deniedAddr})
	if err != nil {
		t.Fatalf("m33 new denied proxy: %v", err)
	}
	if _, err := denied.DialContext(ctx, "tcp", echoAddr); err == nil {
		t.Fatal("m33 CONNECT 407 should fail the dial")
	}
}

func TestM33ProxyTransportFailsClosed(t *testing.T) {
	echoAddr, stopEcho := startEchoServer(t)
	defer stopEcho()

	// 1. Inline credentials are rejected: they must never reach a config or a log.
	if _, _, err := ParseProxyURL("socks5://user:pass@127.0.0.1:1080"); !errors.Is(err, ErrInvalidProxyURL) {
		t.Fatalf("m33 inline credentials error = %v, want ErrInvalidProxyURL", err)
	}
	if _, _, err := ParseProxyURL("https://127.0.0.1:8080"); !errors.Is(err, ErrInvalidProxyURL) {
		t.Fatalf("m33 https proxy error = %v, want ErrInvalidProxyURL", err)
	}
	if _, _, err := ParseProxyURL("socks5://127.0.0.1"); !errors.Is(err, ErrInvalidProxyURL) {
		t.Fatalf("m33 portless proxy error = %v, want ErrInvalidProxyURL", err)
	}

	// 2. Auth rejection trips the kill switch and there is no direct dial.
	rejectAddr, _, stopReject := startFakeSOCKS5(t, true)
	defer stopReject()
	// Count only peer-directed direct dials: reaching the proxy itself is the one
	// legitimate use of the direct dialer.
	var directDials atomic.Int32
	direct := func(ctx context.Context, network, addr string) (net.Conn, error) {
		if addr != rejectAddr {
			directDials.Add(1)
		}
		return (&net.Dialer{}).DialContext(ctx, network, addr)
	}
	rejecting, err := NewProxy(ProxyConfig{
		Enabled:          true,
		URL:              "socks5://" + rejectAddr,
		KillSwitch:       true,
		FailureThreshold: 1,
		DirectDial:       direct,
	})
	if err != nil {
		t.Fatalf("m33 new rejecting proxy: %v", err)
	}
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	if err := rejecting.ProbeOnce(ctx); err == nil {
		t.Fatal("m33 auth-rejecting proxy probe should fail")
	}
	if !rejecting.Engaged() {
		t.Fatal("m33 kill switch should be engaged after the threshold")
	}
	if got := rejecting.State(); got != ProxyStateDown {
		t.Fatalf("m33 state = %q, want %q", got, ProxyStateDown)
	}
	if _, err := rejecting.DialContext(ctx, "tcp", echoAddr); !errors.Is(err, ErrProxyUnavailable) {
		t.Fatalf("m33 dial under kill switch = %v, want ErrProxyUnavailable", err)
	}
	if directDials.Load() != 0 {
		t.Fatalf("m33 direct dialer invoked %d times under the kill switch, want 0", directDials.Load())
	}

	// 3. Unsupported transports are removed from the listen set, never advertised.
	addrs := ProxyCompatibleListenAddrs([]string{
		"/ip4/0.0.0.0/udp/0/quic-v1",
		"/ip4/0.0.0.0/tcp/0",
		"/ip6/::/udp/0/quic-v1",
	})
	if len(addrs) != 1 || strings.Contains(addrs[0], "udp") {
		t.Fatalf("m33 proxy-compatible listen addrs = %v, want only the TCP addrs", addrs)
	}

	// 4. The libp2p transport hook requires an enabled proxy.
	if _, err := ProxyTransportOption(nil); !errors.Is(err, ErrProxyTransportDisabled) {
		t.Fatalf("m33 proxy transport without proxy = %v, want ErrProxyTransportDisabled", err)
	}
	healthy, err := NewProxy(ProxyConfig{Enabled: true, URL: "socks5://127.0.0.1:1"})
	if err != nil {
		t.Fatalf("m33 new healthy proxy: %v", err)
	}
	if _, err := ProxyTransportOption(healthy); err != nil {
		t.Fatalf("m33 proxy transport option: %v", err)
	}
}
