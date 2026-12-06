package data

import (
	"net"
	"net/netip"
	"testing"
	"time"
)

func TestM161BTListenerTraceRecordsAccepts(t *testing.T) {
	inner, err := net.Listen("tcp4", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("listen: %v", err)
	}
	trace := NewBTListenerTrace(inner)
	t.Cleanup(func() { _ = trace.Close() })

	accepted := make(chan net.Conn, 1)
	go func() {
		conn, aerr := trace.Accept()
		if aerr != nil {
			return
		}
		accepted <- conn
	}()

	since := time.Now().Add(-time.Second)
	dialer := net.Dialer{Timeout: 2 * time.Second}
	client, err := dialer.Dial("tcp4", inner.Addr().String())
	if err != nil {
		t.Fatalf("dial: %v", err)
	}
	defer client.Close()

	server := <-accepted
	defer server.Close()

	records := trace.AcceptsSince(since)
	if len(records) != 1 {
		t.Fatalf("records = %+v, want 1", records)
	}
	rec := records[0]
	if !rec.RemoteIP.IsValid() || rec.RemoteIP != netipMust(t, client.LocalAddr()) {
		t.Fatalf("remote ip = %v", rec.RemoteIP)
	}
	if rec.RemotePort != uint16(client.LocalAddr().(*net.TCPAddr).Port) {
		t.Fatalf("remote port = %d", rec.RemotePort)
	}
	if rec.LocalPort != uint16(inner.Addr().(*net.TCPAddr).Port) {
		t.Fatalf("local port = %d", rec.LocalPort)
	}
	if got := trace.AcceptsSince(time.Now().Add(time.Hour)); len(got) != 0 {
		t.Fatalf("future window records = %+v", got)
	}
}

func TestM161BTListenerTracePrunesOldRecords(t *testing.T) {
	inner, err := net.Listen("tcp4", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("listen: %v", err)
	}
	now := time.Now()
	trace := NewBTListenerTraceWithClock(inner, func() time.Time { return now })
	t.Cleanup(func() { _ = trace.Close() })

	done := make(chan struct{}, 1)
	go func() {
		conn, aerr := trace.Accept()
		if aerr == nil {
			_ = conn.Close()
		}
		done <- struct{}{}
	}()
	client, err := net.Dial("tcp4", inner.Addr().String())
	if err != nil {
		t.Fatalf("dial: %v", err)
	}
	_ = client.Close()
	<-done

	if got := trace.AcceptsSince(now.Add(-time.Second)); len(got) != 1 {
		t.Fatalf("fresh records = %+v", got)
	}
	now = now.Add(btListenerTraceRetention + time.Second)
	if got := trace.AcceptsSince(now.Add(-time.Second)); len(got) != 0 {
		t.Fatalf("pruned records = %+v", got)
	}
}

func TestM161PublicTCPListenAddr(t *testing.T) {
	cases := []struct {
		raw     string
		noIPv6  bool
		network string
		addr    string
	}{
		{"", false, "tcp", ":0"},
		{":0", false, "tcp", ":0"},
		{":0", true, "tcp4", ":0"},
		{"127.0.0.1:42000", false, "tcp", "127.0.0.1:42000"},
		{"127.0.0.1:42000", true, "tcp4", "127.0.0.1:42000"},
	}
	for _, tc := range cases {
		network, addr := publicTCPListenAddr(tc.raw, tc.noIPv6)
		if network != tc.network || addr != tc.addr {
			t.Fatalf("publicTCPListenAddr(%q,%v) = %s/%s, want %s/%s", tc.raw, tc.noIPv6, network, addr, tc.network, tc.addr)
		}
	}
}

func netipMust(t *testing.T, addr net.Addr) netip.Addr {
	t.Helper()
	tcp, ok := addr.(*net.TCPAddr)
	if !ok {
		t.Fatalf("addr %T is not TCP", addr)
	}
	ip, ok := netip.AddrFromSlice(tcp.IP)
	if !ok {
		t.Fatalf("invalid ip %v", tcp.IP)
	}
	return ip.Unmap()
}
