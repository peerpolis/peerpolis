package data

import (
	"testing"
	"time"
)

func TestDebridSourceRetentionLifecycle(t *testing.T) {
	now := time.Date(2026, 12, 5, 12, 0, 0, 0, time.UTC)
	engine := &SwarmEngine{
		clock:           func() time.Time { return now },
		sourceRetention: make(map[string]time.Time),
	}
	hash := "aa" + "bb" + "cc"
	hash = "abababababababababababababababababababab"
	if err := engine.RetainDebridSource(hash, 2, now.Add(time.Hour)); err != nil {
		t.Fatalf("RetainDebridSource: %v", err)
	}
	if !engine.IsDebridSourceRetained(hash, 2) {
		t.Fatalf("expected retained")
	}
	if engine.IsDebridSourceRetained(hash, 3) {
		t.Fatalf("unexpected retention for other index")
	}
	if got := engine.RetainedSourceCount(); got != 1 {
		t.Fatalf("RetainedSourceCount = %d", got)
	}
	engine.ReleaseDebridSource(hash, 2)
	if engine.IsDebridSourceRetained(hash, 2) {
		t.Fatalf("release did not clear retention")
	}
	if err := engine.RetainDebridSource(hash, 0, now.Add(-time.Second)); err == nil {
		t.Fatalf("expected past-deadline rejection")
	}
	if err := engine.RetainDebridSource("", 0, now.Add(time.Hour)); err == nil {
		t.Fatalf("expected empty-hash rejection")
	}
}

func TestDebridSourceRetentionExpirySweep(t *testing.T) {
	now := time.Date(2026, 12, 5, 12, 0, 0, 0, time.UTC)
	engine := &SwarmEngine{
		clock:           func() time.Time { return now },
		sourceRetention: make(map[string]time.Time),
	}
	hash := "abababababababababababababababababababab"
	if err := engine.RetainDebridSource(hash, 0, now.Add(time.Minute)); err != nil {
		t.Fatalf("Retain: %v", err)
	}
	now = now.Add(2 * time.Minute)
	if engine.IsDebridSourceRetained(hash, 0) {
		t.Fatalf("expired marker still reported as retained")
	}
	if engine.RetainedSourceCount() != 0 {
		t.Fatalf("expired marker not pruned")
	}
}

func TestSourceRetentionKeyMatchesDebridRequestKey(t *testing.T) {
	stream := &debridStream{requestKey: "abcd|3"}
	if got, want := sourceRetentionKey("abCD", 3), stream.requestKey; got != want {
		t.Fatalf("key = %q, want %q", got, want)
	}
}
