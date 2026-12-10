package network

import (
	"errors"
	"io"
	"log/slog"
	"net"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

// fakeGlobal is a deterministic GlobalLimits implementation.
type fakeGlobal struct {
	up, down uint64
}

func (f fakeGlobal) EffectiveLimits() (uint64, uint64, string) { return f.up, f.down, "global" }

func TestM33PerTransferLimitComposesWithGlobal(t *testing.T) {
	const kib = 1024
	global := fakeGlobal{up: 500 * kib, down: 400 * kib}
	limits := NewLimits(global, Policy{
		Planes: map[string]Spec{
			PlanePrivate: {UploadBps: 300 * kib, DownloadBps: 250 * kib},
			PlanePublic:  {UploadBps: 200 * kib, DownloadBps: 150 * kib},
		},
		PerTransfer: Spec{UploadBps: 120 * kib, DownloadBps: 100 * kib},
		PerPeer:     Spec{UploadBps: 64 * kib, DownloadBps: 48 * kib},
	}, slog.New(slog.DiscardHandler))

	tests := []struct {
		name     string
		class    Class
		plane    string
		wantUp   uint64
		wantDown uint64
	}{
		{"global only", ClassGlobal, "", 500 * kib, 400 * kib},
		{"plane beats global upload", ClassPlane, PlanePublic, 200 * kib, 150 * kib},
		{"plane private", ClassPlane, PlanePrivate, 300 * kib, 250 * kib},
		{"transfer beats plane", ClassTransfer, PlanePublic, 120 * kib, 100 * kib},
		{"peer beats transfer", ClassPeer, PlanePublic, 64 * kib, 48 * kib},
		{"peer on private plane", ClassPeer, PlanePrivate, 64 * kib, 48 * kib},
		{"unknown plane falls back to global", ClassPlane, "bogus", 500 * kib, 400 * kib},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			got := limits.Resolve(tc.class, tc.plane)
			if got.UploadBps != tc.wantUp || got.DownloadBps != tc.wantDown {
				t.Fatalf("m33 resolve(%s,%q) = %d/%d, want %d/%d",
					tc.class, tc.plane, got.UploadBps, got.DownloadBps, tc.wantUp, tc.wantDown)
			}
		})
	}

	// A zero (unlimited) value never constrains a stricter one.
	zero := NewLimits(fakeGlobal{}, Policy{PerPeer: Spec{DownloadBps: 10 * kib}}, slog.New(slog.DiscardHandler))
	if got := zero.Resolve(ClassPeer, PlanePublic); got.UploadBps != 0 || got.DownloadBps != 10*kib {
		t.Fatalf("m33 zero global should leave the peer down cap intact, got %+v", got)
	}

	// The Public Reciprocity floor applies after the minimum: a sub-floor upload
	// value can never reach a limiter.
	floored := NewLimits(fakeGlobal{}, Policy{PerPeer: Spec{UploadBps: MinUploadCapBytesPerSec / 2}}, slog.New(slog.DiscardHandler))
	if got := floored.Resolve(ClassPeer, PlanePublic); got.UploadBps != MinUploadCapBytesPerSec {
		t.Fatalf("m33 upload floor = %d, want %d", got.UploadBps, MinUploadCapBytesPerSec)
	}
	if err := (Policy{PerPeer: Spec{UploadBps: 1024}}).Validate(); !errors.Is(err, ErrUploadFloorViolation) {
		t.Fatalf("m33 policy validation should reject a sub-floor upload cap, got %v", err)
	}

	// The composed value is the one wired into the live token buckets.
	pacer := limits.NewConnPacer(ClassPeer, PlanePublic)
	defer pacer.Close()
	if got := pacer.UploadLimiter().Limit(); float64(got) != float64(64*kib) {
		t.Fatalf("m33 pacer upload limit = %v, want %d", got, 64*kib)
	}
	if got := pacer.DownloadLimiter().Limit(); float64(got) != float64(48*kib) {
		t.Fatalf("m33 pacer download limit = %v, want %d", got, 48*kib)
	}

	// Live policy change reaches an existing pacer without dropping the connection.
	if err := limits.SetPolicy(Policy{
		Planes:      map[string]Spec{PlanePublic: {UploadBps: 500 * kib, DownloadBps: 400 * kib}},
		PerTransfer: Spec{UploadBps: 500 * kib, DownloadBps: 400 * kib},
		PerPeer:     Spec{UploadBps: 32 * kib, DownloadBps: 16 * kib},
	}); err != nil {
		t.Fatalf("m33 set policy: %v", err)
	}
	if got := pacer.UploadLimiter().Limit(); float64(got) != float64(32*kib) {
		t.Fatalf("m33 pacer upload limit after live change = %v, want %d", got, 32*kib)
	}
}

func TestM33PerPeerPacingMeasurable(t *testing.T) {
	global := fakeGlobal{}
	limits := NewLimits(global, Policy{PerPeer: Spec{DownloadBps: 2 * 1024 * 1024}}, slog.New(slog.DiscardHandler))
	pacer := limits.NewConnPacer(ClassPeer, PlanePublic)
	defer pacer.Close()

	client, server := net.Pipe()
	defer func() { _ = server.Close() }()
	paced := pacer.Wrap(client)
	defer func() { _ = paced.Close() }()

	want := []byte("peerpolis-m33-per-peer-pacing")
	var wg sync.WaitGroup
	wg.Add(1)
	go func() {
		defer wg.Done()
		_, _ = server.Write(want)
	}()
	buf := make([]byte, len(want))
	if _, err := io.ReadFull(paced, buf); err != nil {
		t.Fatalf("m33 paced read: %v", err)
	}
	wg.Wait()
	if string(buf) != string(want) {
		t.Fatalf("m33 paced read = %q, want %q", buf, want)
	}

	// A hard cap actually slows the byte path down. The bucket starts with one
	// burst (64 KiB), so 96 KiB at 32 KiB/s must still spend ~1s waiting.
	const total = 96 * 1024
	slow := NewLimits(fakeGlobal{}, Policy{PerPeer: Spec{DownloadBps: 32 * 1024}}, slog.New(slog.DiscardHandler))
	slowPacer := slow.NewConnPacer(ClassPeer, PlanePublic)
	defer slowPacer.Close()
	c2, s2 := net.Pipe()
	defer func() { _ = s2.Close() }()
	paced2 := slowPacer.Wrap(c2)
	defer func() { _ = paced2.Close() }()
	go func() {
		chunk := make([]byte, 16*1024)
		for sent := 0; sent < total; sent += len(chunk) {
			if _, err := s2.Write(chunk); err != nil {
				return
			}
		}
	}()
	start := time.Now()
	if _, err := io.ReadFull(paced2, make([]byte, total)); err != nil {
		t.Fatalf("m33 slow paced read: %v", err)
	}
	if elapsed := time.Since(start); elapsed < 400*time.Millisecond {
		t.Fatalf("m33 pacing not applied: %d bytes at 32 KiB/s finished in %s", total, elapsed)
	}
}

func TestM33LimitsLiveApplyIsRaceFree(t *testing.T) {
	limits := NewLimits(fakeGlobal{up: 100 * 1024, down: 100 * 1024}, Policy{
		PerPeer: Spec{UploadBps: 32 * 1024, DownloadBps: 32 * 1024},
	}, slog.New(slog.DiscardHandler))
	pacers := make([]*ConnPacer, 0, 8)
	for i := 0; i < 8; i++ {
		pacers = append(pacers, limits.NewConnPacer(ClassPeer, PlanePublic))
	}
	var wg sync.WaitGroup
	var swaps atomic.Int32
	for i := 0; i < 4; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for j := 0; j < 50; j++ {
				_ = limits.SetPolicy(Policy{
					PerPeer: Spec{UploadBps: 32*1024 + uint64(j)*1024, DownloadBps: 32 * 1024},
				})
				swaps.Add(1)
			}
		}()
	}
	for _, pacer := range pacers {
		pacer.Close()
	}
	wg.Wait()
	if swaps.Load() == 0 {
		t.Fatal("m33 live policy swaps did not run")
	}
	// Every pacer was closed: the registry must not leak entries.
	if got := limits.limitCount(); got != 0 {
		t.Fatalf("m33 pacer leak: %d live pacers after close", got)
	}
}
