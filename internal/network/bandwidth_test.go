package network

import (
	"bytes"
	"context"
	"errors"
	"io"
	"testing"
	"time"

	pbv1 "github.com/peerpolis/peerpolis/pkg/protocol/v1"
	"golang.org/x/time/rate"
)

func TestBandwidthPolicyValidationAndFloor(t *testing.T) {
	t.Parallel()

	// 0 = unlimited must be valid.
	if err := ValidatePolicy(&pbv1.BandwidthPolicy{UploadBps: 0, DownloadBps: 0}); err != nil {
		t.Fatalf("ValidatePolicy(unlimited) unexpected error: %v", err)
	}

	// Exact floor (16 KiB/s) must be valid.
	if err := ValidatePolicy(&pbv1.BandwidthPolicy{UploadBps: MinUploadCapBytesPerSec, DownloadBps: 65536}); err != nil {
		t.Fatalf("ValidatePolicy(floor) unexpected error: %v", err)
	}

	// Below-floor non-zero global upload caps must be rejected (no leech-only mode).
	for _, badUp := range []uint64{1, 1024, MinUploadCapBytesPerSec - 1} {
		err := ValidatePolicy(&pbv1.BandwidthPolicy{UploadBps: badUp})
		if !errors.Is(err, ErrUploadFloorViolation) {
			t.Fatalf("ValidatePolicy(upload=%d) = %v, want ErrUploadFloorViolation", badUp, err)
		}
	}

	// Below-floor schedule window upload cap must also be rejected.
	err := ValidatePolicy(&pbv1.BandwidthPolicy{
		UploadBps: 0,
		Schedules: []*pbv1.BandwidthWindow{
			{
				StartMinute: 9 * 60,
				EndMinute:   17 * 60,
				UploadBps:   512,
				Label:       "bad-work",
			},
		},
	})
	if !errors.Is(err, ErrUploadFloorViolation) {
		t.Fatalf("ValidatePolicy(schedule below floor) = %v, want ErrUploadFloorViolation", err)
	}

	// Invalid window bounds / days must be rejected.
	if err := ValidatePolicy(&pbv1.BandwidthPolicy{
		Schedules: []*pbv1.BandwidthWindow{{StartMinute: 600, EndMinute: 600}},
	}); !errors.Is(err, ErrInvalidBandwidthWindow) {
		t.Fatalf("ValidatePolicy(equal start/end) = %v, want ErrInvalidBandwidthWindow", err)
	}
	if err := ValidatePolicy(&pbv1.BandwidthPolicy{
		Schedules: []*pbv1.BandwidthWindow{{DaysOfWeek: []uint32{7}, StartMinute: 60, EndMinute: 120}},
	}); !errors.Is(err, ErrInvalidBandwidthWindow) {
		t.Fatalf("ValidatePolicy(day=7) = %v, want ErrInvalidBandwidthWindow", err)
	}

	// Defensive clamping must preserve 0 and clamp below-floor values up to 16 KiB/s.
	if got := ClampUploadCap(0); got != 0 {
		t.Fatalf("ClampUploadCap(0) = %d, want 0", got)
	}
	if got := ClampUploadCap(1); got != MinUploadCapBytesPerSec {
		t.Fatalf("ClampUploadCap(1) = %d, want %d", got, MinUploadCapBytesPerSec)
	}
	if got := ClampUploadCap(100_000); got != 100_000 {
		t.Fatalf("ClampUploadCap(100000) = %d, want 100000", got)
	}

	// NewBandwidthGovernor defensively clamps a corrupted initial policy from disk/TOML.
	gov, err := NewBandwidthGovernor(BandwidthGovernorConfig{
		InitialPolicy: &pbv1.BandwidthPolicy{UploadBps: 100, DownloadBps: 200_000},
	})
	if err != nil {
		t.Fatalf("NewBandwidthGovernor: %v", err)
	}
	up, down, _ := gov.EffectiveLimits()
	if up != MinUploadCapBytesPerSec || down != 200_000 {
		t.Fatalf("clamped initial effective limits = (%d, %d), want (%d, 200000)", up, down, MinUploadCapBytesPerSec)
	}
}

func TestBandwidthScheduleTransitions(t *testing.T) {
	t.Parallel()

	// Reference times in UTC:
	// 2026-12-07 is Monday (Weekday=1)
	// 2026-12-11 is Friday (Weekday=5)
	// 2026-12-12 is Saturday (Weekday=6)
	// 2026-12-13 is Sunday (Weekday=0)
	mon10 := time.Date(2026, 12, 7, 10, 30, 0, 0, time.UTC)    // Mon 10:30 UTC
	mon20 := time.Date(2026, 12, 7, 20, 0, 0, 0, time.UTC)     // Mon 20:00 UTC
	fri2330 := time.Date(2026, 12, 11, 23, 30, 0, 0, time.UTC) // Fri 23:30 UTC
	sat0530 := time.Date(2026, 12, 12, 5, 30, 0, 0, time.UTC)  // Sat 05:30 UTC (continues Fri overnight!)
	sat10 := time.Date(2026, 12, 12, 10, 0, 0, 0, time.UTC)    // Sat 10:00 UTC (weekend daytime)
	sun0530 := time.Date(2026, 12, 13, 5, 30, 0, 0, time.UTC)  // Sun 05:30 UTC (Sat was NOT in overnight days)

	policy := &pbv1.BandwidthPolicy{
		UploadBps:   100 * 1024,
		DownloadBps: 200 * 1024,
		Schedules: []*pbv1.BandwidthWindow{
			{
				Label:       "work-hours",
				DaysOfWeek:  []uint32{1, 2, 3, 4, 5}, // Mon-Fri
				StartMinute: 9 * 60,
				EndMinute:   17 * 60,
				UseUtc:      true,
				UploadBps:   32 * 1024,
				DownloadBps: 64 * 1024,
			},
			{
				Label:       "weekday-overnight",
				DaysOfWeek:  []uint32{1, 2, 3, 4, 5}, // Starts Mon-Fri 23:00 -> ends next day 06:00
				StartMinute: 23 * 60,
				EndMinute:   6 * 60,
				UseUtc:      true,
				UploadBps:   0, // unlimited overnight
				DownloadBps: 0,
			},
			{
				Label:       "weekend-day",
				DaysOfWeek:  []uint32{0, 6}, // Sun, Sat
				StartMinute: 8 * 60,
				EndMinute:   22 * 60,
				UseUtc:      true,
				UploadBps:   512 * 1024,
				DownloadBps: 1024 * 1024,
			},
		},
	}

	now := mon10
	gov, err := NewBandwidthGovernor(BandwidthGovernorConfig{
		Clock: func() time.Time { return now },
	})
	if err != nil {
		t.Fatalf("NewBandwidthGovernor: %v", err)
	}

	// Keep pointer identity to prove live updates occur without recreating limiters.
	upLim := gov.TorrentUploadLimiter()
	downLim := gov.TorrentDownloadLimiter()

	if _, err := gov.SetPolicy(policy); err != nil {
		t.Fatalf("SetPolicy: %v", err)
	}

	cases := []struct {
		name     string
		ts       time.Time
		wantUp   uint64
		wantDown uint64
		wantLbl  string
	}{
		{"Mon work hours", mon10, 32 * 1024, 64 * 1024, "work-hours"},
		{"Mon evening global fallback", mon20, 100 * 1024, 200 * 1024, "global"},
		{"Fri 23:30 overnight start", fri2330, 0, 0, "weekday-overnight"},
		{"Sat 05:30 overnight wrap from Fri", sat0530, 0, 0, "weekday-overnight"},
		{"Sat 10:00 weekend daytime", sat10, 512 * 1024, 1024 * 1024, "weekend-day"},
		{"Sun 05:30 global fallback (Sat not in overnight)", sun0530, 100 * 1024, 200 * 1024, "global"},
	}

	for _, tc := range cases {
		now = tc.ts
		gov.EvaluateNow()
		gotUp, gotDown, gotLbl := gov.EffectiveLimits()
		if gotUp != tc.wantUp || gotDown != tc.wantDown || gotLbl != tc.wantLbl {
			t.Fatalf("%s: got (%d, %d, %q), want (%d, %d, %q)",
				tc.name, gotUp, gotDown, gotLbl, tc.wantUp, tc.wantDown, tc.wantLbl)
		}
		if gov.TorrentUploadLimiter() != upLim || gov.TorrentDownloadLimiter() != downLim {
			t.Fatalf("%s: limiter pointers changed on schedule transition", tc.name)
		}
		if tc.wantUp == 0 && upLim.Limit() != rate.Inf {
			t.Fatalf("%s: expected rate.Inf for unlimited upload, got %v", tc.name, upLim.Limit())
		}
		if tc.wantUp > 0 && upLim.Limit() != rate.Limit(tc.wantUp) {
			t.Fatalf("%s: upload limiter = %v, want %v", tc.name, upLim.Limit(), rate.Limit(tc.wantUp))
		}
		// Ensure burst never falls below safe torrent chunk minimum.
		if upLim.Burst() < DefaultTorrentUploadBurst {
			t.Fatalf("%s: upload burst %d < %d", tc.name, upLim.Burst(), DefaultTorrentUploadBurst)
		}
	}
}

func TestBandwidthGovernorMeasurableThrottling(t *testing.T) {
	t.Parallel()

	gov, err := NewBandwidthGovernor(BandwidthGovernorConfig{})
	if err != nil {
		t.Fatalf("NewBandwidthGovernor: %v", err)
	}

	// Cap at 128 KiB/s (burst=64 KiB for libp2p limiter), write 160 KiB:
	// first 64 KiB uses burst immediately, remaining 96 KiB must pace ~750ms at 128 KiB/s.
	const capBps uint64 = 128 * 1024
	if _, err := gov.SetPolicy(&pbv1.BandwidthPolicy{
		UploadBps:   capBps,
		DownloadBps: capBps,
	}); err != nil {
		t.Fatalf("SetPolicy: %v", err)
	}

	payload := bytes.Repeat([]byte{0x5A}, 160*1024)

	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()

	var dst bytes.Buffer
	w := gov.WrapWriter(ctx, &dst)
	start := time.Now()
	n, err := w.Write(payload)
	elapsed := time.Since(start)
	if err != nil {
		t.Fatalf("throttled Write: %v", err)
	}
	if n != len(payload) || dst.Len() != len(payload) {
		t.Fatalf("wrote %d/%d bytes, want %d", n, dst.Len(), len(payload))
	}
	if elapsed < 450*time.Millisecond {
		t.Fatalf("throttled write finished too fast (%v); expected >= 450ms at 128 KiB/s", elapsed)
	}

	// Now lift cap dynamically back to 0 (unlimited) and verify reader runs near-instantly.
	if _, err := gov.SetPolicy(&pbv1.BandwidthPolicy{UploadBps: 0, DownloadBps: 0}); err != nil {
		t.Fatalf("SetPolicy(unlimited): %v", err)
	}
	r := gov.WrapReader(ctx, bytes.NewReader(payload))
	startUnlim := time.Now()
	readOut, err := io.ReadAll(r)
	elapsedUnlim := time.Since(startUnlim)
	if err != nil {
		t.Fatalf("unlimited ReadAll: %v", err)
	}
	if len(readOut) != len(payload) {
		t.Fatalf("read %d bytes, want %d", len(readOut), len(payload))
	}
	if elapsedUnlim > 250*time.Millisecond {
		t.Fatalf("unlimited read took unexpectedly long (%v)", elapsedUnlim)
	}
}
