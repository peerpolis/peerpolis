package data

import (
	"fmt"
	"strings"
	"testing"
)

func TestM13NormalizeExtraTrackers(t *testing.T) {
	t.Parallel()

	t.Run("empty and nil", func(t *testing.T) {
		t.Parallel()
		for _, in := range [][]string{nil, {}} {
			got, err := NormalizeExtraTrackers(in)
			if err != nil || len(got) != 0 {
				t.Fatalf("NormalizeExtraTrackers(%v) = %v, %v; want empty", in, got, err)
			}
		}
	})

	t.Run("valid schemes trim and dedupe", func(t *testing.T) {
		t.Parallel()
		got, err := NormalizeExtraTrackers([]string{
			"  http://127.0.0.1:8080/announce  ",
			"https://tracker.invalid/announce/PASSKEY",
			"udp://tracker.invalid:6969/announce",
			"https://tracker.invalid/announce/PASSKEY",
			" ",
		})
		if err == nil {
			t.Fatal("expected empty entry to be rejected")
		}
		_ = got

		got, err = NormalizeExtraTrackers([]string{
			"  http://127.0.0.1:8080/announce  ",
			"https://tracker.invalid/announce/PASSKEY",
			"udp://tracker.invalid:6969/announce",
			"https://tracker.invalid/announce/PASSKEY",
		})
		if err != nil {
			t.Fatalf("NormalizeExtraTrackers: %v", err)
		}
		want := []string{
			"http://127.0.0.1:8080/announce",
			"https://tracker.invalid/announce/PASSKEY",
			"udp://tracker.invalid:6969/announce",
		}
		if fmt.Sprint(got) != fmt.Sprint(want) {
			t.Fatalf("got %v, want %v", got, want)
		}
	})

	t.Run("reject unsafe or unsupported entries without leaking", func(t *testing.T) {
		t.Parallel()
		cases := []struct {
			name string
			in   string
			want string
		}{
			{name: "userinfo", in: "https://user:SUPERSECRET@tracker.invalid/announce", want: "userinfo"},
			{name: "websocket", in: "wss://tracker.invalid/announce", want: "unsupported scheme"},
			{name: "ftp", in: "ftp://tracker.invalid/announce", want: "unsupported scheme"},
			{name: "missing host", in: "https:///announce", want: "malformed"},
			{name: "relative", in: "tracker.invalid/announce", want: "malformed"},
			{name: "control chars", in: "https://tracker.invalid/announce\nX", want: "invalid characters"},
		}
		for _, tc := range cases {
			tc := tc
			t.Run(tc.name, func(t *testing.T) {
				t.Parallel()
				_, err := NormalizeExtraTrackers([]string{tc.in})
				if err == nil || !strings.Contains(err.Error(), tc.want) {
					t.Fatalf("error = %v, want substring %q", err, tc.want)
				}
				for _, secret := range []string{"SUPERSECRET", "tracker.invalid", "/announce"} {
					if strings.Contains(err.Error(), secret) {
						t.Fatalf("error leaked %q: %v", secret, err)
					}
				}
			})
		}
	})

	t.Run("cap after dedupe", func(t *testing.T) {
		t.Parallel()
		entries := make([]string, 0, maxExtraTrackers+1)
		for i := 0; i <= maxExtraTrackers; i++ {
			entries = append(entries, fmt.Sprintf("https://tracker.invalid/%d/announce", i))
		}
		if _, err := NormalizeExtraTrackers(entries); err == nil {
			t.Fatal("expected max size rejection")
		}

		withDuplicates := append([]string(nil), entries...)
		withDuplicates = append(withDuplicates, entries...)
		if _, err := NormalizeExtraTrackers(withDuplicates); err == nil {
			t.Fatal("expected max size rejection after dedupe")
		}

		within := entries[:maxExtraTrackers]
		if got, err := NormalizeExtraTrackers(within); err != nil || len(got) != maxExtraTrackers {
			t.Fatalf("within cap: len=%d err=%v", len(got), err)
		}
	})
}

func TestM13TrackerRedactionAndResponseFilter(t *testing.T) {
	t.Parallel()

	if got := redactTrackerURL("https://user:SUPERSECRET@private.invalid/announce/PASSKEY?token=SECRET"); got != "<tracker:https>" {
		t.Fatalf("redactTrackerURL = %q", got)
	}
	if got := redactTrackerURL("not a url"); got != "<tracker>" {
		t.Fatalf("redactTrackerURL(invalid) = %q", got)
	}

	got := filterResponseTrackers([][]string{
		{"https://user:pass@private.invalid/announce/PASSKEY", "https://tracker.invalid/announce/PASSKEY"},
		{"https://tracker.invalid/announce/PASSKEY", "udp://tracker.invalid:6969/announce"},
	})
	want := []string{"https://tracker.invalid/announce/PASSKEY", "udp://tracker.invalid:6969/announce"}
	if fmt.Sprint(got) != fmt.Sprint(want) {
		t.Fatalf("filterResponseTrackers = %v, want %v", got, want)
	}

	h, s, u := trackerSchemeCounts([]string{
		"http://a.invalid/announce",
		"https://b.invalid/announce",
		"udp://c.invalid:1/announce",
		"bad",
	})
	if h != 1 || s != 1 || u != 1 {
		t.Fatalf("scheme counts = %d/%d/%d", h, s, u)
	}
}
