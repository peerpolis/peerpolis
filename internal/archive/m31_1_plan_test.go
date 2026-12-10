package archive

import (
	"archive/zip"
	"bytes"
	"context"
	"net/http"
	"net/http/httptest"
	"strconv"
	"sync/atomic"
	"testing"
	"time"
)

// Core M31.1 P1: a ZIP-only item has no member list, so PlanItem enumerates the
// central directory (bounded, cached) and offers the ranged transport only for a
// strict subset; an unreadable directory falls back to the whole-archive plan.

func m31PlanServer(t *testing.T, data []byte) (*httptest.Server, *int64) {
	t.Helper()
	var hits int64
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		atomic.AddInt64(&hits, 1)
		http.ServeContent(w, r, "bundle.zip", time.Unix(1_700_000_000, 0), bytes.NewReader(data))
	}))
	t.Cleanup(srv.Close)
	return srv, &hits
}

func m31PlanProvider(t *testing.T, baseURL string) *Provider {
	t.Helper()
	return &Provider{
		HTTP:    providerTestHTTPClient(t),
		Config:  func() RuntimeConfig { return RuntimeConfig{HTTPFallback: true} },
		Now:     time.Now,
		baseURL: baseURL,
	}
}

func m31PlanItem(data []byte) Item {
	return Item{
		Identifier: "ziponly", Title: "ZIP only", ItemSize: int64(len(data)),
		Zip:   ZipInfo{Available: true},
		Files: []File{{Name: "bundle.zip", Format: "ZIP", SizeBytes: int64(len(data))}},
	}
}

func TestM31ZipRangeEnumeratesMembersAtPlanTime(t *testing.T) {
	data := m31ZipBytes(t, []string{"a.mp3", "b.mp3", "c.mp3"}, 64<<10, zip.Store)
	srv, hits := m31PlanServer(t, data)
	p := m31PlanProvider(t, srv.URL)

	plan, err := p.PlanItem(context.Background(), m31PlanItem(data), []string{"b.mp3"}, nil, "")
	if err != nil {
		t.Fatalf("PlanItem: %v", err)
	}
	if len(plan.Item.Zip.Members) != 3 {
		t.Fatalf("enumerated members = %d, want 3", len(plan.Item.Zip.Members))
	}
	if plan.Recommended.Kind != TransportHTTPZipRange {
		t.Fatalf("recommended = %q, want %q (options %+v)", plan.Recommended.Kind, TransportHTTPZipRange, plan.Options)
	}
	hasZip := false
	for _, opt := range plan.Options {
		if opt.Kind == TransportHTTPZip {
			hasZip = true
		}
	}
	if !hasZip {
		t.Fatal("whole-ZIP option must remain available as the fallback")
	}
	if got := atomic.LoadInt64(hits); got == 0 {
		t.Fatal("no directory request reached the server")
	}

	// A second planning call for another member must be served from the cache.
	before := atomic.LoadInt64(hits)
	if _, err := p.PlanItem(context.Background(), m31PlanItem(data), []string{"c.mp3"}, nil, ""); err != nil {
		t.Fatalf("second PlanItem: %v", err)
	}
	if after := atomic.LoadInt64(hits); after != before {
		t.Fatalf("directory probe repeated: %d -> %d requests", before, after)
	}
}

func TestM31ZipRangePlanWholeSelectionStaysOnFullZip(t *testing.T) {
	data := m31ZipBytes(t, []string{"a.mp3", "b.mp3"}, 64<<10, zip.Store)
	srv, _ := m31PlanServer(t, data)
	p := m31PlanProvider(t, srv.URL)

	plan, err := p.PlanItem(context.Background(), m31PlanItem(data), nil, nil, "")
	if err != nil {
		t.Fatalf("PlanItem: %v", err)
	}
	if plan.Recommended.Kind != TransportHTTPZip {
		t.Fatalf("whole selection recommended %q, want %q", plan.Recommended.Kind, TransportHTTPZip)
	}
}

func TestM31ZipRangePlanFallsBackToFullZipWhenRangeUnsupported(t *testing.T) {
	data := m31ZipBytes(t, []string{"a.mp3", "b.mp3"}, 64<<10, zip.Store)
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		// No Accept-Ranges, full-body 200: the provider must not use the ranged path.
		w.Header().Set("Content-Length", strconv.Itoa(len(data)))
		_, _ = w.Write(data)
	}))
	t.Cleanup(srv.Close)
	p := m31PlanProvider(t, srv.URL)

	plan, err := p.PlanItem(context.Background(), m31PlanItem(data), []string{"a.mp3"}, nil, "")
	if err != nil {
		t.Fatalf("PlanItem: %v", err)
	}
	if plan.Recommended.Kind != TransportHTTPZip {
		t.Fatalf("recommended %q, want %q", plan.Recommended.Kind, TransportHTTPZip)
	}
	for _, opt := range plan.Options {
		if opt.Kind == TransportHTTPZipRange {
			t.Fatal("ranged option offered for a server without Range")
		}
	}
	if len(plan.Item.Zip.Members) != 0 {
		t.Fatal("members must stay empty when the directory cannot be read")
	}
}
