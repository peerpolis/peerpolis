package api

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"
	"io"
	"net/http"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/peerpolis/peerpolis/internal/data"
)

type mockReadSeekCloser struct {
	*bytes.Reader
	closed *atomic.Bool
}

func (m *mockReadSeekCloser) Close() error {
	if m.closed != nil {
		m.closed.Store(true)
	}
	return nil
}

type mockStreamOpener struct {
	payload      []byte
	validGroupID string
	validRoot    []byte
	closedCount  atomic.Int32
	blockUntil   <-chan struct{}
	canceledCh   chan struct{}
}

func (m *mockStreamOpener) OpenStream(ctx context.Context, groupID string, piecesRoot []byte) (io.ReadSeekCloser, data.FileMeta, error) {
	if m.blockUntil != nil {
		select {
		case <-ctx.Done():
			if m.canceledCh != nil {
				select {
				case m.canceledCh <- struct{}{}:
				default:
				}
			}
			return nil, data.FileMeta{}, ctx.Err()
		case <-m.blockUntil:
		}
	}
	if groupID != m.validGroupID {
		return nil, data.FileMeta{}, data.ErrUnauthorizedGroup
	}
	if !bytes.Equal(piecesRoot, m.validRoot) {
		return nil, data.FileMeta{}, data.ErrStreamNotFound
	}
	closed := &atomic.Bool{}
	m.closedCount.Add(1)
	return &mockReadSeekCloser{
		Reader: bytes.NewReader(m.payload),
		closed: closed,
	}, data.FileMeta{
		GroupID:    groupID,
		PiecesRoot: piecesRoot,
		FileName:   "kind-of-blue.flac",
		SizeBytes:  int64(len(m.payload)),
		MimeType:   "audio/flac",
		ModTime:    time.Date(2026, 11, 28, 12, 0, 0, 0, time.UTC),
	}, nil
}

func TestHTTPStreamServer_RangeHeadersErrorsAndCORS(t *testing.T) {
	// Reject non-loopback addresses by default.
	if _, err := NewHTTPStreamServer(&mockStreamOpener{}, HTTPStreamConfig{ListenAddr: "0.0.0.0:17420"}); err == nil {
		t.Fatalf("expected non-loopback listen addr 0.0.0.0:17420 to be rejected")
	}

	payload := make([]byte, 256*1024)
	for i := range payload {
		payload[i] = byte((i*31 + 7) & 0xFF)
	}
	root := sha256.Sum256(payload)
	rootHex := hex.EncodeToString(root[:])

	opener := &mockStreamOpener{
		payload:      payload,
		validGroupID: "grp-jazz",
		validRoot:    root[:],
	}

	srv, err := NewHTTPStreamServer(opener, HTTPStreamConfig{
		ListenAddr: "127.0.0.1:0",
	})
	if err != nil {
		t.Fatalf("NewHTTPStreamServer: %v", err)
	}

	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan struct{})
	go func() {
		defer close(done)
		_ = srv.Serve(ctx)
	}()
	defer func() {
		cancel()
		<-done
	}()

	url := BuildStreamURL(srv.BaseURL(), "grp-jazz", rootHex)
	client := &http.Client{Timeout: 5 * time.Second}

	// 1. HEAD request.
	req, _ := http.NewRequest(http.MethodHead, url, nil)
	req.Header.Set("Origin", "http://localhost:5173")
	resp, err := client.Do(req)
	if err != nil {
		t.Fatalf("HEAD: %v", err)
	}
	_ = resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("HEAD status=%d, want 200", resp.StatusCode)
	}
	if resp.Header.Get("Content-Type") != "audio/flac" {
		t.Fatalf("Content-Type=%q, want audio/flac", resp.Header.Get("Content-Type"))
	}
	if resp.Header.Get("Accept-Ranges") != "bytes" {
		t.Fatalf("Accept-Ranges=%q, want bytes", resp.Header.Get("Accept-Ranges"))
	}
	if resp.Header.Get("Access-Control-Allow-Origin") != "http://localhost:5173" {
		t.Fatalf("CORS header=%q, want http://localhost:5173", resp.Header.Get("Access-Control-Allow-Origin"))
	}
	if resp.ContentLength != int64(len(payload)) {
		t.Fatalf("HEAD ContentLength=%d, want %d", resp.ContentLength, len(payload))
	}

	// 2. Full GET (200 OK) with rejected non-loopback CORS origin.
	reqFull, _ := http.NewRequest(http.MethodGet, url, nil)
	reqFull.Header.Set("Origin", "https://evil.example")
	respFull, err := client.Do(reqFull)
	if err != nil {
		t.Fatalf("GET full: %v", err)
	}
	fullBody, _ := io.ReadAll(respFull.Body)
	_ = respFull.Body.Close()
	if respFull.StatusCode != http.StatusOK || !bytes.Equal(fullBody, payload) {
		t.Fatalf("GET full failed: status=%d len=%d", respFull.StatusCode, len(fullBody))
	}
	if respFull.Header.Get("Access-Control-Allow-Origin") != "" {
		t.Fatalf("unexpected CORS header for untrusted origin: %q", respFull.Header.Get("Access-Control-Allow-Origin"))
	}

	// 3. Partial Content 206: head, middle, and tail ranges.
	ranges := [][2]int{
		{0, 16383},
		{100000, 132767},
		{len(payload) - 8192, len(payload) - 1},
	}
	for _, rg := range ranges {
		reqR, _ := http.NewRequest(http.MethodGet, url, nil)
		reqR.Header.Set("Range", fmt.Sprintf("bytes=%d-%d", rg[0], rg[1]))
		respR, err := client.Do(reqR)
		if err != nil {
			t.Fatalf("GET range %v: %v", rg, err)
		}
		bodyR, _ := io.ReadAll(respR.Body)
		_ = respR.Body.Close()
		if respR.StatusCode != http.StatusPartialContent {
			t.Fatalf("range %v status=%d, want 206", rg, respR.StatusCode)
		}
		if !bytes.Equal(bodyR, payload[rg[0]:rg[1]+1]) {
			t.Fatalf("range %v bytes mismatch", rg)
		}
	}

	// 4. 416 Range Not Satisfiable.
	reqOOB, _ := http.NewRequest(http.MethodGet, url, nil)
	reqOOB.Header.Set("Range", fmt.Sprintf("bytes=%d-%d", len(payload)+100, len(payload)+200))
	respOOB, err := client.Do(reqOOB)
	if err != nil {
		t.Fatalf("GET 416: %v", err)
	}
	_ = respOOB.Body.Close()
	if respOOB.StatusCode != http.StatusRequestedRangeNotSatisfiable {
		t.Fatalf("OOB range status=%d, want 416", respOOB.StatusCode)
	}

	// 5. Error status mappings: 400 invalid hex, 403 unauthorized group, 404 unknown pieces_root, 405 POST.
	checkStatus := func(method, target string, want int) {
		t.Helper()
		r, _ := http.NewRequest(method, target, nil)
		res, err := client.Do(r)
		if err != nil {
			t.Fatalf("%s %s: %v", method, target, err)
		}
		_ = res.Body.Close()
		if res.StatusCode != want {
			t.Fatalf("%s %s: status=%d, want %d", method, target, res.StatusCode, want)
		}
	}
	checkStatus(http.MethodGet, srv.BaseURL()+"/stream/grp-jazz/not-hex", http.StatusBadRequest)
	checkStatus(http.MethodGet, srv.BaseURL()+"/stream/grp-jazz/a/b", http.StatusBadRequest)
	checkStatus(http.MethodGet, BuildStreamURL(srv.BaseURL(), "grp-other", rootHex), http.StatusForbidden)
	otherRoot := sha256.Sum256([]byte("other"))
	checkStatus(http.MethodGet, BuildStreamURL(srv.BaseURL(), "grp-jazz", hex.EncodeToString(otherRoot[:])), http.StatusNotFound)
	checkStatus(http.MethodPost, url, http.StatusMethodNotAllowed)

	// 6. Client disconnect cancels OpenStream context promptly.
	blockCh := make(chan struct{})
	canceledCh := make(chan struct{}, 1)
	opener.blockUntil = blockCh
	opener.canceledCh = canceledCh
	reqCtx, reqCancel := context.WithTimeout(context.Background(), 80*time.Millisecond)
	defer reqCancel()
	reqCancelable, _ := http.NewRequestWithContext(reqCtx, http.MethodGet, url, nil)
	_, err = client.Do(reqCancelable)
	if err == nil || (!errors.Is(err, context.DeadlineExceeded) && !strings.Contains(err.Error(), "deadline")) {
		t.Fatalf("expected context deadline cancellation on blocked stream, got %v", err)
	}
	select {
	case <-canceledCh:
	case <-time.After(2 * time.Second):
		close(blockCh)
		t.Fatal("expected server OpenStream context to cancel after client disconnect")
	}
	close(blockCh)
}

type mockExternalStreamOpener struct {
	mockStreamOpener
	extPayloads map[string][]byte // key: hash + ":" + index
}

func (m *mockExternalStreamOpener) OpenExternalStreamReader(_ context.Context, infoHashHex string, fileIndex int) (io.ReadSeekCloser, data.FileMeta, error) {
	if fileIndex < 0 {
		return nil, data.FileMeta{}, data.ErrInvalidFileIndex
	}
	key := fmt.Sprintf("%s:%d", strings.ToLower(infoHashHex), fileIndex)
	payload, ok := m.extPayloads[key]
	if !ok {
		return nil, data.FileMeta{}, data.ErrExternalStreamNotFound
	}
	return &mockReadSeekCloser{
		Reader: bytes.NewReader(payload),
	}, data.FileMeta{
		RelativePath: "02-solo.flac",
		FileName:     "02-solo.flac",
		SizeBytes:    int64(len(payload)),
		MimeType:     "audio/flac",
		ModTime:      time.Date(2026, 11, 30, 12, 0, 0, 0, time.UTC),
	}, nil
}

func TestHTTPStreamServer_ExternalRouteRangeAndValidation(t *testing.T) {
	payload := make([]byte, 128*1024)
	for i := range payload {
		payload[i] = byte((i*17 + 3) & 0xFF)
	}
	v1Hash := strings.Repeat("a1", 20) // 40-char v1 hex
	v2Hash := strings.Repeat("b2", 32) // 64-char v2 hex

	opener := &mockExternalStreamOpener{
		extPayloads: map[string][]byte{
			v1Hash + ":1": payload,
			v2Hash + ":0": payload,
		},
	}

	srv, err := NewHTTPStreamServer(opener, HTTPStreamConfig{
		ListenAddr: "127.0.0.1:0",
	})
	if err != nil {
		t.Fatalf("NewHTTPStreamServer: %v", err)
	}
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan struct{})
	go func() {
		defer close(done)
		_ = srv.Serve(ctx)
	}()
	defer func() {
		cancel()
		<-done
	}()

	client := &http.Client{Timeout: 5 * time.Second}

	for _, tc := range []struct {
		hash  string
		index int
	}{
		{hash: v1Hash, index: 1},
		{hash: v2Hash, index: 0},
	} {
		u := BuildExternalStreamURL(srv.BaseURL(), tc.hash, tc.index)

		// HEAD
		reqHead, _ := http.NewRequest(http.MethodHead, u, nil)
		reqHead.Header.Set("Origin", "http://localhost:5173")
		respHead, err := client.Do(reqHead)
		if err != nil {
			t.Fatalf("HEAD %s: %v", u, err)
		}
		_ = respHead.Body.Close()
		if respHead.StatusCode != http.StatusOK || respHead.Header.Get("Content-Type") != "audio/flac" ||
			respHead.Header.Get("Accept-Ranges") != "bytes" || respHead.ContentLength != int64(len(payload)) ||
			respHead.Header.Get("Access-Control-Allow-Origin") != "http://localhost:5173" {
			t.Fatalf("HEAD %s unexpected response: status=%d ct=%q cl=%d cors=%q",
				u, respHead.StatusCode, respHead.Header.Get("Content-Type"), respHead.ContentLength, respHead.Header.Get("Access-Control-Allow-Origin"))
		}

		// Full GET (200 OK)
		respFull, err := client.Get(u)
		if err != nil {
			t.Fatalf("GET %s: %v", u, err)
		}
		body, _ := io.ReadAll(respFull.Body)
		_ = respFull.Body.Close()
		if respFull.StatusCode != http.StatusOK || !bytes.Equal(body, payload) {
			t.Fatalf("GET %s failed: status=%d len=%d", u, respFull.StatusCode, len(body))
		}

		// 206 Partial Content (head, middle, tail)
		for _, rg := range [][2]int{{0, 4095}, {32768, 49151}, {len(payload) - 4096, len(payload) - 1}} {
			reqR, _ := http.NewRequest(http.MethodGet, u, nil)
			reqR.Header.Set("Range", fmt.Sprintf("bytes=%d-%d", rg[0], rg[1]))
			respR, err := client.Do(reqR)
			if err != nil {
				t.Fatalf("GET range %v: %v", rg, err)
			}
			got, _ := io.ReadAll(respR.Body)
			_ = respR.Body.Close()
			if respR.StatusCode != http.StatusPartialContent || !bytes.Equal(got, payload[rg[0]:rg[1]+1]) {
				t.Fatalf("range %v failed: status=%d len=%d", rg, respR.StatusCode, len(got))
			}
		}

		// 416 Range Not Satisfiable
		reqOOB, _ := http.NewRequest(http.MethodGet, u, nil)
		reqOOB.Header.Set("Range", fmt.Sprintf("bytes=%d-%d", len(payload)+10, len(payload)+20))
		respOOB, err := client.Do(reqOOB)
		if err != nil {
			t.Fatalf("GET 416: %v", err)
		}
		_ = respOOB.Body.Close()
		if respOOB.StatusCode != http.StatusRequestedRangeNotSatisfiable {
			t.Fatalf("expected 416, got %d", respOOB.StatusCode)
		}
	}

	// Error status mappings.
	checkStatus := func(method, target string, want int) {
		t.Helper()
		req, _ := http.NewRequest(method, target, nil)
		resp, err := client.Do(req)
		if err != nil {
			t.Fatalf("%s %s: %v", method, target, err)
		}
		_ = resp.Body.Close()
		if resp.StatusCode != want {
			t.Fatalf("%s %s: status=%d, want %d", method, target, resp.StatusCode, want)
		}
	}
	checkStatus(http.MethodGet, srv.BaseURL()+"/stream/external/short/0", http.StatusBadRequest)
	checkStatus(http.MethodGet, srv.BaseURL()+"/stream/external/"+strings.Repeat("zz", 20)+"/0", http.StatusBadRequest)
	checkStatus(http.MethodGet, srv.BaseURL()+"/stream/external/"+v1Hash+"/-1", http.StatusBadRequest)
	checkStatus(http.MethodGet, srv.BaseURL()+"/stream/external/"+v1Hash+"/+0", http.StatusBadRequest)
	checkStatus(http.MethodGet, srv.BaseURL()+"/stream/external/"+v1Hash+"/abc", http.StatusBadRequest)
	checkStatus(http.MethodGet, srv.BaseURL()+"/stream/external/"+v1Hash+"/0/extra", http.StatusBadRequest)
	checkStatus(http.MethodGet, srv.BaseURL()+"/stream/external/"+v1Hash, http.StatusBadRequest)
	checkStatus(http.MethodGet, srv.BaseURL()+"/stream/external/"+strings.Repeat("ff", 20)+"/0", http.StatusNotFound)
	checkStatus(http.MethodPost, BuildExternalStreamURL(srv.BaseURL(), v1Hash, 1), http.StatusMethodNotAllowed)
}
