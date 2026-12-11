package api

import (
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/peerpolis/peerpolis/internal/library"
	pbv1 "github.com/peerpolis/peerpolis/pkg/protocol/v1"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

func m35TrackObjectID(t *testing.T, h *m35Harness, index int) string {
	t.Helper()
	if index < 0 || index >= len(h.library.tracks) {
		t.Fatalf("track index %d out of range", index)
	}
	return library.TrackObjectIDFromItem(h.library.tracks[index].ItemID)
}

func m35AlbumObjectID(albumArtist, album string) string {
	return library.AlbumObjectID(albumArtist, album)
}

func TestM35APISurface(t *testing.T) {
	h := newM35Harness(t, nil)

	// Status.
	statusBody := h.json(t, http.MethodGet, "/api/v1/status", h.secret, nil)
	if statusBody["version"] != "0.54.0" {
		t.Fatalf("status version = %v", statusBody["version"])
	}
	remote, ok := statusBody["remote"].(map[string]any)
	if !ok || remote["bind"] == "" {
		t.Fatalf("status.remote missing: %v", statusBody["remote"])
	}
	transfers, ok := statusBody["transfers"].(map[string]any)
	if !ok || transfers["total"].(float64) != 3 {
		t.Fatalf("status.transfers = %v", statusBody["transfers"])
	}

	// Artists and albums.
	artists := h.json(t, http.MethodGet, "/api/v1/library/artists", h.secret, nil)
	if artists["total"].(float64) != 2 {
		t.Fatalf("artists total = %v", artists["total"])
	}
	albums := h.json(t, http.MethodGet, "/api/v1/library/albums", h.secret, nil)
	if albums["total"].(float64) != 2 {
		t.Fatalf("albums total = %v", albums["total"])
	}
	artistAlbums := h.json(t, http.MethodGet,
		"/api/v1/library/albums?artist_id="+library.ArtistObjectID("Artist"), h.secret, nil)
	if artistAlbums["total"].(float64) != 1 {
		t.Fatalf("artist albums total = %v", artistAlbums["total"])
	}

	albumID := m35AlbumObjectID("Artist", "Album")
	album := h.json(t, http.MethodGet, "/api/v1/library/albums/"+albumID, h.secret, nil)
	if album["album"] != "Album" {
		t.Fatalf("album payload = %v", album)
	}
	tracks, ok := album["tracks"].([]any)
	if !ok || len(tracks) != 2 {
		t.Fatalf("album tracks = %v", album["tracks"])
	}

	trackID := m35TrackObjectID(t, h, 0)
	track := h.json(t, http.MethodGet, "/api/v1/library/tracks/"+trackID, h.secret, nil)
	if track["title"] != "One" || track["ticket_path"] != "/api/v1/library/tracks/"+trackID+"/ticket" {
		t.Fatalf("track payload = %v", track)
	}
	if _, exists := track["rel_path"]; exists {
		t.Fatalf("track payload leaked rel_path")
	}

	// Transfers and filters.
	all := h.json(t, http.MethodGet, "/api/v1/transfers", h.secret, nil)
	if all["total"].(float64) != 3 {
		t.Fatalf("transfers total = %v", all["total"])
	}
	seeding := h.json(t, http.MethodGet, "/api/v1/transfers?state=seeding", h.secret, nil)
	if seeding["total"].(float64) != 1 {
		t.Fatalf("seeding filter total = %v", seeding["total"])
	}
	external := h.json(t, http.MethodGet, "/api/v1/transfers?kind=external_torrent", h.secret, nil)
	if external["total"].(float64) != 1 {
		t.Fatalf("kind filter total = %v", external["total"])
	}
	one := h.json(t, http.MethodGet, "/api/v1/transfers/tr_one", h.secret, nil)
	if one["id"] != "tr_one" || one["file_name"] != "01 - One.flac" {
		t.Fatalf("transfer payload = %v", one)
	}
	if strings.Contains(strings.ToLower(string(mustJSON(t, one))), "/data/library") {
		t.Fatalf("transfer payload leaked a filesystem path")
	}
	if resp, _ := h.request(t, http.MethodGet, "/api/v1/transfers/tr_missing", h.secret, nil, nil); resp.StatusCode != http.StatusNotFound {
		t.Fatalf("unknown transfer status = %d, want 404", resp.StatusCode)
	}

	// Close is idempotent.
	resp, body := h.request(t, http.MethodPost, "/api/v1/transfers/tr_one/close", h.secret,
		[]byte(`{"drop_cache":false}`), nil)
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("close = %d (%s)", resp.StatusCode, body)
	}
	var closed map[string]any
	if err := json.Unmarshal(body, &closed); err != nil {
		t.Fatalf("decode close: %v", err)
	}
	if closed["already_closed"] != false {
		t.Fatalf("first close already_closed = %v", closed["already_closed"])
	}
	_, body = h.request(t, http.MethodPost, "/api/v1/transfers/tr_one/close", h.secret, nil, nil)
	if err := json.Unmarshal(body, &closed); err != nil {
		t.Fatalf("decode second close: %v", err)
	}
	if closed["already_closed"] != true {
		t.Fatalf("second close already_closed = %v", closed["already_closed"])
	}

	// Contract-owned lifecycle maps to 409.
	h.daemon.closeErr = status.Error(codes.FailedPrecondition, "transfer: lifecycle is owned by the contract engine")
	if resp, _ := h.request(t, http.MethodPost, "/api/v1/transfers/tr_one/close", h.secret, nil, nil); resp.StatusCode != http.StatusConflict {
		t.Fatalf("contract close status = %d, want 409", resp.StatusCode)
	}
	h.daemon.closeErr = nil

	// Real transfer ids carry colons (`external:<hash>:<index>`,
	// `group:<group_id>:<hash>`); they must round-trip through the path.
	colonID := "external:" + strings.Repeat("d", 40) + ":0"
	h.daemon.mu.Lock()
	h.daemon.transfers = append(h.daemon.transfers, &pbv1.TransferStatus{
		TransferId: colonID,
		SourceKind: pbv1.TransferSourceKind_TRANSFER_SOURCE_KIND_EXTERNAL_TORRENT,
		State:      pbv1.TransferState_TRANSFER_STATE_DOWNLOADING,
	})
	h.daemon.mu.Unlock()
	colon := h.json(t, http.MethodGet, "/api/v1/transfers/"+colonID, h.secret, nil)
	if colon["id"] != colonID {
		t.Fatalf("colon transfer id payload = %v", colon)
	}
	if resp, _ := h.request(t, http.MethodPost, "/api/v1/transfers/"+colonID+"/close", h.secret, nil, nil); resp.StatusCode != http.StatusOK {
		t.Fatalf("colon transfer close status = %d, want 200", resp.StatusCode)
	}
}

func TestM35PaginationAndETags(t *testing.T) {
	h := newM35Harness(t, nil)

	page := h.json(t, http.MethodGet, "/api/v1/library/albums?limit=1&offset=1", h.secret, nil)
	if page["total"].(float64) != 2 || len(page["items"].([]any)) != 1 || page["limit"].(float64) != 1 || page["offset"].(float64) != 1 {
		t.Fatalf("pagination payload = %v", page)
	}
	if resp, _ := h.request(t, http.MethodGet, "/api/v1/library/albums?limit=0", h.secret, nil, nil); resp.StatusCode != http.StatusBadRequest {
		t.Fatalf("limit=0 status = %d, want 400", resp.StatusCode)
	}
	if resp, _ := h.request(t, http.MethodGet, "/api/v1/library/albums?limit=201", h.secret, nil, nil); resp.StatusCode != http.StatusBadRequest {
		t.Fatalf("limit=201 status = %d, want 400", resp.StatusCode)
	}
	if resp, _ := h.request(t, http.MethodGet, "/api/v1/library/albums?offset=10001", h.secret, nil, nil); resp.StatusCode != http.StatusBadRequest {
		t.Fatalf("offset>max status = %d, want 400", resp.StatusCode)
	}

	resp, _ := h.request(t, http.MethodGet, "/api/v1/library/albums", h.secret, nil, nil)
	etag := resp.Header.Get("ETag")
	if etag == "" {
		t.Fatalf("albums response has no ETag")
	}
	resp, _ = h.request(t, http.MethodGet, "/api/v1/library/albums", h.secret, nil, map[string]string{"If-None-Match": etag})
	if resp.StatusCode != http.StatusNotModified {
		t.Fatalf("conditional GET status = %d, want 304", resp.StatusCode)
	}
	other, _ := h.request(t, http.MethodGet, "/api/v1/library/albums?q=Other", h.secret, nil, nil)
	if other.Header.Get("ETag") == etag {
		t.Fatalf("q must change the ETag")
	}
}

func TestM35NoFilesystemEndpoints(t *testing.T) {
	h := newM35Harness(t, nil)
	trackID := m35TrackObjectID(t, h, 0)

	// Library payloads never contain the root, a relative path or an absolute path.
	_, body := h.request(t, http.MethodGet, "/api/v1/library/tracks/"+trackID, h.secret, nil, nil)
	for _, forbidden := range []string{h.library.root, "RelPath", "rel_path", "Artist/Album/01", "/data/"} {
		if strings.Contains(string(body), forbidden) {
			t.Fatalf("library payload leaked %q: %s", forbidden, body)
		}
	}

	// No admin, settings, token or filesystem routes exist.
	for _, path := range []string{
		"/api/v1/settings", "/api/v1/tokens", "/api/v1/fs", "/api/v1/library/rescan",
		"/api/v1/library/import", "/api/v1/transfers/tr_one/retry", "/api/v1/queue",
		"/api/v1/library/tracks/" + trackID + "/close",
	} {
		if resp, _ := h.request(t, http.MethodGet, path, h.secret, nil, nil); resp.StatusCode != http.StatusNotFound {
			t.Fatalf("%s status = %d, want 404", path, resp.StatusCode)
		}
	}

	// Traversal-style paths never resolve, on any route.
	for _, path := range []string{
		"/api/v1/library/tracks/../../etc/passwd",
		"/api/v1/library/albums/../../etc/passwd",
		"/api/v1/library/tracks/%2e%2e%2f%2e%2e%2fetc%2fpasswd",
		"/s/../../etc/passwd",
		"/assets/../../etc/passwd",
	} {
		req := h.direct(http.MethodGet, path, h.srv.Addr(), "127.0.0.1:5555", h.secret, nil)
		rec := httptest.NewRecorder()
		h.srv.ServeHTTP(rec, req)
		if rec.Code != http.StatusNotFound {
			t.Fatalf("%q status = %d, want 404", path, rec.Code)
		}
	}

	// A daemon with no library reports 503 on library routes only.
	noLibrary := newM35Harness(t, func(o *RemoteServerOptions) { o.Library = nil })
	if resp, _ := noLibrary.request(t, http.MethodGet, "/api/v1/library/artists", noLibrary.secret, nil, nil); resp.StatusCode != http.StatusServiceUnavailable {
		t.Fatalf("nil library artists status = %d, want 503", resp.StatusCode)
	}
	statusBody := noLibrary.json(t, http.MethodGet, "/api/v1/status", noLibrary.secret, nil)
	libStatus, _ := statusBody["library"].(map[string]any)
	if libStatus["available"] != false {
		t.Fatalf("status.library.available = %v, want false", libStatus["available"])
	}
}

func mustJSON(t *testing.T, value any) []byte {
	t.Helper()
	data, err := json.Marshal(value)
	if err != nil {
		t.Fatalf("marshal: %v", err)
	}
	return data
}
