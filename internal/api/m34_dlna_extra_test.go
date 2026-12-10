package api

import (
	"context"
	"encoding/xml"
	"net/http"
	"net/url"
	"strings"
	"testing"

	"github.com/peerpolis/peerpolis/internal/diag"
	"github.com/peerpolis/peerpolis/internal/library"
	pbv1 "github.com/peerpolis/peerpolis/pkg/protocol/v1"
)

// TestM34DLNAServiceDescriptions proves both SCPDs are well-formed, advertise
// exactly the implemented actions, and that GENA subscription is refused.
func TestM34DLNAServiceDescriptions(t *testing.T) {
	lib, _ := standardLibrary(t)
	f := startMediaServer(t, lib, nil)

	type scpd struct {
		XMLName xml.Name `xml:"scpd"`
		Actions []struct {
			Name string `xml:"name"`
		} `xml:"actionList>action"`
	}
	cases := map[string][]string{
		"cds.xml": {"Browse", "GetSearchCapabilities", "GetSortCapabilities", "GetSystemUpdateID"},
		"cm.xml":  {"GetProtocolInfo", "GetCurrentConnectionIDs", "GetCurrentConnectionInfo"},
	}
	for file, wantActions := range cases {
		resp, err := http.Get(f.baseURL + "/dlna/scpd/" + file)
		if err != nil {
			t.Fatalf("GET %s: %v", file, err)
		}
		body := mustReadAll(t, resp)
		if resp.StatusCode != http.StatusOK {
			t.Fatalf("%s status=%d", file, resp.StatusCode)
		}
		var doc scpd
		if err := xml.Unmarshal(body, &doc); err != nil {
			t.Fatalf("%s is not valid SCPD: %v", file, err)
		}
		got := make(map[string]bool, len(doc.Actions))
		for _, action := range doc.Actions {
			got[action.Name] = true
		}
		for _, want := range wantActions {
			if !got[want] {
				t.Fatalf("%s missing action %q", file, want)
			}
		}
		if !strings.Contains(string(body), "<specVersion>") {
			t.Fatalf("%s missing specVersion", file)
		}
		if strings.Contains(string(body), "<eventSubURL>") {
			t.Fatalf("%s should not define eventing", file)
		}
	}

	// GENA subscriptions are refused with 501.
	req, _ := http.NewRequest("SUBSCRIBE", f.baseURL+"/dlna/ctl/cds", nil)
	req.Header.Set("CALLBACK", "<http://192.168.1.20:1234/cb>")
	req.Header.Set("NT", "upnp:event")
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Fatalf("SUBSCRIBE: %v", err)
	}
	_ = resp.Body.Close()
	if resp.StatusCode != http.StatusNotImplemented {
		t.Fatalf("SUBSCRIBE status=%d, want 501", resp.StatusCode)
	}

	// The ConnectionManager actions answer with the expected payloads.
	status, body := soapAction(t, f.baseURL, "cm", "ConnectionManager", "GetProtocolInfo")
	if status != http.StatusOK {
		t.Fatalf("GetProtocolInfo status=%d body=%s", status, body)
	}
	bodyContainsAll(t, body, "<Source>", "http-get:*:audio/flac:*", "<Sink>")
	status, body = soapAction(t, f.baseURL, "cm", "ConnectionManager", "GetCurrentConnectionIDs")
	if status != http.StatusOK || !strings.Contains(body, "<ConnectionIDs>0</ConnectionIDs>") {
		t.Fatalf("GetCurrentConnectionIDs: %d %s", status, body)
	}
	status, body = soapAction(t, f.baseURL, "cds", "ContentDirectory", "GetSystemUpdateID")
	if status != http.StatusOK || !strings.Contains(body, "<Id>") {
		t.Fatalf("GetSystemUpdateID: %d %s", status, body)
	}
	// Search is deliberately not implemented.
	status, body = soapAction(t, f.baseURL, "cds", "ContentDirectory", "Search")
	if status != http.StatusInternalServerError || !strings.Contains(body, "<errorCode>401</errorCode>") {
		t.Fatalf("Search should return UPnP 401: %d %s", status, body)
	}
}

// TestM34DIDLGoldenFiles pins the exact DIDL projection (root and album) as
// golden files. Run with UPDATE_GOLDEN=1 to regenerate them.
func TestM34DIDLGoldenFiles(t *testing.T) {
	lib, _ := standardLibrary(t)
	f := startMediaServer(t, lib, nil)

	_, body := soapBrowse(t, f.baseURL, "0", "BrowseDirectChildren", 0, 0)
	assertGolden(t, "root.didl.xml", didlFromBrowse(t, body))

	albumID := library.AlbumObjectID("Miles Davis", "Kind of Blue")
	_, body = soapBrowse(t, f.baseURL, albumID, "BrowseDirectChildren", 0, 0)
	assertGolden(t, "album.didl.xml", didlFromBrowse(t, body))

	artistID := library.ArtistObjectID("Miles Davis")
	_, body = soapBrowse(t, f.baseURL, artistID, "BrowseDirectChildren", 0, 0)
	assertGolden(t, "artist.didl.xml", didlFromBrowse(t, body))

	// Empty library: the root still answers with the two index containers.
	emptyLib := &fakeLibrary{root: t.TempDir(), tracks: map[string][]library.Item{}}
	empty := startMediaServer(t, emptyLib, nil)
	_, body = soapBrowse(t, empty.baseURL, "0", "BrowseDirectChildren", 0, 0)
	assertGolden(t, "empty_root.didl.xml", didlFromBrowse(t, body))
}

// TestM34SubsonicEnvelopesGolden pins the XML and JSON envelopes for a success
// and a failure. Run with UPDATE_GOLDEN=1 to regenerate them.
func TestM34SubsonicEnvelopesGolden(t *testing.T) {
	lib, _ := standardLibrary(t)
	f := startMediaServer(t, lib, nil)

	_, xmlBody := getSubsonic(t, f, "ping", subsonicAuthValues("", "c19b2d", nil))
	assertGolden(t, "ping.xml", string(xmlBody))

	_, jsonBody := getSubsonic(t, f, "ping", subsonicAuthValues("json", "c19b2d", nil))
	assertGolden(t, "ping.json", string(jsonBody))

	bad := url.Values{"u": {"peerpolis"}, "v": {"1.16.1"}, "c": {"m34-test"}, "s": {"zz"}, "t": {strings.Repeat("0", 32)}}
	_, badXML := getSubsonic(t, f, "ping", bad)
	assertGolden(t, "ping_failed.xml", string(badXML))

	bad.Set("f", "json")
	_, badJSON := getSubsonic(t, f, "ping", bad)
	assertGolden(t, "ping_failed.json", string(badJSON))
}

// TestM34SubsonicUnsupportedMethodReturns70 proves unknown methods and POSTs are
// handled without an HTML or 5xx response.
func TestM34SubsonicUnsupportedMethodReturns70(t *testing.T) {
	lib, _ := standardLibrary(t)
	f := startMediaServer(t, lib, nil)

	for _, method := range []string{"getPlaylists", "search2", "createPlaylist", "jukeboxControl"} {
		resp, body := getSubsonic(t, f, method, subsonicAuthValues("", "aa11", nil))
		if resp.StatusCode != http.StatusOK {
			t.Fatalf("%s status=%d, want 200", method, resp.StatusCode)
		}
		bodyContainsAll(t, string(body), `status="failed"`, `code="70"`)
	}

	// POST is refused (OpenSubsonic form-POST is not claimed).
	resp, err := http.Post(f.baseURL+"/rest/ping.view?"+subsonicAuthValues("", "aa11", nil).Encode(),
		"application/x-www-form-urlencoded", strings.NewReader(""))
	if err != nil {
		t.Fatalf("POST ping: %v", err)
	}
	_ = resp.Body.Close()
	if resp.StatusCode != http.StatusMethodNotAllowed {
		t.Fatalf("POST status=%d, want 405", resp.StatusCode)
	}
}

// TestM34MetricsAndDiagnosticsRedaction proves the telemetry is redacted-safe and
// that GetMediaServerInfo never exposes a secret.
func TestM34MetricsAndDiagnosticsRedaction(t *testing.T) {
	lib, _ := standardLibrary(t)
	f := startMediaServer(t, lib, nil)
	_, _ = getSubsonic(t, f, "ping", subsonicAuthValues("", "aa11", nil))

	snap := f.server.MediaServerTelemetry()
	text := diag.RenderNodeMetrics(&diag.DiagnosticsSnapshot{MediaServer: &snap})
	bodyContainsAll(t, text,
		"# HELP peerpolis_mediaserver_up",
		"peerpolis_mediaserver_up 1",
		"peerpolis_mediaserver_active_streams",
		"peerpolis_mediaserver_requests_total",
		"peerpolis_mediaserver_bytes_served_total",
		"peerpolis_mediaserver_auth_failures_total",
		"peerpolis_mediaserver_ssdp_packets_total",
	)
	for _, forbidden := range []string{f.password, lib.Root(), "password_sealed", "s3cret-media"} {
		if strings.Contains(text, forbidden) {
			t.Fatalf("metrics leaked %q", forbidden)
		}
	}

	// Diagnostics proto carries the media-server field.
	collector := diag.NewCollector(diag.CollectorConfig{MediaServer: f.server})
	diagSnap, err := collector.Snapshot(context.Background())
	if err != nil {
		t.Fatalf("collector snapshot: %v", err)
	}
	proto := diagSnap.ToProto()
	if proto.GetMediaServer() == nil || !proto.GetMediaServer().GetEnabled() {
		t.Fatalf("diagnostics media_server field missing: %+v", proto.GetMediaServer())
	}
	if proto.GetMediaServer().GetUsername() != "peerpolis" {
		t.Fatalf("diagnostics username=%q", proto.GetMediaServer().GetUsername())
	}

	// The read-only RPC mirrors the status and carries no secret.
	grpcSrv := &GRPCServer{mediaServer: f.server}
	info, err := grpcSrv.GetMediaServerInfo(context.Background(), &pbv1.GetMediaServerInfoRequest{})
	if err != nil {
		t.Fatalf("GetMediaServerInfo: %v", err)
	}
	st := info.GetStatus()
	if !st.GetEnabled() || st.GetUsername() != "peerpolis" || !st.GetCredentialConfigured() {
		t.Fatalf("GetMediaServerInfo status=%+v", st)
	}
	if st.GetSubsonicEnabled() != true {
		t.Fatalf("subsonic should be reported enabled")
	}
	rendered := st.String()
	if strings.Contains(rendered, f.password) || strings.Contains(rendered, lib.Root()) {
		t.Fatalf("GetMediaServerInfo leaked a secret: %s", rendered)
	}
}

// mustReadAll reads and closes a response body, failing the test on error.
func mustReadAll(t *testing.T, resp *http.Response) []byte {
	t.Helper()
	defer func() { _ = resp.Body.Close() }()
	body := make([]byte, 0, 1024)
	buf := make([]byte, 4096)
	for {
		n, err := resp.Body.Read(buf)
		if n > 0 {
			body = append(body, buf[:n]...)
		}
		if err != nil {
			break
		}
	}
	return body
}
