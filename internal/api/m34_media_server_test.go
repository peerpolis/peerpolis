package api

import (
	"bytes"
	"context"
	"encoding/hex"
	"encoding/xml"
	"fmt"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"net/url"
	"os"
	"path/filepath"
	"regexp"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/peerpolis/peerpolis/internal/library"
)

// fakeLibrary is a hermetic MediaServerLibrary backed by real files in a temp root.
type fakeLibrary struct {
	root   string
	groups []library.AlbumGroup
	tracks map[string][]library.Item
}

func albumKey(albumArtist, album string) string { return albumArtist + "\x00" + album }

func (f *fakeLibrary) AlbumGroups(context.Context) ([]library.AlbumGroup, error) {
	return append([]library.AlbumGroup(nil), f.groups...), nil
}

func (f *fakeLibrary) Artists(context.Context) ([]library.ArtistGroup, error) {
	order := make([]string, 0, len(f.groups))
	index := make(map[string]*library.ArtistGroup, len(f.groups))
	for _, g := range f.groups {
		agg, ok := index[g.AlbumArtist]
		if !ok {
			agg = &library.ArtistGroup{AlbumArtist: g.AlbumArtist}
			index[g.AlbumArtist] = agg
			order = append(order, g.AlbumArtist)
		}
		agg.AlbumCount++
		agg.ItemCount += g.ItemCount
	}
	out := make([]library.ArtistGroup, 0, len(order))
	for _, name := range order {
		out = append(out, *index[name])
	}
	return out, nil
}

func (f *fakeLibrary) ArtistAlbums(_ context.Context, albumArtist string) ([]library.AlbumGroup, error) {
	var out []library.AlbumGroup
	for _, g := range f.groups {
		if g.AlbumArtist == albumArtist {
			out = append(out, g)
		}
	}
	return out, nil
}

func (f *fakeLibrary) AlbumTracks(_ context.Context, albumArtist, album string) ([]library.Item, error) {
	return append([]library.Item(nil), f.tracks[albumKey(albumArtist, album)]...), nil
}

func (f *fakeLibrary) AlbumByObjectID(_ context.Context, objectID string) (library.AlbumGroup, error) {
	for _, g := range f.groups {
		if library.AlbumObjectID(g.AlbumArtist, g.Album) == objectID {
			return g, nil
		}
	}
	return library.AlbumGroup{}, library.ErrItemNotFound
}

func (f *fakeLibrary) ArtistByObjectID(_ context.Context, objectID string) (string, error) {
	for _, g := range f.groups {
		if library.ArtistObjectID(g.AlbumArtist) == objectID {
			return g.AlbumArtist, nil
		}
	}
	return "", library.ErrItemNotFound
}

func (f *fakeLibrary) TrackByObjectID(_ context.Context, objectID string) (*library.Item, error) {
	kind, itemID := library.ParseObjectID(objectID)
	if kind != library.ObjectKindTrack {
		return nil, library.ErrItemNotFound
	}
	for _, items := range f.tracks {
		for i := range items {
			if items[i].ItemID == itemID {
				item := items[i]
				return &item, nil
			}
		}
	}
	return nil, library.ErrItemNotFound
}

func (f *fakeLibrary) SystemUpdateID(context.Context) (uint32, error) {
	total := 0
	for _, g := range f.groups {
		total += g.ItemCount
	}
	return uint32(total*31 + 0), nil
}

func (f *fakeLibrary) Root() string { return f.root }

// testTrackSpec describes one track of the hermetic fixture.
type testTrackSpec struct {
	RelPath     string
	ContentID   string
	Title       string
	Artist      string
	AlbumArtist string
	Album       string
	MIME        string
	TrackNo     int
	DiscNo      int
	Year        int
	DurationMS  int64
	Size        int
	State       library.State
}

// buildTestLibrary writes the fixture files and returns the fake projection plus
// the exact bytes of every file.
func buildTestLibrary(t *testing.T, specs []testTrackSpec) (*fakeLibrary, map[string][]byte) {
	t.Helper()
	root := t.TempDir()
	lib := &fakeLibrary{root: root, tracks: make(map[string][]library.Item)}
	payloads := make(map[string][]byte, len(specs))
	groupIndex := make(map[string]*library.AlbumGroup)
	for i, spec := range specs {
		abs := filepath.Join(root, filepath.FromSlash(spec.RelPath))
		if err := os.MkdirAll(filepath.Dir(abs), 0o750); err != nil {
			t.Fatalf("mkdir %s: %v", spec.RelPath, err)
		}
		size := spec.Size
		if size <= 0 {
			size = 1024 + i*37
		}
		payload := make([]byte, size)
		for j := range payload {
			payload[j] = byte((j*31 + i*7 + 11) & 0xFF)
		}
		if err := os.WriteFile(abs, payload, 0o600); err != nil {
			t.Fatalf("write %s: %v", spec.RelPath, err)
		}
		payloads[spec.RelPath] = payload
		state := spec.State
		if state == "" {
			state = library.StatePresent
		}
		item := library.Item{
			ItemID:      library.ItemID(spec.ContentID),
			ContentID:   spec.ContentID,
			RelPath:     spec.RelPath,
			SizeBytes:   int64(len(payload)),
			MIMEType:    spec.MIME,
			Artist:      spec.Artist,
			AlbumArtist: spec.AlbumArtist,
			Album:       spec.Album,
			Title:       spec.Title,
			TrackNo:     spec.TrackNo,
			DiscNo:      spec.DiscNo,
			Year:        spec.Year,
			State:       state,
			CreatedAt:   1700000000 + int64(i),
			DurationMS:  spec.DurationMS,
		}
		lib.tracks[albumKey(spec.AlbumArtist, spec.Album)] = append(
			lib.tracks[albumKey(spec.AlbumArtist, spec.Album)], item)
		if state != library.StatePresent {
			continue
		}
		key := albumKey(spec.AlbumArtist, spec.Album)
		group, ok := groupIndex[key]
		if !ok {
			group = &library.AlbumGroup{
				AlbumArtist: spec.AlbumArtist,
				Album:       spec.Album,
				Year:        spec.Year,
			}
			groupIndex[key] = group
			lib.groups = append(lib.groups, library.AlbumGroup{})
		}
		group.ItemCount++
		group.DurationMS += spec.DurationMS
	}
	// Materialize grouped counters in first-appearance order.
	lib.groups = nil
	seen := make(map[string]struct{}, len(groupIndex))
	for _, spec := range specs {
		if spec.State != "" && spec.State != library.StatePresent {
			continue
		}
		key := albumKey(spec.AlbumArtist, spec.Album)
		if _, ok := seen[key]; ok {
			continue
		}
		seen[key] = struct{}{}
		if group := groupIndex[key]; group != nil {
			lib.groups = append(lib.groups, *group)
		}
	}
	return lib, payloads
}

// standardLibrary is the fixture shared by most media-server tests:
// 2 artists, 2 albums, 3 tracks.
func standardLibrary(t *testing.T) (*fakeLibrary, map[string][]byte) {
	t.Helper()
	return buildTestLibrary(t, []testTrackSpec{
		{
			RelPath: "Miles Davis/Kind of Blue/01 So What.flac", ContentID: "sha256:1111",
			Title: "So What", Artist: "Miles Davis", AlbumArtist: "Miles Davis",
			Album: "Kind of Blue", MIME: "audio/flac", TrackNo: 1, Year: 1959,
			DurationMS: 562000, Size: 4096,
		},
		{
			RelPath: "Miles Davis/Kind of Blue/02 Freddie Freeloader.flac", ContentID: "sha256:2222",
			Title: "Freddie Freeloader", Artist: "Miles Davis", AlbumArtist: "Miles Davis",
			Album: "Kind of Blue", MIME: "audio/flac", TrackNo: 2, Year: 1959,
			DurationMS: 585000, Size: 2048,
		},
		{
			RelPath: "John Coltrane/A Love Supreme/01 Acknowledgement.flac", ContentID: "sha256:3333",
			Title: "Acknowledgement", Artist: "John Coltrane", AlbumArtist: "John Coltrane",
			Album: "A Love Supreme", MIME: "audio/flac", TrackNo: 1, Year: 1965,
			DurationMS: 470000, Size: 3072,
		},
	})
}

// mediaServerFixture builds a running media server over lib.
type mediaServerFixture struct {
	server   *MediaServer
	lib      *fakeLibrary
	baseURL  string
	username string
	password string
	keyPath  string
	cancel   context.CancelFunc
	done     chan struct{}
	stopOnce sync.Once
}

// stop cancels Serve and waits for the listener to drain. It is idempotent.
func (f *mediaServerFixture) stop() {
	f.stopOnce.Do(func() {
		f.cancel()
		select {
		case <-f.done:
		case <-time.After(10 * time.Second):
		}
	})
}

func startMediaServer(t *testing.T, lib *fakeLibrary, mutate func(*MediaServerOptions)) *mediaServerFixture {
	t.Helper()
	secretDir := t.TempDir()
	username := "peerpolis"
	password := "s3cret-media-password"
	key, err := GenerateMediaServerKey()
	if err != nil {
		t.Fatalf("GenerateMediaServerKey: %v", err)
	}
	keyPath := filepath.Join(secretDir, DefaultMediaServerKeyFileName)
	if err := WriteMediaServerKey(keyPath, key); err != nil {
		t.Fatalf("WriteMediaServerKey: %v", err)
	}
	sealed, err := SealMediaServerPassword(password, username, key)
	if err != nil {
		t.Fatalf("SealMediaServerPassword: %v", err)
	}
	opts := MediaServerOptions{
		Bind:           "127.0.0.1:0",
		AllowLAN:       true,
		DLNA:           true,
		Subsonic:       true,
		Username:       username,
		PasswordSealed: sealed,
		KeyFile:        keyPath,
		ConfigDir:      secretDir,
		DeviceID:       "device-under-test",
		Library:        lib,
		Logger:         slog.New(slog.NewTextHandler(io.Discard, nil)),
		DisableSSDP:    true,
	}
	if mutate != nil {
		mutate(&opts)
	}
	srv, err := NewMediaServer(opts)
	if err != nil {
		t.Fatalf("NewMediaServer: %v", err)
	}
	// Keep test shutdown fast; production uses the 5s default.
	srv.shutdownTimeout = 750 * time.Millisecond
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan struct{})
	go func() {
		defer close(done)
		_ = srv.Serve(ctx)
	}()
	fixture := &mediaServerFixture{
		server:   srv,
		lib:      lib,
		baseURL:  srv.BaseURL(),
		username: username,
		password: password,
		keyPath:  keyPath,
		cancel:   cancel,
		done:     done,
	}
	t.Cleanup(fixture.stop)
	return fixture
}

var httpURLRx = regexp.MustCompile(`http://[0-9A-Za-z.\-]+:[0-9]+`)

// normalizeURLs replaces host:port so goldens stay stable.
func normalizeURLs(s string) string {
	return httpURLRx.ReplaceAllString(s, "http://HOST:PORT")
}

// assertGolden compares got against testdata/m34/name, writing it when
// UPDATE_GOLDEN=1 is set.
func assertGolden(t *testing.T, name, got string) {
	t.Helper()
	path := filepath.Join("testdata", "m34", name)
	got = normalizeURLs(got)
	if os.Getenv("UPDATE_GOLDEN") == "1" {
		if err := os.MkdirAll(filepath.Dir(path), 0o750); err != nil {
			t.Fatalf("mkdir golden dir: %v", err)
		}
		if err := os.WriteFile(path, []byte(got), 0o600); err != nil {
			t.Fatalf("write golden %s: %v", name, err)
		}
		return
	}
	want, err := os.ReadFile(path)
	if err != nil {
		t.Fatalf("read golden %s (run UPDATE_GOLDEN=1 go test ./internal/api -run TestM34 to create): %v", name, err)
	}
	if string(want) != got {
		a, b := strings.Split(string(want), "\n"), strings.Split(got, "\n")
		for i := 0; i < len(a) || i < len(b); i++ {
			var la, lb string
			if i < len(a) {
				la = a[i]
			}
			if i < len(b) {
				lb = b[i]
			}
			if la != lb {
				t.Fatalf("golden %s differs at line %d:\n want: %s\n  got: %s", name, i+1, la, lb)
			}
		}
	}
}

// subsonicAuthValues returns a full authenticated query for f/format.
func subsonicAuthValues(f, salt string, extra url.Values) url.Values {
	v := url.Values{}
	v.Set("u", "peerpolis")
	v.Set("v", "1.16.1")
	v.Set("c", "m34-test")
	if f != "" {
		v.Set("f", f)
	}
	if salt != "" {
		v.Set("s", salt)
		v.Set("t", md5Hex("s3cret-media-password"+salt))
	}
	for key, values := range extra {
		for _, value := range values {
			v.Add(key, value)
		}
	}
	return v
}

// getSubsonic performs a GET against the running server.
func getSubsonic(t *testing.T, f *mediaServerFixture, method string, values url.Values) (*http.Response, []byte) {
	t.Helper()
	resp, err := http.Get(f.baseURL + "/rest/" + method + ".view?" + values.Encode())
	if err != nil {
		t.Fatalf("GET %s: %v", method, err)
	}
	defer func() { _ = resp.Body.Close() }()
	body, err := io.ReadAll(resp.Body)
	if err != nil {
		t.Fatalf("read %s: %v", method, err)
	}
	return resp, body
}

// soapBrowse issues one SOAP Browse request and returns status + body.
func soapBrowse(t *testing.T, baseURL, objectID, flag string, start, count uint32) (int, string) {
	t.Helper()
	inner := fmt.Sprintf(
		`<u:Browse xmlns:u="urn:schemas-upnp-org:service:ContentDirectory:1">`+
			`<ObjectID>%s</ObjectID><BrowseFlag>%s</BrowseFlag><Filter>*</Filter>`+
			`<StartingIndex>%d</StartingIndex><RequestedCount>%d</RequestedCount>`+
			`<SortCriteria></SortCriteria></u:Browse>`,
		xmlEscape(objectID), xmlEscape(flag), start, count)
	body := `<?xml version="1.0"?><s:Envelope xmlns:s="http://schemas.xmlsoap.org/soap/envelope/" s:encodingStyle="http://schemas.xmlsoap.org/soap/encoding/"><s:Body>` +
		inner + `</s:Body></s:Envelope>`
	req, err := http.NewRequest(http.MethodPost, baseURL+"/dlna/ctl/cds", strings.NewReader(body))
	if err != nil {
		t.Fatalf("new browse request: %v", err)
	}
	req.Header.Set("Content-Type", `text/xml; charset="utf-8"`)
	req.Header.Set("SOAPACTION", `"urn:schemas-upnp-org:service:ContentDirectory:1#Browse"`)
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Fatalf("browse: %v", err)
	}
	defer func() { _ = resp.Body.Close() }()
	raw, err := io.ReadAll(resp.Body)
	if err != nil {
		t.Fatalf("read browse: %v", err)
	}
	return resp.StatusCode, string(raw)
}

// soapAction issues one SOAP action without arguments and returns status + body.
func soapAction(t *testing.T, baseURL, controlPath, serviceURN, action string) (int, string) {
	t.Helper()
	urn := "urn:schemas-upnp-org:service:" + serviceURN + ":1"
	body := `<?xml version="1.0"?><s:Envelope xmlns:s="http://schemas.xmlsoap.org/soap/envelope/"><s:Body>` +
		`<u:` + action + ` xmlns:u="` + urn + `"></u:` + action + `></s:Body></s:Envelope>`
	req, err := http.NewRequest(http.MethodPost, baseURL+"/dlna/ctl/"+controlPath, strings.NewReader(body))
	if err != nil {
		t.Fatalf("new action request: %v", err)
	}
	req.Header.Set("SOAPACTION", `"`+urn+`#`+action+`"`)
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Fatalf("action %s: %v", action, err)
	}
	defer func() { _ = resp.Body.Close() }()
	raw, err := io.ReadAll(resp.Body)
	if err != nil {
		t.Fatalf("read action: %v", err)
	}
	return resp.StatusCode, string(raw)
}

func xmlEscape(s string) string {
	var b strings.Builder
	_ = xml.EscapeText(&b, []byte(s))
	return b.String()
}

// didlFromBrowse extracts the unescaped DIDL-Lite payload from a Browse response.
func didlFromBrowse(t *testing.T, body string) string {
	t.Helper()
	const open, closeTag = "<Result>", "</Result>"
	start := strings.Index(body, open)
	end := strings.Index(body, closeTag)
	if start < 0 || end < 0 || end < start {
		t.Fatalf("browse response has no Result element: %s", body)
	}
	raw := body[start+len(open) : end]
	var decoded struct {
		Text string `xml:",chardata"`
	}
	if err := xml.Unmarshal([]byte("<x>"+raw+"</x>"), &decoded); err != nil {
		t.Fatalf("decode didl: %v", err)
	}
	return decoded.Text
}

// bodyContainsAll fails when any needle is absent.
func bodyContainsAll(t *testing.T, body string, needles ...string) {
	t.Helper()
	for _, needle := range needles {
		if !strings.Contains(body, needle) {
			t.Fatalf("body missing %q:\n%s", needle, body)
		}
	}
}

// waitForCondition polls cond until it is true or the deadline expires.
func waitForCondition(t *testing.T, timeout time.Duration, cond func() bool) bool {
	t.Helper()
	deadline := time.Now().Add(timeout)
	for time.Now().Before(deadline) {
		if cond() {
			return true
		}
		time.Sleep(5 * time.Millisecond)
	}
	return cond()
}

// TestM34DLNABrowseAndRange proves browse metadata, DIDL projection, paging and
// RFC 9110 Range playback over the DLNA face.
func TestM34DLNABrowseAndRange(t *testing.T) {
	lib, payloads := standardLibrary(t)
	f := startMediaServer(t, lib, nil)

	// Device description carries the two required services.
	resp, err := http.Get(f.baseURL + "/dlna/desc.xml")
	if err != nil {
		t.Fatalf("GET desc.xml: %v", err)
	}
	descBytes, _ := io.ReadAll(resp.Body)
	_ = resp.Body.Close()
	desc := string(descBytes)
	bodyContainsAll(t, desc,
		"urn:schemas-upnp-org:device:MediaServer:1",
		"urn:schemas-upnp-org:service:ContentDirectory:1",
		"urn:schemas-upnp-org:service:ConnectionManager:1",
		"uuid:", "DMS-1.50")

	// Root children = Artists + Albums.
	status, body := soapBrowse(t, f.baseURL, "0", "BrowseDirectChildren", 0, 0)
	if status != http.StatusOK {
		t.Fatalf("root browse status=%d body=%s", status, body)
	}
	rootDIDL := didlFromBrowse(t, body)
	bodyContainsAll(t, rootDIDL, `<container id="1"`, `<container id="2"`,
		`<dc:title>Artists</dc:title>`, `<dc:title>Albums</dc:title>`,
		`object.container.storageFolder`)
	bodyContainsAll(t, body, "<NumberReturned>2</NumberReturned>", "<TotalMatches>2</TotalMatches>")

	// Artists index -> 2 artist containers.
	status, body = soapBrowse(t, f.baseURL, "1", "BrowseDirectChildren", 0, 0)
	if status != http.StatusOK {
		t.Fatalf("artists browse status=%d body=%s", status, body)
	}
	artistsDIDL := didlFromBrowse(t, body)
	bodyContainsAll(t, artistsDIDL, "Miles Davis", "John Coltrane", `childCount="1"`)
	milesID := library.ArtistObjectID("Miles Davis")
	if !strings.Contains(artistsDIDL, `id="`+milesID+`"`) {
		t.Fatalf("artists DIDL missing miles id %s:\n%s", milesID, artistsDIDL)
	}

	// Artist -> album container.
	status, body = soapBrowse(t, f.baseURL, milesID, "BrowseDirectChildren", 0, 0)
	if status != http.StatusOK {
		t.Fatalf("artist browse status=%d body=%s", status, body)
	}
	albumDIDL := didlFromBrowse(t, body)
	bodyContainsAll(t, albumDIDL, "Kind of Blue [1959]", `childCount="2"`)
	albumID := library.AlbumObjectID("Miles Davis", "Kind of Blue")

	// Album -> 2 tracks with absolute res URLs, protocolInfo, size and duration.
	status, body = soapBrowse(t, f.baseURL, albumID, "BrowseDirectChildren", 0, 0)
	if status != http.StatusOK {
		t.Fatalf("album browse status=%d body=%s", status, body)
	}
	tracksDIDL := didlFromBrowse(t, body)
	bodyContainsAll(t, tracksDIDL,
		`object.item.audioItem.musicTrack`,
		`<dc:title>So What</dc:title>`,
		`<upnp:artist>Miles Davis</upnp:artist>`,
		`<upnp:album>Kind of Blue</upnp:album>`,
		`<upnp:originalTrackNumber>1</upnp:originalTrackNumber>`,
		`<dc:date>1959-01-01</dc:date>`,
		`protocolInfo="http-get:*:audio/flac:*"`,
		`size="4096"`, `duration="0:09:22"`,
		`http://`, `/media/tr`)
	bodyContainsAll(t, body, "<NumberReturned>2</NumberReturned>", "<TotalMatches>2</TotalMatches>")

	// Paging: one item from index 1.
	status, body = soapBrowse(t, f.baseURL, albumID, "BrowseDirectChildren", 1, 1)
	if status != http.StatusOK {
		t.Fatalf("paged browse status=%d", status)
	}
	if got := didlFromBrowse(t, body); strings.Contains(got, "So What") || !strings.Contains(got, "Freddie Freeloader") {
		t.Fatalf("paging returned the wrong slice:\n%s", got)
	}
	bodyContainsAll(t, body, "<NumberReturned>1</NumberReturned>", "<TotalMatches>2</TotalMatches>")

	// BrowseMetadata for one track.
	trackID := library.TrackObjectID("sha256:1111")
	status, body = soapBrowse(t, f.baseURL, trackID, "BrowseMetadata", 0, 0)
	if status != http.StatusOK {
		t.Fatalf("metadata browse status=%d body=%s", status, body)
	}
	bodyContainsAll(t, didlFromBrowse(t, body), `<item id="`+trackID+`"`, "<dc:title>So What</dc:title>")

	// Unknown object -> UPnP 701.
	status, body = soapBrowse(t, f.baseURL, "al0000000000000000", "BrowseMetadata", 0, 0)
	if status != http.StatusInternalServerError || !strings.Contains(body, "<errorCode>701</errorCode>") {
		t.Fatalf("unknown object: status=%d body=%s", status, body)
	}

	// Range playback over the media URL.
	payload := payloads["Miles Davis/Kind of Blue/01 So What.flac"]
	req, _ := http.NewRequest(http.MethodGet, f.baseURL+"/media/"+trackID, nil)
	req.Header.Set("Range", "bytes=10-19")
	mediaResp, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Fatalf("range GET: %v", err)
	}
	rangeBody, _ := io.ReadAll(mediaResp.Body)
	_ = mediaResp.Body.Close()
	if mediaResp.StatusCode != http.StatusPartialContent {
		t.Fatalf("range status=%d, want 206", mediaResp.StatusCode)
	}
	if !bytes.Equal(rangeBody, payload[10:20]) {
		t.Fatalf("range bytes mismatch: got %d bytes", len(rangeBody))
	}
	if ct := mediaResp.Header.Get("Content-Type"); ct != "audio/flac" {
		t.Fatalf("Content-Type=%q, want audio/flac", ct)
	}
	if accept := mediaResp.Header.Get("Accept-Ranges"); accept != "bytes" {
		t.Fatalf("Accept-Ranges=%q", accept)
	}

	// HEAD reports the full length.
	headResp, err := http.Head(f.baseURL + "/media/" + trackID)
	if err != nil {
		t.Fatalf("HEAD: %v", err)
	}
	_ = headResp.Body.Close()
	if headResp.StatusCode != http.StatusOK || headResp.ContentLength != int64(len(payload)) {
		t.Fatalf("HEAD status=%d length=%d want %d", headResp.StatusCode, headResp.ContentLength, len(payload))
	}
}

// TestM34SubsonicAuthAndStreaming proves the Subsonic envelope, auth modes, the
// browse ID chain and stream/getCoverArt bytes.
func TestM34SubsonicAuthAndStreaming(t *testing.T) {
	lib, payloads := standardLibrary(t)
	f := startMediaServer(t, lib, nil)

	// Token auth, XML.
	resp, body := getSubsonic(t, f, "ping", subsonicAuthValues("", "c19b2d", nil))
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("ping status=%d", resp.StatusCode)
	}
	bodyContainsAll(t, string(body),
		`<subsonic-response xmlns="http://subsonic.org/restapi" status="ok" version="1.16.1"`)

	// Token auth, JSON.
	resp, body = getSubsonic(t, f, "ping", subsonicAuthValues("json", "a1b2c3", nil))
	if got := resp.Header.Get("Content-Type"); !strings.Contains(got, "application/json") {
		t.Fatalf("json Content-Type=%q", got)
	}
	bodyContainsAll(t, string(body), `"subsonic-response":{"status":"ok","version":"1.16.1"`)

	// Wrong password -> 40, HTTP 200.
	bad := url.Values{"u": {"peerpolis"}, "v": {"1.16.1"}, "c": {"m34-test"}, "s": {"zz"}, "t": {strings.Repeat("0", 32)}}
	resp, body = getSubsonic(t, f, "ping", bad)
	if resp.StatusCode != http.StatusOK || !strings.Contains(string(body), `code="40"`) {
		t.Fatalf("bad password: status=%d body=%s", resp.StatusCode, body)
	}

	// Plain and enc: password modes are accepted.
	plain := url.Values{"u": {"peerpolis"}, "v": {"1.16.1"}, "c": {"m34-test"}, "p": {"s3cret-media-password"}}
	resp, body = getSubsonic(t, f, "ping", plain)
	if resp.StatusCode != http.StatusOK || !strings.Contains(string(body), `status="ok"`) {
		t.Fatalf("plain auth failed: %s", body)
	}
	enc := url.Values{"u": {"peerpolis"}, "v": {"1.16.1"}, "c": {"m34-test"}, "p": {"enc:" + hex.EncodeToString([]byte("s3cret-media-password"))}}
	resp, body = getSubsonic(t, f, "ping", enc)
	if resp.StatusCode != http.StatusOK || !strings.Contains(string(body), `status="ok"`) {
		t.Fatalf("enc auth failed: %s", body)
	}

	// API key is explicitly unsupported.
	withKey := url.Values{"apiKey": {"deadbeef"}, "v": {"1.16.1"}, "c": {"m34-test"}}
	_, body = getSubsonic(t, f, "ping", withKey)
	if !strings.Contains(string(body), `code="42"`) {
		t.Fatalf("apiKey should be rejected with 42: %s", body)
	}

	// ID chain: getArtists -> getArtist -> getAlbum -> getSong.
	_, body = getSubsonic(t, f, "getArtists", subsonicAuthValues("", "aa11bb", nil))
	bodyContainsAll(t, string(body), `<index name="J">`, `<index name="M">`,
		`id="`+library.ArtistObjectID("Miles Davis")+`"`, `albumCount="1"`)
	_, body = getSubsonic(t, f, "getArtist", subsonicAuthValues("", "aa11bb", url.Values{"id": {library.ArtistObjectID("Miles Davis")}}))
	bodyContainsAll(t, string(body), `<artist id="`+library.ArtistObjectID("Miles Davis")+`"`,
		`<album id="`+library.AlbumObjectID("Miles Davis", "Kind of Blue")+`"`, `songCount="2"`)
	_, body = getSubsonic(t, f, "getAlbum", subsonicAuthValues("", "aa11bb", url.Values{"id": {library.AlbumObjectID("Miles Davis", "Kind of Blue")}}))
	bodyContainsAll(t, string(body), `<song id="`+library.TrackObjectID("sha256:1111")+`"`,
		`<song id="`+library.TrackObjectID("sha256:2222")+`"`, `duration="1147"`)
	trackID := library.TrackObjectID("sha256:1111")
	_, body = getSubsonic(t, f, "getSong", subsonicAuthValues("", "aa11bb", url.Values{"id": {trackID}}))
	bodyContainsAll(t, string(body), `<song id="`+trackID+`"`, `title="So What"`,
		`albumId="`+library.AlbumObjectID("Miles Davis", "Kind of Blue")+`"`, `suffix="flac"`)

	// Stream with Range.
	req, _ := http.NewRequest(http.MethodGet, f.baseURL+"/rest/stream.view?"+
		subsonicAuthValues("", "aa11bb", url.Values{"id": {trackID}}).Encode(), nil)
	req.Header.Set("Range", "bytes=100-199")
	streamResp, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Fatalf("stream: %v", err)
	}
	streamBody, _ := io.ReadAll(streamResp.Body)
	_ = streamResp.Body.Close()
	if streamResp.StatusCode != http.StatusPartialContent {
		t.Fatalf("stream status=%d", streamResp.StatusCode)
	}
	if !bytes.Equal(streamBody, payloads["Miles Davis/Kind of Blue/01 So What.flac"][100:200]) {
		t.Fatalf("stream range mismatch")
	}

	// getCoverArt: placeholder for an album with no image.
	_, body = getSubsonic(t, f, "getCoverArt", subsonicAuthValues("", "aa11bb", url.Values{"id": {library.AlbumObjectID("Miles Davis", "Kind of Blue")}}))
	if len(body) == 0 {
		t.Fatalf("getCoverArt returned no bytes")
	}

	// getMusicFolders returns one virtual folder.
	_, body = getSubsonic(t, f, "getMusicFolders", subsonicAuthValues("", "aa11bb", nil))
	bodyContainsAll(t, string(body), `<musicFolder id="1"`, `name="`)

	// No filesystem path ever leaks.
	all := string(body)
	if strings.Contains(all, lib.Root()) || strings.Contains(all, "Kind of Blue/01") {
		t.Fatalf("response leaked a filesystem path: %s", all)
	}
}

func TestM34_4TrackObjectIDServesAlbumArtWithCORS(t *testing.T) {
	lib, _ := standardLibrary(t)
	albumDir := filepath.Join(lib.Root(), "Miles Davis", "Kind of Blue")
	jpeg := []byte{0xFF, 0xD8, 0xFF, 0xE0, 0x00, 0x10, 'J', 'F', 'I', 'F', 0x00, 0x01}
	if err := os.WriteFile(filepath.Join(albumDir, "cover.jpg"), jpeg, 0o600); err != nil {
		t.Fatalf("write cover.jpg: %v", err)
	}

	f := startMediaServer(t, lib, nil)
	trackID := library.TrackObjectID("sha256:1111")

	// GET /art/tr<hash> resolves the track's album and serves real art with CORS.
	req, _ := http.NewRequest(http.MethodGet, f.baseURL+"/art/"+trackID, nil)
	req.Header.Set("Origin", "https://www.gstatic.com")
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Fatalf("GET /art/%s: %v", trackID, err)
	}
	body, _ := io.ReadAll(resp.Body)
	_ = resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("GET /art/%s status = %d, want 200", trackID, resp.StatusCode)
	}
	if ct := resp.Header.Get("Content-Type"); ct != "image/jpeg" {
		t.Fatalf("Content-Type = %q, want image/jpeg", ct)
	}
	if !bytes.Equal(body, jpeg) {
		t.Fatalf("body mismatch: got %d bytes, want %d JPEG bytes", len(body), len(jpeg))
	}
	assertCORSAllowAll(t, resp)

	// HEAD /art/tr<hash> preserves headers and CORS.
	headReq, _ := http.NewRequest(http.MethodHead, f.baseURL+"/art/"+trackID, nil)
	headResp, err := http.DefaultClient.Do(headReq)
	if err != nil {
		t.Fatalf("HEAD /art/%s: %v", trackID, err)
	}
	_ = headResp.Body.Close()
	if headResp.StatusCode != http.StatusOK || headResp.Header.Get("Content-Type") != "image/jpeg" {
		t.Fatalf("HEAD /art/%s status=%d type=%q", trackID, headResp.StatusCode, headResp.Header.Get("Content-Type"))
	}
	assertCORSAllowAll(t, headResp)

	// OPTIONS /art/tr<hash> returns 204 with CORS.
	optReq, _ := http.NewRequest(http.MethodOptions, f.baseURL+"/art/"+trackID, nil)
	optReq.Header.Set("Origin", "https://www.gstatic.com")
	optResp, err := http.DefaultClient.Do(optReq)
	if err != nil {
		t.Fatalf("OPTIONS /art/%s: %v", trackID, err)
	}
	_ = optResp.Body.Close()
	if optResp.StatusCode != http.StatusNoContent {
		t.Fatalf("OPTIONS /art/%s status = %d, want 204", trackID, optResp.StatusCode)
	}
	if got := optResp.Header.Get("Access-Control-Allow-Origin"); got != "*" {
		t.Fatalf("OPTIONS Access-Control-Allow-Origin = %q, want *", got)
	}

	// Unknown tr... ID falls back to deterministic placeholder PNG with CORS.
	unknownResp, err := http.Get(f.baseURL + "/art/tr000000000000000000000000")
	if err != nil {
		t.Fatalf("GET unknown track art: %v", err)
	}
	unknownBody, _ := io.ReadAll(unknownResp.Body)
	_ = unknownResp.Body.Close()
	if unknownResp.StatusCode != http.StatusOK || unknownResp.Header.Get("Content-Type") != "image/png" {
		t.Fatalf("unknown track art: status=%d type=%q", unknownResp.StatusCode, unknownResp.Header.Get("Content-Type"))
	}
	if len(unknownBody) < 100 {
		t.Fatalf("unknown track art placeholder too small: %d bytes", len(unknownBody))
	}
	assertCORSAllowAll(t, unknownResp)

	// Non-LAN peer is rejected with 403 Forbidden.
	nonLAN := httptest.NewRequest(http.MethodGet, "/art/"+trackID, nil)
	nonLAN.RemoteAddr = "203.0.113.9:5555"
	rec := httptest.NewRecorder()
	f.server.server.Handler.ServeHTTP(rec, nonLAN)
	if rec.Code != http.StatusForbidden {
		t.Fatalf("non-LAN /art/%s status = %d, want 403", trackID, rec.Code)
	}
}

func TestM34_4LANURLsPrefersPhysicalOverVirtualInterfaces(t *testing.T) {
	cases := []struct {
		name  string
		input []lanIfaceCandidate
		want  []string
	}{
		{
			name: "physical wifi and ethernet rank ahead of docker virbr bridges and tunnels",
			input: []lanIfaceCandidate{
				{Name: "docker0", IP: "172.17.0.1"},
				{Name: "virbr0", IP: "192.168.122.1"},
				{Name: "br-abc123", IP: "172.18.0.1"},
				{Name: "veth12345", IP: "10.244.0.1"},
				{Name: "tailscale0", IP: "100.64.0.5"},
				{Name: "wg0", IP: "10.8.0.1"},
				{Name: "wlp0s20f3", IP: "192.168.100.50"},
				{Name: "enp3s0", IP: "192.168.100.40"},
			},
			want: []string{
				"192.168.100.40", // enp3s0 (physical)
				"192.168.100.50", // wlp0s20f3 (physical)
				"172.18.0.1",     // br-abc123 (virtual)
				"172.17.0.1",     // docker0 (virtual)
				"100.64.0.5",     // tailscale0 (virtual)
				"10.244.0.1",     // veth12345 (virtual)
				"192.168.122.1",  // virbr0 (virtual)
				"10.8.0.1",       // wg0 (virtual)
			},
		},
		{
			name: "all virtual bridge and tunnel prefixes rank after physical",
			input: []lanIfaceCandidate{
				{Name: "cni0", IP: "10.88.0.1"},
				{Name: "flannel.1", IP: "10.244.1.0"},
				{Name: "podman0", IP: "10.89.0.1"},
				{Name: "tun0", IP: "10.9.0.1"},
				{Name: "tap0", IP: "10.9.0.2"},
				{Name: "utun3", IP: "10.9.0.3"},
				{Name: "zt0123", IP: "10.147.0.1"},
				{Name: "lxcbr0", IP: "10.0.3.1"},
				{Name: "lxdbr0", IP: "10.0.4.1"},
				{Name: "vboxnet0", IP: "192.168.56.1"},
				{Name: "vmnet8", IP: "192.168.144.1"},
				{Name: "wlan0", IP: "192.168.1.25"},
			},
			want: []string{
				"192.168.1.25",
				"10.88.0.1",
				"10.244.1.0",
				"10.0.3.1",
				"10.0.4.1",
				"10.89.0.1",
				"10.9.0.2",
				"10.9.0.1",
				"10.9.0.3",
				"192.168.56.1",
				"192.168.144.1",
				"10.147.0.1",
			},
		},
		{
			name: "virtual only host still preserves all non-loopback IPs",
			input: []lanIfaceCandidate{
				{Name: "virbr0", IP: "192.168.122.1"},
				{Name: "docker0", IP: "172.17.0.1"},
			},
			want: []string{
				"172.17.0.1",
				"192.168.122.1",
			},
		},
		{
			name: "deduplicates identical IPs preferring physical interface",
			input: []lanIfaceCandidate{
				{Name: "docker0", IP: "192.168.1.10"},
				{Name: "eth0", IP: "192.168.1.10"},
				{Name: "eth0", IP: "192.168.1.10"},
			},
			want: []string{
				"192.168.1.10",
			},
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			got := rankLANInterfaces(tc.input)
			if len(got) != len(tc.want) {
				t.Fatalf("rankLANInterfaces len = %d (%v), want %d (%v)", len(got), got, len(tc.want), tc.want)
			}
			for i := range tc.want {
				if got[i] != tc.want[i] {
					t.Fatalf("rankLANInterfaces[%d] = %q, want %q (full=%v)", i, got[i], tc.want[i], got)
				}
			}
		})
	}
}
