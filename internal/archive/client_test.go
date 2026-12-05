package archive

import (
	"bytes"
	"context"
	"crypto/md5"
	"crypto/sha1"
	"encoding/hex"
	"encoding/json"
	"encoding/xml"
	"fmt"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"net/url"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/anacrolix/torrent/bencode"
	"github.com/anacrolix/torrent/metainfo"

	"github.com/peerpolis/peerpolis/internal/httpsource"
)

// --- hermetic archive.org fixture -----------------------------------------

type providerTestTorrentFile struct {
	Path    string
	Content string
}

type providerTestXMLFile struct {
	Name  string
	Size  string
	MD5   string
	SHA1  string
	CRC32 string
}

type providerTestSearch struct {
	Total int
	Docs  []map[string]any
}

type providerTestServer struct {
	mu       sync.Mutex
	requests int
	search   providerTestSearch
	searchIn []url.Values
	raw      []byte
	metadata map[string][]byte
	download map[string][]byte
	fail     map[string]int
}

func newProviderTestServer(t *testing.T) (*providerTestServer, *httptest.Server) {
	t.Helper()
	fixture := &providerTestServer{
		metadata: map[string][]byte{},
		download: map[string][]byte{},
		fail:     map[string]int{},
	}
	server := httptest.NewServer(fixture)
	t.Cleanup(server.Close)
	return fixture, server
}

func (f *providerTestServer) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	f.mu.Lock()
	f.requests++
	failStatus := f.fail[r.URL.Path]
	f.mu.Unlock()
	if failStatus != 0 {
		http.Error(w, "fixture failure", failStatus)
		return
	}
	switch {
	case r.URL.Path == "/advancedsearch.php":
		f.serveSearch(w, r)
	case strings.HasPrefix(r.URL.Path, "/metadata/"):
		f.serveMetadata(w, r)
	case strings.HasPrefix(r.URL.Path, "/download/"):
		f.serveDownload(w, r)
	default:
		http.NotFound(w, r)
	}
}

func (f *providerTestServer) serveSearch(w http.ResponseWriter, r *http.Request) {
	f.mu.Lock()
	f.searchIn = append(f.searchIn, r.URL.Query())
	raw := f.raw
	search := f.search
	f.mu.Unlock()
	if raw != nil {
		providerTestWriteJSON(w, raw)
		return
	}
	limit := 20
	if n, err := strconv.Atoi(r.URL.Query().Get("rows")); err == nil && n > 0 {
		limit = n
	}
	page := 1
	if n, err := strconv.Atoi(r.URL.Query().Get("page")); err == nil && n > 0 {
		page = n
	}
	start := (page - 1) * limit
	if start > len(search.Docs) {
		start = len(search.Docs)
	}
	docs := []map[string]any{}
	for i := start; i < len(search.Docs) && len(docs) < limit; i++ {
		docs = append(docs, search.Docs[i])
	}
	body, err := json.Marshal(map[string]any{
		"response": map[string]any{
			"numFound": search.Total,
			"start":    start,
			"docs":     docs,
		},
	})
	if err != nil {
		http.Error(w, err.Error(), http.StatusInternalServerError)
		return
	}
	providerTestWriteJSON(w, body)
}

func (f *providerTestServer) serveMetadata(w http.ResponseWriter, r *http.Request) {
	id := strings.TrimPrefix(r.URL.Path, "/metadata/")
	f.mu.Lock()
	body, ok := f.metadata[id]
	f.mu.Unlock()
	if !ok {
		http.NotFound(w, r)
		return
	}
	providerTestWriteJSON(w, body)
}

func (f *providerTestServer) serveDownload(w http.ResponseWriter, r *http.Request) {
	key := strings.TrimPrefix(r.URL.Path, "/download/")
	f.mu.Lock()
	body, ok := f.download[key]
	f.mu.Unlock()
	if !ok {
		http.NotFound(w, r)
		return
	}
	http.ServeContent(w, r, key, time.Time{}, bytes.NewReader(body))
}

func providerTestWriteJSON(w http.ResponseWriter, body []byte) {
	w.Header().Set("Content-Type", "application/json")
	w.Header().Set("Content-Length", strconv.Itoa(len(body)))
	_, _ = w.Write(body)
}

func (f *providerTestServer) setSearch(search providerTestSearch) {
	f.mu.Lock()
	f.search = search
	f.mu.Unlock()
}

func (f *providerTestServer) setSearchRaw(raw []byte) {
	f.mu.Lock()
	f.raw = raw
	f.mu.Unlock()
}

func (f *providerTestServer) setMetadata(id string, body []byte) {
	f.mu.Lock()
	f.metadata[id] = body
	f.mu.Unlock()
}

func (f *providerTestServer) setDownload(key string, body []byte) {
	f.mu.Lock()
	f.download[key] = body
	f.mu.Unlock()
}

func (f *providerTestServer) failPath(path string, status int) {
	f.mu.Lock()
	f.fail[path] = status
	f.mu.Unlock()
}

func (f *providerTestServer) requestCount() int {
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.requests
}

func (f *providerTestServer) resetRequests() {
	f.mu.Lock()
	f.requests = 0
	f.mu.Unlock()
}

func (f *providerTestServer) searchQueries() []url.Values {
	f.mu.Lock()
	defer f.mu.Unlock()
	out := make([]url.Values, 0, len(f.searchIn))
	for _, values := range f.searchIn {
		copied := url.Values{}
		for key, list := range values {
			copied[key] = append([]string(nil), list...)
		}
		out = append(out, copied)
	}
	return out
}

func providerTestHTTPClient(t *testing.T) *httpsource.Client {
	t.Helper()
	client, err := httpsource.New(httpsource.Config{
		UserAgent: "peerpolis-archive-test",
		Timeout:   10 * time.Second,
		Policy: httpsource.Policy{
			Mode:              "allowlist",
			Allowlist:         []string{"127.0.0.1"},
			AllowPrivate:      true,
			AllowLoopbackHTTP: true,
		},
	})
	if err != nil {
		t.Fatalf("httpsource.New: %v", err)
	}
	return client
}

func providerTestLogger() *slog.Logger {
	return slog.New(slog.NewTextHandler(io.Discard, nil))
}

func providerTestProvider(t *testing.T, server *httptest.Server, cfg RuntimeConfig) *Provider {
	t.Helper()
	provider := NewProvider(providerTestHTTPClient(t), func() RuntimeConfig { return cfg }, providerTestLogger())
	provider.baseURL = server.URL
	return provider
}

func providerTestDefaultConfig() RuntimeConfig {
	return RuntimeConfig{
		DefaultTransport: "torrent",
		HTTPFallback:     true,
		SeedHTTPMatched:  true,
		CacheTTLSeconds:  3600,
	}
}

// providerTestTorrent builds a valid v1 torrent fixture for the given files.
func providerTestTorrent(t *testing.T, name string, files []providerTestTorrentFile) ([]byte, string) {
	t.Helper()
	contents := make(map[string]string, len(files))
	info := metainfo.Info{Name: name, PieceLength: 16 * 1024}
	for _, file := range files {
		info.Files = append(info.Files, metainfo.FileInfo{
			Length: int64(len(file.Content)),
			Path:   strings.Split(file.Path, "/"),
		})
		contents[file.Path] = file.Content
	}
	if err := info.GeneratePieces(func(fi metainfo.FileInfo) (io.ReadCloser, error) {
		content, ok := contents[strings.Join(fi.BestPath(), "/")]
		if !ok {
			return nil, fmt.Errorf("missing fixture content for %q", strings.Join(fi.BestPath(), "/"))
		}
		return io.NopCloser(strings.NewReader(content)), nil
	}); err != nil {
		t.Fatalf("GeneratePieces: %v", err)
	}
	infoBytes, err := bencode.Marshal(info)
	if err != nil {
		t.Fatalf("bencode info: %v", err)
	}
	metainfoFile := &metainfo.MetaInfo{
		InfoBytes: infoBytes,
		Announce:  "http://bt1.archive.org:6969/announce",
		AnnounceList: metainfo.AnnounceList{
			{"http://bt1.archive.org:6969/announce"},
			{"http://bt2.archive.org:6969/announce"},
		},
		UrlList: metainfo.UrlList{"https://archive.org/download/" + name + "/"},
	}
	var buf bytes.Buffer
	if err := metainfoFile.Write(&buf); err != nil {
		t.Fatalf("write metainfo: %v", err)
	}
	return buf.Bytes(), metainfoFile.HashInfoBytes().HexString()
}

// providerTestFilesXML renders a minimal archive _files.xml fixture.
func providerTestFilesXML(t *testing.T, btih string, files []providerTestXMLFile) []byte {
	t.Helper()
	var buf bytes.Buffer
	buf.WriteString("<?xml version=\"1.0\" encoding=\"UTF-8\"?>\n<files>\n")
	for _, file := range files {
		var name bytes.Buffer
		if err := xml.EscapeText(&name, []byte(file.Name)); err != nil {
			t.Fatalf("escape xml name: %v", err)
		}
		buf.WriteString("<file name=\"" + name.String() + "\" source=\"original\">\n")
		if file.Size != "" {
			buf.WriteString("<size>" + file.Size + "</size>\n")
		}
		if file.MD5 != "" {
			buf.WriteString("<md5>" + file.MD5 + "</md5>\n")
		}
		if file.SHA1 != "" {
			buf.WriteString("<sha1>" + file.SHA1 + "</sha1>\n")
		}
		if file.CRC32 != "" {
			buf.WriteString("<crc32>" + file.CRC32 + "</crc32>\n")
		}
		if btih != "" {
			buf.WriteString("<btih>" + btih + "</btih>\n")
		}
		buf.WriteString("</file>\n")
	}
	buf.WriteString("</files>\n")
	return buf.Bytes()
}

func providerTestMetadata(t *testing.T, meta map[string]any, files []map[string]any) []byte {
	t.Helper()
	body := map[string]any{}
	if meta != nil {
		body["metadata"] = meta
	}
	if files != nil {
		body["files"] = files
	}
	data, err := json.Marshal(body)
	if err != nil {
		t.Fatalf("marshal metadata fixture: %v", err)
	}
	return data
}

func providerTestMetadataFile(name, format string, size int64) map[string]any {
	return map[string]any{
		"name":   name,
		"format": format,
		"size":   strconv.FormatInt(size, 10),
	}
}

func providerTestFormatForPath(path string) string {
	switch strings.ToLower(pathExt(path)) {
	case ".flac":
		return "FLAC"
	case ".mp3":
		return "VBR MP3"
	case ".jpg", ".jpeg":
		return "JPEG"
	}
	return strings.ToUpper(strings.TrimPrefix(pathExt(path), "."))
}

func pathExt(name string) string {
	index := strings.LastIndex(name, ".")
	if index < 0 {
		return ""
	}
	return name[index:]
}

func providerTestChecksums(content string) (md5sum, sha1sum string) {
	first := md5.Sum([]byte(content))
	second := sha1.Sum([]byte(content))
	return hex.EncodeToString(first[:]), hex.EncodeToString(second[:])
}

// providerTestPublishItem registers a complete item fixture (metadata, files.xml
// and archive torrent) on the server and returns the torrent infohash.
func providerTestPublishItem(t *testing.T, fixture *providerTestServer, id string, files []providerTestTorrentFile) string {
	t.Helper()
	torrentData, infoHash := providerTestTorrent(t, id, files)
	xmlFiles := make([]providerTestXMLFile, 0, len(files))
	metaFiles := make([]map[string]any, 0, len(files)+2)
	for _, file := range files {
		md5sum, sha1sum := providerTestChecksums(file.Content)
		xmlFiles = append(xmlFiles, providerTestXMLFile{
			Name: file.Path, Size: strconv.Itoa(len(file.Content)), MD5: md5sum, SHA1: sha1sum,
		})
		metaFiles = append(metaFiles, map[string]any{
			"name": file.Path, "format": providerTestFormatForPath(file.Path),
			"size": strconv.Itoa(len(file.Content)), "source": "original",
			"length": "120.5", "title": file.Path,
		})
	}
	filesXML := providerTestFilesXML(t, infoHash, xmlFiles)
	metaFiles = append(metaFiles,
		providerTestMetadataFile(id+"_files.xml", "Metadata", int64(len(filesXML))),
		providerTestMetadataFile(id+"_archive.torrent", "Archive BitTorrent", int64(len(torrentData))),
	)
	meta := map[string]any{
		"identifier":  id,
		"title":       "Test Item",
		"creator":     "Test Creator",
		"mediatype":   "audio",
		"date":        "2001-02-03",
		"publicdate":  "2001-02-03T00:00:00Z",
		"item_size":   "1000",
		"files_count": len(metaFiles),
	}
	if err := fixtureSetMetadata(fixture, id, meta, metaFiles); err != nil {
		t.Fatalf("set metadata: %v", err)
	}
	fixture.setDownload(id+"/"+id+"_files.xml", filesXML)
	fixture.setDownload(id+"/"+id+"_archive.torrent", torrentData)
	return infoHash
}

func fixtureSetMetadata(fixture *providerTestServer, id string, meta map[string]any, files []map[string]any) error {
	body := map[string]any{"metadata": meta, "files": files}
	data, err := json.Marshal(body)
	if err != nil {
		return err
	}
	fixture.setMetadata(id, data)
	return nil
}

// --- provider discovery tests ---------------------------------------------

func TestProviderSearchTolerantFieldsAndPaging(t *testing.T) {
	fixture, server := newProviderTestServer(t)
	fixture.setSearch(providerTestSearch{
		Total: 5,
		Docs: []map[string]any{
			{
				"identifier":             "itemone",
				"title":                  "One",
				"creator":                []any{"Alice", "Bob"},
				"year":                   "1999",
				"mediatype":              "audio",
				"collection":             []any{"audio_music", "etree"},
				"format":                 "FLAC",
				"item_size":              "1234",
				"files_count":            3,
				"access-restricted-item": "true",
			},
			{
				"identifier":  "itemtwo",
				"title":       []any{"Two"},
				"creator":     "Solo",
				"year":        2001,
				"collection":  "single",
				"format":      []any{"VBR MP3", "JPEG"},
				"item_size":   99,
				"files_count": "7",
				"dark":        true,
			},
			{
				"identifier": "itemthree",
				"title":      "Three",
				"year":       "not-a-year",
				"date":       "1984-03-02",
			},
			{
				"identifier": "itemfour",
				"title":      "Four",
				"format":     []any{"Archive BitTorrent"},
			},
			{
				"identifier": "itemfive",
				"title":      "Five",
			},
		},
	})
	provider := providerTestProvider(t, server, providerTestDefaultConfig())

	page, err := provider.Search(context.Background(), "mediatype:audio", "", 2)
	if err != nil {
		t.Fatalf("Search: %v", err)
	}
	if page.Total != 5 || len(page.Items) != 2 || page.NextCursor != "2" {
		t.Fatalf("page = total %d items %d cursor %q, want 5/2/2", page.Total, len(page.Items), page.NextCursor)
	}
	first := page.Items[0]
	if first.Identifier != "itemone" || first.Title != "One" || first.Creator != "Alice, Bob" {
		t.Fatalf("first summary = %+v", first)
	}
	if first.Year != 1999 || first.MediaType != "audio" || first.ItemSize != 1234 || first.FilesCount != 3 {
		t.Fatalf("first typed fields = %+v", first)
	}
	if len(first.Collections) != 2 || first.Collections[1] != "etree" || len(first.Formats) != 1 || first.Formats[0] != "FLAC" {
		t.Fatalf("first collections/formats = %+v", first)
	}
	if !first.Restricted {
		t.Fatalf("first restricted = false, want true")
	}
	second := page.Items[1]
	if second.Creator != "Solo" || second.Year != 2001 || !second.Dark {
		t.Fatalf("second summary = %+v", second)
	}
	if len(second.Collections) != 1 || second.Collections[0] != "single" || len(second.Formats) != 2 || second.FilesCount != 7 {
		t.Fatalf("second tolerant fields = %+v", second)
	}

	next, err := provider.Search(context.Background(), "mediatype:audio", page.NextCursor, 2)
	if err != nil {
		t.Fatalf("Search page 2: %v", err)
	}
	if len(next.Items) != 2 || next.Items[0].Identifier != "itemthree" || next.Items[1].Identifier != "itemfour" {
		t.Fatalf("page 2 items = %+v", next.Items)
	}
	if next.Items[0].Year != 1984 {
		t.Fatalf("year from date = %d, want 1984", next.Items[0].Year)
	}
	if next.Items[1].HasTorrent != true {
		t.Fatalf("format-derived torrent flag = false")
	}
	if next.NextCursor != "3" {
		t.Fatalf("page 2 next cursor = %q, want 3", next.NextCursor)
	}

	// Limit clamping and default: inspect the query the fixture actually got.
	if _, err := provider.Search(context.Background(), "", "", 500); err != nil {
		t.Fatalf("Search clamp: %v", err)
	}
	if _, err := provider.Search(context.Background(), "", "", 0); err != nil {
		t.Fatalf("Search default limit: %v", err)
	}
	var sawClamp, sawDefault bool
	for _, query := range fixture.searchQueries() {
		switch query.Get("rows") {
		case "100":
			sawClamp = true
		case "1":
			sawDefault = true
		}
		if len(query["fl[]"]) != len(archiveSearchFields) {
			t.Fatalf("fl[] fields = %v", query["fl[]"])
		}
		if query.Get("q") != "*:*" && query.Get("q") != "mediatype:audio" {
			t.Fatalf("unexpected q = %q", query.Get("q"))
		}
	}
	if !sawClamp {
		t.Fatalf("rows was not clamped to 100; queries = %+v", fixture.searchQueries())
	}
	if !sawDefault {
		t.Fatalf("rows was not clamped to 1; queries = %+v", fixture.searchQueries())
	}
}

func TestProviderSearchHTTP200ErrorBody(t *testing.T) {
	fixture, server := newProviderTestServer(t)
	fixture.setSearchRaw([]byte(`{"error":"invalid query syntax"}`))
	provider := providerTestProvider(t, server, providerTestDefaultConfig())
	_, err := provider.Search(context.Background(), "bad:", "", 10)
	if err == nil || !strings.Contains(err.Error(), "invalid query syntax") {
		t.Fatalf("Search error = %v, want error body text", err)
	}

	fixture.setSearchRaw([]byte(`{not json`))
	if _, err := provider.Search(context.Background(), "x", "", 10); err == nil {
		t.Fatal("expected decode error for malformed search response")
	}
}

func TestProviderGetItemTolerantMetadataAndTorrent(t *testing.T) {
	fixture, server := newProviderTestServer(t)
	const id = "testitem"

	flacContent := strings.Repeat("f", 20000)
	mp3Content := strings.Repeat("m", 3000)
	coverContent := strings.Repeat("c", 500)
	files := []providerTestTorrentFile{
		{Path: "01 Song.flac", Content: flacContent},
		{Path: "01 Song.mp3", Content: mp3Content},
		{Path: "cover.jpg", Content: coverContent},
	}
	torrentData, infoHash := providerTestTorrent(t, id, files)
	flacMD5, flacSHA1 := providerTestChecksums(flacContent)
	_, mp3SHA1 := providerTestChecksums(mp3Content)
	filesXML := providerTestFilesXML(t, infoHash, []providerTestXMLFile{
		{Name: "01 Song.flac", Size: "20000", MD5: flacMD5, SHA1: flacSHA1, CRC32: "deadbeef"},
		{Name: "01 Song.mp3", Size: "3000", SHA1: mp3SHA1},
		{Name: "cover.jpg", Size: "500"},
	})
	metaFiles := []map[string]any{
		{
			"name": "01 Song.flac", "format": "FLAC", "size": "20000", "source": "original",
			"title": "Song", "artist": "Artist", "album": "Album", "track": "1", "disc": "1/2",
			"length": "5:12", "bitrate": "1000",
		},
		{
			"name": "01 Song.mp3", "format": "320Kbps MP3", "size": "3000", "source": "derivative",
			"original": "01 Song.flac", "length": "312.5", "track": "1", "private": "false",
		},
		providerTestMetadataFile("cover.jpg", "JPEG", 500),
		providerTestMetadataFile(id+"_files.xml", "Metadata", int64(len(filesXML))),
		providerTestMetadataFile(id+"_archive.torrent", "Archive BitTorrent", int64(len(torrentData))),
	}
	meta := map[string]any{
		"identifier":             id,
		"title":                  "Test Album",
		"creator":                []any{"Alice", "Bob"},
		"collection":             []any{"audio_music", "etree"},
		"mediatype":              "audio",
		"date":                   "1997-05-01",
		"publicdate":             "1997-05-01T00:00:00Z",
		"licenseurl":             "https://creativecommons.org/licenses/by/4.0/",
		"rights":                 "Creative Commons",
		"item_size":              "25000",
		"files_count":            len(metaFiles),
		"access-restricted-item": "false",
	}
	fixture.setMetadata(id, providerTestMetadata(t, meta, metaFiles))
	fixture.setDownload(id+"/"+id+"_files.xml", filesXML)
	fixture.setDownload(id+"/"+id+"_archive.torrent", torrentData)

	provider := providerTestProvider(t, server, providerTestDefaultConfig())
	item, err := provider.GetItem(context.Background(), id)
	if err != nil {
		t.Fatalf("GetItem: %v", err)
	}
	if item.Identifier != id || item.Title != "Test Album" || item.Creator != "Alice, Bob" {
		t.Fatalf("item identity = %+v", item)
	}
	if item.Year != 1997 || item.MediaType != "audio" || item.Rights != "Creative Commons" {
		t.Fatalf("item typed fields = %+v", item)
	}
	if item.LicenceURL == "" || !strings.Contains(item.WatchURL, id) {
		t.Fatalf("licence/watch = %q/%q", item.LicenceURL, item.WatchURL)
	}
	if len(item.Collections) != 2 || item.ItemSize != 25000 || item.FilesCount != len(metaFiles) {
		t.Fatalf("collections/sizes = %+v", item)
	}
	if item.Restricted {
		t.Fatal("item unexpectedly restricted")
	}

	if !item.Torrent.Available || !item.Torrent.Valid || item.Torrent.Stale {
		t.Fatalf("torrent state = %+v", item.Torrent)
	}
	if item.Torrent.InfoHash != infoHash || item.Torrent.FileCount != 3 || item.Torrent.TotalBytes != 23500 {
		t.Fatalf("torrent summary = %+v", item.Torrent)
	}
	if len(item.Torrent.Trackers) != 2 || len(item.Torrent.Webseeds) != 1 {
		t.Fatalf("trackers/webseeds = %+v / %+v", item.Torrent.Trackers, item.Torrent.Webseeds)
	}
	wantOffsets := map[int]int64{0: 0, 1: 20000, 2: 23000}
	for _, torrentFile := range item.Torrent.Files {
		if wantOffsets[torrentFile.Index] != torrentFile.Offset {
			t.Fatalf("torrent file %d offset = %d, want %d", torrentFile.Index, torrentFile.Offset, wantOffsets[torrentFile.Index])
		}
	}
	if pieceLength := provider.torrentPieceLength(infoHash); pieceLength != 16*1024 {
		t.Fatalf("stored piece length = %d, want %d", pieceLength, 16*1024)
	}

	byName := map[string]File{}
	for _, file := range item.Files {
		byName[file.Name] = file
	}
	flac := byName["01 Song.flac"]
	if flac.Format != "FLAC" || flac.SizeBytes != 20000 || flac.MD5 != flacMD5 || flac.SHA1 != flacSHA1 {
		t.Fatalf("flac file = %+v", flac)
	}
	if flac.MimeType != "audio/flac" || flac.DurationMS != 312000 || flac.TrackNo != 1 || flac.DiscNo != 1 {
		t.Fatalf("flac metadata = %+v", flac)
	}
	if flac.Artist != "Artist" || flac.Album != "Album" || flac.Title != "Song" {
		t.Fatalf("flac tags = %+v", flac)
	}
	if flac.TorrentFileIndex != 0 || !flac.Seedable || flac.SeedabilityReason != "" {
		t.Fatalf("flac torrent mapping = %+v", flac)
	}
	mp3 := byName["01 Song.mp3"]
	if mp3.Format != "320Kbps MP3" || mp3.MimeType != "audio/mpeg" || mp3.DurationMS != 312500 {
		t.Fatalf("mp3 file = %+v", mp3)
	}
	if mp3.Source != "derivative" || mp3.Original != "01 Song.flac" || mp3.BitrateKbps != 320 {
		t.Fatalf("mp3 tags = %+v", mp3)
	}
	if mp3.TorrentFileIndex != 1 || !mp3.Seedable {
		t.Fatalf("mp3 torrent mapping = %+v", mp3)
	}
	cover := byName["cover.jpg"]
	if cover.TorrentFileIndex != 2 || !cover.Seedable || cover.MimeType != "image/jpeg" {
		t.Fatalf("cover mapping = %+v", cover)
	}
	for _, artifact := range []string{id + "_files.xml", id + "_archive.torrent"} {
		file := byName[artifact]
		if file.TorrentFileIndex != -1 || file.Seedable || file.SeedabilityReason != "not_in_torrent" {
			t.Fatalf("artifact %q mapping = %+v", artifact, file)
		}
	}
	if !item.Zip.Available || item.Zip.Kind != "compress" {
		t.Fatalf("zip info = %+v", item.Zip)
	}
	if len(item.Zip.Formats) != 2 || item.Zip.Formats[0] != "FLAC" || item.Zip.Formats[1] != "320Kbps MP3" {
		t.Fatalf("zip compress formats = %+v", item.Zip.Formats)
	}

	// The second call must be served from the in-memory cache.
	before := fixture.requestCount()
	if _, err := provider.GetItem(context.Background(), id); err != nil {
		t.Fatalf("cached GetItem: %v", err)
	}
	if after := fixture.requestCount(); after != before {
		t.Fatalf("cached GetItem made %d requests, want 0", after-before)
	}
}

func TestProviderGetItemStaleTorrent(t *testing.T) {
	fixture, server := newProviderTestServer(t)
	const id = "staleitem"
	files := []providerTestTorrentFile{
		{Path: "a1.flac", Content: strings.Repeat("a", 4000)},
		{Path: "a2.flac", Content: strings.Repeat("b", 4000)},
	}
	torrentData, _ := providerTestTorrent(t, id, files)
	filesXML := providerTestFilesXML(t, strings.Repeat("a", 40), []providerTestXMLFile{
		{Name: "a1.flac", Size: "4000"},
		{Name: "a2.flac", Size: "4000"},
	})
	metaFiles := []map[string]any{
		providerTestMetadataFile("a1.flac", "FLAC", 4000),
		providerTestMetadataFile("a2.flac", "FLAC", 4000),
		providerTestMetadataFile(id+"_files.xml", "Metadata", int64(len(filesXML))),
		providerTestMetadataFile(id+"_archive.torrent", "Archive BitTorrent", int64(len(torrentData))),
	}
	fixture.setMetadata(id, providerTestMetadata(t, map[string]any{"identifier": id, "title": "Stale", "mediatype": "audio"}, metaFiles))
	fixture.setDownload(id+"/"+id+"_files.xml", filesXML)
	fixture.setDownload(id+"/"+id+"_archive.torrent", torrentData)

	provider := providerTestProvider(t, server, providerTestDefaultConfig())
	item, err := provider.GetItem(context.Background(), id)
	if err != nil {
		t.Fatalf("GetItem: %v", err)
	}
	if !item.Torrent.Available || item.Torrent.Valid || !item.Torrent.Stale {
		t.Fatalf("torrent state = available %t valid %t stale %t", item.Torrent.Available, item.Torrent.Valid, item.Torrent.Stale)
	}
	for _, file := range item.Files {
		if file.Name == id+"_files.xml" || file.Name == id+"_archive.torrent" {
			continue
		}
		if file.Seedable || file.TorrentFileIndex != -1 || file.SeedabilityReason != "stale_torrent" {
			t.Fatalf("file %q seedability = %+v", file.Name, file)
		}
	}
}

func TestProviderGetItemMissingTorrentAndPrivateRestricted(t *testing.T) {
	fixture, server := newProviderTestServer(t)
	const id = "privateitem"
	metaFiles := []map[string]any{
		{"name": "a1.flac", "format": "FLAC", "size": "100", "private": "true"},
		{"name": "a2.flac", "format": "FLAC", "size": "100", "private": "true"},
	}
	meta := map[string]any{
		"identifier":             id,
		"title":                  "Private",
		"mediatype":              "audio",
		"access-restricted-item": "false",
	}
	fixture.setMetadata(id, providerTestMetadata(t, meta, metaFiles))

	provider := providerTestProvider(t, server, providerTestDefaultConfig())
	item, err := provider.GetItem(context.Background(), id)
	if err != nil {
		t.Fatalf("GetItem: %v", err)
	}
	if !item.Restricted {
		t.Fatal("item with all-private media must be restricted")
	}
	if item.Torrent.Available || item.Torrent.Valid {
		t.Fatalf("missing torrent state = %+v", item.Torrent)
	}
	if item.Zip.Available {
		t.Fatalf("private-only item must not offer compress ZIP, got %+v", item.Zip)
	}
	for _, file := range item.Files {
		if !file.Private || !file.Restricted {
			t.Fatalf("file %q private/restricted = %+v", file.Name, file)
		}
		if file.Seedable || file.SeedabilityReason != "private" {
			t.Fatalf("private file seedability = %+v", file)
		}
	}

	// Metadata-level restriction with a public uploader ZIP.
	const restrictedID = "restricteditem"
	restrictedMeta := map[string]any{
		"identifier":             restrictedID,
		"title":                  "Restricted",
		"access-restricted-item": "true",
	}
	restrictedFiles := []map[string]any{
		{"name": "album.zip", "format": "ZIP", "size": "100"},
	}
	fixture.setMetadata(restrictedID, providerTestMetadata(t, restrictedMeta, restrictedFiles))
	restricted, err := provider.GetItem(context.Background(), restrictedID)
	if err != nil {
		t.Fatalf("GetItem restricted: %v", err)
	}
	if !restricted.Restricted || !restricted.Files[0].Restricted {
		t.Fatalf("restricted item/files = %+v", restricted)
	}
	if !restricted.Zip.Available || restricted.Zip.Kind != "uploader" {
		t.Fatalf("uploader zip = %+v", restricted.Zip)
	}
}

func TestProviderGetItemFilesXMLUnavailable(t *testing.T) {
	fixture, server := newProviderTestServer(t)
	const id = "nofilesxml"
	content := strings.Repeat("x", 6000)
	torrentData, infoHash := providerTestTorrent(t, id, []providerTestTorrentFile{{Path: "a1.flac", Content: content}})
	metaFiles := []map[string]any{
		{"name": "a1.flac", "format": "FLAC", "size": "6000", "source": "original", "md5": strings.Repeat("b", 32)},
		providerTestMetadataFile(id+"_files.xml", "Metadata", 100),
		providerTestMetadataFile(id+"_archive.torrent", "Archive BitTorrent", int64(len(torrentData))),
	}
	fixture.setMetadata(id, providerTestMetadata(t, map[string]any{"identifier": id, "title": "NoXML", "mediatype": "audio"}, metaFiles))
	fixture.setDownload(id+"/"+id+"_archive.torrent", torrentData)
	fixture.failPath("/download/"+id+"/"+id+"_files.xml", http.StatusInternalServerError)

	provider := providerTestProvider(t, server, providerTestDefaultConfig())
	item, err := provider.GetItem(context.Background(), id)
	if err != nil {
		t.Fatalf("GetItem: %v", err)
	}
	if !item.Torrent.Valid || item.Torrent.Stale {
		t.Fatalf("torrent must stay valid without files.xml, got %+v", item.Torrent)
	}
	if item.Torrent.InfoHash != infoHash {
		t.Fatalf("infohash = %q, want %q", item.Torrent.InfoHash, infoHash)
	}
	if len(item.Files) == 0 || !item.Files[0].Seedable {
		t.Fatalf("file mapping without files.xml = %+v", item.Files)
	}
	if item.Files[0].MD5 != strings.Repeat("b", 32) {
		t.Fatalf("metadata md5 not preserved = %+v", item.Files[0])
	}
}

func TestProviderGetItemNotFoundAndInvalidInput(t *testing.T) {
	fixture, server := newProviderTestServer(t)
	fixture.setMetadata("emptyitem", []byte(`{}`))
	provider := providerTestProvider(t, server, providerTestDefaultConfig())

	if _, err := provider.GetItem(context.Background(), "emptyitem"); err == nil {
		t.Fatal("empty metadata object must be not-found")
	}
	for _, identifier := range []string{"", "abc", "-bad", "has/slash", "has space", strings.Repeat("a", 101)} {
		if _, err := provider.GetItem(context.Background(), identifier); err == nil {
			t.Fatalf("identifier %q must be rejected", identifier)
		}
	}
}

func TestProviderIdentifierAndURLEscaping(t *testing.T) {
	if !providerIdentifierRE.MatchString("testitem") || !providerIdentifierRE.MatchString("a2345") {
		t.Fatal("valid identifiers rejected")
	}
	for _, invalid := range []string{"", "abcd", "1abc", "-abcd", "ab/cd", "ab cd", "ab:cd", strings.Repeat("a", 101)} {
		if providerIdentifierRE.MatchString(invalid) {
			t.Fatalf("identifier %q must be invalid", invalid)
		}
	}
	if got := providerEscapePath("dir/a b#c?d%e.flac"); got != "dir/a%20b%23c%3Fd%25e.flac" {
		t.Fatalf("providerEscapePath = %q", got)
	}
	provider := &Provider{}
	if got := provider.downloadURL("testitem", "dir/a b.flac"); got != "https://archive.org/download/testitem/dir/a%20b.flac" {
		t.Fatalf("downloadURL = %q", got)
	}
	cases := map[string]string{
		"./a\\b.flac": "a/b.flac",
		"/a//b.flac":  "a/b.flac",
		"a/../b.flac": "b.flac",
		"A B.FLAC":    "a b.flac",
	}
	for input, want := range cases {
		if got := providerNormalizeName(input); got != want {
			t.Fatalf("providerNormalizeName(%q) = %q, want %q", input, got, want)
		}
	}
}

func TestProviderLengthParsing(t *testing.T) {
	cases := map[string]int64{
		"":          0,
		"892.71":    892710,
		"5:12":      312000,
		"1:02:03.5": 3723500,
		"1:2:3":     3723000,
		"0":         0,
		"bad":       0,
		"-5":        0,
		"1:bad":     0,
		"1:2:3:4":   0,
		" 7:44 ":    464000,
	}
	for input, want := range cases {
		if got := providerParseLengthMS(input); got != want {
			t.Fatalf("providerParseLengthMS(%q) = %d, want %d", input, got, want)
		}
	}
	if got := providerFormatBitrate("64Kbps MP3"); got != 64 {
		t.Fatalf("format bitrate = %d, want 64", got)
	}
	if got := providerFormatBitrate("VBR MP3"); got != 0 {
		t.Fatalf("VBR MP3 bitrate = %d, want 0", got)
	}
	if got := providerFormatBitrate("320Kbps MP3"); got != 320 {
		t.Fatalf("320Kbps MP3 bitrate = %d, want 320", got)
	}
	if got := providerMimeType("FLAC", "x.flac"); got != "audio/flac" {
		t.Fatalf("flac mime = %q", got)
	}
	if got := providerMimeType("Metadata", "item_files.xml"); got != "application/xml" {
		t.Fatalf("metadata mime = %q", got)
	}
}

// TestProviderFixturePublishItem guards the shared fixture helper used by the
// source-plan integration test.
func TestProviderFixturePublishItem(t *testing.T) {
	fixture, server := newProviderTestServer(t)
	const id = "fixtureitem"
	content := strings.Repeat("z", 500)
	infoHash := providerTestPublishItem(t, fixture, id, []providerTestTorrentFile{{Path: "01.flac", Content: content}})
	provider := providerTestProvider(t, server, providerTestDefaultConfig())
	item, err := provider.GetItem(context.Background(), id)
	if err != nil {
		t.Fatalf("GetItem: %v", err)
	}
	if item.Torrent.InfoHash != infoHash || !item.Torrent.Valid {
		t.Fatalf("published torrent = %+v", item.Torrent)
	}
	if len(item.Files) != 3 {
		t.Fatalf("files = %d, want 3", len(item.Files))
	}
	if !item.Zip.Available || item.Zip.Kind != "compress" {
		t.Fatalf("compress zip = %+v", item.Zip)
	}
}
