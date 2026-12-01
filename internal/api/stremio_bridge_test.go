package api

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/peerpolis/peerpolis/internal/storage"
	pbv1 "github.com/peerpolis/peerpolis/pkg/protocol/v1"
)

type mockStremioCatalog struct {
	records []storage.FileSearchRecord
}

func (m *mockStremioCatalog) ListMediaFiles(_ context.Context, mimePrefixes []string, limit, offset int) ([]storage.FileSearchRecord, error) {
	var out []storage.FileSearchRecord
	for _, rec := range m.records {
		if len(mimePrefixes) == 0 {
			out = append(out, rec)
			continue
		}
		for _, pfx := range mimePrefixes {
			if strings.HasPrefix(strings.ToLower(rec.MimeType), strings.ToLower(pfx)) {
				out = append(out, rec)
				break
			}
		}
	}
	if offset > 0 && offset < len(out) {
		out = out[offset:]
	} else if offset >= len(out) {
		return nil, nil
	}
	if limit > 0 && len(out) > limit {
		out = out[:limit]
	}
	return out, nil
}

func (m *mockStremioCatalog) SearchLocalFiles(_ context.Context, matchExpr string, mimeTypePrefix string, limit, _ int) ([]storage.FileSearchRecord, error) {
	// Simple token substring check for unit tests (real FTS5 is exercised in integration tests).
	needle := strings.ToLower(strings.NewReplacer(`"`, "", `*`, "").Replace(matchExpr))
	var out []storage.FileSearchRecord
	for _, rec := range m.records {
		if mimeTypePrefix != "" && !strings.HasPrefix(strings.ToLower(rec.MimeType), strings.ToLower(mimeTypePrefix)) {
			continue
		}
		hay := strings.ToLower(rec.FileName + " " + rec.RelativePath + " " + rec.Tags["title"] + " " + rec.Tags["imdb_id"])
		matched := true
		for _, tok := range strings.Fields(needle) {
			if !strings.Contains(hay, tok) {
				matched = false
				break
			}
		}
		if matched {
			out = append(out, rec)
		}
	}
	if limit > 0 && len(out) > limit {
		out = out[:limit]
	}
	return out, nil
}

func (m *mockStremioCatalog) GetCatalogFile(_ context.Context, groupID string, piecesRoot []byte) (*storage.FileSearchRecord, error) {
	for i := range m.records {
		if m.records[i].GroupID == groupID && bytes.Equal(m.records[i].PiecesRoot, piecesRoot) {
			cp := m.records[i]
			return &cp, nil
		}
	}
	return nil, storage.ErrNotFound
}

func (m *mockStremioCatalog) ListByPiecesRoot(_ context.Context, piecesRoot []byte) ([]storage.FileSearchRecord, error) {
	var out []storage.FileSearchRecord
	for _, rec := range m.records {
		if bytes.Equal(rec.PiecesRoot, piecesRoot) {
			out = append(out, rec)
		}
	}
	return out, nil
}

func TestStremioBridge_AuthCORSAndEndpoints(t *testing.T) {
	movieRoot := sha256.Sum256([]byte("movie-fixture"))
	seriesRoot := sha256.Sum256([]byte("series-fixture"))
	audioRoot := sha256.Sum256([]byte("audio-fixture"))
	docRoot := sha256.Sum256([]byte("doc-fixture"))

	cat := &mockStremioCatalog{
		records: []storage.FileSearchRecord{
			{
				GroupID:         "grp-cinema",
				GroupName:       "Cinema Club",
				ManifestID:      "m-movie",
				SwarmVisibility: pbv1.SwarmVisibility_SWARM_VISIBILITY_ISOLATED,
				PiecesRoot:      movieRoot[:],
				RelativePath:    "Big.Buck.Bunny.2008.mp4",
				FileName:        "Big.Buck.Bunny.2008.mp4",
				SizeBytes:       128 << 20,
				MimeType:        "video/mp4",
				Tags:            map[string]string{"title": "Big Buck Bunny", "imdb_id": "tt1254207"},
			},
			{
				GroupID:         "grp-cinema",
				GroupName:       "Cinema Club",
				ManifestID:      "m-series",
				SwarmVisibility: pbv1.SwarmVisibility_SWARM_VISIBILITY_ISOLATED,
				PiecesRoot:      seriesRoot[:],
				RelativePath:    "Show.S01E02.mkv",
				FileName:        "Show.S01E02.mkv",
				SizeBytes:       256 << 20,
				MimeType:        "video/x-matroska",
				Tags:            map[string]string{"imdb_id": "tt9999999"},
			},
			{
				GroupID:         "grp-music",
				GroupName:       "Jazz Vault",
				ManifestID:      "m-audio",
				SwarmVisibility: pbv1.SwarmVisibility_SWARM_VISIBILITY_HYBRID_RECIPROCAL,
				PiecesRoot:      audioRoot[:],
				RelativePath:    "SoWhat.flac",
				FileName:        "SoWhat.flac",
				SizeBytes:       40 << 20,
				MimeType:        "audio/flac",
				Tags:            map[string]string{"artist": "Miles Davis", "title": "So What"},
			},
			{
				GroupID:         "grp-cinema",
				GroupName:       "Cinema Club",
				ManifestID:      "m-doc",
				SwarmVisibility: pbv1.SwarmVisibility_SWARM_VISIBILITY_ISOLATED,
				PiecesRoot:      docRoot[:],
				RelativePath:    "notes.txt",
				FileName:        "notes.txt",
				SizeBytes:       512,
				MimeType:        "text/plain",
			},
		},
	}

	// 1. Disabled bridge returns 404.
	disabledBridge, err := NewStremioBridge(cat, StremioBridgeConfig{Enabled: false})
	if err != nil {
		t.Fatalf("NewStremioBridge disabled: %v", err)
	}
	if disabledBridge.Enabled() || disabledBridge.ManifestURL() != "" {
		t.Fatalf("disabled bridge should report enabled=false and empty manifest URL")
	}
	rec404 := httptest.NewRecorder()
	disabledBridge.ServeHTTP(rec404, httptest.NewRequest(http.MethodGet, "/stremio/anything/manifest.json", nil))
	if rec404.Code != http.StatusNotFound {
		t.Fatalf("disabled bridge status=%d, want 404", rec404.Code)
	}

	// 2. Enabled bridge with auto-generated high-entropy token.
	bridge, err := NewStremioBridge(cat, StremioBridgeConfig{
		Enabled: true,
		BaseURL: "http://127.0.0.1:17420",
	})
	if err != nil {
		t.Fatalf("NewStremioBridge enabled: %v", err)
	}
	if !bridge.Enabled() || len(bridge.token) < 64 {
		t.Fatalf("expected auto-generated 64-char hex token, got len=%d", len(bridge.token))
	}
	tok := bridge.token

	// 3. Missing token -> 401; wrong token -> 403; traversal -> 400.
	cases := []struct {
		name string
		path string
		want int
	}{
		{"missing token manifest", "/stremio/manifest.json", http.StatusUnauthorized},
		{"missing token catalog", "/stremio/catalog/movie/peerpolis-movies.json", http.StatusUnauthorized},
		{"wrong token manifest", "/stremio/wrong-token-123/manifest.json", http.StatusForbidden},
		{"path traversal", "/stremio/" + tok + "/stream/movie/..%2f..%2fetc.json", http.StatusBadRequest},
	}
	for _, tc := range cases {
		rec := httptest.NewRecorder()
		bridge.ServeHTTP(rec, httptest.NewRequest(http.MethodGet, tc.path, nil))
		if rec.Code != tc.want {
			t.Errorf("%s: status=%d, want %d", tc.name, rec.Code, tc.want)
		}
	}

	// 4. Manifest JSON + loopback CORS header.
	recMan := httptest.NewRecorder()
	bridge.ServeHTTP(recMan, httptest.NewRequest(http.MethodGet, "/stremio/"+tok+"/manifest.json", nil))
	if recMan.Code != http.StatusOK {
		t.Fatalf("manifest status=%d, want 200", recMan.Code)
	}
	if recMan.Header().Get("Access-Control-Allow-Origin") != "*" {
		t.Fatalf("expected CORS *, got %q", recMan.Header().Get("Access-Control-Allow-Origin"))
	}
	var man stremioManifest
	if err := json.Unmarshal(recMan.Body.Bytes(), &man); err != nil {
		t.Fatalf("unmarshal manifest: %v", err)
	}
	if man.ID != stremioAddonID || len(man.Resources) != 2 || len(man.Types) != 3 {
		t.Fatalf("unexpected manifest payload: %+v", man)
	}

	// 5. Catalog browse & search filtering (excludes notes.txt, separates movie vs series vs other).
	recCat := httptest.NewRecorder()
	bridge.ServeHTTP(recCat, httptest.NewRequest(http.MethodGet, "/stremio/"+tok+"/catalog/movie/peerpolis-movies.json", nil))
	if recCat.Code != http.StatusOK {
		t.Fatalf("catalog movie status=%d", recCat.Code)
	}
	var catResp stremioCatalogResponse
	if err := json.Unmarshal(recCat.Body.Bytes(), &catResp); err != nil {
		t.Fatalf("unmarshal catalog: %v", err)
	}
	if len(catResp.Metas) != 1 || catResp.Metas[0].Name != "Big Buck Bunny" {
		t.Fatalf("expected only Big Buck Bunny in movie catalog, got %+v", catResp.Metas)
	}

	recSearch := httptest.NewRecorder()
	bridge.ServeHTTP(recSearch, httptest.NewRequest(http.MethodGet, "/stremio/"+tok+"/catalog/other/peerpolis-media/search=So%20What.json", nil))
	if recSearch.Code != http.StatusOK {
		t.Fatalf("catalog search status=%d", recSearch.Code)
	}
	var searchResp stremioCatalogResponse
	if err := json.Unmarshal(recSearch.Body.Bytes(), &searchResp); err != nil {
		t.Fatalf("unmarshal search catalog: %v", err)
	}
	if len(searchResp.Metas) != 1 || searchResp.Metas[0].Name != "Miles Davis - So What" {
		t.Fatalf("expected So What in search catalog, got %+v", searchResp.Metas)
	}

	// 6. Stream resolution by canonical pp: ID, raw pieces_root, and IMDb ID with season:episode.
	movieRootHex := hex.EncodeToString(movieRoot[:])
	wantMovieURL := "http://127.0.0.1:17420/stream/grp-cinema/" + movieRootHex

	for _, streamPath := range []string{
		"/stremio/" + tok + "/stream/movie/" + BuildStremioItemID("grp-cinema", movieRootHex) + ".json",
		"/stremio/" + tok + "/stream/movie/" + movieRootHex + ".json",
		"/stremio/" + tok + "/stream/movie/tt1254207.json",
	} {
		recSt := httptest.NewRecorder()
		bridge.ServeHTTP(recSt, httptest.NewRequest(http.MethodGet, streamPath, nil))
		if recSt.Code != http.StatusOK {
			t.Fatalf("stream %s status=%d", streamPath, recSt.Code)
		}
		var stResp stremioStreamResponse
		if err := json.Unmarshal(recSt.Body.Bytes(), &stResp); err != nil {
			t.Fatalf("unmarshal stream %s: %v", streamPath, err)
		}
		if len(stResp.Streams) != 1 || stResp.Streams[0].URL != wantMovieURL {
			t.Fatalf("stream %s got %+v, want URL %s", streamPath, stResp.Streams, wantMovieURL)
		}
		if !strings.Contains(stResp.Streams[0].Title, "Cinema Club") || !strings.Contains(stResp.Streams[0].Title, "SWARM_VISIBILITY_ISOLATED") {
			t.Fatalf("stream %s missing group/visibility metadata: %q", streamPath, stResp.Streams[0].Title)
		}
	}

	// Series IMDb with S01E02 match.
	recSeries := httptest.NewRecorder()
	bridge.ServeHTTP(recSeries, httptest.NewRequest(http.MethodGet, "/stremio/"+tok+"/stream/series/tt9999999:1:2.json", nil))
	if recSeries.Code != http.StatusOK {
		t.Fatalf("series stream status=%d", recSeries.Code)
	}
	var serResp stremioStreamResponse
	if err := json.Unmarshal(recSeries.Body.Bytes(), &serResp); err != nil {
		t.Fatalf("unmarshal series stream: %v", err)
	}
	if len(serResp.Streams) != 1 || !strings.HasSuffix(serResp.Streams[0].URL, hex.EncodeToString(seriesRoot[:])) {
		t.Fatalf("unexpected series stream match: %+v", serResp.Streams)
	}

	// 7. Non-loopback HTTPStreamServer refuses attaching StremioBridge.
	nonLoopSrv, err := NewHTTPStreamServer(&mockStreamOpener{}, HTTPStreamConfig{
		ListenAddr:       "127.0.0.1:0",
		AllowNonLoopback: true,
	})
	if err != nil {
		t.Fatalf("NewHTTPStreamServer: %v", err)
	}
	defer func() { _ = nonLoopSrv.Shutdown(context.Background()) }()
	if err := nonLoopSrv.AttachStremioBridge(bridge); !errors.Is(err, ErrStremioNonLoopbackForbidden) {
		t.Fatalf("expected ErrStremioNonLoopbackForbidden, got %v", err)
	}
}
