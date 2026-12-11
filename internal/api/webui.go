package api

import (
	"bytes"
	"crypto/sha256"
	"embed"
	"encoding/hex"
	"fmt"
	"net/http"
	"strings"
	"sync"
	"time"
)

//go:embed webui/*
var remoteWebUIFS embed.FS

type remoteUIAsset struct {
	data        []byte
	contentType string
	etag        string
}

var (
	remoteUIAssetsOnce sync.Once
	remoteUIAssets     map[string]*remoteUIAsset
	remoteUIAssetsErr  error
)

// loadRemoteUIAssets reads the embedded console once and precomputes ETags.
func loadRemoteUIAssets() (map[string]*remoteUIAsset, error) {
	remoteUIAssetsOnce.Do(func() {
		remoteUIAssets = make(map[string]*remoteUIAsset, 3)
		for _, name := range []string{"index.html", "app.js", "app.css"} {
			data, err := remoteWebUIFS.ReadFile("webui/" + name)
			if err != nil {
				remoteUIAssetsErr = fmt.Errorf("load embedded console asset %s: %w", name, err)
				return
			}
			sum := sha256.Sum256(data)
			remoteUIAssets[name] = &remoteUIAsset{
				data:        data,
				contentType: remoteAssetContentType(name),
				etag:        `"` + hex.EncodeToString(sum[:8]) + `"`,
			}
		}
	})
	return remoteUIAssets, remoteUIAssetsErr
}

func remoteAssetContentType(name string) string {
	switch {
	case strings.HasSuffix(name, ".html"):
		return "text/html; charset=utf-8"
	case strings.HasSuffix(name, ".js"):
		return "text/javascript; charset=utf-8"
	case strings.HasSuffix(name, ".css"):
		return "text/css; charset=utf-8"
	default:
		return "application/octet-stream"
	}
}

// serveUIIndex serves the single-page console shell.
func (s *RemoteServer) serveUIIndex(w http.ResponseWriter, r *http.Request) {
	s.serveUIAsset(w, r, "index.html")
}

// serveUIAsset serves one embedded asset with an ETag and cache policy. The
// shell is revalidated on every load; the static assets are immutable per build.
func (s *RemoteServer) serveUIAsset(w http.ResponseWriter, r *http.Request, name string) {
	if !requireRemoteMethod(w, r, http.MethodGet, http.MethodHead) {
		return
	}
	assets, err := loadRemoteUIAssets()
	if err != nil {
		writeRemoteError(w, r, http.StatusInternalServerError, remoteErrorCodeGeneric, "internal error")
		return
	}
	asset, ok := assets[name]
	if !ok {
		writeRemoteError(w, r, http.StatusNotFound, "not_found", "not found")
		return
	}
	w.Header().Set("Content-Type", asset.contentType)
	w.Header().Set("ETag", asset.etag)
	if name == "index.html" {
		w.Header().Set("Cache-Control", "no-cache")
	} else {
		w.Header().Set("Cache-Control", "public, max-age=300")
	}
	if match := strings.TrimSpace(r.Header.Get("If-None-Match")); match != "" && match == asset.etag {
		w.WriteHeader(http.StatusNotModified)
		return
	}
	http.ServeContent(w, r, name, time.Time{}, bytes.NewReader(asset.data))
}
