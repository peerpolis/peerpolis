package data

import (
	"context"
	"fmt"
	"io"
	"os"
	"path"
	"path/filepath"
	"strings"

	"github.com/anacrolix/torrent"
)

// SeedFile maps one archive torrent-relative path to a local file that already
// contains the exact bytes (library canonical file or retained ZIP).
type SeedFile struct {
	TorrentPath string
	LocalPath   string
	SizeBytes   int64
}

// SeedExternalFiles materializes the selected local files at their torrent
// paths in the external stream cache, creates sparse placeholders for the
// remaining torrent files, opens the public swarm and verifies local data so
// the daemon can seed the archive torrent reciprocally. Archive trackers are
// closed and the infohash is immutable; this only seeds bytes covered by the
// archive .torrent.
func (e *SwarmEngine) SeedExternalFiles(ctx context.Context, req ExternalTorrentRequest, files []SeedFile) error {
	if e == nil {
		return fmt.Errorf("seed external files: engine is nil")
	}
	if _, err := e.InspectExternalTorrent(ctx, req); err != nil {
		return fmt.Errorf("seed external files: inspect metainfo: %w", err)
	}
	parsed, err := e.parseExternalTorrentSpec(req)
	if err != nil {
		return err
	}
	mi, ok := e.loadDebridMetaInfo(parsed)
	if !ok || mi == nil {
		return fmt.Errorf("seed external files: verified metainfo is unavailable")
	}
	info, err := mi.UnmarshalInfo()
	if err != nil {
		return fmt.Errorf("seed external files: unmarshal info: %w", err)
	}
	cacheDir := filepath.Join(e.streamCacheDir, "external", parsed.requestedHash)
	if err := os.MkdirAll(cacheDir, 0o750); err != nil {
		return fmt.Errorf("seed external files: cache dir: %w", err)
	}
	local := make(map[string]SeedFile, len(files))
	for _, f := range files {
		rel := path.Clean(strings.TrimSpace(f.TorrentPath))
		if rel == "" || rel == "." || rel == ".." || path.IsAbs(rel) || strings.HasPrefix(rel, "../") {
			continue
		}
		local[rel] = f
	}
	for _, fi := range info.UpvertedFiles() {
		parts := fi.BestPath()
		if len(parts) == 0 {
			parts = []string{info.BestName()}
		}
		rel := path.Clean(strings.Join(parts, "/"))
		target := filepath.Join(cacheDir, filepath.FromSlash(rel))
		if err := os.MkdirAll(filepath.Dir(target), 0o750); err != nil {
			return err
		}
		sf, ok := local[rel]
		if !ok {
			// Sparse placeholder keeps the external storage path confined and allows
			// the torrent client to accept the file list; unheld pieces stay incomplete.
			if _, statErr := os.Stat(target); os.IsNotExist(statErr) {
				f, createErr := os.OpenFile(target, os.O_CREATE|os.O_WRONLY, 0o640)
				if createErr != nil {
					return createErr
				}
				_ = f.Truncate(fi.Length)
				_ = f.Close()
			}
			continue
		}
		if err := materializeSeedFile(sf.LocalPath, target, fi.Length); err != nil {
			return fmt.Errorf("seed external files: materialize %q: %w", rel, err)
		}
	}
	// Opening the stream initializes external storage and the public swarm. It
	// returns a loopback stream URL we do not need here.
	if _, err := e.OpenExternalPublicStream(ctx, req, 0); err != nil {
		return fmt.Errorf("seed external files: open public swarm: %w", err)
	}
	e.mu.Lock()
	es := e.lookupExternalSwarmLocked(parsed)
	var t *torrent.Torrent
	if es != nil {
		t = es.torrent
	}
	e.mu.Unlock()
	if t != nil {
		t.VerifyDataContext(ctx)
	}
	return nil
}

func materializeSeedFile(src, dst string, size int64) error {
	if cleanSrc, err := filepath.Abs(src); err == nil {
		if cleanDst, derr := filepath.Abs(dst); derr == nil && cleanSrc == cleanDst {
			return nil
		}
	}
	if err := os.Link(src, dst); err == nil {
		return nil
	}
	in, err := os.Open(src)
	if err != nil {
		return err
	}
	defer in.Close()
	out, err := os.OpenFile(dst, os.O_CREATE|os.O_TRUNC|os.O_WRONLY, 0o640)
	if err != nil {
		return err
	}
	defer out.Close()
	if size > 0 {
		_ = out.Truncate(size)
	}
	n, err := io.Copy(out, in)
	if err != nil {
		return err
	}
	if size > 0 && n != size {
		return fmt.Errorf("size mismatch: copied %d want %d", n, size)
	}
	return out.Sync()
}
