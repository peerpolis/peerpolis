package node

import (
	"context"
	"fmt"
	"io"
	"os"

	"github.com/peerpolis/peerpolis/internal/archive"
	"github.com/peerpolis/peerpolis/internal/data"
)

// archiveTorrentDownloader adapts SwarmEngine's external public swarm path to
// the archive service's torrent transport. It inspects verified metainfo, opens
// the selected file on publicClient (reciprocal seeding mandatory) and copies
// the file stream to the library staging path.
type archiveTorrentDownloader struct {
	engine *data.SwarmEngine
}

func (a *archiveTorrentDownloader) DownloadFile(ctx context.Context, infoHash string, metainfo []byte, trackers []string, fileIndex int, destPath string, progress func(done, total uint64)) (int64, error) {
	if a == nil || a.engine == nil {
		return 0, fmt.Errorf("archive torrent downloader: data plane unavailable")
	}
	req := data.ExternalTorrentRequest{InfoHash: infoHash, Trackers: append([]string(nil), trackers...), Metainfo: append([]byte(nil), metainfo...)}
	if _, err := a.engine.InspectExternalTorrent(ctx, req); err != nil {
		return 0, fmt.Errorf("archive torrent inspect: %w", err)
	}
	if _, err := a.engine.OpenExternalPublicStream(ctx, data.ExternalTorrentRequest{InfoHash: infoHash, Trackers: req.Trackers}, fileIndex); err != nil {
		return 0, fmt.Errorf("archive torrent open: %w", err)
	}
	reader, meta, err := a.engine.OpenExternalStreamReader(ctx, infoHash, fileIndex)
	if err != nil {
		return 0, fmt.Errorf("archive torrent reader: %w", err)
	}
	defer reader.Close()
	if err := os.MkdirAll(pathDir(destPath), 0o750); err != nil {
		return 0, err
	}
	f, err := os.OpenFile(destPath, os.O_CREATE|os.O_EXCL|os.O_WRONLY, 0o640)
	if err != nil {
		return 0, fmt.Errorf("archive torrent destination: %w", err)
	}
	written := uint64(0)
	buf := make([]byte, 256*1024)
	for {
		n, rerr := reader.Read(buf)
		if n > 0 {
			if _, werr := f.Write(buf[:n]); werr != nil {
				_ = f.Close()
				return 0, werr
			}
			written += uint64(n)
			if progress != nil {
				progress(written, uint64(meta.SizeBytes))
			}
		}
		if rerr == io.EOF {
			break
		}
		if rerr != nil {
			_ = f.Close()
			return 0, rerr
		}
		if err := ctx.Err(); err != nil {
			_ = f.Close()
			return 0, err
		}
	}
	if err := f.Sync(); err != nil {
		_ = f.Close()
		return 0, err
	}
	if err := f.Close(); err != nil {
		return 0, err
	}
	return int64(written), nil
}

func (a *archiveTorrentDownloader) SeedFiles(ctx context.Context, infoHash string, metainfo []byte, trackers []string, files []archive.SeedFile) error {
	if a == nil || a.engine == nil {
		return fmt.Errorf("archive torrent seeder: data plane unavailable")
	}
	seedFiles := make([]data.SeedFile, 0, len(files))
	for _, f := range files {
		seedFiles = append(seedFiles, data.SeedFile{TorrentPath: f.TorrentPath, LocalPath: f.LocalPath, SizeBytes: f.SizeBytes})
	}
	return a.engine.SeedExternalFiles(ctx, data.ExternalTorrentRequest{
		InfoHash: infoHash, Metainfo: append([]byte(nil), metainfo...), Trackers: append([]string(nil), trackers...),
	}, seedFiles)
}

func pathDir(p string) string {
	for i := len(p) - 1; i >= 0; i-- {
		if p[i] == '/' || p[i] == os.PathSeparator {
			return p[:i]
		}
	}
	return "."
}
