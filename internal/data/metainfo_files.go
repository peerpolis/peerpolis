package data

import (
	"bytes"
	"encoding/hex"
	"errors"
	"fmt"
	"os"
	"path"
	"path/filepath"
	"strings"

	"github.com/anacrolix/torrent/metainfo"
	infohash_v2 "github.com/anacrolix/torrent/types/infohash-v2"
	"github.com/peerpolis/peerpolis/internal/indexer"
)

const (
	// MaxVerifiedMetaInfoBytes bounds an externally supplied metainfo blob.
	MaxVerifiedMetaInfoBytes = 2 * 1024 * 1024
	// maxMetaInfoFiles bounds the number of file entries any caller may derive from one blob.
	maxMetaInfoFiles = 100_000
	// metaInfoMinPieceLength matches BEP 52's minimum piece size.
	metaInfoMinPieceLength = 16 * 1024
	// metaInfoMaxPieceLength is a defensive upper bound.
	metaInfoMaxPieceLength = 16 * 1024 * 1024
)

// MetaInfoFile is one file entry inside a hash-verified torrent metainfo.
// Index preserves the data plane's file index space (padding entries keep their
// index but are not returned).
type MetaInfoFile struct {
	Index     int32
	Path      string
	SizeBytes uint64
	MimeType  string
}

// VerifiedMetaInfo is the sanitized result of verifying and parsing a metainfo blob.
type VerifiedMetaInfo struct {
	// InfoHash is the requested identity (lowercase 40-hex v1 or 64-hex v2).
	InfoHash string
	// Name is the sanitized display name of the torrent.
	Name string
	// Files excludes padding entries but keeps their index slots.
	Files []MetaInfoFile
	// TotalBytes is the sum of all file lengths including padding.
	TotalBytes uint64
}

// VerifyMetaInfoFiles verifies raw against the requested info identity and
// extracts its ordered file list. The input is untrusted: the blob is size
// capped, hash verified, structurally bounded, its BEP 52 piece layers are
// validated, and every path is sanitized for display-only use.
func VerifyMetaInfoFiles(raw []byte, infoHash string) (*VerifiedMetaInfo, error) {
	hash := strings.ToLower(strings.TrimSpace(infoHash))
	if hash == "" {
		return nil, fmt.Errorf("%w: info_hash is required with metainfo", ErrInvalidExternalTorrent)
	}
	if len(raw) == 0 {
		return nil, fmt.Errorf("%w: empty metainfo", ErrInvalidExternalTorrent)
	}
	if len(raw) > MaxVerifiedMetaInfoBytes {
		return nil, fmt.Errorf("%w: metainfo too large", ErrInvalidExternalTorrent)
	}
	if len(hash) != 40 && len(hash) != 64 {
		return nil, fmt.Errorf("%w: invalid info_hash length", ErrInvalidExternalTorrent)
	}
	if _, err := hex.DecodeString(hash); err != nil {
		return nil, fmt.Errorf("%w: invalid info_hash", ErrInvalidExternalTorrent)
	}

	mi, err := metainfo.Load(bytes.NewReader(raw))
	if err != nil {
		return nil, fmt.Errorf("%w: malformed metainfo", ErrInvalidExternalTorrent)
	}
	switch len(hash) {
	case 40:
		if mi.HashInfoBytes().HexString() != hash {
			return nil, fmt.Errorf("%w: v1 info_hash mismatch", ErrInvalidExternalTorrent)
		}
	case 64:
		got := infohash_v2.HashBytes(mi.InfoBytes)
		if hex.EncodeToString(got[:]) != hash {
			return nil, fmt.Errorf("%w: v2 info_hash mismatch", ErrInvalidExternalTorrent)
		}
	}

	info, err := mi.UnmarshalInfo()
	if err != nil {
		return nil, fmt.Errorf("%w: malformed info dictionary", ErrInvalidExternalTorrent)
	}
	if info.PieceLength < metaInfoMinPieceLength || info.PieceLength > metaInfoMaxPieceLength {
		return nil, fmt.Errorf("%w: invalid piece length", ErrInvalidExternalTorrent)
	}
	files := info.UpvertedFiles()
	if len(files) == 0 || len(files) > maxMetaInfoFiles {
		return nil, fmt.Errorf("%w: invalid file count", ErrInvalidExternalTorrent)
	}
	var total int64
	out := make([]MetaInfoFile, 0, len(files))
	for i, fi := range files {
		if fi.Length < 0 {
			return nil, fmt.Errorf("%w: negative file length", ErrInvalidExternalTorrent)
		}
		total += fi.Length
		if isPaddingMetaInfoFile(fi) {
			continue
		}
		displayPath, err := sanitizeMetaInfoPath(fi.DisplayPath(&info))
		if err != nil {
			return nil, err
		}
		out = append(out, MetaInfoFile{
			Index:     int32(i),
			Path:      displayPath,
			SizeBytes: uint64(fi.Length),
			MimeType:  metaInfoMimeType(displayPath),
		})
	}
	if total <= 0 {
		return nil, fmt.Errorf("%w: empty torrent", ErrInvalidExternalTorrent)
	}
	if info.HasV2() {
		// BEP 52: every file larger than the piece size must carry a piece layer
		// whose Merkle root matches the file's pieces_root. anacrolix validates both.
		if err := metainfo.ValidatePieceLayers(mi.PieceLayers, &info.FileTree, info.PieceLength); err != nil {
			return nil, fmt.Errorf("%w: inconsistent v2 piece layers", ErrInvalidExternalTorrent)
		}
	}
	name, err := sanitizeMetaInfoPath(info.BestName())
	if err != nil {
		// A malformed display name is not a trust problem for the file list; fall
		// back to an empty name instead of rejecting an otherwise valid torrent.
		name = ""
	}
	return &VerifiedMetaInfo{
		InfoHash:   hash,
		Name:       name,
		Files:      out,
		TotalBytes: uint64(total),
	}, nil
}

func isPaddingMetaInfoFile(fi metainfo.FileInfo) bool {
	return strings.Contains(fi.Attr, "p")
}

// sanitizeMetaInfoPath converts an untrusted torrent-relative path into a clean
// display path. It never returns an absolute path, a parent traversal component,
// or control characters.
func sanitizeMetaInfoPath(raw string) (string, error) {
	p := strings.TrimSpace(raw)
	p = strings.ReplaceAll(p, "\\", "/")
	if p == "" {
		return "", nil
	}
	if strings.ContainsAny(p, "\x00\r\n\t") {
		return "", fmt.Errorf("%w: invalid path characters", ErrInvalidExternalTorrent)
	}
	p = strings.TrimLeft(p, "/")
	p = path.Clean(p)
	if p == "." || p == "" {
		return "", nil
	}
	if strings.HasPrefix(p, "../") || p == ".." || strings.Contains(p, "/../") {
		return "", fmt.Errorf("%w: unsafe metainfo path", ErrInvalidExternalTorrent)
	}
	if strings.HasPrefix(p, "/") {
		return "", fmt.Errorf("%w: absolute metainfo path", ErrInvalidExternalTorrent)
	}
	return p, nil
}

func metaInfoMimeType(displayPath string) string {
	return indexer.DetectMimeType(path.Base(displayPath))
}

// VerifyMetaInfoFiles is the engine-bound resolver used by the source service.
// It is pure (no network, no torrent registration).
func (e *SwarmEngine) VerifyMetaInfoFiles(raw []byte, infoHash string) (*VerifiedMetaInfo, error) {
	return VerifyMetaInfoFiles(raw, infoHash)
}

// saveVerifiedMetaInfo persists a verified metainfo blob to the manifests cache
// under the requested identity. It is the same convention the owner fill path
// uses, so loadDebridMetaInfo finds it for later offline ingestion.
func (e *SwarmEngine) saveVerifiedMetaInfo(infoHash string, raw []byte) error {
	hash := strings.ToLower(strings.TrimSpace(infoHash))
	if hash == "" || len(raw) == 0 {
		return errors.New("save verified metainfo: missing info_hash or data")
	}
	if e.manifestsDir == "" {
		return nil
	}
	target := filepath.Join(e.manifestsDir, hash+".torrent")
	file, err := os.OpenFile(target, os.O_WRONLY|os.O_CREATE|os.O_EXCL, 0o600)
	if err != nil {
		if errors.Is(err, os.ErrExist) {
			return nil
		}
		return fmt.Errorf("save verified metainfo: %w", err)
	}
	defer func() { _ = file.Close() }()
	if _, err := file.Write(raw); err != nil {
		return fmt.Errorf("save verified metainfo: %w", err)
	}
	return nil
}
