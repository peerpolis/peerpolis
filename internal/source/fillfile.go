package source

import (
	"errors"
	"os"
	"path/filepath"
	"strings"

	"github.com/peerpolis/peerpolis/internal/data"
	pbv1 "github.com/peerpolis/peerpolis/pkg/protocol/v1"
)

// fillMeta is the daemon-resolved file identity for one fill. When Source is
// NONE the daemon has no usable metainfo, and the owner client must either
// obtain one (InspectExternalTorrent with metainfo) or decline the fill.
type fillMeta struct {
	Source         pbv1.DebridSourceMetadataSource
	FilePath       string
	FileSize       uint64
	MimeType       string
	Files          []*pbv1.DebridSourceFile
	FilesTruncated bool
}

// MetaInfoResolver verifies hash-verified metainfo and returns its ordered file
// list using the data plane's file index space. It is implemented by the data
// plane (internal/data) and wired in pkg/node.
type MetaInfoResolver interface {
	VerifyMetaInfoFiles(raw []byte, infoHash string) (*data.VerifiedMetaInfo, error)
}

// resolveFillMeta resolves (info_hash, file_index) from hash-verified metainfo
// the daemon already holds: the requester-supplied blob first, then the
// manifests cache written by earlier fills or by InspectExternalTorrent.
// Resolution errors for available metainfo (out-of-range index, parse failure)
// are returned so the request can be rejected with INVALID_METAINFO.
func (s *Service) resolveFillMeta(infoHash string, fileIndex int32, reqMetainfo []byte) (fillMeta, error) {
	out := fillMeta{Source: pbv1.DebridSourceMetadataSource_DEBRID_SOURCE_METADATA_SOURCE_NONE}
	if s == nil || s.deps.MetaInfo == nil {
		return out, nil
	}
	if len(reqMetainfo) > 0 {
		verified, err := s.deps.MetaInfo.VerifyMetaInfoFiles(reqMetainfo, infoHash)
		if err != nil {
			return out, err
		}
		meta, ok := fillMetaFromVerified(verified, fileIndex, pbv1.DebridSourceMetadataSource_DEBRID_SOURCE_METADATA_SOURCE_REQUEST)
		if !ok {
			return out, errors.New("requested file index is not in the supplied metainfo")
		}
		return meta, nil
	}
	raw, err := s.readCachedMetainfo(infoHash)
	if err != nil || len(raw) == 0 {
		return out, nil
	}
	verified, verr := s.deps.MetaInfo.VerifyMetaInfoFiles(raw, infoHash)
	if verr != nil {
		// A corrupted or mismatched cache entry is ignored (never used to serve).
		return out, nil
	}
	meta, ok := fillMetaFromVerified(verified, fileIndex, pbv1.DebridSourceMetadataSource_DEBRID_SOURCE_METADATA_SOURCE_MANIFEST_CACHE)
	if !ok {
		return out, nil
	}
	return meta, nil
}

// readCachedMetainfo reads <ManifestsDir>/<info_hash>.torrent if present.
func (s *Service) readCachedMetainfo(infoHash string) ([]byte, error) {
	dir := strings.TrimSpace(s.deps.ManifestsDir)
	hash := strings.ToLower(strings.TrimSpace(infoHash))
	if dir == "" || hash == "" {
		return nil, os.ErrNotExist
	}
	raw, err := os.ReadFile(filepath.Join(dir, hash+".torrent"))
	if err != nil {
		return nil, err
	}
	if len(raw) > maxMetainfoBytes {
		return nil, errors.New("cached metainfo too large")
	}
	return raw, nil
}

func fillMetaFromVerified(verified *data.VerifiedMetaInfo, fileIndex int32, src pbv1.DebridSourceMetadataSource) (fillMeta, bool) {
	out := fillMeta{Source: src}
	found := false
	for _, f := range verified.Files {
		if f.Index == fileIndex {
			out.FilePath = f.Path
			out.FileSize = f.SizeBytes
			out.MimeType = f.MimeType
			found = true
			break
		}
	}
	if !found {
		return out, false
	}
	// Build the bounded file summary for the owner client.
	total := 0
	for _, f := range verified.Files {
		if len(out.Files) >= maxFillFiles || total+len(f.Path)+32 > maxFillFileBytes {
			out.FilesTruncated = true
			break
		}
		total += len(f.Path) + 32
		out.Files = append(out.Files, &pbv1.DebridSourceFile{
			FileIndex: f.Index,
			Path:      f.Path,
			SizeBytes: f.SizeBytes,
		})
	}
	return out, true
}
