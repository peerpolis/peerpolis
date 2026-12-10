package archive

import (
	"archive/zip"
	"context"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"strings"

	"github.com/peerpolis/peerpolis/internal/httpsource"
)

// Core M31.1: read a remote ZIP through its central directory only and fetch the
// selected members with HTTP Range. The reader reuses the M20 ZIP caps and name
// sanitizer; encrypted entries and unsupported compression methods are rejected
// before any member byte is fetched.

var (
	// ErrZipRangeUnsupported reports that the server does not honor Range.
	ErrZipRangeUnsupported = errors.New("zip_range_unsupported")
	// ErrZipRangeCentralDirInvalid reports an unreadable or oversized directory.
	ErrZipRangeCentralDirInvalid = errors.New("zip_range_central_dir_invalid")
	// ErrZipRangeTooLarge reports that the archive exceeds the entry/size caps.
	ErrZipRangeTooLarge = errors.New("zip_range_too_large")
	// ErrZipMemberNotFound reports an unknown member name.
	ErrZipMemberNotFound = errors.New("zip_member_not_found")
	// ErrZipMemberEncrypted reports an encrypted member.
	ErrZipMemberEncrypted = errors.New("zip_member_encrypted")
	// ErrZipMemberUnsupportedMethod reports an unsupported compression method.
	ErrZipMemberUnsupportedMethod = errors.New("zip_member_unsupported_method")
	// ErrZipMemberChecksumMismatch reports a CRC failure on a fully read member.
	ErrZipMemberChecksumMismatch = errors.New("zip_member_checksum_mismatch")
)

// ZipRangeMember is one central-directory entry.
type ZipRangeMember struct {
	Name            string
	SizeBytes       int64
	CompressedBytes int64
	Method          uint16
}

// ZipRange is an open remote ZIP.
type ZipRange struct {
	reader  *httpsource.RangeReaderAt
	zip     *zip.Reader
	caps    ExtractOptions
	members []ZipRangeMember
	files   map[string]*zip.File
}

// OpenZipRange reads the EOCD and central directory with bounded Range requests.
// pass the same caps used by local extraction (DefaultExtractOptions is the norm).
func OpenZipRange(ctx context.Context, fetcher httpsource.RangeFetcher, rawURL string, size int64, opts httpsource.RangeReaderOptions, caps ExtractOptions) (*ZipRange, error) {
	if size <= 0 {
		return nil, fmt.Errorf("%w: empty archive", ErrZipRangeCentralDirInvalid)
	}
	normalized, err := zipNormalizeExtractOptions(caps)
	if err != nil {
		return nil, err
	}
	reader, err := httpsource.NewRangeReaderAt(ctx, fetcher, rawURL, size, opts)
	if err != nil {
		return nil, err
	}
	zr, err := zip.NewReader(reader, size)
	if err != nil {
		_ = reader.Close()
		if errors.Is(err, httpsource.ErrRangeUnsupported) {
			return nil, fmt.Errorf("%w: %v", ErrZipRangeUnsupported, err)
		}
		return nil, fmt.Errorf("%w: %v", ErrZipRangeCentralDirInvalid, err)
	}
	out := &ZipRange{reader: reader, zip: zr, caps: normalized, files: make(map[string]*zip.File, len(zr.File))}
	var total int64
	for _, f := range zr.File {
		if f.FileInfo().IsDir() {
			continue
		}
		name, isDir, nerr := zipSanitizeEntryName(f.Name, normalized.MaxDepth)
		if nerr != nil || isDir {
			continue
		}
		if f.UncompressedSize64 > uint64(normalized.MaxFileBytes) {
			_ = reader.Close()
			return nil, fmt.Errorf("%w: member %q", ErrZipRangeTooLarge, name)
		}
		total += int64(f.UncompressedSize64)
		if total > normalized.MaxTotalBytes {
			_ = reader.Close()
			return nil, fmt.Errorf("%w: total size", ErrZipRangeTooLarge)
		}
		out.members = append(out.members, ZipRangeMember{
			Name:            name,
			SizeBytes:       int64(f.UncompressedSize64),
			CompressedBytes: int64(f.CompressedSize64),
			Method:          f.Method,
		})
		out.files[name] = f
	}
	if len(out.members) > normalized.MaxEntries {
		_ = reader.Close()
		return nil, fmt.Errorf("%w: too many entries", ErrZipRangeTooLarge)
	}
	return out, nil
}

// Members returns the sanitized regular-file entries in directory order.
func (z *ZipRange) Members() []ZipRangeMember { return append([]ZipRangeMember(nil), z.members...) }

// Stats exposes the range reader counters (requests/bytes/cache hits).
func (z *ZipRange) Stats() httpsource.RangeReaderStats { return z.reader.Stats() }

// OpenMember validates and opens one member for streaming. The caller must read to
// EOF (CRC is verified by archive/zip) and close it.
func (z *ZipRange) OpenMember(name string) (io.ReadCloser, error) {
	if z == nil {
		return nil, errors.New("archive: nil zip range")
	}
	clean := strings.TrimSpace(name)
	if !strings.HasPrefix(clean, "/") {
		clean = strings.TrimPrefix(clean, "./")
	}
	f, ok := z.files[clean]
	if !ok {
		if f, ok = z.files[name]; !ok {
			return nil, fmt.Errorf("%w: %q", ErrZipMemberNotFound, name)
		}
	}
	if f.Flags&0x1 != 0 {
		return nil, fmt.Errorf("%w: %q", ErrZipMemberEncrypted, name)
	}
	switch f.Method {
	case zip.Store, zip.Deflate:
	default:
		return nil, fmt.Errorf("%w: %d", ErrZipMemberUnsupportedMethod, f.Method)
	}
	return f.Open()
}

// FetchMember streams one member into dst, enforcing the per-file cap and CRC.
func (z *ZipRange) FetchMember(ctx context.Context, name, dst string) (ZipRangeMember, error) {
	rc, err := z.OpenMember(name)
	if err != nil {
		return ZipRangeMember{}, err
	}
	defer func() { _ = rc.Close() }()
	if err := ctx.Err(); err != nil {
		return ZipRangeMember{}, err
	}
	if err := os.MkdirAll(filepath.Dir(dst), 0o750); err != nil {
		return ZipRangeMember{}, err
	}
	out, err := os.OpenFile(dst, os.O_CREATE|os.O_TRUNC|os.O_WRONLY, 0o640)
	if err != nil {
		return ZipRangeMember{}, err
	}
	written, cerr := io.Copy(out, io.LimitReader(rc, z.caps.MaxFileBytes+1))
	closeErr := out.Close()
	if cerr != nil {
		_ = os.Remove(dst)
		if errors.Is(cerr, zip.ErrChecksum) {
			return ZipRangeMember{}, fmt.Errorf("%w: %q", ErrZipMemberChecksumMismatch, name)
		}
		return ZipRangeMember{}, cerr
	}
	if closeErr != nil {
		_ = os.Remove(dst)
		return ZipRangeMember{}, closeErr
	}
	if written > z.caps.MaxFileBytes {
		_ = os.Remove(dst)
		return ZipRangeMember{}, fmt.Errorf("%w: %q", ErrZipRangeTooLarge, name)
	}
	for _, m := range z.members {
		if m.Name == name {
			return m, nil
		}
	}
	return ZipRangeMember{}, fmt.Errorf("%w: %q", ErrZipMemberNotFound, name)
}

// Close releases the range reader.
func (z *ZipRange) Close() error {
	if z == nil || z.reader == nil {
		return nil
	}
	return z.reader.Close()
}
