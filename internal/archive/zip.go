package archive

import (
	"archive/zip"
	"context"
	"errors"
	"fmt"
	"hash/crc32"
	"io"
	"math"
	"os"
	"path"
	"path/filepath"
	"sort"
	"strings"
	"unicode/utf8"
)

// Default extraction limits. The defaults are deliberately conservative for a
// media-generic archive.org ZIP: one album/movie worth of audio or video, a
// bounded number of entries, and a modest central-directory budget. Callers
// that need different limits pass their own ExtractOptions.
const (
	zipDefaultMaxEntries               = 5000
	zipDefaultMaxFileBytes       int64 = 8 << 30  // 8 GiB, matches archive.max_file_bytes
	zipDefaultMaxTotalBytes      int64 = 40 << 30 // 40 GiB, matches archive.max_album_bytes
	zipDefaultMaxRatio                 = 100.0
	zipDefaultMaxCentralDirBytes       = 32 << 20
	zipDefaultMaxDepth                 = 8

	// zipMaxWarnings bounds the non-fatal warning list so a hostile archive
	// cannot grow the in-memory result without bound.
	zipMaxWarnings = 64
	// zipCopyBuffer is the streaming chunk size used while extracting entries.
	zipCopyBuffer = 32 << 10
)

// Sentinel errors returned (wrapped) by ExtractZIP. Callers can classify a
// failed extraction with errors.Is without parsing error strings.
var (
	// ErrZipInvalidPath reports that zipPath is not a readable regular file.
	ErrZipInvalidPath = errors.New("archive: invalid ZIP source")
	// ErrZipUnsafeDestination reports an unusable or unsafe destDir (relative,
	// filesystem root, symlink, non-directory, or an escaping entry path).
	ErrZipUnsafeDestination = errors.New("archive: unsafe ZIP extraction destination")
	// ErrZipTooManyEntries reports that the archive exceeds MaxEntries.
	ErrZipTooManyEntries = errors.New("archive: ZIP entry count exceeds cap")
	// ErrZipCentralDirTooLarge reports that the estimated central directory
	// footprint exceeds MaxCentralDirBytes.
	ErrZipCentralDirTooLarge = errors.New("archive: ZIP central directory exceeds cap")
	// ErrZipUnsafeEntry reports an entry that could escape the extraction root
	// or is otherwise unsafe to materialize (traversal, absolute/backslash/
	// drive-letter names, control characters, symlinks/devices, duplicates).
	ErrZipUnsafeEntry = errors.New("archive: ZIP contains an unsafe entry")
	// ErrZipEntryTooLarge reports that a declared entry size exceeds MaxFileBytes.
	ErrZipEntryTooLarge = errors.New("archive: ZIP entry exceeds per-file cap")
	// ErrZipTotalTooLarge reports that the declared or actually written bytes
	// exceed MaxTotalBytes.
	ErrZipTotalTooLarge = errors.New("archive: ZIP contents exceed total cap")
	// ErrZipCompressionBomb reports that an entry's declared
	// uncompressed/compressed ratio exceeds MaxCompressionRatio.
	ErrZipCompressionBomb = errors.New("archive: ZIP entry compression ratio exceeds cap")
	// ErrZipSizeMismatch reports that an entry's actual streamed size does not
	// match the size declared in the central directory.
	ErrZipSizeMismatch = errors.New("archive: ZIP entry size mismatch")
	// ErrZipChecksum reports that an entry's CRC32 does not match its content.
	ErrZipChecksum = errors.New("archive: ZIP entry checksum mismatch")
)

// ExtractOptions bounds a media-generic ZIP extraction. Zero numeric fields are
// replaced by DefaultExtractOptions values; negative fields are rejected.
type ExtractOptions struct {
	// MaxEntries caps the number of central-directory entries (files and
	// directory entries) considered.
	MaxEntries int
	// MaxFileBytes caps each entry's declared uncompressed size.
	MaxFileBytes int64
	// MaxTotalBytes caps the sum of declared and actually written bytes.
	MaxTotalBytes int64
	// MaxCompressionRatio rejects entries whose declared
	// uncompressed/compressed ratio exceeds it (ZIP-bomb defense); it must be
	// at least 1.
	MaxCompressionRatio float64
	// MaxCentralDirBytes caps the estimated central-directory footprint.
	// archive/zip does not expose the exact central-directory byte size, so the
	// extractor uses a lower-bound estimate (fixed central header plus name and
	// comment per entry). The downloaded archive size itself is bounded by the
	// HTTP downloader's size cap.
	MaxCentralDirBytes int64
	// MaxDepth caps the number of path components in a relative entry name.
	MaxDepth int
	// MediaOnly restricts extraction to known audio/video/playlist/cover
	// extensions and counts other regular files as skipped. Nested ZIP entries
	// are always skipped, regardless of MediaOnly.
	MediaOnly bool
}

// ExtractedFile describes one successfully extracted regular file. RelPath is a
// clean slash-separated path relative to destDir; AbsPath is the corresponding
// absolute path. CRC32 is the lowercase eight-digit hex CRC-32 (IEEE) of the
// extracted bytes.
type ExtractedFile struct {
	RelPath   string
	AbsPath   string
	Format    string
	MimeType  string
	SizeBytes int64
	CRC32     string
}

// ExtractResult reports a successful extraction. Files is sorted by RelPath for
// deterministic output. Skipped counts regular files intentionally not
// extracted (non-media when MediaOnly is set, nested ZIP archives). Warnings
// lists non-fatal anomalies, capped at 64 entries.
type ExtractResult struct {
	Files    []ExtractedFile
	Skipped  int
	Warnings []string
}

// DefaultExtractOptions returns the conservative extraction defaults used by the
// archive.org ZIP pipeline. MediaOnly defaults to true.
func DefaultExtractOptions() ExtractOptions {
	return ExtractOptions{
		MaxEntries:          zipDefaultMaxEntries,
		MaxFileBytes:        zipDefaultMaxFileBytes,
		MaxTotalBytes:       zipDefaultMaxTotalBytes,
		MaxCompressionRatio: zipDefaultMaxRatio,
		MaxCentralDirBytes:  zipDefaultMaxCentralDirBytes,
		MaxDepth:            zipDefaultMaxDepth,
		MediaOnly:           true,
	}
}

// zipMediaInfo is the presentation metadata for an accepted media extension.
type zipMediaInfo struct {
	format string
	mime   string
}

// zipMediaByExt is the media-generic extension allowlist. Playlists and cover
// art are accepted because the archive import path treats them as media
// sidecars; archive metadata (XML/TXT/NFO) and nested archives are not.
var zipMediaByExt = map[string]zipMediaInfo{
	".flac": {"flac", "audio/flac"},
	".mp3":  {"mp3", "audio/mpeg"},
	".ogg":  {"ogg", "audio/ogg"},
	".opus": {"opus", "audio/opus"},
	".m4a":  {"m4a", "audio/mp4"},
	".aac":  {"aac", "audio/aac"},
	".wav":  {"wav", "audio/wav"},
	".alac": {"alac", "audio/mp4"},
	".wv":   {"wv", "audio/x-wavpack"},
	".ape":  {"ape", "audio/x-ape"},
	".aiff": {"aiff", "audio/aiff"},
	".aif":  {"aiff", "audio/aiff"},
	".wma":  {"wma", "audio/x-ms-wma"},
	".mp4":  {"mp4", "video/mp4"},
	".mkv":  {"mkv", "video/x-matroska"},
	".webm": {"webm", "video/webm"},
	".avi":  {"avi", "video/x-msvideo"},
	".mov":  {"mov", "video/quicktime"},
	".ts":   {"ts", "video/mp2t"},
	".m4v":  {"m4v", "video/x-m4v"},
	".cue":  {"cue", "application/x-cue"},
	".m3u":  {"m3u", "audio/x-mpegurl"},
	".m3u8": {"m3u8", "application/vnd.apple.mpegurl"},
	".jpg":  {"jpeg", "image/jpeg"},
	".jpeg": {"jpeg", "image/jpeg"},
	".png":  {"png", "image/png"},
	".webp": {"webp", "image/webp"},
}

// ExtractZIP safely extracts the media files of an already-downloaded ZIP into
// destDir and returns a deterministic list of extracted files.
//
// Safety model:
//   - zipPath must exist and be a regular file; destDir must be an absolute,
//     caller-owned staging directory (created with mode 0750 when missing) that
//     is not a filesystem root and not a symlink. The extractor assumes the
//     staging directory is private to the daemon, so there is no TOCTOU with an
//     untrusted writer; it still refuses to traverse pre-existing symlinked
//     _components_ and creates every file exclusively (O_CREATE|O_EXCL, 0640).
//   - Entry names must be clean, local, slash-separated, control-free, free of
//     backslashes and drive-letter prefixes, at most MaxDepth components deep,
//     and unique (case-insensitively) among extracted files. Directory entries
//     are validated and then ignored; parent directories are created on demand.
//   - Symlink, device, pipe, socket and other non-regular entries abort the
//     extraction instead of being materialized.
//   - Entry count, central-directory estimate, per-entry/total declared size,
//     actual written bytes, compression ratio and CRC32 are all enforced.
//   - Nested ZIP entries are always skipped (no recursive extraction).
//
// zipPath and destDir are daemon-owned staging artifacts: the extractor
// validates both, but it does not attempt to defend against an adversary able to
// rewrite those paths concurrently (the download pipeline owns staging).
//
// Context cancellation stops the extraction promptly and returns an error
// wrapping ctx.Err(). On any error the returned ExtractResult is empty; files
// already written and partially written files may remain inside destDir and are
// the caller's staging cleanup responsibility (the extractor removes the file it
// was writing when it aborts).
func ExtractZIP(ctx context.Context, zipPath, destDir string, opts ExtractOptions) (ExtractResult, error) {
	if ctx == nil {
		ctx = context.Background()
	}
	opts, err := zipNormalizeExtractOptions(opts)
	if err != nil {
		return ExtractResult{}, err
	}
	if err := ctx.Err(); err != nil {
		return ExtractResult{}, fmt.Errorf("archive: extract ZIP: %w", err)
	}

	zipAbs, err := zipValidateSource(zipPath)
	if err != nil {
		return ExtractResult{}, err
	}
	root, err := zipPrepareDestination(destDir)
	if err != nil {
		return ExtractResult{}, err
	}

	zr, err := zip.OpenReader(zipAbs)
	if err != nil {
		return ExtractResult{}, fmt.Errorf("archive: open ZIP %q: %w", filepath.Base(zipAbs), err)
	}
	defer zr.Close()

	if len(zr.File) > opts.MaxEntries {
		return ExtractResult{}, fmt.Errorf("%w: %d entries (cap %d)", ErrZipTooManyEntries, len(zr.File), opts.MaxEntries)
	}
	// archive/zip parses the central directory in OpenReader and exposes no byte
	// count for it. Enforce the entry cap above and a lower-bound estimate of the
	// directory footprint here (fixed header + name + comment per entry).
	estimatedCentralDir := int64(22) // end-of-central-directory record
	for _, f := range zr.File {
		estimatedCentralDir += 46 + int64(len(f.Name)) + int64(len(f.Comment))
		if estimatedCentralDir > opts.MaxCentralDirBytes {
			return ExtractResult{}, fmt.Errorf("%w: estimated at least %d bytes (cap %d)",
				ErrZipCentralDirTooLarge, estimatedCentralDir, opts.MaxCentralDirBytes)
		}
	}

	res := ExtractResult{Files: make([]ExtractedFile, 0, len(zr.File))}
	seenNames := make(map[string]int, len(zr.File))
	seenFolded := make(map[string]int, len(zr.File))
	var declaredTotal, writtenTotal int64
	buf := make([]byte, zipCopyBuffer)

	for i, f := range zr.File {
		if err := ctx.Err(); err != nil {
			return ExtractResult{}, fmt.Errorf("archive: extract ZIP: %w", err)
		}

		rel, isDir, err := zipSanitizeEntryName(f.Name, opts.MaxDepth)
		if err != nil {
			return ExtractResult{}, fmt.Errorf("archive: entry %d: %w", i, err)
		}
		mode := f.Mode()
		if isDir || mode.IsDir() {
			// Directory entries are validated above but never materialized:
			// parent directories are created on demand for regular files.
			continue
		}
		if mode&os.ModeSymlink != 0 || mode&os.ModeDevice != 0 ||
			mode&os.ModeNamedPipe != 0 || mode&os.ModeSocket != 0 ||
			mode&os.ModeIrregular != 0 || !mode.IsRegular() {
			return ExtractResult{}, fmt.Errorf("archive: entry %d: %w: non-regular mode %s",
				i, ErrZipUnsafeEntry, mode.String())
		}

		// Reject duplicate and case-folded duplicates before touching the disk:
		// extraction and later library import must be deterministic.
		if prev, ok := seenNames[rel]; ok {
			return ExtractResult{}, fmt.Errorf("archive: entry %d: %w: duplicate name %q (first seen at entry %d)",
				i, ErrZipUnsafeEntry, rel, prev)
		}
		folded := strings.ToLower(rel)
		if prev, ok := seenFolded[folded]; ok {
			return ExtractResult{}, fmt.Errorf("archive: entry %d: %w: case-folded duplicate name %q (first seen at entry %d)",
				i, ErrZipUnsafeEntry, rel, prev)
		}
		seenNames[rel] = i
		seenFolded[folded] = i

		ext := strings.ToLower(path.Ext(rel))
		if ext == ".zip" {
			res.Skipped++
			zipAddWarning(&res, fmt.Sprintf("skipped nested ZIP entry %q", rel))
			continue
		}
		media, isMedia := zipMediaByExt[ext]
		if opts.MediaOnly && !isMedia {
			res.Skipped++
			continue
		}

		if f.UncompressedSize64 > uint64(opts.MaxFileBytes) {
			return ExtractResult{}, fmt.Errorf("archive: entry %d: %w: %q declares %d bytes (cap %d)",
				i, ErrZipEntryTooLarge, rel, f.UncompressedSize64, opts.MaxFileBytes)
		}
		if err := zipCheckCompressionRatio(f, opts.MaxCompressionRatio); err != nil {
			return ExtractResult{}, fmt.Errorf("archive: entry %d: %w: %q (compressed %d, uncompressed %d)",
				i, err, rel, f.CompressedSize64, f.UncompressedSize64)
		}
		entrySize := int64(f.UncompressedSize64)
		if entrySize > opts.MaxTotalBytes-declaredTotal {
			return ExtractResult{}, fmt.Errorf("archive: entry %d: %w: %q would exceed total cap %d",
				i, ErrZipTotalTooLarge, rel, opts.MaxTotalBytes)
		}
		declaredTotal += entrySize

		format := strings.TrimPrefix(ext, ".")
		mimeType := "application/octet-stream"
		if isMedia {
			format = media.format
			mimeType = media.mime
		}

		rec, err := zipExtractEntry(ctx, root, rel, f, entrySize, opts, &writtenTotal, buf)
		if err != nil {
			return ExtractResult{}, fmt.Errorf("archive: entry %d: %w", i, err)
		}
		rec.Format = format
		rec.MimeType = mimeType
		res.Files = append(res.Files, rec)
	}

	sort.Slice(res.Files, func(i, j int) bool { return res.Files[i].RelPath < res.Files[j].RelPath })
	return res, nil
}

// zipNormalizeExtractOptions fills zero limits with defaults and rejects invalid
// values.
func zipNormalizeExtractOptions(o ExtractOptions) (ExtractOptions, error) {
	d := DefaultExtractOptions()
	if o.MaxEntries < 0 {
		return o, fmt.Errorf("archive: negative MaxEntries %d", o.MaxEntries)
	}
	if o.MaxEntries == 0 {
		o.MaxEntries = d.MaxEntries
	}
	if o.MaxFileBytes < 0 {
		return o, fmt.Errorf("archive: negative MaxFileBytes %d", o.MaxFileBytes)
	}
	if o.MaxFileBytes == 0 {
		o.MaxFileBytes = d.MaxFileBytes
	}
	if o.MaxTotalBytes < 0 {
		return o, fmt.Errorf("archive: negative MaxTotalBytes %d", o.MaxTotalBytes)
	}
	if o.MaxTotalBytes == 0 {
		o.MaxTotalBytes = d.MaxTotalBytes
	}
	if o.MaxCompressionRatio < 0 {
		return o, fmt.Errorf("archive: negative MaxCompressionRatio %v", o.MaxCompressionRatio)
	}
	if o.MaxCompressionRatio == 0 {
		o.MaxCompressionRatio = d.MaxCompressionRatio
	}
	if o.MaxCompressionRatio < 1 {
		return o, fmt.Errorf("archive: MaxCompressionRatio %v must be at least 1", o.MaxCompressionRatio)
	}
	if o.MaxCentralDirBytes < 0 {
		return o, fmt.Errorf("archive: negative MaxCentralDirBytes %d", o.MaxCentralDirBytes)
	}
	if o.MaxCentralDirBytes == 0 {
		o.MaxCentralDirBytes = d.MaxCentralDirBytes
	}
	if o.MaxDepth < 0 {
		return o, fmt.Errorf("archive: negative MaxDepth %d", o.MaxDepth)
	}
	if o.MaxDepth == 0 {
		o.MaxDepth = d.MaxDepth
	}
	return o, nil
}

// zipValidateSource resolves and validates the ZIP source path.
func zipValidateSource(zipPath string) (string, error) {
	if strings.TrimSpace(zipPath) == "" {
		return "", fmt.Errorf("%w: empty path", ErrZipInvalidPath)
	}
	abs, err := filepath.Abs(zipPath)
	if err != nil {
		return "", fmt.Errorf("%w: resolve path: %v", ErrZipInvalidPath, err)
	}
	fi, err := os.Stat(abs)
	if err != nil {
		return "", fmt.Errorf("%w: %v", ErrZipInvalidPath, err)
	}
	if !fi.Mode().IsRegular() {
		return "", fmt.Errorf("%w: %q is not a regular file", ErrZipInvalidPath, filepath.Base(abs))
	}
	if fi.Size() < 4 {
		return "", fmt.Errorf("%w: %q is too small to be a ZIP", ErrZipInvalidPath, filepath.Base(abs))
	}
	return abs, nil
}

// zipPrepareDestination validates destDir as a private extraction root and
// creates it with mode 0750 when missing.
func zipPrepareDestination(destDir string) (string, error) {
	if strings.TrimSpace(destDir) == "" {
		return "", fmt.Errorf("%w: empty destination", ErrZipUnsafeDestination)
	}
	if !filepath.IsAbs(destDir) {
		return "", fmt.Errorf("%w: destination %q must be absolute", ErrZipUnsafeDestination, destDir)
	}
	root := filepath.Clean(destDir)
	if root == string(filepath.Separator) || filepath.Dir(root) == root {
		return "", fmt.Errorf("%w: refusing filesystem root", ErrZipUnsafeDestination)
	}
	fi, err := os.Lstat(root)
	switch {
	case err == nil:
		if fi.Mode()&os.ModeSymlink != 0 {
			return "", fmt.Errorf("%w: destination is a symlink", ErrZipUnsafeDestination)
		}
		if !fi.IsDir() {
			return "", fmt.Errorf("%w: destination is not a directory", ErrZipUnsafeDestination)
		}
	case errors.Is(err, os.ErrNotExist):
		if err := os.MkdirAll(root, 0o750); err != nil {
			return "", fmt.Errorf("archive: create extraction destination: %w", err)
		}
		fi, err = os.Lstat(root)
		if err != nil {
			return "", fmt.Errorf("archive: inspect extraction destination: %w", err)
		}
		if fi.Mode()&os.ModeSymlink != 0 || !fi.IsDir() {
			return "", fmt.Errorf("%w: destination changed during creation", ErrZipUnsafeDestination)
		}
	default:
		return "", fmt.Errorf("archive: inspect extraction destination: %w", err)
	}
	return root, nil
}

// zipSanitizeEntryName validates a raw central-directory name and returns its
// clean, slash-separated relative form plus whether it is a directory entry.
func zipSanitizeEntryName(raw string, maxDepth int) (string, bool, error) {
	if raw == "" {
		return "", false, fmt.Errorf("%w: empty entry name", ErrZipUnsafeEntry)
	}
	if !utf8.ValidString(raw) {
		return "", false, fmt.Errorf("%w: entry name is not valid UTF-8", ErrZipUnsafeEntry)
	}
	for _, r := range raw {
		if r == 0 || r < 0x20 || r == 0x7f {
			return "", false, fmt.Errorf("%w: entry name contains a control character", ErrZipUnsafeEntry)
		}
	}
	if strings.ContainsRune(raw, '\\') {
		return "", false, fmt.Errorf("%w: entry name %q contains a backslash", ErrZipUnsafeEntry, raw)
	}
	isDir := strings.HasSuffix(raw, "/")
	name := strings.TrimSuffix(raw, "/")
	if name == "" {
		return "", false, fmt.Errorf("%w: entry name %q has no path", ErrZipUnsafeEntry, raw)
	}
	if path.IsAbs(name) {
		return "", false, fmt.Errorf("%w: absolute entry name %q", ErrZipUnsafeEntry, raw)
	}
	if zipHasDriveLetter(name) {
		return "", false, fmt.Errorf("%w: drive-letter entry name %q", ErrZipUnsafeEntry, raw)
	}
	clean := path.Clean(name)
	if clean == "." {
		if isDir {
			// A bare "./" root directory marker is harmless and ignored.
			return ".", true, nil
		}
		return "", false, fmt.Errorf("%w: invalid entry name %q", ErrZipUnsafeEntry, raw)
	}
	if clean == ".." || strings.HasPrefix(clean, "../") {
		return "", false, fmt.Errorf("%w: path traversal in entry name %q", ErrZipUnsafeEntry, raw)
	}
	if path.IsAbs(clean) || !filepath.IsLocal(filepath.FromSlash(clean)) {
		return "", false, fmt.Errorf("%w: non-local entry name %q", ErrZipUnsafeEntry, raw)
	}
	if depth := strings.Count(clean, "/") + 1; depth > maxDepth {
		return "", false, fmt.Errorf("%w: entry name %q is %d levels deep (cap %d)",
			ErrZipUnsafeEntry, clean, depth, maxDepth)
	}
	return clean, isDir, nil
}

// zipHasDriveLetter reports whether name starts with a DOS/Windows drive letter
// ("C:", "c:relative"). Such names are absolute or drive-relative on Windows and
// must never be materialized by the daemon.
func zipHasDriveLetter(name string) bool {
	if len(name) < 2 || name[1] != ':' {
		return false
	}
	c := name[0]
	return c >= 'a' && c <= 'z' || c >= 'A' && c <= 'Z'
}

// zipCheckCompressionRatio rejects entries whose declared uncompressed size is
// disproportionate to the stored/compressed size (ZIP bomb).
func zipCheckCompressionRatio(f *zip.File, maxRatio float64) error {
	if f.UncompressedSize64 == 0 {
		return nil
	}
	if f.CompressedSize64 == 0 {
		return ErrZipCompressionBomb
	}
	ratio := float64(f.UncompressedSize64) / float64(f.CompressedSize64)
	if ratio > maxRatio {
		return fmt.Errorf("%w: ratio %.1f exceeds %.1f", ErrZipCompressionBomb, ratio, maxRatio)
	}
	return nil
}

// zipAddWarning appends a warning while keeping the result bounded.
func zipAddWarning(res *ExtractResult, warning string) {
	if len(res.Warnings) < zipMaxWarnings {
		res.Warnings = append(res.Warnings, warning)
	}
}

// zipPathWithinRoot reports whether target stays under root after cleaning.
func zipPathWithinRoot(root, target string) bool {
	rel, err := filepath.Rel(root, target)
	if err != nil || rel == ".." || filepath.IsAbs(rel) {
		return false
	}
	return !strings.HasPrefix(rel, ".."+string(filepath.Separator))
}

// zipMkdirAllUnder creates dir under root with 0750 permissions component by
// component and refuses to traverse pre-existing symlinks or non-directories.
func zipMkdirAllUnder(root, dir string) error {
	if dir == root {
		return nil
	}
	rel, err := filepath.Rel(root, dir)
	if err != nil || rel == ".." || filepath.IsAbs(rel) ||
		strings.HasPrefix(rel, ".."+string(filepath.Separator)) {
		return fmt.Errorf("%w: directory escapes extraction root", ErrZipUnsafeDestination)
	}
	cur := root
	for _, part := range strings.Split(rel, string(filepath.Separator)) {
		if part == "" || part == "." {
			continue
		}
		cur = filepath.Join(cur, part)
		fi, statErr := os.Lstat(cur)
		switch {
		case statErr == nil:
			if fi.Mode()&os.ModeSymlink != 0 {
				return fmt.Errorf("%w: path component %q is a symlink", ErrZipUnsafeDestination, part)
			}
			if !fi.IsDir() {
				return fmt.Errorf("%w: path component %q is not a directory", ErrZipUnsafeDestination, part)
			}
		case errors.Is(statErr, os.ErrNotExist):
			if mkErr := os.Mkdir(cur, 0o750); mkErr != nil {
				if errors.Is(mkErr, os.ErrExist) {
					// Created concurrently by another extraction into the same
					// private root: re-check without following a symlink.
					fi, statErr = os.Lstat(cur)
					if statErr == nil && fi.IsDir() && fi.Mode()&os.ModeSymlink == 0 {
						continue
					}
				}
				return fmt.Errorf("archive: create extraction directory: %w", mkErr)
			}
		default:
			return fmt.Errorf("archive: inspect extraction directory: %w", statErr)
		}
	}
	return nil
}

// zipExtractEntry streams one regular entry to disk with exclusive creation,
// cancellation, byte budgets, size checking and CRC-32 verification.
func zipExtractEntry(ctx context.Context, root, rel string, f *zip.File, declared int64,
	opts ExtractOptions, writtenTotal *int64, buf []byte) (ExtractedFile, error) {

	abs := filepath.Join(root, filepath.FromSlash(rel))
	if !zipPathWithinRoot(root, abs) {
		return ExtractedFile{}, fmt.Errorf("%w: %q escapes extraction root", ErrZipUnsafeEntry, rel)
	}
	if err := zipMkdirAllUnder(root, filepath.Dir(abs)); err != nil {
		return ExtractedFile{}, err
	}
	remaining := opts.MaxTotalBytes - *writtenTotal
	if remaining < 0 {
		remaining = 0
	}
	if declared > remaining {
		return ExtractedFile{}, fmt.Errorf("%w: %q needs %d bytes, %d remain",
			ErrZipTotalTooLarge, rel, declared, remaining)
	}

	out, err := os.OpenFile(abs, os.O_WRONLY|os.O_CREATE|os.O_EXCL, 0o640)
	if err != nil {
		return ExtractedFile{}, fmt.Errorf("archive: create extracted file %q: %w", rel, err)
	}
	committed := false
	defer func() {
		if committed {
			return
		}
		// Best-effort cleanup of the file this call was writing. The caller owns
		// the staging directory and removes whatever else remains after an error.
		_ = out.Close()
		if rmErr := os.Remove(abs); rmErr != nil && !errors.Is(rmErr, os.ErrNotExist) {
			// Nothing actionable: the directory is caller-owned staging.
			_ = rmErr
		}
	}()

	rc, err := f.Open()
	if err != nil {
		return ExtractedFile{}, fmt.Errorf("archive: open entry %q: %w", rel, err)
	}
	limit := declared
	if limit < math.MaxInt64 {
		limit++
	}
	reader := &zipCtxReader{
		ctx: ctx,
		// Declared size plus one byte: an entry that streams more than it
		// declares is detected, and a valid entry reaches the underlying
		// archive/zip checksum reader's EOF (which validates CRC and size).
		r: io.LimitReader(rc, limit),
	}
	hash := crc32.NewIEEE()
	budget := &zipBudgetWriter{
		w:         io.MultiWriter(out, hash),
		remaining: remaining,
	}
	n, copyErr := io.CopyBuffer(budget, reader, buf)
	closeErr := rc.Close()
	if copyErr != nil {
		return ExtractedFile{}, fmt.Errorf("archive: extract entry %q: %w", rel, zipMapEntryReadError(copyErr))
	}
	// checksumReader.Close only releases in-memory section/flate readers.
	_ = closeErr
	if n != declared {
		return ExtractedFile{}, fmt.Errorf("%w: %q streamed %d bytes, expected %d",
			ErrZipSizeMismatch, rel, n, declared)
	}
	sum := hash.Sum32()
	if f.CRC32 != 0 && sum != f.CRC32 {
		return ExtractedFile{}, fmt.Errorf("%w: %q CRC32 %08x, expected %08x",
			ErrZipChecksum, rel, sum, f.CRC32)
	}
	if err := out.Close(); err != nil {
		return ExtractedFile{}, fmt.Errorf("archive: finalize extracted file %q: %w", rel, err)
	}
	committed = true
	*writtenTotal += n
	return ExtractedFile{
		RelPath:   rel,
		AbsPath:   abs,
		SizeBytes: n,
		CRC32:     fmt.Sprintf("%08x", sum),
	}, nil
}

// zipMapEntryReadError classifies streaming errors into the package sentinels.
func zipMapEntryReadError(err error) error {
	switch {
	case errors.Is(err, ErrZipTotalTooLarge):
		return err
	case errors.Is(err, zip.ErrChecksum):
		return ErrZipChecksum
	case errors.Is(err, zip.ErrFormat), errors.Is(err, io.ErrUnexpectedEOF):
		return ErrZipSizeMismatch
	case errors.Is(err, zip.ErrAlgorithm):
		return fmt.Errorf("archive: unsupported ZIP compression method: %w", err)
	case errors.Is(err, context.Canceled), errors.Is(err, context.DeadlineExceeded):
		return err
	default:
		return fmt.Errorf("archive: read ZIP entry: %w", err)
	}
}

// zipCtxReader checks context cancellation on every read so extraction stops
// promptly on large entries. The byte bound is provided by io.LimitReader.
type zipCtxReader struct {
	ctx context.Context
	r   io.Reader
}

func (r *zipCtxReader) Read(p []byte) (int, error) {
	if err := r.ctx.Err(); err != nil {
		return 0, err
	}
	return r.r.Read(p)
}

// zipBudgetWriter enforces the total-byte budget on actually written bytes.
type zipBudgetWriter struct {
	w         io.Writer
	remaining int64
}

func (b *zipBudgetWriter) Write(p []byte) (int, error) {
	if int64(len(p)) > b.remaining {
		return 0, ErrZipTotalTooLarge
	}
	n, err := b.w.Write(p)
	b.remaining -= int64(n)
	return n, err
}
