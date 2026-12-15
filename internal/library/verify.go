package library

import (
	"bytes"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"strings"

	"github.com/anacrolix/torrent/merkle"
)

var (
	// ErrPiecesRootMismatch reports that a staged file's computed BEP 52 Merkle root
	// does not match the pieces_root declared by its source.
	ErrPiecesRootMismatch = errors.New("library: pieces root mismatch")
	// ErrCorruptMedia reports an empty, zero-filled, HTML/XML, or structurally
	// invalid staged media file.
	ErrCorruptMedia = errors.New("library: corrupt media container")
	// ErrSizeMismatch reports that a staged file's size differs from the expected
	// size recorded when the transfer was reserved.
	ErrSizeMismatch = errors.New("library: size mismatch")
)

const (
	// bep52BlockSize is the BitTorrent v2 file Merkle leaf block size (16 KiB).
	bep52BlockSize = merkle.BlockSize
	containerProbe = 4096
)

// IdentityAndPiecesRoot computes the whole-file SHA-256 ContentID and, when
// computeMerkle is true, the BEP 52 16 KiB-block Merkle root in one sequential
// read pass over path. Empty files have no BEP 52 root and return a zero root.
func IdentityAndPiecesRoot(path string, computeMerkle bool) (contentID string, size int64, piecesRoot [32]byte, err error) {
	f, err := os.Open(path)
	if err != nil {
		return "", 0, piecesRoot, fmt.Errorf("library identity: open %q: %w", path, err)
	}
	defer func() { _ = f.Close() }()

	h := sha256.New()
	var mh *merkle.Hash
	if computeMerkle {
		mh = merkle.NewHash()
	}
	buf := make([]byte, 1<<20)
	for {
		n, rerr := f.Read(buf)
		if n > 0 {
			if _, werr := h.Write(buf[:n]); werr != nil {
				return "", size, piecesRoot, fmt.Errorf("library identity: hash stream: %w", werr)
			}
			if mh != nil {
				if _, werr := mh.Write(buf[:n]); werr != nil {
					return "", size, piecesRoot, fmt.Errorf("library identity: merkle stream: %w", werr)
				}
			}
			size += int64(n)
		}
		if errors.Is(rerr, io.EOF) {
			break
		}
		if rerr != nil {
			return "", size, piecesRoot, fmt.Errorf("library identity: hash stream: %w", rerr)
		}
	}
	if mh != nil && size > 0 {
		sum := mh.Sum(nil)
		if len(sum) >= sha256.Size {
			copy(piecesRoot[:], sum[:sha256.Size])
		}
	}
	contentID = ContentIDPrefix + hex.EncodeToString(h.Sum(nil))
	return contentID, size, piecesRoot, nil
}

// ValidateStagedAudioContainer validates that a staged file is non-empty,
// non-zero, not an HTML/XML error payload, and begins with the expected magic
// bytes for known audio containers. It is a thin alias for
// ValidateAudioFileIntegrity kept for call-site readability.
func ValidateStagedAudioContainer(path, mimeHint, relPath string) error {
	return ValidateAudioFileIntegrity(path, mimeHint, relPath)
}

// ValidateAudioFileIntegrity performs structural header validation for a staged
// media file before it moves into the canonical library.
func ValidateAudioFileIntegrity(path, mimeHint, relPath string) error {
	info, err := os.Stat(path)
	if err != nil {
		return fmt.Errorf("library verify: stat %q: %w", path, err)
	}
	if !info.Mode().IsRegular() {
		return fmt.Errorf("%w: %q is not a regular file", ErrCorruptMedia, relPath)
	}
	size := info.Size()
	if size == 0 {
		return fmt.Errorf("%w: %q is empty", ErrCorruptMedia, relPath)
	}

	f, err := os.Open(path)
	if err != nil {
		return fmt.Errorf("library verify: open %q: %w", path, err)
	}
	defer func() { _ = f.Close() }()

	probeLen := int64(containerProbe)
	if size < probeLen {
		probeLen = size
	}
	buf := make([]byte, probeLen)
	if _, err := io.ReadFull(f, buf); err != nil {
		return fmt.Errorf("library verify: read %q: %w", path, err)
	}

	allZero := true
	for _, b := range buf {
		if b != 0 {
			allZero = false
			break
		}
	}
	if allZero {
		return fmt.Errorf("%w: %q starts with zero-filled bytes", ErrCorruptMedia, relPath)
	}

	trimmed := bytes.TrimSpace(bytes.TrimPrefix(buf, []byte{0xEF, 0xBB, 0xBF}))
	lowerPrefix := bytes.ToLower(trimmed)
	for _, marker := range [][]byte{
		[]byte("<!doctype html"),
		[]byte("<html"),
		[]byte("<?xml"),
	} {
		if bytes.HasPrefix(lowerPrefix, marker) {
			return fmt.Errorf("%w: %q is an HTML/XML error payload", ErrCorruptMedia, relPath)
		}
	}

	kind := classifyAudioContainer(mimeHint, relPath, path)
	if kind == "" {
		return nil
	}
	if !hasValidContainerHeader(kind, buf) {
		return fmt.Errorf("%w: %q does not start with a valid %s header", ErrCorruptMedia, relPath, kind)
	}
	return nil
}

func classifyAudioContainer(mimeHint, relPath, path string) string {
	mime := strings.ToLower(strings.TrimSpace(mimeHint))
	if idx := strings.IndexByte(mime, ';'); idx >= 0 {
		mime = strings.TrimSpace(mime[:idx])
	}
	switch mime {
	case "audio/flac", "audio/x-flac":
		return "flac"
	case "audio/ogg", "audio/opus", "application/ogg":
		return "ogg"
	case "audio/mp4", "audio/x-m4a", "audio/m4a", "video/mp4":
		return "mp4"
	case "audio/webm", "video/webm":
		return "webm"
	case "audio/wav", "audio/x-wav", "audio/wave":
		return "wav"
	case "audio/aiff", "audio/x-aiff", "audio/aif":
		return "aiff"
	case "audio/mpeg", "audio/mp3", "audio/x-mpeg":
		return "mp3"
	}

	ext := strings.ToLower(filepath.Ext(relPath))
	if ext == "" && path != "" {
		ext = strings.ToLower(filepath.Ext(path))
	}
	switch ext {
	case ".flac":
		return "flac"
	case ".ogg", ".oga", ".opus":
		return "ogg"
	case ".m4a", ".mp4":
		return "mp4"
	case ".webm":
		return "webm"
	case ".wav":
		return "wav"
	case ".aif", ".aiff":
		return "aiff"
	case ".mp3":
		return "mp3"
	}
	return ""
}

func hasValidContainerHeader(kind string, buf []byte) bool {
	switch kind {
	case "flac":
		if bytes.HasPrefix(buf, []byte("fLaC")) {
			return true
		}
		// A FLAC stream may carry a leading ID3v2 tag before the fLaC marker.
		return bytes.HasPrefix(buf, []byte("ID3")) && bytes.Contains(buf, []byte("fLaC"))
	case "ogg":
		return bytes.HasPrefix(buf, []byte("OggS"))
	case "mp4":
		return len(buf) >= 8 && bytes.Equal(buf[4:8], []byte("ftyp"))
	case "webm":
		return bytes.HasPrefix(buf, []byte{0x1A, 0x45, 0xDF, 0xA3})
	case "wav":
		return len(buf) >= 12 && bytes.Equal(buf[0:4], []byte("RIFF")) && bytes.Equal(buf[8:12], []byte("WAVE"))
	case "aiff":
		return len(buf) >= 12 && bytes.Equal(buf[0:4], []byte("FORM")) &&
			(bytes.Equal(buf[8:12], []byte("AIFF")) || bytes.Equal(buf[8:12], []byte("AIFC")))
	case "mp3":
		if bytes.HasPrefix(buf, []byte("ID3")) {
			return true
		}
		return hasValidMPEGFrameSync(buf)
	}
	return true
}

func hasValidMPEGFrameSync(buf []byte) bool {
	for i := 0; i+3 < len(buf); i++ {
		if buf[i] != 0xFF || (buf[i+1]&0xE0) != 0xE0 {
			continue
		}
		versionBits := (buf[i+1] >> 3) & 0x03
		layerBits := (buf[i+1] >> 1) & 0x03
		bitrateIdx := (buf[i+2] >> 4) & 0x0F
		sampleRateIdx := (buf[i+2] >> 2) & 0x03
		if versionBits == 1 || layerBits == 0 {
			continue
		}
		if bitrateIdx == 0 || bitrateIdx == 15 || sampleRateIdx == 3 {
			continue
		}
		return true
	}
	return false
}

// Ensure bep52BlockSize remains connected to merkle.BlockSize at compile time.
var _ = bep52BlockSize
