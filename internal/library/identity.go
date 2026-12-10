package library

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"
	"io"
	"os"
	"strings"
)

// identity streams sha256 over r and returns the universal content id plus byte count.
func identity(r io.Reader) (string, int64, error) {
	if r == nil {
		return "", 0, errors.New("library identity: nil reader")
	}
	h := sha256.New()
	n, err := io.Copy(h, r)
	if err != nil {
		return "", n, fmt.Errorf("library identity: hash stream: %w", err)
	}
	return ContentIDPrefix + hex.EncodeToString(h.Sum(nil)), n, nil
}

// IdentityFile hashes one file without loading it into memory.
func IdentityFile(absPath string) (contentID string, size int64, err error) {
	return IdentityFileContext(context.Background(), absPath)
}

// IdentityFileContext hashes one file without loading it into memory, checking ctx
// between 1 MiB chunks so a cancelled audit can stop mid-file.
func IdentityFileContext(ctx context.Context, absPath string) (contentID string, size int64, err error) {
	f, err := os.Open(absPath)
	if err != nil {
		return "", 0, fmt.Errorf("library identity: open %q: %w", absPath, err)
	}
	defer func() { _ = f.Close() }()
	h := sha256.New()
	buf := make([]byte, 1<<20)
	for {
		if cerr := ctx.Err(); cerr != nil {
			return "", size, fmt.Errorf("library identity: %w", cerr)
		}
		n, rerr := f.Read(buf)
		if n > 0 {
			if _, werr := h.Write(buf[:n]); werr != nil {
				return "", size, fmt.Errorf("library identity: hash stream: %w", werr)
			}
			size += int64(n)
		}
		if errors.Is(rerr, io.EOF) {
			break
		}
		if rerr != nil {
			return "", size, fmt.Errorf("library identity: hash stream: %w", rerr)
		}
	}
	return ContentIDPrefix + hex.EncodeToString(h.Sum(nil)), size, nil
}

// ValidateContentID reports whether id has the canonical "sha256:<64 hex>" shape.
func ValidateContentID(id string) error {
	if !strings.HasPrefix(id, ContentIDPrefix) {
		return fmt.Errorf("%w: content id %q must start with %q", ErrInvalidKey, id, ContentIDPrefix)
	}
	raw := strings.TrimPrefix(id, ContentIDPrefix)
	if len(raw) != sha256.Size*2 {
		return fmt.Errorf("%w: content id %q has %d hex chars, want %d", ErrInvalidKey, id, len(raw), sha256.Size*2)
	}
	if _, err := hex.DecodeString(raw); err != nil {
		return fmt.Errorf("%w: content id %q: %v", ErrInvalidKey, id, err)
	}
	return nil
}

// ValidatePiecesRoot accepts only a 32-byte BEP 52 file root or an empty value.
func ValidatePiecesRoot(root []byte) error {
	if len(root) == 0 {
		return nil
	}
	if len(root) != sha256.Size {
		return fmt.Errorf("%w: pieces_root has %d bytes, want %d", ErrInvalidKey, len(root), sha256.Size)
	}
	return nil
}
