package library

import (
	"context"
	"crypto/rand"
	"encoding/hex"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"strings"
)

// ImportLegacy ingests files from the client's old flat offline directory. It hashes
// each source, dedupes by content identity, copies (never moves) the bytes into the
// library, and returns the canonical path. It is idempotent and safe to resume.
func (s *Service) ImportLegacy(ctx context.Context, entries []ImportEntry) ([]ImportResult, error) {
	out := make([]ImportResult, 0, len(entries))
	for _, entry := range entries {
		res := s.importLegacyOne(ctx, entry)
		out = append(out, res)
	}
	return out, nil
}

func (s *Service) importLegacyOne(ctx context.Context, entry ImportEntry) ImportResult {
	res := ImportResult{PinID: entry.PinID}
	if strings.TrimSpace(entry.Path) == "" || !filepath.IsAbs(entry.Path) {
		res.Status = "rejected"
		res.Error = "path must be absolute"
		return res
	}
	st, err := os.Stat(entry.Path)
	if err != nil || !st.Mode().IsRegular() {
		res.Status = "rejected"
		res.Error = fmt.Sprintf("not a readable regular file: %s", entry.Path)
		return res
	}
	contentID, size, err := IdentityFile(entry.Path)
	if err != nil {
		res.Status = "rejected"
		res.Error = err.Error()
		return res
	}

	// A client-supplied pin id is an idempotency key: a replay must not create a
	// second item or pin.
	if entry.PinID != "" {
		if p, perr := s.store.GetPin(ctx, entry.PinID); perr == nil {
			it, _ := s.store.GetItemByContentID(ctx, p.ContentID)
			res.Status = "duplicate"
			res.Item = it
			if abs, aerr := s.AbsPath(it); aerr == nil {
				res.AbsPath = abs
			}
			return res
		} else if !errors.Is(perr, ErrItemNotFound) {
			res.Status = "rejected"
			res.Error = perr.Error()
			return res
		}
	}

	if existing, gerr := s.store.GetItemByContentID(ctx, contentID); gerr == nil {
		pinID, perr := s.pinWithID(ctx, existing, entry)
		if perr != nil {
			res.Status = "rejected"
			res.Error = perr.Error()
			return res
		}
		if res.PinID == "" {
			res.PinID = pinID
		}
		res.Status = "duplicate"
		res.Item = existing
		if abs, aerr := s.AbsPath(existing); aerr == nil {
			res.AbsPath = abs
		}
		return res
	} else if !errors.Is(gerr, ErrItemNotFound) {
		res.Status = "rejected"
		res.Error = gerr.Error()
		return res
	}

	staged, serr := s.StageReserve(ctx, StageHint{Name: filepath.Base(entry.Path), SizeBytes: size})
	if serr != nil {
		res.Status = "rejected"
		res.Error = serr.Error()
		return res
	}
	stagedPath := filepath.Join(staged.Dir, filepath.Base(entry.Path))
	if cerr := copyFileExact(entry.Path, stagedPath); cerr != nil {
		cleanupDir(staged.Dir)
		res.Status = "rejected"
		res.Error = cerr.Error()
		return res
	}
	meta := TrackMeta{
		Artist:      entry.Artist,
		AlbumArtist: entry.AlbumArtist,
		Album:       entry.Album,
		Title:       entry.Title,
		TrackNo:     entry.TrackNo,
		DiscNo:      entry.DiscNo,
		Year:        entry.Year,
		MIME:        mimeForExtension(filepath.Ext(entry.Path)),
	}
	src := Source{
		Kind:        OriginLegacyImport,
		TorrentName: filepath.Base(filepath.Dir(entry.Path)),
		RelPath:     filepath.Base(entry.Path),
	}
	it, perr := s.Promote(ctx, staged.TransferID, meta, src)
	if perr != nil {
		cleanupDir(staged.Dir)
		res.Status = "rejected"
		res.Error = perr.Error()
		return res
	}
	pinID, perr := s.pinWithID(ctx, it, entry)
	if perr != nil {
		res.Status = "rejected"
		res.Error = perr.Error()
		res.Item = it
		return res
	}
	if res.PinID == "" {
		res.PinID = pinID
	}
	res.Status = "imported"
	res.Item = it
	if abs, aerr := s.AbsPath(it); aerr == nil {
		res.AbsPath = abs
	}
	return res
}

// pinWithID pins existing content, honoring a client-supplied idempotency key.
func (s *Service) pinWithID(ctx context.Context, it *Item, entry ImportEntry) (string, error) {
	if it == nil {
		return "", ErrItemNotFound
	}
	kind := PinDeliberate
	pinID := strings.TrimSpace(entry.PinID)
	if pinID == "" {
		pinID = derivePinID(it.ContentID, kind, entry.ScopeType, entry.ScopeID)
	}
	p := Pin{
		PinID:     pinID,
		ContentID: it.ContentID,
		PinKind:   kind,
		ScopeType: entry.ScopeType,
		ScopeID:   entry.ScopeID,
		CreatedAt: s.now().Unix(),
	}
	if err := s.store.UpsertPin(ctx, p); err != nil {
		return "", err
	}
	if err := s.store.AddRef(ctx, it.ContentID, "pin", pinID, s.now().Unix()); err != nil {
		return "", err
	}
	return pinID, nil
}

// newTransferID returns a random staging-safe identifier.
func newTransferID() (string, error) {
	var raw [12]byte
	if _, err := rand.Read(raw[:]); err != nil {
		return "", err
	}
	return hex.EncodeToString(raw[:]), nil
}

// copyFileExact copies src to dst and fsyncs the destination.
func copyFileExact(src, dst string) error {
	in, err := os.Open(src)
	if err != nil {
		return fmt.Errorf("open legacy file %q: %w", src, err)
	}
	defer func() { _ = in.Close() }()
	out, err := os.OpenFile(dst, os.O_CREATE|os.O_EXCL|os.O_WRONLY, 0o640)
	if err != nil {
		return fmt.Errorf("create staged file %q: %w", dst, err)
	}
	if _, err := io.Copy(out, in); err != nil {
		_ = out.Close()
		_ = os.Remove(dst)
		return fmt.Errorf("copy legacy file %q: %w", src, err)
	}
	if err := out.Sync(); err != nil {
		_ = out.Close()
		_ = os.Remove(dst)
		return fmt.Errorf("fsync staged file %q: %w", dst, err)
	}
	if err := out.Close(); err != nil {
		_ = os.Remove(dst)
		return fmt.Errorf("close staged file %q: %w", dst, err)
	}
	return nil
}

// cleanupDir removes a staging directory and its contents best-effort.
func cleanupDir(dir string) {
	if dir == "" {
		return
	}
	_ = os.RemoveAll(dir)
}
