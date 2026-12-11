package library

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"time"
)

// AlbumSidecar is the advisory metadata written next to each album directory. The
// database is authoritative; the sidecar lets a scan rebuild lost rows after a crash
// or database reset and documents provenance for humans.
type AlbumSidecar struct {
	Version     int           `json:"version"`
	AlbumArtist string        `json:"album_artist,omitempty"`
	Album       string        `json:"album,omitempty"`
	Year        int           `json:"year,omitempty"`
	UpdatedAt   int64         `json:"updated_at"`
	Files       []SidecarFile `json:"files"`
}

// SidecarFile describes one indexed file in an album directory.
type SidecarFile struct {
	Name       string `json:"name"`
	ContentID  string `json:"content_id"`
	PiecesRoot []byte `json:"pieces_root,omitempty"`
	SizeBytes  int64  `json:"size_bytes"`
	Title      string `json:"title,omitempty"`
	Artist     string `json:"artist,omitempty"`
	TrackNo    int    `json:"track_no,omitempty"`
	DiscNo     int    `json:"disc_no,omitempty"`
	MIMEType   string `json:"mime_type,omitempty"`
	Origin     string `json:"origin,omitempty"`
	// Per-file album overrides (Core M36). They let a curated track diverge from
	// the physical album directory without a sidecar/database disagreement. Older
	// readers ignore them; the album-level fields above stay as the directory
	// default.
	Album       string `json:"album,omitempty"`
	AlbumArtist string `json:"album_artist,omitempty"`
	Year        int    `json:"year,omitempty"`
}

// readAlbumSidecar loads dir/.peerpolis-album.json, returning ErrItemNotFound when absent.
func readAlbumSidecar(dir string) (*AlbumSidecar, error) {
	data, err := os.ReadFile(filepath.Join(dir, AlbumSidecarName))
	if errors.Is(err, os.ErrNotExist) {
		return nil, ErrItemNotFound
	}
	if err != nil {
		return nil, fmt.Errorf("library sidecar: read %q: %w", dir, err)
	}
	var sc AlbumSidecar
	if err := json.Unmarshal(data, &sc); err != nil {
		return nil, fmt.Errorf("library sidecar: decode %q: %w", dir, err)
	}
	return &sc, nil
}

// writeAlbumSidecar merges it into the sidecar for its album directory.
func (s *Service) writeAlbumSidecar(_ context.Context, it *Item) error {
	abs, err := JoinRoot(s.root, it.RelPath)
	if err != nil {
		return err
	}
	dir := filepath.Dir(abs)
	name := filepath.Base(abs)
	sc, err := readAlbumSidecar(dir)
	if errors.Is(err, ErrItemNotFound) || sc == nil {
		sc = &AlbumSidecar{Version: 1}
	} else if err != nil {
		return err
	}
	sc.Version = 1
	sc.AlbumArtist = it.AlbumArtist
	sc.Album = it.Album
	sc.Year = it.Year
	sc.UpdatedAt = time.Now().UTC().Unix()
	entry := SidecarFile{
		Name:        name,
		ContentID:   it.ContentID,
		PiecesRoot:  append([]byte(nil), it.PiecesRoot...),
		SizeBytes:   it.SizeBytes,
		Title:       it.Title,
		Artist:      it.Artist,
		TrackNo:     it.TrackNo,
		DiscNo:      it.DiscNo,
		MIMEType:    it.MIMEType,
		Origin:      string(it.Origin),
		Album:       it.Album,
		AlbumArtist: it.AlbumArtist,
		Year:        it.Year,
	}
	replaced := false
	for i := range sc.Files {
		if sc.Files[i].Name == name {
			sc.Files[i] = entry
			replaced = true
			break
		}
	}
	if !replaced {
		sc.Files = append(sc.Files, entry)
	}
	return writeJSONAtomic(filepath.Join(dir, AlbumSidecarName), sc)
}

// removeAlbumSidecarFile drops one file entry from its album sidecar. It is used
// after a duplicate merge deletes the non-canonical copy. A missing sidecar or a
// missing entry is not an error.
func (s *Service) removeAlbumSidecarFile(relPath string) error {
	abs, err := JoinRoot(s.root, filepath.ToSlash(relPath))
	if err != nil {
		return err
	}
	dir := filepath.Dir(abs)
	base := filepath.Base(abs)
	sc, err := readAlbumSidecar(dir)
	if errors.Is(err, ErrItemNotFound) {
		return nil
	}
	if err != nil {
		return err
	}
	kept := make([]SidecarFile, 0, len(sc.Files))
	removed := false
	for _, f := range sc.Files {
		if f.Name == base {
			removed = true
			continue
		}
		kept = append(kept, f)
	}
	if !removed {
		return nil
	}
	sc.Files = kept
	sc.UpdatedAt = s.now().Unix()
	return writeJSONAtomic(filepath.Join(dir, AlbumSidecarName), sc)
}

// writeJSONAtomic writes v as indented JSON through a temp file + rename.
func writeJSONAtomic(path string, v any) error {
	data, err := json.MarshalIndent(v, "", "  ")
	if err != nil {
		return fmt.Errorf("library sidecar: encode %q: %w", path, err)
	}
	data = append(data, '\n')
	tmp, err := os.CreateTemp(filepath.Dir(path), ".peerpolis-album-*.tmp")
	if err != nil {
		return fmt.Errorf("library sidecar: temp %q: %w", path, err)
	}
	tmpPath := tmp.Name()
	cleanup := true
	defer func() {
		if cleanup {
			_ = os.Remove(tmpPath)
		}
	}()
	// Preserve the mode of an existing file (the sidecar may be group-readable);
	// a freshly created sidecar stays 0600.
	mode := os.FileMode(0o600)
	if st, serr := os.Stat(path); serr == nil {
		mode = st.Mode().Perm()
	}
	if err := tmp.Chmod(mode); err != nil {
		_ = tmp.Close()
		return fmt.Errorf("library sidecar: chmod %q: %w", tmpPath, err)
	}
	if _, err := tmp.Write(data); err != nil {
		_ = tmp.Close()
		return fmt.Errorf("library sidecar: write %q: %w", path, err)
	}
	if err := tmp.Sync(); err != nil {
		_ = tmp.Close()
		return fmt.Errorf("library sidecar: fsync %q: %w", path, err)
	}
	if err := tmp.Close(); err != nil {
		return fmt.Errorf("library sidecar: close %q: %w", path, err)
	}
	if err := os.Rename(tmpPath, path); err != nil {
		return fmt.Errorf("library sidecar: rename %q: %w", path, err)
	}
	cleanup = false
	return syncPath(filepath.Dir(path))
}
