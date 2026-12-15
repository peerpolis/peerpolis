package data

import (
	"context"
	"errors"
	"fmt"
	"io"
	"os"
	"path"
	"strings"
	"sync"

	g "github.com/anacrolix/generics"
	"github.com/anacrolix/torrent/metainfo"
	"github.com/anacrolix/torrent/storage"
)

var errLibrarySeedPieceNotHeld = errors.New("library seed storage: piece is not held by the canonical library")

// librarySeedFile maps one torrent file entry to a canonical library file.
// Size must equal the metainfo file length; the reconciler verifies that before
// constructing the storage adapter.
type librarySeedFile struct {
	FileIndex      int
	TorrentRelPath string
	AbsPath        string
	Size           int64
}

type librarySeedExtent struct {
	index   int
	start   int64
	end     int64
	length  int64
	padding bool
	absPath string
	mapped  bool
	relPath string
}

type librarySeedPiece struct {
	storage *libraryBackedSeedStorage
	index   int
	offset  int64
	length  int64
}

// libraryBackedSeedStorage is a read-only anacrolix/torrent storage adapter
// backed directly by canonical library files. It never writes, never creates
// placeholders, keeps no persistent file descriptors open, and advertises only
// pieces wholly covered by present canonical library files (or padding/gaps).
type libraryBackedSeedStorage struct {
	mu          sync.Mutex
	mappings    []librarySeedFile
	info        *metainfo.Info
	extents     []librarySeedExtent
	pieceHeld   []bool
	complete    map[int]bool
	initialized bool
	closed      bool
}

func newLibraryBackedSeedStorage(mappings []librarySeedFile) *libraryBackedSeedStorage {
	return &libraryBackedSeedStorage{
		mappings: append([]librarySeedFile(nil), mappings...),
		complete: make(map[int]bool),
	}
}

func (s *libraryBackedSeedStorage) OpenTorrent(_ context.Context, info *metainfo.Info, _ metainfo.Hash) (storage.TorrentImpl, error) {
	if info == nil {
		return storage.TorrentImpl{}, errors.New("library seed storage: nil metainfo info")
	}
	if info.PieceLength <= 0 {
		return storage.TorrentImpl{}, errors.New("library seed storage: invalid piece length")
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.closed {
		return storage.TorrentImpl{}, os.ErrClosed
	}
	s.info = info
	s.buildLayoutLocked(info)
	return storage.TorrentImpl{
		Piece: func(p metainfo.Piece) storage.PieceImpl {
			return &librarySeedPiece{storage: s, index: p.Index(), offset: p.Offset(), length: p.Length()}
		},
		PieceWithHash: func(p metainfo.Piece, _ g.Option[[]byte]) storage.PieceImpl {
			return &librarySeedPiece{storage: s, index: p.Index(), offset: p.Offset(), length: p.Length()}
		},
		Close: s.Close,
	}, nil
}

func (s *libraryBackedSeedStorage) buildLayoutLocked(info *metainfo.Info) {
	byIndex := make(map[int]librarySeedFile, len(s.mappings))
	byPath := make(map[string]librarySeedFile, len(s.mappings))
	for _, m := range s.mappings {
		byIndex[m.FileIndex] = m
		if p, err := normalizeTorrentRelPOSIX(m.TorrentRelPath); err == nil {
			byPath[p] = m
		}
	}
	rawFiles := info.UpvertedFiles()
	extents := make([]librarySeedExtent, 0, len(rawFiles))
	var offset int64
	pieceLen := info.PieceLength
	for i, fi := range rawFiles {
		start := offset
		end := offset + fi.Length
		rel := torrentFileRelPOSIX(info, &fi)
		padding := strings.Contains(fi.Attr, "p")
		ext := librarySeedExtent{
			index:   i,
			start:   start,
			end:     end,
			length:  fi.Length,
			padding: padding,
			relPath: rel,
		}
		if !padding && fi.Length > 0 {
			m, ok := byIndex[i]
			if !ok {
				if pm, found := byPath[rel]; found {
					m, ok = pm, true
				}
			}
			if ok && strings.TrimSpace(m.AbsPath) != "" && m.Size == fi.Length {
				if st, err := os.Stat(m.AbsPath); err == nil && st.Mode().IsRegular() && st.Size() == fi.Length {
					ext.absPath = m.AbsPath
					ext.mapped = true
				}
			}
		}
		extents = append(extents, ext)
		offset += fi.Length
		if info.FilesArePieceAligned() {
			offset = ((offset + pieceLen - 1) / pieceLen) * pieceLen
		}
	}
	s.extents = extents
	numPieces := info.NumPieces()
	held := make([]bool, numPieces)
	for pi := 0; pi < numPieces; pi++ {
		p := info.Piece(pi)
		start := p.Offset()
		end := start + p.Length()
		ok := true
		for i := range extents {
			ext := &extents[i]
			if ext.length <= 0 || ext.padding {
				continue
			}
			if ext.end <= start || ext.start >= end {
				continue
			}
			if !ext.mapped {
				ok = false
				break
			}
		}
		held[pi] = ok
	}
	s.pieceHeld = held
	s.complete = make(map[int]bool)
	s.initialized = true
}

func (s *libraryBackedSeedStorage) heldPieces() []int {
	s.mu.Lock()
	defer s.mu.Unlock()
	out := make([]int, 0, len(s.pieceHeld))
	for i, held := range s.pieceHeld {
		if held {
			out = append(out, i)
		}
	}
	return out
}

func (s *libraryBackedSeedStorage) heldCount() int {
	s.mu.Lock()
	defer s.mu.Unlock()
	n := 0
	for _, held := range s.pieceHeld {
		if held {
			n++
		}
	}
	return n
}

func (s *libraryBackedSeedStorage) pieceHeldByIndex(index int) bool {
	s.mu.Lock()
	defer s.mu.Unlock()
	return index >= 0 && index < len(s.pieceHeld) && s.pieceHeld[index]
}

func (s *libraryBackedSeedStorage) pieceComplete(index int) bool {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.complete[index]
}

func (s *libraryBackedSeedStorage) Close() error {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.closed = true
	s.complete = make(map[int]bool)
	return nil
}

func (p *librarySeedPiece) ReadAt(b []byte, off int64) (int, error) {
	if off < 0 {
		return 0, os.ErrInvalid
	}
	if len(b) == 0 || off >= p.length {
		return 0, nil
	}
	maxRead := p.length - off
	if int64(len(b)) > maxRead {
		b = b[:maxRead]
	}
	s := p.storage
	if s == nil {
		return 0, os.ErrClosed
	}
	s.mu.Lock()
	if s.closed {
		s.mu.Unlock()
		return 0, os.ErrClosed
	}
	if p.index < 0 || p.index >= len(s.pieceHeld) || !s.pieceHeld[p.index] {
		s.mu.Unlock()
		return 0, errLibrarySeedPieceNotHeld
	}
	extents := s.extents
	s.mu.Unlock()

	// Clear the buffer so implicit piece-alignment gaps and BEP 47 padding
	// files read as zero bytes.
	clear(b)
	abs := p.offset + off
	wantEnd := abs + int64(len(b))
	pos := 0
	for _, ext := range extents {
		if ext.end <= abs || ext.start >= wantEnd {
			continue
		}
		segStart := max(ext.start, abs)
		segEnd := min(ext.end, wantEnd)
		if ext.padding || !ext.mapped || ext.length <= 0 {
			// Padding bytes are already zero in b.
			continue
		}
		bufOff := int(segStart - abs)
		need := int(segEnd - segStart)
		fileOff := segStart - ext.start
		n, err := readFileRangeAt(ext.absPath, b[bufOff:bufOff+need], fileOff)
		if err != nil {
			return bufOff + n, err
		}
		if n != need {
			return bufOff + n, io.ErrUnexpectedEOF
		}
		pos = bufOff + need
	}
	_ = pos
	return len(b), nil
}

func readFileRangeAt(absPath string, buf []byte, off int64) (int, error) {
	f, err := os.Open(absPath)
	if err != nil {
		return 0, err
	}
	defer func() { _ = f.Close() }()
	n, err := f.ReadAt(buf, off)
	if errors.Is(err, io.EOF) && n == len(buf) {
		err = nil
	}
	return n, err
}

func (p *librarySeedPiece) WriteAt(_ []byte, _ int64) (int, error) {
	return 0, fmt.Errorf("library seed storage: read-only canonical library: %w", os.ErrPermission)
}

func (p *librarySeedPiece) MarkComplete() error {
	if p.storage == nil {
		return os.ErrClosed
	}
	p.storage.mu.Lock()
	defer p.storage.mu.Unlock()
	if p.storage.closed {
		return os.ErrClosed
	}
	if p.index < 0 || p.index >= len(p.storage.pieceHeld) || !p.storage.pieceHeld[p.index] {
		return errLibrarySeedPieceNotHeld
	}
	p.storage.complete[p.index] = true
	return nil
}

func (p *librarySeedPiece) MarkNotComplete() error {
	if p.storage == nil {
		return os.ErrClosed
	}
	p.storage.mu.Lock()
	defer p.storage.mu.Unlock()
	delete(p.storage.complete, p.index)
	return nil
}

func (p *librarySeedPiece) Completion() storage.Completion {
	if p.storage == nil {
		return storage.Completion{Ok: true, Complete: false}
	}
	p.storage.mu.Lock()
	defer p.storage.mu.Unlock()
	if p.storage.closed {
		return storage.Completion{Ok: false, Err: os.ErrClosed}
	}
	if p.index < 0 || p.index >= len(p.storage.pieceHeld) || !p.storage.pieceHeld[p.index] {
		return storage.Completion{Ok: true, Complete: false}
	}
	return storage.Completion{Ok: true, Complete: p.storage.complete[p.index]}
}

func normalizeTorrentRelPOSIX(raw string) (string, error) {
	p := strings.TrimSpace(strings.ReplaceAll(raw, "\\", "/"))
	if p == "" || strings.ContainsRune(p, 0) {
		return "", errors.New("empty torrent relative path")
	}
	clean := path.Clean(p)
	if clean == "." || clean == ".." || path.IsAbs(clean) || strings.HasPrefix(clean, "../") {
		return "", fmt.Errorf("unsafe torrent relative path %q", raw)
	}
	return clean, nil
}
