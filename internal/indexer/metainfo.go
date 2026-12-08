package indexer

import (
	"bytes"
	"context"
	"crypto/sha1"
	"crypto/sha256"
	"errors"
	"fmt"
	"io"
	"io/fs"
	"os"
	"path"
	"path/filepath"
	"sort"
	"strconv"
	"strings"
	"time"

	"github.com/anacrolix/torrent/bencode"
	"github.com/anacrolix/torrent/merkle"
	"github.com/anacrolix/torrent/metainfo"
	infohash_v2 "github.com/anacrolix/torrent/types/infohash-v2"
	ppcrypto "github.com/peerpolis/peerpolis/internal/crypto"
	pbv1 "github.com/peerpolis/peerpolis/pkg/protocol/v1"
)

const (
	// MinPieceLength is the minimum BEP 52 piece length (16 KiB).
	MinPieceLength uint32 = 16 * 1024
)

// IndexOptions configures BEP 52 (and optional v1+v2 hybrid) indexing of a local file or directory.
type IndexOptions struct {
	LocalPath            string
	Title                string
	SwarmVisibility      pbv1.SwarmVisibility
	GenerateHybrid       bool
	PublicTrackers       []string
	RequestProactiveSeed bool
	PieceLength          uint32
	ExcludeSubpaths      []string
	CreatedAt            int64
}

// IndexResult contains the signed ContentManifest, canonical BEP 52 / hybrid .torrent metainfo bytes,
// and parsed metainfo metadata.
type IndexResult struct {
	Manifest      *pbv1.ContentManifest
	MetaInfo      *metainfo.MetaInfo
	MetaInfoBytes []byte
	InfoHashV2    infohash_v2.T
	InfoHashV1    metainfo.Hash
	HasV1         bool
	RootPath      string
	IsDirectory   bool
	AllowedFiles  map[string]struct{}
}

type scannedFile struct {
	absPath      string
	relParts     []string
	relPOSIX     string
	size         int64
	mimeType     string
	tags         map[string]string
	piecesRoot   [sha256.Size]byte
	hasRoot      bool
	pieceLayer   string
	v1PieceBytes []byte
}

// IndexPath hashes a local file or directory strictly read-only into a deterministic BEP 52
// (or v1+v2 hybrid) MetaInfo and signed ContentManifest.
func IndexPath(ctx context.Context, id *ppcrypto.Identity, opts IndexOptions) (*IndexResult, error) {
	if id == nil {
		return nil, errors.New("index path: nil identity")
	}
	if strings.TrimSpace(opts.LocalPath) == "" {
		return nil, errors.New("index path: local_path must not be empty")
	}
	if opts.SwarmVisibility == pbv1.SwarmVisibility_SWARM_VISIBILITY_UNSPECIFIED {
		opts.SwarmVisibility = pbv1.SwarmVisibility_SWARM_VISIBILITY_ISOLATED
	}

	absRoot, err := filepath.Abs(opts.LocalPath)
	if err != nil {
		return nil, fmt.Errorf("index path %q: abs: %w", opts.LocalPath, err)
	}
	absRoot = filepath.Clean(absRoot)

	// Resolve symlinks on the root itself so boundary checks compare canonical paths.
	evalRoot, err := filepath.EvalSymlinks(absRoot)
	if err != nil {
		return nil, fmt.Errorf("index path %q: stat/eval root: %w", absRoot, err)
	}

	rootInfo, err := os.Stat(evalRoot)
	if err != nil {
		return nil, fmt.Errorf("index path %q: stat: %w", evalRoot, err)
	}

	excludedAbs, err := normalizeExcludedPaths(evalRoot, opts.ExcludeSubpaths)
	if err != nil {
		return nil, fmt.Errorf("index path %q: normalize exclude paths: %w", evalRoot, err)
	}

	isDir := rootInfo.IsDir()
	title := strings.TrimSpace(opts.Title)
	if title == "" {
		title = filepath.Base(evalRoot)
	}

	files, totalSize, err := collectFiles(ctx, evalRoot, isDir, excludedAbs)
	if err != nil {
		return nil, fmt.Errorf("index path %q: scan files: %w", evalRoot, err)
	}
	if len(files) == 0 {
		return nil, fmt.Errorf("index path %q: no regular files found to index", evalRoot)
	}

	pieceLen, err := choosePieceLength(opts.PieceLength, totalSize)
	if err != nil {
		return nil, fmt.Errorf("index path %q: %w", evalRoot, err)
	}

	// Enforce visibility invariants: ISOLATED never emits hybrid v1 or public trackers.
	isIsolated := opts.SwarmVisibility == pbv1.SwarmVisibility_SWARM_VISIBILITY_ISOLATED
	generateHybrid := opts.GenerateHybrid && !isIsolated
	var publicTrackers []string
	if !isIsolated {
		for _, tr := range opts.PublicTrackers {
			trimmed := strings.TrimSpace(tr)
			if trimmed != "" {
				publicTrackers = append(publicTrackers, trimmed)
			}
		}
	}

	pieceLayers := make(map[string]string)
	allowedFiles := make(map[string]struct{}, len(files))

	for i := range files {
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		if err := hashFileBEP52(ctx, &files[i], int64(pieceLen)); err != nil {
			return nil, fmt.Errorf("index path %q: hash %s: %w", evalRoot, files[i].relPOSIX, err)
		}
		meta := ExtractMediaMetadata(files[i].absPath)
		if meta.MimeType != "" {
			files[i].mimeType = meta.MimeType
		}
		if len(meta.Tags) > 0 {
			files[i].tags = meta.Tags
		}
		if files[i].hasRoot && files[i].pieceLayer != "" {
			pieceLayers[string(files[i].piecesRoot[:])] = files[i].pieceLayer
		}
		allowedFiles[files[i].relPOSIX] = struct{}{}
	}

	info := metainfo.Info{
		PieceLength: int64(pieceLen),
		Name:        filepath.Base(evalRoot),
		MetaVersion: 2,
		FileTree:    buildFileTree(files),
	}
	if isIsolated {
		priv := true
		info.Private = &priv
	}

	if generateHybrid {
		if err := populateHybridV1(ctx, &info, files, isDir, int64(pieceLen)); err != nil {
			return nil, fmt.Errorf("index path %q: hybrid v1: %w", evalRoot, err)
		}
	}

	if err := info.FileTree.Validate(); err != nil {
		return nil, fmt.Errorf("index path %q: validate file tree: %w", evalRoot, err)
	}
	if err := metainfo.ValidatePieceLayers(pieceLayers, &info.FileTree, info.PieceLength); err != nil {
		return nil, fmt.Errorf("index path %q: validate piece layers: %w", evalRoot, err)
	}

	infoBytes, err := bencode.Marshal(&info)
	if err != nil {
		return nil, fmt.Errorf("index path %q: marshal info: %w", evalRoot, err)
	}

	v2Hash := infohash_v2.HashBytes(infoBytes)
	var v1Hash metainfo.Hash
	var v1Bytes []byte
	if generateHybrid {
		v1Hash = metainfo.HashBytes(infoBytes)
		v1Bytes = append([]byte(nil), v1Hash[:]...)
	}

	createdAt := opts.CreatedAt
	if createdAt <= 0 {
		createdAt = time.Now().UTC().Unix()
	}

	mi := &metainfo.MetaInfo{
		InfoBytes:    infoBytes,
		CreatedBy:    "PeerPolis/1.2",
		CreationDate: createdAt,
	}
	if len(pieceLayers) > 0 {
		mi.PieceLayers = pieceLayers
	}
	if len(publicTrackers) > 0 {
		mi.Announce = publicTrackers[0]
		tiers := make(metainfo.AnnounceList, 0, len(publicTrackers))
		for _, tr := range publicTrackers {
			tiers = append(tiers, []string{tr})
		}
		mi.AnnounceList = tiers
	}

	var miBuf bytes.Buffer
	if err := mi.Write(&miBuf); err != nil {
		return nil, fmt.Errorf("index path %q: encode metainfo: %w", evalRoot, err)
	}

	manifestFiles := make([]*pbv1.FileEntry, 0, len(files))
	for _, f := range files {
		var rootSlice []byte
		if f.hasRoot {
			rootSlice = append([]byte(nil), f.piecesRoot[:]...)
		}
		var tagsCopy map[string]string
		if len(f.tags) > 0 {
			tagsCopy = make(map[string]string, len(f.tags))
			for k, v := range f.tags {
				tagsCopy[k] = v
			}
		}
		manifestFiles = append(manifestFiles, &pbv1.FileEntry{
			RelativePath: f.relPOSIX,
			SizeBytes:    uint64(f.size),
			PiecesRoot:   rootSlice,
			MimeType:     f.mimeType,
			Tags:         tagsCopy,
		})
	}

	manifest := &pbv1.ContentManifest{
		InfoHashV2:           append([]byte(nil), v2Hash[:]...),
		PieceLength:          pieceLen,
		Title:                title,
		IsDirectory:          isDir,
		RequestProactiveSeed: opts.RequestProactiveSeed,
		TotalSizeBytes:       uint64(totalSize),
		Files:                manifestFiles,
		CreatedAt:            createdAt,
		SwarmVisibility:      opts.SwarmVisibility,
		InfoHashV1:           v1Bytes,
		PublicTrackers:       publicTrackers,
	}
	if err := id.SignContentManifest(manifest); err != nil {
		return nil, fmt.Errorf("index path %q: sign manifest: %w", evalRoot, err)
	}

	return &IndexResult{
		Manifest:      manifest,
		MetaInfo:      mi,
		MetaInfoBytes: miBuf.Bytes(),
		InfoHashV2:    v2Hash,
		InfoHashV1:    v1Hash,
		HasV1:         generateHybrid,
		RootPath:      evalRoot,
		IsDirectory:   isDir,
		AllowedFiles:  allowedFiles,
	}, nil
}

func normalizeExcludedPaths(evalRoot string, excludes []string) (map[string]struct{}, error) {
	out := make(map[string]struct{}, len(excludes))
	for _, ex := range excludes {
		if strings.TrimSpace(ex) == "" {
			continue
		}
		absEx := ex
		if !filepath.IsAbs(absEx) {
			absEx = filepath.Join(evalRoot, absEx)
		}
		absEx = filepath.Clean(absEx)
		if resolved, err := filepath.EvalSymlinks(absEx); err == nil {
			absEx = filepath.Clean(resolved)
		}
		out[absEx] = struct{}{}
	}
	return out, nil
}

func collectFiles(ctx context.Context, evalRoot string, isDir bool, excluded map[string]struct{}) ([]scannedFile, int64, error) {
	if !isDir {
		st, err := os.Stat(evalRoot)
		if err != nil {
			return nil, 0, err
		}
		if !st.Mode().IsRegular() {
			return nil, 0, fmt.Errorf("path %q is not a regular file", evalRoot)
		}
		base := filepath.Base(evalRoot)
		return []scannedFile{{
			absPath:  evalRoot,
			relParts: []string{base},
			relPOSIX: base,
			size:     st.Size(),
			mimeType: detectMimeType(base),
		}}, st.Size(), nil
	}

	var files []scannedFile
	var totalSize int64

	err := filepath.WalkDir(evalRoot, func(current string, d fs.DirEntry, walkErr error) error {
		if walkErr != nil {
			return walkErr
		}
		if err := ctx.Err(); err != nil {
			return err
		}

		cleanCurrent := filepath.Clean(current)
		if cleanCurrent != evalRoot {
			if _, skip := excluded[cleanCurrent]; skip {
				if d.IsDir() {
					return filepath.SkipDir
				}
				return nil
			}
		}

		// Guard against symlink escapes outside evalRoot.
		if d.Type()&fs.ModeSymlink != 0 {
			resolved, err := filepath.EvalSymlinks(cleanCurrent)
			if err != nil {
				return fmt.Errorf("resolve symlink %q: %w", cleanCurrent, err)
			}
			if !isWithinRoot(evalRoot, resolved) {
				return fmt.Errorf("symlink %q escapes mount root %q", cleanCurrent, evalRoot)
			}
			// Skip symlinks to keep read-only directory walks deterministic and cycle-free.
			return nil
		}

		if d.IsDir() {
			return nil
		}
		if !d.Type().IsRegular() {
			return nil
		}

		info, err := d.Info()
		if err != nil {
			return err
		}
		rel, err := filepath.Rel(evalRoot, cleanCurrent)
		if err != nil {
			return err
		}
		relPOSIX := path.Clean(filepath.ToSlash(rel))
		if relPOSIX == "." || strings.HasPrefix(relPOSIX, "../") || relPOSIX == ".." {
			return fmt.Errorf("invalid relative path %q", relPOSIX)
		}

		parts := strings.Split(relPOSIX, "/")
		files = append(files, scannedFile{
			absPath:  cleanCurrent,
			relParts: parts,
			relPOSIX: relPOSIX,
			size:     info.Size(),
			mimeType: detectMimeType(parts[len(parts)-1]),
		})
		totalSize += info.Size()
		return nil
	})
	if err != nil {
		return nil, 0, err
	}

	// Deterministic lexicographical ordering by path components (matches BEP 52 FileTree traversal).
	sort.Slice(files, func(i, j int) bool {
		return comparePathParts(files[i].relParts, files[j].relParts) < 0
	})
	return files, totalSize, nil
}

func comparePathParts(a, b []string) int {
	n := len(a)
	if len(b) < n {
		n = len(b)
	}
	for i := 0; i < n; i++ {
		if a[i] != b[i] {
			if a[i] < b[i] {
				return -1
			}
			return 1
		}
	}
	switch {
	case len(a) < len(b):
		return -1
	case len(a) > len(b):
		return 1
	default:
		return 0
	}
}

func isWithinRoot(root, candidate string) bool {
	rel, err := filepath.Rel(root, candidate)
	if err != nil {
		return false
	}
	return rel == "." || (rel != ".." && !strings.HasPrefix(rel, ".."+string(filepath.Separator)))
}

func choosePieceLength(requested uint32, totalSize int64) (uint32, error) {
	if requested != 0 {
		if requested < MinPieceLength || (requested&(requested-1)) != 0 {
			return 0, fmt.Errorf("piece_length %d must be a power of 2 >= %d", requested, MinPieceLength)
		}
		return requested, nil
	}
	switch {
	case totalSize <= 1<<20:
		return 16 * 1024, nil
	case totalSize <= 16<<20:
		return 32 * 1024, nil
	case totalSize <= 64<<20:
		return 64 * 1024, nil
	case totalSize <= 512<<20:
		return 256 * 1024, nil
	default:
		return 1024 * 1024, nil
	}
}

// ComputeFilePiecesRoot computes the 32-byte BEP 52 Merkle root for a regular
// non-empty file using PeerPolis's canonical piece-length selection.
func ComputeFilePiecesRoot(ctx context.Context, filePath string) ([]byte, error) {
	info, err := os.Stat(filePath)
	if err != nil {
		return nil, fmt.Errorf("pieces_root stat %q: %w", filePath, err)
	}
	if !info.Mode().IsRegular() {
		return nil, fmt.Errorf("pieces_root %q: not a regular file", filePath)
	}
	if info.Size() == 0 {
		return nil, nil
	}
	pieceLen, err := choosePieceLength(0, info.Size())
	if err != nil {
		return nil, err
	}
	sf := scannedFile{
		absPath: filePath,
		size:    info.Size(),
	}
	if err := hashFileBEP52(ctx, &sf, int64(pieceLen)); err != nil {
		return nil, err
	}
	if !sf.hasRoot {
		return nil, nil
	}
	root := make([]byte, sha256.Size)
	copy(root, sf.piecesRoot[:])
	return root, nil
}

// hashFileBEP52 computes the BEP 52 SHA-256 Merkle root and piece layer hashes for a single file.
func hashFileBEP52(ctx context.Context, sf *scannedFile, pieceLength int64) error {
	if sf.size == 0 {
		sf.hasRoot = false
		return nil
	}

	f, err := os.Open(sf.absPath)
	if err != nil {
		return err
	}
	defer func() { _ = f.Close() }()

	blocksPerPiece := int(pieceLength / merkle.BlockSize)
	buf := make([]byte, merkle.BlockSize)
	var allBlockHashes [][sha256.Size]byte

	for {
		if err := ctx.Err(); err != nil {
			return err
		}
		n, rerr := io.ReadFull(f, buf)
		if n > 0 {
			allBlockHashes = append(allBlockHashes, sha256.Sum256(buf[:n]))
		}
		if rerr == io.EOF || errors.Is(rerr, io.ErrUnexpectedEOF) {
			break
		}
		if rerr != nil {
			return rerr
		}
	}

	if sf.size <= pieceLength {
		sf.piecesRoot = merkle.RootWithPadHash(allBlockHashes, [sha256.Size]byte{})
		sf.hasRoot = true
		return nil
	}

	// File spans multiple pieces: compute piece-level Merkle hashes and build the BEP 52 piece layer.
	numPieces := (len(allBlockHashes) + blocksPerPiece - 1) / blocksPerPiece
	layerHashes := make([][sha256.Size]byte, numPieces)
	var layerBuf bytes.Buffer
	layerBuf.Grow(numPieces * sha256.Size)

	for p := 0; p < numPieces; p++ {
		start := p * blocksPerPiece
		end := start + blocksPerPiece
		if end > len(allBlockHashes) {
			end = len(allBlockHashes)
		}
		pieceBlocks := make([][sha256.Size]byte, blocksPerPiece)
		copy(pieceBlocks, allBlockHashes[start:end])
		// Remaining blocks in the last piece stay zero-filled ([32]byte{}) per BEP 52.
		layerHashes[p] = merkle.Root(pieceBlocks)
		_, _ = layerBuf.Write(layerHashes[p][:])
	}

	sf.piecesRoot = merkle.RootWithPadHash(layerHashes, metainfo.HashForPiecePad(pieceLength))
	sf.hasRoot = true
	sf.pieceLayer = layerBuf.String()
	return nil
}

func buildFileTree(files []scannedFile) metainfo.FileTree {
	root := metainfo.FileTree{Dir: make(map[string]metainfo.FileTree)}
	for _, f := range files {
		insertFileTreeNode(&root, f.relParts, f)
	}
	return root
}

func insertFileTreeNode(node *metainfo.FileTree, parts []string, f scannedFile) {
	if node.Dir == nil {
		node.Dir = make(map[string]metainfo.FileTree)
	}
	key := parts[0]
	if len(parts) == 1 {
		var piecesRootStr string
		if f.hasRoot {
			piecesRootStr = string(f.piecesRoot[:])
		}
		node.Dir[key] = metainfo.FileTree{
			File: metainfo.FileTreeFile{
				Length:     f.size,
				PiecesRoot: piecesRootStr,
			},
		}
		return
	}
	child := node.Dir[key]
	insertFileTreeNode(&child, parts[1:], f)
	node.Dir[key] = child
}

// populateHybridV1 appends BEP 3 + BEP 47 v1 fields to info while preserving BEP 52 piece alignment.
func populateHybridV1(ctx context.Context, info *metainfo.Info, files []scannedFile, isDir bool, pieceLength int64) error {
	if !isDir && len(files) == 1 {
		sf := files[0]
		info.Length = sf.size
		pieces, err := hashFileSHA1Pieces(ctx, sf.absPath, pieceLength, 0)
		if err != nil {
			return err
		}
		info.Pieces = pieces
		return nil
	}

	// Determine the index of the last non-empty file (no trailing BEP 47 pad needed after it).
	lastNonEmpty := -1
	for i, sf := range files {
		if sf.size > 0 {
			lastNonEmpty = i
		}
	}

	var v1Files []metainfo.FileInfo
	var piecesBuf bytes.Buffer

	for i, sf := range files {
		if err := ctx.Err(); err != nil {
			return err
		}
		v1Files = append(v1Files, metainfo.FileInfo{
			Length: sf.size,
			Path:   append([]string(nil), sf.relParts...),
		})
		if sf.size == 0 {
			continue
		}

		var padLen int64
		if i < lastNonEmpty {
			if rem := sf.size % pieceLength; rem != 0 {
				padLen = pieceLength - rem
				v1Files = append(v1Files, metainfo.FileInfo{
					Length:            padLen,
					Path:              []string{".pad", strconv.FormatInt(padLen, 10)},
					ExtendedFileAttrs: metainfo.ExtendedFileAttrs{Attr: "p"},
				})
			}
		}

		filePieces, err := hashFileSHA1Pieces(ctx, sf.absPath, pieceLength, padLen)
		if err != nil {
			return err
		}
		_, _ = piecesBuf.Write(filePieces)
	}

	info.Files = v1Files
	info.Pieces = piecesBuf.Bytes()
	return nil
}

func hashFileSHA1Pieces(ctx context.Context, absPath string, pieceLength, padLen int64) ([]byte, error) {
	f, err := os.Open(absPath)
	if err != nil {
		return nil, err
	}
	defer func() { _ = f.Close() }()

	var reader io.Reader = f
	if padLen > 0 {
		reader = io.MultiReader(f, io.LimitReader(zeroReader{}, padLen))
	}

	buf := make([]byte, pieceLength)
	var out bytes.Buffer
	for {
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		n, rerr := io.ReadFull(reader, buf)
		if n > 0 {
			sum := sha1.Sum(buf[:n])
			_, _ = out.Write(sum[:])
		}
		if rerr == io.EOF || errors.Is(rerr, io.ErrUnexpectedEOF) {
			break
		}
		if rerr != nil {
			return nil, rerr
		}
	}
	return out.Bytes(), nil
}

type zeroReader struct{}

func (zeroReader) Read(p []byte) (int, error) {
	for i := range p {
		p[i] = 0
	}
	return len(p), nil
}
