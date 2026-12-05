package data

import (
	"context"
	"crypto/sha256"
	"fmt"
	"path"
	"strings"

	"github.com/peerpolis/peerpolis/internal/library"
	pbv1 "github.com/peerpolis/peerpolis/pkg/protocol/v1"
)

// Library data-plane type aliases. They are aliases (not new named types) so the data
// plane can pass library values around without conversions.
type (
	StageHint = library.StageHint
	Stage     = library.Stage
	TrackMeta = library.TrackMeta
	Source    = library.Source
	Item      = library.Item
)

// libraryResolverBase aliases the frozen library seam so LibraryResolver can extend it
// with Root without conversions at call sites.
type libraryResolverBase = library.LibraryResolver

// LibraryResolver is the data-plane seam satisfied by *library.Service. It embeds the
// frozen library resolver interface and adds Root so mapped swarm storage can be rooted
// at the unified library instead of a pool lease directory.
type LibraryResolver interface {
	libraryResolverBase
	Root() string
}

// librarySeed is the outcome of resolving one pool manifest against the unified library.
type librarySeed struct {
	// Files maps torrent-relative POSIX file paths to canonical absolute library paths.
	Files map[string]string
	// Complete is true only when the manifest has at least one file and every manifest
	// file resolved to a present library item. When it is false the caller must fall back
	// to copying the swarm into the pool directory unchanged.
	Complete bool
}

// librarySeedPlan resolves every manifest file by its 32-byte BEP 52 pieces_root. The plan
// is complete only when at least one file exists and all of them are held by the library;
// a partial plan is never used for in-place seeding, because the torrent would then serve a
// mixture of canonical library files and not-yet-downloaded pool data.
func librarySeedPlan(ctx context.Context, manifest *pbv1.ContentManifest, resolver LibraryResolver) (librarySeed, error) {
	seed := librarySeed{Files: make(map[string]string)}
	if resolver == nil || manifest == nil || len(manifest.Files) == 0 {
		return seed, nil
	}
	resolved := 0
	allResolved := true
	for _, fe := range manifest.Files {
		if fe == nil {
			allResolved = false
			continue
		}
		relPOSIX, relOK := normalizeLibraryRelPOSIX(fe.GetRelativePath())
		if !relOK || len(fe.GetPiecesRoot()) != sha256.Size {
			allResolved = false
			continue
		}
		absPath, _, ok, err := resolver.ResolveByPiecesRoot(ctx, fe.GetPiecesRoot())
		if err != nil {
			return seed, fmt.Errorf("library seed plan: resolve %q: %w", fe.GetRelativePath(), err)
		}
		if !ok || absPath == "" {
			allResolved = false
			continue
		}
		seed.Files[relPOSIX] = absPath
		resolved++
	}
	seed.Complete = allResolved && resolved > 0 && resolved == len(manifest.Files)
	return seed, nil
}

// normalizeLibraryRelPOSIX validates and normalizes a manifest-relative POSIX path so it
// can be compared against torrent-relative metainfo paths.
func normalizeLibraryRelPOSIX(rel string) (string, bool) {
	rel = strings.TrimSpace(rel)
	if rel == "" || strings.ContainsRune(rel, 0) {
		return "", false
	}
	clean := path.Clean(rel)
	if clean == "." || clean == ".." || path.IsAbs(clean) || strings.HasPrefix(clean, "../") {
		return "", false
	}
	return clean, true
}
