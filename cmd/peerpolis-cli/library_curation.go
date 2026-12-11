package main

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"strings"
	"time"

	"github.com/peerpolis/peerpolis/internal/version"
	pbv1 "github.com/peerpolis/peerpolis/pkg/protocol/v1"
)

// Core M36 CLI: `library edit|artwork|merge|export|import`.
//
// The manifest file is assembled and validated client-side; the daemon only carries
// bounded pages of data (no filesystem paths over the wire).

const (
	cliManifestPageSize = 500
	cliArtworkMaxBytes  = 4 << 20
)

// runLibraryEdit implements `peerpolis-cli library edit`.
func runLibraryEdit(ctx context.Context, client pbv1.DaemonServiceClient, args []string, asJSON bool, out io.Writer) error {
	fs := flag.NewFlagSet("library edit", flag.ContinueOnError)
	var (
		contentID   string
		artist      string
		albumArtist string
		album       string
		title       string
		trackNo     uint
		discNo      uint
		year        uint
		dryRun      bool
	)
	fs.StringVar(&contentID, "content-id", "", `Content id ("sha256:<hex>") of the item to edit`)
	fs.StringVar(&artist, "artist", "", "New track artist")
	fs.StringVar(&albumArtist, "album-artist", "", "New album artist")
	fs.StringVar(&album, "album", "", "New album title")
	fs.StringVar(&title, "title", "", "New track title")
	fs.UintVar(&trackNo, "track", 0, "New track number (0..999)")
	fs.UintVar(&discNo, "disc", 0, "New disc number (0..999)")
	fs.UintVar(&year, "year", 0, "New release year (0..9999)")
	fs.BoolVar(&dryRun, "dry-run", false, "Preview the changes without writing")
	if err := fs.Parse(args[1:]); err != nil {
		return err
	}
	if strings.TrimSpace(contentID) == "" {
		return errors.New("usage: peerpolis-cli library edit --content-id <sha256:...> [--artist ...] [--album ...] [--dry-run]")
	}
	visited := map[string]bool{}
	fs.Visit(func(f *flag.Flag) { visited[f.Name] = true })
	patch := &pbv1.LibraryMetadataPatch{}
	if visited["artist"] {
		patch.Artist = &artist
	}
	if visited["album-artist"] {
		patch.AlbumArtist = &albumArtist
	}
	if visited["album"] {
		patch.Album = &album
	}
	if visited["title"] {
		patch.Title = &title
	}
	if visited["track"] {
		v := uint32(trackNo)
		patch.TrackNo = &v
	}
	if visited["disc"] {
		v := uint32(discNo)
		patch.DiscNo = &v
	}
	if visited["year"] {
		v := uint32(year)
		patch.Year = &v
	}
	if patch.Artist == nil && patch.AlbumArtist == nil && patch.Album == nil && patch.Title == nil &&
		patch.TrackNo == nil && patch.DiscNo == nil && patch.Year == nil {
		return errors.New("library edit: at least one field flag is required")
	}
	resp, err := client.EditLibraryMetadata(ctx, &pbv1.EditLibraryMetadataRequest{
		Key:   &pbv1.LibraryKey{ContentId: contentID},
		Patch: patch,
		Apply: !dryRun,
	})
	if err != nil {
		return fmt.Errorf("library edit: %w", err)
	}
	if asJSON {
		return writeJSON(out, resp)
	}
	for _, change := range resp.GetChanges() {
		if _, err := fmt.Fprintf(out, "change\t%s\t%q -> %q\n", change.GetField(), change.GetOldValue(), change.GetNewValue()); err != nil {
			return err
		}
	}
	applied := "preview"
	if resp.GetApplied() {
		applied = "applied"
	}
	_, err = fmt.Fprintf(out, "edit\t%s\tcontent_id=%s\tchanges=%d\tsidecar=%s\twarnings=%s\n",
		applied, resp.GetItem().GetContentId(), len(resp.GetChanges()), resp.GetSidecarStatus(),
		strings.Join(resp.GetWarnings(), ","))
	return err
}

// runLibraryArtwork implements `peerpolis-cli library artwork`.
func runLibraryArtwork(ctx context.Context, client pbv1.DaemonServiceClient, args []string, asJSON bool, out io.Writer) error {
	fs := flag.NewFlagSet("library artwork", flag.ContinueOnError)
	var (
		contentID string
		imagePath string
		remove    bool
		dryRun    bool
	)
	fs.StringVar(&contentID, "content-id", "", "Content id of any track of the album")
	fs.StringVar(&imagePath, "image", "", "Path to a JPEG/PNG/WebP image (max 4 MiB)")
	fs.BoolVar(&remove, "remove", false, "Remove the album-directory artwork")
	fs.BoolVar(&dryRun, "dry-run", false, "Validate without writing")
	if err := fs.Parse(args[1:]); err != nil {
		return err
	}
	if strings.TrimSpace(contentID) == "" {
		return errors.New("usage: peerpolis-cli library artwork --content-id <sha256:...> (--image <file> | --remove) [--dry-run]")
	}
	if remove && imagePath != "" {
		return errors.New("library artwork: --image and --remove are mutually exclusive")
	}
	if !remove && imagePath == "" {
		return errors.New("library artwork: --image or --remove is required")
	}
	var image []byte
	if imagePath != "" {
		data, err := os.ReadFile(imagePath)
		if err != nil {
			return fmt.Errorf("library artwork: read image: %w", err)
		}
		if len(data) > cliArtworkMaxBytes {
			return fmt.Errorf("library artwork: image exceeds %d bytes", cliArtworkMaxBytes)
		}
		image = data
	}
	resp, err := client.SetLibraryArtwork(ctx, &pbv1.SetLibraryArtworkRequest{
		Key:    &pbv1.LibraryKey{ContentId: contentID},
		Remove: remove,
		Image:  image,
		Apply:  !dryRun,
	})
	if err != nil {
		return fmt.Errorf("library artwork: %w", err)
	}
	if asJSON {
		return writeJSON(out, resp)
	}
	applied := "preview"
	if resp.GetApplied() {
		applied = "applied"
	}
	_, err = fmt.Fprintf(out, "artwork\t%s\tchanged=%t\tfile=%s\tbytes=%d\tmime=%s\twarnings=%s\n",
		applied, resp.GetChanged(), resp.GetFileName(), resp.GetSizeBytes(), resp.GetMimeType(),
		strings.Join(resp.GetWarnings(), ","))
	return err
}

// runLibraryMerge implements `peerpolis-cli library merge`.
func runLibraryMerge(ctx context.Context, client pbv1.DaemonServiceClient, args []string, asJSON bool, out io.Writer) error {
	fs := flag.NewFlagSet("library merge", flag.ContinueOnError)
	var (
		all       bool
		apply     bool
		canonical string
		maxFiles  uint
		groups    stringList
	)
	fs.BoolVar(&all, "all", false, "Select every detected duplicate group")
	fs.BoolVar(&apply, "apply", false, "Apply the merge (default is a dry run)")
	fs.StringVar(&canonical, "canonical", "", "Force one canonical content id (must be a group member)")
	fs.UintVar(&maxFiles, "max-files", 0, "Bound the duplicate scan (0 = daemon default)")
	fs.Var(&groups, "group", "Duplicate group id to merge (repeatable)")
	if err := fs.Parse(args[1:]); err != nil {
		return err
	}
	if !all && len(groups) == 0 {
		return errors.New("usage: peerpolis-cli library merge (--all | --group <id>...) [--canonical <content-id>] [--apply]")
	}
	if all && len(groups) > 0 {
		return errors.New("library merge: --all and --group are mutually exclusive")
	}
	resp, err := client.MergeLibraryDuplicates(ctx, &pbv1.MergeLibraryDuplicatesRequest{
		Apply:              apply,
		All:                all,
		GroupIds:           groups,
		CanonicalContentId: canonical,
		MaxFiles:           uint32(maxFiles),
	})
	if err != nil {
		return fmt.Errorf("library merge: %w", err)
	}
	if asJSON {
		return writeJSON(out, resp)
	}
	mode := "dry-run"
	if apply {
		mode = "applied"
	}
	if _, err := fmt.Fprintf(out, "merge\t%s\tgroups=%d\tmerged=%d\tbytes_reclaimed=%d\tskipped=%d\ttruncated=%t\n",
		mode, resp.GetGroupsFound(), resp.GetMerged(), resp.GetBytesReclaimed(), resp.GetSkipped(), resp.GetTruncated()); err != nil {
		return err
	}
	for _, group := range resp.GetGroups() {
		reason := group.GetReason()
		if _, err := fmt.Fprintf(out, "group\t%s\tkind=%s\tcanonical=%s\tdeletable=%t\treason=%s\treclaimable_bytes=%d\n",
			group.GetGroupId(), group.GetKind(), group.GetCanonicalContentId(), group.GetDeletable(), reason,
			group.GetReclaimableBytes()); err != nil {
			return err
		}
		for _, member := range group.GetMembers() {
			if _, err := fmt.Fprintf(out, "member\t%s\t%s\tindexed=%t\tcanonical=%t\tpinned=%t\tdeleted=%t\n",
				group.GetGroupId(), member.GetRelPath(), member.GetIndexed(), member.GetCanonical(),
				member.GetPinned(), member.GetDeleted()); err != nil {
				return err
			}
		}
	}
	return nil
}

// manifestGenerator identifies the producer without leaking host details.
type manifestGenerator struct {
	App     string `json:"app"`
	Version string `json:"version"`
}

type manifestCounts struct {
	Tracks  int   `json:"tracks"`
	Bytes   int64 `json:"bytes"`
	Albums  int   `json:"albums"`
	Present int   `json:"present"`
	Missing int   `json:"missing"`
}

// manifestDocument is the portable v1 document assembled by the CLI.
type manifestDocument struct {
	Kind            string                `json:"kind"`
	ManifestVersion int                   `json:"manifest_version"`
	Generator       manifestGenerator     `json:"generator"`
	GeneratedAt     string                `json:"generated_at"`
	MediaIncluded   bool                  `json:"media_included"`
	Library         manifestCounts        `json:"library"`
	EntriesSHA256   string                `json:"entries_sha256"`
	Tracks          []*pbv1.ManifestTrack `json:"tracks"`
	Pins            []*pbv1.ManifestPin   `json:"pins"`
}

// runLibraryExport implements `peerpolis-cli library export`.
func runLibraryExport(ctx context.Context, client pbv1.DaemonServiceClient, args []string, asJSON bool, out io.Writer) error {
	fs := flag.NewFlagSet("library export", flag.ContinueOnError)
	var (
		outPath string
		force   bool
	)
	fs.StringVar(&outPath, "out", "", "Destination manifest file")
	fs.BoolVar(&force, "force", false, "Overwrite an existing destination file")
	if err := fs.Parse(args[1:]); err != nil {
		return err
	}
	if strings.TrimSpace(outPath) == "" {
		return errors.New("usage: peerpolis-cli library export --out <file> [--force] [--json]")
	}
	if _, err := os.Stat(outPath); err == nil && !force {
		return fmt.Errorf("library export: %s already exists (use --force)", outPath)
	}
	tracks, generatedAt, fingerprint, err := collectManifestTracks(ctx, client)
	if err != nil {
		return fmt.Errorf("library export: %w", err)
	}
	pins, _, _, err := collectManifestPins(ctx, client)
	if err != nil {
		return fmt.Errorf("library export: %w", err)
	}
	doc := manifestDocument{
		Kind:            "peerpolis.library.manifest",
		ManifestVersion: 1,
		Generator:       manifestGenerator{App: "peerpolis", Version: version.String()},
		GeneratedAt:     time.Unix(generatedAt, 0).UTC().Format(time.RFC3339),
		MediaIncluded:   false,
		Library:         summarizeManifest(tracks),
		Tracks:          tracks,
		Pins:            pins,
	}
	hash, err := manifestEntriesHash(tracks, pins)
	if err != nil {
		return fmt.Errorf("library export: %w", err)
	}
	doc.EntriesSHA256 = hash
	encoded, err := json.MarshalIndent(doc, "", "  ")
	if err != nil {
		return fmt.Errorf("library export: encode: %w", err)
	}
	encoded = append(encoded, '\n')
	if err := writeFileAtomic(outPath, encoded, 0o644); err != nil {
		return fmt.Errorf("library export: %w", err)
	}
	if asJSON {
		return writeJSON(out, map[string]any{
			"path": outPath, "tracks": len(tracks), "pins": len(pins),
			"bytes": len(encoded), "fingerprint": fingerprint, "entries_sha256": hash,
		})
	}
	_, err = fmt.Fprintf(out, "exported\t%s\ttracks=%d\tpins=%d\tbytes=%d\tmedia_included=false\n",
		outPath, len(tracks), len(pins), len(encoded))
	return err
}

// runLibraryImport implements `peerpolis-cli library import`.
func runLibraryImport(ctx context.Context, client pbv1.DaemonServiceClient, args []string, asJSON bool, out io.Writer) error {
	fs := flag.NewFlagSet("library import", flag.ContinueOnError)
	var (
		manifestPath string
		apply        bool
		includePins  bool
		keepLocal    bool
	)
	fs.StringVar(&manifestPath, "manifest", "", "Manifest file to import")
	fs.BoolVar(&apply, "apply", false, "Apply the import (default is a dry run)")
	fs.BoolVar(&includePins, "include-pins", false, "Also restore retention pins for present content")
	fs.BoolVar(&keepLocal, "keep-local-tags", false, "Keep local tags instead of the manifest tags")
	if err := fs.Parse(args[1:]); err != nil {
		return err
	}
	if strings.TrimSpace(manifestPath) == "" {
		return errors.New("usage: peerpolis-cli library import --manifest <file> [--apply] [--include-pins] [--keep-local-tags]")
	}
	raw, err := os.ReadFile(manifestPath)
	if err != nil {
		return fmt.Errorf("library import: read manifest: %w", err)
	}
	var doc manifestDocument
	if err := json.Unmarshal(raw, &doc); err != nil {
		return fmt.Errorf("library import: decode manifest: %w", err)
	}
	if doc.Kind != "peerpolis.library.manifest" {
		return fmt.Errorf("library import: unsupported manifest kind %q", doc.Kind)
	}
	if doc.ManifestVersion != 1 {
		return fmt.Errorf("library import: unsupported manifest_version %d", doc.ManifestVersion)
	}
	if doc.MediaIncluded {
		return errors.New("library import: media_included=true is not supported (this manifest format carries no media)")
	}
	var (
		matched, reattached, conflicted, missing, rejected, tagsUpdated, pinsRestored uint32
		warnings                                                                      []string
		issues                                                                        []*pbv1.ManifestImportIssue
	)
	for start := 0; start < len(doc.Tracks); start += cliManifestPageSize {
		end := start + cliManifestPageSize
		if end > len(doc.Tracks) {
			end = len(doc.Tracks)
		}
		resp, err := client.ImportLibraryManifest(ctx, &pbv1.ImportLibraryManifestRequest{
			Tracks:      doc.Tracks[start:end],
			IncludePins: false,
			ApplyTags:   !keepLocal,
			Apply:       apply,
		})
		if err != nil {
			return fmt.Errorf("library import: tracks: %w", err)
		}
		matched += resp.GetMatched()
		reattached += resp.GetReattached()
		conflicted += resp.GetConflicted()
		missing += resp.GetMissing()
		rejected += resp.GetRejected()
		tagsUpdated += resp.GetTagsUpdated()
		warnings = append(warnings, resp.GetWarnings()...)
		issues = append(issues, resp.GetIssues()...)
	}
	if includePins {
		for start := 0; start < len(doc.Pins); start += cliManifestPageSize {
			end := start + cliManifestPageSize
			if end > len(doc.Pins) {
				end = len(doc.Pins)
			}
			resp, err := client.ImportLibraryManifest(ctx, &pbv1.ImportLibraryManifestRequest{
				Pins:        doc.Pins[start:end],
				IncludePins: true,
				Apply:       apply,
			})
			if err != nil {
				return fmt.Errorf("library import: pins: %w", err)
			}
			pinsRestored += resp.GetPinsRestored()
			warnings = append(warnings, resp.GetWarnings()...)
			issues = append(issues, resp.GetIssues()...)
		}
	}
	mode := "dry-run"
	if apply {
		mode = "applied"
	}
	if asJSON {
		return writeJSON(out, map[string]any{
			"mode": mode, "matched": matched, "reattached": reattached, "conflicted": conflicted,
			"missing": missing, "rejected": rejected, "tags_updated": tagsUpdated,
			"pins_restored": pinsRestored, "warnings": warnings, "issues": issues,
		})
	}
	if _, err := fmt.Fprintf(out, "import\t%s\tmatched=%d\treattached=%d\tconflicted=%d\tmissing=%d\trejected=%d\ttags_updated=%d\tpins_restored=%d\n",
		mode, matched, reattached, conflicted, missing, rejected, tagsUpdated, pinsRestored); err != nil {
		return err
	}
	if len(warnings) > 0 {
		if _, err := fmt.Fprintf(out, "warnings\t%s\n", strings.Join(warnings, ",")); err != nil {
			return err
		}
	}
	for _, issue := range issues {
		if _, err := fmt.Fprintf(out, "issue\t%s\t%s\t%s\t%s\n",
			issue.GetCode(), issue.GetContentId(), issue.GetRelPath(), issue.GetDetail()); err != nil {
			return err
		}
	}
	return nil
}

// collectManifestTracks pages through the export until the daemon reports the end.
func collectManifestTracks(ctx context.Context, client pbv1.DaemonServiceClient) ([]*pbv1.ManifestTrack, int64, string, error) {
	var (
		out         []*pbv1.ManifestTrack
		offset      uint32
		generatedAt int64
		fingerprint string
	)
	for {
		resp, err := client.ExportLibraryManifest(ctx, &pbv1.ExportLibraryManifestRequest{
			Section: pbv1.ManifestSection_MANIFEST_SECTION_TRACKS,
			Offset:  offset,
			Limit:   cliManifestPageSize,
		})
		if err != nil {
			return nil, 0, "", err
		}
		if generatedAt == 0 {
			generatedAt = resp.GetGeneratedAt()
		}
		fingerprint = resp.GetLibraryFingerprint()
		out = append(out, resp.GetTracks()...)
		if resp.GetNextOffset() <= offset || resp.GetNextOffset() >= resp.GetTotal() {
			break
		}
		offset = resp.GetNextOffset()
	}
	if generatedAt == 0 {
		generatedAt = time.Now().UTC().Unix()
	}
	return out, generatedAt, fingerprint, nil
}

// collectManifestPins pages through the pin export.
func collectManifestPins(ctx context.Context, client pbv1.DaemonServiceClient) ([]*pbv1.ManifestPin, int64, string, error) {
	var (
		out         []*pbv1.ManifestPin
		offset      uint32
		generatedAt int64
		fingerprint string
	)
	for {
		resp, err := client.ExportLibraryManifest(ctx, &pbv1.ExportLibraryManifestRequest{
			Section: pbv1.ManifestSection_MANIFEST_SECTION_PINS,
			Offset:  offset,
			Limit:   cliManifestPageSize,
		})
		if err != nil {
			return nil, 0, "", err
		}
		if generatedAt == 0 {
			generatedAt = resp.GetGeneratedAt()
		}
		fingerprint = resp.GetLibraryFingerprint()
		out = append(out, resp.GetPins()...)
		if resp.GetNextOffset() <= offset || resp.GetNextOffset() >= resp.GetTotal() {
			break
		}
		offset = resp.GetNextOffset()
	}
	return out, generatedAt, fingerprint, nil
}

// summarizeManifest computes the header counts without trusting a client value.
func summarizeManifest(tracks []*pbv1.ManifestTrack) manifestCounts {
	counts := manifestCounts{Tracks: len(tracks)}
	albums := make(map[string]struct{}, len(tracks))
	for _, tr := range tracks {
		counts.Bytes += tr.GetSizeBytes()
		switch tr.GetState() {
		case "present":
			counts.Present++
		case "missing":
			counts.Missing++
		}
		if tr.GetAlbum() != "" {
			albums[tr.GetAlbumArtist()+"\x00"+tr.GetAlbum()] = struct{}{}
		}
	}
	counts.Albums = len(albums)
	return counts
}

// manifestEntriesHash is an integrity check over the document body.
func manifestEntriesHash(tracks []*pbv1.ManifestTrack, pins []*pbv1.ManifestPin) (string, error) {
	body, err := json.Marshal(struct {
		Tracks []*pbv1.ManifestTrack `json:"tracks"`
		Pins   []*pbv1.ManifestPin   `json:"pins"`
	}{Tracks: tracks, Pins: pins})
	if err != nil {
		return "", err
	}
	sum := sha256.Sum256(body)
	return "sha256:" + hex.EncodeToString(sum[:]), nil
}

// writeFileAtomic writes data through a temp file + fsync + rename.
func writeFileAtomic(path string, data []byte, mode os.FileMode) error {
	dir := filepath.Dir(path)
	tmp, err := os.CreateTemp(dir, ".peerpolis-manifest-*.tmp")
	if err != nil {
		return err
	}
	tmpPath := tmp.Name()
	cleanup := true
	defer func() {
		if cleanup {
			_ = os.Remove(tmpPath)
		}
	}()
	if err := tmp.Chmod(mode); err != nil {
		_ = tmp.Close()
		return err
	}
	if _, err := tmp.Write(data); err != nil {
		_ = tmp.Close()
		return err
	}
	if err := tmp.Sync(); err != nil {
		_ = tmp.Close()
		return err
	}
	if err := tmp.Close(); err != nil {
		return err
	}
	if err := os.Rename(tmpPath, path); err != nil {
		return err
	}
	cleanup = false
	return nil
}
