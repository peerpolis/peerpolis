package library

import (
	"context"
	"errors"
	"fmt"
	"os"
	"path/filepath"
)

// IngestEntry is one staged file in a batch external-source import. RelPath is the
// POSIX path relative to the staging transfer directory returned by StageReserve.
type IngestEntry struct {
	// RelPath is the staged file location relative to the transfer directory.
	RelPath string
	// Meta is the tag-derived metadata used for canonical naming.
	Meta TrackMeta
	// SourceKind is the external transport that produced the bytes: torrent, http or zip.
	// It is carried for archive job bookkeeping and provenance; not persisted by this API.
	SourceKind string
	// SourceID is the external source identifier (for archive.org, the item identifier).
	SourceID string
	// SourcePath is the original file name or ZIP entry name.
	SourcePath string
	// Quality is the source quality label (for example "flac" or "vbr_v0").
	Quality string
	// PinKind retains the imported content; empty defaults to PinDeliberate.
	PinKind PinKind
	// ScopeType and ScopeID scope the pin (for archive.org: "archive_org"/identifier).
	ScopeType string
	ScopeID   string
	// PiecesRoot is the BEP 52 file root when known, stored for cross-swarm reuse.
	PiecesRoot []byte
	// Provenance is the optional sanitized download source hint for this entry.
	Provenance ProvenanceHint
}

// IngestRequest is one batch of staged files produced by an external source engine.
// All entries share the transfer directory and the origin provenance of the request.
type IngestRequest struct {
	// TransferID identifies the reserved staging transfer that holds the entries.
	TransferID string
	// Origin records how the content entered the library; empty defaults to
	// OriginArchiveOrg.
	Origin Origin
	// OriginRef is the external origin reference (for archive.org, the identifier). It
	// is recorded through the existing origin_ref bookkeeping.
	OriginRef string
	// Provenance is the optional sanitized download source hint shared by entries
	// that do not carry their own hint.
	Provenance ProvenanceHint
	// Entries are the staged files to promote and pin.
	Entries []IngestEntry
}

// IngestResult is the outcome of one IngestStaged entry.
type IngestResult struct {
	RelPath   string
	ContentID string
	PinID     string
	AbsPath   string
	Status    string // imported | duplicate | rejected
	Error     string
}

// IngestReport summarizes one IngestStaged batch. Per-entry failures live in Results;
// the report itself is only abandoned on an invalid request or stage.
type IngestReport struct {
	Results []IngestResult
}

// IngestStaged imports a batch of files that an external source engine already wrote
// under one reserved staging transfer. Every entry is promoted individually (hashing,
// content dedupe, atomic move into the canonical library) and then pinned, reusing the
// M19 primitives. A failed entry never aborts the batch: per-entry errors are reported
// in the corresponding IngestResult, while a top-level error means the request or its
// staging transfer is invalid.
//
// The staged files are consumed by Promote (moved, or discarded on a duplicate); the
// canonical library is the only write target. Source files outside the staging area are
// never read or deleted.
func (s *Service) IngestStaged(ctx context.Context, req IngestRequest) (IngestReport, error) {
	stage, err := s.stageDir(req.TransferID)
	if err != nil {
		return IngestReport{}, err
	}
	origin := req.Origin
	if origin == "" {
		origin = OriginArchiveOrg
	}
	report := IngestReport{Results: make([]IngestResult, 0, len(req.Entries))}
	for _, entry := range req.Entries {
		hint := entry.Provenance
		if hint == (ProvenanceHint{}) {
			hint = req.Provenance
		}
		report.Results = append(report.Results, s.ingestStagedEntry(ctx, req.TransferID, stage, origin, req.OriginRef, hint, entry))
	}
	return report, nil
}

// ingestStagedEntry promotes and pins exactly one staged entry.
func (s *Service) ingestStagedEntry(ctx context.Context, transferID, stage string, origin Origin, originRef string, provenance ProvenanceHint, entry IngestEntry) IngestResult {
	res := IngestResult{RelPath: entry.RelPath}

	stagedPath, err := stagedEntryPath(stage, entry.RelPath)
	if err != nil {
		res.Status = "rejected"
		res.Error = err.Error()
		return res
	}

	// Promote does not tell its caller whether it hit the dedupe path, so resolve the
	// identity first. Hashing is local and Promote re-reads the same staged file.
	contentID, _, err := IdentityFile(stagedPath)
	if err != nil {
		res.Status = "rejected"
		res.Error = err.Error()
		return res
	}
	duplicate := false
	if _, gerr := s.store.GetItemByContentID(ctx, contentID); gerr == nil {
		duplicate = true
	} else if !errors.Is(gerr, ErrItemNotFound) {
		res.Status = "rejected"
		res.Error = gerr.Error()
		return res
	}

	src := Source{
		Kind:        origin,
		TorrentName: entry.SourceID,
		RelPath:     entry.RelPath,
		PiecesRoot:  append([]byte(nil), entry.PiecesRoot...),
		// GroupID feeds originRef(), so the archive identifier lands in the existing
		// origin_ref column. Dedicated source_* provenance columns are wired by the
		// integration layer.
		GroupID: originRef,
	}
	it, err := s.Promote(ctx, transferID, entry.Meta, src)
	if err != nil {
		res.Status = "rejected"
		res.Error = err.Error()
		return res
	}
	if it == nil {
		res.Status = "rejected"
		res.Error = ErrItemNotFound.Error()
		return res
	}
	res.ContentID = it.ContentID

	abs, err := s.AbsPath(it)
	if err != nil {
		res.Status = "rejected"
		res.Error = err.Error()
		return res
	}
	res.AbsPath = abs

	kind := entry.PinKind
	if kind == "" {
		kind = PinDeliberate
	}
	pins, err := s.Pin(ctx, []PinRequest{{
		Key:       Key{ContentID: it.ContentID},
		PinKind:   kind,
		ScopeType: entry.ScopeType,
		ScopeID:   entry.ScopeID,
	}})
	if err != nil {
		// The file is already in the canonical library; never roll the import back.
		res.Status = "rejected"
		res.Error = err.Error()
		return res
	}
	if len(pins) != 1 || !pins[0].OK {
		res.Status = "rejected"
		if len(pins) == 1 && pins[0].Error != "" {
			res.Error = pins[0].Error
		} else {
			res.Error = "library: pin failed"
		}
		return res
	}
	res.PinID = pins[0].PinID
	if err := s.UpsertProvenance(ctx, it.ContentID, ResolveProvenanceHint(provenance, origin)); err != nil {
		s.logger.Warn("library: provenance persist failed", "content_id", it.ContentID, "err", err)
	}

	if duplicate {
		res.Status = "duplicate"
	} else {
		res.Status = "imported"
	}
	return res
}

// stagedEntryPath validates rel against the staging root and returns the absolute path
// of the regular staged file. Unlike Promote's single-file fallback for an empty
// RelPath, a batch entry must name an exact existing file; otherwise a spelling error
// could promote an unrelated staged file under the wrong canonical name. Symlinked
// entries and parents that resolve outside the staging area are refused.
func stagedEntryPath(stage, rel string) (string, error) {
	abs, err := JoinRoot(stage, rel)
	if err != nil {
		return "", err
	}
	info, err := os.Lstat(abs)
	if err != nil || !info.Mode().IsRegular() {
		return "", fmt.Errorf("%w: %s", ErrStagedFileMissing, abs)
	}
	realStage, err := filepath.EvalSymlinks(stage)
	if err != nil {
		return "", fmt.Errorf("library ingest: resolve stage %q: %w", stage, err)
	}
	realFile, err := filepath.EvalSymlinks(abs)
	if err != nil {
		return "", fmt.Errorf("library ingest: resolve staged file %q: %w", abs, err)
	}
	if realFile == realStage || !isWithin(realFile, realStage) {
		return "", fmt.Errorf("%w: %q escapes the staging directory", ErrUnsafePath, rel)
	}
	return abs, nil
}
