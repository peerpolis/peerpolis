package api

import (
	"context"
	"errors"

	"github.com/peerpolis/peerpolis/internal/library"
	pbv1 "github.com/peerpolis/peerpolis/pkg/protocol/v1"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

// Core M36 curation handlers: metadata edit, artwork, duplicate merge and the
// portable library manifest. Every mutation uses `apply` (false/absent = preview).

const maxManifestImportRows = 2000

// mapCurationError extends the shared library error mapping with the curation
// sentinels, keeping every failure a stable gRPC code.
func mapCurationError(op string, err error) error {
	switch {
	case err == nil:
		return nil
	case errors.Is(err, library.ErrShareMountsUnavailable):
		return status.Errorf(codes.FailedPrecondition, "%s: share mounts are unavailable", op)
	case errors.Is(err, library.ErrShareMountWrite):
		return status.Errorf(codes.FailedPrecondition, "%s: refusing to write under a ShareMount", op)
	case errors.Is(err, library.ErrManifestInvalid):
		return status.Errorf(codes.InvalidArgument, "%s: %v", op, err)
	case errors.Is(err, library.ErrUnsafePath):
		return status.Errorf(codes.InvalidArgument, "%s: unsafe path", op)
	}
	return mapLibraryLookupError(op, err)
}

// curationKey builds a Key from content_id/pieces_root only. An info_hash key is
// rejected: curation addresses an existing row, not the catalog.
func curationKey(key *pbv1.LibraryKey) (library.Key, error) {
	if key == nil {
		return library.Key{}, status.Error(codes.InvalidArgument, "library key is required")
	}
	if key.GetInfoHash() != "" || key.GetFileIndex() != 0 {
		return library.Key{}, status.Error(codes.InvalidArgument, "curation requires a content_id or pieces_root key")
	}
	out := library.Key{ContentID: key.GetContentId(), PiecesRoot: append([]byte(nil), key.GetPiecesRoot()...)}
	if out.ContentID == "" && len(out.PiecesRoot) == 0 {
		return library.Key{}, status.Error(codes.InvalidArgument, "content_id or pieces_root is required")
	}
	return out, nil
}

// EditLibraryMetadata performs a metadata-only curation edit (never rewrites bytes).
func (s *GRPCServer) EditLibraryMetadata(ctx context.Context, req *pbv1.EditLibraryMetadataRequest) (*pbv1.EditLibraryMetadataResponse, error) {
	if err := s.requireLibrary(); err != nil {
		return nil, err
	}
	key, err := curationKey(req.GetKey())
	if err != nil {
		return nil, err
	}
	patch, err := metadataPatchFromProto(req.GetPatch())
	if err != nil {
		return nil, err
	}
	edit, err := s.library.EditMetadata(ctx, key, patch, req.GetApply())
	if err != nil {
		return nil, mapCurationError("edit library metadata", err)
	}
	resp := &pbv1.EditLibraryMetadataResponse{
		Applied:       edit.Applied,
		Item:          libraryItemToProto(edit.Item),
		SidecarStatus: edit.SidecarStatus,
		Warnings:      append([]string(nil), edit.Warnings...),
	}
	for _, change := range edit.Changes {
		resp.Changes = append(resp.Changes, &pbv1.LibraryFieldChange{
			Field:    change.Field,
			OldValue: change.OldValue,
			NewValue: change.NewValue,
		})
	}
	return resp, nil
}

func metadataPatchFromProto(in *pbv1.LibraryMetadataPatch) (library.MetadataPatch, error) {
	var patch library.MetadataPatch
	if in == nil {
		return patch, status.Error(codes.InvalidArgument, "patch is required")
	}
	if in.Artist != nil {
		v := in.GetArtist()
		patch.Artist = &v
	}
	if in.AlbumArtist != nil {
		v := in.GetAlbumArtist()
		patch.AlbumArtist = &v
	}
	if in.Album != nil {
		v := in.GetAlbum()
		patch.Album = &v
	}
	if in.Title != nil {
		v := in.GetTitle()
		patch.Title = &v
	}
	if in.TrackNo != nil {
		v := in.GetTrackNo()
		patch.TrackNo = &v
	}
	if in.DiscNo != nil {
		v := in.GetDiscNo()
		patch.DiscNo = &v
	}
	if in.Year != nil {
		v := in.GetYear()
		patch.Year = &v
	}
	return patch, nil
}

// SetLibraryArtwork replaces or removes the album-directory artwork.
func (s *GRPCServer) SetLibraryArtwork(ctx context.Context, req *pbv1.SetLibraryArtworkRequest) (*pbv1.SetLibraryArtworkResponse, error) {
	if err := s.requireLibrary(); err != nil {
		return nil, err
	}
	key, err := curationKey(req.GetKey())
	if err != nil {
		return nil, err
	}
	edit, err := s.library.EditArtwork(ctx, key, req.GetImage(), req.GetRemove(), req.GetApply())
	if err != nil {
		return nil, mapCurationError("set library artwork", err)
	}
	return &pbv1.SetLibraryArtworkResponse{
		Applied:   edit.Applied,
		Changed:   edit.Changed,
		FileName:  edit.FileName,
		SizeBytes: edit.SizeBytes,
		MimeType:  edit.MimeType,
		Warnings:  append([]string(nil), edit.Warnings...),
	}, nil
}

// MergeLibraryDuplicates detects (and with apply, merges) duplicate groups.
func (s *GRPCServer) MergeLibraryDuplicates(ctx context.Context, req *pbv1.MergeLibraryDuplicatesRequest) (*pbv1.MergeLibraryDuplicatesResponse, error) {
	if err := s.requireLibrary(); err != nil {
		return nil, err
	}
	if !req.GetAll() && len(req.GetGroupIds()) == 0 {
		return nil, status.Error(codes.InvalidArgument, "merge library duplicates: all=true or at least one group_id is required")
	}
	opts := library.MergeOptions{
		DuplicateOptions: library.DuplicateOptions{
			All:          req.GetAll(),
			GroupIDs:     append([]string(nil), req.GetGroupIds()...),
			MaxFiles:     req.GetMaxFiles(),
			MaxHashBytes: req.GetMaxHashBytes(),
		},
		Apply:              req.GetApply(),
		CanonicalContentID: req.GetCanonicalContentId(),
	}
	report, err := s.library.MergeDuplicates(ctx, opts)
	if err != nil {
		return nil, mapCurationError("merge library duplicates", err)
	}
	resp := &pbv1.MergeLibraryDuplicatesResponse{
		GroupsFound:    report.GroupsFound,
		Merged:         report.Merged,
		BytesReclaimed: report.BytesReclaimed,
		Skipped:        report.Skipped,
		Warnings:       append([]string(nil), report.Warnings...),
		Truncated:      report.Truncated,
	}
	for _, g := range report.Groups {
		group := &pbv1.DuplicateGroup{
			GroupId:            g.GroupID,
			Kind:               string(g.Kind),
			CanonicalContentId: g.CanonicalContentID,
			Deletable:          g.Deletable,
			Reason:             g.Reason,
			ReclaimableBytes:   g.ReclaimableBytes,
		}
		for _, m := range g.Members {
			group.Members = append(group.Members, &pbv1.DuplicateGroupMember{
				ContentId: m.ContentID,
				RelPath:   m.RelPath,
				Indexed:   m.Indexed,
				Canonical: m.Canonical,
				Deleted:   m.Deleted,
				Pinned:    m.Pinned,
				SizeBytes: uint64(max(m.SizeBytes, 0)),
				Quality:   m.Quality,
			})
		}
		resp.Groups = append(resp.Groups, group)
	}
	return resp, nil
}

// ExportLibraryManifest returns one bounded page of the portable manifest.
func (s *GRPCServer) ExportLibraryManifest(ctx context.Context, req *pbv1.ExportLibraryManifestRequest) (*pbv1.ExportLibraryManifestResponse, error) {
	if err := s.requireLibrary(); err != nil {
		return nil, err
	}
	section := library.ManifestTracks
	if req.GetSection() == pbv1.ManifestSection_MANIFEST_SECTION_PINS {
		section = library.ManifestPins
	}
	page, err := s.library.ExportManifestPage(ctx, section, req.GetOffset(), req.GetLimit())
	if err != nil {
		return nil, mapCurationError("export library manifest", err)
	}
	resp := &pbv1.ExportLibraryManifestResponse{
		Section:            sectionToProto(page.Section),
		Offset:             page.Offset,
		NextOffset:         page.NextOffset,
		Total:              page.Total,
		GeneratedAt:        page.GeneratedAt,
		LibraryFingerprint: page.Fingerprint,
	}
	for _, tr := range page.Tracks {
		resp.Tracks = append(resp.Tracks, manifestTrackToProto(tr))
	}
	for _, p := range page.Pins {
		resp.Pins = append(resp.Pins, manifestPinToProto(p))
	}
	return resp, nil
}

// ImportLibraryManifest validates and applies one manifest page.
func (s *GRPCServer) ImportLibraryManifest(ctx context.Context, req *pbv1.ImportLibraryManifestRequest) (*pbv1.ImportLibraryManifestResponse, error) {
	if err := s.requireLibrary(); err != nil {
		return nil, err
	}
	if len(req.GetTracks()) > maxManifestImportRows || len(req.GetPins()) > maxManifestImportRows {
		return nil, status.Errorf(codes.ResourceExhausted, "import library manifest: at most %d tracks and %d pins per page", maxManifestImportRows, maxManifestImportRows)
	}
	tracks := make([]library.ManifestTrack, 0, len(req.GetTracks()))
	for _, tr := range req.GetTracks() {
		tracks = append(tracks, manifestTrackFromProto(tr))
	}
	pins := make([]library.ManifestPin, 0, len(req.GetPins()))
	for _, p := range req.GetPins() {
		pins = append(pins, manifestPinFromProto(p))
	}
	opts := library.ImportOptions{
		Apply:        req.GetApply(),
		IncludePins:  req.GetIncludePins(),
		ApplyTags:    req.GetApplyTags(),
		MaxHashFiles: req.GetMaxHashFiles(),
		MaxHashBytes: req.GetMaxHashBytes(),
	}
	report, err := s.library.ImportManifest(ctx, tracks, pins, opts)
	if err != nil {
		return nil, mapCurationError("import library manifest", err)
	}
	resp := &pbv1.ImportLibraryManifestResponse{
		Applied:      report.Applied,
		Matched:      report.Matched,
		Reattached:   report.Reattached,
		Conflicted:   report.Conflicted,
		Missing:      report.Missing,
		Rejected:     report.Rejected,
		TagsUpdated:  report.TagsUpdated,
		PinsRestored: report.PinsRestored,
		Warnings:     append([]string(nil), report.Warnings...),
		Truncated:    report.Truncated,
	}
	for _, issue := range report.Issues {
		resp.Issues = append(resp.Issues, &pbv1.ManifestImportIssue{
			ContentId: issue.ContentID,
			RelPath:   issue.RelPath,
			Code:      issue.Code,
			Detail:    issue.Detail,
		})
	}
	return resp, nil
}

func sectionToProto(section library.ManifestSection) pbv1.ManifestSection {
	if section == library.ManifestPins {
		return pbv1.ManifestSection_MANIFEST_SECTION_PINS
	}
	return pbv1.ManifestSection_MANIFEST_SECTION_TRACKS
}

func manifestTrackToProto(tr library.ManifestTrack) *pbv1.ManifestTrack {
	return &pbv1.ManifestTrack{
		ContentId:      tr.ContentID,
		PiecesRoot:     append([]byte(nil), tr.PiecesRoot...),
		RelPath:        tr.RelPath,
		SizeBytes:      tr.SizeBytes,
		MimeType:       tr.MIMEType,
		Artist:         tr.Artist,
		AlbumArtist:    tr.AlbumArtist,
		Album:          tr.Album,
		Title:          tr.Title,
		TrackNo:        uint32(max(tr.TrackNo, 0)),
		DiscNo:         uint32(max(tr.DiscNo, 0)),
		Year:           uint32(max(tr.Year, 0)),
		Codec:          tr.Codec,
		BitrateKbps:    tr.BitrateKbps,
		SampleRateHz:   tr.SampleRateHz,
		BitDepth:       tr.BitDepth,
		Channels:       tr.Channels,
		DurationMs:     tr.DurationMS,
		Origin:         tr.Origin,
		OriginRef:      tr.OriginRef,
		State:          tr.State,
		CreatedAt:      tr.CreatedAt,
		LastVerifiedAt: tr.LastVerifiedAt,
	}
}

func manifestTrackFromProto(tr *pbv1.ManifestTrack) library.ManifestTrack {
	if tr == nil {
		return library.ManifestTrack{}
	}
	return library.ManifestTrack{
		ContentID:      tr.GetContentId(),
		PiecesRoot:     append([]byte(nil), tr.GetPiecesRoot()...),
		RelPath:        tr.GetRelPath(),
		SizeBytes:      tr.GetSizeBytes(),
		MIMEType:       tr.GetMimeType(),
		Artist:         tr.GetArtist(),
		AlbumArtist:    tr.GetAlbumArtist(),
		Album:          tr.GetAlbum(),
		Title:          tr.GetTitle(),
		TrackNo:        int(tr.GetTrackNo()),
		DiscNo:         int(tr.GetDiscNo()),
		Year:           int(tr.GetYear()),
		Codec:          tr.GetCodec(),
		BitrateKbps:    tr.GetBitrateKbps(),
		SampleRateHz:   tr.GetSampleRateHz(),
		BitDepth:       tr.GetBitDepth(),
		Channels:       tr.GetChannels(),
		DurationMS:     tr.GetDurationMs(),
		Origin:         tr.GetOrigin(),
		OriginRef:      tr.GetOriginRef(),
		State:          tr.GetState(),
		CreatedAt:      tr.GetCreatedAt(),
		LastVerifiedAt: tr.GetLastVerifiedAt(),
	}
}

func manifestPinToProto(p library.ManifestPin) *pbv1.ManifestPin {
	return &pbv1.ManifestPin{
		PinId:     p.PinID,
		ContentId: p.ContentID,
		PinKind:   p.PinKind,
		ScopeType: p.ScopeType,
		ScopeId:   p.ScopeID,
		ExpiresAt: p.ExpiresAt,
		CreatedAt: p.CreatedAt,
	}
}

func manifestPinFromProto(p *pbv1.ManifestPin) library.ManifestPin {
	if p == nil {
		return library.ManifestPin{}
	}
	return library.ManifestPin{
		PinID:     p.GetPinId(),
		ContentID: p.GetContentId(),
		PinKind:   p.GetPinKind(),
		ScopeType: p.GetScopeType(),
		ScopeID:   p.GetScopeId(),
		ExpiresAt: p.GetExpiresAt(),
		CreatedAt: p.GetCreatedAt(),
	}
}
