package api

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"time"

	"github.com/peerpolis/peerpolis/internal/archive"
	"github.com/peerpolis/peerpolis/internal/config"
	pbv1 "github.com/peerpolis/peerpolis/pkg/protocol/v1"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

func (s *GRPCServer) archiveService() (*archive.Service, error) {
	if s.archive == nil {
		return nil, status.Error(codes.Unimplemented, "archive provider is not configured")
	}
	return s.archive, nil
}

func mapArchiveError(op string, err error) error {
	switch {
	case err == nil:
		return nil
	case errors.Is(err, archive.ErrDisabled):
		return status.Errorf(codes.FailedPrecondition, "%s: archive provider is disabled", op)
	case errors.Is(err, archive.ErrUnsupported), errors.Is(err, archive.ErrStreamPending):
		return status.Errorf(codes.Unimplemented, "%s: %v", op, err)
	case errors.Is(err, archive.ErrNotFound):
		return status.Errorf(codes.NotFound, "%s: %v", op, err)
	case errors.Is(err, archive.ErrRestricted):
		return status.Errorf(codes.PermissionDenied, "%s: item is restricted", op)
	case errors.Is(err, archive.ErrAutoCacheFull):
		return status.Errorf(codes.ResourceExhausted, "%s: %v", op, err)
	case errors.Is(err, archive.ErrNoSource):
		return status.Errorf(codes.FailedPrecondition, "%s: no usable source", op)
	default:
		return status.Errorf(codes.Internal, "%s: %v", op, err)
	}
}

func (s *GRPCServer) SearchArchive(ctx context.Context, req *pbv1.SearchArchiveRequest) (*pbv1.SearchArchiveResponse, error) {
	svc, err := s.archiveService()
	if err != nil {
		return nil, err
	}
	limit := int(req.GetLimit())
	if limit <= 0 {
		limit = 20
	}
	page, err := svc.Search(ctx, req.GetQuery(), req.GetCursor(), limit)
	if err != nil {
		return nil, mapArchiveError("search archive", err)
	}
	out := &pbv1.SearchArchiveResponse{NextCursor: page.NextCursor, Total: uint64(maxInt64(page.Total)), Warning: page.Warning}
	for _, it := range page.Items {
		out.Items = append(out.Items, &pbv1.ArchiveSearchItem{
			Identifier: it.Identifier, Title: it.Title, Creator: it.Creator, Year: int32(it.Year),
			Mediatype: it.MediaType, Collections: append([]string(nil), it.Collections...),
			Formats: append([]string(nil), it.Formats...), ItemSize: uint64(maxInt64(it.ItemSize)),
			FilesCount: uint32(it.FilesCount), HasTorrent: it.HasTorrent, Restricted: it.Restricted, Dark: it.Dark,
		})
	}
	return out, nil
}

func (s *GRPCServer) GetArchiveItem(ctx context.Context, req *pbv1.GetArchiveItemRequest) (*pbv1.GetArchiveItemResponse, error) {
	svc, err := s.archiveService()
	if err != nil {
		return nil, err
	}
	item, err := svc.GetItem(ctx, req.GetIdentifier())
	if err != nil {
		return nil, mapArchiveError("get archive item", err)
	}
	return &pbv1.GetArchiveItemResponse{Item: archiveItemToProto(item), Files: archiveFilesToProto(item.Files)}, nil
}

func (s *GRPCServer) PlanArchiveItem(ctx context.Context, req *pbv1.PlanArchiveItemRequest) (*pbv1.PlanArchiveItemResponse, error) {
	svc, err := s.archiveService()
	if err != nil {
		return nil, err
	}
	plan, err := svc.Plan(ctx, req.GetIdentifier(), req.GetFileNames(), req.GetFormats(), req.GetQuality())
	if err != nil {
		return nil, mapArchiveError("plan archive item", err)
	}
	out := &pbv1.PlanArchiveItemResponse{Recommended: transportToProto(plan.Recommended)}
	for _, opt := range plan.Options {
		out.Options = append(out.Options, transportToProto(opt))
	}
	return out, nil
}

func (s *GRPCServer) OpenArchiveStream(ctx context.Context, req *pbv1.OpenArchiveStreamRequest) (*pbv1.OpenArchiveStreamResponse, error) {
	svc, err := s.archiveService()
	if err != nil {
		return nil, err
	}
	res, err := svc.OpenStream(ctx, archive.OpenRequest{
		Identifier: req.GetIdentifier(), FileName: req.GetFileName(),
		Transport: transportFromProto(req.GetTransport()), Seed: req.GetSeed(),
	})
	if err != nil {
		return nil, mapArchiveError("open archive stream", err)
	}
	return &pbv1.OpenArchiveStreamResponse{
		StreamUrl: res.StreamURL, TransferId: res.TransferID, JobId: res.JobID,
		Transport: transportKindToProto(res.Transport), SizeBytes: uint64(maxInt64(res.SizeBytes)),
		MimeType: res.MimeType, FileName: res.FileName, Seedable: res.Seedable,
		Codec: res.Codec, BitrateKbps: res.BitrateKbps, SampleRateHz: res.SampleRateHz,
		BitDepth: res.BitDepth, Channels: res.Channels,
	}, nil
}

func (s *GRPCServer) StartArchiveDownload(ctx context.Context, req *pbv1.StartArchiveDownloadRequest) (*pbv1.StartArchiveDownloadResponse, error) {
	svc, err := s.archiveService()
	if err != nil {
		return nil, err
	}
	job, err := svc.StartDownload(ctx, archive.StartRequest{
		Identifier: req.GetIdentifier(), Transport: transportFromProto(req.GetTransport()),
		FileNames: req.GetFileNames(), Formats: req.GetFormats(), Quality: req.GetQuality(),
		PinKind: req.GetPinKind(), Seed: req.GetSeed(), MaxBytes: req.GetMaxBytes(),
	})
	if err != nil {
		return nil, mapArchiveError("start archive download", err)
	}
	return &pbv1.StartArchiveDownloadResponse{JobId: job.JobID, Job: archiveJobToProto(job)}, nil
}

func (s *GRPCServer) GetArchiveJob(ctx context.Context, req *pbv1.GetArchiveJobRequest) (*pbv1.GetArchiveJobResponse, error) {
	svc, err := s.archiveService()
	if err != nil {
		return nil, err
	}
	job, files, err := svc.GetJob(ctx, req.GetJobId())
	if err != nil {
		return nil, mapArchiveError("get archive job", err)
	}
	return &pbv1.GetArchiveJobResponse{Job: archiveJobToProto(job), Files: archiveJobFilesToProto(files)}, nil
}

func (s *GRPCServer) ListArchiveJobs(ctx context.Context, req *pbv1.ListArchiveJobsRequest) (*pbv1.ListArchiveJobsResponse, error) {
	svc, err := s.archiveService()
	if err != nil {
		return nil, err
	}
	jobs, total, err := svc.ListJobs(ctx, req.GetState(), int(req.GetLimit()), int(req.GetOffset()))
	if err != nil {
		return nil, mapArchiveError("list archive jobs", err)
	}
	out := &pbv1.ListArchiveJobsResponse{Total: uint32(total)}
	for _, job := range jobs {
		out.Jobs = append(out.Jobs, archiveJobToProto(job))
	}
	return out, nil
}

func (s *GRPCServer) CancelArchiveJob(ctx context.Context, req *pbv1.CancelArchiveJobRequest) (*pbv1.CancelArchiveJobResponse, error) {
	svc, err := s.archiveService()
	if err != nil {
		return nil, err
	}
	ok, err := svc.CancelJob(ctx, req.GetJobId())
	if err != nil {
		return nil, mapArchiveError("cancel archive job", err)
	}
	return &pbv1.CancelArchiveJobResponse{Canceled: ok}, nil
}

func (s *GRPCServer) RetryArchiveJob(ctx context.Context, req *pbv1.RetryArchiveJobRequest) (*pbv1.RetryArchiveJobResponse, error) {
	svc, err := s.archiveService()
	if err != nil {
		return nil, err
	}
	job, err := svc.Retry(ctx, req.GetJobId())
	if err != nil {
		return nil, mapArchiveError("retry archive job", err)
	}
	return &pbv1.RetryArchiveJobResponse{JobId: job.JobID, Job: archiveJobToProto(job)}, nil
}

func (s *GRPCServer) RemoveArchiveDownload(ctx context.Context, req *pbv1.RemoveArchiveDownloadRequest) (*pbv1.RemoveArchiveDownloadResponse, error) {
	svc, err := s.archiveService()
	if err != nil {
		return nil, err
	}
	pins, files, err := svc.Remove(ctx, req.GetJobId(), req.GetIdentifier(), req.GetPinIds(), req.GetContentIds())
	if err != nil {
		return nil, mapArchiveError("remove archive download", err)
	}
	return &pbv1.RemoveArchiveDownloadResponse{RemovedPins: uint32(pins), RemovedFiles: uint32(files)}, nil
}

func (s *GRPCServer) WatchArchiveJobs(req *pbv1.WatchArchiveJobsRequest, stream pbv1.DaemonService_WatchArchiveJobsServer) error {
	svc, err := s.archiveService()
	if err != nil {
		return err
	}
	ch, cancel := svc.SubscribeJobs()
	defer cancel()
	interval := time.Duration(req.GetMinIntervalMs()) * time.Millisecond
	if interval < 100*time.Millisecond {
		interval = 250 * time.Millisecond
	}
	ticker := time.NewTicker(interval)
	defer ticker.Stop()
	var last map[string]time.Time = map[string]time.Time{}
	send := func(job archive.Job) error {
		if req.GetJobId() != "" && job.JobID != req.GetJobId() {
			return nil
		}
		return stream.Send(&pbv1.ArchiveJobEvent{JobId: job.JobID, Job: archiveJobToProto(job), TimestampMs: time.Now().UnixMilli()})
	}
	if req.GetJobId() != "" {
		job, _, gerr := svc.GetJob(stream.Context(), req.GetJobId())
		if gerr == nil {
			if err := send(job); err != nil {
				return err
			}
			last[job.JobID] = job.UpdatedAt
		}
	}
	for {
		select {
		case <-stream.Context().Done():
			return nil
		case job, ok := <-ch:
			if !ok {
				return nil
			}
			if t, seen := last[job.JobID]; seen && !job.UpdatedAt.After(t) {
				continue
			}
			last[job.JobID] = job.UpdatedAt
			if err := send(job); err != nil {
				return err
			}
		case <-ticker.C:
			// Heartbeat is intentionally empty: job emissions are event-driven.
		}
	}
}

func (s *GRPCServer) effectiveAutoCacheBudget() (uint64, bool) {
	s.libraryMu.RLock()
	defer s.libraryMu.RUnlock()
	if !s.libraryPolicySet {
		return 0, false
	}
	return s.libraryPolicy.AutoPromoteMaxTotalBytes, true
}

func (s *GRPCServer) GetArchiveConfig(ctx context.Context, _ *pbv1.GetArchiveConfigRequest) (*pbv1.GetArchiveConfigResponse, error) {
	svc, err := s.archiveService()
	if err != nil {
		return nil, err
	}
	cfg := svc.Config()
	if authBudget, ok := s.effectiveAutoCacheBudget(); ok {
		cfg.AutoCacheMaxTotalBytes = authBudget
	}
	return &pbv1.GetArchiveConfigResponse{Config: archiveConfigToProto(cfg), ConfigPath: strings.TrimSpace(s.archiveConfigPath)}, nil
}

func (s *GRPCServer) SetArchiveConfig(ctx context.Context, req *pbv1.SetArchiveConfigRequest) (*pbv1.SetArchiveConfigResponse, error) {
	svc, err := s.archiveService()
	if err != nil {
		return nil, err
	}
	if req.GetConfig() == nil {
		return nil, status.Error(codes.InvalidArgument, "set archive config: config is required")
	}
	if strings.TrimSpace(s.archiveConfigPath) == "" {
		return nil, status.Error(codes.FailedPrecondition, "set archive config: config path is unavailable")
	}
	cfg := archiveConfigFromProto(req.GetConfig())
	cfg.Normalize()
	var warnings []string
	if authBudget, ok := s.effectiveAutoCacheBudget(); ok && authBudget > 0 && cfg.AutoCacheMaxTotalBytes != authBudget {
		warnings = append(warnings, fmt.Sprintf(
			"archive.auto_cache_max_total_bytes (%d) is governed by library.auto_promote_max_total_bytes (%d); keeping unified library budget",
			cfg.AutoCacheMaxTotalBytes, authBudget,
		))
		cfg.AutoCacheMaxTotalBytes = authBudget
	}
	if err := cfg.Validate(); err != nil {
		return nil, status.Errorf(codes.InvalidArgument, "set archive config: %v", err)
	}
	if err := config.PatchArchiveConfigFile(s.archiveConfigPath, cfg); err != nil {
		return nil, status.Errorf(codes.Internal, "set archive config: %v", err)
	}
	if err := svc.ApplyConfig(cfg); err != nil {
		return nil, status.Errorf(codes.Internal, "apply archive config: %v", err)
	}
	return &pbv1.SetArchiveConfigResponse{Config: archiveConfigToProto(cfg), Warnings: warnings}, nil
}

func archiveItemToProto(it archive.Item) *pbv1.ArchiveItem {
	out := &pbv1.ArchiveItem{
		Identifier: it.Identifier, Title: it.Title, Creator: it.Creator, Year: int32(it.Year),
		Mediatype: it.MediaType, Collections: append([]string(nil), it.Collections...),
		Formats: append([]string(nil), it.Formats...), ItemSize: uint64(maxInt64(it.ItemSize)),
		FilesCount: uint32(it.FilesCount), LicenceUrl: it.LicenceURL, Rights: it.Rights,
		PublicDate: it.PublicDate, WatchUrl: it.WatchURL, Restricted: it.Restricted, Dark: it.Dark,
	}
	out.Torrent = &pbv1.ArchiveTorrentInfo{
		Available: it.Torrent.Available, Valid: it.Torrent.Valid, Stale: it.Torrent.Stale,
		InfoHash: it.Torrent.InfoHash, Trackers: append([]string(nil), it.Torrent.Trackers...),
		Webseeds: append([]string(nil), it.Torrent.Webseeds...), FileCount: uint32(it.Torrent.FileCount),
		TotalBytes: uint64(maxInt64(it.Torrent.TotalBytes)),
	}
	out.Zip = &pbv1.ArchiveZipInfo{Available: it.Zip.Available, Formats: append([]string(nil), it.Zip.Formats...), Kind: it.Zip.Kind}
	return out
}

func archiveFilesToProto(files []archive.File) []*pbv1.ArchiveFile {
	out := make([]*pbv1.ArchiveFile, 0, len(files))
	for _, f := range files {
		out = append(out, &pbv1.ArchiveFile{
			Name: f.Name, Format: f.Format, MimeType: f.MimeType, SizeBytes: uint64(maxInt64(f.SizeBytes)),
			Source: f.Source, Original: f.Original, Private: f.Private, Restricted: f.Restricted,
			Md5: f.MD5, Sha1: f.SHA1, Crc32: f.CRC32, Title: f.Title, Artist: f.Artist, Album: f.Album,
			AlbumArtist: f.AlbumArtist, TrackNo: uint32(f.TrackNo), DiscNo: uint32(f.DiscNo),
			Year: uint32(f.Year), DurationMs: uint64(maxInt64(f.DurationMS)), TorrentFileIndex: int32(f.TorrentFileIndex),
			Seedable: f.Seedable, SeedabilityReason: f.SeedabilityReason,
		})
	}
	return out
}

func transportToProto(o archive.TransportOption) *pbv1.ArchiveTransportOption {
	return &pbv1.ArchiveTransportOption{
		Kind: transportKindToProto(o.Kind), Label: o.Label, Formats: append([]string(nil), o.Formats...),
		Quality: o.Quality, SelectedBytes: uint64(maxInt64(o.SelectedBytes)), EstimatedBytes: uint64(maxInt64(o.EstimatedBytes)),
		BoundaryBytes: uint64(maxInt64(o.BoundaryBytes)), FileCount: uint32(o.FileCount), Seedable: o.Seedable,
		RequiresPublicSwarm: o.RequiresPublicSwarm, Recommended: o.Recommended, Fallback: o.Fallback, Reason: o.Reason,
	}
}

func archiveJobToProto(job archive.Job) *pbv1.ArchiveJob {
	return &pbv1.ArchiveJob{
		JobId: job.JobID, Identifier: job.Identifier, Transport: transportKindToProto(job.Transport),
		PinKind: job.PinKind, State: archiveJobStateToProto(job.State), TotalBytes: uint64(maxInt64(job.TotalBytes)),
		BytesDone: uint64(maxInt64(job.BytesDone)), FileCount: uint32(job.FileCount), CompletedCount: uint32(job.CompletedCount),
		FailedCount: uint32(job.FailedCount), SeedState: job.SeedState, SeedBytes: uint64(maxInt64(job.SeedBytes)),
		ErrorCode: job.ErrorCode, ErrorText: job.ErrorText, CreatedAtMs: job.CreatedAt.UnixMilli(),
		UpdatedAtMs: job.UpdatedAt.UnixMilli(), FinishedAtMs: job.FinishedAt.UnixMilli(),
	}
}

func archiveJobFilesToProto(files []archive.JobFile) []*pbv1.ArchiveJobFile {
	out := make([]*pbv1.ArchiveJobFile, 0, len(files))
	for _, f := range files {
		out = append(out, &pbv1.ArchiveJobFile{
			FileName: f.FileName, State: string(f.State), Format: f.Format, SizeBytes: uint64(maxInt64(f.SizeBytes)),
			BytesDone: uint64(maxInt64(f.BytesDone)), ContentId: f.ContentID, RelPath: f.RelPath, AbsPath: f.AbsPath,
			PinId: f.PinID, Seedable: f.Seedable, SeedabilityReason: f.SeedabilityReason, SeedState: f.SeedState,
			ErrorCode: f.ErrorCode, ErrorText: f.ErrorText, TorrentFileIndex: int32(f.TorrentFileIndex),
		})
	}
	return out
}

func transportKindToProto(k archive.TransportKind) pbv1.ArchiveTransportKind {
	switch k {
	case archive.TransportTorrent:
		return pbv1.ArchiveTransportKind_ARCHIVE_TRANSPORT_KIND_TORRENT
	case archive.TransportHTTPFile:
		return pbv1.ArchiveTransportKind_ARCHIVE_TRANSPORT_KIND_HTTP_FILE
	case archive.TransportHTTPZip:
		return pbv1.ArchiveTransportKind_ARCHIVE_TRANSPORT_KIND_HTTP_ZIP
	case archive.TransportHTTPZipRange:
		return pbv1.ArchiveTransportKind_ARCHIVE_TRANSPORT_KIND_HTTP_ZIP_RANGE
	default:
		return pbv1.ArchiveTransportKind_ARCHIVE_TRANSPORT_KIND_UNSPECIFIED
	}
}

func transportFromProto(k pbv1.ArchiveTransportKind) archive.TransportKind {
	switch k {
	case pbv1.ArchiveTransportKind_ARCHIVE_TRANSPORT_KIND_TORRENT:
		return archive.TransportTorrent
	case pbv1.ArchiveTransportKind_ARCHIVE_TRANSPORT_KIND_HTTP_FILE:
		return archive.TransportHTTPFile
	case pbv1.ArchiveTransportKind_ARCHIVE_TRANSPORT_KIND_HTTP_ZIP:
		return archive.TransportHTTPZip
	default:
		return ""
	}
}

func archiveJobStateToProto(s archive.JobState) pbv1.ArchiveJobState {
	switch s {
	case archive.JobQueued:
		return pbv1.ArchiveJobState_ARCHIVE_JOB_STATE_QUEUED
	case archive.JobResolving:
		return pbv1.ArchiveJobState_ARCHIVE_JOB_STATE_RESOLVING
	case archive.JobFetching:
		return pbv1.ArchiveJobState_ARCHIVE_JOB_STATE_FETCHING
	case archive.JobVerifying:
		return pbv1.ArchiveJobState_ARCHIVE_JOB_STATE_VERIFYING
	case archive.JobExtracting:
		return pbv1.ArchiveJobState_ARCHIVE_JOB_STATE_EXTRACTING
	case archive.JobImporting:
		return pbv1.ArchiveJobState_ARCHIVE_JOB_STATE_IMPORTING
	case archive.JobSeeding:
		return pbv1.ArchiveJobState_ARCHIVE_JOB_STATE_SEEDING
	case archive.JobCompleted:
		return pbv1.ArchiveJobState_ARCHIVE_JOB_STATE_COMPLETED
	case archive.JobPartial:
		return pbv1.ArchiveJobState_ARCHIVE_JOB_STATE_PARTIAL
	case archive.JobFailed:
		return pbv1.ArchiveJobState_ARCHIVE_JOB_STATE_FAILED
	case archive.JobCanceled:
		return pbv1.ArchiveJobState_ARCHIVE_JOB_STATE_CANCELED
	case archive.JobInterrupted:
		return pbv1.ArchiveJobState_ARCHIVE_JOB_STATE_INTERRUPTED
	default:
		return pbv1.ArchiveJobState_ARCHIVE_JOB_STATE_UNSPECIFIED
	}
}

func archiveConfigToProto(c config.ArchiveConfig) *pbv1.ArchiveConfig {
	return &pbv1.ArchiveConfig{
		Enabled: c.Enabled, DefaultTransport: c.DefaultTransport, HttpFallback: c.HTTPFallback,
		SeedTorrentDefault: c.SeedTorrentDefault, SeedHttpMatched: c.SeedHTTPMatched,
		MaxConcurrentJobs: uint32(c.MaxConcurrentJobs), MaxConcurrentDownloads: uint32(c.MaxConcurrentDownloads),
		MaxFileBytes: c.MaxFileBytes, MaxAlbumBytes: c.MaxAlbumBytes, AutoCacheEnabled: c.AutoCacheEnabled,
		AutoCacheMaxTotalBytes: c.AutoCacheMaxTotalBytes, AutoCacheMaxAlbumBytes: c.AutoCacheMaxAlbumBytes,
		AutoCachePromptOverBytes: c.AutoCachePromptOverBytes, CacheMaxBytes: c.CacheMaxBytes,
		CacheTtlSeconds: c.CacheTTLSeconds, RequestTimeoutSeconds: c.RequestTimeoutSeconds, UserAgent: c.UserAgent,
		HttpPolicyMode: c.HTTPPolicy.Mode, HttpAllowlist: append([]string(nil), c.HTTPPolicy.Allowlist...),
		HttpDenylist: append([]string(nil), c.HTTPPolicy.Denylist...), HttpAllowPrivate: c.HTTPPolicy.AllowPrivate,
		HttpAllowLoopback: c.HTTPPolicy.AllowLoopback,
	}
}

func archiveConfigFromProto(p *pbv1.ArchiveConfig) config.ArchiveConfig {
	c := config.ArchiveConfig{
		Enabled: p.GetEnabled(), DefaultTransport: p.GetDefaultTransport(), HTTPFallback: p.GetHttpFallback(),
		SeedTorrentDefault: p.GetSeedTorrentDefault(), SeedHTTPMatched: p.GetSeedHttpMatched(),
		MaxConcurrentJobs: int(p.GetMaxConcurrentJobs()), MaxConcurrentDownloads: int(p.GetMaxConcurrentDownloads()),
		MaxFileBytes: p.GetMaxFileBytes(), MaxAlbumBytes: p.GetMaxAlbumBytes(), AutoCacheEnabled: p.GetAutoCacheEnabled(),
		AutoCacheMaxTotalBytes: p.GetAutoCacheMaxTotalBytes(), AutoCacheMaxAlbumBytes: p.GetAutoCacheMaxAlbumBytes(),
		AutoCachePromptOverBytes: p.GetAutoCachePromptOverBytes(), CacheMaxBytes: p.GetCacheMaxBytes(),
		CacheTTLSeconds: p.GetCacheTtlSeconds(), RequestTimeoutSeconds: p.GetRequestTimeoutSeconds(), UserAgent: p.GetUserAgent(),
		HTTPPolicy: config.ArchiveHTTPPolicy{Mode: p.GetHttpPolicyMode(), Allowlist: append([]string(nil), p.GetHttpAllowlist()...),
			Denylist: append([]string(nil), p.GetHttpDenylist()...), AllowPrivate: p.GetHttpAllowPrivate(), AllowLoopback: p.GetHttpAllowLoopback()},
	}
	c.Normalize()
	return c
}

func maxInt64(v int64) int64 {
	if v < 0 {
		return 0
	}
	return v
}
