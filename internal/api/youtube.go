package api

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"time"

	"github.com/peerpolis/peerpolis/internal/config"
	"github.com/peerpolis/peerpolis/internal/youtubesource"
	pbv1 "github.com/peerpolis/peerpolis/pkg/protocol/v1"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

func (s *GRPCServer) youtubeService() (*youtubesource.Service, error) {
	if s.youtube == nil {
		return nil, status.Error(codes.Unimplemented, "youtube music source is not configured")
	}
	return s.youtube, nil
}

func mapYouTubeError(op string, err error) error {
	switch {
	case err == nil:
		return nil
	case errors.Is(err, youtubesource.ErrDisabled),
		errors.Is(err, youtubesource.ErrBinaryMissing),
		errors.Is(err, youtubesource.ErrBinaryInvalid):
		return status.Errorf(codes.FailedPrecondition, "%s: %v", op, err)
	case errors.Is(err, youtubesource.ErrInvalidInput):
		return status.Errorf(codes.InvalidArgument, "%s: %v", op, err)
	case errors.Is(err, youtubesource.ErrNotFound), errors.Is(err, youtubesource.ErrUnavailable):
		return status.Errorf(codes.NotFound, "%s: %v", op, err)
	case errors.Is(err, youtubesource.ErrRestricted):
		return status.Errorf(codes.PermissionDenied, "%s: %v", op, err)
	case errors.Is(err, youtubesource.ErrRateLimited),
		errors.Is(err, youtubesource.ErrAutoCacheFull),
		errors.Is(err, youtubesource.ErrTooLarge):
		return status.Errorf(codes.ResourceExhausted, "%s: %v", op, err)
	case errors.Is(err, youtubesource.ErrTimeout):
		return status.Errorf(codes.DeadlineExceeded, "%s: %v", op, err)
	case errors.Is(err, youtubesource.ErrStreamExpired), errors.Is(err, youtubesource.ErrUpstream):
		return status.Errorf(codes.Unavailable, "%s: %v", op, err)
	case errors.Is(err, youtubesource.ErrUnsupported):
		return status.Errorf(codes.Unimplemented, "%s: %v", op, err)
	default:
		return status.Errorf(codes.Internal, "%s: %v", op, err)
	}
}

func (s *GRPCServer) ProbeYouTube(ctx context.Context, _ *pbv1.ProbeYouTubeRequest) (*pbv1.ProbeYouTubeResponse, error) {
	svc, err := s.youtubeService()
	if err != nil {
		return nil, err
	}
	cap := svc.Probe(ctx)
	return &pbv1.ProbeYouTubeResponse{
		Enabled:             cap.Enabled,
		State:               youtubeCapabilityStateToProto(cap.State),
		YtDlpVersion:        cap.YtDlpVersion,
		YtDlpSource:         cap.YtDlpSource,
		FfmpegAvailable:     cap.FFmpegAvailable,
		FfmpegVersion:       cap.FFmpegVersion,
		MinSupportedVersion: cap.MinSupported,
		UpgradeRecommended:  cap.UpgradeRecommended,
		Message:             cap.Message,
	}, nil
}

func (s *GRPCServer) InstallYouTubeBinary(ctx context.Context, req *pbv1.InstallYouTubeBinaryRequest) (*pbv1.InstallYouTubeBinaryResponse, error) {
	svc, err := s.youtubeService()
	if err != nil {
		return nil, err
	}
	res, err := svc.InstallBinary(ctx, req.GetUpgrade(), req.GetIncludeFfmpeg())
	if err != nil {
		return nil, mapYouTubeError("install youtube binary", err)
	}
	return &pbv1.InstallYouTubeBinaryResponse{
		State:           youtubeCapabilityStateToProto(res.State),
		YtDlpVersion:    res.YtDlpVersion,
		BinaryPath:      res.BinaryPath,
		FfmpegAvailable: res.FFmpegAvailable,
		Message:         res.Message,
	}, nil
}

func (s *GRPCServer) SearchYouTube(ctx context.Context, req *pbv1.SearchYouTubeRequest) (*pbv1.SearchYouTubeResponse, error) {
	svc, err := s.youtubeService()
	if err != nil {
		return nil, err
	}
	kind := youtubesource.SearchKindTrack
	if req.GetKind() == pbv1.YouTubeSearchKind_YOUTUBE_SEARCH_KIND_ALBUM {
		kind = youtubesource.SearchKindAlbum
	}
	res, err := svc.Search(ctx, youtubesource.SearchRequest{
		Query:             req.GetQuery(),
		Artist:            req.GetArtist(),
		Album:             req.GetAlbum(),
		Title:             req.GetTitle(),
		DurationMS:        int64(req.GetDurationMs()),
		Kind:              kind,
		Limit:             int(req.GetLimit()),
		IncludeUnofficial: req.GetIncludeUnofficial(),
	})
	if err != nil {
		return nil, mapYouTubeError("search youtube", err)
	}
	out := &pbv1.SearchYouTubeResponse{
		Candidates: make([]*pbv1.YouTubeCandidate, 0, len(res.Candidates)),
		Warning:    res.Warning,
	}
	for _, c := range res.Candidates {
		out.Candidates = append(out.Candidates, youtubeCandidateToProto(c))
	}
	return out, nil
}

func (s *GRPCServer) GetYouTubeAlbum(ctx context.Context, req *pbv1.GetYouTubeAlbumRequest) (*pbv1.GetYouTubeAlbumResponse, error) {
	svc, err := s.youtubeService()
	if err != nil {
		return nil, err
	}
	alb, err := svc.GetAlbum(ctx, req.GetAlbumId())
	if err != nil {
		return nil, mapYouTubeError("get youtube album", err)
	}
	tracks := make([]*pbv1.YouTubeCandidate, 0, len(alb.Tracks))
	for _, t := range alb.Tracks {
		tracks = append(tracks, youtubeCandidateToProto(t))
	}
	return &pbv1.GetYouTubeAlbumResponse{
		Album: &pbv1.YouTubeAlbum{
			AlbumId:      alb.AlbumID,
			Title:        alb.Title,
			Artist:       alb.Artist,
			Year:         uint32(maxInt(alb.Year, 0)),
			ThumbnailUrl: alb.ThumbnailURL,
			TrackCount:   uint32(maxInt(alb.TrackCount, 0)),
			Tracks:       tracks,
		},
	}, nil
}

func (s *GRPCServer) OpenYouTubeStream(ctx context.Context, req *pbv1.OpenYouTubeStreamRequest) (*pbv1.OpenYouTubeStreamResponse, error) {
	svc, err := s.youtubeService()
	if err != nil {
		return nil, err
	}
	res, err := svc.OpenStream(ctx, youtubesource.OpenStreamRequest{
		VideoID:          req.GetVideoId(),
		PreferredFormat:  req.GetPreferredFormat(),
		MetadataHint:     youtubeTrackHintFromProto(req.GetMetadataHint()),
		TriggerAutoCache: req.GetTriggerAutoCache(),
	})
	if err != nil {
		return nil, mapYouTubeError("open youtube stream", err)
	}
	return &pbv1.OpenYouTubeStreamResponse{
		StreamUrl:         res.StreamURL,
		TransferId:        res.TransferID,
		JobId:             res.JobID,
		MimeType:          res.MimeType,
		SizeBytes:         uint64(maxInt64(res.SizeBytes)),
		ExpiresAtMs:       res.ExpiresAt.UnixMilli(),
		ServedFromLibrary: res.ServedFromLibrary,
		LibraryContentId:  res.LibraryContentID,
		LibraryPath:       res.LibraryPath,
		Codec:             res.Codec,
		BitrateKbps:       res.BitrateKbps,
		SampleRateHz:      res.SampleRateHz,
		BitDepth:          res.BitDepth,
		Channels:          res.Channels,
	}, nil
}

func (s *GRPCServer) StartYouTubeDownload(ctx context.Context, req *pbv1.StartYouTubeDownloadRequest) (*pbv1.StartYouTubeDownloadResponse, error) {
	svc, err := s.youtubeService()
	if err != nil {
		return nil, err
	}
	hints := make([]youtubesource.TrackHint, 0, len(req.GetMetadataHints()))
	for _, h := range req.GetMetadataHints() {
		hints = append(hints, youtubeTrackHintFromProto(h))
	}
	job, dedup, err := svc.StartDownload(ctx, youtubesource.StartRequest{
		VideoID:       req.GetVideoId(),
		AlbumID:       req.GetAlbumId(),
		TrackVideoIDs: append([]string(nil), req.GetTrackVideoIds()...),
		FormatPref:    req.GetFormatPref(),
		PinKind:       req.GetPinKind(),
		Seed:          req.GetSeed(),
		MaxBytes:      req.GetMaxBytes(),
		MetadataHints: hints,
	})
	if err != nil {
		return nil, mapYouTubeError("start youtube download", err)
	}
	return &pbv1.StartYouTubeDownloadResponse{
		JobId:        job.JobID,
		Job:          youtubeJobToProto(job),
		Deduplicated: dedup,
	}, nil
}

func (s *GRPCServer) GetYouTubeJob(ctx context.Context, req *pbv1.GetYouTubeJobRequest) (*pbv1.GetYouTubeJobResponse, error) {
	svc, err := s.youtubeService()
	if err != nil {
		return nil, err
	}
	job, files, err := svc.GetJob(ctx, req.GetJobId())
	if err != nil {
		return nil, mapYouTubeError("get youtube job", err)
	}
	return &pbv1.GetYouTubeJobResponse{
		Job:   youtubeJobToProto(job),
		Files: youtubeJobFilesToProto(files),
	}, nil
}

func (s *GRPCServer) ListYouTubeJobs(ctx context.Context, req *pbv1.ListYouTubeJobsRequest) (*pbv1.ListYouTubeJobsResponse, error) {
	svc, err := s.youtubeService()
	if err != nil {
		return nil, err
	}
	jobs, total, err := svc.ListJobs(ctx, req.GetState(), int(req.GetLimit()), int(req.GetOffset()))
	if err != nil {
		return nil, mapYouTubeError("list youtube jobs", err)
	}
	out := &pbv1.ListYouTubeJobsResponse{
		Jobs:  make([]*pbv1.YouTubeJob, 0, len(jobs)),
		Total: uint32(maxInt(total, 0)),
	}
	for _, j := range jobs {
		out.Jobs = append(out.Jobs, youtubeJobToProto(j))
	}
	return out, nil
}

func (s *GRPCServer) CancelYouTubeJob(ctx context.Context, req *pbv1.CancelYouTubeJobRequest) (*pbv1.CancelYouTubeJobResponse, error) {
	svc, err := s.youtubeService()
	if err != nil {
		return nil, err
	}
	ok, err := svc.CancelJob(ctx, req.GetJobId())
	if err != nil {
		return nil, mapYouTubeError("cancel youtube job", err)
	}
	return &pbv1.CancelYouTubeJobResponse{Canceled: ok}, nil
}

func (s *GRPCServer) RetryYouTubeJob(ctx context.Context, req *pbv1.RetryYouTubeJobRequest) (*pbv1.RetryYouTubeJobResponse, error) {
	svc, err := s.youtubeService()
	if err != nil {
		return nil, err
	}
	job, err := svc.RetryJob(ctx, req.GetJobId())
	if err != nil {
		return nil, mapYouTubeError("retry youtube job", err)
	}
	return &pbv1.RetryYouTubeJobResponse{
		JobId: job.JobID,
		Job:   youtubeJobToProto(job),
	}, nil
}

func (s *GRPCServer) RemoveYouTubeDownload(ctx context.Context, req *pbv1.RemoveYouTubeDownloadRequest) (*pbv1.RemoveYouTubeDownloadResponse, error) {
	svc, err := s.youtubeService()
	if err != nil {
		return nil, err
	}
	pins, files, err := svc.RemoveDownload(ctx, req.GetJobId(), req.GetPinIds(), req.GetContentIds())
	if err != nil {
		return nil, mapYouTubeError("remove youtube download", err)
	}
	return &pbv1.RemoveYouTubeDownloadResponse{
		RemovedPins:  uint32(maxInt(pins, 0)),
		RemovedFiles: uint32(maxInt(files, 0)),
	}, nil
}

func (s *GRPCServer) WatchYouTubeJobs(req *pbv1.WatchYouTubeJobsRequest, stream pbv1.DaemonService_WatchYouTubeJobsServer) error {
	svc, err := s.youtubeService()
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

	last := map[string]time.Time{}
	send := func(job youtubesource.Job) error {
		if req.GetJobId() != "" && job.JobID != req.GetJobId() {
			return nil
		}
		return stream.Send(&pbv1.YouTubeJobEvent{
			JobId:       job.JobID,
			Job:         youtubeJobToProto(job),
			Files:       youtubeJobFilesToProto(job.Files),
			TimestampMs: time.Now().UnixMilli(),
		})
	}
	if req.GetJobId() != "" {
		if job, files, gerr := svc.GetJob(stream.Context(), req.GetJobId()); gerr == nil {
			job.Files = files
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
		}
	}
}

func (s *GRPCServer) GetYouTubeConfig(_ context.Context, _ *pbv1.GetYouTubeConfigRequest) (*pbv1.GetYouTubeConfigResponse, error) {
	svc, err := s.youtubeService()
	if err != nil {
		return nil, err
	}
	cfg := svc.Config()
	totalBudget, _ := s.effectiveAutoCacheBudget()
	return &pbv1.GetYouTubeConfigResponse{
		Config:     youtubeConfigToProto(cfg, totalBudget),
		ConfigPath: strings.TrimSpace(s.youtubeConfigPath),
	}, nil
}

func (s *GRPCServer) SetYouTubeConfig(_ context.Context, req *pbv1.SetYouTubeConfigRequest) (*pbv1.SetYouTubeConfigResponse, error) {
	svc, err := s.youtubeService()
	if err != nil {
		return nil, err
	}
	if req.GetConfig() == nil {
		return nil, status.Error(codes.InvalidArgument, "set youtube config: config is required")
	}
	if strings.TrimSpace(s.youtubeConfigPath) == "" {
		return nil, status.Error(codes.FailedPrecondition, "set youtube config: config path is unavailable")
	}
	cfg := youtubeConfigFromProto(req.GetConfig(), svc.Config())
	cfg.Normalize()
	if err := cfg.Validate(); err != nil {
		return nil, status.Errorf(codes.InvalidArgument, "set youtube config: %v", err)
	}
	totalBudget, hasBudget := s.effectiveAutoCacheBudget()
	var warnings []string
	if hasBudget && totalBudget > 0 && cfg.Enabled && cfg.AutoCacheEnabled && cfg.AutoCacheMaxAlbumBytes > totalBudget {
		return nil, status.Errorf(codes.InvalidArgument,
			"set youtube config: auto_cache_max_album_bytes (%d) must not exceed library.auto_promote_max_total_bytes (%d)",
			cfg.AutoCacheMaxAlbumBytes, totalBudget)
	}
	if hasBudget && req.GetConfig().GetAutoCacheMaxTotalBytes() > 0 && req.GetConfig().GetAutoCacheMaxTotalBytes() != totalBudget {
		warnings = append(warnings, fmt.Sprintf(
			"youtube auto_cache total budget is governed by library.auto_promote_max_total_bytes (%d)",
			totalBudget,
		))
	}
	if err := config.PatchYouTubeConfigFile(s.youtubeConfigPath, cfg); err != nil {
		return nil, status.Errorf(codes.Internal, "set youtube config: %v", err)
	}
	if err := svc.ApplyConfig(cfg); err != nil {
		return nil, status.Errorf(codes.Internal, "apply youtube config: %v", err)
	}
	return &pbv1.SetYouTubeConfigResponse{
		Config:   youtubeConfigToProto(cfg, totalBudget),
		Warnings: warnings,
	}, nil
}

func youtubeCapabilityStateToProto(st youtubesource.CapabilityState) pbv1.YouTubeCapabilityState {
	switch st {
	case youtubesource.CapabilityReady:
		return pbv1.YouTubeCapabilityState_YOUTUBE_CAPABILITY_STATE_READY
	case youtubesource.CapabilityMissing:
		return pbv1.YouTubeCapabilityState_YOUTUBE_CAPABILITY_STATE_MISSING
	case youtubesource.CapabilityOutdated:
		return pbv1.YouTubeCapabilityState_YOUTUBE_CAPABILITY_STATE_OUTDATED
	case youtubesource.CapabilityInvalidBinary:
		return pbv1.YouTubeCapabilityState_YOUTUBE_CAPABILITY_STATE_INVALID_BINARY
	case youtubesource.CapabilityDisabled:
		return pbv1.YouTubeCapabilityState_YOUTUBE_CAPABILITY_STATE_DISABLED
	default:
		return pbv1.YouTubeCapabilityState_YOUTUBE_CAPABILITY_STATE_UNSPECIFIED
	}
}

func youtubeCandidateToProto(c youtubesource.Candidate) *pbv1.YouTubeCandidate {
	return &pbv1.YouTubeCandidate{
		VideoId:          c.VideoID,
		AlbumId:          c.AlbumID,
		Title:            c.Title,
		Artist:           c.Artist,
		Album:            c.Album,
		TrackNo:          uint32(maxInt(c.TrackNo, 0)),
		DiscNo:           uint32(maxInt(c.DiscNo, 0)),
		Year:             uint32(maxInt(c.Year, 0)),
		DurationMs:       uint64(maxInt64(c.DurationMS)),
		ThumbnailUrl:     c.ThumbnailURL,
		IsOfficialMusic:  c.IsOfficialMusic,
		VideoType:        c.VideoType,
		OfficialAlbum:    c.OfficialAlbum,
		MatchScore:       c.MatchScore,
		AvailableFormats: append([]string(nil), c.AvailableFormats...),
		InLibrary:        c.InLibrary,
		LibraryContentId: c.LibraryContentID,
		Codec:            c.Codec,
		BitrateKbps:      c.BitrateKbps,
		SampleRateHz:     c.SampleRateHz,
		BitDepth:         c.BitDepth,
		Channels:         c.Channels,
	}
}

func youtubeTrackHintFromProto(h *pbv1.YouTubeTrackHint) youtubesource.TrackHint {
	if h == nil {
		return youtubesource.TrackHint{}
	}
	return youtubesource.TrackHint{
		VideoID:     h.GetVideoId(),
		Title:       h.GetTitle(),
		Artist:      h.GetArtist(),
		AlbumArtist: h.GetAlbumArtist(),
		Album:       h.GetAlbum(),
		TrackNo:     int(h.GetTrackNo()),
		DiscNo:      int(h.GetDiscNo()),
		Year:        int(h.GetYear()),
		DurationMS:  int64(h.GetDurationMs()),
	}
}

func youtubeJobStateToProto(s youtubesource.JobState) pbv1.YouTubeJobState {
	switch s {
	case youtubesource.JobQueued:
		return pbv1.YouTubeJobState_YOUTUBE_JOB_STATE_QUEUED
	case youtubesource.JobRunning:
		return pbv1.YouTubeJobState_YOUTUBE_JOB_STATE_RUNNING
	case youtubesource.JobReady:
		return pbv1.YouTubeJobState_YOUTUBE_JOB_STATE_READY
	case youtubesource.JobPartial:
		return pbv1.YouTubeJobState_YOUTUBE_JOB_STATE_PARTIAL
	case youtubesource.JobError:
		return pbv1.YouTubeJobState_YOUTUBE_JOB_STATE_ERROR
	case youtubesource.JobCanceled:
		return pbv1.YouTubeJobState_YOUTUBE_JOB_STATE_CANCELED
	case youtubesource.JobInterrupted:
		return pbv1.YouTubeJobState_YOUTUBE_JOB_STATE_INTERRUPTED
	default:
		return pbv1.YouTubeJobState_YOUTUBE_JOB_STATE_UNSPECIFIED
	}
}

func youtubeJobToProto(job youtubesource.Job) *pbv1.YouTubeJob {
	return &pbv1.YouTubeJob{
		JobId:          job.JobID,
		TargetKind:     job.TargetKind,
		TargetId:       job.TargetID,
		FormatPref:     job.FormatPref,
		PinKind:        job.PinKind,
		State:          youtubeJobStateToProto(job.State),
		Phase:          string(job.Phase),
		TotalBytes:     uint64(maxInt64(job.TotalBytes)),
		BytesDone:      uint64(maxInt64(job.BytesDone)),
		FileCount:      uint32(maxInt(job.FileCount, 0)),
		CompletedCount: uint32(maxInt(job.CompletedCount, 0)),
		FailedCount:    uint32(maxInt(job.FailedCount, 0)),
		SeedState:      job.SeedState,
		ErrorCode:      job.ErrorCode,
		ErrorText:      job.ErrorText,
		CreatedAtMs:    job.CreatedAt.UnixMilli(),
		UpdatedAtMs:    job.UpdatedAt.UnixMilli(),
		FinishedAtMs:   job.FinishedAt.UnixMilli(),
	}
}

func youtubeJobFilesToProto(files []youtubesource.JobFile) []*pbv1.YouTubeJobFile {
	out := make([]*pbv1.YouTubeJobFile, 0, len(files))
	for _, f := range files {
		out = append(out, &pbv1.YouTubeJobFile{
			VideoId:   f.VideoID,
			Title:     f.Title,
			State:     string(f.State),
			Format:    f.Format,
			MimeType:  f.MimeType,
			SizeBytes: uint64(maxInt64(f.SizeBytes)),
			BytesDone: uint64(maxInt64(f.BytesDone)),
			ContentId: f.ContentID,
			RelPath:   f.RelPath,
			AbsPath:   f.AbsPath,
			PinId:     f.PinID,
			SeedState: f.SeedState,
			ErrorCode: f.ErrorCode,
			ErrorText: f.ErrorText,
		})
	}
	return out
}

func youtubeConfigToProto(c config.YouTubeConfig, autoCacheTotal uint64) *pbv1.YouTubeConfig {
	return &pbv1.YouTubeConfig{
		Enabled:                  c.Enabled,
		BinaryPath:               c.BinaryPath,
		FfmpegPath:               c.FFmpegPath,
		AllowSystemPath:          c.AllowSystemPath,
		AutoInstall:              c.AutoInstall,
		PreferredFormat:          c.PreferredFormat,
		AllowRemux:               c.AllowRemux,
		MaxConcurrentJobs:        uint32(c.MaxConcurrentJobs),
		MaxConcurrentSearches:    uint32(c.MaxConcurrentSearches),
		SearchLimit:              uint32(c.SearchLimit),
		SearchTimeoutSeconds:     c.SearchTimeoutSeconds,
		DownloadTimeoutSeconds:   c.DownloadTimeoutSeconds,
		MaxFileBytes:             c.MaxFileBytes,
		MaxAlbumBytes:            c.MaxAlbumBytes,
		AutoCacheEnabled:         c.AutoCacheEnabled,
		AutoCacheMaxAlbumBytes:   c.AutoCacheMaxAlbumBytes,
		AutoCachePromptOverBytes: c.AutoCachePromptOverBytes,
		StreamProxyEnabled:       c.StreamProxyEnabled,
		StreamUrlTtlSeconds:      c.StreamURLTTLSeconds,
		RateLimitPerMinute:       uint32(c.RateLimitPerMinute),
		UserAgent:                c.UserAgent,
		AutoCacheMaxTotalBytes:   autoCacheTotal,
		PreferOfficialMusic:      protoBoolPtr(c.PreferOfficialMusic),
		RejectUnofficialLive:     protoBoolPtr(c.RejectUnofficialLive),
		UseYoutubeMusicApi:       protoBoolPtr(c.UseYouTubeMusicAPI),
	}
}

func protoBoolPtr(v bool) *bool {
	return &v
}

func youtubeConfigFromProto(p *pbv1.YouTubeConfig, cur config.YouTubeConfig) config.YouTubeConfig {
	c := config.YouTubeConfig{
		Enabled:                  p.GetEnabled(),
		BinaryPath:               p.GetBinaryPath(),
		FFmpegPath:               p.GetFfmpegPath(),
		AllowSystemPath:          p.GetAllowSystemPath(),
		AutoInstall:              p.GetAutoInstall(),
		PreferredFormat:          p.GetPreferredFormat(),
		AllowRemux:               p.GetAllowRemux(),
		MaxConcurrentJobs:        int(p.GetMaxConcurrentJobs()),
		MaxConcurrentSearches:    int(p.GetMaxConcurrentSearches()),
		SearchLimit:              int(p.GetSearchLimit()),
		SearchTimeoutSeconds:     p.GetSearchTimeoutSeconds(),
		DownloadTimeoutSeconds:   p.GetDownloadTimeoutSeconds(),
		MaxFileBytes:             p.GetMaxFileBytes(),
		MaxAlbumBytes:            p.GetMaxAlbumBytes(),
		AutoCacheEnabled:         p.GetAutoCacheEnabled(),
		AutoCacheMaxAlbumBytes:   p.GetAutoCacheMaxAlbumBytes(),
		AutoCachePromptOverBytes: p.GetAutoCachePromptOverBytes(),
		StreamProxyEnabled:       p.GetStreamProxyEnabled(),
		StreamURLTTLSeconds:      p.GetStreamUrlTtlSeconds(),
		RateLimitPerMinute:       int(p.GetRateLimitPerMinute()),
		UserAgent:                p.GetUserAgent(),
		PreferOfficialMusic:      cur.PreferOfficialMusic,
		RejectUnofficialLive:     cur.RejectUnofficialLive,
		UseYouTubeMusicAPI:       cur.UseYouTubeMusicAPI,
	}
	if p.PreferOfficialMusic != nil {
		c.PreferOfficialMusic = p.GetPreferOfficialMusic()
	}
	if p.RejectUnofficialLive != nil {
		c.RejectUnofficialLive = p.GetRejectUnofficialLive()
	}
	if p.UseYoutubeMusicApi != nil {
		c.UseYouTubeMusicAPI = p.GetUseYoutubeMusicApi()
	}
	c.Normalize()
	return c
}

func maxInt(a, b int) int {
	if a > b {
		return a
	}
	return b
}

// GetYouTubeSession returns the credential-free session verdict (Core M29). It is a
// local, read-only check: no network call, no cookie content or path in the response.
func (s *GRPCServer) GetYouTubeSession(ctx context.Context, _ *pbv1.GetYouTubeSessionRequest) (*pbv1.GetYouTubeSessionResponse, error) {
	svc := s.youtube
	if svc == nil {
		return &pbv1.GetYouTubeSessionResponse{State: string(youtubesource.SessionDisabled)}, nil
	}
	st := svc.SessionStatus(ctx)
	return &pbv1.GetYouTubeSessionResponse{
		State:             string(st.State),
		Reason:            st.Reason,
		BinaryState:       st.BinaryState,
		BinaryVersion:     st.BinaryVersion,
		YoutubeMusicApi:   st.YouTubeMusicAPI,
		CookiesConfigured: st.CookiesConfigured,
		CookiesPresent:    st.CookiesPresent,
		Enabled:           st.Enabled,
		RenewalHint:       st.RenewalHint,
		CheckedAtUnix:     st.CheckedAtUnix,
	}, nil
}

// ResolveYouTubePlaylist resolves one page of a public YouTube Music playlist into
// ordered items (Core M29). It never enqueues a download or touches the library.
func (s *GRPCServer) ResolveYouTubePlaylist(ctx context.Context, req *pbv1.ResolveYouTubePlaylistRequest) (*pbv1.ResolveYouTubePlaylistResponse, error) {
	svc, err := s.youtubeService()
	if err != nil {
		return nil, err
	}
	page, err := svc.ResolvePlaylist(ctx, youtubesource.PlaylistRequest{
		PlaylistID: req.GetPlaylistId(),
		Cursor:     req.GetCursor(),
		Limit:      int(req.GetLimit()),
	})
	if err != nil {
		return nil, mapYouTubeError("resolve youtube playlist", err)
	}
	items := make([]*pbv1.YouTubePlaylistItem, 0, len(page.Items))
	for _, item := range page.Items {
		items = append(items, &pbv1.YouTubePlaylistItem{
			VideoId:    item.VideoID,
			Title:      item.Title,
			Channel:    item.Channel,
			DurationMs: uint64(item.DurationMS),
			Position:   uint32(item.Position),
		})
	}
	return &pbv1.ResolveYouTubePlaylistResponse{
		PlaylistId: page.PlaylistID,
		Title:      page.Title,
		Channel:    page.Channel,
		Items:      items,
		NextCursor: page.NextCursor,
		Total:      uint32(page.Total),
		Truncated:  page.Truncated,
	}, nil
}

// GetYouTubeAutomix resolves the YouTube Music RDAMVM automix/radio queue for
// a seed video (Core M45). Read-only: never enqueues downloads or streams.
func (s *GRPCServer) GetYouTubeAutomix(ctx context.Context, req *pbv1.GetYouTubeAutomixRequest) (*pbv1.GetYouTubeAutomixResponse, error) {
	svc, err := s.youtubeService()
	if err != nil {
		return nil, err
	}
	res, err := svc.GetAutomix(ctx, youtubesource.AutomixRequest{
		VideoID: req.GetVideoId(),
		Limit:   int(req.GetLimit()),
	})
	if err != nil {
		return nil, mapYouTubeError("get youtube automix", err)
	}
	tracks := make([]*pbv1.YouTubeCandidate, 0, len(res.Tracks))
	for _, c := range res.Tracks {
		tracks = append(tracks, youtubeCandidateToProto(c))
	}
	return &pbv1.GetYouTubeAutomixResponse{
		Tracks:     tracks,
		PlaylistId: res.PlaylistID,
		Warning:    res.Warning,
	}, nil
}
