package youtubesource

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"
	"log/slog"
	"net/http"
	"os"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/lrstanley/go-ytdlp"
	"github.com/peerpolis/peerpolis/internal/config"
	"github.com/peerpolis/peerpolis/internal/httpsource"
	"github.com/peerpolis/peerpolis/internal/library"
	"golang.org/x/time/rate"
)

// Service owns the Core M20.3 YouTube Music source engine lifecycle:
// capability probing, search, durable jobs, library ingestion, and streaming.
type Service struct {
	cfg        func() config.YouTubeConfig
	http       *httpsource.Client
	ytmBaseURL string
	ytmHTTP    *http.Client
	store      *Store
	library    *library.Service
	binary     *BinaryManager
	logger     *slog.Logger
	activePath func(absPath string) bool
	now        func() time.Time

	ctx    context.Context
	cancel context.CancelFunc
	wg     sync.WaitGroup

	jobSem    chan struct{}
	searchSem chan struct{}

	rateMu          sync.Mutex
	limiter         *rate.Limiter
	limiterRPM      int
	cooldownUntil   time.Time
	consecutive429s int

	mu              sync.Mutex
	jobCancels      map[string]context.CancelFunc
	subs            map[chan Job]struct{}
	applyCfg        func(config.YouTubeConfig)
	autoCacheBudget func() uint64

	streamBaseURL string
	streamMu      sync.Mutex
	streams       map[string]*streamSession

	searchesTotal       atomic.Uint64
	searchFailuresTotal atomic.Uint64
	downloadsReadyTotal atomic.Uint64
	downloadsErrorTotal atomic.Uint64
	bytesDownloaded     atomic.Uint64
	rateLimitedTotal    atomic.Uint64
	streamRefreshes     atomic.Uint64

	// Core M29: the last classified session/credential problem, bounded by
	// sessionIssueTTL, so the status RPC explains a failure without extra network.
	sessionMu sync.Mutex
	lastIssue sessionIssue
}

// NewService constructs the YouTube Music source engine service.
func NewService(
	ctx context.Context,
	cfg func() config.YouTubeConfig,
	httpClient *httpsource.Client,
	store *Store,
	lib *library.Service,
	paths config.Paths,
	logger *slog.Logger,
) *Service {
	if ctx == nil {
		ctx = context.Background()
	}
	if logger == nil {
		logger = slog.Default()
	}
	c := config.DefaultYouTubeConfig()
	if cfg != nil {
		c = cfg()
		c.Normalize()
	}

	s := &Service{
		cfg:        cfg,
		http:       httpClient,
		store:      store,
		library:    lib,
		binary:     NewBinaryManager(cfg, paths.ToolsDir),
		logger:     logger,
		now:        func() time.Time { return time.Now().UTC() },
		jobSem:     make(chan struct{}, maxInt(c.MaxConcurrentJobs, 1)),
		searchSem:  make(chan struct{}, maxInt(c.MaxConcurrentSearches, 1)),
		jobCancels: make(map[string]context.CancelFunc),
		subs:       make(map[chan Job]struct{}),
		streams:    make(map[string]*streamSession),
	}
	s.ctx, s.cancel = context.WithCancel(ctx)
	return s
}

// WithActivePath installs the daemon active-reader predicate protecting playing/seeding paths.
func (s *Service) WithActivePath(fn func(absPath string) bool) *Service {
	if s != nil {
		s.activePath = fn
	}
	return s
}

// WithConfigApplier installs the live-config setter used by SetYouTubeConfig.
func (s *Service) WithConfigApplier(fn func(config.YouTubeConfig)) *Service {
	if s != nil {
		s.applyCfg = fn
	}
	return s
}

// WithAutoCacheBudget installs the unified library auto_cache budget provider.
func (s *Service) WithAutoCacheBudget(fn func() uint64) *Service {
	if s != nil {
		s.mu.Lock()
		s.autoCacheBudget = fn
		s.mu.Unlock()
	}
	return s
}

// BinaryManager returns the underlying binary manager (primarily for testing).
func (s *Service) BinaryManager() *BinaryManager {
	if s == nil {
		return nil
	}
	return s.binary
}

// RecoverInterrupted marks stale queued/running jobs from an unclean restart as
// interrupted and sweeps their staging directories.
func (s *Service) RecoverInterrupted(ctx context.Context) error {
	if s == nil || s.store == nil {
		return nil
	}
	dirs, err := s.store.RecoverInterrupted(ctx, s.now())
	for _, d := range dirs {
		if d != "" {
			_ = os.RemoveAll(d)
		}
	}
	return err
}

// Probe returns the current yt-dlp and ffmpeg capability status.
func (s *Service) Probe(ctx context.Context) Capability {
	if s == nil || s.binary == nil {
		return Capability{State: CapabilityDisabled, Message: "YouTube Music source is unavailable."}
	}
	return s.binary.Probe(ctx)
}

// InstallBinary installs or upgrades yt-dlp (and optionally ffmpeg) into toolsDir.
func (s *Service) InstallBinary(ctx context.Context, upgrade, includeFFmpeg bool) (InstallResult, error) {
	if s == nil || s.binary == nil {
		return InstallResult{}, ErrDisabled
	}
	return s.binary.Install(ctx, upgrade, includeFFmpeg)
}

// Config returns the effective YouTube configuration.
func (s *Service) Config() config.YouTubeConfig {
	return s.currentConfig()
}

// ApplyConfig validates and applies a new YouTubeConfig live and invalidates probe cache.
func (s *Service) ApplyConfig(cfg config.YouTubeConfig) error {
	cfg.Normalize()
	if err := cfg.Validate(); err != nil {
		return err
	}
	if s.applyCfg != nil {
		s.applyCfg(cfg)
	}
	if s.binary != nil {
		s.binary.Invalidate()
	}
	return nil
}

// StartDownload validates the request, enforces auto_cache budget if applicable,
// persists a durable job (deduplicating identical active jobs), and starts it asynchronously.
func (s *Service) StartDownload(ctx context.Context, req StartRequest) (Job, bool, error) {
	if _, err := s.requireReady(ctx); err != nil {
		return Job{}, false, err
	}
	cfg := s.currentConfig()

	pinKind := normalizePinKind(req.PinKind)
	if pinKind == library.PinAutoCache && !cfg.AutoCacheEnabled {
		return Job{}, false, fmt.Errorf("%w: YouTube auto-cache is disabled", ErrDisabled)
	}

	formatPref := strings.ToLower(strings.TrimSpace(req.FormatPref))
	if formatPref == "" {
		formatPref = cfg.PreferredFormat
	}
	switch formatPref {
	case "m4a_or_opus", "opus", "m4a", "bestaudio":
	default:
		return Job{}, false, fmt.Errorf("%w: unsupported format_pref %q", ErrInvalidInput, req.FormatPref)
	}

	targetKind, targetID, selection, err := s.normalizeSelection(ctx, req)
	if err != nil {
		return Job{}, false, err
	}

	maxAlbum := cfg.MaxAlbumBytes
	if req.MaxBytes > 0 && (maxAlbum == 0 || req.MaxBytes < maxAlbum) {
		maxAlbum = req.MaxBytes
	}
	if req.MaxBytes > 0 && cfg.MaxAlbumBytes > 0 && req.MaxBytes > cfg.MaxAlbumBytes {
		return Job{}, false, fmt.Errorf("%w: requested max_bytes exceeds youtube.max_album_bytes", ErrTooLarge)
	}
	_ = maxAlbum

	if pinKind == library.PinAutoCache {
		if err := s.ensureAutoCacheCapacity(ctx, 0); err != nil {
			return Job{}, false, err
		}
	}

	if s.store != nil {
		if existing, ok, ferr := s.store.FindActiveJob(ctx, targetKind, targetID, formatPref, selection); ferr == nil && ok {
			// Upgrade pin kind if caller asked for deliberate on top of auto_cache/prefetch.
			if pinKind == library.PinDeliberate && existing.PinKind != string(library.PinDeliberate) {
				existing.PinKind = string(library.PinDeliberate)
				existing.UpdatedAt = s.now()
				_ = s.store.UpdateJob(ctx, existing)
			}
			return existing, true, nil
		}
	}

	hints := make(map[string]TrackHint, len(req.MetadataHints))
	for _, h := range req.MetadataHints {
		if vid, verr := ValidateVideoID(h.VideoID); verr == nil {
			hints[vid] = h
		}
	}

	now := s.now()
	jobID := fmt.Sprintf("yt-%d-%d", now.UnixNano(), len(selection))
	job := Job{
		JobID:      jobID,
		TargetKind: targetKind,
		TargetID:   targetID,
		FormatPref: formatPref,
		PinKind:    string(pinKind),
		Selection:  selection,
		State:      JobQueued,
		Phase:      PhaseQueued,
		TransferID: "youtube:" + jobID,
		FileCount:  len(selection),
		Seed:       req.Seed,
		SeedState:  resolveSeedState(req.Seed, false),
		CreatedAt:  now,
		UpdatedAt:  now,
	}

	for idx, vid := range selection {
		jf := JobFile{
			JobID:     jobID,
			VideoID:   vid,
			State:     FilePending,
			TrackNo:   idx + 1,
			UpdatedAt: now,
		}
		if h, ok := hints[vid]; ok {
			jf.Title = strings.TrimSpace(h.Title)
			jf.Artist = strings.TrimSpace(h.Artist)
			jf.Album = strings.TrimSpace(h.Album)
			if h.TrackNo > 0 {
				jf.TrackNo = h.TrackNo
			}
			jf.DiscNo = h.DiscNo
			jf.Year = h.Year
			jf.DurationMS = h.DurationMS
		} else if s.store != nil {
			if cached, ok, _ := s.store.GetItem(ctx, vid, now); ok {
				jf.Title = cached.Title
				jf.Artist = cached.Artist
				jf.Album = cached.Album
				if cached.TrackNo > 0 {
					jf.TrackNo = cached.TrackNo
				}
				jf.DiscNo = cached.DiscNo
				jf.Year = cached.Year
				jf.DurationMS = cached.DurationMS
			}
		}
		job.Files = append(job.Files, jf)
	}

	if s.store != nil {
		if err := s.store.CreateJob(ctx, job); err != nil {
			if errors.Is(err, ErrActiveJob) {
				if existing, ok, ferr := s.store.FindActiveJob(ctx, targetKind, targetID, formatPref, selection); ferr == nil && ok {
					return existing, true, nil
				}
			}
			return Job{}, false, err
		}
	}

	s.launchJob(job.JobID, pinKind == library.PinDeliberate)
	return job, false, nil
}

func (s *Service) launchJob(jobID string, _ bool) {
	s.wg.Add(1)
	go func() {
		defer s.wg.Done()
		select {
		case s.jobSem <- struct{}{}:
		case <-s.ctx.Done():
			return
		}
		defer func() { <-s.jobSem }()

		jctx, cancel := context.WithCancel(s.ctx)
		s.mu.Lock()
		s.jobCancels[jobID] = cancel
		s.mu.Unlock()
		defer func() {
			cancel()
			s.mu.Lock()
			delete(s.jobCancels, jobID)
			s.mu.Unlock()
		}()
		s.executeJob(jctx, jobID)
	}()
}

func (s *Service) normalizeSelection(ctx context.Context, req StartRequest) (targetKind, targetID string, selection []string, err error) {
	if strings.TrimSpace(req.AlbumID) != "" {
		aid, aerr := ValidateAlbumID(req.AlbumID)
		if aerr != nil {
			return "", "", nil, aerr
		}
		targetKind = "album"
		targetID = aid
		if len(req.TrackVideoIDs) > 0 {
			selection, err = normalizeTrackVideoIDs(req.TrackVideoIDs)
			if err != nil {
				return "", "", nil, err
			}
			return targetKind, targetID, selection, nil
		}
		album, aerr := s.GetAlbum(ctx, aid)
		if aerr != nil {
			return "", "", nil, aerr
		}
		for _, t := range album.Tracks {
			selection = append(selection, t.VideoID)
		}
		if len(selection) == 0 {
			return "", "", nil, ErrNotFound
		}
		return targetKind, targetID, selection, nil
	}

	if len(req.TrackVideoIDs) > 0 {
		selection, err = normalizeTrackVideoIDs(req.TrackVideoIDs)
		if err != nil {
			return "", "", nil, err
		}
		if strings.TrimSpace(req.VideoID) != "" {
			vid, verr := ValidateVideoID(req.VideoID)
			if verr != nil {
				return "", "", nil, verr
			}
			if len(selection) == 1 && selection[0] == vid {
				return "track", vid, selection, nil
			}
		}
		sum := sha256.Sum256([]byte(strings.Join(selection, ",")))
		return "album", "tracks-" + hex.EncodeToString(sum[:8]), selection, nil
	}

	vid, verr := ValidateVideoID(req.VideoID)
	if verr != nil {
		return "", "", nil, verr
	}
	return "track", vid, []string{vid}, nil
}

func normalizeTrackVideoIDs(rawIDs []string) ([]string, error) {
	seen := make(map[string]struct{}, len(rawIDs))
	selection := make([]string, 0, len(rawIDs))
	for _, raw := range rawIDs {
		vid, verr := ValidateVideoID(raw)
		if verr != nil {
			return nil, verr
		}
		if _, dup := seen[vid]; !dup {
			seen[vid] = struct{}{}
			selection = append(selection, vid)
		}
	}
	return selection, nil
}

// GetJob returns one job and its file rows.
func (s *Service) GetJob(ctx context.Context, jobID string) (Job, []JobFile, error) {
	if s == nil || s.store == nil {
		return Job{}, nil, ErrNotFound
	}
	job, ok, err := s.store.GetJob(ctx, strings.TrimSpace(jobID))
	if err != nil {
		return Job{}, nil, err
	}
	if !ok {
		return Job{}, nil, ErrNotFound
	}
	files, err := s.store.ListJobFiles(ctx, job.JobID)
	return job, files, err
}

// ListJobs lists jobs ordered by last update descending.
func (s *Service) ListJobs(ctx context.Context, state string, limit, offset int) ([]Job, int, error) {
	if s == nil || s.store == nil {
		return nil, 0, nil
	}
	return s.store.ListJobs(ctx, state, limit, offset)
}

// CancelJob cancels a queued/running job and kills its subprocess group.
func (s *Service) CancelJob(ctx context.Context, jobID string) (bool, error) {
	if s == nil || s.store == nil {
		return false, ErrNotFound
	}
	jobID = strings.TrimSpace(jobID)
	s.mu.Lock()
	cancel := s.jobCancels[jobID]
	s.mu.Unlock()
	if cancel != nil {
		cancel()
	}
	job, ok, err := s.store.GetJob(ctx, jobID)
	if err != nil {
		return false, err
	}
	if !ok {
		return false, ErrNotFound
	}
	if job.State == JobReady || job.State == JobCanceled || job.State == JobError {
		return false, nil
	}
	if files, ferr := s.store.ListJobFiles(ctx, jobID); ferr == nil {
		job.Files = files
	}
	s.markJobCanceled(ctx, &job)
	if job.StagingDir != "" {
		_ = os.RemoveAll(job.StagingDir)
	}
	return true, nil
}

// RetryJob re-queues an error, partial, canceled, or interrupted job.
func (s *Service) RetryJob(ctx context.Context, jobID string) (Job, error) {
	old, files, err := s.GetJob(ctx, jobID)
	if err != nil {
		return Job{}, err
	}
	if old.State != JobError && old.State != JobPartial && old.State != JobCanceled && old.State != JobInterrupted {
		return Job{}, fmt.Errorf("%w: job %s in state %s is not retryable", ErrUnsupported, old.JobID, old.State)
	}
	hints := make([]TrackHint, 0, len(files))
	for _, f := range files {
		hints = append(hints, TrackHint{
			VideoID: f.VideoID, Title: f.Title, Artist: f.Artist, Album: f.Album,
			TrackNo: f.TrackNo, DiscNo: f.DiscNo, Year: f.Year, DurationMS: f.DurationMS,
		})
	}
	req := StartRequest{
		FormatPref:    old.FormatPref,
		PinKind:       old.PinKind,
		Seed:          old.Seed,
		MetadataHints: hints,
	}
	if old.TargetKind == "album" {
		req.AlbumID = old.TargetID
		req.TrackVideoIDs = append([]string(nil), old.Selection...)
	} else {
		req.VideoID = old.TargetID
	}
	job, _, err := s.StartDownload(ctx, req)
	return job, err
}

// RemoveDownload cancels any active job, unpins library pins, deletes unreferenced
// content files, and deletes the job ledger rows.
func (s *Service) RemoveDownload(ctx context.Context, jobID string, pinIDs, contentIDs []string) (int, int, error) {
	jobID = strings.TrimSpace(jobID)
	if jobID != "" {
		_, _ = s.CancelJob(ctx, jobID)
		if _, files, gerr := s.GetJob(ctx, jobID); gerr == nil {
			for _, f := range files {
				if f.PinID != "" {
					pinIDs = append(pinIDs, f.PinID)
				}
				if f.ContentID != "" {
					contentIDs = append(contentIDs, f.ContentID)
				}
			}
		}
	}
	removedPins := 0
	if s.library != nil && len(pinIDs) > 0 {
		n, err := s.library.Unpin(ctx, dedupeNonEmpty(pinIDs))
		if err != nil {
			return 0, 0, err
		}
		removedPins = n
	}
	removedFiles := 0
	if s.library != nil {
		for _, cid := range dedupeNonEmpty(contentIDs) {
			ok, err := s.library.DeleteContentIfUnreferenced(ctx, cid)
			if err == nil && ok {
				removedFiles++
			}
		}
	}
	if jobID != "" && s.store != nil {
		_ = s.store.DeleteJob(ctx, jobID)
	}
	return removedPins, removedFiles, nil
}

// SubscribeJobs subscribes to bounded job progress/status updates.
func (s *Service) SubscribeJobs() (<-chan Job, func()) {
	ch := make(chan Job, 64)
	s.mu.Lock()
	s.subs[ch] = struct{}{}
	s.mu.Unlock()
	return ch, func() {
		s.mu.Lock()
		if _, ok := s.subs[ch]; ok {
			delete(s.subs, ch)
			close(ch)
		}
		s.mu.Unlock()
	}
}

func (s *Service) emit(job Job) {
	s.mu.Lock()
	subs := make([]chan Job, 0, len(s.subs))
	for ch := range s.subs {
		subs = append(subs, ch)
	}
	s.mu.Unlock()
	for _, ch := range subs {
		select {
		case ch <- job:
		default:
		}
	}
}

// Telemetry returns a privacy-safe diagnostic snapshot.
func (s *Service) Telemetry(ctx context.Context) TelemetrySnapshot {
	if s == nil {
		return TelemetrySnapshot{CapabilityState: string(CapabilityDisabled)}
	}
	cap := s.Probe(ctx)
	var active, queued uint64
	if s.store != nil {
		active, _ = s.store.CountJobsByState(ctx, JobRunning)
		queued, _ = s.store.CountJobsByState(ctx, JobQueued)
	}
	return TelemetrySnapshot{
		Enabled:              cap.Enabled,
		CapabilityState:      string(cap.State),
		YtDlpVersion:         cap.YtDlpVersion,
		FFmpegAvailable:      cap.FFmpegAvailable,
		ActiveJobs:           active,
		QueuedJobs:           queued,
		SearchesTotal:        s.searchesTotal.Load(),
		SearchFailuresTotal:  s.searchFailuresTotal.Load(),
		DownloadsReadyTotal:  s.downloadsReadyTotal.Load(),
		DownloadsErrorTotal:  s.downloadsErrorTotal.Load(),
		BytesDownloaded:      s.bytesDownloaded.Load(),
		RateLimitedTotal:     s.rateLimitedTotal.Load(),
		StreamRefreshesTotal: s.streamRefreshes.Load(),
	}
}

// Close cancels all active jobs and closes subscriber channels.
func (s *Service) Close() {
	if s == nil {
		return
	}
	s.cancel()
	s.wg.Wait()
	s.mu.Lock()
	for ch := range s.subs {
		close(ch)
		delete(s.subs, ch)
	}
	s.mu.Unlock()
}

func (s *Service) currentConfig() config.YouTubeConfig {
	if s == nil || s.cfg == nil {
		return config.DefaultYouTubeConfig()
	}
	c := s.cfg()
	c.Normalize()
	return c
}

func (s *Service) effectiveAutoCacheBudget() uint64 {
	if s == nil {
		return 0
	}
	s.mu.Lock()
	fn := s.autoCacheBudget
	s.mu.Unlock()
	if fn != nil {
		return fn()
	}
	return config.DefaultLibraryAutoPromoteMaxTotalBytes
}

func (s *Service) ensureAutoCacheCapacity(ctx context.Context, addBytes uint64) error {
	if s == nil || s.library == nil {
		return nil
	}
	cfg := s.currentConfig()
	limit := s.effectiveAutoCacheBudget()
	if !cfg.AutoCacheEnabled || limit == 0 {
		return nil
	}
	err := s.library.EnsureAutoCacheCapacity(ctx, limit, addBytes, s.activePath)
	if errors.Is(err, library.ErrAutoCacheBudgetExceeded) {
		return fmt.Errorf("%w: auto_cache_max_total_bytes %d would be exceeded", ErrAutoCacheFull, limit)
	}
	return err
}

func (s *Service) requireReady(ctx context.Context) (Capability, error) {
	if s == nil {
		return Capability{}, ErrDisabled
	}
	cfg := s.currentConfig()
	if !cfg.Enabled {
		return Capability{}, ErrDisabled
	}
	cap := s.Probe(ctx)
	if cap.State == CapabilityMissing && cfg.AutoInstall && s.binary != nil {
		if _, ierr := s.binary.Install(ctx, false, false); ierr == nil {
			cap = s.Probe(ctx)
		}
	}
	switch cap.State {
	case CapabilityReady, CapabilityOutdated:
		return cap, nil
	case CapabilityMissing:
		return cap, ErrBinaryMissing
	case CapabilityInvalidBinary:
		return cap, ErrBinaryInvalid
	default:
		return cap, ErrDisabled
	}
}

func (s *Service) acquireSearchSlot(ctx context.Context) error {
	select {
	case s.searchSem <- struct{}{}:
		return nil
	case <-ctx.Done():
		return ctx.Err()
	}
}

func (s *Service) releaseSearchSlot() { <-s.searchSem }

func (s *Service) waitRateLimit(ctx context.Context) error {
	cfg := s.currentConfig()
	rpm := maxInt(cfg.RateLimitPerMinute, 1)

	s.rateMu.Lock()
	if now := s.now(); !s.cooldownUntil.IsZero() && now.Before(s.cooldownUntil) {
		s.rateMu.Unlock()
		s.rateLimitedTotal.Add(1)
		return fmt.Errorf("%w: cooling down after upstream rate limit", ErrRateLimited)
	}
	if s.limiter == nil || s.limiterRPM != rpm {
		s.limiter = rate.NewLimiter(rate.Limit(float64(rpm)/60.0), minInt(5, rpm))
		s.limiterRPM = rpm
	}
	lim := s.limiter
	s.rateMu.Unlock()

	if err := lim.Wait(ctx); err != nil {
		if errors.Is(err, context.DeadlineExceeded) {
			return ErrTimeout
		}
		return err
	}
	return nil
}

func (s *Service) noteRateLimited() {
	s.rateLimitedTotal.Add(1)
	s.rateMu.Lock()
	s.consecutive429s++
	shift := s.consecutive429s - 1
	if shift > 4 {
		shift = 4
	}
	cooldown := 15 * time.Second * time.Duration(1<<shift)
	if cooldown > 5*time.Minute {
		cooldown = 5 * time.Minute
	}
	s.cooldownUntil = s.now().Add(cooldown)
	s.rateMu.Unlock()
}

func (s *Service) resetRateCooldown() {
	s.rateMu.Lock()
	s.consecutive429s = 0
	s.cooldownUntil = time.Time{}
	s.rateMu.Unlock()
}

func (s *Service) classifyCommandError(callerCtx, runCtx context.Context, res *ytdlp.Result, err error) error {
	if callerCtx.Err() != nil {
		if errors.Is(callerCtx.Err(), context.DeadlineExceeded) {
			return ErrTimeout
		}
		return callerCtx.Err()
	}
	if errors.Is(runCtx.Err(), context.DeadlineExceeded) {
		return ErrTimeout
	}
	stderr := ""
	if res != nil {
		stderr = strings.ToLower(res.Stderr)
	}
	msg := strings.ToLower(err.Error()) + " " + stderr
	switch {
	case strings.Contains(msg, "http error 429") || strings.Contains(msg, "too many requests") || strings.Contains(msg, "rate limit"):
		s.noteRateLimited()
		return ErrRateLimited
	case strings.Contains(msg, "private video") || strings.Contains(msg, "sign in to confirm your age") ||
		strings.Contains(msg, "members-only") || strings.Contains(msg, "not available in your country"):
		return ErrRestricted
	case strings.Contains(msg, "video unavailable") || strings.Contains(msg, "does not exist") || strings.Contains(msg, "404"):
		return ErrUnavailable
	case strings.Contains(msg, "file is larger than max-filesize"):
		return ErrTooLarge
	default:
		return fmt.Errorf("%w: %s", ErrUpstream, redactText(err.Error()))
	}
}

func (s *Service) recordSearchOutcome(ok bool) {
	s.searchesTotal.Add(1)
	if !ok {
		s.searchFailuresTotal.Add(1)
	} else {
		s.resetRateCooldown()
	}
}

func (s *Service) recordDownloadOutcome(ok bool, downloaded uint64) {
	if ok {
		s.downloadsReadyTotal.Add(1)
		s.bytesDownloaded.Add(downloaded)
		s.resetRateCooldown()
	} else {
		s.downloadsErrorTotal.Add(1)
	}
}

func (s *Service) incStreamRefreshes() {
	s.streamRefreshes.Add(1)
}

func errorCodeFor(err error) string {
	switch {
	case errors.Is(err, ErrDisabled):
		return "youtube_disabled"
	case errors.Is(err, ErrBinaryMissing):
		return "binary_missing"
	case errors.Is(err, ErrBinaryInvalid):
		return "binary_invalid"
	case errors.Is(err, ErrInvalidInput):
		return "invalid_argument"
	case errors.Is(err, ErrNotFound):
		return "not_found"
	case errors.Is(err, ErrUnavailable):
		return "unavailable"
	case errors.Is(err, ErrRestricted):
		return "restricted"
	case errors.Is(err, ErrRateLimited):
		return "rate_limited"
	case errors.Is(err, ErrAutoCacheFull):
		return "auto_cache_full"
	case errors.Is(err, ErrTooLarge):
		return "too_large"
	case errors.Is(err, ErrTimeout):
		return "timeout"
	case errors.Is(err, ErrStreamExpired):
		return "stream_unavailable"
	default:
		return "upstream_error"
	}
}

func libraryKeyContent(cid string) library.Key {
	return library.Key{ContentID: cid}
}

func dedupeNonEmpty(in []string) []string {
	seen := make(map[string]struct{}, len(in))
	out := make([]string, 0, len(in))
	for _, v := range in {
		v = strings.TrimSpace(v)
		if v == "" {
			continue
		}
		if _, ok := seen[v]; ok {
			continue
		}
		seen[v] = struct{}{}
		out = append(out, v)
	}
	return out
}

func maxInt(a, b int) int {
	if a > b {
		return a
	}
	return b
}

func minInt(a, b int) int {
	if a < b {
		return a
	}
	return b
}

func maxInt64(v int64) int64 {
	if v < 0 {
		return 0
	}
	return v
}
