package archive

import (
	"context"
	"crypto/rand"
	"encoding/hex"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net/url"
	"os"
	"path"
	"path/filepath"
	"regexp"
	"strings"
	"sync"
	"time"

	"github.com/peerpolis/peerpolis/internal/config"
	"github.com/peerpolis/peerpolis/internal/httpsource"
	"github.com/peerpolis/peerpolis/internal/library"
)

var (
	ErrDisabled      = errors.New("archive: provider disabled")
	ErrUnsupported   = errors.New("archive: unsupported")
	ErrNotFound      = errors.New("archive: not found")
	ErrRestricted    = errors.New("archive: restricted")
	ErrAutoCacheFull = errors.New("archive: auto-cache limit exceeded")
	ErrNoSource      = errors.New("archive: no usable source")
	ErrStreamPending = errors.New("archive: stream not available yet")
)

var identifierRe = regexp.MustCompile(`^[A-Za-z0-9][A-Za-z0-9._-]{4,99}$`)

// TorrentDownloader is the narrow data-plane seam for archive BitTorrent
// transport and M20.1 seeding. The node adapter implements it with SwarmEngine.
type TorrentDownloader interface {
	DownloadFile(ctx context.Context, infoHash string, metainfo []byte, trackers []string, fileIndex int, destPath string, progress func(done, total uint64)) (int64, error)
	SeedFiles(ctx context.Context, infoHash string, metainfo []byte, trackers []string, files []SeedFile) error
}

// SeedFile maps a torrent-relative path to a local canonical file.
type SeedFile struct {
	TorrentPath string
	LocalPath   string
	SizeBytes   int64
}

// Service owns archive provider calls, durable jobs and library ingestion.
type Service struct {
	cfg        func() config.ArchiveConfig
	http       *httpsource.Client
	provider   *Provider
	store      *Store
	library    *library.Service
	paths      config.Paths
	logger     *slog.Logger
	torrent    TorrentDownloader
	activePath func(absPath string) bool
	now        func() time.Time

	ctx    context.Context
	cancel context.CancelFunc
	wg     sync.WaitGroup
	sem    chan struct{}

	mu              sync.Mutex
	jobCancels      map[string]context.CancelFunc
	subs            map[chan Job]struct{}
	applyCfg        func(config.ArchiveConfig)
	autoCacheBudget func() uint64

	streamBaseURL string
	streamMu      sync.Mutex
	streams       map[string]streamEntry
}

type streamEntry struct {
	URL       string
	SizeBytes int64
	MimeType  string
	ExpiresAt time.Time
}

// NewService constructs the archive service. cfg must return the live config.
func NewService(ctx context.Context, cfg func() config.ArchiveConfig, httpClient *httpsource.Client,
	provider *Provider, store *Store, lib *library.Service, paths config.Paths,
	logger *slog.Logger, torrent TorrentDownloader) *Service {
	if ctx == nil {
		ctx = context.Background()
	}
	if logger == nil {
		logger = slog.Default()
	}
	s := &Service{
		cfg: cfg, http: httpClient, provider: provider, store: store, library: lib,
		paths: paths, logger: logger, torrent: torrent, now: func() time.Time { return time.Now().UTC() },
		jobCancels: map[string]context.CancelFunc{}, subs: map[chan Job]struct{}{},
		streams: map[string]streamEntry{},
	}
	s.ctx, s.cancel = context.WithCancel(ctx)
	concurrency := 2
	if cfg != nil {
		if n := cfg().MaxConcurrentJobs; n > 0 {
			concurrency = n
		}
	}
	s.sem = make(chan struct{}, concurrency)
	return s
}

// WithActivePath installs the daemon-owned active-reader predicate used to
// protect playing/seeding content from auto-cache eviction.
func (s *Service) WithActivePath(fn func(absPath string) bool) *Service {
	if s != nil {
		s.activePath = fn
	}
	return s
}

// WithTorrentDownloader installs the data-plane torrent transport adapter.
func (s *Service) WithTorrentDownloader(t TorrentDownloader) *Service {
	if s != nil {
		s.torrent = t
	}
	return s
}

// WithConfigApplier installs the live-config setter used by SetArchiveConfig.
func (s *Service) WithConfigApplier(fn func(config.ArchiveConfig)) *Service {
	if s != nil {
		s.applyCfg = fn
	}
	return s
}

// WithAutoCacheBudget installs the live unified auto_cache total budget provider.
func (s *Service) WithAutoCacheBudget(fn func() uint64) *Service {
	s.SetAutoCacheBudget(fn)
	return s
}

// SetAutoCacheBudget sets or updates the live unified auto_cache total budget provider.
func (s *Service) SetAutoCacheBudget(fn func() uint64) {
	if s == nil {
		return
	}
	s.mu.Lock()
	s.autoCacheBudget = fn
	s.mu.Unlock()
}

func (s *Service) effectiveAutoCacheMaxTotalBytes(c config.ArchiveConfig) uint64 {
	if s == nil {
		return c.AutoCacheMaxTotalBytes
	}
	s.mu.Lock()
	fn := s.autoCacheBudget
	s.mu.Unlock()
	if fn != nil {
		return fn()
	}
	return c.AutoCacheMaxTotalBytes
}

// ApplyConfig normalizes and applies a new configuration to the running service.
func (s *Service) ApplyConfig(cfg config.ArchiveConfig) error {
	cfg.Normalize()
	if err := cfg.Validate(); err != nil {
		return err
	}
	if s != nil && s.applyCfg != nil {
		s.applyCfg(cfg)
	}
	return nil
}

// Close cancels running jobs and waits for them.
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

func (s *Service) runtimeConfig() RuntimeConfig {
	var c config.ArchiveConfig
	if s.cfg != nil {
		c = s.cfg()
	}
	return RuntimeConfig{
		Enabled: c.Enabled, DefaultTransport: c.DefaultTransport, HTTPFallback: c.HTTPFallback,
		SeedTorrentDefault: c.SeedTorrentDefault, SeedHTTPMatched: c.SeedHTTPMatched,
		MaxConcurrentJobs: c.MaxConcurrentJobs, MaxConcurrentDownloads: c.MaxConcurrentDownloads,
		MaxFileBytes: c.MaxFileBytes, MaxAlbumBytes: c.MaxAlbumBytes,
		AutoCacheEnabled: c.AutoCacheEnabled, AutoCacheMaxTotalBytes: s.effectiveAutoCacheMaxTotalBytes(c),
		AutoCacheMaxAlbumBytes: c.AutoCacheMaxAlbumBytes, AutoCachePromptOverBytes: c.AutoCachePromptOverBytes,
		CacheMaxBytes: c.CacheMaxBytes, CacheTTLSeconds: c.CacheTTLSeconds,
		RequestTimeoutSeconds: c.RequestTimeoutSeconds, UserAgent: c.UserAgent,
		ZipRangeEnabled: c.ZipRangeEnabled, ZipRangeBlockBytes: c.ZipRangeBlockBytes,
		ZipRangeCacheBytes: c.ZipRangeCacheBytes, ZipRangeReadaheadBytes: c.ZipRangeReadaheadBytes,
	}
}

func (s *Service) ensureEnabled() error {
	if s == nil || s.cfg == nil || !s.cfg().Enabled {
		return ErrDisabled
	}
	return nil
}

// Search proxies the archive provider search.
func (s *Service) Search(ctx context.Context, query, cursor string, limit int) (SearchPage, error) {
	if err := s.ensureEnabled(); err != nil {
		return SearchPage{}, err
	}
	return s.provider.Search(ctx, query, cursor, limit)
}

// GetItem returns one archive item with files.
func (s *Service) GetItem(ctx context.Context, identifier string) (Item, error) {
	if err := s.ensureEnabled(); err != nil {
		return Item{}, err
	}
	identifier = strings.TrimSpace(identifier)
	if !identifierRe.MatchString(identifier) {
		return Item{}, fmt.Errorf("%w: invalid identifier", ErrNotFound)
	}
	return s.provider.GetItem(ctx, identifier)
}

// Plan returns source options for an item/selection.
func (s *Service) Plan(ctx context.Context, identifier string, fileNames, formats []string, quality string) (Plan, error) {
	item, err := s.GetItem(ctx, identifier)
	if err != nil {
		return Plan{}, err
	}
	return s.provider.PlanItem(ctx, item, fileNames, formats, quality)
}

// StartRequest starts a durable archive download.
type StartRequest struct {
	Identifier string
	Transport  TransportKind
	FileNames  []string
	Formats    []string
	Quality    string
	PinKind    string
	Seed       bool
	MaxBytes   uint64
}

// StartDownload creates a job and returns immediately.
func (s *Service) StartDownload(ctx context.Context, req StartRequest) (Job, error) {
	if err := s.ensureEnabled(); err != nil {
		return Job{}, err
	}
	cfg := s.runtimeConfig()
	if req.AutoCache() && !cfg.AutoCacheEnabled {
		return Job{}, fmt.Errorf("%w: automatic archive cache is disabled", ErrDisabled)
	}
	if req.MaxBytes > 0 && cfg.MaxAlbumBytes > 0 && req.MaxBytes > cfg.MaxAlbumBytes {
		return Job{}, fmt.Errorf("%w: album exceeds max_album_bytes", ErrAutoCacheFull)
	}
	item, err := s.GetItem(ctx, req.Identifier)
	if err != nil {
		return Job{}, err
	}
	if item.Restricted || item.Dark {
		return Job{}, ErrRestricted
	}
	plan, err := s.provider.PlanItem(ctx, item, req.FileNames, req.Formats, req.Quality)
	if err != nil {
		return Job{}, err
	}
	option, ok := selectTransport(plan, req.Transport, cfg.HTTPFallback)
	if !ok {
		return Job{}, ErrNoSource
	}
	if option.Kind == TransportTorrent && s.torrent == nil {
		if cfg.HTTPFallback {
			option, ok = selectHTTPFallback(plan)
			if !ok {
				return Job{}, ErrNoSource
			}
		} else {
			return Job{}, fmt.Errorf("%w: torrent transport unavailable", ErrUnsupported)
		}
	}
	if req.MaxBytes == 0 && cfg.MaxAlbumBytes > 0 && uint64(option.EstimatedBytes) > cfg.MaxAlbumBytes {
		return Job{}, fmt.Errorf("%w: album estimate %d exceeds max_album_bytes", ErrAutoCacheFull, option.EstimatedBytes)
	}
	if req.AutoCache() && cfg.AutoCacheMaxAlbumBytes > 0 && uint64(option.EstimatedBytes) > cfg.AutoCacheMaxAlbumBytes {
		return Job{}, fmt.Errorf("%w: album estimate %d exceeds auto_cache_max_album_bytes", ErrAutoCacheFull, option.EstimatedBytes)
	}
	if req.AutoCache() {
		if err := s.ensureAutoCacheCapacity(ctx, uint64(max64(option.EstimatedBytes, 0))); err != nil {
			return Job{}, err
		}
	}
	selected := selectedFileNames(item, option, req.FileNames)
	if option.Kind == TransportHTTPZip {
		selected = zipArtifactNames(item, selected)
	}
	if len(selected) == 0 && option.Kind != TransportHTTPZip {
		return Job{}, ErrNoSource
	}
	now := s.now()
	job := Job{
		JobID: newJobID(now), Identifier: item.Identifier, Transport: option.Kind, PinKind: req.PinKind,
		Selection: selected, State: JobQueued, FileCount: len(selected), CreatedAt: now, UpdatedAt: now,
		Seed: req.Seed || (option.Kind == TransportTorrent && cfg.SeedTorrentDefault) ||
			(option.Kind != TransportTorrent && cfg.SeedHTTPMatched),
	}
	if job.PinKind == "" {
		job.PinKind = string(library.PinDeliberate)
	}
	for _, name := range selected {
		f, ok := fileByName(item, name)
		size := int64(0)
		if ok {
			size = f.SizeBytes
		}
		job.Files = append(job.Files, JobFile{
			JobID: job.JobID, FileName: name, State: FilePending, SizeBytes: size,
			TorrentFileIndex: torrentIndexFor(item, name), UpdatedAt: now,
		})
	}
	if err := s.store.CreateJob(ctx, job); err != nil {
		return Job{}, err
	}
	go s.runJob(job.JobID)
	return job, nil
}

func (r StartRequest) AutoCache() bool {
	return strings.EqualFold(strings.TrimSpace(r.PinKind), "auto_cache")
}

func selectTransport(plan Plan, requested TransportKind, httpFallback bool) (TransportOption, bool) {
	for _, o := range plan.Options {
		if requested != "" && o.Kind == requested {
			return o, true
		}
	}
	if requested == "" {
		if plan.Recommended.Kind != "" {
			return plan.Recommended, true
		}
		if len(plan.Options) > 0 {
			return plan.Options[0], true
		}
	}
	if httpFallback {
		return selectHTTPFallback(plan)
	}
	return TransportOption{}, false
}

func selectHTTPFallback(plan Plan) (TransportOption, bool) {
	for _, o := range plan.Options {
		if o.Fallback && (o.Kind == TransportHTTPZip || o.Kind == TransportHTTPFile) {
			return o, true
		}
	}
	for _, kind := range []TransportKind{TransportHTTPZip, TransportHTTPFile} {
		for _, o := range plan.Options {
			if o.Kind == kind {
				return o, true
			}
		}
	}
	return TransportOption{}, false
}

// zipArtifactNames returns the item's uploader ZIP file name(s) when present.
// A server-generated compress ZIP has no item file; the job resolves its URL
// from the source plan in executeJob.
func zipArtifactNames(item Item, selected []string) []string {
	var out []string
	for _, name := range selected {
		if f, ok := fileByName(item, name); ok && isZipFile(f) {
			out = append(out, name)
		}
	}
	if len(out) > 0 {
		return out
	}
	for _, f := range item.Files {
		if isZipFile(f) && !f.Private && !f.Restricted {
			out = append(out, f.Name)
		}
	}
	return out
}

func isZipFile(f File) bool {
	return strings.EqualFold(strings.TrimSpace(f.Format), "zip") || strings.HasSuffix(strings.ToLower(f.Name), ".zip")
}

func selectedFileNames(item Item, opt TransportOption, requested []string) []string {
	if len(requested) > 0 {
		out := make([]string, 0, len(requested))
		for _, name := range requested {
			name = strings.TrimSpace(name)
			if name == "" {
				continue
			}
			if _, ok := fileByName(item, name); ok {
				out = append(out, name)
			}
		}
		return out
	}
	var out []string
	wantFormats := map[string]struct{}{}
	for _, f := range opt.Formats {
		wantFormats[strings.ToLower(strings.TrimSpace(f))] = struct{}{}
	}
	for _, f := range item.Files {
		if f.Private || f.Restricted {
			continue
		}
		if len(wantFormats) > 0 {
			if _, ok := wantFormats[strings.ToLower(f.Format)]; !ok {
				continue
			}
		}
		if !isMediaFile(f) {
			continue
		}
		out = append(out, f.Name)
	}
	return out
}

func fileByName(item Item, name string) (File, bool) {
	for _, f := range item.Files {
		if f.Name == name {
			return f, true
		}
	}
	return File{}, false
}

func torrentIndexFor(item Item, name string) int {
	if f, ok := fileByName(item, name); ok {
		return f.TorrentFileIndex
	}
	return -1
}

func isMediaFile(f File) bool {
	format := strings.ToLower(strings.TrimSpace(f.Format))
	if strings.Contains(format, "mp3") || strings.Contains(format, "flac") ||
		strings.Contains(format, "ogg") || strings.Contains(format, "opus") ||
		strings.Contains(format, "wav") || strings.Contains(format, "wave") ||
		strings.Contains(format, "aiff") || strings.Contains(format, "alac") ||
		strings.Contains(format, "apple lossless") || strings.Contains(format, "mp4") ||
		strings.Contains(format, "m4a") || strings.Contains(format, "aac") {
		return true
	}
	ext := strings.ToLower(path.Ext(f.Name))
	switch ext {
	case ".flac", ".mp3", ".ogg", ".opus", ".m4a", ".aac", ".wav", ".alac", ".aiff", ".aif", ".wv", ".ape":
		return true
	}
	return false
}

func archiveDownloadURL(identifier, fileName string) string {
	id := url.PathEscape(identifier)
	parts := strings.Split(fileName, "/")
	for i := range parts {
		parts[i] = url.PathEscape(parts[i])
	}
	return "https://archive.org/download/" + id + "/" + strings.Join(parts, "/")
}

func (s *Service) runJob(jobID string) {
	s.wg.Add(1)
	defer s.wg.Done()
	select {
	case s.sem <- struct{}{}:
	case <-s.ctx.Done():
		return
	}
	defer func() { <-s.sem }()
	ctx, cancel := context.WithCancel(s.ctx)
	s.mu.Lock()
	s.jobCancels[jobID] = cancel
	s.mu.Unlock()
	defer func() {
		cancel()
		s.mu.Lock()
		delete(s.jobCancels, jobID)
		s.mu.Unlock()
	}()
	s.executeJob(ctx, jobID)
}

func (s *Service) executeJob(ctx context.Context, jobID string) {
	job, ok, err := s.store.GetJob(ctx, jobID)
	if err != nil || !ok {
		return
	}
	if files, ferr := s.store.ListJobFiles(ctx, jobID); ferr == nil {
		job.Files = files
	}
	fail := func(code, text string) {
		job.State = JobFailed
		job.ErrorCode = code
		job.ErrorText = text
		job.UpdatedAt = s.now()
		_ = s.store.UpdateJob(ctx, job)
		s.emit(job)
	}
	item, err := s.GetItem(ctx, job.Identifier)
	if err != nil {
		fail("archive_item", "Could not resolve archive item.")
		return
	}
	job.State = JobResolving
	job.UpdatedAt = s.now()
	_ = s.store.UpdateJob(ctx, job)
	eg := s.currentConfig()
	stage, err := s.library.StageReserve(ctx, library.StageHint{TransferID: job.JobID, Name: job.Identifier})
	if err != nil {
		fail("staging", "Could not reserve library staging.")
		return
	}
	job.StagingDir = stage.Dir
	defer os.RemoveAll(stage.Dir)

	if job.Transport == TransportTorrent {
		s.executeTorrent(ctx, &job, item, stage.Dir)
		return
	}
	selected := job.Selection
	if job.Transport == TransportHTTPZipRange {
		if s.executeZipRange(ctx, &job, item, stage.Dir, eg, fail) {
			return
		}
		// The ranged path could not start (no Range support, unreadable directory,
		// disabled). Downgrade to the whole-ZIP transport so watchers see the truth.
		job.Transport = TransportHTTPZip
		_ = s.store.UpdateJob(ctx, job)
	}
	if job.Transport == TransportHTTPZip {
		job.State = JobFetching
		job.UpdatedAt = s.now()
		_ = s.store.UpdateJob(ctx, job)
		zipPath := filepath.Join(stage.Dir, "_archive_download.zip")
		zipFile := fileByNameOrZip(item, selected)
		zipURL := ""
		if zipFile != "" {
			zipURL = s.provider.downloadURL(item.Identifier, zipFile)
		} else if item.Zip.Available || item.Zip.Kind == "compress" {
			formats := []string{}
			if plan, perr := s.provider.PlanItem(ctx, item, nil, reqFormatsFromJob(job), ""); perr == nil {
				for _, o := range plan.Options {
					if o.Kind == TransportHTTPZip {
						formats = o.Formats
						break
					}
				}
			}
			if len(formats) == 0 {
				formats = item.Zip.Formats
			}
			zipURL = compressZipURL(s.provider.downloadURLBase(), item.Identifier, formats)
		}
		if zipURL == "" {
			fail("no_zip", "Archive item has no usable ZIP artifact.")
			return
		}
		_, err = s.http.Download(ctx, httpsource.DownloadRequest{URL: zipURL, DestPath: zipPath, MaxBytes: eg.MaxAlbumBytes})
		if err != nil {
			fail("http", "HTTP ZIP download failed.")
			return
		}
		job.State = JobExtracting
		job.UpdatedAt = s.now()
		_ = s.store.UpdateJob(ctx, job)
		extracted, zerr := ExtractZIP(ctx, zipPath, filepath.Join(stage.Dir, "extracted"), DefaultExtractOptions())
		if zerr != nil {
			fail("zip", "ZIP extraction failed.")
			return
		}
		if err := s.importExtracted(ctx, &job, item, stage.Dir, extracted.Files); err != nil {
			fail("import", "Library import failed.")
			return
		}
		s.seedIfEligible(ctx, &job, item)
		job.State = JobCompleted
		job.BytesDone = job.TotalBytes
		job.UpdatedAt = s.now()
		job.FinishedAt = s.now()
		s.persistJobFiles(ctx, &job)
		_ = s.store.UpdateJob(ctx, job)
		s.emit(job)
		return
	}

	job.State = JobFetching
	job.UpdatedAt = s.now()
	_ = s.store.UpdateJob(ctx, job)
	files := make([]File, 0, len(selected))
	for _, name := range selected {
		f, ok := fileByName(item, name)
		if ok {
			files = append(files, f)
		}
	}
	job.TotalBytes = 0
	for _, f := range files {
		job.TotalBytes += f.SizeBytes
	}
	_ = s.store.UpdateJob(ctx, job)
	for _, f := range files {
		if ctx.Err() != nil {
			job.State = JobCanceled
			job.UpdatedAt = s.now()
			_ = s.store.UpdateJob(ctx, job)
			s.emit(job)
			return
		}
		rel := safeStageName(f.Name)
		dest := filepath.Join(stage.Dir, rel)
		baseDone := job.BytesDone
		_, derr := s.http.Download(ctx, httpsource.DownloadRequest{
			URL: s.provider.downloadURL(item.Identifier, f.Name), DestPath: dest,
			MaxBytes: ecfgMaxFile(eg), ExpectedSize: uint64(max64(f.SizeBytes, 0)),
			Progress: func(done, total uint64) {
				job.BytesDone = baseDone + int64(done)
				_ = s.store.UpdateJob(ctx, job)
				s.emit(job)
			},
		})
		if derr != nil {
			markFileFailed(&job, f.Name, "http", "HTTP download failed.")
			continue
		}
		if err := s.importOne(ctx, &job, item, stage.Dir, f, rel); err != nil {
			markFileFailed(&job, f.Name, "import", "Library import failed.")
			continue
		}
	}
	s.seedIfEligible(ctx, &job, item)
	finalizeJob(&job, s.now())
	s.persistJobFiles(ctx, &job)
	_ = s.store.UpdateJob(ctx, job)
	s.emit(job)
}

func (s *Service) currentConfig() config.ArchiveConfig {
	if s.cfg == nil {
		return config.DefaultConfig().Archive
	}
	return s.cfg()
}

func ecfgMaxFile(c config.ArchiveConfig) uint64 {
	if c.MaxFileBytes == 0 {
		return 8 << 30
	}
	return c.MaxFileBytes
}

func safeStageName(name string) string {
	name = strings.ReplaceAll(name, "\\", "/")
	parts := strings.Split(name, "/")
	clean := make([]string, 0, len(parts))
	for _, p := range parts {
		p = strings.TrimSpace(p)
		if p == "" || p == "." || p == ".." {
			continue
		}
		clean = append(clean, p)
	}
	if len(clean) == 0 {
		return "file.bin"
	}
	return filepath.Join(clean...)
}

func fileByNameOrZip(item Item, selected []string) string {
	for _, name := range selected {
		if f, ok := fileByName(item, name); ok && isZipFile(f) {
			return name
		}
	}
	for _, f := range item.Files {
		if isZipFile(f) && !f.Private && !f.Restricted {
			return f.Name
		}
	}
	return ""
}

func reqFormatsFromJob(job Job) []string {
	// Selection captures file names; formats are re-derived from the source plan.
	return nil
}

func compressZipURL(baseURL, identifier string, formats []string) string {
	base := strings.TrimRight(strings.TrimSpace(baseURL), "/")
	if base == "" {
		base = "https://archive.org"
	}
	var cleaned []string
	for _, f := range formats {
		if v := strings.TrimSpace(f); v != "" {
			cleaned = append(cleaned, url.PathEscape(v))
		}
	}
	return base + "/compress/" + url.PathEscape(identifier) + "/formats=" + strings.Join(cleaned, ",")
}

func markFileFailed(job *Job, name, code, text string) {
	for i := range job.Files {
		if job.Files[i].FileName != name {
			continue
		}
		job.Files[i].State = FileFailed
		job.Files[i].ErrorCode = code
		job.Files[i].ErrorText = text
		job.FailedCount++
		job.UpdatedAt = time.Now().UTC()
		return
	}
}

func finalizeJob(job *Job, now time.Time) {
	if job.FailedCount > 0 {
		if job.CompletedCount > 0 {
			job.State = JobPartial
		} else {
			job.State = JobFailed
		}
	} else {
		job.State = JobCompleted
	}
	job.UpdatedAt = now
	if job.State == JobCompleted || job.State == JobPartial || job.State == JobFailed {
		job.FinishedAt = now
	}
}

func newJobID(now time.Time) string {
	return fmt.Sprintf("archive-%d-%d", now.UnixNano(), now.Unix())
}

func max64(a, b int64) int64 {
	if a > b {
		return a
	}
	return b
}

func (s *Service) ensureAutoCacheCapacity(ctx context.Context, addBytes uint64) error {
	if s == nil || s.library == nil {
		return nil
	}
	cfg := s.currentConfig()
	limit := s.effectiveAutoCacheMaxTotalBytes(cfg)
	if !cfg.AutoCacheEnabled || limit == 0 {
		return nil
	}
	err := s.library.EnsureAutoCacheCapacity(ctx, limit, addBytes, s.activePath)
	if errors.Is(err, library.ErrAutoCacheBudgetExceeded) {
		return fmt.Errorf("%w: auto_cache_max_total_bytes %d would be exceeded", ErrAutoCacheFull, limit)
	}
	return err
}

func (s *Service) seedIfEligible(ctx context.Context, job *Job, item Item) {
	if job == nil {
		return
	}
	if !job.Seed || s.torrent == nil || !item.Torrent.Valid || strings.TrimSpace(item.Torrent.InfoHash) == "" {
		job.SeedState = "disabled"
		return
	}
	seen := map[string]bool{}
	var files []SeedFile
	for _, jf := range job.Files {
		if !jf.Seedable || jf.AbsPath == "" || jf.TorrentFileIndex < 0 {
			continue
		}
		tp := torrentPathForIndex(item, jf.TorrentFileIndex)
		if tp == "" || seen[tp] {
			continue
		}
		seen[tp] = true
		files = append(files, SeedFile{TorrentPath: tp, LocalPath: jf.AbsPath, SizeBytes: jf.SizeBytes})
	}
	if len(files) == 0 {
		job.SeedState = "not_seedable"
		return
	}
	if err := s.torrent.SeedFiles(ctx, item.Torrent.InfoHash, item.Torrent.Metainfo, item.Torrent.Trackers, files); err != nil {
		job.SeedState = "failed"
		s.persistSeedRecords(ctx, job, item, "failed", err.Error())
		return
	}
	job.SeedState = "seeding"
	job.SeedBytes = 0
	for i := range job.Files {
		if job.Files[i].Seedable && job.Files[i].TorrentFileIndex >= 0 {
			job.Files[i].SeedState = "seeding"
			job.SeedBytes += job.Files[i].SizeBytes
		}
	}
	s.persistSeedRecords(ctx, job, item, "seeding", "")
}

func (s *Service) persistSeedRecords(ctx context.Context, job *Job, item Item, state, seedError string) {
	if s.store == nil {
		return
	}
	for i := range job.Files {
		jf := &job.Files[i]
		if !jf.Seedable || jf.TorrentFileIndex < 0 || jf.ContentID == "" {
			continue
		}
		tf, ok := torrentFileForIndex(item, jf.TorrentFileIndex)
		if !ok {
			continue
		}
		af, _ := archiveFileForJob(item, *jf)
		rec := SeedRecord{
			ContentID: jf.ContentID, JobID: job.JobID, Identifier: item.Identifier,
			InfoHash: item.Torrent.InfoHash, TorrentPath: tf.Path, FileIndex: tf.Index,
			OffsetBytes: tf.Offset, SizeBytes: tf.SizeBytes, LibraryRelPath: jf.RelPath,
			MimeType: af.MimeType, MD5: af.MD5, SHA1: af.SHA1, CRC32: af.CRC32,
			State: state, SeedError: seedError, UpdatedAt: s.now(),
		}
		if err := s.store.UpsertSeedFile(ctx, rec); err != nil {
			s.logger.Warn("archive seed registry upsert failed", "job_id", job.JobID, "file", jf.FileName, "err", err)
		}
		if s.library != nil && rec.ContentID != "" && rec.InfoHash != "" && rec.TorrentPath != "" &&
			rec.FileIndex >= 0 && rec.SizeBytes > 0 && (state == "seeding" || state == "mapped") {
			if lerr := s.library.UpsertSeedLink(ctx, library.SeedLink{
				ContentID:      rec.ContentID,
				InfoHash:       strings.ToLower(strings.TrimSpace(rec.InfoHash)),
				FileIndex:      rec.FileIndex,
				TorrentRelPath: rec.TorrentPath,
				FileSize:       rec.SizeBytes,
				Origin:         "archive",
				Enabled:        true,
			}); lerr != nil {
				s.logger.Debug("archive library seed link upsert failed", "content_id", rec.ContentID, "err", lerr)
			}
		}
	}
}

func torrentFileForIndex(item Item, index int) (TorrentFile, bool) {
	for _, tf := range item.Torrent.Files {
		if tf.Index == index {
			return tf, true
		}
	}
	return TorrentFile{}, false
}

func archiveFileForJob(item Item, jf JobFile) (File, bool) {
	if f, ok := fileByName(item, jf.FileName); ok {
		return f, true
	}
	base := path.Base(strings.ReplaceAll(jf.FileName, "\\", "/"))
	for _, f := range item.Files {
		if path.Base(strings.ReplaceAll(f.Name, "\\", "/")) == base {
			return f, true
		}
	}
	return File{}, false
}

// ResumeSeeds re-opens durable matched-seed mappings after a daemon restart.
// Library content is resolved by content id; missing/changed files are marked
// failed instead of being silently re-announced.
func (s *Service) ResumeSeeds(ctx context.Context) error {
	if s == nil || s.store == nil || s.library == nil || s.torrent == nil {
		return nil
	}
	records, err := s.store.ListSeedFiles(ctx, "", 10000)
	if err != nil {
		return err
	}
	type group struct {
		identifier string
		infoHash   string
		records    []SeedRecord
	}
	groups := map[string]*group{}
	for _, rec := range records {
		if rec.State == "stopped" {
			continue
		}
		key := rec.Identifier + "|" + strings.ToLower(rec.InfoHash)
		g := groups[key]
		if g == nil {
			g = &group{identifier: rec.Identifier, infoHash: rec.InfoHash}
			groups[key] = g
		}
		g.records = append(g.records, rec)
	}
	for _, g := range groups {
		item, ierr := s.provider.GetItem(ctx, g.identifier)
		if ierr != nil || !item.Torrent.Valid || !strings.EqualFold(item.Torrent.InfoHash, g.infoHash) {
			for _, rec := range g.records {
				_ = s.store.SetSeedFileState(ctx, rec.ContentID, rec.InfoHash, rec.FileIndex, "failed", "archive item/torrent is no longer available")
			}
			continue
		}
		var files []SeedFile
		var active []SeedRecord
		for _, rec := range g.records {
			libItem, lerr := s.library.Store().GetItemByContentID(ctx, rec.ContentID)
			if lerr != nil {
				_ = s.store.SetSeedFileState(ctx, rec.ContentID, rec.InfoHash, rec.FileIndex, "failed", "library content is missing")
				continue
			}
			abs, aerr := s.library.AbsPath(libItem)
			if aerr != nil {
				_ = s.store.SetSeedFileState(ctx, rec.ContentID, rec.InfoHash, rec.FileIndex, "failed", "library path is unavailable")
				continue
			}
			files = append(files, SeedFile{TorrentPath: rec.TorrentPath, LocalPath: abs, SizeBytes: rec.SizeBytes})
			active = append(active, rec)
		}
		if len(files) == 0 {
			continue
		}
		if serr := s.torrent.SeedFiles(ctx, item.Torrent.InfoHash, item.Torrent.Metainfo, item.Torrent.Trackers, files); serr != nil {
			for _, rec := range active {
				_ = s.store.SetSeedFileState(ctx, rec.ContentID, rec.InfoHash, rec.FileIndex, "failed", serr.Error())
			}
			continue
		}
		for _, rec := range active {
			_ = s.store.SetSeedFileState(ctx, rec.ContentID, rec.InfoHash, rec.FileIndex, "seeding", "")
		}
	}
	return nil
}

func torrentPathForIndex(item Item, index int) string {
	for _, tf := range item.Torrent.Files {
		if tf.Index == index {
			return tf.Path
		}
	}
	return ""
}

func (s *Service) persistJobFiles(ctx context.Context, job *Job) {
	if job == nil || s.store == nil {
		return
	}
	for i := range job.Files {
		job.Files[i].JobID = job.JobID
		_ = s.store.UpsertJobFile(ctx, job.Files[i])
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

// SubscribeJobs returns a bounded job event channel.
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

// Job accessors.
func (s *Service) GetJob(ctx context.Context, id string) (Job, []JobFile, error) {
	job, ok, err := s.store.GetJob(ctx, id)
	if err != nil {
		return Job{}, nil, err
	}
	if !ok {
		return Job{}, nil, ErrNotFound
	}
	files, err := s.store.ListJobFiles(ctx, id)
	return job, files, err
}

func (s *Service) ListJobs(ctx context.Context, state string, limit, offset int) ([]Job, int, error) {
	return s.store.ListJobs(ctx, state, limit, offset)
}

// CancelJob cancels a running job.
func (s *Service) CancelJob(ctx context.Context, id string) (bool, error) {
	s.mu.Lock()
	cancel := s.jobCancels[id]
	s.mu.Unlock()
	if cancel != nil {
		cancel()
	}
	job, ok, err := s.store.GetJob(ctx, id)
	if err != nil || !ok {
		return false, ErrNotFound
	}
	if job.State == JobCompleted || job.State == JobCanceled || job.State == JobFailed {
		return false, nil
	}
	job.State = JobCanceled
	job.UpdatedAt = s.now()
	job.FinishedAt = s.now()
	if err := s.store.UpdateJob(ctx, job); err != nil {
		return false, err
	}
	s.emit(job)
	return true, nil
}

// Remove stops a job and unpins its library content.
func (s *Service) Remove(ctx context.Context, jobID, identifier string, pinIDs, contentIDs []string) (int, int, error) {
	if jobID != "" {
		if _, files, gerr := s.GetJob(ctx, jobID); gerr == nil {
			for _, f := range files {
				if f.PinID != "" {
					pinIDs = append(pinIDs, f.PinID)
				}
			}
		}
	}
	removedPins := 0
	if s.library != nil && len(pinIDs) > 0 {
		n, err := s.library.Unpin(ctx, pinIDs)
		if err != nil {
			return 0, 0, err
		}
		removedPins = n
	}
	removedFiles := 0
	for _, cid := range contentIDs {
		if s.library == nil {
			break
		}
		ok, err := s.library.DeleteContentIfUnreferenced(ctx, cid)
		if err == nil && ok {
			removedFiles++
		}
	}
	if len(contentIDs) > 0 && s.store != nil {
		_, _ = s.store.DeleteSeedFilesByContentIDs(ctx, contentIDs)
	}
	if jobID != "" {
		_ = s.store.DeleteJob(ctx, jobID)
	}
	_ = identifier
	return removedPins, removedFiles, nil
}

// OpenRequest opens a loopback stream for one archive file.
type OpenRequest struct {
	Identifier string
	FileName   string
	Transport  TransportKind
	Seed       bool
}

// OpenResult is a loopback stream result.
type OpenResult struct {
	StreamURL    string
	TransferID   string
	JobID        string
	Transport    TransportKind
	SizeBytes    int64
	MimeType     string
	FileName     string
	Seedable     bool
	Codec        string
	BitrateKbps  uint32
	SampleRateHz uint32
	BitDepth     uint32
	Channels     uint32
}

// SetStreamBaseURL installs the loopback HTTP stream base URL used by OpenStream.
func (s *Service) SetStreamBaseURL(base string) {
	if s != nil {
		s.streamBaseURL = strings.TrimRight(strings.TrimSpace(base), "/")
	}
}

// OpenStream returns a loopback URL that proxies the archive HTTP file with Range
// support. Playback uses HTTP for the archive provider; downloads still follow
// the torrent/http source plan.
func (s *Service) OpenStream(ctx context.Context, req OpenRequest) (OpenResult, error) {
	if err := s.ensureEnabled(); err != nil {
		return OpenResult{}, err
	}
	item, err := s.GetItem(ctx, req.Identifier)
	if err != nil {
		return OpenResult{}, err
	}
	f, ok := fileByName(item, req.FileName)
	if !ok {
		return OpenResult{}, ErrNotFound
	}
	if f.Private || f.Restricted || item.Restricted {
		return OpenResult{}, ErrRestricted
	}
	if strings.TrimSpace(s.streamBaseURL) == "" {
		return OpenResult{}, ErrStreamPending
	}
	token, err := newStreamToken()
	if err != nil {
		return OpenResult{}, err
	}
	s.streamMu.Lock()
	if s.streams == nil {
		s.streams = map[string]streamEntry{}
	}
	s.streams[token] = streamEntry{
		URL: s.provider.downloadURL(item.Identifier, f.Name), SizeBytes: f.SizeBytes,
		MimeType: f.MimeType, ExpiresAt: s.now().Add(2 * time.Hour),
	}
	s.streamMu.Unlock()
	return OpenResult{
		StreamURL:  s.streamBaseURL + "/stream/archive/" + token,
		TransferID: "archive-stream:" + token, Transport: TransportHTTPFile,
		SizeBytes: f.SizeBytes, MimeType: f.MimeType, FileName: f.Name, Seedable: f.Seedable,
		Codec: inferArchiveCodec(f.Format, f.MimeType, f.Name),
	}, nil
}

func inferArchiveCodec(format, mimeType, fileName string) string {
	joined := strings.ToLower(strings.TrimSpace(format + " " + mimeType + " " + fileName))
	switch {
	case strings.Contains(joined, "flac"):
		return "FLAC"
	case strings.Contains(joined, "opus"):
		return "OPUS"
	case strings.Contains(joined, "vorbis") || strings.Contains(joined, ".ogg") || strings.Contains(joined, ".oga"):
		return "VORBIS"
	case strings.Contains(joined, "mp3") || strings.Contains(joined, "mpeg"):
		return "MP3"
	case strings.Contains(joined, "alac"):
		return "ALAC"
	case strings.Contains(joined, "aac") || strings.Contains(joined, ".m4a"):
		return "AAC"
	case strings.Contains(joined, "wav"):
		return "PCM"
	default:
		return ""
	}
}

// OpenStreamReader resolves a loopback stream token to a lazy Range reader.
func (s *Service) OpenStreamReader(ctx context.Context, token string) (io.ReadSeekCloser, int64, string, error) {
	s.streamMu.Lock()
	entry, ok := s.streams[token]
	if ok && s.now().After(entry.ExpiresAt) {
		delete(s.streams, token)
		ok = false
	}
	s.streamMu.Unlock()
	if !ok {
		return nil, 0, "", ErrNotFound
	}
	reader, err := s.http.OpenRangeReader(ctx, entry.URL, entry.SizeBytes)
	if err != nil {
		return nil, 0, "", err
	}
	return reader, entry.SizeBytes, entry.MimeType, nil
}

func newStreamToken() (string, error) {
	var raw [16]byte
	if _, err := rand.Read(raw[:]); err != nil {
		return "", err
	}
	return hex.EncodeToString(raw[:]), nil
}

// Retry re-queues a failed/interrupted/canceled job from its stored selection.
func (s *Service) Retry(ctx context.Context, jobID string) (Job, error) {
	old, files, err := s.GetJob(ctx, jobID)
	if err != nil {
		return Job{}, err
	}
	if old.State != JobFailed && old.State != JobInterrupted && old.State != JobPartial && old.State != JobCanceled {
		return Job{}, fmt.Errorf("%w: job is not retryable", ErrUnsupported)
	}
	req := StartRequest{Identifier: old.Identifier, Transport: old.Transport, FileNames: append([]string(nil), old.Selection...), PinKind: old.PinKind, Seed: old.Seed}
	_ = files
	return s.StartDownload(ctx, req)
}

// Config returns the live archive configuration.
func (s *Service) Config() config.ArchiveConfig {
	if s == nil || s.cfg == nil {
		return config.DefaultConfig().Archive
	}
	cfg := s.cfg()
	cfg.AutoCacheMaxTotalBytes = s.effectiveAutoCacheMaxTotalBytes(cfg)
	return cfg
}

func (s *Service) importOne(ctx context.Context, job *Job, item Item, stageDir string, f File, rel string) error {
	report, err := s.library.IngestStaged(ctx, library.IngestRequest{
		TransferID: job.JobID, Origin: library.OriginArchiveOrg, OriginRef: item.Identifier,
		Provenance: library.ProvenanceHint{
			ProviderKind: "archive_org", ProviderName: "Internet Archive",
			Delivery: "archive", ReleaseTitle: item.Title,
		},
		Entries: []library.IngestEntry{{
			RelPath: rel, Meta: trackMetaForArchive(f), SourceKind: string(job.Transport),
			SourceID: item.Identifier, SourcePath: f.Name, Quality: f.Format,
			PinKind: pinKind(job.PinKind), ScopeType: "archive_org", ScopeID: item.Identifier,
		}},
	})
	if err != nil {
		return err
	}
	if len(report.Results) == 0 {
		return errors.New("archive: empty ingest report")
	}
	res := report.Results[0]
	if res.Status == "rejected" {
		return errors.New(res.Error)
	}
	for i := range job.Files {
		if job.Files[i].FileName != f.Name {
			continue
		}
		job.Files[i].State = FileImported
		if res.Status == "duplicate" {
			job.Files[i].State = FileDuplicate
		}
		job.Files[i].ContentID = res.ContentID
		job.Files[i].PinID = res.PinID
		job.Files[i].AbsPath = res.AbsPath
		job.Files[i].RelPath = res.RelPath
		job.Files[i].Seedable = f.Seedable
		job.Files[i].SeedabilityReason = f.SeedabilityReason
		job.Files[i].UpdatedAt = s.now()
		job.CompletedCount++
		job.BytesDone += f.SizeBytes
		return nil
	}
	return nil
}

func (s *Service) importExtracted(ctx context.Context, job *Job, item Item, stageDir string, files []ExtractedFile) error {
	entries := make([]library.IngestEntry, 0, len(files))
	for _, ex := range files {
		meta, matched := trackMetaForExtracted(ex, item)
		matchedFile := archiveFileForExtracted(item, ex.RelPath)
		entries = append(entries, library.IngestEntry{
			RelPath: filepath.Join("extracted", ex.RelPath), Meta: meta,
			SourceKind: string(job.Transport), SourceID: item.Identifier, SourcePath: ex.RelPath,
			Quality: ex.Format, PinKind: pinKind(job.PinKind), ScopeType: "archive_org", ScopeID: item.Identifier,
		})
		jf := JobFile{
			JobID: job.JobID, FileName: ex.RelPath, State: FilePending, Format: ex.Format,
			SizeBytes: ex.SizeBytes, Seedable: matched && matchedFile.Seedable, UpdatedAt: s.now(),
		}
		if matchedFile.Name != "" {
			jf.TorrentFileIndex = matchedFile.TorrentFileIndex
			jf.SeedabilityReason = matchedFile.SeedabilityReason
		}
		job.Files = append(job.Files, jf)
		job.FileCount = len(job.Files)
	}
	if len(entries) == 0 {
		return errors.New("archive: ZIP contained no usable media")
	}
	job.State = JobImporting
	job.UpdatedAt = s.now()
	_ = s.store.UpdateJob(ctx, *job)
	report, err := s.library.IngestStaged(ctx, library.IngestRequest{
		TransferID: job.JobID, Origin: library.OriginArchiveOrg, OriginRef: item.Identifier,
		Provenance: library.ProvenanceHint{
			ProviderKind: "archive_org", ProviderName: "Internet Archive",
			Delivery: "archive", ReleaseTitle: item.Title,
		},
		Entries: entries,
	})
	if err != nil {
		return err
	}
	for _, res := range report.Results {
		for i := range job.Files {
			if job.Files[i].FileName != strings.TrimPrefix(res.RelPath, "extracted/") &&
				strings.TrimPrefix(job.Files[i].FileName, "extracted/") != strings.TrimPrefix(res.RelPath, "extracted/") {
				continue
			}
			if res.Status == "rejected" {
				job.Files[i].State = FileFailed
				job.Files[i].ErrorCode = "import"
				job.Files[i].ErrorText = res.Error
				job.FailedCount++
				continue
			}
			job.Files[i].State = FileImported
			if res.Status == "duplicate" {
				job.Files[i].State = FileDuplicate
			}
			job.Files[i].ContentID = res.ContentID
			job.Files[i].PinID = res.PinID
			job.Files[i].AbsPath = res.AbsPath
			job.Files[i].RelPath = res.RelPath
			job.Files[i].UpdatedAt = s.now()
			job.CompletedCount++
			job.BytesDone += job.Files[i].SizeBytes
			break
		}
	}
	return nil
}

func pinKind(raw string) library.PinKind {
	switch strings.ToLower(strings.TrimSpace(raw)) {
	case "auto_cache":
		return library.PinAutoCache
	case "prefetch":
		return library.PinPrefetch
	default:
		return library.PinDeliberate
	}
}

func trackMetaForArchive(f File) library.TrackMeta {
	return library.TrackMeta{
		Artist: firstNonEmpty(f.Artist, f.AlbumArtist), AlbumArtist: firstNonEmpty(f.AlbumArtist, f.Artist),
		Album: f.Album, Title: firstNonEmpty(f.Title, trimMediaExt(path.Base(f.Name))),
		MIME: f.MimeType, TrackNo: f.TrackNo, DiscNo: f.DiscNo, Year: f.Year,
	}
}

func archiveFileForExtracted(item Item, rel string) File {
	base := path.Base(strings.ReplaceAll(rel, "\\", "/"))
	for _, f := range item.Files {
		if path.Base(strings.ReplaceAll(f.Name, "\\", "/")) == base {
			return f
		}
	}
	return File{}
}

func trackMetaForExtracted(ex ExtractedFile, item Item) (library.TrackMeta, bool) {
	base := path.Base(strings.ReplaceAll(ex.RelPath, "\\", "/"))
	for _, f := range item.Files {
		if path.Base(strings.ReplaceAll(f.Name, "\\", "/")) == base {
			return trackMetaForArchive(f), f.Seedable
		}
	}
	title := trimMediaExt(base)
	if title == "" {
		title = "Untitled"
	}
	return library.TrackMeta{
		Artist: item.Creator, AlbumArtist: item.Creator, Album: item.Title,
		Title: title, MIME: ex.MimeType,
	}, false
}

func trimMediaExt(name string) string {
	ext := strings.ToLower(path.Ext(name))
	switch ext {
	case ".flac", ".mp3", ".ogg", ".opus", ".m4a", ".aac", ".wav", ".alac", ".aiff", ".aif", ".wv", ".ape":
		return strings.TrimSuffix(name, path.Ext(name))
	default:
		return name
	}
}

func firstNonEmpty(values ...string) string {
	for _, v := range values {
		if s := strings.TrimSpace(v); s != "" {
			return s
		}
	}
	return ""
}

func (s *Service) executeTorrent(ctx context.Context, job *Job, item Item, stageDir string) {
	if s.torrent == nil || !item.Torrent.Valid || item.Torrent.InfoHash == "" {
		job.State = JobFailed
		job.ErrorCode = "torrent"
		job.ErrorText = "Archive torrent transport is unavailable."
		job.UpdatedAt = s.now()
		_ = s.store.UpdateJob(ctx, *job)
		s.emit(*job)
		return
	}
	job.State = JobFetching
	job.UpdatedAt = s.now()
	for _, name := range job.Selection {
		f, ok := fileByName(item, name)
		if !ok || f.TorrentFileIndex < 0 {
			markFileFailed(job, name, "torrent", "File is not present in the archive torrent.")
			continue
		}
		rel := safeStageName(f.Name)
		dest := filepath.Join(stageDir, rel)
		baseDone := job.BytesDone
		_, err := s.torrent.DownloadFile(ctx, item.Torrent.InfoHash, item.Torrent.Metainfo, item.Torrent.Trackers, f.TorrentFileIndex, dest,
			func(done, total uint64) {
				job.BytesDone = baseDone + int64(done)
				_ = s.store.UpdateJob(ctx, *job)
				s.emit(*job)
			})
		if err != nil {
			markFileFailed(job, name, "torrent", "Archive torrent download failed.")
			continue
		}
		if err := s.importOne(ctx, job, item, stageDir, f, rel); err != nil {
			markFileFailed(job, name, "import", "Library import failed.")
			continue
		}
	}
	s.seedIfEligible(ctx, job, item)
	finalizeJob(job, s.now())
	s.persistJobFiles(ctx, job)
	_ = s.store.UpdateJob(ctx, *job)
	s.emit(*job)
}

// zipURLForJob resolves the whole-ZIP artifact URL used by both ZIP transports.
func (s *Service) zipURLForJob(ctx context.Context, item Item, selected []string) string {
	if zipFile := fileByNameOrZip(item, selected); zipFile != "" {
		return s.provider.downloadURL(item.Identifier, zipFile)
	}
	if item.Zip.Available || item.Zip.Kind == "compress" {
		formats := append([]string(nil), item.Zip.Formats...)
		if plan, err := s.provider.PlanItem(ctx, item, nil, nil, ""); err == nil {
			for _, opt := range plan.Options {
				if opt.Kind == TransportHTTPZip {
					formats = opt.Formats
					break
				}
			}
		}
		return compressZipURL(s.provider.downloadURLBase(), item.Identifier, formats)
	}
	return ""
}

// executeZipRange fetches only the selected members of a remote ZIP (M31.1). It
// returns false when the caller must fall back to the whole-ZIP transport; a
// failure after a member was written is reported and returns true.
func (s *Service) executeZipRange(ctx context.Context, job *Job, item Item, stageDir string, eg config.ArchiveConfig, fail func(string, string)) bool {
	if !eg.ZipRangeEnabled {
		return false
	}
	zipURL := s.zipURLForJob(ctx, item, job.Selection)
	if zipURL == "" {
		return false
	}
	probe, err := s.http.Probe(ctx, zipURL)
	if err != nil || probe.Size == 0 || !probe.AcceptRanges {
		return false
	}
	opts := httpsource.RangeReaderOptions{
		BlockBytes:     int(eg.ZipRangeBlockBytes),
		CacheBytes:     int(eg.ZipRangeCacheBytes),
		ReadaheadBytes: int(eg.ZipRangeReadaheadBytes),
	}
	zr, err := OpenZipRange(ctx, s.http, zipURL, int64(probe.Size), opts, DefaultExtractOptions())
	if err != nil {
		s.logger.Debug("archive zip range unavailable", "event", "zip_range_fallback", "err", err)
		return false
	}
	defer func() { _ = zr.Close() }()

	selected := append([]string(nil), job.Selection...)
	if len(selected) == 0 {
		for _, member := range zr.Members() {
			selected = append(selected, member.Name)
		}
	}
	job.State = JobFetching
	job.UpdatedAt = s.now()
	_ = s.store.UpdateJob(ctx, *job)

	extracted := make([]ExtractedFile, 0, len(selected))
	for _, name := range selected {
		rel := strings.TrimPrefix(path.Clean(strings.ReplaceAll(name, "\\", "/")), "./")
		media, ok := zipMediaByExt[strings.ToLower(path.Ext(rel))]
		if !ok {
			continue
		}
		dst := filepath.Join(stageDir, "extracted", filepath.FromSlash(rel))
		member, ferr := zr.FetchMember(ctx, rel, dst)
		if ferr != nil {
			fail("zip_range", "Ranged ZIP member fetch failed.")
			return true
		}
		extracted = append(extracted, ExtractedFile{
			RelPath:   rel,
			AbsPath:   dst,
			Format:    media.format,
			MimeType:  media.mime,
			SizeBytes: member.SizeBytes,
		})
	}
	if len(extracted) == 0 {
		fail("zip_range", "No selected member was found in the archive.")
		return true
	}
	if ierr := s.importExtracted(ctx, job, item, stageDir, extracted); ierr != nil {
		fail("import", "Library import failed.")
		return true
	}
	s.seedIfEligible(ctx, job, item)
	job.State = JobCompleted
	job.BytesDone = job.TotalBytes
	job.UpdatedAt = s.now()
	job.FinishedAt = s.now()
	s.persistJobFiles(ctx, job)
	_ = s.store.UpdateJob(ctx, *job)
	s.emit(*job)
	return true
}
