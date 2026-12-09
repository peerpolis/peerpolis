package youtubesource

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"time"

	"github.com/lrstanley/go-ytdlp"
	"github.com/peerpolis/peerpolis/internal/config"
	"github.com/peerpolis/peerpolis/internal/indexer"
	"github.com/peerpolis/peerpolis/internal/library"
)

const (
	maxDownloadLogBytes    = 256 * 1024
	progressEmitInterval   = 250 * time.Millisecond
	defaultAudioFormatSort = "abr,asr"
)

func (s *Service) executeJob(ctx context.Context, jobID string) {
	job, ok, err := s.store.GetJob(ctx, jobID)
	if err != nil || !ok {
		return
	}
	if files, ferr := s.store.ListJobFiles(ctx, jobID); ferr == nil {
		job.Files = files
	}

	failJob := func(code, text string) {
		job.State = JobError
		job.Phase = PhaseDone
		job.ErrorCode = code
		job.ErrorText = redactText(text)
		job.UpdatedAt = s.now()
		job.FinishedAt = s.now()
		_ = s.store.UpdateJob(ctx, job)
		s.recordDownloadOutcome(false, 0)
		s.emit(job)
	}

	cap, err := s.requireReady(ctx)
	if err != nil {
		failJob(errorCodeFor(err), err.Error())
		return
	}
	if s.library == nil {
		failJob("library_unavailable", "Unified library service is unavailable.")
		return
	}

	cfg := s.currentConfig()
	timeout := time.Duration(cfg.DownloadTimeoutSeconds) * time.Second
	if timeout <= 0 {
		timeout = 300 * time.Second
	}
	jobCtx, cancel := context.WithTimeout(ctx, timeout)
	defer cancel()

	job.State = JobRunning
	job.Phase = PhaseResolving
	job.UpdatedAt = s.now()
	_ = s.store.UpdateJob(ctx, job)
	s.emit(job)

	stage, err := s.library.StageReserve(ctx, library.StageHint{
		TransferID: job.JobID,
		Name:       job.TargetID,
	})
	if err != nil {
		failJob("staging", "Could not reserve library staging directory.")
		return
	}
	job.StagingDir = stage.Dir
	_ = s.store.UpdateJob(ctx, job)
	defer func() { _ = os.RemoveAll(stage.Dir) }()

	// Pre-flight pin-budget check for auto_cache jobs.
	if strings.EqualFold(job.PinKind, string(library.PinAutoCache)) {
		if err := s.ensureAutoCacheCapacity(ctx, uint64(maxInt64(job.TotalBytes))); err != nil {
			failJob("auto_cache_full", err.Error())
			return
		}
	}

	var totalBytesDownloaded uint64
	for idx := range job.Files {
		if jobCtx.Err() != nil {
			if ctx.Err() != nil {
				s.markJobCanceled(context.Background(), &job)
			} else {
				failJob("timeout", "YouTube download job timed out.")
			}
			return
		}

		jf := &job.Files[idx]
		// Pre-flight library dedupe by video_id: if already present on disk, pin directly.
		if s.tryReuseExistingTrack(jobCtx, &job, jf) {
			continue
		}

		job.Phase = PhaseDownloading
		jf.State = FileDownloading
		jf.UpdatedAt = s.now()
		_ = s.store.UpsertJobFile(ctx, *jf)
		_ = s.store.UpdateJob(ctx, job)
		s.emit(job)

		dlRes, derr := s.downloadWithRetries(jobCtx, cap, cfg, &job, jf, stage.Dir)
		if derr != nil {
			if ctx.Err() != nil {
				s.markJobCanceled(context.Background(), &job)
				return
			}
			jf.State = FileFailed
			jf.ErrorCode = errorCodeFor(derr)
			jf.ErrorText = redactText(derr.Error())
			jf.UpdatedAt = s.now()
			job.FailedCount++
			_ = s.store.UpsertJobFile(ctx, *jf)
			continue
		}

		totalBytesDownloaded += uint64(maxInt64(dlRes.sizeBytes))
		job.Phase = PhaseImporting
		jf.State = FileImporting
		jf.UpdatedAt = s.now()
		_ = s.store.UpsertJobFile(ctx, *jf)
		_ = s.store.UpdateJob(ctx, job)
		s.emit(job)

		if ierr := s.ingestDownloadedFile(ctx, &job, jf, stage.Dir, dlRes); ierr != nil {
			jf.State = FileFailed
			jf.ErrorCode = "import"
			jf.ErrorText = redactText(ierr.Error())
			jf.UpdatedAt = s.now()
			job.FailedCount++
			_ = s.store.UpsertJobFile(ctx, *jf)
			continue
		}
	}

	if ctx.Err() != nil {
		s.markJobCanceled(context.Background(), &job)
		return
	}

	finalizeYouTubeJob(&job, s.now())
	for i := range job.Files {
		_ = s.store.UpsertJobFile(context.Background(), job.Files[i])
	}
	_ = s.store.UpdateJob(context.Background(), job)
	s.recordDownloadOutcome(job.State == JobReady || job.State == JobPartial, totalBytesDownloaded)
	s.emit(job)
}

func (s *Service) tryReuseExistingTrack(ctx context.Context, job *Job, jf *JobFile) bool {
	if s.store == nil || s.library == nil {
		return false
	}
	contentID, ok, err := s.store.FindContentByVideoID(ctx, jf.VideoID)
	if err != nil || !ok || contentID == "" {
		return false
	}
	it, abs, present, rerr := s.library.Resolve(ctx, library.Key{ContentID: contentID})
	if rerr != nil || it == nil || !present {
		return false
	}
	scopeID := jf.VideoID
	if job.TargetKind == "album" && job.TargetID != "" {
		scopeID = job.TargetID
	}
	pins, perr := s.library.Pin(ctx, []library.PinRequest{{
		Key:       library.Key{ContentID: it.ContentID},
		PinKind:   normalizePinKind(job.PinKind),
		ScopeType: string(library.OriginYouTubeMusic),
		ScopeID:   scopeID,
	}})
	if perr != nil || len(pins) != 1 || !pins[0].OK {
		return false
	}
	jf.State = FileDuplicate
	jf.ContentID = it.ContentID
	jf.PiecesRoot = append([]byte(nil), it.PiecesRoot...)
	jf.RelPath = it.RelPath
	jf.AbsPath = abs
	jf.PinID = pins[0].PinID
	jf.SizeBytes = it.SizeBytes
	jf.BytesDone = it.SizeBytes
	jf.MimeType = it.MIMEType
	jf.SeedState = resolveSeedState(job.Seed, len(it.PiecesRoot) == 32)
	jf.UpdatedAt = s.now()
	job.CompletedCount++
	job.BytesDone += it.SizeBytes
	job.TotalBytes += it.SizeBytes
	_ = s.store.UpsertJobFile(ctx, *jf)
	return true
}

type downloadedArtifact struct {
	relPath    string
	absPath    string
	sizeBytes  int64
	mimeType   string
	format     string
	piecesRoot []byte
	meta       library.TrackMeta
}

func (s *Service) downloadWithRetries(
	ctx context.Context,
	cap Capability,
	cfg config.YouTubeConfig,
	job *Job,
	jf *JobFile,
	stageDir string,
) (downloadedArtifact, error) {
	var lastErr error
	for attempt := 0; attempt < 3; attempt++ {
		if ctx.Err() != nil {
			return downloadedArtifact{}, ctx.Err()
		}
		if attempt > 0 {
			job.Attempts++
			_ = s.store.UpdateJob(ctx, *job)
			backoff := time.Duration(attempt*2) * time.Second
			select {
			case <-ctx.Done():
				return downloadedArtifact{}, ctx.Err()
			case <-time.After(backoff):
			}
		}
		res, err := s.downloadSingleTrack(ctx, cap, cfg, job, jf, stageDir)
		if err == nil {
			return res, nil
		}
		lastErr = err
		if !isRetryableDownloadError(err) {
			break
		}
	}
	return downloadedArtifact{}, lastErr
}

func (s *Service) downloadSingleTrack(
	ctx context.Context,
	cap Capability,
	cfg config.YouTubeConfig,
	job *Job,
	jf *JobFile,
	stageDir string,
) (downloadedArtifact, error) {
	if err := s.waitRateLimit(ctx); err != nil {
		return downloadedArtifact{}, err
	}

	trackDir := filepath.Join(stageDir, jf.VideoID)
	if err := os.MkdirAll(trackDir, 0o750); err != nil {
		return downloadedArtifact{}, fmt.Errorf("create track staging dir: %w", err)
	}

	outputTemplate := filepath.Join(trackDir, "%(id)s.%(ext)s")
	selector := formatSelectorFor(job.FormatPref, cap.FFmpegAvailable && cfg.AllowRemux)
	maxBytes := cfg.MaxFileBytes
	if maxBytes == 0 {
		maxBytes = config.DefaultYouTubeMaxFileBytes
	}

	cmd := ytdlp.New().
		SetExecutable(cap.YtDlpPath).
		SetWorkDir(trackDir).
		SetSeparateProcessGroup(true).
		SetCancelMaxWait(3 * time.Second).
		NoPlaylist().
		Format(selector).
		FormatSort(defaultAudioFormatSort).
		Output(outputTemplate).
		WriteInfoJSON().
		Continue().
		NoOverwrites().
		NoColors().
		Newline().
		SocketTimeout(30).
		MaxFileSize(fmt.Sprintf("%d", maxBytes))

	// Core M29: attach the configured cookie file (never logged) for age/consent
	// restricted content and renewed sessions.
	s.applyAuth(cmd)

	if cap.FFmpegAvailable && cap.FFmpegPath != "" {
		cmd.FFmpegLocation(filepath.Dir(cap.FFmpegPath))
		if cfg.AllowRemux {
			switch strings.ToLower(strings.TrimSpace(job.FormatPref)) {
			case "opus", "m4a_or_opus", "":
				cmd.ExtractAudio().AudioFormat("opus").AudioQuality("0")
			case "m4a":
				cmd.ExtractAudio().AudioFormat("m4a").AudioQuality("0")
			}
		}
	}

	var mu sync.Mutex
	var lastEmit time.Time
	baseBytes := job.BytesDone
	cmd.ProgressFunc(progressEmitInterval, func(p ytdlp.ProgressUpdate) {
		mu.Lock()
		defer mu.Unlock()
		if p.TotalBytes > 0 && int64(p.TotalBytes) > jf.SizeBytes {
			jf.SizeBytes = int64(p.TotalBytes)
		}
		if p.DownloadedBytes > 0 && int64(p.DownloadedBytes) > jf.BytesDone {
			jf.BytesDone = int64(p.DownloadedBytes)
		}
		job.BytesDone = baseBytes + jf.BytesDone
		if jf.SizeBytes > 0 && job.TotalBytes < baseBytes+jf.SizeBytes {
			job.TotalBytes = baseBytes + jf.SizeBytes
		}
		now := s.now()
		if now.Sub(lastEmit) >= progressEmitInterval {
			lastEmit = now
			job.UpdatedAt = now
			s.emit(*job)
		}
	})

	runCtx, cancel := context.WithCancel(ctx)
	defer cancel()
	logBytes := 0
	cmd.LogFunc(func(l *ytdlp.ResultLog) {
		if l == nil {
			return
		}
		logBytes += len(l.Line) + 1
		if logBytes > maxDownloadLogBytes*4 {
			// Guard against pathological log spam, while still permitting normal progress output.
			cancel()
		}
	})

	watchURL := "https://www.youtube.com/watch?v=" + jf.VideoID
	res, err := cmd.Run(runCtx, watchURL)
	if err != nil {
		return downloadedArtifact{}, s.classifyCommandError(ctx, runCtx, res, err)
	}

	job.Phase = PhaseVerifying
	jf.State = FileVerifying
	jf.UpdatedAt = s.now()
	s.emit(*job)

	mediaRel, mediaAbs, infoJSONPath, ferr := locateStagedMedia(stageDir, trackDir)
	if ferr != nil {
		return downloadedArtifact{}, ferr
	}

	st, serr := os.Stat(mediaAbs)
	if serr != nil || !st.Mode().IsRegular() {
		return downloadedArtifact{}, fmt.Errorf("%w: staged media missing", ErrUpstream)
	}
	if st.Size() == 0 {
		return downloadedArtifact{}, fmt.Errorf("%w: downloaded empty file", ErrUpstream)
	}
	if uint64(st.Size()) > maxBytes {
		return downloadedArtifact{}, fmt.Errorf("%w: %d bytes exceeds max_file_bytes %d", ErrTooLarge, st.Size(), maxBytes)
	}

	detectedMIME, sniffErr := sniffAudioContainer(mediaAbs)
	if sniffErr != nil {
		return downloadedArtifact{}, sniffErr
	}

	// Merge metadata: embedded tags -> .info.json -> caller hints.
	meta := indexer.ExtractMediaMetadata(mediaAbs)
	if detectedMIME != "" && (meta.MimeType == "" || meta.MimeType == "application/octet-stream") {
		meta.MimeType = detectedMIME
	}
	if infoJSONPath != "" {
		applyInfoJSONMeta(&meta, infoJSONPath)
		_ = os.Remove(infoJSONPath)
	}
	trackMeta := library.TrackMetaFromTags(meta.Tags, mediaRel, meta.MimeType)
	mergeJobFileHint(&trackMeta, jf)

	piecesRoot, perr := indexer.ComputeFilePiecesRoot(ctx, mediaAbs)
	if perr != nil {
		return downloadedArtifact{}, fmt.Errorf("hash pieces_root: %w", perr)
	}

	ext := strings.TrimPrefix(strings.ToLower(filepath.Ext(mediaAbs)), ".")
	if ext == "" {
		ext = job.FormatPref
	}

	return downloadedArtifact{
		relPath:    mediaRel,
		absPath:    mediaAbs,
		sizeBytes:  st.Size(),
		mimeType:   trackMeta.MIME,
		format:     ext,
		piecesRoot: piecesRoot,
		meta:       trackMeta,
	}, nil
}

func (s *Service) ingestDownloadedFile(
	ctx context.Context,
	job *Job,
	jf *JobFile,
	_ string,
	art downloadedArtifact,
) error {
	scopeID := jf.VideoID
	if job.TargetKind == "album" && job.TargetID != "" {
		scopeID = job.TargetID
	}
	originRef := jf.VideoID
	if job.TargetKind == "album" && job.TargetID != "" {
		originRef = job.TargetID
	}

	report, err := s.library.IngestStaged(ctx, library.IngestRequest{
		TransferID: job.JobID,
		Origin:     library.OriginYouTubeMusic,
		OriginRef:  originRef,
		Entries: []library.IngestEntry{{
			RelPath:    art.relPath,
			Meta:       art.meta,
			SourceKind: string(library.OriginYouTubeMusic),
			SourceID:   jf.VideoID,
			SourcePath: filepath.Base(art.relPath),
			Quality:    art.format,
			PinKind:    normalizePinKind(job.PinKind),
			ScopeType:  string(library.OriginYouTubeMusic),
			ScopeID:    scopeID,
			PiecesRoot: art.piecesRoot,
		}},
	})
	if err != nil {
		return err
	}
	if len(report.Results) != 1 {
		return errors.New("youtube: empty library ingest report")
	}
	res := report.Results[0]
	if res.Status == "rejected" {
		return errors.New(res.Error)
	}

	jf.State = FileImported
	if res.Status == "duplicate" {
		jf.State = FileDuplicate
	}
	jf.ContentID = res.ContentID
	jf.PiecesRoot = append([]byte(nil), art.piecesRoot...)
	jf.PinID = res.PinID
	jf.AbsPath = res.AbsPath
	jf.RelPath = res.RelPath
	jf.SizeBytes = art.sizeBytes
	jf.BytesDone = art.sizeBytes
	jf.Format = art.format
	jf.MimeType = art.mimeType
	jf.SeedState = resolveSeedState(job.Seed, len(art.piecesRoot) == 32)
	jf.UpdatedAt = s.now()

	job.CompletedCount++
	if job.BytesDone < art.sizeBytes {
		job.BytesDone = art.sizeBytes
	}
	if job.TotalBytes < job.BytesDone {
		job.TotalBytes = job.BytesDone
	}
	_ = s.store.UpsertJobFile(ctx, *jf)
	return nil
}

func locateStagedMedia(stageDir, trackDir string) (relPath, absPath, infoJSON string, err error) {
	realStage, err := filepath.EvalSymlinks(stageDir)
	if err != nil {
		return "", "", "", fmt.Errorf("resolve staging root: %w", err)
	}
	entries, err := os.ReadDir(trackDir)
	if err != nil {
		return "", "", "", fmt.Errorf("read track staging dir: %w", err)
	}
	for _, entry := range entries {
		name := entry.Name()
		full := filepath.Join(trackDir, name)
		linfo, lerr := os.Lstat(full)
		if lerr != nil {
			continue
		}
		if linfo.Mode()&os.ModeSymlink != 0 {
			return "", "", "", fmt.Errorf("%w: symlink escapes staging root", ErrInvalidInput)
		}
		if !linfo.Mode().IsRegular() {
			continue
		}
		realFile, rerr := filepath.EvalSymlinks(full)
		if rerr != nil || !isWithinDir(realFile, realStage) {
			return "", "", "", fmt.Errorf("%w: staged file escapes staging root", ErrInvalidInput)
		}
		lower := strings.ToLower(name)
		switch {
		case strings.HasSuffix(lower, ".info.json"):
			infoJSON = full
		case strings.HasSuffix(lower, ".part"), strings.HasSuffix(lower, ".ytdl"), strings.HasSuffix(lower, ".tmp"):
			continue
		default:
			if absPath == "" {
				absPath = full
				rel, relErr := filepath.Rel(stageDir, full)
				if relErr != nil {
					return "", "", "", relErr
				}
				relPath = filepath.ToSlash(rel)
			}
		}
	}
	if absPath == "" {
		return "", "", infoJSON, fmt.Errorf("%w: yt-dlp produced no audio file", ErrUpstream)
	}
	return relPath, absPath, infoJSON, nil
}

func isWithinDir(target, base string) bool {
	rel, err := filepath.Rel(base, target)
	if err != nil {
		return false
	}
	return rel != "." && rel != ".." && !strings.HasPrefix(rel, ".."+string(filepath.Separator))
}

func sniffAudioContainer(path string) (string, error) {
	f, err := os.Open(path)
	if err != nil {
		return "", err
	}
	defer func() { _ = f.Close() }()

	var hdr [64]byte
	n, err := io.ReadFull(f, hdr[:])
	if err != nil && !errors.Is(err, io.EOF) && !errors.Is(err, io.ErrUnexpectedEOF) {
		return "", err
	}
	b := hdr[:n]
	trimmed := bytes.TrimSpace(b)
	if bytes.HasPrefix(bytes.ToLower(trimmed), []byte("<!doctype")) ||
		bytes.HasPrefix(bytes.ToLower(trimmed), []byte("<html")) ||
		bytes.HasPrefix(trimmed, []byte("{")) {
		return "", fmt.Errorf("%w: upstream returned non-media text payload", ErrUnsupported)
	}

	switch {
	case len(b) >= 4 && string(b[:4]) == "fLaC":
		return "audio/flac", nil
	case len(b) >= 4 && string(b[:4]) == "OggS":
		if bytes.Contains(b, []byte("OpusHead")) {
			return "audio/opus", nil
		}
		return "audio/ogg", nil
	case len(b) >= 8 && string(b[4:8]) == "ftyp":
		return "audio/mp4", nil
	case len(b) >= 4 && b[0] == 0x1A && b[1] == 0x45 && b[2] == 0xDF && b[3] == 0xA3:
		return "audio/webm", nil
	case len(b) >= 3 && string(b[:3]) == "ID3":
		return "audio/mpeg", nil
	case len(b) >= 2 && b[0] == 0xFF && (b[1]&0xE0) == 0xE0:
		return "audio/mpeg", nil
	case len(b) >= 12 && string(b[:4]) == "RIFF" && string(b[8:12]) == "WAVE":
		return "audio/wav", nil
	}

	ext := strings.ToLower(filepath.Ext(path))
	switch ext {
	case ".m4a", ".mp4":
		return "audio/mp4", nil
	case ".opus":
		return "audio/opus", nil
	case ".ogg":
		return "audio/ogg", nil
	case ".webm":
		return "audio/webm", nil
	case ".mp3":
		return "audio/mpeg", nil
	case ".flac":
		return "audio/flac", nil
	}
	return "", fmt.Errorf("%w: unrecognized media container", ErrUpstream)
}

func applyInfoJSONMeta(meta *indexer.MediaMetadata, infoJSONPath string) {
	if meta == nil {
		return
	}
	if meta.Tags == nil {
		meta.Tags = make(map[string]string)
	}
	raw, err := os.ReadFile(infoJSONPath)
	if err != nil || len(raw) > 2<<20 {
		return
	}
	var info ytdlp.ExtractedInfo
	if err := json.Unmarshal(raw, &info); err != nil {
		return
	}
	cand, ok := candidateFromExtracted(&info)
	if !ok {
		return
	}
	setIfEmpty := func(k, v string) {
		if strings.TrimSpace(meta.Tags[k]) == "" && strings.TrimSpace(v) != "" {
			meta.Tags[k] = strings.TrimSpace(v)
		}
	}
	setIfEmpty("title", cand.Title)
	setIfEmpty("artist", cand.Artist)
	setIfEmpty("album", cand.Album)
	if len(info.AlbumArtists) > 0 {
		setIfEmpty("album_artist", strings.Join(info.AlbumArtists, ", "))
	} else if info.AlbumArtist != nil {
		setIfEmpty("album_artist", *info.AlbumArtist)
	}
	if cand.TrackNo > 0 {
		setIfEmpty("track", fmt.Sprintf("%d", cand.TrackNo))
	}
	if cand.DiscNo > 0 {
		setIfEmpty("disc", fmt.Sprintf("%d", cand.DiscNo))
	}
	if cand.Year > 0 {
		setIfEmpty("year", fmt.Sprintf("%d", cand.Year))
	}
}

func mergeJobFileHint(meta *library.TrackMeta, jf *JobFile) {
	if meta == nil || jf == nil {
		return
	}
	if strings.TrimSpace(jf.Title) != "" {
		meta.Title = strings.TrimSpace(jf.Title)
	}
	if strings.TrimSpace(jf.Artist) != "" {
		meta.Artist = strings.TrimSpace(jf.Artist)
	}
	if strings.TrimSpace(jf.Album) != "" {
		meta.Album = strings.TrimSpace(jf.Album)
	}
	if strings.TrimSpace(meta.AlbumArtist) == "" && strings.TrimSpace(meta.Artist) != "" {
		meta.AlbumArtist = meta.Artist
	}
	if jf.TrackNo > 0 {
		meta.TrackNo = jf.TrackNo
	}
	if jf.DiscNo > 0 {
		meta.DiscNo = jf.DiscNo
	}
	if jf.Year > 0 {
		meta.Year = jf.Year
	}
}

func formatSelectorFor(pref string, remuxOpus bool) string {
	switch strings.ToLower(strings.TrimSpace(pref)) {
	case "opus", "":
		return "bestaudio[acodec^=opus]/bestaudio[ext=webm]/bestaudio[ext=m4a]/bestaudio"
	case "m4a":
		return "bestaudio[ext=m4a]/bestaudio[acodec^=mp4a]/bestaudio[acodec^=aac]/bestaudio"
	case "bestaudio":
		return "bestaudio"
	default: // m4a_or_opus legacy compatibility
		if remuxOpus {
			return "bestaudio[acodec^=opus]/bestaudio[ext=m4a]/bestaudio[ext=webm]/bestaudio"
		}
		return "bestaudio[ext=m4a]/bestaudio[acodec^=opus]/bestaudio[ext=webm]/bestaudio"
	}
}

func resolveSeedState(seedEnabled bool, hasPiecesRoot bool) string {
	if !seedEnabled {
		return "disabled"
	}
	if hasPiecesRoot {
		return "library_ready"
	}
	return "library_only"
}

func finalizeYouTubeJob(job *Job, now time.Time) {
	if job == nil {
		return
	}
	if job.FailedCount > 0 {
		if job.CompletedCount > 0 {
			job.State = JobPartial
		} else {
			job.State = JobError
		}
	} else {
		job.State = JobReady
	}
	job.Phase = PhaseDone
	if !job.Seed {
		job.SeedState = "disabled"
	} else if job.CompletedCount > 0 {
		job.SeedState = "library_ready"
	} else {
		job.SeedState = "disabled"
	}
	job.UpdatedAt = now
	job.FinishedAt = now
}

func normalizePinKind(raw string) library.PinKind {
	switch strings.ToLower(strings.TrimSpace(raw)) {
	case string(library.PinAutoCache):
		return library.PinAutoCache
	case string(library.PinPrefetch):
		return library.PinPrefetch
	default:
		return library.PinDeliberate
	}
}

func isRetryableDownloadError(err error) bool {
	return errors.Is(err, ErrRateLimited) || errors.Is(err, ErrUpstream)
}

func (s *Service) markJobCanceled(ctx context.Context, job *Job) {
	now := s.now()
	job.State = JobCanceled
	job.Phase = PhaseDone
	job.UpdatedAt = now
	job.FinishedAt = now
	for i := range job.Files {
		if job.Files[i].State == FilePending || job.Files[i].State == FileDownloading || job.Files[i].State == FileVerifying {
			job.Files[i].State = FileCanceled
			job.Files[i].UpdatedAt = now
			_ = s.store.UpsertJobFile(ctx, job.Files[i])
		}
	}
	_ = s.store.UpdateJob(ctx, *job)
	s.emit(*job)
}
