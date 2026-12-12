package youtubesource

import (
	"context"
	"crypto/rand"
	"encoding/hex"
	"errors"
	"fmt"
	"io"
	"math"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"time"

	"github.com/lrstanley/go-ytdlp"

	"github.com/peerpolis/peerpolis/internal/httpsource"
	"github.com/peerpolis/peerpolis/internal/library"
)

const (
	defaultStreamURLExpiry = 4 * time.Hour
	streamRefreshSlack     = 2 * time.Minute
)

type streamSession struct {
	videoID         string
	formatPref      string
	localPath       string
	streamURL       string
	sizeBytes       int64
	mimeType        string
	tokenExpiresAt  time.Time
	sourceExpiresAt time.Time
	refreshMu       sync.Mutex
	// growing marks a staging file still being written by a YouTube download;
	// OpenStreamReader serves bytes as they arrive.
	growing bool
	jobID   string
}

// SetStreamBaseURL configures the loopback HTTP base URL (http://127.0.0.1:PORT).
func (s *Service) SetStreamBaseURL(base string) {
	if s != nil {
		s.streamBaseURL = strings.TrimRight(strings.TrimSpace(base), "/")
	}
}

// OpenStream returns a short-lived loopback Range URL for playing video_id.
// Library-held items play directly from disk; remote items are proxied through
// httpsource.Client with transparent URL-expiry refresh and zero upstream URL
// exposure to callers.
func (s *Service) OpenStream(ctx context.Context, req OpenStreamRequest) (OpenStreamResult, error) {
	cap, err := s.requireReady(ctx)
	if err != nil {
		return OpenStreamResult{}, err
	}
	vid, err := ValidateVideoID(req.VideoID)
	if err != nil {
		return OpenStreamResult{}, err
	}
	if strings.TrimSpace(s.streamBaseURL) == "" {
		return OpenStreamResult{}, fmt.Errorf("%w: HTTP stream server is unavailable", ErrStreamExpired)
	}

	cfg := s.currentConfig()
	ttl := time.Duration(cfg.StreamURLTTLSeconds) * time.Second
	if ttl <= 0 {
		ttl = 30 * time.Minute
	}
	tokenExpires := s.now().Add(ttl)

	// 1. Library-first fast path: zero upstream calls.
	if s.store != nil && s.library != nil {
		if cid, ok, ferr := s.store.FindContentByVideoID(ctx, vid); ferr == nil && ok && cid != "" {
			if it, abs, present, rerr := s.library.Resolve(ctx, libraryKeyContent(cid)); rerr == nil && it != nil && present {
				token, terr := newStreamToken()
				if terr != nil {
					return OpenStreamResult{}, terr
				}
				s.putStreamSession(token, &streamSession{
					videoID:        vid,
					localPath:      abs,
					sizeBytes:      it.SizeBytes,
					mimeType:       it.MIMEType,
					tokenExpiresAt: tokenExpires,
				})
				return OpenStreamResult{
					StreamURL:         s.streamBaseURL + "/stream/youtube/" + token,
					TransferID:        "youtube-library:" + vid,
					MimeType:          it.MIMEType,
					SizeBytes:         it.SizeBytes,
					ExpiresAt:         tokenExpires,
					ServedFromLibrary: true,
					LibraryContentID:  it.ContentID,
					LibraryPath:       abs,
					Codec:             it.Codec,
					BitrateKbps:       it.BitrateKbps,
					SampleRateHz:      it.SampleRateHz,
					BitDepth:          it.BitDepth,
					Channels:          it.Channels,
				}, nil
			}
		}
	}

	if !cfg.StreamProxyEnabled || s.http == nil {
		return OpenStreamResult{}, fmt.Errorf("%w: stream proxy is disabled", ErrStreamExpired)
	}

	formatPref := strings.TrimSpace(req.PreferredFormat)
	if formatPref == "" {
		formatPref = cfg.PreferredFormat
	}
	resolved, err := s.resolveDirectStream(ctx, cap.YtDlpPath, vid, formatPref)
	if err != nil {
		return OpenStreamResult{}, err
	}

	// Validate upstream URL via httpsource (SSRF & allowlist) before issuing loopback token.
	if _, perr := s.http.Probe(ctx, resolved.url); perr != nil {
		// A policy refusal (SSRF/loopback/private host) must never fall back to a
		// download: it is a security decision, not a CDN quirk.
		if errors.Is(perr, httpsource.ErrPolicyDenied) ||
			!strings.HasPrefix(strings.ToLower(strings.TrimSpace(resolved.url)), "https://") {
			return OpenStreamResult{}, fmt.Errorf("%w: upstream stream probe failed: %s", ErrStreamExpired, redactText(perr.Error()))
		}
		// YouTube's media CDN can reject the daemon's Go HTTP client (TLS/client
		// fingerprint) while yt-dlp's own downloader succeeds. Fall back to a real
		// yt-dlp download and serve the resulting local file instead of surfacing a
		// misleading "stream URL expired".
		if fb, ferr := s.openStreamFromDownload(ctx, req, vid, formatPref, tokenExpires); ferr == nil {
			s.logger.Info("youtube stream served from download fallback",
				"event", "youtube_stream_download_fallback", "video_id", vid)
			return fb, nil
		}
		return OpenStreamResult{}, fmt.Errorf("%w: upstream stream probe failed: %s", ErrStreamExpired, redactText(perr.Error()))
	}

	token, err := newStreamToken()
	if err != nil {
		return OpenStreamResult{}, err
	}
	s.putStreamSession(token, &streamSession{
		videoID:         vid,
		formatPref:      formatPref,
		streamURL:       resolved.url,
		sizeBytes:       resolved.sizeBytes,
		mimeType:        resolved.mimeType,
		tokenExpiresAt:  tokenExpires,
		sourceExpiresAt: resolved.expiresAt,
	})

	var jobID string
	if req.TriggerAutoCache && cfg.AutoCacheEnabled {
		if job, _, jerr := s.StartDownload(ctx, StartRequest{
			VideoID:       vid,
			FormatPref:    formatPref,
			PinKind:       "auto_cache",
			MetadataHints: []TrackHint{req.MetadataHint},
		}); jerr == nil {
			jobID = job.JobID
		}
	}

	return OpenStreamResult{
		StreamURL:    s.streamBaseURL + "/stream/youtube/" + token,
		TransferID:   "youtube-stream:" + token,
		JobID:        jobID,
		MimeType:     resolved.mimeType,
		SizeBytes:    resolved.sizeBytes,
		ExpiresAt:    tokenExpires,
		Codec:        resolved.codec,
		BitrateKbps:  resolved.bitrateKbps,
		SampleRateHz: resolved.sampleRateHz,
		Channels:     resolved.channels,
	}, nil
}

// openStreamFromDownload is the robustness path for YouTube media CDNs that
// reject the daemon's HTTP client: download the track with yt-dlp (the same
// pipeline used by explicit downloads), wait for the library import, and serve
// the local file. Slower to first byte, but playable and seekable.
func (s *Service) openStreamFromDownload(ctx context.Context, req OpenStreamRequest, vid, formatPref string, tokenExpires time.Time) (OpenStreamResult, error) {
	job, _, err := s.StartDownload(ctx, StartRequest{
		VideoID:       vid,
		FormatPref:    formatPref,
		PinKind:       string(library.PinPrefetch),
		MetadataHints: []TrackHint{req.MetadataHint},
	})
	if err != nil {
		return OpenStreamResult{}, err
	}
	ticker := time.NewTicker(100 * time.Millisecond)
	defer ticker.Stop()
	for {
		select {
		case <-ctx.Done():
			return OpenStreamResult{}, fmt.Errorf("%w: download fallback did not finish", ErrTimeout)
		case <-ticker.C:
		}
		current, ok, jerr := s.store.GetJob(ctx, job.JobID)
		if jerr != nil || !ok {
			continue
		}
		switch current.State {
		case JobError, JobCanceled, JobInterrupted:
			return OpenStreamResult{}, fmt.Errorf("%w: download fallback failed: %s", ErrUpstream, redactText(current.ErrorText))
		case JobQueued, JobRunning:
			// Start playback as soon as the first bytes hit the staging file
			// instead of waiting for the whole download and library import.
			if current.TotalBytes > 0 {
				if path, mime, found := findStagingMedia(current.StagingDir); found {
					token, terr := newStreamToken()
					if terr != nil {
						return OpenStreamResult{}, terr
					}
					s.putStreamSession(token, &streamSession{
						videoID:        vid,
						localPath:      path,
						sizeBytes:      current.TotalBytes,
						mimeType:       mime,
						tokenExpiresAt: tokenExpires,
						growing:        true,
						jobID:          job.JobID,
					})
					return OpenStreamResult{
						StreamURL:  s.streamBaseURL + "/stream/youtube/" + token,
						TransferID: "youtube-download:" + job.JobID,
						JobID:      job.JobID,
						MimeType:   mime,
						SizeBytes:  current.TotalBytes,
						ExpiresAt:  tokenExpires,
					}, nil
				}
			}
		case JobReady:
			if cid, found, ferr := s.store.FindContentByVideoID(ctx, vid); ferr == nil && found && cid != "" {
				if it, abs, present, rerr := s.library.Resolve(ctx, libraryKeyContent(cid)); rerr == nil && it != nil && present {
					token, terr := newStreamToken()
					if terr != nil {
						return OpenStreamResult{}, terr
					}
					s.putStreamSession(token, &streamSession{
						videoID:        vid,
						localPath:      abs,
						sizeBytes:      it.SizeBytes,
						mimeType:       it.MIMEType,
						tokenExpiresAt: tokenExpires,
					})
					return OpenStreamResult{
						StreamURL:         s.streamBaseURL + "/stream/youtube/" + token,
						TransferID:        "youtube-download:" + job.JobID,
						JobID:             job.JobID,
						MimeType:          it.MIMEType,
						SizeBytes:         it.SizeBytes,
						ExpiresAt:         tokenExpires,
						ServedFromLibrary: true,
						LibraryContentID:  it.ContentID,
						LibraryPath:       abs,
						Codec:             it.Codec,
						BitrateKbps:       it.BitrateKbps,
						SampleRateHz:      it.SampleRateHz,
						BitDepth:          it.BitDepth,
						Channels:          it.Channels,
					}, nil
				}
			}
			return OpenStreamResult{}, fmt.Errorf("%w: download finished without a resolvable library file", ErrStreamExpired)
		}
	}
}

// OpenStreamReader resolves a loopback token into an io.ReadSeekCloser for HTTPStreamServer.
func (s *Service) OpenStreamReader(ctx context.Context, token string) (io.ReadSeekCloser, int64, string, error) {
	sess := s.getStreamSession(token)
	if sess == nil {
		return nil, 0, "", ErrNotFound
	}
	if sess.localPath != "" {
		if sess.growing {
			return s.openGrowingStreamReader(ctx, sess)
		}
		f, err := os.Open(sess.localPath)
		if err != nil {
			return nil, 0, "", err
		}
		st, serr := f.Stat()
		if serr != nil {
			_ = f.Close()
			return nil, 0, "", serr
		}
		return f, st.Size(), sess.mimeType, nil
	}

	if s.http == nil {
		return nil, 0, "", ErrStreamExpired
	}

	sess.refreshMu.Lock()
	needRefresh := sess.streamURL == "" || s.now().After(sess.sourceExpiresAt.Add(-streamRefreshSlack))
	if needRefresh {
		_ = s.refreshSessionLocked(ctx, sess)
	}
	rawURL := sess.streamURL
	size := sess.sizeBytes
	mimeType := sess.mimeType
	sess.refreshMu.Unlock()

	reader, err := s.http.OpenRangeReader(ctx, rawURL, size)
	if err != nil {
		return nil, 0, "", err
	}
	return &refreshingRangeReader{
		ctx:     ctx,
		svc:     s,
		sess:    sess,
		current: reader,
	}, size, mimeType, nil
}

type resolvedDirectStream struct {
	url          string
	sizeBytes    int64
	mimeType     string
	codec        string
	bitrateKbps  uint32
	sampleRateHz uint32
	channels     uint32
	expiresAt    time.Time
}

func (s *Service) resolveDirectStream(ctx context.Context, ytPath, videoID, formatPref string) (resolvedDirectStream, error) {
	if err := s.waitRateLimit(ctx); err != nil {
		return resolvedDirectStream{}, err
	}
	selector := formatSelectorFor(formatPref, false)
	watchURL := "https://www.youtube.com/watch?v=" + videoID

	cmd := ytdlp.New().
		SetExecutable(ytPath).
		SetSeparateProcessGroup(true).
		SetCancelMaxWait(3 * time.Second).
		NoPlaylist().
		SkipDownload().
		DumpSingleJSON().
		Format(selector).
		FormatSort(defaultAudioFormatSort).
		NoWarnings().
		NoColors().
		SocketTimeout(15)
	// Core M29: attach the configured cookie file (never logged) for age/consent
	// restricted content and renewed sessions.
	s.applyAuth(cmd)
	res, err := cmd.Run(ctx, watchURL)
	if err != nil {
		return resolvedDirectStream{}, s.classifyCommandError(ctx, ctx, res, err)
	}
	infos, perr := parseExtractedOutputs(res)
	if perr != nil || len(infos) == 0 {
		return resolvedDirectStream{}, fmt.Errorf("%w: no playable stream metadata", ErrStreamExpired)
	}
	info := infos[0]
	if isRejectedLiveOrAvailability(info) {
		return resolvedDirectStream{}, ErrRestricted
	}

	var streamURL string
	var sizeBytes int64
	var mimeType string
	var codec string
	var bitrateKbps uint32
	var sampleRateHz uint32
	var channels uint32

	if info.URL != nil && strings.TrimSpace(*info.URL) != "" {
		streamURL = strings.TrimSpace(*info.URL)
	}
	if len(info.RequestedFormats) > 0 && info.RequestedFormats[0] != nil {
		rf := info.RequestedFormats[0]
		if strings.TrimSpace(rf.URL) != "" {
			streamURL = strings.TrimSpace(rf.URL)
		}
		if rf.FileSize != nil && *rf.FileSize > 0 {
			sizeBytes = int64(*rf.FileSize)
		} else if rf.FileSizeApprox != nil && *rf.FileSizeApprox > 0 {
			sizeBytes = int64(*rf.FileSizeApprox)
		}
		if rf.Extension != nil {
			mimeType = mimeForExt(*rf.Extension)
		}
		codec, bitrateKbps, sampleRateHz, channels = extractFormatAudioMeta(rf)
	}
	if streamURL == "" || (bitrateKbps == 0 && sampleRateHz == 0 && len(info.Formats) > 0) {
		if bestFmt := selectBestAudioFormat(info.Formats, formatPref); bestFmt != nil {
			if streamURL == "" {
				streamURL = strings.TrimSpace(bestFmt.URL)
			}
			if sizeBytes <= 0 {
				if bestFmt.FileSize != nil && *bestFmt.FileSize > 0 {
					sizeBytes = int64(*bestFmt.FileSize)
				} else if bestFmt.FileSizeApprox != nil && *bestFmt.FileSizeApprox > 0 {
					sizeBytes = int64(*bestFmt.FileSizeApprox)
				}
			}
			if mimeType == "" && bestFmt.Extension != nil {
				mimeType = mimeForExt(*bestFmt.Extension)
			}
			if codec == "" && bitrateKbps == 0 && sampleRateHz == 0 {
				codec, bitrateKbps, sampleRateHz, channels = extractFormatAudioMeta(bestFmt)
			}
		}
	}
	if streamURL == "" {
		return resolvedDirectStream{}, fmt.Errorf("%w: extractor returned no audio stream URL", ErrStreamExpired)
	}
	if mimeType == "" {
		mimeType = mimeForExt(info.Extension)
	}
	if sizeBytes <= 0 {
		if probe, perr := s.http.Probe(ctx, streamURL); perr == nil && probe.Size > 0 {
			sizeBytes = int64(probe.Size)
			if mimeType == "" && probe.ContentType != "" {
				mimeType = probe.ContentType
			}
		}
	}
	if mimeType == "" {
		mimeType = "audio/mp4"
	}
	return resolvedDirectStream{
		url:          streamURL,
		sizeBytes:    sizeBytes,
		mimeType:     mimeType,
		codec:        codec,
		bitrateKbps:  bitrateKbps,
		sampleRateHz: sampleRateHz,
		channels:     channels,
		expiresAt:    s.now().Add(defaultStreamURLExpiry),
	}, nil
}

func extractFormatAudioMeta(f *ytdlp.ExtractedFormat) (codec string, bitrateKbps uint32, sampleRateHz uint32, channels uint32) {
	if f == nil {
		return "", 0, 0, 0
	}
	ext := ""
	if f.Extension != nil {
		ext = strings.ToLower(strings.TrimSpace(*f.Extension))
	}
	acodec := ""
	if f.ACodec != nil {
		acodec = strings.ToLower(strings.TrimSpace(*f.ACodec))
	}
	switch {
	case strings.Contains(acodec, "opus"):
		codec = "opus"
	case strings.Contains(acodec, "mp4a") || strings.Contains(acodec, "aac") || ext == "m4a":
		codec = "aac"
	case acodec != "" && acodec != "none":
		codec = acodec
	case ext != "":
		codec = ext
	}
	if f.ABR != nil && *f.ABR > 0 {
		bitrateKbps = uint32(math.Round(*f.ABR))
	}
	if f.ASR != nil && *f.ASR > 0 {
		sampleRateHz = uint32(math.Round(*f.ASR))
	}
	if f.AudioChannels != nil && *f.AudioChannels > 0 {
		channels = uint32(math.Round(*f.AudioChannels))
	}
	return codec, bitrateKbps, sampleRateHz, channels
}

func selectBestAudioFormat(formats []*ytdlp.ExtractedFormat, pref string) *ytdlp.ExtractedFormat {
	normalizedPref := strings.ToLower(strings.TrimSpace(pref))
	var best *ytdlp.ExtractedFormat
	var bestTier int
	var bestABR float64
	var bestASR float64
	var bestCh float64

	for _, f := range formats {
		if f == nil || strings.TrimSpace(f.URL) == "" {
			continue
		}
		acodec := ""
		if f.ACodec != nil {
			acodec = strings.ToLower(strings.TrimSpace(*f.ACodec))
		}
		if acodec == "none" {
			continue
		}
		ext := ""
		if f.Extension != nil {
			ext = strings.ToLower(strings.TrimSpace(*f.Extension))
		}
		tier := 0
		switch normalizedPref {
		case "m4a":
			if ext == "m4a" || strings.Contains(acodec, "mp4a") || strings.Contains(acodec, "aac") {
				tier = 2
			}
		case "opus", "":
			if strings.Contains(acodec, "opus") || ext == "opus" {
				tier = 2
			} else if ext == "webm" {
				tier = 1
			}
		default:
			if strings.Contains(acodec, "opus") || ext == "m4a" {
				tier = 1
			}
		}
		var abr, asr, ch float64
		if f.ABR != nil {
			abr = *f.ABR
		}
		if f.ASR != nil {
			asr = *f.ASR
		}
		if f.AudioChannels != nil {
			ch = *f.AudioChannels
		}
		if best == nil ||
			tier > bestTier ||
			(tier == bestTier && abr > bestABR) ||
			(tier == bestTier && abr == bestABR && asr > bestASR) ||
			(tier == bestTier && abr == bestABR && asr == bestASR && ch > bestCh) {
			best = f
			bestTier = tier
			bestABR = abr
			bestASR = asr
			bestCh = ch
		}
	}
	return best
}

func (s *Service) refreshSessionLocked(ctx context.Context, sess *streamSession) error {
	cap := s.binary.Probe(ctx)
	if cap.YtDlpPath == "" {
		return ErrBinaryMissing
	}
	resolved, err := s.resolveDirectStream(ctx, cap.YtDlpPath, sess.videoID, sess.formatPref)
	if err != nil {
		return err
	}
	sess.streamURL = resolved.url
	if resolved.sizeBytes > 0 {
		sess.sizeBytes = resolved.sizeBytes
	}
	if resolved.mimeType != "" {
		sess.mimeType = resolved.mimeType
	}
	sess.sourceExpiresAt = resolved.expiresAt
	s.incStreamRefreshes()
	return nil
}

// refreshingRangeReader wraps httpsource.OpenRangeReader and transparently
// refreshes an expired upstream URL once if Read returns an HTTP 403/410 failure.
type refreshingRangeReader struct {
	ctx       context.Context
	svc       *Service
	sess      *streamSession
	current   io.ReadSeekCloser
	offset    int64
	refreshed bool
}

func (r *refreshingRangeReader) Read(p []byte) (int, error) {
	n, err := r.current.Read(p)
	if n > 0 {
		r.offset += int64(n)
	}
	if err != nil && !errors.Is(err, io.EOF) && !r.refreshed && isStreamAuthOrExpiryErr(err) {
		r.refreshed = true
		r.sess.refreshMu.Lock()
		rerr := r.svc.refreshSessionLocked(r.ctx, r.sess)
		newURL := r.sess.streamURL
		size := r.sess.sizeBytes
		r.sess.refreshMu.Unlock()
		if rerr == nil && newURL != "" {
			nextReader, oerr := r.svc.http.OpenRangeReader(r.ctx, newURL, size)
			if oerr == nil {
				if _, serr := nextReader.Seek(r.offset, io.SeekStart); serr == nil {
					_ = r.current.Close()
					r.current = nextReader
					n2, err2 := r.current.Read(p)
					if n2 > 0 {
						r.offset += int64(n2)
					}
					return n2, err2
				}
				_ = nextReader.Close()
			}
		}
	}
	return n, err
}

func (r *refreshingRangeReader) Seek(offset int64, whence int) (int64, error) {
	pos, err := r.current.Seek(offset, whence)
	if err == nil {
		r.offset = pos
	}
	return pos, err
}

func (r *refreshingRangeReader) Close() error {
	return r.current.Close()
}

func isStreamAuthOrExpiryErr(err error) bool {
	if err == nil {
		return false
	}
	msg := err.Error()
	return strings.Contains(msg, "HTTP 403") || strings.Contains(msg, "HTTP 410")
}

func (s *Service) putStreamSession(token string, sess *streamSession) {
	s.streamMu.Lock()
	defer s.streamMu.Unlock()
	if s.streams == nil {
		s.streams = make(map[string]*streamSession)
	}
	now := s.now()
	for k, existing := range s.streams {
		if now.After(existing.tokenExpiresAt) {
			delete(s.streams, k)
		}
	}
	s.streams[token] = sess
}

func (s *Service) getStreamSession(token string) *streamSession {
	s.streamMu.Lock()
	defer s.streamMu.Unlock()
	sess, ok := s.streams[token]
	if !ok {
		return nil
	}
	if s.now().After(sess.tokenExpiresAt) {
		delete(s.streams, token)
		return nil
	}
	return sess
}

func newStreamToken() (string, error) {
	var raw [16]byte
	if _, err := rand.Read(raw[:]); err != nil {
		return "", err
	}
	return hex.EncodeToString(raw[:]), nil
}

func mimeForExt(ext string) string {
	switch strings.ToLower(strings.TrimPrefix(strings.TrimSpace(ext), ".")) {
	case "m4a", "mp4":
		return "audio/mp4"
	case "opus":
		return "audio/opus"
	case "ogg":
		return "audio/ogg"
	case "webm":
		return "audio/webm"
	case "mp3":
		return "audio/mpeg"
	case "flac":
		return "audio/flac"
	default:
		return ""
	}
}

// findStagingMedia returns the media file yt-dlp is currently writing in the
// job staging directory. Partial artefacts are ignored.
func findStagingMedia(dir string) (string, string, bool) {
	if strings.TrimSpace(dir) == "" {
		return "", "", false
	}
	entries, err := os.ReadDir(dir)
	if err != nil {
		return "", "", false
	}
	for _, entry := range entries {
		if entry.IsDir() {
			continue
		}
		name := entry.Name()
		lower := strings.ToLower(name)
		if strings.HasSuffix(lower, ".ytdl") || strings.HasSuffix(lower, ".tmp") {
			continue
		}
		// yt-dlp writes "<file>.part" while downloading and renames it at the
		// end; the partial file is exactly what must be streamed early.
		base := strings.TrimSuffix(name, ".part")
		ext := strings.ToLower(filepath.Ext(base))
		mime := ""
		switch ext {
		case ".m4a", ".mp4":
			mime = "audio/mp4"
		case ".webm":
			mime = "audio/webm"
		case ".opus":
			mime = "audio/opus"
		case ".mp3":
			mime = "audio/mpeg"
		case ".flac":
			mime = "audio/flac"
		case ".ogg":
			mime = "audio/ogg"
		default:
			continue
		}
		info, ierr := entry.Info()
		if ierr != nil || info.Size() <= 0 {
			continue
		}
		return filepath.Join(dir, name), mime, true
	}
	return "", "", false
}

func (s *Service) openGrowingStreamReader(ctx context.Context, sess *streamSession) (io.ReadSeekCloser, int64, string, error) {
	reader, err := newGrowingFileReader(ctx, sess.localPath, sess.sizeBytes, func() (JobState, int64, string) {
		job, ok, jerr := s.store.GetJob(context.Background(), sess.jobID)
		if jerr != nil || !ok {
			return JobReady, sess.sizeBytes, ""
		}
		return job.State, job.TotalBytes, job.ErrorText
	})
	if err != nil {
		return nil, 0, "", err
	}
	size := sess.sizeBytes
	if size <= 0 {
		size = reader.CurrentSize()
	}
	if size <= 0 {
		_ = reader.Close()
		return nil, 0, "", ErrStreamExpired
	}
	return reader, size, sess.mimeType, nil
}
