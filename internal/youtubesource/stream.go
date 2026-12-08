package youtubesource

import (
	"context"
	"crypto/rand"
	"encoding/hex"
	"errors"
	"fmt"
	"io"
	"os"
	"strings"
	"sync"
	"time"

	"github.com/lrstanley/go-ytdlp"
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
		StreamURL:  s.streamBaseURL + "/stream/youtube/" + token,
		TransferID: "youtube-stream:" + token,
		JobID:      jobID,
		MimeType:   resolved.mimeType,
		SizeBytes:  resolved.sizeBytes,
		ExpiresAt:  tokenExpires,
	}, nil
}

// OpenStreamReader resolves a loopback token into an io.ReadSeekCloser for HTTPStreamServer.
func (s *Service) OpenStreamReader(ctx context.Context, token string) (io.ReadSeekCloser, int64, string, error) {
	sess := s.getStreamSession(token)
	if sess == nil {
		return nil, 0, "", ErrNotFound
	}
	if sess.localPath != "" {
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
	url       string
	sizeBytes int64
	mimeType  string
	expiresAt time.Time
}

func (s *Service) resolveDirectStream(ctx context.Context, ytPath, videoID, formatPref string) (resolvedDirectStream, error) {
	if err := s.waitRateLimit(ctx); err != nil {
		return resolvedDirectStream{}, err
	}
	selector := formatSelectorFor(formatPref, false)
	watchURL := "https://www.youtube.com/watch?v=" + videoID

	res, err := ytdlp.New().
		SetExecutable(ytPath).
		SetSeparateProcessGroup(true).
		SetCancelMaxWait(3*time.Second).
		NoPlaylist().
		SkipDownload().
		DumpSingleJSON().
		Format(selector).
		NoWarnings().
		NoColors().
		SocketTimeout(15).
		Run(ctx, watchURL)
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
	}
	if streamURL == "" {
		for _, f := range info.Formats {
			if f == nil || strings.TrimSpace(f.URL) == "" {
				continue
			}
			if f.ACodec != nil && *f.ACodec == "none" {
				continue
			}
			streamURL = strings.TrimSpace(f.URL)
			if f.FileSize != nil && *f.FileSize > 0 {
				sizeBytes = int64(*f.FileSize)
			} else if f.FileSizeApprox != nil && *f.FileSizeApprox > 0 {
				sizeBytes = int64(*f.FileSizeApprox)
			}
			if f.Extension != nil {
				mimeType = mimeForExt(*f.Extension)
			}
			break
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
		url:       streamURL,
		sizeBytes: sizeBytes,
		mimeType:  mimeType,
		expiresAt: s.now().Add(defaultStreamURLExpiry),
	}, nil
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
