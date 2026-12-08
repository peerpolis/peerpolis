package youtubesource

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"sort"
	"strings"
	"sync"
	"time"

	"github.com/lrstanley/go-ytdlp"
)

const (
	maxSearchJSONBytes      = 8 << 20 // 8 MiB stdout ceiling for metadata JSON
	maxShortlistHydrations  = 3
	maxAlbumPlaylistEntries = 50
	itemCacheTTL            = 1 * time.Hour
)

// Search queries yt-dlp for track or album candidates, performs bounded Stage-2
// shortlist hydration when flat results omit duration/album metadata, and ranks
// sanitized candidates with zero upstream CDN URLs exposed.
func (s *Service) Search(ctx context.Context, req SearchRequest) (SearchResult, error) {
	cap, err := s.requireReady(ctx)
	if err != nil {
		s.recordSearchOutcome(false)
		return SearchResult{}, err
	}
	query, err := buildSearchQuery(req)
	if err != nil {
		s.recordSearchOutcome(false)
		return SearchResult{}, err
	}

	cfg := s.currentConfig()
	limit := req.Limit
	if limit <= 0 {
		limit = cfg.SearchLimit
	}
	if limit > cfg.SearchLimit {
		limit = cfg.SearchLimit
	}
	if limit > 20 {
		limit = 20
	}

	if err := s.acquireSearchSlot(ctx); err != nil {
		s.recordSearchOutcome(false)
		return SearchResult{}, err
	}
	defer s.releaseSearchSlot()

	timeout := time.Duration(cfg.SearchTimeoutSeconds) * time.Second
	if timeout <= 0 {
		timeout = 20 * time.Second
	}
	sctx, cancel := context.WithTimeout(ctx, timeout)
	defer cancel()

	target := fmt.Sprintf("ytsearch%d:%s", limit, query)
	infos, err := s.runMetadataQuery(sctx, cap.YtDlpPath, target, true, limit)
	if err != nil {
		s.recordSearchOutcome(false)
		return SearchResult{}, err
	}

	leaves := ytdlp.FlattenExtractedInfo(infos)
	candidates := make([]Candidate, 0, len(leaves))
	needsHydration := make([]string, 0, maxShortlistHydrations)
	seen := make(map[string]struct{}, len(leaves))

	for _, info := range leaves {
		cand, ok := candidateFromExtracted(info)
		if !ok {
			continue
		}
		if _, dup := seen[cand.VideoID]; dup {
			continue
		}
		seen[cand.VideoID] = struct{}{}
		candidates = append(candidates, cand)
		if req.Kind != SearchKindAlbum && (cand.DurationMS == 0 || (cand.Artist == "" && cand.Album == "")) {
			// Skip expensive watch?v= hydration for entries whose title does not plausibly match.
			if wantTitle := normalizeToken(req.Title); wantTitle != "" {
				candTitle := normalizeToken(cand.Title)
				if candTitle != wantTitle && !strings.Contains(candTitle, wantTitle) &&
					!strings.Contains(wantTitle, candTitle) && tokenOverlapRatio(wantTitle, candTitle) < 0.4 {
					continue
				}
			}
			if len(needsHydration) < maxShortlistHydrations {
				needsHydration = append(needsHydration, cand.VideoID)
			}
		}
	}

	// Stage 2: hydrate top shortlist entries lacking duration/album metadata.
	if len(needsHydration) > 0 && sctx.Err() == nil {
		hydrated := s.hydrateShortlist(sctx, cap.YtDlpPath, needsHydration)
		for i := range candidates {
			if h, ok := hydrated[candidates[i].VideoID]; ok {
				if h.DurationMS > 0 {
					candidates[i].DurationMS = h.DurationMS
				}
				if h.Artist != "" {
					candidates[i].Artist = h.Artist
				}
				if h.Album != "" {
					candidates[i].Album = h.Album
				}
				if h.Year > 0 {
					candidates[i].Year = h.Year
				}
				if len(h.AvailableFormats) > 0 {
					candidates[i].AvailableFormats = h.AvailableFormats
				}
				if h.IsOfficialMusic {
					candidates[i].IsOfficialMusic = true
				}
			}
		}
	}

	ranked := make([]Candidate, 0, len(candidates))
	for _, cand := range candidates {
		score, ok := ScoreCandidate(req, cand)
		if !ok {
			continue
		}
		cand.MatchScore = score
		s.annotateLibraryPresence(ctx, &cand)
		if s.store != nil {
			_ = s.store.UpsertItem(ctx, cand, s.now().Add(itemCacheTTL))
		}
		ranked = append(ranked, cand)
	}

	sort.SliceStable(ranked, func(i, j int) bool {
		if ranked[i].MatchScore != ranked[j].MatchScore {
			return ranked[i].MatchScore > ranked[j].MatchScore
		}
		if ranked[i].IsOfficialMusic != ranked[j].IsOfficialMusic {
			return ranked[i].IsOfficialMusic
		}
		if req.DurationMS > 0 && ranked[i].DurationMS > 0 && ranked[j].DurationMS > 0 {
			di := absInt64(ranked[i].DurationMS - req.DurationMS)
			dj := absInt64(ranked[j].DurationMS - req.DurationMS)
			if di != dj {
				return di < dj
			}
		}
		return ranked[i].VideoID < ranked[j].VideoID
	})
	if len(ranked) > limit {
		ranked = ranked[:limit]
	}

	s.recordSearchOutcome(true)
	return SearchResult{Candidates: ranked}, nil
}

// GetAlbum fetches a YouTube Music album/playlist tracklist by album/playlist ID.
func (s *Service) GetAlbum(ctx context.Context, albumID string) (Album, error) {
	cap, err := s.requireReady(ctx)
	if err != nil {
		return Album{}, err
	}
	cleanID, err := ValidateAlbumID(albumID)
	if err != nil {
		return Album{}, err
	}
	if err := s.acquireSearchSlot(ctx); err != nil {
		return Album{}, err
	}
	defer s.releaseSearchSlot()

	cfg := s.currentConfig()
	timeout := time.Duration(cfg.SearchTimeoutSeconds) * time.Second
	if timeout <= 0 {
		timeout = 20 * time.Second
	}
	sctx, cancel := context.WithTimeout(ctx, timeout)
	defer cancel()

	playlistURL := "https://music.youtube.com/playlist?list=" + cleanID
	infos, err := s.runMetadataQuery(sctx, cap.YtDlpPath, playlistURL, true, maxAlbumPlaylistEntries)
	if err != nil {
		return Album{}, err
	}
	if len(infos) == 0 {
		return Album{}, fmt.Errorf("%w: album %s returned no entries", ErrNotFound, cleanID)
	}

	var albumTitle, albumArtist, thumb string
	var albumYear int
	for _, root := range infos {
		if root == nil {
			continue
		}
		if albumTitle == "" {
			albumTitle = firstNonEmpty(derefStr(root.PlaylistTitle), derefStr(root.Title), derefStr(root.Album))
		}
		if albumArtist == "" {
			albumArtist = NormalizeArtist(firstNonEmpty(derefStr(root.PlaylistUploader), derefStr(root.Uploader), derefStr(root.Channel), derefStr(root.AlbumArtist)))
		}
		if thumb == "" {
			thumb = sanitizeThumbnailURL(root.ThumbnailURL())
		}
		if albumYear == 0 && root.ReleaseYear != nil && *root.ReleaseYear > 0 {
			albumYear = *root.ReleaseYear
		}
	}

	leaves := ytdlp.FlattenExtractedInfo(infos)
	tracks := make([]Candidate, 0, len(leaves))
	for idx, leaf := range leaves {
		cand, ok := candidateFromExtracted(leaf)
		if !ok {
			continue
		}
		cand.AlbumID = cleanID
		if cand.Album == "" {
			cand.Album = albumTitle
		}
		if cand.Artist == "" {
			cand.Artist = albumArtist
		}
		if cand.TrackNo == 0 {
			cand.TrackNo = idx + 1
		}
		if cand.Year == 0 {
			cand.Year = albumYear
		}
		if cand.ThumbnailURL == "" {
			cand.ThumbnailURL = thumb
		}
		s.annotateLibraryPresence(ctx, &cand)
		if s.store != nil {
			_ = s.store.UpsertItem(ctx, cand, s.now().Add(itemCacheTTL))
		}
		tracks = append(tracks, cand)
	}
	if len(tracks) == 0 {
		return Album{}, fmt.Errorf("%w: album %s has no playable tracks", ErrNotFound, cleanID)
	}
	if albumTitle == "" {
		albumTitle = tracks[0].Album
	}
	if albumArtist == "" {
		albumArtist = tracks[0].Artist
	}
	if albumYear == 0 {
		albumYear = tracks[0].Year
	}

	return Album{
		AlbumID:      cleanID,
		Title:        albumTitle,
		Artist:       albumArtist,
		Year:         albumYear,
		ThumbnailURL: thumb,
		TrackCount:   len(tracks),
		Tracks:       tracks,
	}, nil
}

func (s *Service) hydrateShortlist(ctx context.Context, ytPath string, videoIDs []string) map[string]Candidate {
	out := make(map[string]Candidate, len(videoIDs))
	var mu sync.Mutex
	var wg sync.WaitGroup
	for _, vid := range videoIDs {
		wg.Add(1)
		go func(id string) {
			defer wg.Done()
			watchURL := "https://www.youtube.com/watch?v=" + id
			infos, err := s.runMetadataQuery(ctx, ytPath, watchURL, false, 1)
			if err != nil {
				return
			}
			for _, info := range ytdlp.FlattenExtractedInfo(infos) {
				if c, ok := candidateFromExtracted(info); ok {
					mu.Lock()
					out[id] = c
					mu.Unlock()
					return
				}
			}
		}(vid)
	}
	wg.Wait()
	return out
}

func (s *Service) runMetadataQuery(
	ctx context.Context,
	ytPath string,
	target string,
	flatPlaylist bool,
	playlistEnd int,
) ([]*ytdlp.ExtractedInfo, error) {
	if err := s.waitRateLimit(ctx); err != nil {
		return nil, err
	}

	runCtx, cancel := context.WithCancel(ctx)
	defer cancel()

	cmd := ytdlp.New().
		SetExecutable(ytPath).
		SetSeparateProcessGroup(true).
		SetCancelMaxWait(3 * time.Second).
		SkipDownload().
		DumpSingleJSON().
		NoWarnings().
		IgnoreErrors().
		NoColors().
		SocketTimeout(15)

	if flatPlaylist {
		cmd.FlatPlaylist()
		if playlistEnd > 0 {
			cmd.PlaylistEnd(playlistEnd)
		}
	} else {
		cmd.NoPlaylist()
	}

	var totalOutput int
	cmd.LogFunc(func(l *ytdlp.ResultLog) {
		if l == nil {
			return
		}
		totalOutput += len(l.Line) + 1
		if totalOutput > maxSearchJSONBytes {
			cancel()
		}
	})

	res, err := cmd.Run(runCtx, target)
	if err != nil {
		return nil, s.classifyCommandError(ctx, runCtx, res, err)
	}
	infos, perr := parseExtractedOutputs(res)
	if perr != nil {
		return nil, fmt.Errorf("%w: parse metadata: %v", ErrUpstream, perr)
	}
	return infos, nil
}

func parseExtractedOutputs(res *ytdlp.Result) ([]*ytdlp.ExtractedInfo, error) {
	if res == nil {
		return nil, nil
	}
	if infos, err := res.GetExtractedInfo(); err == nil && len(infos) > 0 {
		return infos, nil
	}
	raw := strings.TrimSpace(res.Stdout)
	if raw == "" {
		return nil, nil
	}
	if len(raw) > maxSearchJSONBytes {
		return nil, errors.New("metadata JSON exceeds size cap")
	}
	var out []*ytdlp.ExtractedInfo
	for _, line := range strings.Split(raw, "\n") {
		line = strings.TrimSpace(line)
		if line == "" || line[0] != '{' {
			continue
		}
		var info ytdlp.ExtractedInfo
		if err := json.Unmarshal([]byte(line), &info); err == nil {
			out = append(out, &info)
		}
	}
	return out, nil
}

func (s *Service) annotateLibraryPresence(ctx context.Context, cand *Candidate) {
	if s == nil || s.store == nil || s.library == nil || cand == nil {
		return
	}
	cid, ok, err := s.store.FindContentByVideoID(ctx, cand.VideoID)
	if err != nil || !ok || cid == "" {
		return
	}
	cand.InLibrary = true
	cand.LibraryContentID = cid
	if it, _, present, rerr := s.library.Resolve(ctx, libraryKeyContent(cid)); rerr == nil && it != nil && present {
		if it.Codec != "" {
			cand.Codec = it.Codec
		}
		if it.BitrateKbps > 0 {
			cand.BitrateKbps = it.BitrateKbps
		}
		if it.SampleRateHz > 0 {
			cand.SampleRateHz = it.SampleRateHz
		}
		if it.BitDepth > 0 {
			cand.BitDepth = it.BitDepth
		}
		if it.Channels > 0 {
			cand.Channels = it.Channels
		}
	}
}

func absInt64(v int64) int64 {
	if v < 0 {
		return -v
	}
	return v
}
