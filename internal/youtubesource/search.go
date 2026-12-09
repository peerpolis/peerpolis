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
	"github.com/peerpolis/peerpolis/internal/config"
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

	var candidates []Candidate
	if cfg.UseYouTubeMusicAPI {
		ytmTimeout := 6 * time.Second
		if timeout < ytmTimeout {
			ytmTimeout = timeout
		}
		ytmCtx, ytmCancel := context.WithTimeout(sctx, ytmTimeout)
		ytmCands, ytmErr := s.searchYTM(ytmCtx, req, query, limit)
		ytmCancel()
		if ytmErr == nil && len(ytmCands) > 0 {
			candidates = ytmCands
		} else if ytmErr != nil && s.logger != nil {
			s.logger.Debug("youtube music innertube search fallback", "err", ytmErr)
		}
	}

	ranked := s.scoreAndFilterCandidates(ctx, req, cfg, candidates)
	if len(ranked) == 0 && sctx.Err() == nil {
		ytCands, err := s.searchYtDlp(sctx, cap.YtDlpPath, req, query, limit)
		if err != nil {
			s.recordSearchOutcome(false)
			return SearchResult{}, err
		}
		ranked = s.scoreAndFilterCandidates(ctx, req, cfg, ytCands)
	}

	sortRankedCandidates(ranked, req.DurationMS)
	if len(ranked) > limit {
		ranked = ranked[:limit]
	}

	s.recordSearchOutcome(true)
	return SearchResult{Candidates: ranked}, nil
}

func (s *Service) searchYtDlp(sctx context.Context, ytdlpPath string, req SearchRequest, query string, limit int) ([]Candidate, error) {
	target := fmt.Sprintf("ytsearch%d:%s", limit, query)
	infos, err := s.runMetadataQuery(sctx, ytdlpPath, target, true, limit)
	if err != nil {
		return nil, err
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
		hydrated := s.hydrateShortlist(sctx, ytdlpPath, needsHydration)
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
				if h.VideoType != "" {
					candidates[i].VideoType = h.VideoType
				}
			}
		}
	}
	return candidates, nil
}

func (s *Service) scoreAndFilterCandidates(ctx context.Context, req SearchRequest, cfg config.YouTubeConfig, candidates []Candidate) []Candidate {
	if len(candidates) == 0 {
		return nil
	}
	rejectUnofficialLive := cfg.RejectUnofficialLive && !req.IncludeUnofficial
	ranked := make([]Candidate, 0, len(candidates))
	hasOfficial := false
	for _, cand := range candidates {
		score, ok := ScoreCandidateWithConfig(req, cand, cfg.PreferOfficialMusic, rejectUnofficialLive)
		if !ok {
			continue
		}
		cand.MatchScore = score
		if isOfficialCandidate(cand) {
			hasOfficial = true
		}
		ranked = append(ranked, cand)
	}

	if cfg.PreferOfficialMusic && !req.IncludeUnofficial && hasOfficial {
		filtered := make([]Candidate, 0, len(ranked))
		for _, cand := range ranked {
			if isOfficialCandidate(cand) {
				filtered = append(filtered, cand)
			}
		}
		ranked = filtered
	}

	for i := range ranked {
		s.annotateLibraryPresence(ctx, &ranked[i])
		if s.store != nil && ranked[i].VideoID != "" {
			_ = s.store.UpsertItem(ctx, ranked[i], s.now().Add(itemCacheTTL))
		}
	}
	return ranked
}

func isOfficialCandidate(cand Candidate) bool {
	return cand.IsOfficialMusic || cand.OfficialAlbum || cand.VideoType == VideoTypeATV || cand.VideoType == VideoTypeOMV
}

func videoTypeRank(vt string) int {
	switch vt {
	case VideoTypeATV:
		return 3
	case VideoTypeOMV:
		return 2
	default:
		return 1
	}
}

func sortRankedCandidates(ranked []Candidate, wantDurationMS int64) {
	sort.SliceStable(ranked, func(i, j int) bool {
		if ranked[i].MatchScore != ranked[j].MatchScore {
			return ranked[i].MatchScore > ranked[j].MatchScore
		}
		vi, vj := videoTypeRank(ranked[i].VideoType), videoTypeRank(ranked[j].VideoType)
		if vi != vj {
			return vi > vj
		}
		if ranked[i].OfficialAlbum != ranked[j].OfficialAlbum {
			return ranked[i].OfficialAlbum
		}
		if ranked[i].IsOfficialMusic != ranked[j].IsOfficialMusic {
			return ranked[i].IsOfficialMusic
		}
		if wantDurationMS > 0 && ranked[i].DurationMS > 0 && ranked[j].DurationMS > 0 {
			di := absInt64(ranked[i].DurationMS - wantDurationMS)
			dj := absInt64(ranked[j].DurationMS - wantDurationMS)
			if di != dj {
				return di < dj
			}
		}
		if ranked[i].VideoID != ranked[j].VideoID {
			return ranked[i].VideoID < ranked[j].VideoID
		}
		return ranked[i].AlbumID < ranked[j].AlbumID
	})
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

	if cfg.UseYouTubeMusicAPI && (strings.HasPrefix(cleanID, "MPREb_") || strings.HasPrefix(cleanID, "OLAK")) {
		ytmTimeout := 8 * time.Second
		if timeout < ytmTimeout {
			ytmTimeout = timeout
		}
		ytmCtx, ytmCancel := context.WithTimeout(sctx, ytmTimeout)
		album, ytmErr := s.browseYTMAlbum(ytmCtx, cleanID)
		ytmCancel()
		if ytmErr == nil && len(album.Tracks) > 0 {
			for i := range album.Tracks {
				s.annotateLibraryPresence(ctx, &album.Tracks[i])
				if s.store != nil {
					_ = s.store.UpsertItem(ctx, album.Tracks[i], s.now().Add(itemCacheTTL))
				}
			}
			return album, nil
		}
		if ytmErr != nil && s.logger != nil {
			s.logger.Debug("youtube music innertube album browse fallback", "album_id", cleanID, "err", ytmErr)
		}
	}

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
	// Core M29: attach the configured cookie file (never logged) so age/consent
	// restricted content and renewed sessions work.
	s.applyAuth(cmd)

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
