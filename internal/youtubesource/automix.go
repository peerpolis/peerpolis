package youtubesource

import (
	"context"
	"fmt"
	"strings"
	"unicode"
)

// Core M45: YouTube Music RDAMVM automix/radio queue resolution.
// This is read-only metadata resolution over the existing pure-Go WEB_REMIX
// InnerTube client: it never enqueues downloads, never exposes stream URLs and
// never requires a local yt-dlp binary.

const (
	// AutomixDefaultLimit is the queue size when the caller does not ask for one.
	AutomixDefaultLimit = 25
	// AutomixMaxLimit bounds one automix response.
	AutomixMaxLimit = 100

	automixNoPanelWarning   = "youtube music returned no automix panel"
	automixEmptyTrackWarn   = "youtube music returned no automix tracks"
	maxAutomixTitleRunes    = 300
	maxAutomixArtistRunes   = 200
	maxAutomixAlbumRunes    = 300
	automixPlaylistIDPrefix = "RDAMVM"
)

// AutomixRequest asks for the YouTube Music automix queue of one seed video.
type AutomixRequest struct {
	VideoID string
	Limit   int
}

// AutomixResult is an ordered, sanitized radio queue for the seed video.
type AutomixResult struct {
	PlaylistID string
	Tracks     []Candidate
	Warning    string
}

// GetAutomix resolves the YouTube Music RDAMVM automix queue for a seed video.
// It is gated by YouTubeConfig.Enabled only and uses the injected InnerTube
// HTTP client so tests remain fully hermetic.
func (s *Service) GetAutomix(ctx context.Context, req AutomixRequest) (AutomixResult, error) {
	if ctx == nil {
		ctx = context.Background()
	}
	if s == nil {
		return AutomixResult{}, fmt.Errorf("%w: youtube music automix", ErrDisabled)
	}
	if cfg := s.currentConfig(); !cfg.Enabled {
		return AutomixResult{}, fmt.Errorf("%w: youtube music automix", ErrDisabled)
	}
	seed, err := ValidateVideoID(req.VideoID)
	if err != nil {
		return AutomixResult{}, err
	}
	limit := req.Limit
	if limit <= 0 {
		limit = AutomixDefaultLimit
	}
	if limit > AutomixMaxLimit {
		limit = AutomixMaxLimit
	}

	playlistID := automixPlaylistIDPrefix + seed
	doc, err := s.postYTM(ctx, "/youtubei/v1/next?prettyPrint=false", map[string]any{
		"videoId":                       seed,
		"playlistId":                    playlistID,
		"isAudioOnly":                   true,
		"enablePersistentPlaylistPanel": true,
	})
	if err != nil {
		return AutomixResult{}, err
	}

	items, panelFound := extractAutomixPanelItems(doc)
	out := make([]Candidate, 0, limit)
	if !panelFound || len(items) == 0 {
		return AutomixResult{
			PlaylistID: playlistID,
			Tracks:     out,
			Warning:    automixNoPanelWarning,
		}, nil
	}

	seen := make(map[string]struct{}, len(items))
	for _, item := range items {
		cand, ok := parseAutomixPlaylistItem(item, seed)
		if !ok {
			continue
		}
		if _, dup := seen[cand.VideoID]; dup {
			continue
		}
		seen[cand.VideoID] = struct{}{}
		out = append(out, cand)
		if len(out) >= limit {
			break
		}
	}
	warning := ""
	if len(out) == 0 {
		warning = automixEmptyTrackWarn
	}
	return AutomixResult{
		PlaylistID: playlistID,
		Tracks:     out,
		Warning:    warning,
	}, nil
}

func extractAutomixPanelItems(doc map[string]any) ([]map[string]any, bool) {
	if doc == nil {
		return nil, false
	}
	contents := mapVal(doc, "contents")
	single := mapVal(contents, "singleColumnWatchNextResults")
	playlist := mapVal(single, "playlist")
	if inner := mapVal(playlist, "playlist"); inner != nil {
		if raw, ok := inner["contents"]; ok {
			return extractAutomixEntries(raw), true
		}
		return nil, true
	}
	// Bounded fallback for alternative next/playlist response shapes.
	if items := collectKeyMaps(doc, "playlistPanelVideoRenderer", 0); len(items) > 0 {
		return items, true
	}
	if inner := mapVal(playlist, "playlist"); inner != nil {
		return nil, true
	}
	return nil, false
}

func extractAutomixEntries(raw any) []map[string]any {
	entries, ok := raw.([]any)
	if !ok {
		return nil
	}
	out := make([]map[string]any, 0, len(entries))
	for _, entry := range entries {
		em, ok := entry.(map[string]any)
		if !ok {
			continue
		}
		if direct := mapVal(em, "playlistPanelVideoRenderer"); len(direct) > 0 {
			out = append(out, direct)
			continue
		}
		if wrapper := mapVal(em, "playlistPanelVideoWrapperRenderer"); len(wrapper) > 0 {
			primary := mapVal(mapVal(wrapper, "primaryRenderer"), "playlistPanelVideoRenderer")
			if len(primary) > 0 {
				out = append(out, primary)
			}
		}
	}
	return out
}

func parseAutomixPlaylistItem(item map[string]any, seed string) (Candidate, bool) {
	if len(item) == 0 {
		return Candidate{}, false
	}
	rawID := firstNonEmpty(strVal(item, "videoId"), extractYTMVideoID(item))
	vid, err := ValidateVideoID(rawID)
	if err != nil || vid == seed {
		return Candidate{}, false
	}

	title := sanitizeAutomixText(extractRunsText(mapVal(item, "title")), maxAutomixTitleRunes)
	if title == "" {
		return Candidate{}, false
	}

	rawArtist := firstNonEmpty(
		extractRunsText(mapVal(item, "longBylineText")),
		extractRunsText(mapVal(item, "shortBylineText")),
		extractRunsText(mapVal(item, "artistName")),
	)
	artist := sanitizeAutomixText(rawArtist, maxAutomixArtistRunes)
	isTopic := strings.HasSuffix(artist, " - Topic")
	if isTopic {
		artist = sanitizeAutomixText(NormalizeArtist(artist), maxAutomixArtistRunes)
	}

	album := sanitizeAutomixText(firstNonEmpty(
		extractRunsText(mapVal(item, "album")),
		strVal(item, "albumTitle"),
	), maxAutomixAlbumRunes)

	albumID := findYTMAlbumBrowseID(item)
	if albumID != "" {
		if clean, err := ValidateAlbumID(albumID); err == nil {
			albumID = clean
		} else {
			albumID = ""
		}
	}

	durationMS := parseDurationMS(extractRunsText(mapVal(item, "lengthText")))
	if durationMS == 0 {
		if secs := intVal(item, "lengthSeconds"); secs > 0 {
			durationMS = int64(secs) * 1000
		}
	}

	rawVideoType := extractYTMVideoType(item)
	if rawVideoType == "" {
		if cfg := collectKeyMaps(item, "watchEndpointMusicConfig", 0); len(cfg) > 0 {
			rawVideoType = strVal(cfg[0], "musicVideoType")
		}
	}
	videoType := mapYTMVideoType(rawVideoType)
	officialAlbum := strings.HasPrefix(albumID, "MPREb_") || strings.HasPrefix(albumID, "OLAK")
	if videoType == "" {
		switch {
		case isTopic || officialAlbum:
			videoType = VideoTypeATV
		case hasOfficialArtistNavigation(item):
			videoType = VideoTypeOMV
		default:
			videoType = VideoTypeUGC
		}
	}
	isOfficial := videoType == VideoTypeATV || videoType == VideoTypeOMV || officialAlbum || isTopic

	return Candidate{
		VideoID:          vid,
		AlbumID:          albumID,
		Title:            title,
		Artist:           artist,
		Album:            album,
		DurationMS:       durationMS,
		ThumbnailURL:     extractYTMThumbnail(item),
		IsOfficialMusic:  isOfficial,
		VideoType:        videoType,
		OfficialAlbum:    officialAlbum,
		AvailableFormats: []string{"m4a", "opus"},
	}, true
}

func sanitizeAutomixText(raw string, maxRunes int) string {
	var b strings.Builder
	b.Grow(len(raw))
	for _, r := range raw {
		if r == 0 || unicode.IsControl(r) {
			b.WriteRune(' ')
			continue
		}
		b.WriteRune(r)
	}
	cleaned := strings.Join(strings.Fields(b.String()), " ")
	if maxRunes > 0 {
		runes := []rune(cleaned)
		if len(runes) > maxRunes {
			cleaned = strings.TrimSpace(string(runes[:maxRunes]))
		}
	}
	return cleaned
}
