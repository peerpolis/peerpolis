package youtubesource

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"strconv"
	"strings"
	"time"
)

const (
	defaultYTMBaseURL     = "https://music.youtube.com"
	ytmClientName         = "WEB_REMIX"
	ytmClientVersion      = "1.20241120.01.00"
	ytmSongsSearchParams  = "EgWKAQIIAWoKEAkQBRAKEAMQBA%3D%3D"
	ytmAlbumsSearchParams = "EgWKAQIYAWoKEAkQBRAKEAMQBA%3D%3D"
	maxYTMResponseBytes   = 4 << 20 // 4 MiB safety cap per InnerTube response
	defaultYTMHTTPTimeout = 12 * time.Second
)

// WithYouTubeMusicHTTP configures a custom InnerTube base URL and HTTP client,
// intended for deterministic testing without network calls.
func (s *Service) WithYouTubeMusicHTTP(baseURL string, client *http.Client) {
	s.ytmBaseURL = strings.TrimRight(strings.TrimSpace(baseURL), "/")
	s.ytmHTTP = client
}

func (s *Service) ytmHTTPClient() *http.Client {
	if s.ytmHTTP != nil {
		return s.ytmHTTP
	}
	return &http.Client{Timeout: defaultYTMHTTPTimeout}
}

func (s *Service) ytmEndpoint(endpoint string) (string, error) {
	base := s.ytmBaseURL
	customInjected := base != ""
	if base == "" {
		base = defaultYTMBaseURL
	}
	target := base + endpoint
	u, err := url.Parse(target)
	if err != nil {
		return "", fmt.Errorf("youtube music endpoint parse: %w", err)
	}
	if !customInjected {
		if !strings.EqualFold(u.Scheme, "https") || !strings.EqualFold(u.Host, "music.youtube.com") {
			return "", fmt.Errorf("youtube music endpoint blocked by host policy: %s", u.Host)
		}
	}
	return target, nil
}

func (s *Service) postYTM(ctx context.Context, endpoint string, payload map[string]any) (map[string]any, error) {
	if err := s.waitRateLimit(ctx); err != nil {
		return nil, err
	}
	target, err := s.ytmEndpoint(endpoint)
	if err != nil {
		return nil, err
	}

	reqBody := map[string]any{
		"context": map[string]any{
			"client": map[string]any{
				"clientName":    ytmClientName,
				"clientVersion": ytmClientVersion,
				"hl":            "en",
				"gl":            "US",
			},
		},
	}
	for k, v := range payload {
		reqBody[k] = v
	}

	rawBody, err := json.Marshal(reqBody)
	if err != nil {
		return nil, err
	}

	req, err := http.NewRequestWithContext(ctx, http.MethodPost, target, bytes.NewReader(rawBody))
	if err != nil {
		return nil, err
	}
	req.Header.Set("Content-Type", "application/json")
	req.Header.Set("User-Agent", "Mozilla/5.0 (X11; Linux x86_64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/131.0.0.0 Safari/537.36")
	req.Header.Set("X-YouTube-Client-Name", "67")
	req.Header.Set("X-YouTube-Client-Version", ytmClientVersion)
	req.Header.Set("Origin", defaultYTMBaseURL)

	resp, err := s.ytmHTTPClient().Do(req)
	if err != nil {
		return nil, err
	}
	defer resp.Body.Close()

	if resp.StatusCode != http.StatusOK {
		switch {
		case resp.StatusCode == http.StatusTooManyRequests:
			return nil, fmt.Errorf("%w: youtube music http status %d", ErrRateLimited, resp.StatusCode)
		case resp.StatusCode >= http.StatusInternalServerError:
			return nil, fmt.Errorf("%w: youtube music http status %d", ErrUpstream, resp.StatusCode)
		default:
			return nil, fmt.Errorf("youtube music http status %d", resp.StatusCode)
		}
	}

	data, err := io.ReadAll(io.LimitReader(resp.Body, maxYTMResponseBytes))
	if err != nil {
		return nil, err
	}

	var doc map[string]any
	if err := json.Unmarshal(data, &doc); err != nil {
		return nil, fmt.Errorf("youtube music decode: %w", err)
	}
	return doc, nil
}

func (s *Service) searchYTM(ctx context.Context, req SearchRequest, query string, limit int) ([]Candidate, error) {
	params := ytmSongsSearchParams
	isAlbum := req.Kind == SearchKindAlbum
	if isAlbum {
		params = ytmAlbumsSearchParams
	}

	doc, err := s.postYTM(ctx, "/youtubei/v1/search?prettyPrint=false", map[string]any{
		"query":  query,
		"params": params,
	})
	if err != nil {
		return nil, err
	}

	items := collectKeyMaps(doc, "musicResponsiveListItemRenderer", 0)
	if len(items) == 0 {
		return nil, nil
	}

	out := make([]Candidate, 0, len(items))
	seen := make(map[string]struct{}, len(items))
	for _, item := range items {
		var cand Candidate
		var ok bool
		if isAlbum {
			cand, ok = parseYTMAlbumSearchItem(item)
		} else {
			cand, ok = parseYTMSongItem(item, "")
		}
		if !ok {
			continue
		}
		key := cand.VideoID
		if key == "" {
			key = "album:" + cand.AlbumID
		}
		if _, dup := seen[key]; dup {
			continue
		}
		seen[key] = struct{}{}
		out = append(out, cand)
		if limit > 0 && len(out) >= limit*2 {
			break
		}
	}
	return out, nil
}

func (s *Service) browseYTMAlbum(ctx context.Context, albumID string) (Album, error) {
	browseID := albumID
	// InnerTube /browse expects VL<playlistID> for OLAK5uy_... playlists and MPREb_ directly.
	if strings.HasPrefix(albumID, "OLAK") {
		browseID = "VL" + albumID
	}

	doc, err := s.postYTM(ctx, "/youtubei/v1/browse?prettyPrint=false", map[string]any{
		"browseId": browseID,
	})
	if err != nil {
		return Album{}, err
	}
	album, err := parseYTMAlbumBrowse(albumID, doc)
	if err != nil {
		return Album{}, err
	}
	if len(album.Tracks) == 0 {
		return Album{}, fmt.Errorf("%w: album %s returned no playable tracks", ErrNotFound, albumID)
	}
	return album, nil
}

func parseYTMSongItem(item map[string]any, fallbackAlbum string) (Candidate, bool) {
	videoID := extractYTMVideoID(item)
	vid, err := ValidateVideoID(videoID)
	if err != nil {
		return Candidate{}, false
	}

	title := extractFlexColumnText(item, 0)
	if title == "" {
		return Candidate{}, false
	}

	rawVideoType := extractYTMVideoType(item)
	videoType := mapYTMVideoType(rawVideoType)

	artists, albumName, albumBrowseID, year, durationMS := parseYTMFlexMetadata(item, 1)
	if len(artists) == 0 && albumName == "" {
		artists, albumName, albumBrowseID, year, durationMS = parseYTMFlexMetadata(item, 2)
	}
	if albumName == "" {
		albumName = fallbackAlbum
	}

	artist := strings.Join(artists, ", ")
	isTopic := strings.HasSuffix(strings.TrimSpace(artist), " - Topic")
	if isTopic {
		artist = NormalizeArtist(artist)
	}

	officialAlbum := strings.HasPrefix(albumBrowseID, "MPREb_") || strings.HasPrefix(albumBrowseID, "OLAK")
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
		AlbumID:          albumBrowseID,
		Title:            title,
		Artist:           strings.TrimSpace(artist),
		Album:            strings.TrimSpace(albumName),
		TrackNo:          extractYTMTrackNumber(item),
		Year:             year,
		DurationMS:       durationMS,
		ThumbnailURL:     extractYTMThumbnail(item),
		IsOfficialMusic:  isOfficial,
		VideoType:        videoType,
		OfficialAlbum:    officialAlbum,
		AvailableFormats: []string{"m4a", "opus"},
	}, true
}

func parseYTMAlbumSearchItem(item map[string]any) (Candidate, bool) {
	browseID := findYTMAlbumBrowseID(item)
	playlistID := findYTMPlaylistID(item)

	canonicalID := browseID
	if canonicalID == "" {
		canonicalID = playlistID
	}
	cleanID, err := ValidateAlbumID(canonicalID)
	if err != nil {
		return Candidate{}, false
	}

	title := extractFlexColumnText(item, 0)
	if title == "" {
		return Candidate{}, false
	}

	artists, _, _, year, _ := parseYTMFlexMetadata(item, 1)
	artist := NormalizeArtist(strings.Join(artists, ", "))
	officialAlbum := strings.HasPrefix(browseID, "MPREb_") || strings.HasPrefix(playlistID, "OLAK") || strings.HasPrefix(cleanID, "MPREb_")

	videoType := VideoTypeUGC
	if officialAlbum {
		videoType = VideoTypeATV
	}

	return Candidate{
		AlbumID:         cleanID,
		Title:           title,
		Artist:          artist,
		Album:           title,
		Year:            year,
		ThumbnailURL:    extractYTMThumbnail(item),
		IsOfficialMusic: officialAlbum,
		VideoType:       videoType,
		OfficialAlbum:   officialAlbum,
	}, true
}

func parseYTMAlbumBrowse(requestedAlbumID string, doc map[string]any) (Album, error) {
	if doc == nil {
		return Album{}, errors.New("empty album browse payload")
	}

	var albumTitle, albumArtist, thumb string
	var albumYear int
	var resolvedPlaylistID string

	headers := make([]map[string]any, 0, 2)
	headers = append(headers, collectKeyMaps(doc, "musicResponsiveHeaderRenderer", 0)...)
	headers = append(headers, collectKeyMaps(doc, "musicDetailHeaderRenderer", 0)...)
	for _, h := range headers {
		if albumTitle == "" {
			albumTitle = extractRunsText(mapVal(h, "title"))
		}
		if thumb == "" {
			thumb = extractYTMThumbnail(h)
		}
		if resolvedPlaylistID == "" {
			resolvedPlaylistID = findYTMPlaylistID(h)
		}
		subtitleRuns := sliceVal(mapVal(h, "subtitle"), "runs")
		if len(subtitleRuns) > 0 {
			for _, run := range subtitleRuns {
				rm, ok := run.(map[string]any)
				if !ok {
					continue
				}
				txt := strings.TrimSpace(strVal(rm, "text"))
				if txt == "" || txt == "•" || txt == "Album" || txt == "EP" || txt == "Single" {
					continue
				}
				if y := parseYearPrefix(txt); y >= 1900 && y <= 2100 {
					if albumYear == 0 {
						albumYear = y
					}
					continue
				}
				if isArtistNavigation(mapVal(rm, "navigationEndpoint")) || albumArtist == "" {
					if albumArtist == "" {
						albumArtist = NormalizeArtist(txt)
					}
				}
			}
		}
		strapArtists := extractRunsText(mapVal(mapVal(h, "straplineTextOne"), "runs"))
		if strapArtists == "" {
			strapArtists = extractRunsText(mapVal(h, "straplineTextOne"))
		}
		if strapArtists != "" && albumArtist == "" {
			albumArtist = NormalizeArtist(strapArtists)
		}
	}

	officialAlbum := strings.HasPrefix(requestedAlbumID, "MPREb_") ||
		strings.HasPrefix(requestedAlbumID, "OLAK") ||
		strings.HasPrefix(resolvedPlaylistID, "OLAK")

	shelves := make([]map[string]any, 0, 4)
	shelves = append(shelves, collectKeyMaps(doc, "musicShelfRenderer", 0)...)
	shelves = append(shelves, collectKeyMaps(doc, "musicPlaylistShelfRenderer", 0)...)

	tracks := make([]Candidate, 0, 16)
	seen := make(map[string]struct{}, 16)
	for _, shelf := range shelves {
		for _, entry := range sliceVal(shelf, "contents") {
			em, ok := entry.(map[string]any)
			if !ok {
				continue
			}
			item := mapVal(em, "musicResponsiveListItemRenderer")
			if len(item) == 0 {
				continue
			}
			cand, ok := parseYTMSongItem(item, albumTitle)
			if !ok {
				continue
			}
			if _, dup := seen[cand.VideoID]; dup {
				continue
			}
			seen[cand.VideoID] = struct{}{}
			if cand.AlbumID == "" {
				cand.AlbumID = requestedAlbumID
			}
			if cand.Album == "" {
				cand.Album = albumTitle
			}
			if cand.Artist == "" {
				cand.Artist = albumArtist
			}
			if cand.TrackNo == 0 {
				cand.TrackNo = len(tracks) + 1
			}
			if cand.Year == 0 {
				cand.Year = albumYear
			}
			if cand.ThumbnailURL == "" {
				cand.ThumbnailURL = thumb
			}
			if officialAlbum {
				cand.OfficialAlbum = true
				cand.IsOfficialMusic = true
				if cand.VideoType == "" || cand.VideoType == VideoTypeUGC {
					cand.VideoType = VideoTypeATV
				}
			}
			tracks = append(tracks, cand)
		}
	}

	if albumTitle == "" && len(tracks) > 0 {
		albumTitle = tracks[0].Album
	}
	if albumArtist == "" && len(tracks) > 0 {
		albumArtist = tracks[0].Artist
	}
	if albumYear == 0 && len(tracks) > 0 {
		albumYear = tracks[0].Year
	}

	canonicalAlbumID := requestedAlbumID
	if canonicalAlbumID == "" && resolvedPlaylistID != "" {
		canonicalAlbumID = resolvedPlaylistID
	}

	return Album{
		AlbumID:      canonicalAlbumID,
		Title:        albumTitle,
		Artist:       albumArtist,
		Year:         albumYear,
		ThumbnailURL: thumb,
		Tracks:       tracks,
	}, nil
}

func mapYTMVideoType(raw string) string {
	switch strings.TrimSpace(raw) {
	case "MUSIC_VIDEO_TYPE_ATV":
		return VideoTypeATV
	case "MUSIC_VIDEO_TYPE_OMV", "MUSIC_VIDEO_TYPE_OFFICIAL_SOURCE_MUSIC":
		return VideoTypeOMV
	case "MUSIC_VIDEO_TYPE_UGC", "MUSIC_VIDEO_TYPE_PRIVATELY_OWNED_TRACK":
		return VideoTypeUGC
	default:
		return ""
	}
}

func extractYTMVideoID(item map[string]any) string {
	if vid := strVal(mapVal(item, "playlistItemData"), "videoId"); vid != "" {
		return vid
	}
	for _, we := range collectKeyMaps(item, "watchEndpoint", 0) {
		if vid := strVal(we, "videoId"); vid != "" {
			return vid
		}
	}
	return ""
}

func extractYTMVideoType(item map[string]any) string {
	for _, cfg := range collectKeyMaps(item, "watchEndpointMusicConfig", 0) {
		if vt := strVal(cfg, "musicVideoType"); vt != "" {
			return vt
		}
	}
	return ""
}

func findYTMAlbumBrowseID(node map[string]any) string {
	for _, be := range collectKeyMaps(node, "browseEndpoint", 0) {
		bid := strVal(be, "browseId")
		if strings.HasPrefix(bid, "MPREb_") {
			return bid
		}
		pageType := strVal(mapVal(mapVal(be, "browseEndpointContextSupportedConfigs"), "browseEndpointContextMusicConfig"), "pageType")
		if pageType == "MUSIC_PAGE_TYPE_ALBUM" && bid != "" {
			return bid
		}
	}
	return ""
}

func findYTMPlaylistID(node map[string]any) string {
	for _, wpe := range collectKeyMaps(node, "watchPlaylistEndpoint", 0) {
		if pid := strVal(wpe, "playlistId"); pid != "" {
			return pid
		}
	}
	for _, we := range collectKeyMaps(node, "watchEndpoint", 0) {
		if pid := strVal(we, "playlistId"); strings.HasPrefix(pid, "OLAK") || strings.HasPrefix(pid, "PL") {
			return pid
		}
	}
	return ""
}

func hasOfficialArtistNavigation(node map[string]any) bool {
	for _, be := range collectKeyMaps(node, "browseEndpoint", 0) {
		bid := strVal(be, "browseId")
		pageType := strVal(mapVal(mapVal(be, "browseEndpointContextSupportedConfigs"), "browseEndpointContextMusicConfig"), "pageType")
		if pageType == "MUSIC_PAGE_TYPE_ARTIST" || strings.HasPrefix(bid, "UC") {
			return true
		}
	}
	return false
}

func isArtistNavigation(nav map[string]any) bool {
	be := mapVal(nav, "browseEndpoint")
	if len(be) == 0 {
		return false
	}
	pageType := strVal(mapVal(mapVal(be, "browseEndpointContextSupportedConfigs"), "browseEndpointContextMusicConfig"), "pageType")
	bid := strVal(be, "browseId")
	return pageType == "MUSIC_PAGE_TYPE_ARTIST" || strings.HasPrefix(bid, "UC")
}

func extractFlexColumnText(item map[string]any, colIdx int) string {
	cols := sliceVal(item, "flexColumns")
	if colIdx < 0 || colIdx >= len(cols) {
		return ""
	}
	col, ok := cols[colIdx].(map[string]any)
	if !ok {
		return ""
	}
	renderer := mapVal(col, "musicResponsiveListItemFlexColumnRenderer")
	return strings.TrimSpace(extractRunsText(mapVal(renderer, "text")))
}

func extractYTMTrackNumber(item map[string]any) int {
	idxCol := mapVal(item, "indexColumn")
	txt := strings.TrimSpace(extractRunsText(mapVal(idxCol, "text")))
	if txt == "" {
		return 0
	}
	n, err := strconv.Atoi(txt)
	if err != nil || n <= 0 {
		return 0
	}
	return n
}

func parseYTMFlexMetadata(item map[string]any, colIdx int) (artists []string, album, albumBrowseID string, year int, durationMS int64) {
	cols := sliceVal(item, "flexColumns")
	if colIdx < 0 || colIdx >= len(cols) {
		return nil, "", "", 0, 0
	}
	col, ok := cols[colIdx].(map[string]any)
	if !ok {
		return nil, "", "", 0, 0
	}
	renderer := mapVal(col, "musicResponsiveListItemFlexColumnRenderer")
	runs := sliceVal(mapVal(renderer, "text"), "runs")

	// Collect non-separator segments after optional type prefix ("Song", "Video", "Album", "EP", "Single").
	type segment struct {
		text     string
		browseID string
		pageType string
	}
	segments := make([]segment, 0, len(runs))
	for _, r := range runs {
		rm, ok := r.(map[string]any)
		if !ok {
			continue
		}
		txt := strings.TrimSpace(strVal(rm, "text"))
		if txt == "" || txt == "•" || txt == "&" || txt == "," {
			continue
		}
		be := mapVal(mapVal(rm, "navigationEndpoint"), "browseEndpoint")
		bid := strVal(be, "browseId")
		pt := strVal(mapVal(mapVal(be, "browseEndpointContextSupportedConfigs"), "browseEndpointContextMusicConfig"), "pageType")
		segments = append(segments, segment{text: txt, browseID: bid, pageType: pt})
	}

	for _, seg := range segments {
		if d := parseDurationMS(seg.text); d > 0 {
			durationMS = d
			continue
		}
		if y := parseYearPrefix(seg.text); y >= 1900 && y <= 2100 && len(seg.text) == 4 {
			year = y
			continue
		}
		switch strings.ToLower(seg.text) {
		case "song", "video", "album", "ep", "single":
			continue
		}
		if strings.HasPrefix(seg.browseID, "MPREb_") || seg.pageType == "MUSIC_PAGE_TYPE_ALBUM" {
			if album == "" {
				album = seg.text
			}
			if albumBrowseID == "" && seg.browseID != "" {
				albumBrowseID = seg.browseID
			}
			continue
		}
		if seg.pageType == "MUSIC_PAGE_TYPE_ARTIST" || strings.HasPrefix(seg.browseID, "UC") {
			artists = append(artists, seg.text)
			continue
		}
		if strings.HasSuffix(seg.text, " views") || strings.HasSuffix(seg.text, " plays") {
			continue
		}
		if len(artists) == 0 {
			artists = append(artists, seg.text)
		}
	}

	// Fixed right-aligned duration column fallback on album browse rows.
	if durationMS == 0 {
		for _, fc := range sliceVal(item, "fixedColumns") {
			fcm, ok := fc.(map[string]any)
			if !ok {
				continue
			}
			fr := mapVal(fcm, "musicResponsiveListItemFixedColumnRenderer")
			txt := strings.TrimSpace(extractRunsText(mapVal(fr, "text")))
			if d := parseDurationMS(txt); d > 0 {
				durationMS = d
				break
			}
		}
	}
	return artists, album, albumBrowseID, year, durationMS
}

func parseDurationMS(raw string) int64 {
	raw = strings.TrimSpace(raw)
	if raw == "" || !strings.Contains(raw, ":") {
		return 0
	}
	parts := strings.Split(raw, ":")
	if len(parts) < 2 || len(parts) > 3 {
		return 0
	}
	var totalSec int64
	for _, p := range parts {
		n, err := strconv.ParseInt(strings.TrimSpace(p), 10, 64)
		if err != nil || n < 0 {
			return 0
		}
		totalSec = totalSec*60 + n
	}
	return totalSec * 1000
}

func extractYTMThumbnail(node map[string]any) string {
	var bestURL string
	var bestWidth int
	for _, tr := range collectKeyMaps(node, "musicThumbnailRenderer", 0) {
		for _, th := range sliceVal(mapVal(tr, "thumbnail"), "thumbnails") {
			tm, ok := th.(map[string]any)
			if !ok {
				continue
			}
			rawURL := strVal(tm, "url")
			w := intVal(tm, "width")
			if rawURL != "" && w >= bestWidth {
				bestWidth = w
				bestURL = rawURL
			}
		}
	}
	if bestURL == "" {
		// Direct croppedSquareThumbnailRenderer / thumbnail fallback
		for _, tn := range collectKeyMaps(node, "thumbnail", 0) {
			for _, th := range sliceVal(tn, "thumbnails") {
				tm, ok := th.(map[string]any)
				if !ok {
					continue
				}
				rawURL := strVal(tm, "url")
				w := intVal(tm, "width")
				if rawURL != "" && w >= bestWidth {
					bestWidth = w
					bestURL = rawURL
				}
			}
		}
	}
	return sanitizeThumbnailURL(bestURL)
}

func extractRunsText(textNode map[string]any) string {
	if len(textNode) == 0 {
		return ""
	}
	if simple := strVal(textNode, "simpleText"); simple != "" {
		return simple
	}
	runs := sliceVal(textNode, "runs")
	if len(runs) == 0 {
		return ""
	}
	var b strings.Builder
	for _, r := range runs {
		if rm, ok := r.(map[string]any); ok {
			b.WriteString(strVal(rm, "text"))
		}
	}
	return b.String()
}

func collectKeyMaps(node any, key string, depth int) []map[string]any {
	if depth > 24 || node == nil {
		return nil
	}
	var out []map[string]any
	switch v := node.(type) {
	case map[string]any:
		if target, ok := v[key].(map[string]any); ok {
			out = append(out, target)
		}
		for k, child := range v {
			if k == key {
				continue
			}
			out = append(out, collectKeyMaps(child, key, depth+1)...)
		}
	case []any:
		for _, elem := range v {
			out = append(out, collectKeyMaps(elem, key, depth+1)...)
		}
	}
	return out
}

func mapVal(m map[string]any, key string) map[string]any {
	if m == nil {
		return nil
	}
	if sub, ok := m[key].(map[string]any); ok {
		return sub
	}
	return nil
}

func sliceVal(m map[string]any, key string) []any {
	if m == nil {
		return nil
	}
	if s, ok := m[key].([]any); ok {
		return s
	}
	return nil
}

func strVal(m map[string]any, key string) string {
	if m == nil {
		return ""
	}
	if s, ok := m[key].(string); ok {
		return s
	}
	return ""
}

func intVal(m map[string]any, key string) int {
	if m == nil {
		return 0
	}
	switch v := m[key].(type) {
	case float64:
		return int(v)
	case int:
		return v
	}
	return 0
}
