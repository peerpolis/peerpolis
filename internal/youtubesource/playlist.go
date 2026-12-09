package youtubesource

import (
	"context"
	"encoding/base64"
	"fmt"
	"strconv"
	"strings"
	"time"

	"github.com/lrstanley/go-ytdlp"
)

// Core M29: resolve a public YouTube Music playlist into ordered items. Resolution is
// read-only: it never enqueues a download job, never resolves a stream and never
// touches the library.

const (
	// PlaylistDefaultLimit is the page size when the caller does not ask for one.
	PlaylistDefaultLimit = 50
	// PlaylistMaxLimit bounds one page.
	PlaylistMaxLimit = 200
	// PlaylistMaxItems bounds one resolved playlist across pages.
	PlaylistMaxItems = 5000
)

// PlaylistRequest asks for one page of a public playlist.
type PlaylistRequest struct {
	PlaylistID string
	Cursor     string
	Limit      int
}

// PlaylistItem is one ordered entry. It carries identity and display metadata only.
type PlaylistItem struct {
	VideoID    string `json:"video_id"`
	Title      string `json:"title"`
	Channel    string `json:"channel,omitempty"`
	DurationMS int64  `json:"duration_ms,omitempty"`
	Position   int    `json:"position"`
}

// PlaylistPage is one page of a resolved playlist plus an opaque continuation cursor.
type PlaylistPage struct {
	PlaylistID string         `json:"playlist_id"`
	Title      string         `json:"title,omitempty"`
	Channel    string         `json:"channel,omitempty"`
	Items      []PlaylistItem `json:"items"`
	NextCursor string         `json:"next_cursor,omitempty"`
	Total      int            `json:"total,omitempty"`
	Truncated  bool           `json:"truncated,omitempty"`
}

// NormalizePlaylistID accepts a bare playlist id or a playlist URL and returns the
// canonical id. It rejects anything that is not a playlist id we can safely build a
// request from.
func NormalizePlaylistID(raw string) (string, error) {
	value := strings.TrimSpace(raw)
	if value == "" {
		return "", fmt.Errorf("%w: playlist_id is required", ErrInvalidInput)
	}
	if strings.Contains(value, "://") || strings.Contains(value, "list=") {
		parsed, err := parsePlaylistURL(value)
		if err != nil {
			return "", err
		}
		value = parsed
	}
	if len(value) < 2 || len(value) > 64 {
		return "", fmt.Errorf("%w: playlist_id length", ErrInvalidInput)
	}
	for _, r := range value {
		switch {
		case r >= 'a' && r <= 'z', r >= 'A' && r <= 'Z', r >= '0' && r <= '9', r == '_', r == '-':
		default:
			return "", fmt.Errorf("%w: playlist_id characters", ErrInvalidInput)
		}
	}
	return value, nil
}

// validatedVideoID returns id when it is a syntactically valid video id, else "".
func validatedVideoID(id string) string {
	out, err := ValidateVideoID(id)
	if err != nil {
		return ""
	}
	return out
}

// parsePlaylistURL extracts the list= parameter without importing net/url into the
// hot path of search, keeping the accepted surface explicit.
func parsePlaylistURL(value string) (string, error) {
	const marker = "list="
	idx := strings.Index(value, marker)
	if idx < 0 {
		return "", fmt.Errorf("%w: playlist URL has no list parameter", ErrInvalidInput)
	}
	rest := value[idx+len(marker):]
	if cut := strings.IndexAny(rest, "&#"); cut >= 0 {
		rest = rest[:cut]
	}
	rest = strings.TrimSpace(rest)
	if rest == "" {
		return "", fmt.Errorf("%w: playlist URL has an empty list parameter", ErrInvalidInput)
	}
	return rest, nil
}

// EncodePlaylistCursor builds the opaque cursor for a page kind and token/offset.
func encodePlaylistCursor(kind, value string) string {
	if strings.TrimSpace(value) == "" {
		return ""
	}
	return base64.RawURLEncoding.EncodeToString([]byte(kind + ":" + value))
}

func decodePlaylistCursor(cursor string) (kind, value string, err error) {
	cursor = strings.TrimSpace(cursor)
	if cursor == "" {
		return "", "", nil
	}
	raw, decodeErr := base64.RawURLEncoding.DecodeString(cursor)
	if decodeErr != nil {
		return "", "", fmt.Errorf("%w: cursor is not valid", ErrInvalidInput)
	}
	parts := strings.SplitN(string(raw), ":", 2)
	if len(parts) != 2 || parts[0] == "" {
		return "", "", fmt.Errorf("%w: cursor payload is invalid", ErrInvalidInput)
	}
	return parts[0], parts[1], nil
}

// ResolvePlaylist resolves one page. InnerTube is preferred when enabled; the yt-dlp
// flat-playlist extractor is the documented fallback (and the only path for playlist
// shapes InnerTube pagination cannot page).
func (s *Service) ResolvePlaylist(ctx context.Context, req PlaylistRequest) (PlaylistPage, error) {
	if s == nil {
		return PlaylistPage{}, fmt.Errorf("%w: service is nil", ErrInvalidInput)
	}
	if ctx == nil {
		ctx = context.Background()
	}
	if err := ctx.Err(); err != nil {
		return PlaylistPage{}, err
	}
	playlistID, err := NormalizePlaylistID(req.PlaylistID)
	if err != nil {
		return PlaylistPage{}, err
	}
	cfg := s.currentConfig()
	if !cfg.Enabled {
		return PlaylistPage{}, fmt.Errorf("%w: youtube source is disabled", ErrDisabled)
	}
	limit := req.Limit
	if limit <= 0 {
		limit = PlaylistDefaultLimit
	}
	if limit > PlaylistMaxLimit {
		limit = PlaylistMaxLimit
	}
	kind, token, err := decodePlaylistCursor(req.Cursor)
	if err != nil {
		return PlaylistPage{}, err
	}

	cap := s.Probe(ctx)
	if cap.State != CapabilityReady {
		return PlaylistPage{}, fmt.Errorf("%w: %s", ErrBinaryMissing, cap.State)
	}

	if cfg.UseYouTubeMusicAPI && kind != "off" {
		page, ytmErr := s.browseYTMPlaylist(ctx, playlistID, kind, token, limit)
		if ytmErr == nil && len(page.Items) > 0 {
			s.forgetSessionIssue()
			return page, nil
		}
		if ytmErr != nil {
			s.noteSessionIssue(ytmErr)
			if state, _ := classifySessionError(ytmErr); state == SessionPrivate || state == SessionAgeWall {
				return PlaylistPage{}, ytmErr
			}
		}
	}

	page, dlpErr := s.resolvePlaylistYtDlp(ctx, playlistID, token, limit)
	if dlpErr != nil {
		s.noteSessionIssue(dlpErr)
		return PlaylistPage{}, dlpErr
	}
	s.forgetSessionIssue()
	return page, nil
}

// browseYTMPlaylist resolves one InnerTube page. kind/token are the decoded cursor.
func (s *Service) browseYTMPlaylist(ctx context.Context, playlistID, kind, token string, limit int) (PlaylistPage, error) {
	payload := map[string]any{"browseId": "VL" + playlistID}
	if kind == "it" && token != "" {
		payload = map[string]any{"continuation": token}
	}
	doc, err := s.postYTM(ctx, "/youtubei/v1/browse?prettyPrint=false", payload)
	if err != nil {
		return PlaylistPage{}, err
	}
	page := parseYTMPlaylistPage(playlistID, doc, limit)
	if page.Title == "" {
		page.Title = playlistID
	}
	return page, nil
}

// parseYTMPlaylistPage walks the browse document for playlist entries and the next
// continuation token. It is deliberately tolerant: YouTube renames wrapper keys over
// time, so entries are recognised by carrying a playlistItemData.videoId.
func parseYTMPlaylistPage(playlistID string, doc map[string]any, limit int) PlaylistPage {
	page := PlaylistPage{PlaylistID: playlistID, Items: make([]PlaylistItem, 0, limit)}

	var walkEntries func(node map[string]any)
	walkEntries = func(node map[string]any) {
		if node == nil || len(page.Items) >= limit {
			return
		}
		if strVal(mapVal(node, "playlistItemData"), "videoId") != "" {
			if item, ok := playlistItemFromRenderer(node); ok {
				for _, existing := range page.Items {
					if existing.VideoID == item.VideoID {
						return
					}
				}
				item.Position = len(page.Items)
				page.Items = append(page.Items, item)
			}
			return
		}
		for _, value := range node {
			switch typed := value.(type) {
			case map[string]any:
				walkEntries(typed)
			case []any:
				if len(page.Items) >= limit {
					return
				}
				for _, entry := range typed {
					if child, ok := entry.(map[string]any); ok {
						walkEntries(child)
					}
				}
			}
		}
	}
	walkEntries(doc)

	if header := findYTMPlaylistTitle(doc); header != "" && page.Title == "" {
		page.Title = header
	}
	if channel := findYTMPlaylistChannel(doc); channel != "" {
		page.Channel = channel
	}
	// Newer browse responses carry continuationCommand.token; shelf responses carry
	// continuations[].nextContinuationData.continuation. Accept both.
	for _, cont := range collectKeyMaps(doc, "continuationCommand", 0) {
		if token := strVal(cont, "token"); token != "" {
			page.NextCursor = encodePlaylistCursor("it", token)
			break
		}
	}
	if page.NextCursor == "" {
		for _, next := range collectKeyMaps(doc, "nextContinuationData", 0) {
			if token := strVal(next, "continuation"); token != "" {
				page.NextCursor = encodePlaylistCursor("it", token)
				break
			}
		}
	}
	return page
}

func playlistItemFromRenderer(node map[string]any) (PlaylistItem, bool) {
	videoID := validatedVideoID(strVal(mapVal(node, "playlistItemData"), "videoId"))
	if videoID == "" {
		return PlaylistItem{}, false
	}
	item := PlaylistItem{VideoID: videoID}
	item.Title = strings.TrimSpace(extractFlexColumnText(node, 0))
	if item.Title == "" {
		item.Title = strings.TrimSpace(extractRunsText(mapVal(mapVal(node, "title"), "runs")))
	}
	if item.Title == "" {
		return PlaylistItem{}, false
	}
	artists, album, _, _, durationMS := parseYTMFlexMetadata(node, 1)
	if len(artists) > 0 {
		item.Channel = artists[0]
	} else {
		item.Channel = strings.TrimSpace(extractFlexColumnText(node, 1))
	}
	if item.Channel == "" {
		item.Channel = album
	}
	item.DurationMS = durationMS
	return item, true
}

func findYTMPlaylistTitle(doc map[string]any) string {
	for _, header := range collectKeyMaps(doc, "musicDetailHeaderRenderer", 0) {
		if title := strings.TrimSpace(extractRunsText(mapVal(header, "title"))); title != "" {
			return title
		}
	}
	for _, response := range collectKeyMaps(doc, "musicPlaylistShelfRenderer", 0) {
		if title := strings.TrimSpace(extractRunsText(mapVal(response, "title"))); title != "" {
			return title
		}
	}
	return ""
}

func findYTMPlaylistChannel(doc map[string]any) string {
	for _, header := range collectKeyMaps(doc, "musicDetailHeaderRenderer", 0) {
		for _, subtitle := range collectKeyMaps(header, "musicResponsiveListItemFlexColumnRenderer", 0) {
			if text := strings.TrimSpace(extractRunsText(mapVal(subtitle, "text"))); text != "" {
				return text
			}
		}
	}
	return ""
}

// resolvePlaylistYtDlp is the flat-playlist fallback. It pages by offset and never
// downloads media.
func (s *Service) resolvePlaylistYtDlp(ctx context.Context, playlistID, token string, limit int) (PlaylistPage, error) {
	offset := 0
	if token != "" {
		parsed, err := strconv.Atoi(token)
		if err != nil || parsed < 0 {
			return PlaylistPage{}, fmt.Errorf("%w: playlist cursor offset", ErrInvalidInput)
		}
		offset = parsed
	}
	if offset >= PlaylistMaxItems {
		return PlaylistPage{}, fmt.Errorf("%w: playlist offset beyond the cap", ErrInvalidInput)
	}
	cfg := s.currentConfig()
	cmd := ytdlp.New().
		SetExecutable(cfg.BinaryPath).
		SetSeparateProcessGroup(true).
		SetCancelMaxWait(3 * time.Second).
		SkipDownload().
		FlatPlaylist().
		DumpSingleJSON().
		NoWarnings().
		IgnoreErrors().
		NoColors().
		SocketTimeout(15).
		PlaylistStart(offset + 1).
		PlaylistEnd(offset + limit)
	s.applyAuth(cmd)

	runCtx, cancel := context.WithTimeout(ctx, 30*time.Second)
	defer cancel()
	res, err := cmd.Run(runCtx, "https://music.youtube.com/playlist?list="+playlistID)
	if err != nil {
		return PlaylistPage{}, s.classifyCommandError(ctx, runCtx, res, err)
	}
	infos, perr := parseExtractedOutputs(res)
	if perr != nil {
		return PlaylistPage{}, perr
	}
	page := PlaylistPage{PlaylistID: playlistID, Items: make([]PlaylistItem, 0, limit)}
	// -J returns one playlist document whose Entries hold the flat items; expand it so
	// both shapes (bare video list and playlist envelope) are handled.
	leaves := make([]*ytdlp.ExtractedInfo, 0, len(infos))
	for _, info := range infos {
		if info == nil {
			continue
		}
		if len(info.Entries) > 0 {
			leaves = append(leaves, info.Entries...)
			continue
		}
		leaves = append(leaves, info)
	}
	for _, info := range leaves {
		if info == nil {
			continue
		}
		videoID := validatedVideoID(info.ID)
		title := ""
		if info.Title != nil {
			title = strings.TrimSpace(*info.Title)
		}
		if videoID == "" || title == "" {
			continue
		}
		item := PlaylistItem{VideoID: videoID, Title: title, Position: len(page.Items)}
		if info.Channel != nil {
			item.Channel = strings.TrimSpace(*info.Channel)
		} else if info.Uploader != nil {
			item.Channel = strings.TrimSpace(*info.Uploader)
		}
		if info.Duration != nil {
			item.DurationMS = int64(*info.Duration * 1000)
		}
		page.Items = append(page.Items, item)
		if len(page.Items) >= limit {
			break
		}
	}
	if len(page.Items) == limit {
		page.NextCursor = encodePlaylistCursor("off", strconv.Itoa(offset+len(page.Items)))
	}
	if offset+len(page.Items) >= PlaylistMaxItems {
		page.Truncated = true
		page.NextCursor = ""
	}
	return page, nil
}
