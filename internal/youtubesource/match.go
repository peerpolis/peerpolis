package youtubesource

import (
	"fmt"
	"math"
	"regexp"
	"sort"
	"strings"
	"unicode"

	"github.com/lrstanley/go-ytdlp"
	"golang.org/x/text/unicode/norm"
)

const (
	// VideoTypeATV identifies an official YouTube Music Art Track (" - Topic" / studio audio).
	VideoTypeATV = "atv"
	// VideoTypeOMV identifies an official music video (artist channel / VEVO / label).
	VideoTypeOMV = "omv"
	// VideoTypeUGC identifies user-generated or unverified uploads.
	VideoTypeUGC = "ugc"
)

var (
	videoIDRe = regexp.MustCompile(`^[A-Za-z0-9_-]{11}$`)
	albumIDRe = regexp.MustCompile(`^[A-Za-z0-9_-]{2,64}$`)

	noiseTagRe = regexp.MustCompile(`(?i)[\(\[](?:official\s+(?:music\s+|hd\s+|4k\s+)?(?:audio|video|visualizer|lyric\s*video)|(?:music|lyric)\s+video|(?:v[íi]deo|clipe|[áa]udio)\s+oficial|lyrics?|audio(?:\s+only)?|hd|4k|hq|explicit|remaster(?:ed)?(?:\s+\d{4})?|topic)[\)\]]`)

	liveVersionRe = regexp.MustCompile(`(?i)(?:^|[\s\(\[\-\/\|])(?:live(?:\s+(?:at|in|from|on|session|performance|version|recording))?|ao\s+vivo|en\s+vivo|in\s+concert|concert|festival|unplugged|mtv\s+unplugged|bootleg|fancam|audience\s+recording|tiny\s+desk)(?:$|[\s\)\]\-\/\|])`)
	derivativeRe  = regexp.MustCompile(`(?i)(?:^|[\s\(\[\-\/\|])(?:cover|karaoke|instrumental|tribute|nightcore|slowed(?:\s*\+\s*reverb)?|sped\s+up|8d\s+audio|bass\s+boosted|acoustic\s+cover|piano\s+cover|guitar\s+cover)(?:$|[\s\)\]\-\/\|])`)
)

const (
	maxSearchQueryBytes      = 256
	minTrackDurationMS       = int64(15_000)
	maxSingleTrackDurationMS = int64(20 * 60_000)
	maxDurationDeltaMS       = int64(45_000)
)

// ValidateVideoID enforces YouTube's canonical 11-character video identifier.
func ValidateVideoID(id string) (string, error) {
	id = strings.TrimSpace(id)
	if !videoIDRe.MatchString(id) {
		return "", fmt.Errorf("%w: invalid video_id", ErrInvalidInput)
	}
	return id, nil
}

// ValidateAlbumID enforces safe playlist/album identifier characters.
func ValidateAlbumID(id string) (string, error) {
	id = strings.TrimSpace(id)
	if !albumIDRe.MatchString(id) {
		return "", fmt.Errorf("%w: invalid album_id", ErrInvalidInput)
	}
	return id, nil
}

// SanitizeSearchQuery strips control characters, collapses whitespace, strips
// leading '-' (defense-in-depth against flag interpretation), and caps length.
func SanitizeSearchQuery(raw string) (string, error) {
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
	cleaned = strings.TrimLeft(cleaned, "- \t")
	cleaned = strings.TrimSpace(cleaned)
	if cleaned == "" {
		return "", fmt.Errorf("%w: search query must not be empty", ErrInvalidInput)
	}
	if len(cleaned) > maxSearchQueryBytes {
		cut := maxSearchQueryBytes
		for cut > 0 && (cleaned[cut]&0xC0) == 0x80 {
			cut--
		}
		cleaned = strings.TrimSpace(cleaned[:cut])
	}
	if cleaned == "" {
		return "", fmt.Errorf("%w: search query must not be empty", ErrInvalidInput)
	}
	return cleaned, nil
}

// buildSearchQuery constructs the sanitized ytsearch query string from SearchRequest.
func buildSearchQuery(req SearchRequest) (string, error) {
	raw := strings.TrimSpace(req.Query)
	if raw == "" {
		parts := make([]string, 0, 3)
		if artist := strings.TrimSpace(req.Artist); artist != "" {
			parts = append(parts, artist)
		}
		if title := strings.TrimSpace(req.Title); title != "" {
			parts = append(parts, title)
		}
		if req.Kind == SearchKindAlbum {
			if album := strings.TrimSpace(req.Album); album != "" {
				parts = append(parts, album)
			}
			if len(parts) > 0 {
				parts = append(parts, "full album")
			}
		} else if len(parts) == 0 && strings.TrimSpace(req.Album) != "" {
			parts = append(parts, strings.TrimSpace(req.Album))
		}
		raw = strings.Join(parts, " ")
	}
	return SanitizeSearchQuery(raw)
}

// NormalizeArtist cleans YouTube Music "- Topic" channel suffixes.
func NormalizeArtist(raw string) string {
	s := strings.TrimSpace(raw)
	if strings.HasSuffix(s, " - Topic") {
		s = strings.TrimSpace(strings.TrimSuffix(s, " - Topic"))
	}
	return s
}

// NormalizeTitle strips parenthetical/bracket noise tags and collapses spaces.
func NormalizeTitle(raw string) string {
	s := noiseTagRe.ReplaceAllString(raw, " ")
	return strings.Join(strings.Fields(s), " ")
}

func normalizeToken(raw string) string {
	// Decompose via NFD and drop combining marks so accented titles/artists
	// (e.g., "José" vs "Jose") match ASCII queries consistently.
	s := norm.NFD.String(strings.ToLower(NormalizeTitle(raw)))
	var b strings.Builder
	b.Grow(len(s))
	lastSpace := true
	for _, r := range s {
		if unicode.Is(unicode.Mn, r) {
			continue
		}
		if unicode.IsLetter(r) || unicode.IsDigit(r) {
			b.WriteRune(r)
			lastSpace = false
		} else if !lastSpace {
			b.WriteRune(' ')
			lastSpace = true
		}
	}
	return strings.TrimSpace(b.String())
}

func compactArtistToken(raw string) string {
	s := normalizeToken(raw)
	if s == "" {
		return ""
	}
	s = strings.ReplaceAll(s, " ", "")
	if len(s) > 4 && strings.HasSuffix(s, "vevo") {
		s = strings.TrimSuffix(s, "vevo")
	}
	if len(s) > 8 && strings.HasSuffix(s, "official") {
		s = strings.TrimSuffix(s, "official")
	}
	return s
}

func compactAlphaNum(raw string) string {
	return strings.ReplaceAll(normalizeToken(raw), " ", "")
}

func allowedDurationDeltaMS(wantDurationMS int64) int64 {
	if wantDurationMS <= 0 {
		return maxDurationDeltaMS
	}
	prop := wantDurationMS / 4 // 25% margin for intros/outros on longer tracks
	if prop < maxDurationDeltaMS {
		return maxDurationDeltaMS
	}
	if prop > 90_000 {
		return 90_000
	}
	return prop
}

// candidateFromExtracted converts yt-dlp ExtractedInfo into a sanitized Candidate
// with zero upstream media URLs exposed.
func candidateFromExtracted(info *ytdlp.ExtractedInfo) (Candidate, bool) {
	if info == nil {
		return Candidate{}, false
	}
	vid, err := ValidateVideoID(info.ID)
	if err != nil {
		return Candidate{}, false
	}
	if isRejectedLiveOrAvailability(info) {
		return Candidate{}, false
	}

	title := derefStr(info.Track)
	if title == "" {
		title = derefStr(info.Title)
	}
	title = strings.TrimSpace(title)
	if title == "" {
		return Candidate{}, false
	}

	rawChannel := firstNonEmpty(derefStr(info.Channel), derefStr(info.Uploader))
	isTopicChannel := strings.HasSuffix(strings.TrimSpace(rawChannel), " - Topic")

	artist := ""
	if len(info.Artists) > 0 {
		artist = strings.Join(info.Artists, ", ")
	}
	if artist == "" {
		artist = derefStr(info.Artist)
	}
	if artist == "" {
		artist = derefStr(info.Creator)
	}
	if artist == "" {
		artist = NormalizeArtist(rawChannel)
	}

	album := strings.TrimSpace(derefStr(info.Album))
	isOfficial := isTopicChannel || (derefStr(info.Track) != "" && album != "")

	var durationMS int64
	if info.Duration != nil && *info.Duration > 0 {
		durationMS = int64(math.Round(*info.Duration * 1000))
	}

	var trackNo, discNo, year int
	if info.TrackNumber != nil && *info.TrackNumber > 0 {
		trackNo = int(math.Round(*info.TrackNumber))
	} else if info.PlaylistIndex != nil && *info.PlaylistIndex > 0 {
		trackNo = *info.PlaylistIndex
	}
	if info.DiscNumber != nil && *info.DiscNumber > 0 {
		discNo = int(math.Round(*info.DiscNumber))
	}
	if info.ReleaseYear != nil && *info.ReleaseYear > 0 {
		year = *info.ReleaseYear
	} else if rd := derefStr(info.ReleaseDate); len(rd) >= 4 {
		year = parseYearPrefix(rd[:4])
	} else if ud := derefStr(info.UploadDate); len(ud) >= 4 {
		year = parseYearPrefix(ud[:4])
	}

	formats := collectAudioFormatLabels(info)
	thumb := sanitizeThumbnailURL(info.ThumbnailURL())

	videoType := VideoTypeUGC
	if isTopicChannel {
		videoType = VideoTypeATV
	} else if isOfficial {
		videoType = VideoTypeOMV
	}

	return Candidate{
		VideoID:          vid,
		AlbumID:          derefStr(info.PlaylistID),
		Title:            title,
		Artist:           strings.TrimSpace(artist),
		Album:            album,
		TrackNo:          trackNo,
		DiscNo:           discNo,
		Year:             year,
		DurationMS:       durationMS,
		ThumbnailURL:     thumb,
		IsOfficialMusic:  isOfficial,
		VideoType:        videoType,
		AvailableFormats: formats,
	}, true
}

func isRejectedLiveOrAvailability(info *ytdlp.ExtractedInfo) bool {
	if info.IsLive != nil && *info.IsLive {
		return true
	}
	if info.LiveStatus != nil {
		switch string(*info.LiveStatus) {
		case "is_live", "is_upcoming":
			return true
		}
	}
	if info.Availability != nil {
		switch string(*info.Availability) {
		case "private", "needs_auth", "subscriber_only", "premium_only":
			return true
		}
	}
	return false
}

func collectAudioFormatLabels(info *ytdlp.ExtractedInfo) []string {
	seen := make(map[string]struct{})
	out := make([]string, 0, 4)
	add := func(label string) {
		label = strings.ToLower(strings.TrimSpace(label))
		if label == "" {
			return
		}
		if _, ok := seen[label]; ok {
			return
		}
		seen[label] = struct{}{}
		out = append(out, label)
	}
	for _, f := range info.Formats {
		if f == nil {
			continue
		}
		// Audio-capable or audio-only formats.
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
		if strings.Contains(acodec, "opus") || ext == "opus" {
			add("opus")
		} else if ext == "m4a" || strings.Contains(acodec, "mp4a") {
			add("m4a")
		} else if ext != "" {
			add(ext)
		}
	}
	if len(out) == 0 && info.Extension != "" {
		add(info.Extension)
	}
	sort.Strings(out)
	return out
}

// ScoreCandidate computes a deterministic 0..100 match score and reports whether
// the candidate passes hard quality/duration gates for req.
func ScoreCandidate(req SearchRequest, cand Candidate) (float64, bool) {
	return ScoreCandidateWithConfig(req, cand, true, !req.IncludeUnofficial)
}

// ScoreCandidateWithConfig computes a deterministic 0..100 match score with explicit
// policy toggles for official-music preference and unofficial live/derivative filtering.
func ScoreCandidateWithConfig(req SearchRequest, cand Candidate, preferOfficial, rejectUnofficialLive bool) (float64, bool) {
	if rejectUnofficialLive && !req.IncludeUnofficial && isUnofficialLiveOrDerivativeMismatch(req, cand) {
		return 0, false
	}
	if req.Kind != SearchKindAlbum && cand.DurationMS > 0 {
		if cand.DurationMS < minTrackDurationMS {
			return 0, false
		}
		maxAllowed := maxSingleTrackDurationMS
		if req.DurationMS > 15*60_000 {
			maxAllowed = req.DurationMS + 5*60_000
		}
		if cand.DurationMS > maxAllowed {
			return 0, false
		}
		if req.DurationMS > 0 {
			delta := cand.DurationMS - req.DurationMS
			if delta < 0 {
				delta = -delta
			}
			if delta > allowedDurationDeltaMS(req.DurationMS) {
				return 0, false
			}
		}
	}

	wantTitle := normalizeToken(req.Title)
	if wantTitle == "" && req.Kind == SearchKindAlbum {
		wantTitle = normalizeToken(req.Album)
	}
	if wantTitle == "" {
		wantTitle = normalizeToken(req.Query)
	}
	wantArtist := normalizeToken(req.Artist)

	candTitle := normalizeToken(cand.Title)
	candArtist := normalizeToken(cand.Artist)

	var score float64
	strongTitleMatch := wantTitle == ""

	// Title scoring (up to 45 pts).
	if wantTitle != "" {
		switch {
		case candTitle == wantTitle:
			score += 45
			strongTitleMatch = true
		case strings.Contains(candTitle, wantTitle) || strings.Contains(wantTitle, candTitle):
			score += 32
			strongTitleMatch = true
		default:
			overlap := tokenOverlapRatio(wantTitle, candTitle)
			if overlap < 0.45 {
				return 0, false
			}
			score += 30 * overlap
			strongTitleMatch = overlap >= 0.75
		}
	} else {
		score += 20
	}

	// Artist scoring (up to 25 pts).
	// Note: flat ytsearch results frequently fall back cand.Artist to the uploader/channel
	// name (e.g. a label, VEVO, or fan upload). Only hard-reject an artist mismatch when
	// official music signals conflict with wantArtist or the title match is ambiguous.
	if wantArtist != "" {
		wantArtistCompact := compactArtistToken(req.Artist)
		candArtistCompact := compactArtistToken(cand.Artist)
		candTitleCompact := compactAlphaNum(cand.Title)
		switch {
		case candArtist == wantArtist || (wantArtistCompact != "" && candArtistCompact == wantArtistCompact):
			score += 25
		case strings.Contains(candArtist, wantArtist) || strings.Contains(wantArtist, candArtist) ||
			strings.Contains(candTitle, wantArtist) ||
			(wantArtistCompact != "" && (strings.Contains(candArtistCompact, wantArtistCompact) || strings.Contains(candTitleCompact, wantArtistCompact))):
			score += 18
		default:
			overlap := tokenOverlapRatio(wantArtist, candArtist)
			if overlap >= 0.5 {
				score += 15 * overlap
			} else if candArtist != "" {
				if cand.IsOfficialMusic || !strongTitleMatch {
					return 0, false
				}
				// Allow non-Topic uploader uploads (record labels, lyric channels) when
				// title matches cleanly, ranking them behind artist-confirmed results.
				score -= 5
			}
		}
	} else {
		score += 10
	}

	// Duration proximity (up to 20 pts).
	if req.DurationMS > 0 && cand.DurationMS > 0 {
		delta := cand.DurationMS - req.DurationMS
		if delta < 0 {
			delta = -delta
		}
		switch {
		case delta <= 3_000:
			score += 20
		case delta <= 10_000:
			score += 10
		case delta <= 20_000:
			score += 0
		default:
			score -= 10
		}
	}

	// Official / Topic music signal and YouTube Music tier preference.
	if cand.IsOfficialMusic {
		score += 10
	}
	if preferOfficial {
		switch cand.VideoType {
		case VideoTypeATV:
			score += 12
		case VideoTypeOMV:
			score += 4
		case VideoTypeUGC:
			score -= 6
		}
		if cand.OfficialAlbum {
			score += 8
		}
	}

	if score < 0 {
		score = 0
	}
	if score > 100 {
		score = 100
	}
	return math.Round(score*10) / 10, true
}

func isUnofficialLiveOrDerivativeMismatch(req SearchRequest, cand Candidate) bool {
	reqText := strings.Join([]string{req.Title, req.Album, req.Query}, " ")
	candText := strings.Join([]string{cand.Title, cand.Album}, " ")
	if !liveVersionRe.MatchString(reqText) && liveVersionRe.MatchString(candText) {
		return true
	}
	if !derivativeRe.MatchString(reqText) && derivativeRe.MatchString(candText) {
		return true
	}
	return false
}

func tokenOverlapRatio(a, b string) float64 {
	ta := strings.Fields(a)
	tb := strings.Fields(b)
	if len(ta) == 0 || len(tb) == 0 {
		return 0
	}
	setB := make(map[string]struct{}, len(tb))
	for _, w := range tb {
		setB[w] = struct{}{}
	}
	hits := 0
	for _, w := range ta {
		if _, ok := setB[w]; ok {
			hits++
		}
	}
	denom := len(ta)
	if len(tb) > denom {
		denom = len(tb)
	}
	return float64(hits) / float64(denom)
}

func sanitizeThumbnailURL(raw string) string {
	raw = strings.TrimSpace(raw)
	if raw == "" {
		return ""
	}
	if strings.HasPrefix(raw, "https://") {
		return raw
	}
	return ""
}

func derefStr(p *string) string {
	if p == nil {
		return ""
	}
	return *p
}

func firstNonEmpty(values ...string) string {
	for _, v := range values {
		if s := strings.TrimSpace(v); s != "" {
			return s
		}
	}
	return ""
}

func parseYearPrefix(s string) int {
	if len(s) != 4 {
		return 0
	}
	y := 0
	for _, r := range s {
		if r < '0' || r > '9' {
			return 0
		}
		y = y*10 + int(r-'0')
	}
	if y < 1900 || y > 2100 {
		return 0
	}
	return y
}
