package api

import (
	"encoding/json"
	"encoding/xml"
	"io"
	"net/http"
	"path"
	"strings"
	"time"

	"github.com/peerpolis/peerpolis/internal/library"
)

const (
	// subsonicAPIVersion is the advertised Subsonic REST API version. The client's
	// "v" parameter is accepted and never enforced (enforcing it breaks newer clients).
	subsonicAPIVersion = "1.16.1"

	subsonicErrGeneric          = 0
	subsonicErrMissingParameter = 10
	subsonicErrWrongCredentials = 40
	subsonicErrNotSupported     = 42
	subsonicErrNotAuthorized    = 50
	subsonicErrNotFound         = 70
)

// subsonicEnvelope is the single response document for every .view method.
type subsonicEnvelope struct {
	XMLName xml.Name       `xml:"subsonic-response" json:"-"`
	Xmlns   string         `xml:"xmlns,attr,omitempty" json:"-"`
	Status  string         `xml:"status,attr" json:"status"`
	Version string         `xml:"version,attr" json:"version"`
	Error   *subsonicError `xml:"error,omitempty" json:"error,omitempty"`

	License                *subsonicLicense       `xml:"license,omitempty" json:"license,omitempty"`
	Artists                *subsonicArtists       `xml:"artists,omitempty" json:"artists,omitempty"`
	Artist                 *subsonicArtist        `xml:"artist,omitempty" json:"artist,omitempty"`
	Album                  *subsonicAlbum         `xml:"album,omitempty" json:"album,omitempty"`
	Song                   *subsonicChild         `xml:"song,omitempty" json:"song,omitempty"`
	MusicFolders           *subsonicMusicFolders  `xml:"musicFolders,omitempty" json:"musicFolders,omitempty"`
	OpenSubsonicExtensions *subsonicExtensionList `xml:"openSubsonicExtensions,omitempty" json:"openSubsonicExtensions,omitempty"`
}

// subsonicJSONWrapper is the single-key JSON shape {"subsonic-response":{...}}.
type subsonicJSONWrapper struct {
	Response *subsonicEnvelope `json:"subsonic-response"`
}

type subsonicError struct {
	Code    int    `xml:"code,attr" json:"code"`
	Message string `xml:"message,attr,omitempty" json:"message,omitempty"`
}

type subsonicLicense struct {
	Valid          bool   `xml:"valid,attr" json:"valid"`
	Email          string `xml:"email,attr,omitempty" json:"email,omitempty"`
	LicenseExpires string `xml:"licenseExpires,attr,omitempty" json:"licenseExpires,omitempty"`
}

type subsonicArtists struct {
	IgnoredArticles string          `xml:"ignoredArticles,attr" json:"ignoredArticles"`
	Index           []subsonicIndex `xml:"index" json:"index"`
}

type subsonicIndex struct {
	Name    string           `xml:"name,attr" json:"name"`
	Artists []subsonicArtist `xml:"artist" json:"artist"`
}

type subsonicArtist struct {
	ID         string          `xml:"id,attr" json:"id"`
	Name       string          `xml:"name,attr" json:"name"`
	CoverArt   string          `xml:"coverArt,attr,omitempty" json:"coverArt,omitempty"`
	AlbumCount int             `xml:"albumCount,attr" json:"albumCount"`
	Albums     []subsonicAlbum `xml:"album" json:"album,omitempty"`
}

type subsonicAlbum struct {
	ID        string          `xml:"id,attr" json:"id"`
	Name      string          `xml:"name,attr" json:"name"`
	Artist    string          `xml:"artist,attr,omitempty" json:"artist,omitempty"`
	ArtistID  string          `xml:"artistId,attr,omitempty" json:"artistId,omitempty"`
	CoverArt  string          `xml:"coverArt,attr,omitempty" json:"coverArt,omitempty"`
	SongCount int             `xml:"songCount,attr" json:"songCount"`
	Duration  int64           `xml:"duration,attr" json:"duration"`
	Created   string          `xml:"created,attr,omitempty" json:"created,omitempty"`
	Year      int             `xml:"year,attr,omitempty" json:"year,omitempty"`
	Songs     []subsonicChild `xml:"song" json:"song,omitempty"`
}

type subsonicChild struct {
	ID          string `xml:"id,attr" json:"id"`
	Parent      string `xml:"parent,attr,omitempty" json:"parent,omitempty"`
	IsDir       bool   `xml:"isDir,attr" json:"isDir"`
	Title       string `xml:"title,attr" json:"title"`
	Album       string `xml:"album,attr,omitempty" json:"album,omitempty"`
	Artist      string `xml:"artist,attr,omitempty" json:"artist,omitempty"`
	Track       int    `xml:"track,attr,omitempty" json:"track,omitempty"`
	DiscNumber  int    `xml:"discNumber,attr,omitempty" json:"discNumber,omitempty"`
	Year        int    `xml:"year,attr,omitempty" json:"year,omitempty"`
	Genre       string `xml:"genre,attr,omitempty" json:"genre,omitempty"`
	CoverArt    string `xml:"coverArt,attr,omitempty" json:"coverArt,omitempty"`
	Size        int64  `xml:"size,attr" json:"size"`
	ContentType string `xml:"contentType,attr,omitempty" json:"contentType,omitempty"`
	Suffix      string `xml:"suffix,attr,omitempty" json:"suffix,omitempty"`
	Duration    int64  `xml:"duration,attr" json:"duration"`
	BitRate     uint32 `xml:"bitRate,attr,omitempty" json:"bitRate,omitempty"`
	Path        string `xml:"path,attr,omitempty" json:"path,omitempty"`
	AlbumID     string `xml:"albumId,attr,omitempty" json:"albumId,omitempty"`
	ArtistID    string `xml:"artistId,attr,omitempty" json:"artistId,omitempty"`
}

type subsonicMusicFolders struct {
	MusicFolders []subsonicMusicFolder `xml:"musicFolder" json:"musicFolder"`
}

type subsonicMusicFolder struct {
	ID   string `xml:"id,attr" json:"id"`
	Name string `xml:"name,attr" json:"name"`
}

type subsonicExtensionList struct {
	Extensions []subsonicExtension `xml:"openSubsonicExtension" json:"openSubsonicExtension,omitempty"`
}

type subsonicExtension struct {
	Name     string `xml:"name,attr" json:"name"`
	Versions []int  `xml:"versions" json:"versions"`
}

// handleSubsonic routes /rest/<method>.view.
func (s *MediaServer) handleSubsonic(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodGet && r.Method != http.MethodHead {
		w.Header().Set("Allow", "GET, HEAD")
		http.Error(w, "method not allowed", http.StatusMethodNotAllowed)
		return
	}
	if !s.subsonic {
		writeSubsonicErrorStatus(w, r, http.StatusNotFound, subsonicErrNotFound, "The requested data was not found")
		return
	}
	method := strings.TrimPrefix(r.URL.Path, "/rest/")
	method = strings.TrimSuffix(method, ".view")
	if method == "" || strings.Contains(method, "/") {
		writeSubsonicError(w, r, subsonicErrNotFound, "The requested data was not found")
		return
	}
	q := r.URL.Query()
	if q.Get("apiKey") != "" {
		writeSubsonicError(w, r, subsonicErrNotSupported, "API key authentication is not supported; use username and password")
		return
	}
	user, version, client := q.Get("u"), q.Get("v"), q.Get("c")
	if user == "" || version == "" || client == "" {
		writeSubsonicError(w, r, subsonicErrMissingParameter, "Required parameter is missing")
		return
	}
	ip := clientIPString(r)
	if !s.throttle.allow(ip) {
		s.counters.authThrottled.Add(1)
		writeSubsonicError(w, r, subsonicErrWrongCredentials, "Too many failed authentication attempts")
		return
	}
	_, code := s.cred.verify(user, q.Get("t"), q.Get("s"), q.Get("p"))
	if code != 0 {
		s.counters.authFailures.Add(1)
		s.throttle.noteFailure(ip)
		message := "Wrong username or password"
		if code == subsonicErrMissingParameter {
			message = "Required parameter is missing"
		}
		writeSubsonicError(w, r, code, message)
		return
	}
	s.throttle.reset(ip)

	switch method {
	case "ping":
		s.writeSubsonic(w, r, &subsonicEnvelope{Status: "ok"})
	case "getLicense":
		s.writeSubsonic(w, r, &subsonicEnvelope{Status: "ok", License: &subsonicLicense{
			Valid: true,
			Email: "peerpolis@localhost",
		}})
	case "getMusicFolders":
		s.writeSubsonic(w, r, &subsonicEnvelope{Status: "ok", MusicFolders: &subsonicMusicFolders{
			MusicFolders: []subsonicMusicFolder{{ID: "1", Name: s.displayName}},
		}})
	case "getOpenSubsonicExtensions":
		s.writeSubsonic(w, r, &subsonicEnvelope{Status: "ok", OpenSubsonicExtensions: &subsonicExtensionList{}})
	case "getArtists":
		s.handleSubsonicGetArtists(w, r)
	case "getArtist":
		s.handleSubsonicGetArtist(w, r, q.Get("id"))
	case "getAlbum":
		s.handleSubsonicGetAlbum(w, r, q.Get("id"))
	case "getSong":
		s.handleSubsonicGetSong(w, r, q.Get("id"))
	case "stream":
		s.handleSubsonicStream(w, r, q.Get("id"))
	case "getCoverArt":
		s.handleSubsonicCoverArt(w, r, q.Get("id"))
	default:
		writeSubsonicError(w, r, subsonicErrNotFound, "The requested data was not found")
	}
}

// handleSubsonicGetArtists implements getArtists (ID3 browsing root).
func (s *MediaServer) handleSubsonicGetArtists(w http.ResponseWriter, r *http.Request) {
	artists, err := s.lib.Artists(r.Context())
	if err != nil {
		writeSubsonicError(w, r, subsonicErrGeneric, "Failed to read the library")
		return
	}
	index := make(map[string]*subsonicIndex)
	order := make([]string, 0, 32)
	for _, artist := range artists {
		name := displayArtist(artist.AlbumArtist)
		letter := subsonicIndexLetter(name)
		entry, ok := index[letter]
		if !ok {
			entry = &subsonicIndex{Name: letter}
			index[letter] = entry
			order = append(order, letter)
		}
		entry.Artists = append(entry.Artists, subsonicArtist{
			ID:         library.ArtistObjectID(artist.AlbumArtist),
			Name:       name,
			AlbumCount: artist.AlbumCount,
		})
	}
	sortSubsonicIndexOrder(order)
	out := &subsonicArtists{Index: make([]subsonicIndex, 0, len(order))}
	for _, letter := range order {
		out.Index = append(out.Index, *index[letter])
	}
	s.writeSubsonic(w, r, &subsonicEnvelope{Status: "ok", Artists: out})
}

// handleSubsonicGetArtist implements getArtist.
func (s *MediaServer) handleSubsonicGetArtist(w http.ResponseWriter, r *http.Request, id string) {
	if strings.TrimSpace(id) == "" {
		writeSubsonicError(w, r, subsonicErrMissingParameter, "Required parameter is missing")
		return
	}
	name, err := s.lib.ArtistByObjectID(r.Context(), id)
	if err != nil {
		writeSubsonicError(w, r, subsonicErrNotFound, "The requested data was not found")
		return
	}
	albums, err := s.lib.ArtistAlbums(r.Context(), name)
	if err != nil {
		writeSubsonicError(w, r, subsonicErrGeneric, "Failed to read the library")
		return
	}
	artist := &subsonicArtist{
		ID:         library.ArtistObjectID(name),
		Name:       displayArtist(name),
		AlbumCount: len(albums),
		Albums:     make([]subsonicAlbum, 0, len(albums)),
	}
	for _, group := range albums {
		artist.Albums = append(artist.Albums, subsonicAlbumFromGroup(group))
	}
	s.writeSubsonic(w, r, &subsonicEnvelope{Status: "ok", Artist: artist})
}

// handleSubsonicGetAlbum implements getAlbum.
func (s *MediaServer) handleSubsonicGetAlbum(w http.ResponseWriter, r *http.Request, id string) {
	if strings.TrimSpace(id) == "" {
		writeSubsonicError(w, r, subsonicErrMissingParameter, "Required parameter is missing")
		return
	}
	group, err := s.lib.AlbumByObjectID(r.Context(), id)
	if err != nil {
		writeSubsonicError(w, r, subsonicErrNotFound, "The requested data was not found")
		return
	}
	tracks, err := s.lib.AlbumTracks(r.Context(), group.AlbumArtist, group.Album)
	if err != nil {
		writeSubsonicError(w, r, subsonicErrGeneric, "Failed to read the library")
		return
	}
	album := subsonicAlbumFromGroup(group)
	album.ID = id
	album.Songs = make([]subsonicChild, 0, len(tracks))
	for i := range tracks {
		album.Songs = append(album.Songs, subsonicSongFromItem(&tracks[i]))
	}
	if len(tracks) > 0 && tracks[0].CreatedAt > 0 {
		album.Created = time.Unix(tracks[0].CreatedAt, 0).UTC().Format(time.RFC3339)
	}
	s.writeSubsonic(w, r, &subsonicEnvelope{Status: "ok", Album: &album})
}

// handleSubsonicGetSong implements getSong.
func (s *MediaServer) handleSubsonicGetSong(w http.ResponseWriter, r *http.Request, id string) {
	if strings.TrimSpace(id) == "" {
		writeSubsonicError(w, r, subsonicErrMissingParameter, "Required parameter is missing")
		return
	}
	item, err := s.lib.TrackByObjectID(r.Context(), id)
	if err != nil {
		writeSubsonicError(w, r, subsonicErrNotFound, "The requested data was not found")
		return
	}
	song := subsonicSongFromItem(item)
	s.writeSubsonic(w, r, &subsonicEnvelope{Status: "ok", Song: &song})
}

// handleSubsonicStream implements stream. maxBitRate/format/timeOffset are parsed
// by the client but ignored: M34 never transcodes.
func (s *MediaServer) handleSubsonicStream(w http.ResponseWriter, r *http.Request, id string) {
	if strings.TrimSpace(id) == "" {
		writeSubsonicError(w, r, subsonicErrMissingParameter, "Required parameter is missing")
		return
	}
	ip := clientIPString(r)
	if !s.caps.acquireStream(ip) {
		s.counters.capRejections.Add(1)
		w.Header().Set("Retry-After", "1")
		http.Error(w, "too many concurrent streams", http.StatusTooManyRequests)
		return
	}
	defer s.caps.releaseStream(ip)
	s.counters.activeStreams.Add(1)
	defer s.counters.activeStreams.Add(-1)

	item, err := s.lib.TrackByObjectID(r.Context(), id)
	if err != nil {
		http.NotFound(w, r)
		return
	}
	s.serveLibraryTrack(w, r, item)
}

// handleSubsonicCoverArt implements getCoverArt. An unknown id yields the
// deterministic placeholder instead of an error, which client UIs handle best.
func (s *MediaServer) handleSubsonicCoverArt(w http.ResponseWriter, r *http.Request, id string) {
	ip := clientIPString(r)
	if !s.caps.acquireAPI(ip) {
		s.counters.capRejections.Add(1)
		w.Header().Set("Retry-After", "1")
		http.Error(w, "too many concurrent requests", http.StatusTooManyRequests)
		return
	}
	defer s.caps.releaseAPI(ip)
	if strings.TrimSpace(id) == "" {
		s.servePlaceholderArt(w, r)
		return
	}
	group, err := s.lib.AlbumByObjectID(r.Context(), id)
	if err != nil {
		// A track id is also accepted and resolves through its album.
		if item, terr := s.lib.TrackByObjectID(r.Context(), id); terr == nil {
			group, err = s.lib.AlbumByObjectID(r.Context(), library.AlbumObjectID(item.AlbumArtist, item.Album))
		}
	}
	if err != nil {
		s.servePlaceholderArt(w, r)
		return
	}
	s.serveAlbumArtHTTP(w, r, group)
}

// writeSubsonic writes a successful or failed envelope in XML (default) or JSON.
func (s *MediaServer) writeSubsonic(w http.ResponseWriter, r *http.Request, env *subsonicEnvelope) {
	if env.Status == "" {
		env.Status = "ok"
	}
	env.Version = subsonicAPIVersion
	format := strings.ToLower(strings.TrimSpace(r.URL.Query().Get("f")))
	if format == "json" {
		w.Header().Set("Content-Type", "application/json; charset=utf-8")
		w.Header().Set("Cache-Control", "no-store")
		if r.Method == http.MethodHead {
			w.WriteHeader(http.StatusOK)
			return
		}
		_ = json.NewEncoder(w).Encode(subsonicJSONWrapper{Response: env})
		return
	}
	w.Header().Set("Content-Type", "text/xml; charset=utf-8")
	w.Header().Set("Cache-Control", "no-store")
	if r.Method == http.MethodHead {
		w.WriteHeader(http.StatusOK)
		return
	}
	env.Xmlns = "http://subsonic.org/restapi"
	_, _ = io.WriteString(w, xml.Header)
	_ = xml.NewEncoder(w).Encode(env)
}

// writeSubsonicError writes HTTP 200 + status="failed" + error code (the Subsonic
// contract: API-level failures are not HTTP failures).
func writeSubsonicError(w http.ResponseWriter, r *http.Request, code int, message string) {
	writeSubsonicErrorStatus(w, r, http.StatusOK, code, message)
}

// writeSubsonicErrorStatus allows the peer gate to keep HTTP 403 while still
// returning a Subsonic-shaped body.
func writeSubsonicErrorStatus(w http.ResponseWriter, r *http.Request, status, code int, message string) {
	env := &subsonicEnvelope{
		Status:  "failed",
		Version: subsonicAPIVersion,
		Error:   &subsonicError{Code: code, Message: message},
	}
	format := strings.ToLower(strings.TrimSpace(r.URL.Query().Get("f")))
	if format == "json" {
		w.Header().Set("Content-Type", "application/json; charset=utf-8")
	} else {
		w.Header().Set("Content-Type", "text/xml; charset=utf-8")
	}
	w.Header().Set("Cache-Control", "no-store")
	w.WriteHeader(status)
	if r.Method == http.MethodHead {
		return
	}
	if format == "json" {
		_ = json.NewEncoder(w).Encode(subsonicJSONWrapper{Response: env})
		return
	}
	env.Xmlns = "http://subsonic.org/restapi"
	_, _ = io.WriteString(w, xml.Header)
	_ = xml.NewEncoder(w).Encode(env)
}

// subsonicAlbumFromGroup projects one album group.
func subsonicAlbumFromGroup(group library.AlbumGroup) subsonicAlbum {
	return subsonicAlbum{
		ID:        library.AlbumObjectID(group.AlbumArtist, group.Album),
		Name:      displayAlbumName(group.Album),
		Artist:    displayArtist(group.AlbumArtist),
		ArtistID:  library.ArtistObjectID(group.AlbumArtist),
		CoverArt:  library.AlbumObjectID(group.AlbumArtist, group.Album),
		SongCount: group.ItemCount,
		Duration:  group.DurationMS / 1000,
		Year:      group.Year,
	}
}

// subsonicSongFromItem projects one library item into a Subsonic Child.
func subsonicSongFromItem(item *library.Item) subsonicChild {
	albumID := library.AlbumObjectID(item.AlbumArtist, item.Album)
	artistID := library.ArtistObjectID(item.AlbumArtist)
	return subsonicChild{
		ID:          library.TrackObjectIDFromItem(item.ItemID),
		Parent:      albumID,
		Title:       trackTitle(item),
		Album:       displayAlbumTrack(item),
		Artist:      displayArtistTrack(item),
		Track:       item.TrackNo,
		DiscNumber:  item.DiscNo,
		Year:        item.Year,
		Genre:       "Unknown",
		CoverArt:    albumID,
		Size:        item.SizeBytes,
		ContentType: mediaServerMime(item),
		Suffix:      strings.TrimPrefix(strings.ToLower(path.Ext(item.RelPath)), "."),
		Duration:    item.DurationMS / 1000,
		BitRate:     item.BitrateKbps,
		Path:        subsonicDisplayPath(item),
		AlbumID:     albumID,
		ArtistID:    artistID,
	}
}

// subsonicDisplayPath synthesises a client-visible path from metadata. It never
// contains the real library path.
func subsonicDisplayPath(item *library.Item) string {
	artist := displayArtistTrack(item)
	album := displayAlbumTrack(item)
	if album == "" {
		album = "Unknown Album"
	}
	title := trackTitle(item)
	ext := strings.TrimPrefix(strings.ToLower(path.Ext(item.RelPath)), ".")
	if ext == "" {
		return path.Join(artist, album, title)
	}
	return path.Join(artist, album, title+"."+ext)
}

// displayAlbumName resolves a non-empty album name.
func displayAlbumName(album string) string {
	if trimmed := strings.TrimSpace(album); trimmed != "" {
		return trimmed
	}
	return "Unknown Album"
}

// subsonicIndexLetter maps an artist name to its ID3 index bucket.
func subsonicIndexLetter(name string) string {
	trimmed := strings.TrimSpace(name)
	if trimmed == "" {
		return "#"
	}
	r := []rune(strings.ToUpper(trimmed))[0]
	if r >= 'A' && r <= 'Z' {
		return string(r)
	}
	return "#"
}

// sortSubsonicIndexOrder orders A..Z then "#".
func sortSubsonicIndexOrder(order []string) {
	sortStrings(order, func(a, b string) bool {
		if a == "#" {
			return false
		}
		if b == "#" {
			return true
		}
		return a < b
	})
}

// sortStrings is a tiny insertion sort so this file keeps its dependencies fixed.
func sortStrings(items []string, less func(a, b string) bool) {
	for i := 1; i < len(items); i++ {
		for j := i; j > 0 && less(items[j], items[j-1]); j-- {
			items[j], items[j-1] = items[j-1], items[j]
		}
	}
}
