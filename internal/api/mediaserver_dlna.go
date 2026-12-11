package api

import (
	"context"
	"encoding/xml"
	"errors"
	"fmt"
	"net/http"
	"net/url"
	"strings"

	"github.com/peerpolis/peerpolis/internal/library"
	"github.com/peerpolis/peerpolis/internal/version"
)

const didlNamespace = `xmlns="urn:schemas-upnp-org:metadata-1-0/DIDL-Lite/" xmlns:dc="http://purl.org/dc/elements/1.1/" xmlns:upnp="urn:schemas-upnp-org:metadata-1-0/upnp/"`

// mediaServerProtocols is the ConnectionManager source protocol set. It mirrors
// the extensions the library index accepts (internal/library/naming.go) and is
// deliberately not derived from the current items: a TV caches GetProtocolInfo.
var mediaServerProtocols = []string{
	"audio/mpeg", "audio/flac", "audio/ogg", "audio/opus", "audio/mp4",
	"audio/wav", "audio/aac", "video/mp4", "video/webm", "video/x-matroska",
}

// handleDescription serves the UPnP device description.
func (s *MediaServer) handleDescription(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodGet && r.Method != http.MethodHead {
		w.Header().Set("Allow", "GET, HEAD")
		http.Error(w, "method not allowed", http.StatusMethodNotAllowed)
		return
	}
	if !s.dlna || r.URL.Path != "/dlna/desc.xml" {
		http.NotFound(w, r)
		return
	}
	w.Header().Set("Content-Type", `text/xml; charset="utf-8"`)
	w.Header().Set("Cache-Control", "no-store")
	_, _ = w.Write([]byte(s.deviceDescription()))
}

// deviceDescription renders the device description XML.
func (s *MediaServer) deviceDescription() string {
	var b strings.Builder
	b.WriteString(`<?xml version="1.0" encoding="utf-8"?>`)
	b.WriteString(`<root xmlns="urn:schemas-upnp-org:device-1-0" xmlns:dlna="urn:schemas-dlna-org:device-1-0">`)
	b.WriteString(`<specVersion><major>1</major><minor>0</minor></specVersion>`)
	b.WriteString(`<device>`)
	b.WriteString(`<deviceType>` + mediaServerDeviceType + `</deviceType>`)
	b.WriteString(`<friendlyName>` + xmlText(s.displayName) + `</friendlyName>`)
	b.WriteString(`<manufacturer>PeerPolis</manufacturer>`)
	b.WriteString(`<modelName>PeerPolis Media Server</modelName>`)
	b.WriteString(`<modelNumber>` + xmlText(versionShortString()) + `</modelNumber>`)
	b.WriteString(`<UDN>` + xmlText(s.udn) + `</UDN>`)
	b.WriteString(`<dlna:X_DLNADOC>DMS-1.50</dlna:X_DLNADOC>`)
	if serviceURL := s.ssdpLocation(0); serviceURL != "" {
		b.WriteString(`<presentationURL>` + xmlText(serviceURL+"/dlna/desc.xml") + `</presentationURL>`)
	}
	b.WriteString(`<serviceList>`)
	b.WriteString(`<service>`)
	b.WriteString(`<serviceType>` + mediaServerCDSType + `</serviceType>`)
	b.WriteString(`<serviceId>urn:upnp-org:serviceId:ContentDirectory</serviceId>`)
	b.WriteString(`<SCPDURL>/dlna/scpd/cds.xml</SCPDURL>`)
	b.WriteString(`<controlURL>/dlna/ctl/cds</controlURL>`)
	b.WriteString(`<eventSubURL></eventSubURL>`)
	b.WriteString(`</service>`)
	b.WriteString(`<service>`)
	b.WriteString(`<serviceType>` + mediaServerCMType + `</serviceType>`)
	b.WriteString(`<serviceId>urn:upnp-org:serviceId:ConnectionManager</serviceId>`)
	b.WriteString(`<SCPDURL>/dlna/scpd/cm.xml</SCPDURL>`)
	b.WriteString(`<controlURL>/dlna/ctl/cm</controlURL>`)
	b.WriteString(`<eventSubURL></eventSubURL>`)
	b.WriteString(`</service>`)
	b.WriteString(`</serviceList>`)
	b.WriteString(`</device>`)
	b.WriteString(`</root>`)
	return b.String()
}

// handleSCPD serves the static service description documents.
func (s *MediaServer) handleSCPD(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodGet && r.Method != http.MethodHead {
		w.Header().Set("Allow", "GET, HEAD")
		http.Error(w, "method not allowed", http.StatusMethodNotAllowed)
		return
	}
	if !s.dlna {
		http.NotFound(w, r)
		return
	}
	var doc string
	switch r.URL.Path {
	case "/dlna/scpd/cds.xml":
		doc = contentDirectorySCPD
	case "/dlna/scpd/cm.xml":
		doc = connectionManagerSCPD
	default:
		http.NotFound(w, r)
		return
	}
	w.Header().Set("Content-Type", `text/xml; charset="utf-8"`)
	w.Header().Set("Cache-Control", "no-store")
	_, _ = w.Write([]byte(doc))
}

// handleControl dispatches SOAP actions for the two services.
func (s *MediaServer) handleControl(w http.ResponseWriter, r *http.Request) {
	if !s.dlna {
		http.NotFound(w, r)
		return
	}
	service := strings.TrimPrefix(r.URL.Path, "/dlna/ctl/")
	switch r.Method {
	case "SUBSCRIBE", "UNSUBSCRIBE":
		// GENA eventing is deliberately not implemented; eventSubURL is empty.
		w.Header().Set("Allow", "POST")
		http.Error(w, "eventing not supported", http.StatusNotImplemented)
		return
	case http.MethodPost:
	default:
		w.Header().Set("Allow", "POST")
		http.Error(w, "method not allowed", http.StatusMethodNotAllowed)
		return
	}
	if service != "cds" && service != "cm" {
		http.NotFound(w, r)
		return
	}
	ip := clientIPString(r)
	if !s.caps.acquireAPI(ip) {
		s.counters.capRejections.Add(1)
		w.Header().Set("Retry-After", "1")
		http.Error(w, "too many concurrent requests", http.StatusTooManyRequests)
		return
	}
	defer s.caps.releaseAPI(ip)

	body, err := readLimitedBody(w, r, mediaServerMaxSOAPBody)
	if err != nil {
		s.writeSOAPFault(w, 402, "Invalid Args")
		return
	}
	action := parseSOAPAction(r.Header.Get("SOAPACTION"))
	if action == "" {
		s.writeSOAPFault(w, 401, "Invalid Action")
		return
	}
	if service == "cds" {
		s.handleContentDirectory(w, r, action, body)
		return
	}
	s.handleConnectionManager(w, action)
}

// readLimitedBody reads at most limit bytes from the request body.
func readLimitedBody(w http.ResponseWriter, r *http.Request, limit int64) ([]byte, error) {
	r.Body = http.MaxBytesReader(w, r.Body, limit)
	defer func() { _ = r.Body.Close() }()
	var buf strings.Builder
	tmp := make([]byte, 4096)
	for {
		n, err := r.Body.Read(tmp)
		if n > 0 {
			buf.Write(tmp[:n])
		}
		if err != nil {
			if errors.Is(err, context.Canceled) {
				return nil, err
			}
			break
		}
	}
	return []byte(buf.String()), nil
}

// parseSOAPAction extracts the action name from a quoted SOAPACTION header.
func parseSOAPAction(header string) string {
	trimmed := strings.TrimSpace(header)
	trimmed = strings.Trim(trimmed, `"`)
	if trimmed == "" {
		return ""
	}
	if idx := strings.LastIndex(trimmed, "#"); idx >= 0 {
		return strings.TrimSpace(trimmed[idx+1:])
	}
	return ""
}

// handleContentDirectory dispatches ContentDirectory:1 actions.
func (s *MediaServer) handleContentDirectory(w http.ResponseWriter, r *http.Request, action string, body []byte) {
	switch action {
	case "Browse":
		s.handleBrowse(w, r, body)
	case "GetSearchCapabilities":
		s.writeSOAPResponse(w, "ContentDirectory", "GetSearchCapabilitiesResponse", "<SearchCaps></SearchCaps>")
	case "GetSortCapabilities":
		s.writeSOAPResponse(w, "ContentDirectory", "GetSortCapabilitiesResponse", "<SortCaps></SortCaps>")
	case "GetSystemUpdateID":
		updateID, err := s.lib.SystemUpdateID(r.Context())
		if err != nil {
			s.writeSOAPFault(w, 501, "Action Failed")
			return
		}
		s.writeSOAPResponse(w, "ContentDirectory", "GetSystemUpdateIDResponse",
			fmt.Sprintf("<Id>%d</Id>", updateID))
	default:
		s.writeSOAPFault(w, 401, "Invalid Action")
	}
}

// handleConnectionManager dispatches ConnectionManager:1 actions.
func (s *MediaServer) handleConnectionManager(w http.ResponseWriter, action string) {
	switch action {
	case "GetProtocolInfo":
		var entries []string
		for _, mime := range mediaServerProtocols {
			entries = append(entries, "http-get:*:"+mime+":*")
		}
		s.writeSOAPResponse(w, "ConnectionManager", "GetProtocolInfoResponse",
			"<Source>"+xmlText(strings.Join(entries, ","))+"</Source><Sink></Sink>")
	case "GetCurrentConnectionIDs":
		s.writeSOAPResponse(w, "ConnectionManager", "GetCurrentConnectionIDsResponse",
			"<ConnectionIDs>0</ConnectionIDs>")
	case "GetCurrentConnectionInfo":
		s.writeSOAPResponse(w, "ConnectionManager", "GetCurrentConnectionInfoResponse",
			"<RcsID>0</RcsID><AVTransportID>0</AVTransportID>"+
				"<ProtocolInfo></ProtocolInfo><PeerConnectionManager></PeerConnectionManager>"+
				"<PeerConnectionID>-1</PeerConnectionID><Direction>Output</Direction><Status>OK</Status>")
	default:
		s.writeSOAPFault(w, 401, "Invalid Action")
	}
}

// browseArguments is the Browse request payload.
type browseArguments struct {
	ObjectID       string `xml:"ObjectID"`
	BrowseFlag     string `xml:"BrowseFlag"`
	Filter         string `xml:"Filter"`
	StartingIndex  uint32 `xml:"StartingIndex"`
	RequestedCount uint32 `xml:"RequestedCount"`
	SortCriteria   string `xml:"SortCriteria"`
}

// handleBrowse implements the required ContentDirectory Browse action.
func (s *MediaServer) handleBrowse(w http.ResponseWriter, r *http.Request, body []byte) {
	args, err := decodeSOAPArgs[browseArguments](body)
	if err != nil {
		s.writeSOAPFault(w, 402, "Invalid Args")
		return
	}
	flag := strings.TrimSpace(args.BrowseFlag)
	objectID := strings.TrimSpace(args.ObjectID)
	if objectID == "" {
		objectID = library.ObjectIDRoot
	}
	var (
		entries     []string
		total       int
		returned    int
		updateIDErr error
	)
	updateID, updateIDErr := s.lib.SystemUpdateID(r.Context())
	if updateIDErr != nil {
		s.writeSOAPFault(w, 501, "Action Failed")
		return
	}
	switch flag {
	case "BrowseMetadata":
		if args.StartingIndex != 0 {
			s.writeSOAPFault(w, 402, "Invalid Args")
			return
		}
		entry, ok := s.browseMetadata(r.Context(), objectID)
		if !ok {
			s.writeSOAPFault(w, 701, "No such object")
			return
		}
		entries = []string{entry}
		total, returned = 1, 1
	case "BrowseDirectChildren":
		children, childTotal, ok := s.browseChildren(r.Context(), objectID, args.StartingIndex, args.RequestedCount)
		if !ok {
			s.writeSOAPFault(w, 701, "No such object")
			return
		}
		entries = children
		total, returned = childTotal, len(children)
	default:
		s.writeSOAPFault(w, 402, "Invalid Args")
		return
	}

	var didl strings.Builder
	didl.WriteString(`<DIDL-Lite ` + didlNamespace + `>`)
	for _, entry := range entries {
		didl.WriteString(entry)
	}
	didl.WriteString(`</DIDL-Lite>`)

	var inner strings.Builder
	inner.WriteString("<Result>" + xmlText(didl.String()) + "</Result>")
	fmt.Fprintf(&inner, "<NumberReturned>%d</NumberReturned><TotalMatches>%d</TotalMatches>", returned, total)
	fmt.Fprintf(&inner, "<UpdateID>%d</UpdateID>", updateID)
	s.writeSOAPResponse(w, "ContentDirectory", "BrowseResponse", inner.String())
}

// browseMetadata renders the didl entry for one object.
func (s *MediaServer) browseMetadata(ctx context.Context, objectID string) (string, bool) {
	kind, _ := library.ParseObjectID(objectID)
	switch kind {
	case library.ObjectKindRoot:
		return s.didlContainer(library.ObjectIDRoot, "-1", "PeerPolis", 2), true
	case library.ObjectKindArtistsIndex:
		artists, err := s.lib.Artists(ctx)
		if err != nil {
			return "", false
		}
		return s.didlContainer(library.ObjectIDArtists, library.ObjectIDRoot, "Artists", len(artists)), true
	case library.ObjectKindAlbumsIndex:
		albums, err := s.lib.AlbumGroups(ctx)
		if err != nil {
			return "", false
		}
		return s.didlContainer(library.ObjectIDAlbums, library.ObjectIDRoot, "Albums", len(albums)), true
	case library.ObjectKindArtist:
		name, err := s.lib.ArtistByObjectID(ctx, objectID)
		if err != nil {
			return "", false
		}
		albums, err := s.lib.ArtistAlbums(ctx, name)
		if err != nil {
			return "", false
		}
		return s.didlContainer(objectID, library.ObjectIDArtists, displayArtist(name), len(albums)), true
	case library.ObjectKindAlbum:
		group, err := s.lib.AlbumByObjectID(ctx, objectID)
		if err != nil {
			return "", false
		}
		parent := library.ArtistObjectID(group.AlbumArtist)
		return s.didlAlbumContainer(objectID, parent, albumTitle(group), group.ItemCount), true
	case library.ObjectKindTrack:
		item, err := s.lib.TrackByObjectID(ctx, objectID)
		if err != nil {
			return "", false
		}
		return s.didlTrack(item), true
	}
	return "", false
}

// browseChildren renders one page of children and the exact total.
func (s *MediaServer) browseChildren(ctx context.Context, objectID string, start, requested uint32) ([]string, int, bool) {
	kind, _ := library.ParseObjectID(objectID)
	var entries []string
	switch kind {
	case library.ObjectKindRoot:
		artists, aerr := s.lib.Artists(ctx)
		if aerr != nil {
			return nil, 0, false
		}
		albums, cerr := s.lib.AlbumGroups(ctx)
		if cerr != nil {
			return nil, 0, false
		}
		entries = []string{
			s.didlContainer(library.ObjectIDArtists, library.ObjectIDRoot, "Artists", len(artists)),
			s.didlContainer(library.ObjectIDAlbums, library.ObjectIDRoot, "Albums", len(albums)),
		}
	case library.ObjectKindArtistsIndex:
		artists, err := s.lib.Artists(ctx)
		if err != nil {
			return nil, 0, false
		}
		for _, artist := range artists {
			entries = append(entries, s.didlContainer(
				library.ArtistObjectID(artist.AlbumArtist), library.ObjectIDArtists,
				displayArtist(artist.AlbumArtist), artist.AlbumCount))
		}
	case library.ObjectKindAlbumsIndex:
		albums, err := s.lib.AlbumGroups(ctx)
		if err != nil {
			return nil, 0, false
		}
		for _, group := range albums {
			entries = append(entries, s.didlAlbumContainer(
				library.AlbumObjectID(group.AlbumArtist, group.Album), library.ObjectIDAlbums,
				albumTitle(group), group.ItemCount))
		}
	case library.ObjectKindArtist:
		name, err := s.lib.ArtistByObjectID(ctx, objectID)
		if err != nil {
			return nil, 0, false
		}
		albums, err := s.lib.ArtistAlbums(ctx, name)
		if err != nil {
			return nil, 0, false
		}
		for _, group := range albums {
			entries = append(entries, s.didlAlbumContainer(
				library.AlbumObjectID(group.AlbumArtist, group.Album), objectID,
				albumTitle(group), group.ItemCount))
		}
	case library.ObjectKindAlbum:
		group, err := s.lib.AlbumByObjectID(ctx, objectID)
		if err != nil {
			return nil, 0, false
		}
		tracks, err := s.lib.AlbumTracks(ctx, group.AlbumArtist, group.Album)
		if err != nil {
			return nil, 0, false
		}
		for i := range tracks {
			entries = append(entries, s.didlTrack(&tracks[i]))
		}
	case library.ObjectKindTrack:
		// A track has no children.
		return nil, 0, true
	default:
		return nil, 0, false
	}
	total := len(entries)
	return paginateDIDL(entries, start, requested), total, true
}

// paginateDIDL applies StartingIndex/RequestedCount with the page-size cap.
func paginateDIDL(entries []string, start, requested uint32) []string {
	if start >= uint32(len(entries)) {
		return nil
	}
	end := uint32(len(entries))
	if requested > 0 {
		if requested > mediaServerPageLimit {
			requested = mediaServerPageLimit
		}
		if start+requested < end {
			end = start + requested
		}
	}
	return entries[start:end]
}

// didlContainer renders one object.container.storageFolder element.
func (s *MediaServer) didlContainer(id, parentID, title string, childCount int) string {
	return fmt.Sprintf(`<container id="%s" parentID="%s" restricted="1" childCount="%d"><dc:title>%s</dc:title><upnp:class>object.container.storageFolder</upnp:class></container>`,
		xmlAttr(id), xmlAttr(parentID), childCount, xmlText(title))
}

// didlAlbumContainer adds the album artwork URI (Core M36) when a base URL is known.
func (s *MediaServer) didlAlbumContainer(id, parentID, title string, childCount int) string {
	art := s.albumArtURL(id)
	if art == "" {
		return s.didlContainer(id, parentID, title, childCount)
	}
	return fmt.Sprintf(`<container id="%s" parentID="%s" restricted="1" childCount="%d"><dc:title>%s</dc:title><upnp:class>object.container.storageFolder</upnp:class><upnp:albumArtURI>%s</upnp:albumArtURI></container>`,
		xmlAttr(id), xmlAttr(parentID), childCount, xmlText(title), xmlText(art))
}

// didlTrack renders one object.item.audioItem.musicTrack element.
func (s *MediaServer) didlTrack(item *library.Item) string {
	var b strings.Builder
	b.WriteString(`<item id="` + xmlAttr(library.TrackObjectIDFromItem(item.ItemID)) + `" parentID="` +
		xmlAttr(library.AlbumObjectID(item.AlbumArtist, item.Album)) + `" restricted="1">`)
	b.WriteString(`<dc:title>` + xmlText(trackTitle(item)) + `</dc:title>`)
	b.WriteString(`<upnp:class>object.item.audioItem.musicTrack</upnp:class>`)
	if art := s.albumArtURL(library.AlbumObjectID(item.AlbumArtist, item.Album)); art != "" {
		b.WriteString(`<upnp:albumArtURI>` + xmlText(art) + `</upnp:albumArtURI>`)
	}
	if artist := displayArtistTrack(item); artist != "" {
		b.WriteString(`<upnp:artist>` + xmlText(artist) + `</upnp:artist>`)
	}
	if album := displayAlbumTrack(item); album != "" {
		b.WriteString(`<upnp:album>` + xmlText(album) + `</upnp:album>`)
	}
	if item.TrackNo > 0 {
		fmt.Fprintf(&b, `<upnp:originalTrackNumber>%d</upnp:originalTrackNumber>`, item.TrackNo)
	}
	if item.Year > 0 {
		fmt.Fprintf(&b, `<dc:date>%04d-01-01</dc:date>`, item.Year)
	}
	b.WriteString(`<res protocolInfo="` + xmlAttr("http-get:*:"+mediaServerMime(item)+":*") + `"`)
	fmt.Fprintf(&b, ` size="%d"`, item.SizeBytes)
	if duration := didlDuration(item.DurationMS); duration != "" {
		b.WriteString(` duration="` + duration + `"`)
	}
	b.WriteString(`>` + xmlText(s.mediaURL(library.TrackObjectIDFromItem(item.ItemID))) + `</res>`)
	b.WriteString(`</item>`)
	return b.String()
}

// mediaURL builds the absolute media URL the renderer must fetch.
func (s *MediaServer) mediaURL(trackID string) string {
	base := s.BaseURL()
	ip := s.ssdpLocation(0)
	if ip != "" {
		base = ip
	} else if urls := s.LANURLs(); len(urls) > 0 {
		base = urls[0]
	}
	if base == "" {
		return ""
	}
	return base + "/media/" + url.PathEscape(trackID)
}

// albumArtURL builds the absolute artwork URL for one album container.
func (s *MediaServer) albumArtURL(albumID string) string {
	if albumID == "" {
		return ""
	}
	base := s.BaseURL()
	if ip := s.ssdpLocation(0); ip != "" {
		base = ip
	} else if urls := s.LANURLs(); len(urls) > 0 {
		base = urls[0]
	}
	if base == "" {
		return ""
	}
	return base + "/art/" + url.PathEscape(albumID)
}

// didlDuration formats milliseconds as H:MM:SS[.mmm].
func didlDuration(ms int64) string {
	if ms <= 0 {
		return ""
	}
	hours := ms / 3600000
	minutes := (ms % 3600000) / 60000
	seconds := (ms % 60000) / 1000
	millis := ms % 1000
	if millis == 0 {
		return fmt.Sprintf("%d:%02d:%02d", hours, minutes, seconds)
	}
	return fmt.Sprintf("%d:%02d:%02d.%03d", hours, minutes, seconds, millis)
}

// writeSOAPResponse wraps inner XML in a SOAP response envelope.
func (s *MediaServer) writeSOAPResponse(w http.ResponseWriter, service, action, inner string) {
	var b strings.Builder
	b.WriteString(`<?xml version="1.0" encoding="utf-8"?>`)
	b.WriteString(`<s:Envelope xmlns:s="http://schemas.xmlsoap.org/soap/envelope/" s:encodingStyle="http://schemas.xmlsoap.org/soap/encoding/"><s:Body>`)
	b.WriteString(`<u:` + action + ` xmlns:u="urn:schemas-upnp-org:service:` + service + `:1">`)
	b.WriteString(inner)
	b.WriteString(`</u:` + action + `></s:Body></s:Envelope>`)
	w.Header().Set("Content-Type", `text/xml; charset="utf-8"`)
	w.Header().Set("EXT", "")
	w.WriteHeader(http.StatusOK)
	_, _ = w.Write([]byte(b.String()))
}

// writeSOAPFault writes a UPnP SOAP fault with the given error code.
func (s *MediaServer) writeSOAPFault(w http.ResponseWriter, code int, description string) {
	var b strings.Builder
	b.WriteString(`<?xml version="1.0" encoding="utf-8"?>`)
	b.WriteString(`<s:Envelope xmlns:s="http://schemas.xmlsoap.org/soap/envelope/" s:encodingStyle="http://schemas.xmlsoap.org/soap/encoding/"><s:Body><s:Fault>`)
	b.WriteString(`<faultcode>s:Client</faultcode><faultstring>UPnPError</faultstring><detail>`)
	b.WriteString(`<UPnPError xmlns="urn:schemas-upnp-org:control-1-0">`)
	fmt.Fprintf(&b, `<errorCode>%d</errorCode><errorDescription>%s</errorDescription>`, code, xmlText(description))
	b.WriteString(`</UPnPError></detail></s:Fault></s:Body></s:Envelope>`)
	w.Header().Set("Content-Type", `text/xml; charset="utf-8"`)
	w.WriteHeader(http.StatusInternalServerError)
	_, _ = w.Write([]byte(b.String()))
}

// decodeSOAPArgs decodes the first element of the SOAP body into T.
func decodeSOAPArgs[T any](body []byte) (T, error) {
	var zero T
	var envelope struct {
		Body struct {
			Inner []byte `xml:",innerxml"`
		} `xml:"Body"`
	}
	if err := xml.Unmarshal(body, &envelope); err != nil {
		return zero, err
	}
	if len(envelope.Body.Inner) == 0 {
		return zero, errors.New("empty soap body")
	}
	var args T
	if err := xml.Unmarshal(envelope.Body.Inner, &args); err != nil {
		return zero, err
	}
	return args, nil
}

// xmlText escapes text content.
func xmlText(s string) string {
	var b strings.Builder
	_ = xml.EscapeText(&b, []byte(s))
	return b.String()
}

// xmlAttr escapes an attribute value.
func xmlAttr(s string) string { return xmlText(s) }

// trackTitle resolves a non-empty display title for a track.
func trackTitle(item *library.Item) string {
	if title := strings.TrimSpace(item.Title); title != "" {
		return title
	}
	base := item.RelPath
	if idx := strings.LastIndex(base, "/"); idx >= 0 {
		base = base[idx+1:]
	}
	if idx := strings.LastIndex(base, "."); idx > 0 {
		base = base[:idx]
	}
	if base == "" {
		return "Untitled"
	}
	return base
}

// albumTitle resolves a non-empty display title for an album container.
func albumTitle(group library.AlbumGroup) string {
	album := strings.TrimSpace(group.Album)
	if album == "" {
		album = "Unknown Album"
	}
	if group.Year > 0 {
		return fmt.Sprintf("%s [%d]", album, group.Year)
	}
	return album
}

// displayArtist resolves a non-empty display name for an album artist.
func displayArtist(name string) string {
	if trimmed := strings.TrimSpace(name); trimmed != "" {
		return trimmed
	}
	return "Unknown Artist"
}

// displayArtistTrack prefers the track artist and falls back to the album artist.
func displayArtistTrack(item *library.Item) string {
	if artist := strings.TrimSpace(item.Artist); artist != "" {
		return artist
	}
	return strings.TrimSpace(item.AlbumArtist)
}

// displayAlbumTrack returns the album display name for a track.
func displayAlbumTrack(item *library.Item) string {
	return strings.TrimSpace(item.Album)
}

// versionShortString returns the running version for UPnP headers.
func versionShortString() string {
	return version.Short()
}
