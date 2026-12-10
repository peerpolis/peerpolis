package archive

import (
	"bytes"
	"context"
	"encoding/json"
	"encoding/xml"
	"errors"
	"fmt"
	"log/slog"
	"mime"
	"net/url"
	"os"
	"path"
	"path/filepath"
	"regexp"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/anacrolix/torrent/metainfo"

	"github.com/peerpolis/peerpolis/internal/httpsource"
)

const (
	archiveBaseURL = "https://archive.org"

	archiveSearchPath = "/advancedsearch.php"
	archiveMetadata   = "/metadata/"
	archiveDownload   = "/download/"

	archiveMaxSearchBytes   = uint64(32 << 20)
	archiveMaxMetadataBytes = uint64(64 << 20)
	archiveMaxFilesXMLBytes = uint64(64 << 20)
	archiveMaxTorrentBytes  = uint64(32 << 20)

	archiveMaxSearchLimit  = 100
	archiveDefaultCacheTTL = 10 * time.Minute
)

// archiveSearchFields is the advancedsearch.php field projection. Every field
// is rendered as a repeated fl[] parameter.
var archiveSearchFields = []string{
	"identifier",
	"title",
	"creator",
	"year",
	"date",
	"mediatype",
	"collection",
	"format",
	"item_size",
	"files_count",
	"access-restricted-item",
}

// providerIdentifierRE matches archive.org identifiers that are safe to embed
// in a URL path segment. It mirrors the frozen service-level contract.
var providerIdentifierRE = regexp.MustCompile(`^[A-Za-z0-9][A-Za-z0-9._-]{4,99}$`)

// errNoCandidates reports that no item file matched the requested selection.
var errNoCandidates = errors.New("archive: no files match the selection")

// Provider is the archive.org discovery provider. It owns all archive.org API
// calls (through the generic httpsource data plane), item/file parsing and
// source planning. All fields are safe for concurrent use.
type Provider struct {
	// HTTP is the shared generic external HTTP client.
	HTTP *httpsource.Client
	// Config returns the live runtime configuration.
	Config func() RuntimeConfig
	// Now supplies the clock used for cache expiry (defaults to time.Now).
	Now func() time.Time
	// Logger receives redacted debug logs (defaults to slog.Default).
	Logger *slog.Logger

	// baseURL overrides the archive.org origin. It is unexported because only
	// hermetic tests set it; production always uses archiveBaseURL.
	baseURL string

	mu           sync.Mutex
	cache        map[string]providerCacheEntry
	pieceLengths map[string]int64

	// M31.1: ZIP-only items have no member list in their metadata, so the planner
	// enumerates the central directory once per (identifier, size) and caches it.
	zipMu      sync.Mutex
	zipMembers map[string]zipMembersCacheEntry
}

type zipMembersCacheEntry struct {
	members []ZipRangeMember
	expires time.Time
}

const zipMembersCacheTTL = 10 * time.Minute

// enumerateZipMembers reads the ZIP central directory over HTTP Range for a
// ZIP-only item. It never downloads member data and caches failures out of band.
func (p *Provider) enumerateZipMembers(ctx context.Context, item Item) ([]ZipRangeMember, error) {
	if p == nil || p.HTTP == nil {
		return nil, errors.New("archive: zip enumeration needs an HTTP client")
	}
	if !item.Zip.Available {
		return nil, errors.New("archive: item has no ZIP artifact")
	}
	zipName := fileByNameOrZip(item, nil)
	if zipName == "" {
		return nil, fmt.Errorf("%w: no ZIP file entry", ErrZipRangeCentralDirInvalid)
	}
	key := item.Identifier + "|" + strconv.FormatInt(item.ItemSize, 10)
	now := p.now()
	p.zipMu.Lock()
	if entry, ok := p.zipMembers[key]; ok && now.Before(entry.expires) {
		members := append([]ZipRangeMember(nil), entry.members...)
		p.zipMu.Unlock()
		return members, nil
	}
	p.zipMu.Unlock()

	url := p.downloadURL(item.Identifier, zipName)
	probe, err := p.HTTP.Probe(ctx, url)
	if err != nil {
		return nil, err
	}
	if probe.Size == 0 || !probe.AcceptRanges {
		return nil, fmt.Errorf("%w: server does not honor Range", ErrZipRangeUnsupported)
	}
	zr, err := OpenZipRange(ctx, p.HTTP, url, int64(probe.Size), httpsource.RangeReaderOptions{}, DefaultExtractOptions())
	if err != nil {
		return nil, err
	}
	members := zr.Members()
	_ = zr.Close()
	if len(members) == 0 {
		return nil, fmt.Errorf("%w: no media members", ErrZipRangeCentralDirInvalid)
	}
	p.zipMu.Lock()
	if p.zipMembers == nil {
		p.zipMembers = make(map[string]zipMembersCacheEntry)
	}
	p.zipMembers[key] = zipMembersCacheEntry{members: append([]ZipRangeMember(nil), members...), expires: now.Add(zipMembersCacheTTL)}
	p.zipMu.Unlock()
	return members, nil
}

type providerCacheEntry struct {
	item Item
	at   time.Time
}

// NewProvider constructs an archive.org provider.
func NewProvider(httpClient *httpsource.Client, cfg func() RuntimeConfig, logger *slog.Logger) *Provider {
	if logger == nil {
		logger = slog.Default()
	}
	return &Provider{
		HTTP:         httpClient,
		Config:       cfg,
		Now:          func() time.Time { return time.Now() },
		Logger:       logger,
		cache:        make(map[string]providerCacheEntry),
		pieceLengths: make(map[string]int64),
	}
}

// Search queries archive.org advancedsearch.php. cursor is a page number
// encoded as a decimal string; limit is clamped to [1, 100].
func (p *Provider) Search(ctx context.Context, query, cursor string, limit int) (SearchPage, error) {
	if p == nil {
		return SearchPage{}, errors.New("archive: nil provider")
	}
	if limit < 1 {
		limit = 1
	}
	if limit > archiveMaxSearchLimit {
		limit = archiveMaxSearchLimit
	}
	page := 1
	if strings.TrimSpace(cursor) != "" {
		if parsed, err := strconv.Atoi(strings.TrimSpace(cursor)); err == nil && parsed >= 1 {
			page = parsed
		}
	}
	q := strings.TrimSpace(query)
	if q == "" {
		q = "*:*"
	}
	values := url.Values{}
	values.Set("q", q)
	for _, field := range archiveSearchFields {
		values.Add("fl[]", field)
	}
	values.Set("rows", strconv.Itoa(limit))
	values.Set("page", strconv.Itoa(page))
	values.Set("output", "json")
	rawURL := p.endpoint(archiveSearchPath) + "?" + values.Encode()

	data, err := p.fetchBytes(ctx, rawURL, archiveMaxSearchBytes)
	if err != nil {
		return SearchPage{}, fmt.Errorf("archive: search: %w", err)
	}
	var body struct {
		Response struct {
			NumFound int64             `json:"numFound"`
			Start    int64             `json:"start"`
			Docs     []json.RawMessage `json:"docs"`
		} `json:"response"`
		Error json.RawMessage `json:"error"`
	}
	if len(bytes.TrimSpace(data)) == 0 {
		return SearchPage{}, errors.New("archive: search: empty response")
	}
	if err := json.Unmarshal(data, &body); err != nil {
		return SearchPage{}, fmt.Errorf("archive: decode search response: %w", err)
	}
	if msg := providerJSONError(body.Error); msg != "" {
		return SearchPage{}, fmt.Errorf("archive: search failed: %s", msg)
	}
	out := SearchPage{Total: body.Response.NumFound}
	for _, raw := range body.Response.Docs {
		summary, ok := providerSearchSummary(raw)
		if !ok {
			continue
		}
		out.Items = append(out.Items, summary)
	}
	start := body.Response.Start
	if start <= 0 && len(body.Response.Docs) > 0 {
		start = int64((page - 1) * limit)
	}
	nextStart := start + int64(len(body.Response.Docs))
	if len(body.Response.Docs) > 0 && nextStart > 0 && nextStart < body.Response.NumFound {
		nextPage := int(nextStart)/limit + 1
		if nextPage <= page {
			nextPage = page + 1
		}
		out.NextCursor = strconv.Itoa(nextPage)
	}
	return out, nil
}

// GetItem resolves one archive.org item, its files, checksums and archive
// torrent mapping. The returned Item is a defensive copy; callers may mutate
// it freely without affecting the provider cache.
func (p *Provider) GetItem(ctx context.Context, identifier string) (Item, error) {
	if p == nil {
		return Item{}, errors.New("archive: nil provider")
	}
	id := strings.TrimSpace(identifier)
	if !providerIdentifierRE.MatchString(id) {
		return Item{}, fmt.Errorf("%w: invalid archive identifier", ErrNotFound)
	}
	if item, ok := p.cacheGet(id); ok {
		return item, nil
	}
	data, err := p.fetchBytes(ctx, p.endpoint(archiveMetadata+url.PathEscape(id)), archiveMaxMetadataBytes)
	if err != nil {
		return Item{}, fmt.Errorf("archive: item metadata: %w", err)
	}
	item, err := providerParseMetadata(id, data)
	if err != nil {
		return Item{}, err
	}
	torrentIdx, filesXMLIdx := providerFindArtifacts(item.Files)
	var filesXML *providerFilesXMLInfo
	if torrentIdx >= 0 {
		var listed *File
		if filesXMLIdx >= 0 {
			listed = &item.Files[filesXMLIdx]
		}
		filesXML = p.fetchFilesXML(ctx, id, listed)
		if filesXML != nil {
			providerApplyFilesXML(&item, filesXML)
		}
		item.Torrent = p.fetchTorrent(ctx, id, item.Files[torrentIdx])
		providerValidateTorrent(&item.Torrent, filesXML, &item)
	}
	providerMapTorrentFiles(&item)
	providerDetectZip(&item)
	providerFinalizeItem(&item)
	p.cachePut(item)
	return providerCloneItem(item), nil
}

// providerParseMetadata decodes one /metadata response body. It tolerates the
// archive.org shapes where scalar fields arrive as string, number, boolean or
// array, and where a missing/dark item is a 200 response with an empty body.
func providerParseMetadata(requestedID string, data []byte) (Item, error) {
	var root map[string]json.RawMessage
	if err := json.Unmarshal(data, &root); err != nil {
		return Item{}, fmt.Errorf("archive: decode item metadata: %w", err)
	}
	if len(root) == 0 {
		return Item{}, ErrNotFound
	}
	if msg := providerJSONError(root["error"]); msg != "" {
		return Item{}, fmt.Errorf("archive: item metadata failed: %s", msg)
	}
	metaRaw := bytes.TrimSpace(root["metadata"])
	if len(metaRaw) == 0 || bytes.Equal(metaRaw, []byte("null")) {
		return Item{}, ErrNotFound
	}
	var meta map[string]json.RawMessage
	if err := json.Unmarshal(metaRaw, &meta); err != nil || len(meta) == 0 {
		return Item{}, ErrNotFound
	}
	item := Item{
		Identifier:  strings.TrimSpace(providerJSONString(meta["identifier"])),
		Title:       providerJSONString(meta["title"]),
		Creator:     strings.Join(providerJSONStrings(meta["creator"]), ", "),
		MediaType:   strings.TrimSpace(providerJSONString(meta["mediatype"])),
		Collections: providerJSONStrings(meta["collection"]),
		LicenceURL:  providerJSONString(meta["licenseurl"]),
		Rights:      providerJSONString(meta["rights"]),
		PublicDate:  providerJSONString(meta["publicdate"]),
	}
	if item.Identifier == "" {
		item.Identifier = requestedID
	}
	item.Year = int(providerJSONInt(meta["year"]))
	if item.Year == 0 {
		item.Year = providerYearFromDate(providerJSONString(meta["date"]))
	}
	if item.Year == 0 {
		item.Year = providerYearFromDate(item.PublicDate)
	}
	item.Restricted = providerJSONBool(meta["access-restricted-item"]) || providerJSONBool(meta["restricted"])
	item.Dark = providerJSONBool(root["is_dark"]) || providerJSONBool(meta["is_dark"]) || providerJSONBool(meta["dark"])
	item.ItemSize = providerJSONInt(meta["item_size"])
	item.FilesCount = int(providerJSONInt(meta["files_count"]))
	item.WatchURL = archiveBaseURL + "/details/" + url.PathEscape(item.Identifier)

	if rawFiles := bytes.TrimSpace(root["files"]); len(rawFiles) > 0 && !bytes.Equal(rawFiles, []byte("null")) {
		var raw []map[string]json.RawMessage
		if err := json.Unmarshal(rawFiles, &raw); err == nil {
			item.Files = providerParseFiles(raw, item.Year)
		}
	}
	if item.Dark && len(item.Files) == 0 {
		return Item{}, ErrNotFound
	}
	return item, nil
}

// providerParseFiles converts metadata files[] entries into the frozen File
// model. Missing/typed values are tolerated; unparsable values stay zero.
func providerParseFiles(raws []map[string]json.RawMessage, fallbackYear int) []File {
	files := make([]File, 0, len(raws))
	for _, raw := range raws {
		name := strings.TrimSpace(providerJSONString(raw["name"]))
		if name == "" {
			continue
		}
		f := File{
			Name:              name,
			Format:            strings.TrimSpace(providerJSONString(raw["format"])),
			Source:            strings.ToLower(strings.TrimSpace(providerJSONString(raw["source"]))),
			Original:          strings.TrimSpace(providerJSONString(raw["original"])),
			Private:           providerJSONBool(raw["private"]),
			MD5:               providerNormalizeChecksum(providerJSONString(raw["md5"])),
			SHA1:              providerNormalizeChecksum(providerJSONString(raw["sha1"])),
			CRC32:             providerNormalizeChecksum(providerJSONString(raw["crc32"])),
			Title:             providerJSONString(raw["title"]),
			Artist:            providerJSONString(raw["artist"]),
			Album:             providerJSONString(raw["album"]),
			AlbumArtist:       providerJSONString(raw["album_artist"]),
			TrackNo:           providerJSONLeadingInt(raw["track"]),
			DiscNo:            providerJSONLeadingInt(raw["disc"]),
			DurationMS:        providerParseLengthMS(providerJSONString(raw["length"])),
			TorrentFileIndex:  -1,
			SeedabilityReason: "",
		}
		if f.AlbumArtist == "" {
			f.AlbumArtist = providerJSONString(raw["albumartist"])
		}
		f.SizeBytes = providerJSONInt(raw["size"])
		f.Year = int(providerJSONInt(raw["year"]))
		if f.Year == 0 {
			f.Year = fallbackYear
		}
		if f.Source == "" && f.Original != "" {
			f.Source = "derivative"
		}
		f.BitrateKbps = int(providerJSONInt(raw["bitrate"]))
		if f.BitrateKbps == 0 {
			f.BitrateKbps = providerFormatBitrate(f.Format)
		}
		f.MimeType = providerMimeType(f.Format, f.Name)
		files = append(files, f)
	}
	return files
}

// providerFindArtifacts locates the _files.xml and torrent file entries in the
// metadata file list.
func providerFindArtifacts(files []File) (torrentIdx, filesXMLIdx int) {
	torrentIdx, filesXMLIdx = -1, -1
	for i := range files {
		lower := strings.ToLower(strings.TrimSpace(files[i].Name))
		if filesXMLIdx < 0 && strings.HasSuffix(lower, "_files.xml") {
			filesXMLIdx = i
		}
	}
	for i := range files {
		lower := strings.ToLower(strings.TrimSpace(files[i].Name))
		if !strings.HasSuffix(lower, ".torrent") {
			continue
		}
		if strings.HasSuffix(lower, "_archive.torrent") {
			torrentIdx = i
			break
		}
		if torrentIdx < 0 {
			torrentIdx = i
		}
	}
	return torrentIdx, filesXMLIdx
}

// providerFilesXMLInfo is the parsed checksum/btih sidecar.
type providerFilesXMLInfo struct {
	BTIH   string
	byName map[string]providerFilesXMLEntry
	byBase map[string][]providerFilesXMLEntry
}

type providerFilesXMLEntry struct {
	Name      string
	Format    string
	Source    string
	SizeBytes int64
	MD5       string
	SHA1      string
	CRC32     string
}

type providerFilesXMLDoc struct {
	Files []providerFilesXMLFile `xml:"file"`
	BTIH  string                 `xml:"btih"`
}

type providerFilesXMLFile struct {
	Name   string `xml:"name,attr"`
	Source string `xml:"source,attr"`
	Size   string `xml:"size"`
	MD5    string `xml:"md5"`
	SHA1   string `xml:"sha1"`
	CRC32  string `xml:"crc32"`
	BTIH   string `xml:"btih"`
	Format string `xml:"format"`
}

func (x *providerFilesXMLInfo) lookup(name string) (providerFilesXMLEntry, bool) {
	if x == nil {
		return providerFilesXMLEntry{}, false
	}
	normalized := providerNormalizeName(name)
	if entry, ok := x.byName[normalized]; ok {
		return entry, true
	}
	if entries := x.byBase[path.Base(normalized)]; len(entries) > 0 {
		return entries[0], true
	}
	return providerFilesXMLEntry{}, false
}

// fetchFilesXML downloads and parses _files.xml. It is best effort: a missing
// or malformed sidecar degrades checksum/btih validation instead of failing
// item discovery.
func (p *Provider) fetchFilesXML(ctx context.Context, id string, listed *File) *providerFilesXMLInfo {
	name := id + "_files.xml"
	if listed != nil && strings.TrimSpace(listed.Name) != "" {
		name = listed.Name
	}
	data, err := p.fetchBytes(ctx, p.downloadURL(id, name), archiveMaxFilesXMLBytes)
	if err != nil {
		p.logger().Debug("archive files.xml unavailable", "identifier", id, "error", err)
		return nil
	}
	var doc providerFilesXMLDoc
	if err := xml.Unmarshal(data, &doc); err != nil {
		p.logger().Debug("archive files.xml malformed", "identifier", id, "error", err)
		return nil
	}
	info := &providerFilesXMLInfo{
		BTIH:   strings.ToLower(strings.TrimSpace(doc.BTIH)),
		byName: make(map[string]providerFilesXMLEntry, len(doc.Files)),
		byBase: make(map[string][]providerFilesXMLEntry, len(doc.Files)),
	}
	for _, entry := range doc.Files {
		name := strings.TrimSpace(entry.Name)
		normalized := providerNormalizeName(name)
		if normalized == "" {
			continue
		}
		parsed := providerFilesXMLEntry{
			Name:   name,
			Format: strings.TrimSpace(entry.Format),
			Source: strings.ToLower(strings.TrimSpace(entry.Source)),
			MD5:    providerNormalizeChecksum(entry.MD5),
			SHA1:   providerNormalizeChecksum(entry.SHA1),
			CRC32:  providerNormalizeChecksum(entry.CRC32),
		}
		if size, err := strconv.ParseInt(strings.TrimSpace(entry.Size), 10, 64); err == nil && size >= 0 {
			parsed.SizeBytes = size
		}
		if _, exists := info.byName[normalized]; !exists {
			info.byName[normalized] = parsed
		}
		base := path.Base(normalized)
		info.byBase[base] = append(info.byBase[base], parsed)
		if info.BTIH == "" {
			info.BTIH = strings.ToLower(strings.TrimSpace(entry.BTIH))
		}
	}
	return info
}

// providerApplyFilesXML fills checksums/sizes/formats that metadata omitted.
func providerApplyFilesXML(item *Item, info *providerFilesXMLInfo) {
	if info == nil {
		return
	}
	for i := range item.Files {
		f := &item.Files[i]
		entry, ok := info.lookup(f.Name)
		if !ok {
			continue
		}
		if f.SizeBytes == 0 && entry.SizeBytes > 0 {
			f.SizeBytes = entry.SizeBytes
		}
		if f.MD5 == "" {
			f.MD5 = entry.MD5
		}
		if f.SHA1 == "" {
			f.SHA1 = entry.SHA1
		}
		if f.CRC32 == "" {
			f.CRC32 = entry.CRC32
		}
		if f.Format == "" && entry.Format != "" {
			f.Format = entry.Format
			f.MimeType = providerMimeType(f.Format, f.Name)
		}
		if f.Source == "" && entry.Source != "" {
			f.Source = entry.Source
		}
	}
}

// fetchTorrent downloads and parses the archive v1 torrent. A failed fetch or
// parse leaves Available=false; the item still resolves over HTTP.
func (p *Provider) fetchTorrent(ctx context.Context, id string, listed File) TorrentInfo {
	ti := TorrentInfo{}
	data, err := p.fetchBytes(ctx, p.downloadURL(id, listed.Name), archiveMaxTorrentBytes)
	if err != nil {
		p.logger().Debug("archive torrent unavailable", "identifier", id, "error", err)
		return ti
	}
	mi, err := metainfo.Load(bytes.NewReader(data))
	if err != nil {
		p.logger().Debug("archive torrent malformed", "identifier", id, "error", err)
		return ti
	}
	info, err := mi.UnmarshalInfo()
	if err != nil {
		p.logger().Debug("archive torrent info malformed", "identifier", id, "error", err)
		return ti
	}
	ti.Available = true
	ti.Metainfo = append([]byte(nil), data...)
	ti.InfoHash = mi.HashInfoBytes().HexString()
	ti.Trackers = mi.UpvertedAnnounceList().DistinctValues()
	ti.Webseeds = append([]string(nil), mi.UrlList...)
	if !info.HasV1() || info.PieceLength <= 0 || len(info.Pieces) == 0 {
		return ti
	}
	offset := int64(0)
	for i, fi := range info.UpvertedFiles() {
		parts := fi.BestPath()
		if len(parts) == 0 {
			parts = []string{info.BestName()}
		}
		ti.Files = append(ti.Files, TorrentFile{
			Index:     i,
			Path:      strings.Join(parts, "/"),
			SizeBytes: fi.Length,
			Offset:    offset,
		})
		offset += fi.Length
	}
	ti.FileCount = len(ti.Files)
	ti.TotalBytes = offset
	if len(ti.Files) == 0 || ti.TotalBytes <= 0 {
		return ti
	}
	ti.Valid = true
	p.storeTorrentPieceLength(ti.InfoHash, info.PieceLength)
	return ti
}

// providerValidateTorrent checks the parsed torrent against _files.xml btih and
// known file sizes. A mismatch or missing size marks the torrent stale and
// unusable for transport selection.
func providerValidateTorrent(ti *TorrentInfo, filesXML *providerFilesXMLInfo, item *Item) {
	if ti == nil || !ti.Available || !ti.Valid {
		return
	}
	stale := false
	if filesXML != nil && filesXML.BTIH != "" && !strings.EqualFold(filesXML.BTIH, ti.InfoHash) {
		stale = true
	}
	for _, tf := range ti.Files {
		if tf.SizeBytes <= 0 {
			stale = true
			continue
		}
		if want, ok := providerExpectedSize(filesXML, item, tf.Path); ok && want != tf.SizeBytes {
			stale = true
		}
	}
	if stale {
		ti.Stale = true
		ti.Valid = false
	}
}

// providerExpectedSize resolves the authoritative size for a torrent path.
func providerExpectedSize(filesXML *providerFilesXMLInfo, item *Item, torrentPath string) (int64, bool) {
	if entry, ok := filesXML.lookup(torrentPath); ok && entry.SizeBytes > 0 {
		return entry.SizeBytes, true
	}
	normalized := providerNormalizeName(torrentPath)
	base := path.Base(normalized)
	for i := range item.Files {
		f := &item.Files[i]
		if f.SizeBytes <= 0 {
			continue
		}
		if providerNormalizeName(f.Name) == normalized || providerBaseName(f.Name) == base {
			return f.SizeBytes, true
		}
	}
	return 0, false
}

// providerMapTorrentFiles maps each item file to its torrent entry and derives
// per-file seedability. Torrent v1 carries no per-file hashes, so matching is
// by normalized path/basename plus size.
func providerMapTorrentFiles(item *Item) {
	ti := &item.Torrent
	for i := range item.Files {
		f := &item.Files[i]
		f.TorrentFileIndex = -1
		f.Seedable = false
		if providerIsMetadataArtifact(f.Name) {
			f.SeedabilityReason = "not_in_torrent"
			continue
		}
		if f.Private {
			f.SeedabilityReason = "private"
			continue
		}
		if ti.Valid {
			index, mismatch := providerMatchTorrentFile(*ti, *f)
			if index >= 0 {
				f.TorrentFileIndex = index
				f.Seedable = true
				f.SeedabilityReason = ""
				continue
			}
			if mismatch {
				f.SeedabilityReason = "hash_mismatch"
				continue
			}
			f.SeedabilityReason = "not_in_torrent"
			continue
		}
		if ti.Available {
			f.SeedabilityReason = "stale_torrent"
		} else {
			f.SeedabilityReason = "no_torrent"
		}
	}
}

// providerMatchTorrentFile returns the torrent file index for f. The mismatch
// flag reports that a same-named torrent entry exists with a different size.
func providerMatchTorrentFile(ti TorrentInfo, f File) (index int, mismatch bool) {
	normalized := providerNormalizeName(f.Name)
	base := path.Base(normalized)
	index = -1
	for i, tf := range ti.Files {
		torrentName := providerNormalizeName(tf.Path)
		if torrentName == "" {
			continue
		}
		samePath := torrentName == normalized
		sameBase := path.Base(torrentName) == base
		if !samePath && !sameBase {
			continue
		}
		sizeOK := f.SizeBytes <= 0 || tf.SizeBytes <= 0 || f.SizeBytes == tf.SizeBytes
		if !sizeOK {
			mismatch = true
			continue
		}
		if samePath {
			return i, false
		}
		if index < 0 {
			index = i
		}
	}
	return index, mismatch
}

// providerDetectZip classifies ZIP availability: an uploader ZIP artifact wins,
// otherwise derived /compress format ZIPs are offered for audio-like items.
func providerDetectZip(item *Item) {
	for i := range item.Files {
		f := &item.Files[i]
		if providerIsZipArtifact(*f) {
			item.Zip = ZipInfo{Available: true, Kind: "uploader", Formats: []string{"ZIP"}}
			return
		}
	}
	formats := providerDerivedCompressFormats(item.Files)
	if len(formats) > 0 {
		item.Zip = ZipInfo{Available: true, Kind: "compress", Formats: formats}
		return
	}
	item.Zip = ZipInfo{Kind: "none"}
}

func providerIsZipArtifact(f File) bool {
	if f.Private {
		return false
	}
	if strings.HasSuffix(strings.ToLower(strings.TrimSpace(f.Name)), ".zip") {
		return true
	}
	return strings.Contains(providerNormalizeToken(f.Format), "zip")
}

// providerDerivedCompressFormats returns the archive /compress format labels
// derived from the item's audio format list.
func providerDerivedCompressFormats(files []File) []string {
	seen := map[string]struct{}{}
	var formats []string
	for i := range files {
		f := &files[i]
		if f.Private || f.Format == "" || providerIsSidecar(*f) {
			continue
		}
		family := providerFormatFamily(*f)
		if !providerIsAudioFamily(family) {
			continue
		}
		key := strings.ToLower(strings.TrimSpace(f.Format))
		if _, ok := seen[key]; ok {
			continue
		}
		seen[key] = struct{}{}
		formats = append(formats, strings.TrimSpace(f.Format))
	}
	return formats
}

// providerFinalizeItem derives item totals, restricted state and format list.
func providerFinalizeItem(item *Item) {
	if item.FilesCount <= 0 {
		item.FilesCount = len(item.Files)
	}
	media, privateMedia := 0, 0
	total := int64(0)
	seen := map[string]struct{}{}
	for i := range item.Files {
		f := &item.Files[i]
		total += f.SizeBytes
		if providerIsSidecar(*f) {
			continue
		}
		media++
		if f.Private {
			privateMedia++
		}
		if f.Format != "" {
			key := strings.ToLower(strings.TrimSpace(f.Format))
			if _, ok := seen[key]; !ok {
				seen[key] = struct{}{}
				item.Formats = append(item.Formats, strings.TrimSpace(f.Format))
			}
		}
	}
	if media > 0 && privateMedia == media {
		item.Restricted = true
	}
	for i := range item.Files {
		if item.Restricted || item.Files[i].Private {
			item.Files[i].Restricted = true
		}
	}
	if item.ItemSize <= 0 {
		item.ItemSize = total
	}
}

// Plan resolves an item and plans the requested selection.
func (p *Provider) Plan(ctx context.Context, identifier string, fileNames, formats []string, quality string) (Plan, error) {
	item, err := p.GetItem(ctx, identifier)
	if err != nil {
		return Plan{}, err
	}
	return p.PlanItem(ctx, item, fileNames, formats, quality)
}

// PlanItem builds transport options for an already resolved item. It performs
// no network calls: everything it needs is on the Item and provider state.
func (p *Provider) PlanItem(ctx context.Context, item Item, fileNames, formats []string, quality string) (Plan, error) {
	// M31.1: a ZIP-only item has no selectable file entries. Enumerate its central
	// directory (bounded and cached) so the planner can offer the ranged transport.
	if item.Zip.Available && len(planCandidateFiles(item, fileNames, formats)) == 0 {
		if members, err := p.enumerateZipMembers(ctx, item); err == nil && len(members) > 0 {
			item.Zip.Members = members
		}
	}
	return p.planItem(item, fileNames, formats, quality)
}

// providerSearchSummary converts one advancedsearch.php doc.
func providerSearchSummary(raw json.RawMessage) (ItemSummary, bool) {
	var doc map[string]json.RawMessage
	if err := json.Unmarshal(raw, &doc); err != nil || len(doc) == 0 {
		return ItemSummary{}, false
	}
	identifier := strings.TrimSpace(providerJSONString(doc["identifier"]))
	if identifier == "" {
		return ItemSummary{}, false
	}
	summary := ItemSummary{
		Identifier:  identifier,
		Title:       providerJSONString(doc["title"]),
		Creator:     strings.Join(providerJSONStrings(doc["creator"]), ", "),
		Year:        int(providerJSONInt(doc["year"])),
		MediaType:   strings.TrimSpace(providerJSONString(doc["mediatype"])),
		Collections: providerJSONStrings(doc["collection"]),
		Formats:     providerJSONStrings(doc["format"]),
		ItemSize:    providerJSONInt(doc["item_size"]),
		FilesCount:  int(providerJSONInt(doc["files_count"])),
		Restricted:  providerJSONBool(doc["access-restricted-item"]),
		Dark:        providerJSONBool(doc["dark"]),
	}
	if summary.Year == 0 {
		summary.Year = providerYearFromDate(providerJSONString(doc["date"]))
	}
	for _, format := range summary.Formats {
		if strings.Contains(strings.ToLower(format), "bittorrent") {
			summary.HasTorrent = true
			break
		}
	}
	return summary, true
}

// endpoint builds an archive.org URL, honouring the hermetic test override.
func (p *Provider) endpoint(rawPath string) string {
	base := strings.TrimRight(strings.TrimSpace(p.baseURL), "/")
	if base == "" {
		base = archiveBaseURL
	}
	return base + rawPath
}

// downloadURL builds /download/<id>/<file> with every path segment escaped.
func (p *Provider) downloadURLBase() string {
	if p != nil && strings.TrimSpace(p.baseURL) != "" {
		return strings.TrimRight(strings.TrimSpace(p.baseURL), "/")
	}
	return archiveBaseURL
}

func (p *Provider) downloadURL(identifier, fileName string) string {
	return p.endpoint(archiveDownload + url.PathEscape(identifier) + "/" + providerEscapePath(fileName))
}

func providerEscapePath(name string) string {
	parts := strings.Split(strings.ReplaceAll(strings.TrimSpace(name), "\\", "/"), "/")
	for i := range parts {
		parts[i] = url.PathEscape(parts[i])
	}
	return strings.Join(parts, "/")
}

// fetchBytes downloads a bounded response through the generic HTTP data plane.
// The payload is streamed to a temporary file because httpsource exposes a
// file-download API, not an arbitrary-response-body API.
func (p *Provider) fetchBytes(ctx context.Context, rawURL string, maxBytes uint64) ([]byte, error) {
	if p.HTTP == nil {
		return nil, errors.New("archive: HTTP client not configured")
	}
	dir, err := os.MkdirTemp("", "peerpolis-archive-fetch-*")
	if err != nil {
		return nil, fmt.Errorf("archive: create fetch directory: %w", err)
	}
	defer func() { _ = os.RemoveAll(dir) }()
	dest := filepath.Join(dir, "payload")
	if _, err := p.HTTP.Download(ctx, httpsource.DownloadRequest{URL: rawURL, DestPath: dest, MaxBytes: maxBytes}); err != nil {
		return nil, err
	}
	data, err := os.ReadFile(dest)
	if err != nil {
		return nil, fmt.Errorf("archive: read response: %w", err)
	}
	if uint64(len(data)) > maxBytes {
		return nil, fmt.Errorf("archive: response exceeds %d bytes", maxBytes)
	}
	return data, nil
}

func (p *Provider) config() RuntimeConfig {
	if p == nil || p.Config == nil {
		return RuntimeConfig{}
	}
	return p.Config()
}

func (p *Provider) now() time.Time {
	if p == nil || p.Now == nil {
		return time.Now()
	}
	return p.Now()
}

func (p *Provider) logger() *slog.Logger {
	if p == nil || p.Logger == nil {
		return slog.Default()
	}
	return p.Logger
}

func (p *Provider) cacheTTL() time.Duration {
	seconds := p.config().CacheTTLSeconds
	if seconds == 0 {
		return archiveDefaultCacheTTL
	}
	return time.Duration(seconds) * time.Second
}

func (p *Provider) cacheGet(identifier string) (Item, bool) {
	p.mu.Lock()
	defer p.mu.Unlock()
	entry, ok := p.cache[identifier]
	if !ok {
		return Item{}, false
	}
	ttl := p.cacheTTL()
	if ttl <= 0 || p.now().Sub(entry.at) > ttl {
		delete(p.cache, identifier)
		return Item{}, false
	}
	return providerCloneItem(entry.item), true
}

func (p *Provider) cachePut(item Item) {
	if item.Identifier == "" {
		return
	}
	p.mu.Lock()
	if p.cache == nil {
		p.cache = make(map[string]providerCacheEntry)
	}
	p.cache[item.Identifier] = providerCacheEntry{item: providerCloneItem(item), at: p.now()}
	p.mu.Unlock()
}

func (p *Provider) storeTorrentPieceLength(infoHash string, pieceLength int64) {
	if infoHash == "" || pieceLength <= 0 {
		return
	}
	p.mu.Lock()
	if p.pieceLengths == nil {
		p.pieceLengths = make(map[string]int64)
	}
	p.pieceLengths[strings.ToLower(infoHash)] = pieceLength
	p.mu.Unlock()
}

func (p *Provider) torrentPieceLength(infoHash string) int64 {
	p.mu.Lock()
	defer p.mu.Unlock()
	return p.pieceLengths[strings.ToLower(infoHash)]
}

// providerCloneItem returns a defensive copy of an Item.
func providerCloneItem(in Item) Item {
	out := in
	out.Collections = append([]string(nil), in.Collections...)
	out.Formats = append([]string(nil), in.Formats...)
	out.Files = append([]File(nil), in.Files...)
	out.Torrent = in.Torrent
	out.Torrent.Trackers = append([]string(nil), in.Torrent.Trackers...)
	out.Torrent.Webseeds = append([]string(nil), in.Torrent.Webseeds...)
	out.Torrent.Files = append([]TorrentFile(nil), in.Torrent.Files...)
	out.Zip = in.Zip
	out.Zip.Formats = append([]string(nil), in.Zip.Formats...)
	return out
}

// --- tolerant JSON helpers -------------------------------------------------

func providerJSONString(raw json.RawMessage) string {
	trimmed := bytes.TrimSpace(raw)
	if len(trimmed) == 0 || bytes.Equal(trimmed, []byte("null")) {
		return ""
	}
	var s string
	if err := json.Unmarshal(trimmed, &s); err == nil {
		return strings.TrimSpace(s)
	}
	var b bool
	if err := json.Unmarshal(trimmed, &b); err == nil {
		return strconv.FormatBool(b)
	}
	var f float64
	if err := json.Unmarshal(trimmed, &f); err == nil {
		return strconv.FormatFloat(f, 'f', -1, 64)
	}
	var list []json.RawMessage
	if err := json.Unmarshal(trimmed, &list); err == nil {
		for _, item := range list {
			if v := providerJSONString(item); v != "" {
				return v
			}
		}
	}
	return ""
}

func providerJSONStrings(raw json.RawMessage) []string {
	trimmed := bytes.TrimSpace(raw)
	if len(trimmed) == 0 || bytes.Equal(trimmed, []byte("null")) {
		return nil
	}
	var s string
	if err := json.Unmarshal(trimmed, &s); err == nil {
		if strings.TrimSpace(s) == "" {
			return nil
		}
		return []string{strings.TrimSpace(s)}
	}
	var list []json.RawMessage
	if err := json.Unmarshal(trimmed, &list); err == nil {
		out := make([]string, 0, len(list))
		for _, item := range list {
			if v := providerJSONString(item); v != "" {
				out = append(out, v)
			}
		}
		return out
	}
	return nil
}

func providerJSONInt(raw json.RawMessage) int64 {
	trimmed := bytes.TrimSpace(raw)
	if len(trimmed) == 0 || bytes.Equal(trimmed, []byte("null")) {
		return 0
	}
	var n int64
	if err := json.Unmarshal(trimmed, &n); err == nil {
		return n
	}
	var f float64
	if err := json.Unmarshal(trimmed, &f); err == nil {
		return int64(f)
	}
	s := providerJSONString(raw)
	if parsed, err := strconv.ParseInt(strings.TrimSpace(s), 10, 64); err == nil {
		return parsed
	}
	if parsed, err := strconv.ParseFloat(strings.TrimSpace(s), 64); err == nil {
		return int64(parsed)
	}
	return 0
}

func providerJSONBool(raw json.RawMessage) bool {
	trimmed := bytes.TrimSpace(raw)
	if len(trimmed) == 0 || bytes.Equal(trimmed, []byte("null")) {
		return false
	}
	var b bool
	if err := json.Unmarshal(trimmed, &b); err == nil {
		return b
	}
	switch strings.ToLower(providerJSONString(raw)) {
	case "true", "1", "yes", "y", "on":
		return true
	}
	return false
}

func providerJSONLeadingInt(raw json.RawMessage) int {
	return providerParseLeadingInt(providerJSONString(raw))
}

func providerJSONError(raw json.RawMessage) string {
	trimmed := bytes.TrimSpace(raw)
	if len(trimmed) == 0 || bytes.Equal(trimmed, []byte("null")) {
		return ""
	}
	var s string
	if err := json.Unmarshal(trimmed, &s); err == nil {
		return strings.TrimSpace(s)
	}
	var obj map[string]json.RawMessage
	if err := json.Unmarshal(trimmed, &obj); err == nil {
		for _, key := range []string{"message", "msg", "error", "code"} {
			if value := providerJSONString(obj[key]); value != "" {
				return value
			}
		}
	}
	return strings.TrimSpace(string(trimmed))
}

// --- parsing helpers -------------------------------------------------------

func providerParseLeadingInt(raw string) int {
	s := strings.TrimSpace(raw)
	end := 0
	for end < len(s) && s[end] >= '0' && s[end] <= '9' {
		end++
	}
	if end == 0 {
		return 0
	}
	n, err := strconv.Atoi(s[:end])
	if err != nil {
		return 0
	}
	return n
}

// providerParseLengthMS parses archive.org length values: float seconds
// ("892.71"), "mm:ss" or "h:mm:ss" (each part may be fractional).
func providerParseLengthMS(raw string) int64 {
	s := strings.TrimSpace(raw)
	if s == "" {
		return 0
	}
	if strings.Contains(s, ":") {
		parts := strings.Split(s, ":")
		if len(parts) < 2 || len(parts) > 3 {
			return 0
		}
		total := 0.0
		for _, part := range parts {
			value, err := strconv.ParseFloat(strings.TrimSpace(part), 64)
			if err != nil || value < 0 {
				return 0
			}
			total = total*60 + value
		}
		return int64(total*1000 + 0.5)
	}
	value, err := strconv.ParseFloat(s, 64)
	if err != nil || value < 0 {
		return 0
	}
	return int64(value*1000 + 0.5)
}

func providerYearFromDate(raw string) int {
	s := strings.TrimSpace(raw)
	if len(s) < 4 {
		return 0
	}
	for i := 0; i < 4; i++ {
		if s[i] < '0' || s[i] > '9' {
			return 0
		}
	}
	year, err := strconv.Atoi(s[:4])
	if err != nil || year < 1 {
		return 0
	}
	return year
}

func providerNormalizeChecksum(raw string) string {
	return strings.ToLower(strings.TrimSpace(raw))
}

func providerNormalizeToken(raw string) string {
	s := strings.ToLower(strings.TrimSpace(raw))
	s = strings.ReplaceAll(s, "_", " ")
	s = strings.ReplaceAll(s, "-", " ")
	return strings.Join(strings.Fields(s), " ")
}

// providerNormalizeName normalizes an item or torrent relative path for
// matching: forward slashes, no leading slash/dot segment, cleaned, lowercased.
func providerNormalizeName(name string) string {
	n := strings.ReplaceAll(strings.TrimSpace(name), "\\", "/")
	n = strings.TrimPrefix(n, "/")
	for strings.HasPrefix(n, "./") {
		n = n[2:]
	}
	n = path.Clean(n)
	if n == "." || n == "/" {
		return ""
	}
	return strings.ToLower(n)
}

func providerBaseName(name string) string {
	normalized := providerNormalizeName(name)
	if normalized == "" {
		return ""
	}
	return path.Base(normalized)
}

func providerIsMetadataArtifact(name string) bool {
	lower := strings.ToLower(strings.TrimSpace(name))
	return strings.HasSuffix(lower, "_files.xml") || strings.HasSuffix(lower, ".torrent") || strings.HasSuffix(lower, ".xml")
}

// providerIsSidecar reports metadata/checksum/thumbnail files that are not
// themselves playable media.
func providerIsSidecar(f File) bool {
	switch providerNormalizeToken(f.Format) {
	case "metadata", "text", "checksums", "json", "xml", "archive bit torrent", "bit torrent", "item tile":
		return true
	}
	switch strings.ToLower(path.Ext(strings.TrimSpace(f.Name))) {
	case ".xml", ".torrent", ".json", ".txt", ".md5", ".sha1", ".crc32", ".sfv", ".nfo", ".log", ".sqlite", ".db", ".part":
		return true
	}
	return false
}

// --- format family / MIME helpers -----------------------------------------

func providerFormatFamily(f File) string {
	token := providerNormalizeToken(f.Format)
	ext := strings.ToLower(path.Ext(strings.TrimSpace(f.Name)))
	switch {
	case strings.Contains(token, "flac") || ext == ".flac":
		return "flac"
	case strings.Contains(token, "apple lossless") || strings.Contains(token, "alac") || ext == ".alac":
		return "alac"
	case strings.Contains(token, "wave") || token == "wav" || ext == ".wav":
		return "wav"
	case strings.Contains(token, "monkey") || token == "ape" || ext == ".ape":
		return "ape"
	case strings.Contains(token, "aiff") || ext == ".aiff" || ext == ".aif":
		return "aiff"
	case strings.Contains(token, "vbr mp3") || strings.Contains(token, "mp3") || ext == ".mp3":
		return "mp3"
	case strings.Contains(token, "opus") || ext == ".opus":
		return "opus"
	case strings.Contains(token, "vorbis") || strings.Contains(token, "ogg") || ext == ".ogg" || ext == ".oga":
		return "ogg"
	case strings.Contains(token, "aac") || ext == ".aac":
		return "aac"
	case strings.Contains(token, "windows media audio") || token == "wma" || ext == ".wma":
		return "wma"
	case strings.Contains(token, "mpeg4") || strings.Contains(token, "mp4") || strings.Contains(token, "h.264") || strings.Contains(token, "h264") || ext == ".mp4" || ext == ".m4v":
		return "mp4"
	case strings.Contains(token, "webm") || strings.Contains(token, "vp8") || strings.Contains(token, "vp9") || ext == ".webm":
		return "webm"
	case strings.Contains(token, "matroska") || token == "mkv" || ext == ".mkv":
		return "mkv"
	case strings.Contains(token, "avi") || ext == ".avi":
		return "avi"
	case strings.Contains(token, "mpeg2") || strings.Contains(token, "mpeg1") || ext == ".mpg" || ext == ".mpeg":
		return "mpeg"
	case strings.Contains(token, "jpeg") || token == "jpg" || ext == ".jpg" || ext == ".jpeg":
		return "jpeg"
	case strings.Contains(token, "png") || ext == ".png":
		return "png"
	case strings.Contains(token, "gif") || ext == ".gif":
		return "gif"
	case strings.Contains(token, "pdf") || ext == ".pdf":
		return "pdf"
	case strings.Contains(token, "epub") || ext == ".epub":
		return "epub"
	case strings.Contains(token, "djvu") || ext == ".djvu":
		return "djvu"
	case strings.Contains(token, "zip") || ext == ".zip":
		return "zip"
	case strings.Contains(token, "text") || token == "txt" || ext == ".txt":
		return "text"
	case strings.Contains(token, "metadata") || ext == ".xml":
		return "metadata"
	}
	if family, ok := providerExtensionFamily(strings.TrimPrefix(ext, ".")); ok {
		return family
	}
	return "other"
}

func providerExtensionFamily(ext string) (string, bool) {
	switch ext {
	case "flac":
		return "flac", true
	case "alac", "m4a":
		return "alac", true
	case "wav", "wave":
		return "wav", true
	case "ape":
		return "ape", true
	case "aiff", "aif":
		return "aiff", true
	case "mp3":
		return "mp3", true
	case "opus":
		return "opus", true
	case "ogg", "oga":
		return "ogg", true
	case "aac":
		return "aac", true
	case "wma":
		return "wma", true
	case "mp4", "m4v":
		return "mp4", true
	case "webm":
		return "webm", true
	case "mkv":
		return "mkv", true
	case "avi":
		return "avi", true
	case "jpg", "jpeg":
		return "jpeg", true
	case "png":
		return "png", true
	case "gif":
		return "gif", true
	case "pdf":
		return "pdf", true
	case "epub":
		return "epub", true
	case "djvu":
		return "djvu", true
	case "zip":
		return "zip", true
	case "txt":
		return "text", true
	case "xml":
		return "metadata", true
	}
	return "", false
}

func providerIsAudioFamily(family string) bool {
	switch family {
	case "flac", "alac", "wav", "ape", "aiff", "mp3", "ogg", "opus", "aac", "wma":
		return true
	}
	return false
}

func providerIsLosslessFamily(family string) bool {
	switch family {
	case "flac", "alac", "wav", "ape", "aiff":
		return true
	}
	return false
}

// providerFormatBitrate extracts a bitrate from archive format labels such as
// "64Kbps MP3" or "320Kbps MP3". Only digits followed by a kbps/kbit unit count,
// so the trailing digit of "MP3" or "H.264" is not mistaken for a bitrate.
func providerFormatBitrate(format string) int {
	lower := strings.ToLower(strings.TrimSpace(format))
	best := 0
	for i := 0; i < len(lower); {
		if lower[i] < '0' || lower[i] > '9' {
			i++
			continue
		}
		end := i
		for end < len(lower) && lower[end] >= '0' && lower[end] <= '9' {
			end++
		}
		value, err := strconv.Atoi(lower[i:end])
		if err == nil {
			rest := strings.TrimLeft(lower[end:], " ")
			if strings.HasPrefix(rest, "kbps") || strings.HasPrefix(rest, "kbit") || strings.HasPrefix(rest, "kb/s") {
				if value > best {
					best = value
				}
			}
		}
		i = end
	}
	return best
}

var providerMimeByFamily = map[string]string{
	"flac":     "audio/flac",
	"alac":     "audio/mp4",
	"wav":      "audio/wav",
	"ape":      "audio/x-ape",
	"aiff":     "audio/aiff",
	"mp3":      "audio/mpeg",
	"ogg":      "audio/ogg",
	"opus":     "audio/opus",
	"aac":      "audio/aac",
	"wma":      "audio/x-ms-wma",
	"mp4":      "video/mp4",
	"webm":     "video/webm",
	"mkv":      "video/x-matroska",
	"avi":      "video/x-msvideo",
	"mpeg":     "video/mpeg",
	"jpeg":     "image/jpeg",
	"png":      "image/png",
	"gif":      "image/gif",
	"pdf":      "application/pdf",
	"epub":     "application/epub+zip",
	"djvu":     "image/vnd.djvu",
	"zip":      "application/zip",
	"text":     "text/plain",
	"metadata": "application/xml",
}

// providerMimeType normalizes a MIME type from the archive format label,
// falling back to the file extension.
func providerMimeType(format, name string) string {
	family := providerFormatFamily(File{Format: format, Name: name})
	if mimeType, ok := providerMimeByFamily[family]; ok {
		return mimeType
	}
	ext := strings.ToLower(path.Ext(strings.TrimSpace(name)))
	if ext == ".torrent" {
		return "application/x-bittorrent"
	}
	if byExt := mime.TypeByExtension(ext); byExt != "" {
		if idx := strings.Index(byExt, ";"); idx >= 0 {
			byExt = strings.TrimSpace(byExt[:idx])
		}
		return byExt
	}
	return "application/octet-stream"
}
