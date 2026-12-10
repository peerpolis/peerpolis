package archive

import (
	"fmt"
	"path"
	"sort"
	"strings"
)

// planItem builds the transport plan for an already resolved item. It never
// performs network calls: it works from the metadata/torrent state on the Item
// plus the provider's cached torrent piece lengths.
func (p *Provider) planItem(item Item, fileNames, formats []string, quality string) (Plan, error) {
	cfg := p.config()
	normalizedQuality := planNormalizeQuality(quality)
	selected := planSelectFiles(item, fileNames, formats, normalizedQuality)
	if len(selected) == 0 {
		return Plan{Item: item}, fmt.Errorf("%w: %s", errNoCandidates, item.Identifier)
	}

	var selectedBytes int64
	for _, f := range selected {
		if f.SizeBytes > 0 {
			selectedBytes += f.SizeBytes
		}
	}
	selectionFormats := planSelectedFormats(selected)
	qualityLabel := "auto"
	if normalizedQuality != "" {
		qualityLabel = normalizedQuality
	}
	allMapped, seedReason := planSeedState(item, selected)

	var torrentOption *TransportOption
	if item.Torrent.Valid && allMapped {
		pieceLength := int64(0)
		if p != nil {
			pieceLength = p.torrentPieceLength(item.Torrent.InfoHash)
		}
		boundary := planBoundaryBytes(item.Torrent, selected, pieceLength)
		torrentOption = &TransportOption{
			Kind:                TransportTorrent,
			Label:               "BitTorrent",
			Formats:             append([]string(nil), selectionFormats...),
			Quality:             qualityLabel,
			SelectedBytes:       selectedBytes,
			EstimatedBytes:      selectedBytes + boundary,
			BoundaryBytes:       boundary,
			FileCount:           len(selected),
			Seedable:            true,
			RequiresPublicSwarm: true,
			Reason:              "valid archive torrent covers the selected files",
		}
	}

	httpSeedable := false
	httpReason := ""
	switch {
	case !cfg.SeedHTTPMatched:
		httpReason = "matched_http_seeding_disabled"
	case allMapped:
		httpSeedable = true
		httpReason = "bytes match archive torrent; matched HTTP seeding"
	default:
		httpReason = seedReason
	}
	hasRealSelection := false
	for _, f := range selected {
		if !f.ZipMember && !f.ZipBundle {
			hasRealSelection = true
			break
		}
	}
	var httpOption *TransportOption
	if hasRealSelection {
		httpOption = &TransportOption{
			Kind:                TransportHTTPFile,
			Label:               "HTTP files",
			Formats:             append([]string(nil), selectionFormats...),
			Quality:             qualityLabel,
			SelectedBytes:       selectedBytes,
			EstimatedBytes:      selectedBytes,
			FileCount:           len(selected),
			Seedable:            httpSeedable,
			RequiresPublicSwarm: httpSeedable,
			Reason:              httpReason,
		}
	}

	var zipOption *TransportOption
	if item.Zip.Available {
		estimated := item.ItemSize
		if estimated < selectedBytes {
			estimated = selectedBytes
		}
		zipSeedable, zipReason := planZipSeedState(item, cfg)
		zipOption = &TransportOption{
			Kind:                TransportHTTPZip,
			Label:               "HTTP ZIP",
			Formats:             append([]string(nil), item.Zip.Formats...),
			Quality:             qualityLabel,
			SelectedBytes:       selectedBytes,
			EstimatedBytes:      estimated,
			FileCount:           len(selected),
			Seedable:            zipSeedable,
			RequiresPublicSwarm: zipSeedable,
			Reason:              zipReason,
		}
	}

	var zipRangeOption *TransportOption
	if item.Zip.Available && !hasRealSelection && len(item.Zip.Members) > 0 {
		memberTotal := int64(0)
		for _, member := range item.Zip.Members {
			memberTotal += member.SizeBytes
		}
		// Strict subset only: when the selection covers the archive, the ranged
		// directory read is pure overhead (measured 1.0013x on a single-member ZIP).
		if selectedBytes < memberTotal {
			zipRangeOption = &TransportOption{
				Kind:                TransportHTTPZipRange,
				Label:               "HTTP ZIP (ranged)",
				Formats:             append([]string(nil), selectionFormats...),
				Quality:             qualityLabel,
				SelectedBytes:       selectedBytes,
				EstimatedBytes:      selectedBytes + zipRangeOverheadEstimate,
				FileCount:           len(selected),
				Seedable:            httpSeedable,
				RequiresPublicSwarm: httpSeedable,
				Reason:              "zip_members_enumerated",
			}
		}
	}

	recommended := planRecommend(cfg, torrentOption, zipOption, zipRangeOption, httpOption, len(selected))
	fallbackKind := planFallbackKind(cfg, recommended, torrentOption, zipOption, zipRangeOption, httpOption, len(selected))

	options := make([]TransportOption, 0, 4)
	if torrentOption != nil {
		options = append(options, *torrentOption)
	}
	if zipOption != nil {
		options = append(options, *zipOption)
	}
	if zipRangeOption != nil {
		options = append(options, *zipRangeOption)
	}
	if httpOption != nil {
		options = append(options, *httpOption)
	}
	for i := range options {
		options[i].Fallback = options[i].Kind == fallbackKind
		options[i].Recommended = options[i].Kind == recommended.Kind
	}
	for i := range options {
		if options[i].Kind == recommended.Kind {
			recommended = options[i]
			break
		}
	}
	return Plan{Item: item, Options: options, Recommended: recommended}, nil
}

// planNormalizeQuality maps a requested quality to the canonical vocabulary.
func planNormalizeQuality(quality string) string {
	switch strings.ToLower(strings.TrimSpace(quality)) {
	case "lossless":
		return "lossless"
	case "balanced":
		return "balanced"
	case "fastest":
		return "fastest"
	}
	return ""
}

// planSelectFiles applies file name/format filters, then chooses one format
// family and one detail variant (preferring originals) for deterministic
// selection.
// planCandidateFiles selects media entries from item.Files and, for ZIP-only
// items, from the enumerated members. It performs no bundle fallback.
func planCandidateFiles(item Item, fileNames, formats []string) []File {
	nameFilters := planNormalizeNameFilters(fileNames)
	formatFilters := planNormalizeFormatFilters(formats)
	candidates := make([]File, 0, len(item.Files))
	for _, f := range item.Files {
		// The archive container is offered as the http_zip transport, never as a
		// media selection (M31.1).
		if isZipFile(f) {
			continue
		}
		if len(nameFilters) > 0 && !planNameMatches(f.Name, nameFilters) {
			continue
		}
		if len(formatFilters) > 0 && !planFormatMatches(f, formatFilters) {
			continue
		}
		candidates = append(candidates, f)
	}
	if len(candidates) == 0 && len(item.Zip.Members) > 0 {
		for _, member := range item.Zip.Members {
			file, ok := planZipMemberFile(member)
			if !ok {
				continue
			}
			if len(nameFilters) > 0 && !planNameMatches(file.Name, nameFilters) {
				continue
			}
			if len(formatFilters) > 0 && !planFormatMatches(file, formatFilters) {
				continue
			}
			candidates = append(candidates, file)
		}
	}
	return candidates
}

func planSelectFiles(item Item, fileNames, formats []string, quality string) []File {
	nameFilters := planNormalizeNameFilters(fileNames)
	formatFilters := planNormalizeFormatFilters(formats)
	candidates := planCandidateFiles(item, fileNames, formats)
	if len(candidates) == 0 && item.Zip.Available {
		// M31.1 fallback: the directory could not be enumerated, so the plan can
		// only offer the whole-archive transport and its extraction.
		zipName := fileByNameOrZip(item, nil)
		if zipName == "" {
			zipName = item.Identifier + ".zip"
		}
		return []File{{
			Name:      zipName,
			Format:    "zip",
			MimeType:  "application/zip",
			SizeBytes: item.ItemSize,
			Source:    "zip_bundle",
			ZipBundle: true,
		}}
	}
	if len(candidates) == 0 {
		return nil
	}

	explicit := len(nameFilters) > 0 || len(formatFilters) > 0
	if !explicit {
		if media := planFilter(candidates, func(f File) bool { return !providerIsSidecar(f) }); len(media) > 0 {
			candidates = media
		} else if usable := planFilter(candidates, func(f File) bool { return !providerIsMetadataArtifact(f.Name) }); len(usable) > 0 {
			candidates = usable
		}
	}
	if len(candidates) == 0 {
		return nil
	}

	if families := planGroupByFamily(candidates); len(families) > 1 {
		candidates = families[planBestFamily(candidates, quality)]
	}
	if variants := planGroupByVariant(candidates); len(variants) > 1 {
		candidates = variants[planBestVariant(candidates, quality)]
	}

	sort.SliceStable(candidates, func(i, j int) bool {
		if candidates[i].Name == candidates[j].Name {
			return candidates[i].TorrentFileIndex < candidates[j].TorrentFileIndex
		}
		return candidates[i].Name < candidates[j].Name
	})
	return candidates
}

func planFilter(files []File, keep func(File) bool) []File {
	out := make([]File, 0, len(files))
	for _, f := range files {
		if keep(f) {
			out = append(out, f)
		}
	}
	return out
}

func planNormalizeNameFilters(fileNames []string) []string {
	out := make([]string, 0, len(fileNames))
	for _, raw := range fileNames {
		name := strings.TrimSpace(raw)
		if name == "" {
			continue
		}
		out = append(out, name)
	}
	return out
}

func planNameMatches(name string, filters []string) bool {
	normalized := providerNormalizeName(name)
	base := providerBaseName(name)
	for _, filter := range filters {
		normalizedFilter := providerNormalizeName(filter)
		if normalizedFilter == "" {
			continue
		}
		if normalized == normalizedFilter || base == normalizedFilter || base == path.Base(normalizedFilter) {
			return true
		}
	}
	return false
}

func planNormalizeFormatFilters(formats []string) []string {
	out := make([]string, 0, len(formats))
	for _, raw := range formats {
		token := providerNormalizeToken(raw)
		if token == "" {
			continue
		}
		out = append(out, token)
	}
	return out
}

func planFormatMatches(f File, filters []string) bool {
	formatToken := providerNormalizeToken(f.Format)
	family := providerFormatFamily(f)
	ext := strings.TrimPrefix(strings.ToLower(path.Ext(strings.TrimSpace(f.Name))), ".")
	mimeToken := providerNormalizeToken(f.MimeType)
	for _, filter := range filters {
		switch {
		case filter == formatToken, filter == family, filter == ext, filter == mimeToken:
			return true
		case formatToken != "" && strings.Contains(formatToken, filter):
			return true
		case family != "" && strings.Contains(family, filter):
			return true
		}
	}
	return false
}

// planGroupByFamily groups files by canonical format family.
func planGroupByFamily(files []File) map[string][]File {
	groups := make(map[string][]File, len(files))
	for _, f := range files {
		family := providerFormatFamily(f)
		groups[family] = append(groups[family], f)
	}
	return groups
}

// planGroupByVariant groups files by normalized format detail label.
func planGroupByVariant(files []File) map[string][]File {
	groups := make(map[string][]File, len(files))
	for _, f := range files {
		groups[planVariantKey(f)] = append(groups[planVariantKey(f)], f)
	}
	return groups
}

func planVariantKey(f File) string {
	if format := providerNormalizeToken(f.Format); format != "" {
		return format
	}
	if ext := strings.ToLower(path.Ext(strings.TrimSpace(f.Name))); ext != "" {
		return ext
	}
	return providerFormatFamily(f)
}

// planBestFamily returns the best family key for a quality preference.
func planBestFamily(files []File, quality string) string {
	groups := planGroupByFamily(files)
	keys := make([]string, 0, len(groups))
	for key := range groups {
		keys = append(keys, key)
	}
	sort.Strings(keys)
	best := keys[0]
	bestRank := planFamilyRank(best, quality)
	for _, key := range keys[1:] {
		if rank := planFamilyRank(key, quality); rank < bestRank {
			best, bestRank = key, rank
		}
	}
	return best
}

// planBestVariant returns the best detail-variant key for a quality preference.
func planBestVariant(files []File, quality string) string {
	groups := planGroupByVariant(files)
	keys := make([]string, 0, len(groups))
	for key := range groups {
		keys = append(keys, key)
	}
	sort.Strings(keys)
	best := keys[0]
	for _, key := range keys[1:] {
		if planVariantBetter(groups[key], groups[best], quality) {
			best = key
		}
	}
	return best
}

// planFamilyRank orders format families; lower is preferred. Lossless sources
// win by default and for the lossless preference; balanced/fastest prefer
// high-quality/common lossy families first.
func planFamilyRank(family, quality string) int {
	losslessOrder := []string{"flac", "alac", "wav", "ape", "aiff"}
	lossyOrder := []string{"mp3", "aac", "ogg", "opus", "wma"}
	losslessIndex := planIndex(losslessOrder, family)
	lossyIndex := planIndex(lossyOrder, family)
	switch quality {
	case "balanced", "fastest":
		if lossyIndex >= 0 {
			return lossyIndex
		}
		if losslessIndex >= 0 {
			return 10 + losslessIndex
		}
	default:
		if losslessIndex >= 0 {
			return losslessIndex
		}
		if lossyIndex >= 0 {
			return 10 + lossyIndex
		}
	}
	return 20 + planOtherFamilyRank(family)
}

func planOtherFamilyRank(family string) int {
	switch family {
	case "mp4", "webm", "mkv", "avi", "mpeg":
		return 0
	case "jpeg", "png", "gif":
		return 5
	case "pdf", "epub", "djvu":
		return 10
	}
	return 20
}

func planVariantBetter(candidate, best []File, quality string) bool {
	candidateRate := planGroupBitrate(candidate)
	bestRate := planGroupBitrate(best)
	if quality == "fastest" {
		if candidateRate != bestRate {
			return candidateRate < bestRate
		}
		return planGroupOriginal(candidate) && !planGroupOriginal(best)
	}
	if candidateOriginal, bestOriginal := planGroupOriginal(candidate), planGroupOriginal(best); candidateOriginal != bestOriginal {
		return candidateOriginal
	}
	if candidateRate != bestRate {
		return candidateRate > bestRate
	}
	return false
}

func planGroupOriginal(files []File) bool {
	for _, f := range files {
		if f.Source == "original" || (f.Source == "" && f.Original == "") {
			return true
		}
	}
	return false
}

func planGroupBitrate(files []File) int {
	best := 0
	for _, f := range files {
		if rate := planVariantBitrate(f); rate > best {
			best = rate
		}
	}
	return best
}

func planVariantBitrate(f File) int {
	if f.BitrateKbps > 0 {
		return f.BitrateKbps
	}
	if rate := providerFormatBitrate(f.Format); rate > 0 {
		return rate
	}
	family := providerFormatFamily(f)
	if providerIsLosslessFamily(family) {
		return 1000
	}
	if strings.Contains(providerNormalizeToken(f.Format), "vbr") {
		return 190
	}
	return 128
}

func planIndex(list []string, value string) int {
	for i, item := range list {
		if item == value {
			return i
		}
	}
	return -1
}

// planSelectedFormats returns the exact archive format labels of the selected
// files, preserving order, so downstream job selection can match them.
func planSelectedFormats(files []File) []string {
	seen := make(map[string]struct{}, len(files))
	formats := make([]string, 0, len(files))
	for _, f := range files {
		format := strings.TrimSpace(f.Format)
		if format == "" {
			continue
		}
		key := strings.ToLower(format)
		if _, ok := seen[key]; ok {
			continue
		}
		seen[key] = struct{}{}
		formats = append(formats, format)
	}
	return formats
}

// planSeedState reports whether every selected file is mapped to a valid
// archive torrent entry, plus the most specific blocker reason when not.
func planSeedState(item Item, selected []File) (bool, string) {
	if !item.Torrent.Valid {
		reason := "no_torrent"
		if item.Torrent.Available {
			reason = "stale_torrent"
		}
		// A private or mismatched file reason is more specific than the
		// item-level torrent state.
		for _, f := range selected {
			switch f.SeedabilityReason {
			case "", "no_torrent", "stale_torrent", "not_in_torrent":
				continue
			default:
				reason = f.SeedabilityReason
			}
		}
		return false, reason
	}
	all := true
	reason := ""
	for _, f := range selected {
		if f.Seedable && f.TorrentFileIndex >= 0 {
			continue
		}
		all = false
		if reason == "" {
			reason = f.SeedabilityReason
			if reason == "" {
				reason = "not_in_torrent"
			}
		}
	}
	if reason == "" {
		reason = "not_in_torrent"
	}
	return all, reason
}

// planBoundaryBytes estimates extra bytes needed for torrent pieces shared with
// neighbours: at most one piece per selected-file boundary.
func planBoundaryBytes(torrent TorrentInfo, selected []File, pieceLength int64) int64 {
	if pieceLength <= 0 || len(torrent.Files) == 0 {
		return 0
	}
	byIndex := make(map[int]TorrentFile, len(torrent.Files))
	for _, tf := range torrent.Files {
		byIndex[tf.Index] = tf
	}
	boundaries := make(map[int64]struct{}, len(selected)*2)
	for _, f := range selected {
		tf, ok := byIndex[f.TorrentFileIndex]
		if !ok || tf.SizeBytes <= 0 {
			continue
		}
		start := tf.Offset / pieceLength
		end := (tf.Offset + tf.SizeBytes - 1) / pieceLength
		boundaries[start] = struct{}{}
		boundaries[end] = struct{}{}
	}
	return int64(len(boundaries)) * pieceLength
}

// planZipSeedState reports ZIP seedability: only an uploader ZIP that is itself
// listed in the valid archive torrent can be seeded, and only when matched HTTP
// seeding is enabled.
func planZipSeedState(item Item, cfg RuntimeConfig) (bool, string) {
	if item.Zip.Kind != "uploader" {
		return false, "generated ZIP is not part of the archive torrent"
	}
	if !cfg.SeedHTTPMatched {
		return false, "matched_http_seeding_disabled"
	}
	for i := range item.Files {
		f := &item.Files[i]
		if !providerIsZipArtifact(*f) {
			continue
		}
		if f.Private {
			return false, "private"
		}
		if item.Torrent.Valid && f.TorrentFileIndex >= 0 {
			return true, "ZIP matches the archive torrent"
		}
		switch {
		case !item.Torrent.Available:
			return false, "no_torrent"
		case !item.Torrent.Valid:
			return false, "stale_torrent"
		default:
			return false, "not_in_torrent"
		}
	}
	return false, "zip_not_in_torrent"
}

// planRecommend chooses the recommended transport from the available options.
func planRecommend(cfg RuntimeConfig, torrentOption, zipOption, zipRangeOption, httpOption *TransportOption, selectedCount int) TransportOption {
	preference := strings.ToLower(strings.TrimSpace(cfg.DefaultTransport))
	switch preference {
	case "torrent":
		if torrentOption != nil {
			return *torrentOption
		}
	case "http_zip":
		if zipOption != nil {
			return *zipOption
		}
		if zipRangeOption != nil {
			return *zipRangeOption
		}
		if httpOption != nil {
			return *httpOption
		}
		return TransportOption{}
	case "http_file":
		if httpOption != nil {
			return *httpOption
		}
		if zipRangeOption != nil {
			return *zipRangeOption
		}
		if zipOption != nil {
			return *zipOption
		}
		return TransportOption{}
	}
	// auto (or unset): torrent first, then the ZIP family for multi-file
	// selections (ranged when the item is ZIP-only and the selection is a strict
	// subset), then per-file HTTP.
	if torrentOption != nil {
		return *torrentOption
	}
	if selectedCount > 1 {
		if zipRangeOption != nil {
			return *zipRangeOption
		}
		if zipOption != nil {
			return *zipOption
		}
	}
	if httpOption != nil {
		return *httpOption
	}
	if zipRangeOption != nil {
		return *zipRangeOption
	}
	if zipOption != nil {
		return *zipOption
	}
	return TransportOption{}
}

// planFallbackKind selects the fallback option when HTTP fallback is enabled.
func planFallbackKind(cfg RuntimeConfig, recommended TransportOption, torrentOption, zipOption, zipRangeOption, httpOption *TransportOption, selectedCount int) TransportKind {
	if !cfg.HTTPFallback {
		return ""
	}
	switch recommended.Kind {
	case TransportTorrent:
		if selectedCount > 1 && zipRangeOption != nil {
			return TransportHTTPZipRange
		}
		if selectedCount > 1 && zipOption != nil {
			return TransportHTTPZip
		}
		if httpOption != nil {
			return TransportHTTPFile
		}
	case TransportHTTPZipRange:
		if zipOption != nil {
			return TransportHTTPZip
		}
		if httpOption != nil {
			return TransportHTTPFile
		}
	case TransportHTTPZip:
		if httpOption != nil {
			return TransportHTTPFile
		}
	}
	return ""
}

// zipRangeOverheadEstimate is the conservative directory + tail + block overhead
// for a ranged ZIP plan (measured 68 KiB on a 24-member fixture; capped per plan by
// the 32 MiB central-directory bound).
const zipRangeOverheadEstimate = 1 << 20

// planZipMemberFile projects a ZIP member into a selectable File.
func planZipMemberFile(member ZipRangeMember) (File, bool) {
	ext := strings.ToLower(path.Ext(member.Name))
	media, ok := zipMediaByExt[ext]
	if !ok {
		return File{}, false
	}
	return File{
		Name:      member.Name,
		Format:    media.format,
		MimeType:  media.mime,
		SizeBytes: member.SizeBytes,
		Source:    "zip_member",
		ZipMember: true,
	}, true
}
