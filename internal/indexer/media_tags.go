package indexer

import (
	"bytes"
	"encoding/binary"
	"io"
	"mime"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"unicode/utf16"
	"unicode/utf8"
)

const (
	maxMetaBlockBytes = 4 * 1024 * 1024 // 4 MiB hard cap per metadata section
	oggTailScanBytes  = 64 * 1024       // 64 KiB tail window for Ogg granule_position
	mp3SyncScanBytes  = 64 * 1024       // 64 KiB scan window for first MPEG audio frame
)

// AudioQuality describes probed stream/file encoding characteristics.
type AudioQuality struct {
	Codec        string
	BitrateKbps  uint32
	SampleRateHz uint32
	BitDepth     uint32
	Channels     uint32
}

// MediaMetadata holds extracted MIME type, normalized tag metadata, and probed
// audio quality metrics for an indexed file.
type MediaMetadata struct {
	MimeType string
	Tags     map[string]string
	Quality  AudioQuality
}

// ExtractMediaMetadata inspects filePath strictly read-only using pure-Go binary header parsers
// (FLAC, MP3/ID3v1/ID3v2, Ogg/Vorbis, Ogg/Opus) with zero CGo dependencies.
// Non-media, empty, unreadable, or malformed files fall back gracefully without returning an error.
func ExtractMediaMetadata(filePath string) MediaMetadata {
	fallbackMime := detectMimeType(filepath.Base(filePath))
	meta := MediaMetadata{
		MimeType: fallbackMime,
	}

	f, err := os.Open(filePath)
	if err != nil {
		return meta
	}
	defer func() { _ = f.Close() }()

	st, err := f.Stat()
	if err != nil || !st.Mode().IsRegular() || st.Size() == 0 {
		return meta
	}
	fileSize := st.Size()

	var magic [16]byte
	n, err := io.ReadFull(f, magic[:])
	if err != nil && err != io.EOF && err != io.ErrUnexpectedEOF {
		return meta
	}
	header := magic[:n]
	tags := make(map[string]string)

	var q AudioQuality
	switch {
	case len(header) >= 4 && string(header[:4]) == "fLaC":
		meta.MimeType = "audio/flac"
		q = parseFLAC(f, fileSize, tags)

	case len(header) >= 4 && string(header[:4]) == "OggS":
		var oggMime string
		oggMime, q = parseOgg(f, fileSize, tags)
		if oggMime != "" {
			meta.MimeType = oggMime
		} else if fallbackMime == "application/octet-stream" {
			meta.MimeType = "audio/ogg"
		}

	case len(header) >= 12 && string(header[:4]) == "RIFF" && string(header[8:12]) == "WAVE":
		meta.MimeType = "audio/wav"
		q = parseWAV(f, fileSize, tags)

	case len(header) >= 8 && string(header[4:8]) == "ftyp":
		if fallbackMime == "application/octet-stream" {
			meta.MimeType = "audio/mp4"
		}
		q = parseMP4Audio(f, fileSize, tags)

	case len(header) >= 3 && string(header[:3]) == "ID3":
		meta.MimeType = "audio/mpeg"
		q = parseMP3(f, fileSize, tags)

	case isMP3Candidate(filePath, header):
		if fallbackMime == "application/octet-stream" || strings.EqualFold(filepath.Ext(filePath), ".mp3") {
			meta.MimeType = "audio/mpeg"
		}
		q = parseMP3(f, fileSize, tags)
	}

	applyQualityTags(tags, q)
	meta.Quality = q
	if len(tags) > 0 {
		meta.Tags = tags
	}
	return meta
}

func applyQualityTags(tags map[string]string, q AudioQuality) {
	if q.Codec != "" {
		setTagIfEmpty(tags, "codec", q.Codec)
	}
	if q.BitrateKbps > 0 {
		setTagIfEmpty(tags, "bitrate_kbps", strconv.FormatUint(uint64(q.BitrateKbps), 10))
	}
	if q.SampleRateHz > 0 {
		setTagIfEmpty(tags, "sample_rate_hz", strconv.FormatUint(uint64(q.SampleRateHz), 10))
	}
	if q.BitDepth > 0 {
		setTagIfEmpty(tags, "bit_depth", strconv.FormatUint(uint64(q.BitDepth), 10))
	}
	if q.Channels > 0 {
		setTagIfEmpty(tags, "channels", strconv.FormatUint(uint64(q.Channels), 10))
	}
}

func isMP3Candidate(filePath string, header []byte) bool {
	if strings.EqualFold(filepath.Ext(filePath), ".mp3") {
		return true
	}
	return len(header) >= 2 && header[0] == 0xFF && (header[1]&0xE0) == 0xE0
}

// DetectMimeType resolves file MIME types with explicit audio extension fallbacks so minimal
// Linux containers without /etc/mime.types still return canonical audio MIME types.
func DetectMimeType(fileName string) string {
	return detectMimeType(fileName)
}

// detectMimeType resolves file MIME types with explicit audio extension fallbacks so minimal
// Linux containers without /etc/mime.types still return canonical audio MIME types.
func detectMimeType(fileName string) string {
	ext := strings.ToLower(filepath.Ext(fileName))
	if ext == "" {
		return "application/octet-stream"
	}
	switch ext {
	case ".flac":
		return "audio/flac"
	case ".mp3":
		return "audio/mpeg"
	case ".ogg", ".oga":
		return "audio/ogg"
	case ".opus":
		return "audio/opus"
	case ".wav":
		return "audio/wav"
	case ".m4a":
		return "audio/mp4"
	}
	if mt := mime.TypeByExtension(ext); mt != "" {
		return mt
	}
	return "application/octet-stream"
}

// ==========================================
// FLAC PARSER (RFC 9639)
// ==========================================

func parseFLAC(f *os.File, fileSize int64, tags map[string]string) AudioQuality {
	var q AudioQuality
	if _, err := f.Seek(4, io.SeekStart); err != nil {
		return q
	}

	var hdr [4]byte
	for i := 0; i < 128; i++ {
		if _, err := io.ReadFull(f, hdr[:]); err != nil {
			return q
		}
		isLast := (hdr[0] & 0x80) != 0
		blockType := hdr[0] & 0x7F
		blockLen := int(hdr[1])<<16 | int(hdr[2])<<8 | int(hdr[3])

		if blockLen < 0 || blockLen > maxMetaBlockBytes {
			return q
		}

		switch blockType {
		case 0: // STREAMINFO
			if blockLen >= 18 {
				buf := make([]byte, blockLen)
				if _, err := io.ReadFull(f, buf); err != nil {
					return q
				}
				sampleRate := (uint32(buf[10]) << 12) | (uint32(buf[11]) << 4) | (uint32(buf[12]) >> 4)
				channels := ((uint32(buf[12]) >> 1) & 0x07) + 1
				bitsPerSample := (((uint32(buf[12]) & 0x01) << 4) | (uint32(buf[13]) >> 4)) + 1
				totalSamples := (uint64(buf[13]&0x0F) << 32) | uint64(binary.BigEndian.Uint32(buf[14:18]))
				if sampleRate > 0 {
					q.Codec = "FLAC"
					q.SampleRateHz = sampleRate
					q.Channels = channels
					q.BitDepth = bitsPerSample
				}
				if sampleRate > 0 && totalSamples > 0 {
					durMs := (totalSamples * 1000) / uint64(sampleRate)
					if durMs > 0 {
						tags["duration_ms"] = strconv.FormatUint(durMs, 10)
						if fileSize > 0 {
							q.BitrateKbps = uint32((uint64(fileSize) * 8) / durMs)
						}
					}
				}
			} else if _, err := f.Seek(int64(blockLen), io.SeekCurrent); err != nil {
				return q
			}

		case 4: // VORBIS_COMMENT
			buf := make([]byte, blockLen)
			if _, err := io.ReadFull(f, buf); err != nil {
				return q
			}
			parseVorbisComments(buf, tags)

		default:
			if _, err := f.Seek(int64(blockLen), io.SeekCurrent); err != nil {
				return q
			}
		}

		if isLast {
			return q
		}
	}
	return q
}

// ==========================================
// OGG VORBIS & OGG OPUS PARSER
// ==========================================

func parseOgg(f *os.File, fileSize int64, tags map[string]string) (string, AudioQuality) {
	var q AudioQuality
	if _, err := f.Seek(0, io.SeekStart); err != nil {
		return "", q
	}

	packets := readInitialOggPackets(f, 2, maxMetaBlockBytes)
	if len(packets) == 0 {
		return "", q
	}

	var (
		mimeType   string
		sampleRate uint64
		preSkip    uint64
		isOpus     bool
	)

	pkt0 := packets[0]
	switch {
	case len(pkt0) >= 16 && string(pkt0[:7]) == "\x01vorbis":
		mimeType = "audio/ogg"
		q.Codec = "VORBIS"
		sampleRate = uint64(binary.LittleEndian.Uint32(pkt0[12:16]))
		if pkt0[11] > 0 {
			q.Channels = uint32(pkt0[11])
		}
		if len(pkt0) >= 28 {
			if nom := binary.LittleEndian.Uint32(pkt0[20:24]); nom > 0 {
				q.BitrateKbps = nom / 1000
			}
		}

	case len(pkt0) >= 12 && string(pkt0[:8]) == "OpusHead":
		mimeType = "audio/opus"
		q.Codec = "OPUS"
		isOpus = true
		sampleRate = 48000 // RFC 7845: Opus granule position always runs at 48 kHz
		if pkt0[9] > 0 {
			q.Channels = uint32(pkt0[9])
		}
		preSkip = uint64(binary.LittleEndian.Uint16(pkt0[10:12]))

	default:
		return "", q
	}
	if sampleRate > 0 {
		q.SampleRateHz = uint32(sampleRate)
	}

	if len(packets) >= 2 {
		pkt1 := packets[1]
		switch {
		case !isOpus && len(pkt1) > 7 && string(pkt1[:7]) == "\x03vorbis":
			parseVorbisComments(pkt1[7:], tags)
		case isOpus && len(pkt1) > 8 && string(pkt1[:8]) == "OpusTags":
			parseVorbisComments(pkt1[8:], tags)
		}
	}

	if sampleRate > 0 {
		if granule, ok := findLastOggGranule(f, fileSize); ok && granule > 0 {
			samples := uint64(granule)
			if isOpus {
				if samples > preSkip {
					samples -= preSkip
				} else {
					samples = 0
				}
			}
			if samples > 0 {
				durMs := (samples * 1000) / sampleRate
				if durMs > 0 {
					tags["duration_ms"] = strconv.FormatUint(durMs, 10)
					if q.BitrateKbps == 0 && fileSize > 0 {
						q.BitrateKbps = uint32((uint64(fileSize) * 8) / durMs)
					}
				}
			}
		}
	}

	return mimeType, q
}

func readInitialOggPackets(r io.Reader, maxPackets int, maxBytes int) [][]byte {
	var (
		packets    [][]byte
		current    bytes.Buffer
		totalBytes int
		hdr        [27]byte
	)

	for page := 0; page < 64 && len(packets) < maxPackets; page++ {
		if _, err := io.ReadFull(r, hdr[:]); err != nil {
			break
		}
		if string(hdr[:4]) != "OggS" || hdr[4] != 0 {
			break
		}
		numSegments := int(hdr[26])
		segTable := make([]byte, numSegments)
		if _, err := io.ReadFull(r, segTable); err != nil {
			break
		}

		pageBodyLen := 0
		for _, s := range segTable {
			pageBodyLen += int(s)
		}
		if totalBytes+pageBodyLen > maxBytes {
			break
		}

		body := make([]byte, pageBodyLen)
		if _, err := io.ReadFull(r, body); err != nil {
			break
		}
		totalBytes += pageBodyLen

		offset := 0
		for _, segLen := range segTable {
			n := int(segLen)
			current.Write(body[offset : offset+n])
			offset += n
			if n < 255 {
				pkt := append([]byte(nil), current.Bytes()...)
				packets = append(packets, pkt)
				current.Reset()
				if len(packets) >= maxPackets {
					return packets
				}
			}
		}
	}
	return packets
}

func findLastOggGranule(f *os.File, fileSize int64) (int64, bool) {
	if fileSize < 27 {
		return 0, false
	}
	start := fileSize - oggTailScanBytes
	if start < 0 {
		start = 0
	}
	if _, err := f.Seek(start, io.SeekStart); err != nil {
		return 0, false
	}
	buf, err := io.ReadAll(io.LimitReader(f, oggTailScanBytes))
	if err != nil || len(buf) < 27 {
		return 0, false
	}

	for i := len(buf) - 27; i >= 0; i-- {
		if buf[i] == 'O' && buf[i+1] == 'g' && buf[i+2] == 'g' && buf[i+3] == 'S' && buf[i+4] == 0 {
			granule := int64(binary.LittleEndian.Uint64(buf[i+6 : i+14]))
			if granule > 0 {
				return granule, true
			}
		}
	}
	return 0, false
}

// parseVorbisComments decodes a standard Vorbis Comment block (used by FLAC, Ogg/Vorbis, and Ogg/Opus).
func parseVorbisComments(data []byte, tags map[string]string) {
	if len(data) < 8 {
		return
	}
	vendorLen := binary.LittleEndian.Uint32(data[0:4])
	pos := uint64(4) + uint64(vendorLen)
	if pos+4 > uint64(len(data)) {
		return
	}
	commentCount := binary.LittleEndian.Uint32(data[pos : pos+4])
	pos += 4

	const maxComments = 512
	for i := uint32(0); i < commentCount && i < maxComments; i++ {
		if pos+4 > uint64(len(data)) {
			return
		}
		entryLen := binary.LittleEndian.Uint32(data[pos : pos+4])
		pos += 4
		if pos+uint64(entryLen) > uint64(len(data)) {
			return
		}
		entry := string(data[pos : pos+uint64(entryLen)])
		pos += uint64(entryLen)

		eq := strings.IndexByte(entry, '=')
		if eq <= 0 {
			continue
		}
		key := strings.ToUpper(strings.TrimSpace(entry[:eq]))
		val := cleanTagValue(entry[eq+1:])
		if val == "" {
			continue
		}
		switch key {
		case "ARTIST":
			setTagIfEmpty(tags, "artist", val)
		case "ALBUM":
			setTagIfEmpty(tags, "album", val)
		case "TITLE":
			setTagIfEmpty(tags, "title", val)
		case "GENRE":
			setTagIfEmpty(tags, "genre", val)
		case "TRACKNUMBER", "TRACK":
			setTagIfEmpty(tags, "track", val)
		}
	}
}

// ==========================================
// MP3 PARSER (ID3v2.2 / v2.3 / v2.4 + ID3v1 + MPEG duration)
// ==========================================

func parseMP3(f *os.File, fileSize int64, tags map[string]string) AudioQuality {
	var q AudioQuality
	audioStart := int64(0)
	if _, err := f.Seek(0, io.SeekStart); err == nil {
		var hdr [10]byte
		if _, err := io.ReadFull(f, hdr[:]); err == nil && string(hdr[:3]) == "ID3" {
			major := hdr[3]
			flags := hdr[5]
			if tagSize, ok := decodeSynchsafe32(hdr[6:10]); ok {
				audioStart = 10 + int64(tagSize)
				if tagSize > 0 && tagSize <= maxMetaBlockBytes {
					buf := make([]byte, tagSize)
					if _, rerr := io.ReadFull(f, buf); rerr == nil {
						parseID3v2Frames(major, flags, buf, tags)
					}
				}
			}
		}
	}

	audioEnd := fileSize
	if fileSize >= 128 {
		if _, err := f.Seek(fileSize-128, io.SeekStart); err == nil {
			var v1 [128]byte
			if _, rerr := io.ReadFull(f, v1[:]); rerr == nil && string(v1[:3]) == "TAG" {
				audioEnd = fileSize - 128
				parseID3v1(v1[:], tags)
			}
		}
	}

	if audioEnd > audioStart {
		durMs, sr, br, ch := probeMP3Audio(f, audioStart, audioEnd-audioStart)
		if sr > 0 && br > 0 {
			q.Codec = "MP3"
			q.SampleRateHz = sr
			q.BitrateKbps = br
			q.Channels = ch
		}
		if _, hasDur := tags["duration_ms"]; !hasDur && durMs > 0 {
			tags["duration_ms"] = strconv.FormatUint(durMs, 10)
		}
	}
	return q
}

func parseWAV(f *os.File, _ int64, tags map[string]string) AudioQuality {
	var q AudioQuality
	if _, err := f.Seek(12, io.SeekStart); err != nil {
		return q
	}
	var hdr [8]byte
	var byteRate, dataSize uint32
	for i := 0; i < 32; i++ {
		if _, err := io.ReadFull(f, hdr[:]); err != nil {
			break
		}
		chunkID := string(hdr[:4])
		chunkLen := int64(binary.LittleEndian.Uint32(hdr[4:8]))
		if chunkLen < 0 || chunkLen > maxMetaBlockBytes {
			break
		}
		if chunkID == "fmt " && chunkLen >= 16 {
			buf := make([]byte, min(chunkLen, 64))
			if _, err := io.ReadFull(f, buf); err != nil {
				break
			}
			if chunkLen > int64(len(buf)) {
				if _, err := f.Seek(chunkLen-int64(len(buf)), io.SeekCurrent); err != nil {
					break
				}
			}
			ch := binary.LittleEndian.Uint16(buf[2:4])
			sr := binary.LittleEndian.Uint32(buf[4:8])
			byteRate = binary.LittleEndian.Uint32(buf[8:12])
			bits := binary.LittleEndian.Uint16(buf[14:16])
			if sr > 0 {
				q.Codec = "PCM"
				q.SampleRateHz = sr
			}
			if ch > 0 {
				q.Channels = uint32(ch)
			}
			if bits > 0 {
				q.BitDepth = uint32(bits)
			}
			if byteRate > 0 {
				q.BitrateKbps = (byteRate * 8) / 1000
			}
		} else {
			if chunkID == "data" && chunkLen > 0 {
				dataSize = uint32(chunkLen)
			}
			skip := chunkLen
			if skip%2 != 0 {
				skip++
			}
			if _, err := f.Seek(skip, io.SeekCurrent); err != nil {
				break
			}
		}
	}
	if byteRate > 0 && dataSize > 0 {
		durMs := (uint64(dataSize) * 1000) / uint64(byteRate)
		if durMs > 0 {
			setTagIfEmpty(tags, "duration_ms", strconv.FormatUint(durMs, 10))
		}
	}
	return q
}

func parseMP4Audio(f *os.File, fileSize int64, tags map[string]string) AudioQuality {
	q := AudioQuality{}
	if _, err := f.Seek(0, io.SeekStart); err != nil {
		return q
	}
	limit := min(fileSize, int64(512*1024))
	buf := make([]byte, limit)
	n, err := io.ReadFull(f, buf)
	if err != nil && err != io.EOF && err != io.ErrUnexpectedEOF {
		return q
	}
	buf = buf[:n]
	// Scan stsd AudioSampleEntry ("mp4a" or "alac") inside bounded header buffer.
	if idx := bytes.Index(buf, []byte("alac")); idx >= 4 && idx+36 <= len(buf) {
		q.Codec = "ALAC"
		// Check AudioSampleEntry layout before alac magic config box when preceded by stsd.
		entryStart := idx - 4
		if entryStart+36 <= len(buf) {
			ch := binary.BigEndian.Uint16(buf[entryStart+24 : entryStart+26])
			bits := binary.BigEndian.Uint16(buf[entryStart+26 : entryStart+28])
			sr := binary.BigEndian.Uint32(buf[entryStart+32:entryStart+36]) >> 16
			if sr > 0 {
				q.SampleRateHz = uint32(sr)
			}
			if ch > 0 {
				q.Channels = uint32(ch)
			}
			if bits > 0 {
				q.BitDepth = uint32(bits)
			}
		}
	} else if idx := bytes.Index(buf, []byte("mp4a")); idx >= 4 {
		q.Codec = "AAC"
		entryStart := idx - 4
		if entryStart+36 <= len(buf) {
			ch := binary.BigEndian.Uint16(buf[entryStart+24 : entryStart+26])
			sr := binary.BigEndian.Uint32(buf[entryStart+32:entryStart+36]) >> 16
			if sr > 0 {
				q.SampleRateHz = uint32(sr)
			}
			if ch > 0 {
				q.Channels = uint32(ch)
			}
		}
	}
	if _, hasDur := tags["duration_ms"]; !hasDur && q.SampleRateHz > 0 && q.Channels > 0 && q.BitDepth > 0 && fileSize > 0 {
		bps := uint64(q.SampleRateHz) * uint64(q.Channels) * uint64(q.BitDepth)
		if bps > 0 {
			_ = bps
		}
	}
	return q
}

func decodeSynchsafe32(b []byte) (uint32, bool) {
	if len(b) < 4 {
		return 0, false
	}
	if (b[0]|b[1]|b[2]|b[3])&0x80 != 0 {
		return 0, false
	}
	return (uint32(b[0]) << 21) | (uint32(b[1]) << 14) | (uint32(b[2]) << 7) | uint32(b[3]), true
}

func parseID3v2Frames(major byte, flags byte, data []byte, tags map[string]string) {
	pos := 0
	// Skip optional extended header in ID3v2.3 / ID3v2.4.
	if (flags&0x40) != 0 && (major == 3 || major == 4) && len(data) >= 4 {
		if major == 4 {
			if extSize, ok := decodeSynchsafe32(data[0:4]); ok && int(extSize) <= len(data) {
				pos = int(extSize)
			}
		} else {
			extSize := int(binary.BigEndian.Uint32(data[0:4]))
			if 4+extSize <= len(data) {
				pos = 4 + extSize
			}
		}
	}

	for pos < len(data) {
		if data[pos] == 0 {
			break // padding reached
		}
		var (
			frameID   string
			frameSize int
			headerLen int
		)
		switch major {
		case 2:
			if pos+6 > len(data) {
				return
			}
			frameID = string(data[pos : pos+3])
			frameSize = int(data[pos+3])<<16 | int(data[pos+4])<<8 | int(data[pos+5])
			headerLen = 6
		case 3:
			if pos+10 > len(data) {
				return
			}
			frameID = string(data[pos : pos+4])
			frameSize = int(binary.BigEndian.Uint32(data[pos+4 : pos+8]))
			headerLen = 10
		case 4:
			if pos+10 > len(data) {
				return
			}
			frameID = string(data[pos : pos+4])
			sz, ok := decodeSynchsafe32(data[pos+4 : pos+8])
			if !ok {
				return
			}
			frameSize = int(sz)
			headerLen = 10
		default:
			return
		}

		if frameSize <= 0 || pos+headerLen+frameSize > len(data) {
			return
		}
		payload := data[pos+headerLen : pos+headerLen+frameSize]
		pos += headerLen + frameSize

		switch frameID {
		case "TPE1", "TP1":
			if v := decodeID3Text(payload); v != "" {
				setTagIfEmpty(tags, "artist", v)
			}
		case "TALB", "TAL":
			if v := decodeID3Text(payload); v != "" {
				setTagIfEmpty(tags, "album", v)
			}
		case "TIT2", "TT2":
			if v := decodeID3Text(payload); v != "" {
				setTagIfEmpty(tags, "title", v)
			}
		case "TCON", "TCO":
			if v := normalizeID3Genre(decodeID3Text(payload)); v != "" {
				setTagIfEmpty(tags, "genre", v)
			}
		case "TRCK", "TRK":
			if v := decodeID3Text(payload); v != "" {
				setTagIfEmpty(tags, "track", v)
			}
		case "TLEN", "TLE":
			if v := decodeID3Text(payload); v != "" {
				if ms, err := strconv.ParseUint(v, 10, 64); err == nil && ms > 0 {
					setTagIfEmpty(tags, "duration_ms", strconv.FormatUint(ms, 10))
				}
			}
		}
	}
}

func decodeID3Text(payload []byte) string {
	if len(payload) < 2 {
		return ""
	}
	encoding := payload[0]
	raw := payload[1:]

	var decoded string
	switch encoding {
	case 0: // ISO-8859-1
		decoded = decodeLatin1(raw)
	case 1: // UTF-16 with BOM
		decoded = decodeUTF16WithBOM(raw)
	case 2: // UTF-16BE without BOM
		decoded = decodeUTF16(raw, binary.BigEndian)
	case 3: // UTF-8
		if utf8.Valid(raw) {
			decoded = string(raw)
		} else {
			decoded = decodeLatin1(raw)
		}
	default:
		return ""
	}
	return cleanTagValue(decoded)
}

func decodeLatin1(b []byte) string {
	b = bytes.TrimRight(b, "\x00")
	runes := make([]rune, 0, len(b))
	for _, c := range b {
		if c == 0 {
			break
		}
		runes = append(runes, rune(c))
	}
	return string(runes)
}

func decodeUTF16WithBOM(b []byte) string {
	if len(b) < 2 {
		return ""
	}
	var order binary.ByteOrder = binary.BigEndian
	switch {
	case b[0] == 0xFF && b[1] == 0xFE:
		order = binary.LittleEndian
		b = b[2:]
	case b[0] == 0xFE && b[1] == 0xFF:
		order = binary.BigEndian
		b = b[2:]
	}
	return decodeUTF16(b, order)
}

func decodeUTF16(b []byte, order binary.ByteOrder) string {
	n := len(b) / 2
	u16 := make([]uint16, 0, n)
	for i := 0; i < n; i++ {
		v := order.Uint16(b[i*2 : i*2+2])
		if v == 0 {
			break
		}
		u16 = append(u16, v)
	}
	return string(utf16.Decode(u16))
}

func parseID3v1(v1 []byte, tags map[string]string) {
	if len(v1) < 128 {
		return
	}
	if v := cleanTagValue(decodeLatin1(v1[3:33])); v != "" {
		setTagIfEmpty(tags, "title", v)
	}
	if v := cleanTagValue(decodeLatin1(v1[33:63])); v != "" {
		setTagIfEmpty(tags, "artist", v)
	}
	if v := cleanTagValue(decodeLatin1(v1[63:93])); v != "" {
		setTagIfEmpty(tags, "album", v)
	}
	if v1[125] == 0 && v1[126] != 0 {
		setTagIfEmpty(tags, "track", strconv.Itoa(int(v1[126])))
	}
	if int(v1[127]) < len(id3v1Genres) {
		setTagIfEmpty(tags, "genre", id3v1Genres[v1[127]])
	}
}

func normalizeID3Genre(raw string) string {
	s := strings.TrimSpace(raw)
	if s == "" {
		return ""
	}
	// Resolve numeric ID3v1 references such as "(8)" or "8" -> "Jazz".
	numStr := s
	if strings.HasPrefix(s, "(") {
		if closeIdx := strings.IndexByte(s, ')'); closeIdx > 1 {
			candidate := s[1:closeIdx]
			rest := strings.TrimSpace(s[closeIdx+1:])
			if rest != "" {
				return rest
			}
			numStr = candidate
		}
	}
	if idx, err := strconv.Atoi(numStr); err == nil && idx >= 0 && idx < len(id3v1Genres) {
		return id3v1Genres[idx]
	}
	return s
}

func estimateMP3DurationMs(f *os.File, audioStart, audioBytes int64) uint64 {
	durMs, _, _, _ := probeMP3Audio(f, audioStart, audioBytes)
	return durMs
}

func probeMP3Audio(f *os.File, audioStart, audioBytes int64) (durMs uint64, sampleRateHz, bitrateKbps, channels uint32) {
	if audioBytes <= 4 {
		return 0, 0, 0, 0
	}
	if _, err := f.Seek(audioStart, io.SeekStart); err != nil {
		return 0, 0, 0, 0
	}
	buf := make([]byte, min(audioBytes, mp3SyncScanBytes))
	n, err := io.ReadFull(f, buf)
	if err != nil && err != io.EOF && err != io.ErrUnexpectedEOF {
		return 0, 0, 0, 0
	}
	buf = buf[:n]

	for i := 0; i+4 <= len(buf); i++ {
		if buf[i] != 0xFF || (buf[i+1]&0xE0) != 0xE0 {
			continue
		}
		versionBits := (buf[i+1] >> 3) & 0x03
		layerBits := (buf[i+1] >> 1) & 0x03
		bitrateIdx := (buf[i+2] >> 4) & 0x0F
		sampleIdx := (buf[i+2] >> 2) & 0x03
		channelMode := (buf[i+3] >> 6) & 0x03

		// Support MPEG-1 (3) and MPEG-2 (2) Layer III (1).
		if layerBits != 1 || (versionBits != 3 && versionBits != 2) {
			continue
		}
		if bitrateIdx == 0 || bitrateIdx == 15 || sampleIdx == 3 {
			continue
		}

		var frameBitrate uint64
		var sampleRate uint64
		var samplesPerFrame uint64
		var sideInfoLen int
		if versionBits == 3 { // MPEG-1 Layer III
			frameBitrate = mpeg1L3Bitrates[bitrateIdx]
			sampleRate = mpeg1SampleRates[sampleIdx]
			samplesPerFrame = 1152
			if channelMode == 3 {
				sideInfoLen = 17
			} else {
				sideInfoLen = 32
			}
		} else { // MPEG-2 Layer III
			frameBitrate = mpeg2L3Bitrates[bitrateIdx]
			sampleRate = mpeg2SampleRates[sampleIdx]
			samplesPerFrame = 576
			if channelMode == 3 {
				sideInfoLen = 9
			} else {
				sideInfoLen = 17
			}
		}
		if frameBitrate == 0 || sampleRate == 0 {
			continue
		}

		var ch uint32 = 2
		if channelMode == 3 {
			ch = 1
		}

		// Check Xing / Info VBR header for exact frame count.
		xingOff := i + 4 + sideInfoLen
		if xingOff+12 <= len(buf) {
			tag := string(buf[xingOff : xingOff+4])
			if tag == "Xing" || tag == "Info" {
				xFlags := binary.BigEndian.Uint32(buf[xingOff+4 : xingOff+8])
				if (xFlags & 0x01) != 0 {
					frames := uint64(binary.BigEndian.Uint32(buf[xingOff+8 : xingOff+12]))
					if frames > 0 {
						ms := (frames * samplesPerFrame * 1000) / sampleRate
						avgKbps := uint32(frameBitrate)
						if ms > 0 {
							avgKbps = uint32((uint64(audioBytes) * 8) / ms)
						}
						return ms, uint32(sampleRate), avgKbps, ch
					}
				}
			}
		}

		// CBR fallback: duration_ms = (audioBytes * 8) / frameBitrate
		return (uint64(audioBytes) * 8) / frameBitrate, uint32(sampleRate), uint32(frameBitrate), ch
	}
	return 0, 0, 0, 0
}

var mpeg1L3Bitrates = [16]uint64{0, 32, 40, 48, 56, 64, 80, 96, 112, 128, 160, 192, 224, 256, 320, 0}
var mpeg2L3Bitrates = [16]uint64{0, 8, 16, 24, 32, 40, 48, 56, 64, 80, 96, 112, 128, 144, 160, 0}
var mpeg1SampleRates = [4]uint64{44100, 48000, 32000, 0}
var mpeg2SampleRates = [4]uint64{22050, 24000, 16000, 0}

var id3v1Genres = []string{
	"Blues", "Classic Rock", "Country", "Dance", "Disco", "Funk", "Grunge", "Hip-Hop",
	"Jazz", "Metal", "New Age", "Oldies", "Other", "Pop", "R&B", "Rap",
	"Reggae", "Rock", "Techno", "Industrial", "Alternative", "Ska", "Death Metal", "Pranks",
	"Soundtrack", "Euro-Techno", "Ambient", "Trip-Hop", "Vocal", "Jazz+Funk", "Fusion", "Trance",
	"Classical", "Instrumental", "Acid", "House", "Game", "Sound Clip", "Gospel", "Noise",
	"AlternRock", "Bass", "Soul", "Punk", "Space", "Meditative", "Instrumental Pop", "Instrumental Rock",
	"Ethnic", "Gothic", "Darkwave", "Techno-Industrial", "Electronic", "Pop-Folk", "Eurodance", "Dream",
	"Southern Rock", "Comedy", "Cult", "Gangsta", "Top 40", "Christian Rap", "Pop/Funk", "Jungle",
	"Native American", "Cabaret", "New Wave", "Psychadelic", "Rave", "Showtunes", "Trailer", "Lo-Fi",
	"Tribal", "Acid Punk", "Acid Jazz", "Polka", "Retro", "Musical", "Rock & Roll", "Hard Rock",
}

func cleanTagValue(s string) string {
	s = strings.ReplaceAll(s, "\x00", "")
	return strings.TrimSpace(s)
}

func setTagIfEmpty(tags map[string]string, key, val string) {
	if val == "" {
		return
	}
	if _, exists := tags[key]; !exists {
		tags[key] = val
	}
}
