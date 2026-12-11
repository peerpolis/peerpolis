package indexer

import (
	"bytes"
	"encoding/binary"
	"errors"
	"io"
	"os"
)

// maxEmbeddedArtBytes is the hard ceiling for one embedded picture. Callers may
// pass a smaller cap (the media server's ArtMaxBytes); this constant only stops a
// hostile file from making the reader allocate without bound.
const maxEmbeddedArtBytes = 8 << 20

// DetectImageMime validates an image by magic bytes. It returns "" and false for
// anything that is not a real JPEG, PNG or WebP: a renamed file therefore never
// becomes an arbitrary byte read.
func DetectImageMime(magic []byte) (string, bool) {
	switch {
	case len(magic) >= 3 && magic[0] == 0xFF && magic[1] == 0xD8 && magic[2] == 0xFF:
		return "image/jpeg", true
	case len(magic) >= 8 && bytes.Equal(magic[:8], []byte{0x89, 'P', 'N', 'G', 0x0D, 0x0A, 0x1A, 0x0A}):
		return "image/png", true
	case len(magic) >= 12 && bytes.Equal(magic[:4], []byte("RIFF")) && bytes.Equal(magic[8:12], []byte("WEBP")):
		return "image/webp", true
	}
	return "", false
}

// ExtractAlbumArt returns the first embedded picture of a media file (preferring a
// front cover), capped at maxBytes and validated by magic bytes.
//
// Supported containers: FLAC (PICTURE metadata block), ID3v2.3/2.4 (APIC frame) and
// MP4/M4A (covr atom). Ogg/Opus METADATA_BLOCK_PICTURE is deliberately unsupported
// in this milestone and yields ok=false so callers fall back to directory artwork or
// the deterministic placeholder.
func ExtractAlbumArt(absPath string, maxBytes int64) (data []byte, mime string, ok bool) {
	if maxBytes <= 0 || maxBytes > maxEmbeddedArtBytes {
		maxBytes = maxEmbeddedArtBytes
	}
	f, err := os.Open(absPath)
	if err != nil {
		return nil, "", false
	}
	defer func() { _ = f.Close() }()
	var magic [12]byte
	n, rerr := io.ReadFull(f, magic[:])
	if rerr != nil && n < 4 {
		return nil, "", false
	}
	switch {
	case n >= 4 && string(magic[:4]) == "fLaC":
		return flacAlbumArt(f, maxBytes)
	case n >= 3 && string(magic[:3]) == "ID3":
		return id3AlbumArt(f, maxBytes)
	case n >= 8 && string(magic[4:8]) == "ftyp":
		return mp4AlbumArt(f, maxBytes)
	}
	return nil, "", false
}

// flacAlbumArt walks the FLAC metadata blocks and returns the preferred PICTURE.
// A front-cover picture (type 3) wins over the first other picture.
func flacAlbumArt(f *os.File, maxBytes int64) ([]byte, string, bool) {
	if _, err := f.Seek(4, io.SeekStart); err != nil {
		return nil, "", false
	}
	var first []byte
	var firstMime string
	var hdr [4]byte
	for i := 0; i < 128; i++ {
		if _, err := io.ReadFull(f, hdr[:]); err != nil {
			break
		}
		isLast := hdr[0]&0x80 != 0
		blockType := hdr[0] & 0x7F
		blockLen := int64(hdr[1])<<16 | int64(hdr[2])<<8 | int64(hdr[3])
		if blockLen < 0 || blockLen > maxMetaBlockBytes {
			return first, firstMime, len(first) > 0
		}
		if blockType != 6 {
			if _, err := f.Seek(blockLen, io.SeekCurrent); err != nil {
				break
			}
			if isLast {
				break
			}
			continue
		}
		if blockLen > maxBytes+4096 {
			// Too large to be an acceptable cover; skip without allocating.
			if _, err := f.Seek(blockLen, io.SeekCurrent); err != nil {
				break
			}
			if isLast {
				break
			}
			continue
		}
		buf := make([]byte, blockLen)
		if _, err := io.ReadFull(f, buf); err != nil {
			break
		}
		pic, pmime, ptype, ok := parseFLACPicture(buf, maxBytes)
		if ok {
			if ptype == 3 {
				return pic, pmime, true
			}
			if len(first) == 0 {
				first, firstMime = pic, pmime
			}
		}
		if isLast {
			break
		}
	}
	return first, firstMime, len(first) > 0
}

// parseFLACPicture decodes one FLAC PICTURE block (type + MIME + description +
// dimensions + data).
func parseFLACPicture(buf []byte, maxBytes int64) ([]byte, string, uint32, bool) {
	if len(buf) < 32 {
		return nil, "", 0, false
	}
	pos := 0
	readU32 := func() (uint32, bool) {
		if pos+4 > len(buf) {
			return 0, false
		}
		v := binary.BigEndian.Uint32(buf[pos : pos+4])
		pos += 4
		return v, true
	}
	picType, ok := readU32()
	if !ok {
		return nil, "", 0, false
	}
	mimeLen, ok := readU32()
	if !ok || int64(mimeLen) > int64(len(buf)-pos) {
		return nil, "", 0, false
	}
	pos += int(mimeLen)
	descLen, ok := readU32()
	if !ok || int64(descLen) > int64(len(buf)-pos) {
		return nil, "", 0, false
	}
	pos += int(descLen)
	// width, height, depth, colors
	if pos+16 > len(buf) {
		return nil, "", 0, false
	}
	pos += 16
	dataLen, ok := readU32()
	if !ok || int64(dataLen) > int64(len(buf)-pos) || int64(dataLen) > maxBytes {
		return nil, "", 0, false
	}
	data := append([]byte(nil), buf[pos:pos+int(dataLen)]...)
	mimeType, valid := DetectImageMime(data)
	if !valid {
		return nil, "", 0, false
	}
	return data, mimeType, picType, true
}

// id3AlbumArt reads the first APIC frame of an ID3v2.3/2.4 tag, preferring picture
// type 3 (front cover).
func id3AlbumArt(f *os.File, maxBytes int64) ([]byte, string, bool) {
	if _, err := f.Seek(0, io.SeekStart); err != nil {
		return nil, "", false
	}
	var header [10]byte
	if _, err := io.ReadFull(f, header[:]); err != nil {
		return nil, "", false
	}
	major := header[3]
	if major != 3 && major != 4 {
		return nil, "", false
	}
	tagSize := int64(header[6])<<21 | int64(header[7])<<14 | int64(header[8])<<7 | int64(header[9])
	if tagSize <= 0 || tagSize > maxMetaBlockBytes {
		return nil, "", false
	}
	tag := make([]byte, tagSize)
	if _, err := io.ReadFull(f, tag); err != nil {
		return nil, "", false
	}
	pos := 0
	// Extended header, when present.
	if header[5]&0x40 != 0 {
		if len(tag) < 4 {
			return nil, "", false
		}
		extSize := int64(binary.BigEndian.Uint32(tag[:4]))
		if major == 4 {
			pos = int(extSize) // includes the size field
		} else {
			pos = int(extSize) + 4
		}
		if pos < 0 || pos >= len(tag) {
			return nil, "", false
		}
	}
	var first []byte
	var firstMime string
	for pos+10 <= len(tag) {
		id := string(tag[pos : pos+4])
		if id == "\x00\x00\x00\x00" {
			break
		}
		var frameSize int64
		if major == 4 {
			frameSize = int64(tag[pos+4])<<21 | int64(tag[pos+5])<<14 | int64(tag[pos+6])<<7 | int64(tag[pos+7])
		} else {
			frameSize = int64(binary.BigEndian.Uint32(tag[pos+4 : pos+8]))
		}
		pos += 10
		if frameSize <= 0 || frameSize > int64(len(tag)-pos) {
			break
		}
		if id == "APIC" && frameSize <= maxBytes+1024 {
			data, picType, ok := parseAPIC(tag[pos:pos+int(frameSize)], maxBytes)
			if ok {
				mime, valid := DetectImageMime(data)
				if valid {
					if picType == 3 {
						return data, mime, true
					}
					if len(first) == 0 {
						first, firstMime = data, mime
					}
				}
			}
		}
		pos += int(frameSize)
	}
	return first, firstMime, len(first) > 0
}

// parseAPIC decodes an APIC frame body: encoding, MIME, type, description, data.
func parseAPIC(buf []byte, maxBytes int64) ([]byte, byte, bool) {
	if len(buf) < 4 {
		return nil, 0, false
	}
	encoding := buf[0]
	pos := 1
	// MIME is always ISO-8859-1, NUL-terminated.
	end := bytes.IndexByte(buf[pos:], 0)
	if end < 0 {
		return nil, 0, false
	}
	pos += end + 1
	if pos >= len(buf) {
		return nil, 0, false
	}
	picType := buf[pos]
	pos++
	// Description terminator depends on the text encoding.
	if encoding == 1 || encoding == 2 {
		descEnd := -1
		for i := pos; i+1 < len(buf); i += 2 {
			if buf[i] == 0 && buf[i+1] == 0 {
				descEnd = i
				break
			}
		}
		if descEnd < 0 {
			return nil, 0, false
		}
		pos = descEnd + 2
	} else {
		descEnd := bytes.IndexByte(buf[pos:], 0)
		if descEnd < 0 {
			return nil, 0, false
		}
		pos += descEnd + 1
	}
	if pos >= len(buf) {
		return nil, 0, false
	}
	data := buf[pos:]
	if int64(len(data)) > maxBytes {
		return nil, 0, false
	}
	return append([]byte(nil), data...), picType, true
}

// mp4AlbumArt walks the MP4 atom tree looking for moov/udta/meta/ilst/covr.
func mp4AlbumArt(f *os.File, maxBytes int64) ([]byte, string, bool) {
	info, err := f.Stat()
	if err != nil {
		return nil, "", false
	}
	size := info.Size()
	var walk func(offset, end int64, depth int) ([]byte, string, bool)
	walk = func(offset, end int64, depth int) ([]byte, string, bool) {
		if depth > 6 || offset < 0 || end > size || offset >= end {
			return nil, "", false
		}
		pos := offset
		for pos+8 <= end {
			var hdr [8]byte
			if _, err := f.ReadAt(hdr[:], pos); err != nil {
				return nil, "", false
			}
			atomSize := int64(binary.BigEndian.Uint32(hdr[:4]))
			atomType := string(hdr[4:8])
			headerSize := int64(8)
			if atomSize == 1 {
				var ext [8]byte
				if _, err := f.ReadAt(ext[:], pos+8); err != nil {
					return nil, "", false
				}
				atomSize = int64(binary.BigEndian.Uint64(ext[:]))
				headerSize = 16
			} else if atomSize == 0 {
				atomSize = end - pos
			}
			if atomSize < headerSize || pos+atomSize > end {
				return nil, "", false
			}
			body := pos + headerSize
			bodyEnd := pos + atomSize
			switch atomType {
			case "moov", "udta", "ilst":
				if data, mime, ok := walk(body, bodyEnd, depth+1); ok {
					return data, mime, true
				}
			case "meta":
				// ISO meta carries a 4-byte version/flags prefix.
				if data, mime, ok := walk(body+4, bodyEnd, depth+1); ok {
					return data, mime, true
				}
			case "covr":
				if data, mime, ok := parseCovr(f, body, bodyEnd, maxBytes); ok {
					return data, mime, true
				}
			}
			pos += atomSize
		}
		return nil, "", false
	}
	return walk(0, size, 0)
}

// parseCovr decodes the data atoms inside an MP4 covr container.
func parseCovr(f *os.File, offset, end int64, maxBytes int64) ([]byte, string, bool) {
	pos := offset
	for pos+8 <= end {
		var hdr [8]byte
		if _, err := f.ReadAt(hdr[:], pos); err != nil {
			return nil, "", false
		}
		atomSize := int64(binary.BigEndian.Uint32(hdr[:4]))
		if atomSize == 0 {
			atomSize = end - pos
		}
		if atomSize < 16 || pos+atomSize > end {
			return nil, "", false
		}
		if string(hdr[4:8]) == "data" {
			var meta [8]byte
			if _, err := f.ReadAt(meta[:], pos+8); err != nil {
				return nil, "", false
			}
			dataLen := atomSize - 16
			if dataLen > 0 && dataLen <= maxBytes {
				data := make([]byte, dataLen)
				if _, err := f.ReadAt(data, pos+16); err != nil {
					return nil, "", false
				}
				if mime, ok := DetectImageMime(data); ok {
					return data, mime, true
				}
			}
		}
		pos += atomSize
	}
	return nil, "", false
}

// errNoEmbeddedArt is returned by helpers that only need a boolean answer.
var errNoEmbeddedArt = errors.New("indexer: no embedded artwork")
