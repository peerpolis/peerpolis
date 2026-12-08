package indexer

import (
	"bytes"
	"context"
	"encoding/binary"
	"os"
	"path/filepath"
	"testing"
	"time"
	"unicode/utf16"

	ppcrypto "github.com/peerpolis/peerpolis/internal/crypto"
	pbv1 "github.com/peerpolis/peerpolis/pkg/protocol/v1"
)

func buildTestFLAC(sampleRate uint32, totalSamples uint64, comments map[string]string) []byte {
	var buf bytes.Buffer
	buf.WriteString("fLaC")

	// Block 0: STREAMINFO (34 bytes, isLast=false)
	var streamInfo [34]byte
	// Bytes 10..17 pack 20-bit sampleRate, 3-bit channels-1, 5-bit bps-1, 36-bit totalSamples.
	streamInfo[10] = byte(sampleRate >> 12)
	streamInfo[11] = byte(sampleRate >> 4)
	streamInfo[12] = byte((sampleRate & 0x0F) << 4)
	streamInfo[13] = byte((totalSamples >> 32) & 0x0F)
	binary.BigEndian.PutUint32(streamInfo[14:18], uint32(totalSamples&0xFFFFFFFF))

	buf.Write([]byte{0x00, 0x00, 0x00, 34})
	buf.Write(streamInfo[:])

	// Block 4: VORBIS_COMMENT (isLast=true -> 0x84)
	vc := buildVorbisCommentPayload("PeerPolisTest", comments)
	buf.Write([]byte{
		0x84,
		byte(len(vc) >> 16),
		byte(len(vc) >> 8),
		byte(len(vc)),
	})
	buf.Write(vc)
	buf.Write(bytes.Repeat([]byte{0xAA}, 256)) // audio payload bytes
	return buf.Bytes()
}

func buildVorbisCommentPayload(vendor string, comments map[string]string) []byte {
	var buf bytes.Buffer
	_ = binary.Write(&buf, binary.LittleEndian, uint32(len(vendor)))
	buf.WriteString(vendor)
	_ = binary.Write(&buf, binary.LittleEndian, uint32(len(comments)))
	for k, v := range comments {
		entry := k + "=" + v
		_ = binary.Write(&buf, binary.LittleEndian, uint32(len(entry)))
		buf.WriteString(entry)
	}
	return buf.Bytes()
}

func encodeSynchsafe32(v uint32) [4]byte {
	return [4]byte{
		byte((v >> 21) & 0x7F),
		byte((v >> 14) & 0x7F),
		byte((v >> 7) & 0x7F),
		byte(v & 0x7F),
	}
}

func buildTestMP3ID3v23(frames map[string][]byte) []byte {
	var body bytes.Buffer
	for id, payload := range frames {
		body.WriteString(id)
		_ = binary.Write(&body, binary.BigEndian, uint32(len(payload)))
		body.Write([]byte{0x00, 0x00}) // flags
		body.Write(payload)
	}
	var out bytes.Buffer
	out.WriteString("ID3")
	out.Write([]byte{3, 0, 0}) // ID3v2.3.0
	sz := encodeSynchsafe32(uint32(body.Len()))
	out.Write(sz[:])
	out.Write(body.Bytes())
	// Append synthetic MPEG-1 Layer III 128 kbps 44.1 kHz frame header + payload.
	out.Write([]byte{0xFF, 0xFB, 0x90, 0x00})
	out.Write(bytes.Repeat([]byte{0x11}, 1024))
	return out.Bytes()
}

func encodeUTF16LEWithBOM(s string) []byte {
	u16 := utf16.Encode([]rune(s))
	out := make([]byte, 0, 1+2+len(u16)*2)
	out = append(out, 0x01, 0xFF, 0xFE) // encoding=UTF-16 BOM (LE)
	for _, v := range u16 {
		out = append(out, byte(v), byte(v>>8))
	}
	return out
}

func buildOggPage(granule int64, packet []byte) []byte {
	var out bytes.Buffer
	out.WriteString("OggS")
	out.WriteByte(0) // version
	out.WriteByte(0) // header type
	_ = binary.Write(&out, binary.LittleEndian, uint64(granule))
	_ = binary.Write(&out, binary.LittleEndian, uint32(1)) // serial
	_ = binary.Write(&out, binary.LittleEndian, uint32(0)) // page seq
	_ = binary.Write(&out, binary.LittleEndian, uint32(0)) // crc (not checked)

	var segs []byte
	rem := len(packet)
	for rem >= 255 {
		segs = append(segs, 255)
		rem -= 255
	}
	segs = append(segs, byte(rem))
	out.WriteByte(byte(len(segs)))
	out.Write(segs)
	out.Write(packet)
	return out.Bytes()
}

func TestExtractMediaMetadataFLAC(t *testing.T) {
	t.Parallel()
	dir := t.TempDir()
	path := filepath.Join(dir, "01-so-what.flac")
	// 44100 Hz * 562 seconds = 24,784,200 samples -> 562000 ms
	data := buildTestFLAC(44100, 44100*562, map[string]string{
		"ARTIST":      "Miles Davis",
		"ALBUM":       "Kind of Blue",
		"TITLE":       "So What",
		"GENRE":       "Modal Jazz",
		"TRACKNUMBER": "01",
	})
	if err := os.WriteFile(path, data, 0o644); err != nil {
		t.Fatalf("write flac: %v", err)
	}

	meta := ExtractMediaMetadata(path)
	if meta.MimeType != "audio/flac" {
		t.Fatalf("MimeType = %q, want audio/flac", meta.MimeType)
	}
	want := map[string]string{
		"artist":      "Miles Davis",
		"album":       "Kind of Blue",
		"title":       "So What",
		"genre":       "Modal Jazz",
		"track":       "01",
		"duration_ms": "562000",
	}
	for k, v := range want {
		if meta.Tags[k] != v {
			t.Errorf("tag[%q] = %q, want %q", k, meta.Tags[k], v)
		}
	}
}

func TestExtractMediaMetadataMP3ID3v2AndID3v1(t *testing.T) {
	t.Parallel()
	dir := t.TempDir()

	// ID3v2.3 with UTF-16 BOM artist (diacritics), numeric genre "(8)" -> Jazz, and TLEN.
	mp3Path := filepath.Join(dir, "desafinado.mp3")
	mp3Bytes := buildTestMP3ID3v23(map[string][]byte{
		"TPE1": encodeUTF16LEWithBOM("João Gilberto"),
		"TALB": append([]byte{0x03}, []byte("Chega de Saudade")...),
		"TIT2": append([]byte{0x03}, []byte("Desafinado")...),
		"TCON": append([]byte{0x00}, []byte("(8)")...),
		"TRCK": append([]byte{0x00}, []byte("1/12")...),
		"TLEN": append([]byte{0x00}, []byte("119000")...),
	})
	if err := os.WriteFile(mp3Path, mp3Bytes, 0o644); err != nil {
		t.Fatalf("write mp3: %v", err)
	}

	meta := ExtractMediaMetadata(mp3Path)
	if meta.MimeType != "audio/mpeg" {
		t.Fatalf("MimeType = %q, want audio/mpeg", meta.MimeType)
	}
	if meta.Tags["artist"] != "João Gilberto" {
		t.Errorf("artist = %q, want João Gilberto", meta.Tags["artist"])
	}
	if meta.Tags["album"] != "Chega de Saudade" {
		t.Errorf("album = %q, want Chega de Saudade", meta.Tags["album"])
	}
	if meta.Tags["title"] != "Desafinado" {
		t.Errorf("title = %q, want Desafinado", meta.Tags["title"])
	}
	if meta.Tags["genre"] != "Jazz" {
		t.Errorf("genre = %q, want Jazz", meta.Tags["genre"])
	}
	if meta.Tags["track"] != "1/12" {
		t.Errorf("track = %q, want 1/12", meta.Tags["track"])
	}
	if meta.Tags["duration_ms"] != "119000" {
		t.Errorf("duration_ms = %q, want 119000", meta.Tags["duration_ms"])
	}

	// ID3v1.1 fallback (no ID3v2 header).
	v1Path := filepath.Join(dir, "legacy.mp3")
	var v1Buf bytes.Buffer
	v1Buf.Write([]byte{0xFF, 0xFB, 0x90, 0x00})
	v1Buf.Write(bytes.Repeat([]byte{0x22}, 1596)) // 1600 bytes @ 128kbps = 100ms
	var tail [128]byte
	copy(tail[0:3], "TAG")
	copy(tail[3:33], "Autumn Leaves")
	copy(tail[33:63], "Cannonball Adderley")
	copy(tail[63:93], "Somethin' Else")
	tail[125] = 0
	tail[126] = 1
	tail[127] = 8 // Jazz
	v1Buf.Write(tail[:])
	if err := os.WriteFile(v1Path, v1Buf.Bytes(), 0o644); err != nil {
		t.Fatalf("write id3v1 mp3: %v", err)
	}

	v1Meta := ExtractMediaMetadata(v1Path)
	if v1Meta.MimeType != "audio/mpeg" {
		t.Fatalf("v1 MimeType = %q, want audio/mpeg", v1Meta.MimeType)
	}
	if v1Meta.Tags["artist"] != "Cannonball Adderley" || v1Meta.Tags["title"] != "Autumn Leaves" || v1Meta.Tags["genre"] != "Jazz" || v1Meta.Tags["track"] != "1" {
		t.Fatalf("unexpected id3v1 tags: %+v", v1Meta.Tags)
	}
	if v1Meta.Tags["duration_ms"] != "100" {
		t.Fatalf("id3v1 CBR duration_ms = %q, want 100", v1Meta.Tags["duration_ms"])
	}
}

func TestExtractMediaMetadataOggVorbisAndOpus(t *testing.T) {
	t.Parallel()
	dir := t.TempDir()

	// Ogg/Vorbis fixture.
	vorbisPath := filepath.Join(dir, "track.ogg")
	var vorbisIdent bytes.Buffer
	vorbisIdent.WriteString("\x01vorbis")
	_ = binary.Write(&vorbisIdent, binary.LittleEndian, uint32(0))     // version
	vorbisIdent.WriteByte(2)                                           // channels
	_ = binary.Write(&vorbisIdent, binary.LittleEndian, uint32(48000)) // sample rate
	vorbisIdent.Write(make([]byte, 16))

	var vorbisComm bytes.Buffer
	vorbisComm.WriteString("\x03vorbis")
	vorbisComm.Write(buildVorbisCommentPayload("libvorbis", map[string]string{
		"ARTIST":      "Bill Evans",
		"ALBUM":       "Waltz for Debby",
		"TITLE":       "My Foolish Heart",
		"GENRE":       "Jazz",
		"TRACKNUMBER": "2",
	}))

	var vorbisFile bytes.Buffer
	vorbisFile.Write(buildOggPage(0, vorbisIdent.Bytes()))
	vorbisFile.Write(buildOggPage(0, vorbisComm.Bytes()))
	vorbisFile.Write(buildOggPage(48000*240, []byte("audio-frame"))) // 240s = 240000ms
	if err := os.WriteFile(vorbisPath, vorbisFile.Bytes(), 0o644); err != nil {
		t.Fatalf("write ogg vorbis: %v", err)
	}

	vMeta := ExtractMediaMetadata(vorbisPath)
	if vMeta.MimeType != "audio/ogg" {
		t.Fatalf("vorbis MimeType = %q, want audio/ogg", vMeta.MimeType)
	}
	if vMeta.Tags["artist"] != "Bill Evans" || vMeta.Tags["duration_ms"] != "240000" {
		t.Fatalf("unexpected vorbis tags: %+v", vMeta.Tags)
	}

	// Ogg/Opus fixture.
	opusPath := filepath.Join(dir, "live.opus")
	var opusHead bytes.Buffer
	opusHead.WriteString("OpusHead")
	opusHead.WriteByte(1)                                           // version
	opusHead.WriteByte(2)                                           // channels
	_ = binary.Write(&opusHead, binary.LittleEndian, uint16(312))   // pre-skip
	_ = binary.Write(&opusHead, binary.LittleEndian, uint32(48000)) // input sample rate
	_ = binary.Write(&opusHead, binary.LittleEndian, uint16(0))     // gain
	opusHead.WriteByte(0)                                           // mapping family

	var opusTags bytes.Buffer
	opusTags.WriteString("OpusTags")
	opusTags.Write(buildVorbisCommentPayload("libopus", map[string]string{
		"ARTIST": "John Coltrane",
		"ALBUM":  "A Love Supreme",
		"TITLE":  "Acknowledgement",
		"GENRE":  "Jazz",
		"TRACK":  "1",
	}))

	var opusFile bytes.Buffer
	opusFile.Write(buildOggPage(0, opusHead.Bytes()))
	opusFile.Write(buildOggPage(0, opusTags.Bytes()))
	opusFile.Write(buildOggPage(48000*180+312, []byte("opus-audio"))) // 180s after pre-skip = 180000ms
	if err := os.WriteFile(opusPath, opusFile.Bytes(), 0o644); err != nil {
		t.Fatalf("write opus: %v", err)
	}

	oMeta := ExtractMediaMetadata(opusPath)
	if oMeta.MimeType != "audio/opus" {
		t.Fatalf("opus MimeType = %q, want audio/opus", oMeta.MimeType)
	}
	if oMeta.Tags["artist"] != "John Coltrane" || oMeta.Tags["album"] != "A Love Supreme" || oMeta.Tags["duration_ms"] != "180000" {
		t.Fatalf("unexpected opus tags: %+v", oMeta.Tags)
	}
}

func TestExtractMediaMetadataGracefulFallback(t *testing.T) {
	t.Parallel()
	dir := t.TempDir()

	cases := []struct {
		name     string
		content  []byte
		wantMime string
	}{
		{name: "notes.txt", content: []byte("plain text document"), wantMime: "text/plain"},
		{name: "empty.flac", content: nil, wantMime: "audio/flac"},
		{name: "corrupt.flac", content: []byte("fLaC\x04\xFF\xFF\xFFtruncated"), wantMime: "audio/flac"},
		{name: "corrupt.mp3", content: []byte("ID3\x03\x00\x00\x00\x00\x00\x20short"), wantMime: "audio/mpeg"},
		{name: "corrupt.ogg", content: []byte("OggS\x00broken"), wantMime: "audio/ogg"},
		{name: "blob.bin", content: []byte{0x01, 0x02, 0x03, 0x04}, wantMime: "application/octet-stream"},
	}

	for _, tc := range cases {
		p := filepath.Join(dir, tc.name)
		if err := os.WriteFile(p, tc.content, 0o644); err != nil {
			t.Fatalf("write %s: %v", tc.name, err)
		}
		meta := ExtractMediaMetadata(p)
		if tc.wantMime == "text/plain" {
			if meta.MimeType == "" {
				t.Errorf("%s: empty mime type", tc.name)
			}
		} else if meta.MimeType != tc.wantMime {
			t.Errorf("%s: MimeType = %q, want %q", tc.name, meta.MimeType, tc.wantMime)
		}
		if len(meta.Tags) != 0 {
			t.Errorf("%s: expected no tags, got %+v", tc.name, meta.Tags)
		}
	}
}

func TestIndexPathPopulatesFileEntryTags(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	id, err := ppcrypto.GenerateIdentity("tag-indexer", time.Now().UTC(), 0)
	if err != nil {
		t.Fatalf("GenerateIdentity: %v", err)
	}

	dir := t.TempDir()
	flacPath := filepath.Join(dir, "01-so-what.flac")
	if err := os.WriteFile(flacPath, buildTestFLAC(44100, 44100*60, map[string]string{
		"ARTIST": "Miles Davis",
		"ALBUM":  "Kind of Blue",
		"TITLE":  "So What",
	}), 0o644); err != nil {
		t.Fatalf("write flac: %v", err)
	}

	res, err := IndexPath(ctx, id, IndexOptions{
		LocalPath:       dir,
		SwarmVisibility: pbv1.SwarmVisibility_SWARM_VISIBILITY_ISOLATED,
	})
	if err != nil {
		t.Fatalf("IndexPath: %v", err)
	}
	if len(res.Manifest.Files) != 1 {
		t.Fatalf("manifest files = %d, want 1", len(res.Manifest.Files))
	}
	fe := res.Manifest.Files[0]
	if fe.MimeType != "audio/flac" {
		t.Fatalf("FileEntry.MimeType = %q, want audio/flac", fe.MimeType)
	}
	if fe.Tags["artist"] != "Miles Davis" || fe.Tags["album"] != "Kind of Blue" || fe.Tags["duration_ms"] != "60000" {
		t.Fatalf("unexpected FileEntry.Tags: %+v", fe.Tags)
	}
}

func TestExtractMediaMetadataAudioQuality(t *testing.T) {
	t.Parallel()
	dir := t.TempDir()

	// 1. Hi-res FLAC: 96000 Hz, 2 channels, 24-bit
	var flacBuf bytes.Buffer
	flacBuf.WriteString("fLaC")
	var si [34]byte
	// sampleRate=96000 (20 bits), channels-1=1 (3 bits), bps-1=23 (5 bits -> 0x17: top 1 in byte12 bit0, bottom 4=7 in byte13 high nibble)
	srVal := uint32(96000)
	si[10] = byte(srVal >> 12)
	si[11] = byte(srVal >> 4)
	si[12] = byte((srVal&0x0F)<<4) | byte(1<<1) | byte(23>>4)
	si[13] = byte((23 & 0x0F) << 4)
	binary.BigEndian.PutUint32(si[14:18], 96000*10)
	flacBuf.Write([]byte{0x80, 0x00, 0x00, 34})
	flacBuf.Write(si[:])
	flacBuf.Write(make([]byte, 240000))
	hiresPath := filepath.Join(dir, "hires.flac")
	if err := os.WriteFile(hiresPath, flacBuf.Bytes(), 0o644); err != nil {
		t.Fatalf("write flac: %v", err)
	}
	fMeta := ExtractMediaMetadata(hiresPath)
	if fMeta.Quality.Codec != "FLAC" || fMeta.Quality.SampleRateHz != 96000 || fMeta.Quality.BitDepth != 24 || fMeta.Quality.Channels != 2 || fMeta.Quality.BitrateKbps == 0 {
		t.Fatalf("unexpected FLAC quality: %+v", fMeta.Quality)
	}

	// 2. WAV PCM: 48000 Hz, 2 channels, 24-bit
	var wav bytes.Buffer
	wav.WriteString("RIFF")
	_ = binary.Write(&wav, binary.LittleEndian, uint32(36+288000))
	wav.WriteString("WAVEfmt ")
	_ = binary.Write(&wav, binary.LittleEndian, uint32(16))
	_ = binary.Write(&wav, binary.LittleEndian, uint16(1))      // PCM
	_ = binary.Write(&wav, binary.LittleEndian, uint16(2))      // channels
	_ = binary.Write(&wav, binary.LittleEndian, uint32(48000))  // sample rate
	_ = binary.Write(&wav, binary.LittleEndian, uint32(288000)) // byte rate = 48000 * 2 * 3
	_ = binary.Write(&wav, binary.LittleEndian, uint16(6))      // block align
	_ = binary.Write(&wav, binary.LittleEndian, uint16(24))     // bits per sample
	wav.WriteString("data")
	_ = binary.Write(&wav, binary.LittleEndian, uint32(288000))
	wavPath := filepath.Join(dir, "studio.wav")
	if err := os.WriteFile(wavPath, wav.Bytes(), 0o644); err != nil {
		t.Fatalf("write wav: %v", err)
	}
	wMeta := ExtractMediaMetadata(wavPath)
	if wMeta.MimeType != "audio/wav" || wMeta.Quality.Codec != "PCM" || wMeta.Quality.SampleRateHz != 48000 || wMeta.Quality.BitDepth != 24 || wMeta.Quality.Channels != 2 || wMeta.Quality.BitrateKbps != 2304 {
		t.Fatalf("unexpected WAV quality: mime=%q q=%+v", wMeta.MimeType, wMeta.Quality)
	}
}
