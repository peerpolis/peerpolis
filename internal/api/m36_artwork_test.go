package api

import (
	"bytes"
	"context"
	"encoding/binary"
	"io"
	"net/http"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/peerpolis/peerpolis/internal/library"
)

// buildPicturePayload encodes one FLAC PICTURE block body.
func buildPicturePayload(jpeg []byte) []byte {
	var buf bytes.Buffer
	writeU32 := func(v uint32) { _ = binary.Write(&buf, binary.BigEndian, v) }
	writeU32(3) // front cover
	writeU32(uint32(len("image/jpeg")))
	buf.WriteString("image/jpeg")
	writeU32(0)   // description
	writeU32(300) // width
	writeU32(300) // height
	writeU32(24)  // depth
	writeU32(0)   // colors
	writeU32(uint32(len(jpeg)))
	buf.Write(jpeg)
	return buf.Bytes()
}

// buildFLACWithPicture builds a minimal FLAC container: STREAMINFO followed by a
// last PICTURE block, which is exactly what internal/indexer parses.
func buildFLACWithPicture(jpeg []byte) []byte {
	var buf bytes.Buffer
	buf.WriteString("fLaC")
	buf.Write([]byte{0x00, 0x00, 0x00, 34}) // STREAMINFO, not last
	buf.Write(make([]byte, 34))
	pic := buildPicturePayload(jpeg)
	length := len(pic)
	buf.Write([]byte{0x86, byte(length >> 16), byte(length >> 8), byte(length)}) // PICTURE, last
	buf.Write(pic)
	buf.Write(make([]byte, 128))
	return buf.Bytes()
}

func firstAlbumTrack(t *testing.T, lib *fakeLibrary) library.Item {
	t.Helper()
	if len(lib.groups) == 0 {
		t.Fatal("fixture has no album")
	}
	group := lib.groups[0]
	tracks, err := lib.AlbumTracks(context.Background(), group.AlbumArtist, group.Album)
	if err != nil || len(tracks) == 0 {
		t.Fatalf("album tracks: %v", err)
	}
	return tracks[0]
}

// TestM36EmbeddedArtworkServedAndCapped proves the embedded FLAC PICTURE fallback and
// the size cap/placeholder path.
func TestM36EmbeddedArtworkServedAndCapped(t *testing.T) {
	lib, _ := standardLibrary(t)
	track := firstAlbumTrack(t, lib)
	jpeg := []byte{0xFF, 0xD8, 0xFF, 0xE0, 0x00, 0x10, 'J', 'F', 'I', 'F', 0x00, 0x01, 0xAB, 0xCD}
	abs := filepath.Join(lib.Root(), filepath.FromSlash(track.RelPath))
	if err := os.WriteFile(abs, buildFLACWithPicture(jpeg), 0o640); err != nil {
		t.Fatalf("write flac: %v", err)
	}
	albumID := library.AlbumObjectID(track.AlbumArtist, track.Album)

	server := startMediaServer(t, lib, nil)
	resp, err := http.Get(server.baseURL + "/art/" + albumID)
	if err != nil {
		t.Fatalf("GET art: %v", err)
	}
	body, _ := io.ReadAll(resp.Body)
	_ = resp.Body.Close()
	if resp.StatusCode != http.StatusOK || resp.Header.Get("Content-Type") != "image/jpeg" {
		t.Fatalf("embedded art: status=%d type=%q", resp.StatusCode, resp.Header.Get("Content-Type"))
	}
	if !bytes.Equal(body, jpeg) {
		t.Fatalf("embedded art bytes mismatch: %x != %x", body, jpeg)
	}
	if etag := resp.Header.Get("ETag"); !strings.HasPrefix(etag, `"art-`) {
		t.Fatalf("ETag = %q", etag)
	}

	// A cap below the picture size must fall back to the deterministic placeholder.
	tiny := startMediaServer(t, lib, func(o *MediaServerOptions) { o.ArtMaxBytes = 4 })
	resp, err = http.Get(tiny.baseURL + "/art/" + albumID)
	if err != nil {
		t.Fatalf("GET capped art: %v", err)
	}
	body, _ = io.ReadAll(resp.Body)
	_ = resp.Body.Close()
	if resp.StatusCode != http.StatusOK || resp.Header.Get("Content-Type") != "image/png" {
		t.Fatalf("capped art: status=%d type=%q", resp.StatusCode, resp.Header.Get("Content-Type"))
	}
	if resp.Header.Get("ETag") != `"mediaserver-placeholder"` {
		t.Fatalf("capped ETag = %q", resp.Header.Get("ETag"))
	}
}

// TestM36DIDLAlbumArtURI proves the UPnP face advertises artwork now that M36 serves
// it (containers and tracks).
func TestM36DIDLAlbumArtURI(t *testing.T) {
	lib, _ := standardLibrary(t)
	track := firstAlbumTrack(t, lib)
	albumID := library.AlbumObjectID(track.AlbumArtist, track.Album)
	server := startMediaServer(t, lib, nil)

	status, body := soapBrowse(t, server.baseURL, albumID, "BrowseDirectChildren", 0, 0)
	if status != http.StatusOK {
		t.Fatalf("browse album: status=%d", status)
	}
	if !strings.Contains(body, "upnp:albumArtURI") || !strings.Contains(body, "/art/"+albumID) {
		t.Fatalf("track DIDL lacks albumArtURI: %s", body)
	}

	status, body = soapBrowse(t, server.baseURL, albumID, "BrowseMetadata", 0, 0)
	if status != http.StatusOK {
		t.Fatalf("metadata album: status=%d", status)
	}
	if !strings.Contains(body, "upnp:albumArtURI") || !strings.Contains(body, "/art/"+albumID) {
		t.Fatalf("album container lacks albumArtURI: %s", body)
	}
}
