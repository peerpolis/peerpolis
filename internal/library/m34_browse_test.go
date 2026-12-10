package library

import (
	"errors"
	"os"
	"path/filepath"
	"regexp"
	"strings"
	"testing"
)

// TestM34BrowseIDsStableAcrossReindex proves the object ids are deterministic,
// reversible where they must be, XML-safe, and independent of indexing order.
func TestM34BrowseIDsStableAcrossReindex(t *testing.T) {
	contentID := "sha256:6b1f2c3d4e5f60718293a4b5c6d7e8f90a1b2c3d4e5f60718293a4b5c6d7e8f9"
	first := TrackObjectID(contentID)
	// A "reindex" that observes the same content produces the same id.
	for i := 0; i < 5; i++ {
		if got := TrackObjectID(contentID); got != first {
			t.Fatalf("track id is not deterministic: %q != %q", got, first)
		}
	}
	itemID := ItemID(contentID)
	if got := TrackObjectIDFromItem(itemID); got != first {
		t.Fatalf("TrackObjectIDFromItem disagrees with TrackObjectID: %q != %q", got, first)
	}
	kind, payload := ParseObjectID(first)
	if kind != ObjectKindTrack || payload != itemID {
		t.Fatalf("ParseObjectID(%q) = (%v, %q), want track/%q", first, kind, payload, itemID)
	}

	artistID := ArtistObjectID("Miles Davis")
	albumID := AlbumObjectID("Miles Davis", "Kind of Blue")
	if artistID != ArtistObjectID("Miles Davis") {
		t.Fatalf("artist id is not deterministic")
	}
	if artistID == ArtistObjectID("John Coltrane") {
		t.Fatalf("different artists share an id")
	}
	if albumID != AlbumObjectID("Miles Davis", "Kind of Blue") {
		t.Fatalf("album id is not deterministic")
	}
	if albumID == AlbumObjectID("Miles Davis", "Bitches Brew") {
		t.Fatalf("different albums share an id")
	}
	if albumID == AlbumObjectID("John Coltrane", "Kind of Blue") {
		t.Fatalf("the same album name under a different artist shares an id")
	}
	if kind, _ := ParseObjectID(artistID); kind != ObjectKindArtist {
		t.Fatalf("artist id parsed as %v", kind)
	}
	if kind, _ := ParseObjectID(albumID); kind != ObjectKindAlbum {
		t.Fatalf("album id parsed as %v", kind)
	}
	if kind, _ := ParseObjectID(ObjectIDRoot); kind != ObjectKindRoot {
		t.Fatalf("root id parsed as %v", kind)
	}
	if kind, _ := ParseObjectID(ObjectIDArtists); kind != ObjectKindArtistsIndex {
		t.Fatalf("artists index parsed as %v", kind)
	}
	if kind, _ := ParseObjectID(ObjectIDAlbums); kind != ObjectKindAlbumsIndex {
		t.Fatalf("albums index parsed as %v", kind)
	}

	// Ids are ASCII [0-9a-z] so they never need XML escaping.
	ascii := regexp.MustCompile(`^[0-9a-z]+$`)
	for _, id := range []string{ObjectIDRoot, ObjectIDArtists, ObjectIDAlbums, artistID, albumID, first} {
		if !ascii.MatchString(id) {
			t.Fatalf("object id %q is not ASCII lowercase alphanumeric", id)
		}
	}

	// Anything path-like or malformed is not an object id.
	for _, bad := range []string{
		"", " ", "../etc/passwd", "/etc/passwd", "alzz", "tr", "trXYZ",
		"al" + strings.Repeat("g", 16), "unknown", "0x0", albumID + "/..",
	} {
		if kind, _ := ParseObjectID(bad); kind != ObjectKindInvalid {
			t.Fatalf("malformed id %q parsed as %v", bad, kind)
		}
	}
}

// TestM34SecureFilePathRejectsEscapes proves the media-server path guard.
func TestM34SecureFilePathRejectsEscapes(t *testing.T) {
	root := t.TempDir()
	rel := "Artist/Album/track.flac"
	abs := filepath.Join(root, filepath.FromSlash(rel))
	if err := os.MkdirAll(filepath.Dir(abs), 0o750); err != nil {
		t.Fatalf("mkdir: %v", err)
	}
	if err := os.WriteFile(abs, []byte("audio-bytes"), 0o600); err != nil {
		t.Fatalf("write: %v", err)
	}
	got, err := SecureFilePath(root, rel)
	if err != nil {
		t.Fatalf("SecureFilePath(%q): %v", rel, err)
	}
	if got != abs {
		t.Fatalf("SecureFilePath=%q, want %q", got, abs)
	}

	// Missing file is not an unsafe path, just not found.
	if _, err := SecureFilePath(root, "Artist/Album/missing.flac"); !errors.Is(err, ErrItemNotFound) {
		t.Fatalf("missing file error=%v, want ErrItemNotFound", err)
	}
	// A directory is not a file.
	if _, err := SecureFilePath(root, "Artist/Album"); !errors.Is(err, ErrItemNotFound) {
		t.Fatalf("directory error=%v, want ErrItemNotFound", err)
	}
	// Lexical escapes are rejected by JoinRoot.
	for _, bad := range []string{"../outside.flac", "/etc/passwd", "Artist/../../outside.flac"} {
		if _, err := SecureFilePath(root, bad); err == nil {
			t.Fatalf("escape %q was accepted", bad)
		}
	}

	// A symlink inside the root pointing outside is rejected.
	outside := filepath.Join(t.TempDir(), "outside.flac")
	if err := os.WriteFile(outside, []byte("secret"), 0o600); err != nil {
		t.Fatalf("write outside: %v", err)
	}
	linkRel := "Artist/Album/link.flac"
	if err := os.Symlink(outside, filepath.Join(root, filepath.FromSlash(linkRel))); err != nil {
		t.Skipf("symlink unsupported: %v", err)
	}
	if _, err := SecureFilePath(root, linkRel); !errors.Is(err, ErrUnsafePath) {
		t.Fatalf("symlink escape error=%v, want ErrUnsafePath", err)
	}

	// Directory resolution follows the same rules.
	if _, err := ResolveLibraryDir(root, "Artist/Album"); err != nil {
		t.Fatalf("ResolveLibraryDir: %v", err)
	}
	if _, err := ResolveLibraryDir(root, "../"); err == nil {
		t.Fatalf("ResolveLibraryDir accepted a lexical escape")
	}
}
