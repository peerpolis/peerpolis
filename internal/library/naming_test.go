package library

import (
	"strings"
	"testing"
)

func TestM19CanonicalPathAlbum(t *testing.T) {
	meta := TrackMeta{
		Artist: "Radiohead", AlbumArtist: "Radiohead", Album: "OK Computer",
		Title: "Airbag", TrackNo: 1, DiscNo: 1, Year: 1997, MIME: "audio/flac",
	}
	src := Source{Kind: OriginTorrent, TorrentName: "OK Computer", RelPath: "Airbag.flac"}
	got, err := CanonicalRelPath(meta, src)
	if err != nil {
		t.Fatal(err)
	}
	if want := "Radiohead/OK Computer [1997]/01 - Airbag.flac"; got != want {
		t.Fatalf("CanonicalRelPath = %q, want %q", got, want)
	}
}

func TestM19CanonicalPathNonAlbum(t *testing.T) {
	meta := TrackMeta{Artist: "Aphex Twin", Title: "Xtal"}
	src := Source{Kind: OriginTorrent, TorrentName: "Selected Works", RelPath: "1992/Selected Ambient/01 Xtal.wav"}
	got, err := CanonicalRelPath(meta, src)
	if err != nil {
		t.Fatal(err)
	}
	if want := "Aphex Twin/Selected Works/1992/Selected Ambient/01 Xtal.wav"; got != want {
		t.Fatalf("CanonicalRelPath = %q, want %q", got, want)
	}

	other, err := CanonicalRelPath(TrackMeta{}, Source{TorrentName: "Random Pack", RelPath: "a/b.bin"})
	if err != nil {
		t.Fatal(err)
	}
	if want := "_Other/Random Pack/a/b.bin"; other != want {
		t.Fatalf("non-music path = %q, want %q", other, want)
	}
}

func TestM19CanonicalPathVariousArtists(t *testing.T) {
	meta := TrackMeta{Album: "Now That's Music", Title: "One", TrackNo: 1, Year: 2001}
	got, err := CanonicalRelPath(meta, Source{RelPath: "one.mp3"})
	if err != nil {
		t.Fatal(err)
	}
	if want := "Various Artists/Now That's Music [2001]/01 - One.mp3"; got != want {
		t.Fatalf("various artists path = %q, want %q", got, want)
	}
}

func TestM19CanonicalPathMultiDisc(t *testing.T) {
	meta := TrackMeta{AlbumArtist: "The Wall", Album: "Live", Title: "Encore", TrackNo: 3, DiscNo: 2}
	got, err := CanonicalRelPath(meta, Source{RelPath: "encore.flac"})
	if err != nil {
		t.Fatal(err)
	}
	if want := "The Wall/Live/2-03 - Encore.flac"; got != want {
		t.Fatalf("multi-disc path = %q, want %q", got, want)
	}
}

func TestM19SanitizeAndCollisions(t *testing.T) {
	cases := []struct{ in, want string }{
		{"AC/DC: Live?*", "AC DC Live"},
		{"  ..leading and trailing..  ", "leading and trailing"},
		{"a\x00b\tc", "a b c"},
		{"keep - dash & ampersand", "keep - dash & ampersand"},
	}
	for _, tc := range cases {
		if got := SanitizeComponent(tc.in); got != tc.want {
			t.Errorf("SanitizeComponent(%q) = %q, want %q", tc.in, got, tc.want)
		}
	}
	long := strings.Repeat("é", 200)
	if got := SanitizeComponent(long); len(got) > MaxComponentBytes {
		t.Fatalf("sanitized component is %d bytes, want <= %d", len(got), MaxComponentBytes)
	}
	if got := SanitizeComponent("///"); got != "" {
		t.Fatalf("all-forbidden component = %q, want empty", got)
	}

	if got := CollisionSuffix("Artist/Album/01 - Song.flac", 2); got != "Artist/Album/01 - Song (2).flac" {
		t.Fatalf("CollisionSuffix = %q", got)
	}
	if got := CollisionSuffix("a/b", 1); got != "a/b" {
		t.Fatalf("CollisionSuffix n=1 = %q", got)
	}
}

func TestM19ExtensionRules(t *testing.T) {
	if got := Extension("Track.FLAC", ""); got != ".flac" {
		t.Fatalf("known extension = %q, want .flac", got)
	}
	if got := Extension("track.xyz", ""); got != ".xyz" {
		t.Fatalf("unknown extension = %q, want .xyz", got)
	}
	if got := Extension("track", "audio/flac"); got != ".flac" {
		t.Fatalf("mime extension = %q, want .flac", got)
	}
}

func TestM19UnsafeRelPath(t *testing.T) {
	for _, in := range []string{"../escape", "a/../../b", "/abs/path", "."} {
		if _, err := NormalizeRelPath(in); err == nil {
			t.Errorf("NormalizeRelPath(%q) accepted an unsafe path", in)
		}
	}
}
