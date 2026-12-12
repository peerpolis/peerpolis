package youtubesource

import (
	"os"
	"path/filepath"
	"testing"
)

func TestFindStagingMediaAcceptsPartFile(t *testing.T) {
	dir := t.TempDir()
	part := filepath.Join(dir, "Glass Prism - To.m4a.part")
	if err := os.WriteFile(part, []byte("chunk"), 0o600); err != nil {
		t.Fatal(err)
	}
	path, mime, ok := findStagingMedia(dir)
	if !ok {
		t.Fatal("partial yt-dlp file was not discovered")
	}
	if path != part {
		t.Fatalf("path = %q, want %q", path, part)
	}
	if mime != "audio/mp4" {
		t.Fatalf("mime = %q", mime)
	}
}
