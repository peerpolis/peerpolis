package data

import (
	"testing"
)

func TestM27FilterInspectTorrentFilesAudioOnlyPreservesIndices(t *testing.T) {
	raw := []ExternalTorrentFile{
		{FileIndex: 0, Path: "Artist - Discography/1998 - First/cover.jpg", SizeBytes: 120000},
		{FileIndex: 1, Path: "Artist - Discography/1998 - First/01 - Dawn.flac", SizeBytes: 25000000},
		{FileIndex: 2, Path: "Artist - Discography/1998 - First/01 - Dawn.cue", SizeBytes: 850},
		{FileIndex: 3, Path: "Artist - Discography/2001 - Second/folder.png", SizeBytes: 90000},
		{FileIndex: 4, Path: "Artist - Discography/2001 - Second/02 - Midnight.opus", SizeBytes: 8000000},
		{FileIndex: 5, Path: "Artist - Discography/2001 - Second/rip.log", SizeBytes: 1500},
	}

	allFiles, totalAll, audioAll := filterInspectTorrentFiles(raw, false)
	if totalAll != 6 || audioAll != 2 || len(allFiles) != 6 {
		t.Fatalf("audioOnly=false got len=%d total=%d audio=%d", len(allFiles), totalAll, audioAll)
	}

	audioFiles, totalAudio, countAudio := filterInspectTorrentFiles(raw, true)
	if totalAudio != 6 || countAudio != 2 || len(audioFiles) != 2 {
		t.Fatalf("audioOnly=true got len=%d total=%d audio=%d", len(audioFiles), totalAudio, countAudio)
	}
	if audioFiles[0].FileIndex != 1 || audioFiles[1].FileIndex != 4 {
		t.Fatalf("expected original FileIndex [1, 4] preserved, got [%d, %d]", audioFiles[0].FileIndex, audioFiles[1].FileIndex)
	}
}

func TestM27ComputeSelectiveKeepPiecesMasksUnselectedDiscographyAlbums(t *testing.T) {
	// 4 files x 64 KiB each = 256 KiB total; pieceLen = 16 KiB => 16 pieces total.
	// File 0: pieces 0..3, File 1: pieces 4..7, File 2: pieces 8..11, File 3: pieces 12..15.
	const pieceLen = 16 * 1024
	const fileSize = 64 * 1024
	spans := []selectiveFileSpan{
		{offset: 0 * fileSize, length: fileSize},
		{offset: 1 * fileSize, length: fileSize},
		{offset: 2 * fileSize, length: fileSize},
		{offset: 3 * fileSize, length: fileSize},
	}
	allowed := map[int]bool{
		1: true, // keep ONLY File 1 (pieces 4..7)
	}
	keep := computeSelectiveKeepPieces(spans, pieceLen, 16, allowed)
	if len(keep) != 16 {
		t.Fatalf("len(keep) = %d, want 16", len(keep))
	}
	for p := 0; p < 16; p++ {
		wantKeep := p >= 4 && p <= 7
		if keep[p] != wantKeep {
			t.Fatalf("keep[%d] = %v, want %v", p, keep[p], wantKeep)
		}
	}
}
