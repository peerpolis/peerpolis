package storage

import (
	"io/fs"
	"testing"
)

// TestM33NoNewMigration locks the Core M33 promise that the milestone adds no
// SQLite migration: seed goals and the wait queue are session-scoped by design,
// and parallel milestones must not collide on the migration numbering.
//
// Core M34 legitimately adds migration 015 (library_items.duration_ms + an album
// ordering index), so the M33 promise is scoped to the M33-era prefix: the 14
// files that existed when M33 landed must remain exactly as they were. Anything
// above 014 must be a later, explicitly named migration.
func TestM33NoNewMigration(t *testing.T) {
	entries, err := fs.ReadDir(migrationsFS, "migrations")
	if err != nil {
		t.Fatalf("m33 read migrations: %v", err)
	}
	const (
		m33Highest = "014_youtube_official.sql"
		m33Count   = 14
	)
	var m33Files, laterFiles []string
	for _, entry := range entries {
		if entry.IsDir() {
			continue
		}
		name := entry.Name()
		// Names are zero-padded three-digit prefixes, so lexical order is numeric.
		if name <= "014_~" {
			m33Files = append(m33Files, name)
			continue
		}
		laterFiles = append(laterFiles, name)
	}
	highestM33 := ""
	for _, name := range m33Files {
		if name > highestM33 {
			highestM33 = name
		}
	}
	if highestM33 != m33Highest {
		t.Fatalf("m33 migration prefix changed: highest = %q, want %q (M33 must not add a migration)",
			highestM33, m33Highest)
	}
	if len(m33Files) != m33Count {
		t.Fatalf("m33 migration count = %d, want %d", len(m33Files), m33Count)
	}
	// Later landed milestones allowed above the M33 prefix today.
	wantLater := []string{"015_media_server.sql", "016_remote_control.sql", "017_library_provenance_seeding.sql"}
	if len(laterFiles) != len(wantLater) {
		t.Fatalf("unexpected post-M33 migrations: %v (want %v)", laterFiles, wantLater)
	}
	for i, name := range wantLater {
		if laterFiles[i] != name {
			t.Fatalf("post-M33 migration[%d] = %q, want %q", i, laterFiles[i], name)
		}
	}
}
