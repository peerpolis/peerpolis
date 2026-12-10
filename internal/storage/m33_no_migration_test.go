package storage

import (
	"io/fs"
	"testing"
)

// TestM33NoNewMigration locks the Core M33 promise that the milestone adds no
// SQLite migration: seed goals and the wait queue are session-scoped by design,
// and parallel milestones must not collide on the migration numbering.
func TestM33NoNewMigration(t *testing.T) {
	entries, err := fs.ReadDir(migrationsFS, "migrations")
	if err != nil {
		t.Fatalf("m33 read migrations: %v", err)
	}
	highest := ""
	for _, entry := range entries {
		if entry.IsDir() {
			continue
		}
		name := entry.Name()
		if name > highest {
			highest = name
		}
	}
	const want = "014_youtube_official.sql"
	if highest != want {
		t.Fatalf("m33 migration set changed: highest = %q, want %q (M33 must not add a migration)", highest, want)
	}
	if len(entries) != 14 {
		t.Fatalf("m33 migration count = %d, want 14", len(entries))
	}
}
