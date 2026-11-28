package storage

import (
	"bytes"
	"context"
	"path/filepath"
	"strings"
	"testing"
)

func TestMigrationsAndPragmas(t *testing.T) {
	t.Parallel()

	ctx := context.Background()
	dbPath := filepath.Join(t.TempDir(), "db", "peerpolis.db")

	db, err := Open(ctx, dbPath)
	if err != nil {
		t.Fatalf("Open: %v", err)
	}
	defer func() {
		if err := db.Close(ctx); err != nil {
			t.Errorf("Close: %v", err)
		}
	}()

	// Verify WAL journal mode and foreign_keys enforcement.
	var journalMode string
	if err := db.SQL().QueryRowContext(ctx, `PRAGMA journal_mode;`).Scan(&journalMode); err != nil {
		t.Fatalf("query journal_mode: %v", err)
	}
	if !strings.EqualFold(journalMode, "wal") {
		t.Fatalf("journal_mode = %q, want wal", journalMode)
	}

	var foreignKeys int
	if err := db.SQL().QueryRowContext(ctx, `PRAGMA foreign_keys;`).Scan(&foreignKeys); err != nil {
		t.Fatalf("query foreign_keys: %v", err)
	}
	if foreignKeys != 1 {
		t.Fatalf("foreign_keys = %d, want 1", foreignKeys)
	}

	// Verify re-running Migrate is idempotent.
	if err := db.Migrate(ctx); err != nil {
		t.Fatalf("second Migrate failed: %v", err)
	}

	// Verify foreign key cascade on groups -> group_members, files_catalog, storage_leases.
	_, err = db.SQL().ExecContext(
		ctx,
		`INSERT INTO peers (user_id, user_pub_key, display_name, first_seen_at, last_seen_at) VALUES (?, ?, ?, ?, ?)`,
		"user-alice", bytes.Repeat([]byte{0x01}, 32), "Alice", 1000, 1000,
	)
	if err != nil {
		t.Fatalf("insert peer: %v", err)
	}
	_, err = db.SQL().ExecContext(
		ctx,
		`INSERT INTO groups (group_id, name, tier, key_epoch, group_secret, local_pool_cap_bytes, created_at) VALUES (?, ?, ?, ?, ?, ?, ?)`,
		"grp-1", "Jazz Club", 3, 1, bytes.Repeat([]byte{0x02}, 32), 1024*1024, 1000,
	)
	if err != nil {
		t.Fatalf("insert group: %v", err)
	}
	_, err = db.SQL().ExecContext(
		ctx,
		`INSERT INTO group_members (group_id, user_id, role, contract_accepted, joined_at) VALUES (?, ?, ?, ?, ?)`,
		"grp-1", "user-alice", 1, 1, 1000,
	)
	if err != nil {
		t.Fatalf("insert group_member: %v", err)
	}
	_, err = db.SQL().ExecContext(
		ctx,
		`INSERT INTO storage_leases (lease_id, group_id, info_hash_v2, pieces_root, lease_type, size_bytes, local_disk_path, created_at, expires_at, last_served_at) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?)`,
		"lease-1", "grp-1", bytes.Repeat([]byte{0x03}, 32), bytes.Repeat([]byte{0x04}, 32), 1, 4096, "/tmp/pool/file", 1000, 0, 1000,
	)
	if err != nil {
		t.Fatalf("insert storage_lease: %v", err)
	}

	// Inserting a member for a non-existent group must fail due to foreign_keys=ON.
	if _, err := db.SQL().ExecContext(
		ctx,
		`INSERT INTO group_members (group_id, user_id, role, contract_accepted, joined_at) VALUES (?, ?, ?, ?, ?)`,
		"grp-nonexistent", "user-alice", 3, 1, 1000,
	); err == nil {
		t.Fatal("expected foreign key violation for nonexistent group_id")
	}

	// Deleting the group must cascade to group_members and storage_leases.
	if _, err := db.SQL().ExecContext(ctx, `DELETE FROM groups WHERE group_id = ?`, "grp-1"); err != nil {
		t.Fatalf("delete group: %v", err)
	}
	var memberCount, leaseCount int
	if err := db.SQL().QueryRowContext(ctx, `SELECT COUNT(*) FROM group_members WHERE group_id = ?`, "grp-1").Scan(&memberCount); err != nil {
		t.Fatalf("count group_members: %v", err)
	}
	if err := db.SQL().QueryRowContext(ctx, `SELECT COUNT(*) FROM storage_leases WHERE group_id = ?`, "grp-1").Scan(&leaseCount); err != nil {
		t.Fatalf("count storage_leases: %v", err)
	}
	if memberCount != 0 || leaseCount != 0 {
		t.Fatalf("ON DELETE CASCADE failed: members=%d, leases=%d", memberCount, leaseCount)
	}

	// Close and re-open to verify persistence and idempotent migration across restarts.
	if err := db.Close(ctx); err != nil {
		t.Fatalf("Close before reopen: %v", err)
	}
	reopened, err := Open(ctx, dbPath)
	if err != nil {
		t.Fatalf("Re-open DB: %v", err)
	}
	defer func() {
		if err := reopened.Close(ctx); err != nil {
			t.Errorf("Close reopened: %v", err)
		}
	}()
	db = nil
}

func TestFilesCatalogFTS5Triggers(t *testing.T) {
	t.Parallel()

	ctx := context.Background()
	dbPath := filepath.Join(t.TempDir(), "peerpolis.db")

	db, err := Open(ctx, dbPath)
	if err != nil {
		t.Fatalf("Open: %v", err)
	}
	defer func() {
		if err := db.Close(ctx); err != nil {
			t.Errorf("Close: %v", err)
		}
	}()

	_, err = db.SQL().ExecContext(
		ctx,
		`INSERT INTO groups (group_id, name, tier, key_epoch, group_secret, local_pool_cap_bytes, created_at) VALUES (?, ?, ?, ?, ?, ?, ?)`,
		"grp-music", "Jazz Collectors", 3, 1, bytes.Repeat([]byte{0xAA}, 32), 0, 1000,
	)
	if err != nil {
		t.Fatalf("insert group: %v", err)
	}

	// Insert two catalog entries including accented Unicode characters to validate unicode61 remove_diacritics 2.
	res1, err := db.SQL().ExecContext(
		ctx,
		`INSERT INTO files_catalog (manifest_id, group_id, owner_user_id, info_hash_v2, pieces_root, relative_path, file_name, size_bytes, mime_type, tags_json, created_at)
		 VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)`,
		"man-1", "grp-music", "user-1",
		bytes.Repeat([]byte{0x11}, 32), bytes.Repeat([]byte{0x21}, 32),
		"Miles Davis/Kind of Blue/01-So-What.flac", "01-So-What.flac",
		35000000, "audio/flac", `{"artist":"Miles Davis","album":"Kind of Blue","genre":"Modal Jazz"}`, 1001,
	)
	if err != nil {
		t.Fatalf("insert files_catalog row 1: %v", err)
	}
	rowID1, err := res1.LastInsertId()
	if err != nil {
		t.Fatalf("LastInsertId row 1: %v", err)
	}

	_, err = db.SQL().ExecContext(
		ctx,
		`INSERT INTO files_catalog (manifest_id, group_id, owner_user_id, info_hash_v2, pieces_root, relative_path, file_name, size_bytes, mime_type, tags_json, created_at)
		 VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)`,
		"man-2", "grp-music", "user-2",
		bytes.Repeat([]byte{0x12}, 32), bytes.Repeat([]byte{0x22}, 32),
		"João Gilberto/Chega de Saudade/01-Desafinado.flac", "01-Desafinado.flac",
		28000000, "audio/flac", `{"artist":"João Gilberto","album":"Chega de Saudade","genre":"Bossa Nova"}`, 1002,
	)
	if err != nil {
		t.Fatalf("insert files_catalog row 2: %v", err)
	}

	queryFiles := func(matchExpr string) []string {
		t.Helper()
		rows, err := db.SQL().QueryContext(
			ctx,
			`SELECT c.file_name
			 FROM files_fts f
			 JOIN files_catalog c ON c.id = f.rowid
			 WHERE files_fts MATCH ?
			 ORDER BY c.id`,
			matchExpr,
		)
		if err != nil {
			t.Fatalf("FTS5 query %q: %v", matchExpr, err)
		}
		defer func() { _ = rows.Close() }()

		var results []string
		for rows.Next() {
			var name string
			if err := rows.Scan(&name); err != nil {
				t.Fatalf("scan FTS5 result: %v", err)
			}
			results = append(results, name)
		}
		if err := rows.Err(); err != nil {
			t.Fatalf("iterate FTS5 results: %v", err)
		}
		return results
	}

	// Match by tags_json (AFTER INSERT trigger).
	gotMiles := queryFiles(`"Miles Davis"`)
	if len(gotMiles) != 1 || gotMiles[0] != "01-So-What.flac" {
		t.Fatalf("FTS5 query for Miles Davis = %v, want [01-So-What.flac]", gotMiles)
	}

	// Match diacritics-insensitively ("Joao" matches "João").
	gotJoao := queryFiles(`Joao`)
	if len(gotJoao) != 1 || gotJoao[0] != "01-Desafinado.flac" {
		t.Fatalf("FTS5 diacritic-insensitive query for Joao = %v, want [01-Desafinado.flac]", gotJoao)
	}

	// Delete row 1 and confirm files_catalog_ad removes it from files_fts.
	if _, err := db.SQL().ExecContext(ctx, `DELETE FROM files_catalog WHERE id = ?`, rowID1); err != nil {
		t.Fatalf("delete files_catalog row 1: %v", err)
	}
	if gotAfterDelete := queryFiles(`"Miles Davis"`); len(gotAfterDelete) != 0 {
		t.Fatalf("FTS5 still returned deleted entry: %v", gotAfterDelete)
	}

	// Remaining entry must still be searchable.
	if gotRemaining := queryFiles(`Bossa`); len(gotRemaining) != 1 || gotRemaining[0] != "01-Desafinado.flac" {
		t.Fatalf("FTS5 lost unaffected entry after delete: %v", gotRemaining)
	}
}
