package storage

import (
	"context"
	"database/sql"
	"embed"
	"fmt"
	"io/fs"
	"net/url"
	"os"
	"path/filepath"
	"sort"
	"strings"
	"time"

	_ "modernc.org/sqlite"
)

//go:embed migrations/*.sql
var migrationsFS embed.FS

// DB manages the pure-Go SQLite3 connection (WAL + FTS5) and schema migrations.
type DB struct {
	sqlDB  *sql.DB
	dbPath string
}

// Open initializes a SQLite3 database at dbPath with WAL mode, foreign keys, and busy timeout,
// and applies all pending embedded SQL migrations.
func Open(ctx context.Context, dbPath string) (*DB, error) {
	if dbPath == "" {
		return nil, fmt.Errorf("open sqlite db: empty path")
	}

	if dbPath != ":memory:" {
		if err := os.MkdirAll(filepath.Dir(dbPath), 0o750); err != nil {
			return nil, fmt.Errorf("open sqlite db: create parent dir: %w", err)
		}
	}

	dsn := buildDSN(dbPath)
	sqlDB, err := sql.Open("sqlite", dsn)
	if err != nil {
		return nil, fmt.Errorf("open sqlite db %q: %w", dbPath, err)
	}

	// Single writer pool prevents SQLITE_BUSY contention under concurrent goroutines.
	sqlDB.SetMaxOpenConns(1)

	if err := sqlDB.PingContext(ctx); err != nil {
		_ = sqlDB.Close()
		return nil, fmt.Errorf("ping sqlite db %q: %w", dbPath, err)
	}

	// Explicitly enforce required PRAGMAs per AGENTS.md Section 5.
	const initPragmas = `
PRAGMA journal_mode=WAL;
PRAGMA foreign_keys=ON;
PRAGMA busy_timeout=5000;
`
	if _, err := sqlDB.ExecContext(ctx, initPragmas); err != nil {
		_ = sqlDB.Close()
		return nil, fmt.Errorf("apply sqlite pragmas: %w", err)
	}

	db := &DB{
		sqlDB:  sqlDB,
		dbPath: dbPath,
	}
	if err := db.Migrate(ctx); err != nil {
		_ = sqlDB.Close()
		return nil, fmt.Errorf("migrate sqlite db %q: %w", dbPath, err)
	}
	return db, nil
}

func buildDSN(dbPath string) string {
	if dbPath == ":memory:" {
		return ":memory:?_pragma=foreign_keys(ON)&_pragma=busy_timeout(5000)"
	}
	u := &url.URL{
		Scheme: "file",
		Path:   filepath.ToSlash(dbPath),
	}
	q := u.Query()
	q.Add("_pragma", "journal_mode(WAL)")
	q.Add("_pragma", "foreign_keys(ON)")
	q.Add("_pragma", "busy_timeout(5000)")
	u.RawQuery = q.Encode()
	return u.String()
}

// SQL returns the underlying *sql.DB handle.
func (d *DB) SQL() *sql.DB {
	return d.sqlDB
}

// Migrate applies all embedded SQL files under migrations/ sequentially and idempotently.
func (d *DB) Migrate(ctx context.Context) error {
	const createTableSQL = `
CREATE TABLE IF NOT EXISTS schema_migrations (
	version    TEXT PRIMARY KEY,
	applied_at INTEGER NOT NULL
);`
	if _, err := d.sqlDB.ExecContext(ctx, createTableSQL); err != nil {
		return fmt.Errorf("ensure schema_migrations table: %w", err)
	}

	entries, err := fs.ReadDir(migrationsFS, "migrations")
	if err != nil {
		return fmt.Errorf("read embedded migrations: %w", err)
	}

	var files []string
	for _, entry := range entries {
		if entry.IsDir() || !strings.HasSuffix(entry.Name(), ".sql") {
			continue
		}
		files = append(files, entry.Name())
	}
	sort.Strings(files)

	for _, name := range files {
		applied, err := d.isMigrationApplied(ctx, name)
		if err != nil {
			return fmt.Errorf("check migration %s: %w", name, err)
		}
		if applied {
			continue
		}

		sqlBytes, err := migrationsFS.ReadFile("migrations/" + name)
		if err != nil {
			return fmt.Errorf("read migration %s: %w", name, err)
		}

		tx, err := d.sqlDB.BeginTx(ctx, nil)
		if err != nil {
			return fmt.Errorf("begin migration %s: %w", name, err)
		}
		if _, err := tx.ExecContext(ctx, string(sqlBytes)); err != nil {
			_ = tx.Rollback()
			return fmt.Errorf("execute migration %s: %w", name, err)
		}
		if _, err := tx.ExecContext(
			ctx,
			`INSERT INTO schema_migrations (version, applied_at) VALUES (?, ?)`,
			name,
			time.Now().UTC().Unix(),
		); err != nil {
			_ = tx.Rollback()
			return fmt.Errorf("record migration %s: %w", name, err)
		}
		if err := tx.Commit(); err != nil {
			return fmt.Errorf("commit migration %s: %w", name, err)
		}
	}

	return nil
}

func (d *DB) isMigrationApplied(ctx context.Context, version string) (bool, error) {
	var count int
	err := d.sqlDB.QueryRowContext(
		ctx,
		`SELECT COUNT(1) FROM schema_migrations WHERE version = ?`,
		version,
	).Scan(&count)
	if err != nil {
		return false, err
	}
	return count > 0, nil
}

// Close checkpoints the SQLite WAL (when file-backed) and closes the database cleanly.
func (d *DB) Close(ctx context.Context) error {
	if d == nil || d.sqlDB == nil {
		return nil
	}
	if d.dbPath != ":memory:" {
		_, _ = d.sqlDB.ExecContext(ctx, `PRAGMA wal_checkpoint(TRUNCATE);`)
	}
	if err := d.sqlDB.Close(); err != nil {
		return fmt.Errorf("close sqlite db: %w", err)
	}
	return nil
}
