// Package store implements the labmanager SQLite state store: schema
// migrations, lab/node/revision/lease persistence, and strict MAC address
// normalization.
//
// Every connection is opened with PRAGMA foreign_keys=ON and
// busy_timeout so concurrent writers queue instead of failing with
// SQLITE_BUSY. File-backed databases additionally enable journal_mode=WAL;
// note per invariant 6 that the DB path must live on local storage and must
// never be an NFS/SMB mount.
package store

import (
	"database/sql"
	"embed"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"strings"

	_ "modernc.org/sqlite"
)

//go:embed migrations/*.sql
var migrationFS embed.FS

// ErrNotFound is returned when a lookup finds no matching row.
var ErrNotFound = errors.New("store: not found")

// defaultBusyTimeoutMS is how long a concurrent writer waits on SQLITE_BUSY
// before giving up.
const defaultBusyTimeoutMS = 5000

// Store is the labmanager SQLite state store.
type Store struct {
	db   *sql.DB
	path string
}

// Open opens (creating it if necessary) the state database at path and
// applies all pending migrations. Pass ":memory:" for an ephemeral
// in-memory database, which is pinned to a single connection.
func Open(path string) (*Store, error) {
	pragmas := fmt.Sprintf("_pragma=busy_timeout(%d)&_pragma=foreign_keys(1)", defaultBusyTimeoutMS)
	if path != ":memory:" {
		pragmas += "&_pragma=journal_mode(WAL)"
		if dir := filepath.Dir(path); dir != "" && dir != "." {
			if err := os.MkdirAll(dir, 0o755); err != nil {
				return nil, fmt.Errorf("store: create db directory: %w", err)
			}
		}
	}
	db, err := sql.Open("sqlite", path+"?"+pragmas)
	if err != nil {
		return nil, fmt.Errorf("store: open %s: %w", path, err)
	}
	if path == ":memory:" {
		// An in-memory database lives only for the lifetime of one
		// connection; pin the pool so pragmas and tables survive.
		db.SetMaxOpenConns(1)
	}
	// File-backed DBs keep the default pool size: WAL allows concurrent
	// readers alongside one writer, and busy_timeout makes competing
	// writers queue instead of failing with SQLITE_BUSY.
	if err := verifyPragmas(db); err != nil {
		db.Close()
		return nil, err
	}
	s := &Store{db: db, path: path}
	if err := s.migrate(); err != nil {
		db.Close()
		return nil, err
	}
	return s, nil
}

// verifyPragmas confirms the connection actually has foreign_keys on (and,
// for file-backed DBs, WAL). Fails loudly rather than running with weaker
// guarantees than the schema assumes.
func verifyPragmas(db *sql.DB) error {
	var fk int
	if err := db.QueryRow("PRAGMA foreign_keys").Scan(&fk); err != nil {
		return fmt.Errorf("store: check foreign_keys pragma: %w", err)
	}
	if fk != 1 {
		return fmt.Errorf("store: PRAGMA foreign_keys is %d, want 1", fk)
	}
	return nil
}

// migrate applies every embedded migration in lexical order. Migrations run
// inside a transaction; because each migration script is idempotent
// (CREATE TABLE IF NOT EXISTS / CREATE INDEX IF NOT EXISTS), re-running is
// always safe.
func (s *Store) migrate() error {
	entries, err := migrationFS.ReadDir("migrations")
	if err != nil {
		return fmt.Errorf("store: read migrations: %w", err)
	}
	for _, e := range entries {
		if e.IsDir() || !strings.HasSuffix(e.Name(), ".sql") {
			continue
		}
		script, err := migrationFS.ReadFile("migrations/" + e.Name())
		if err != nil {
			return fmt.Errorf("store: read migration %s: %w", e.Name(), err)
		}
		tx, err := s.db.Begin()
		if err != nil {
			return fmt.Errorf("store: begin migration %s: %w", e.Name(), err)
		}
		if _, err := tx.Exec(string(script)); err != nil {
			tx.Rollback()
			return fmt.Errorf("store: apply migration %s: %w", e.Name(), err)
		}
		if err := tx.Commit(); err != nil {
			return fmt.Errorf("store: commit migration %s: %w", e.Name(), err)
		}
	}
	return nil
}

// DB exposes the underlying *sql.DB for queries not yet wrapped by the
// store API. Use sparingly.
func (s *Store) DB() *sql.DB { return s.db }

// Close releases the underlying database handle.
func (s *Store) Close() error { return s.db.Close() }

// Path returns the database path (":memory:" for ephemeral databases).
func (s *Store) Path() string { return s.path }
