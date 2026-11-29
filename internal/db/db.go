package db

import (
	"context"
	"database/sql"
	"fmt"
	"sync"
	"time"

	_ "modernc.org/sqlite"
)

// DB is the instance database.
//
// The handle is swappable on purpose. A snapshot restore replaces the file on
// disk, and every component that captured the old *sql.DB (the HTTP server,
// the music store, the Telegram client's session storage, the upload worker)
// would otherwise keep talking to a closed handle — the failure mode is a
// dashboard that reports "sql: database is closed" for everything except the
// handler that performed the restore.
//
// Reopen swaps the handle in place, so one call fixes every consumer at once
// instead of requiring each feature to be re-wired by hand.
type DB struct {
	mu  sync.RWMutex
	db  *sql.DB
	dsn string // kept so the handle can be re-opened after the file changes
}

// handle returns the live handle. Callers must hold at least a read lock.
func (d *DB) handle() *sql.DB { return d.db }

const schema = `
PRAGMA foreign_keys = ON;

CREATE TABLE IF NOT EXISTS folders (
    id TEXT PRIMARY KEY,
    parent_id TEXT NULL REFERENCES folders(id) ON DELETE CASCADE,
    name TEXT NOT NULL,
    created_at DATETIME DEFAULT CURRENT_TIMESTAMP,
    updated_at DATETIME DEFAULT CURRENT_TIMESTAMP,
    deleted_at DATETIME NULL
);
CREATE INDEX IF NOT EXISTS idx_folders_parent ON folders(parent_id);

CREATE TABLE IF NOT EXISTS files (
    id TEXT PRIMARY KEY,
    folder_id TEXT NULL REFERENCES folders(id) ON DELETE SET NULL,
    name TEXT NOT NULL,
    size INTEGER NOT NULL,
    mime_type TEXT NOT NULL,
    telegram_message_id INTEGER NOT NULL,
    telegram_file_id TEXT NOT NULL,
    telegram_access_hash TEXT NOT NULL,
    sha256 TEXT,
    is_encrypted INTEGER DEFAULT 0,
    created_at DATETIME DEFAULT CURRENT_TIMESTAMP,
    updated_at DATETIME DEFAULT CURRENT_TIMESTAMP,
    deleted_at DATETIME NULL
);
CREATE INDEX IF NOT EXISTS idx_files_folder ON files(folder_id);
CREATE INDEX IF NOT EXISTS idx_files_name ON files(name);

CREATE TABLE IF NOT EXISTS upload_sessions (
    id TEXT PRIMARY KEY,
    folder_id TEXT REFERENCES folders(id) ON DELETE SET NULL,
    name TEXT NOT NULL,
    size INTEGER NOT NULL,
    mime_type TEXT NOT NULL,
    total_parts INTEGER NOT NULL,
    uploaded_parts INTEGER DEFAULT 0,
    telegram_file_id INTEGER NOT NULL,
    created_at DATETIME DEFAULT CURRENT_TIMESTAMP
);

CREATE TABLE IF NOT EXISTS share_links (
    id TEXT PRIMARY KEY,
    token TEXT UNIQUE NOT NULL,
    file_id TEXT NULL REFERENCES files(id) ON DELETE CASCADE,
    folder_id TEXT NULL REFERENCES folders(id) ON DELETE CASCADE,
    password_hash TEXT NULL,
    expires_at DATETIME NULL,
    download_count INTEGER DEFAULT 0,
    max_downloads INTEGER NULL,
    created_at DATETIME DEFAULT CURRENT_TIMESTAMP
);
CREATE INDEX IF NOT EXISTS idx_share_token ON share_links(token);

CREATE TABLE IF NOT EXISTS settings (
    key TEXT PRIMARY KEY,
    value TEXT NOT NULL,
    updated_at DATETIME DEFAULT CURRENT_TIMESTAMP
);
`

// Open initializes the SQLite database with WAL journal mode and executes the schema.
func Open(path string) (*DB, error) {
	// ponytail: SQLite with WAL mode and 5s busy timeout handles concurrent readers
	// and serialized writes cleanly without external database servers.
	dsn := fmt.Sprintf("%s?_pragma=journal_mode(WAL)&_pragma=busy_timeout(5000)&_pragma=foreign_keys(ON)", path)
	sdb, err := openHandle(dsn)
	if err != nil {
		return nil, err
	}
	return &DB{db: sdb, dsn: dsn}, nil
}

// openHandle opens one SQLite handle and applies the schema.
func openHandle(dsn string) (*sql.DB, error) {
	sdb, err := sql.Open("sqlite", dsn)
	if err != nil {
		return nil, fmt.Errorf("open sqlite db: %w", err)
	}

	// Limit connection pool to ensure thread safety
	sdb.SetMaxOpenConns(10)
	sdb.SetMaxIdleConns(5)
	sdb.SetConnMaxLifetime(time.Hour)

	if _, err := sdb.Exec(schema); err != nil {
		_ = sdb.Close()
		return nil, fmt.Errorf("initialize schema: %w", err)
	}

	// Run lightweight migrations for existing databases
	_, _ = sdb.Exec("ALTER TABLE folders ADD COLUMN deleted_at DATETIME NULL")
	_, _ = sdb.Exec("ALTER TABLE files ADD COLUMN deleted_at DATETIME NULL")
	_, _ = sdb.Exec("ALTER TABLE files ADD COLUMN is_encrypted INTEGER DEFAULT 0")
	_, _ = sdb.Exec("ALTER TABLE share_links ADD COLUMN folder_id TEXT NULL REFERENCES folders(id) ON DELETE CASCADE")
	_, _ = sdb.Exec("CREATE INDEX IF NOT EXISTS idx_folders_deleted ON folders(deleted_at)")
	_, _ = sdb.Exec("CREATE INDEX IF NOT EXISTS idx_files_deleted ON files(deleted_at)")

	return sdb, nil
}

// Reopen opens a fresh handle to the same database file and swaps it in.
//
// This is what makes a snapshot restore usable: the file on disk is replaced
// under us, and a handle that was open across the replacement keeps stale
// state (and stays usable only until SQLite notices). Swapping the handle is
// atomic from a consumer's point of view — a query either uses the old handle
// (already finished or in flight against the old file) or the new one.
func (d *DB) Reopen() error {
	d.mu.Lock()
	dsn := d.dsn
	old := d.db
	d.mu.Unlock()
	if dsn == "" {
		return fmt.Errorf("database was not opened with a path; cannot reopen")
	}

	// Open before closing so a failure leaves a working database behind.
	fresh, err := openHandle(dsn)
	if err != nil {
		return err
	}

	d.mu.Lock()
	d.db = fresh
	d.mu.Unlock()

	if old != nil {
		_ = old.Close()
	}
	return nil
}

// Close closes the current handle. The handle stays in place (closed): a
// later query then fails with the usual "database is closed" error instead of
// a nil dereference, and Reopen can still restore service.
func (d *DB) Close() error {
	d.mu.RLock()
	old := d.db
	d.mu.RUnlock()
	if old == nil {
		return nil
	}
	return old.Close()
}

// Exec, Query, QueryRow, and their Context variants forward to the live
// handle. They exist so the swap above is invisible to every caller: the
// methods are reached through the same *DB they always used.
func (d *DB) Exec(query string, args ...any) (sql.Result, error) {
	d.mu.RLock()
	h := d.db
	d.mu.RUnlock()
	if h == nil {
		return nil, sql.ErrConnDone
	}
	return h.Exec(query, args...)
}

func (d *DB) ExecContext(ctx context.Context, query string, args ...any) (sql.Result, error) {
	d.mu.RLock()
	h := d.db
	d.mu.RUnlock()
	if h == nil {
		return nil, sql.ErrConnDone
	}
	return h.ExecContext(ctx, query, args...)
}

func (d *DB) Query(query string, args ...any) (*sql.Rows, error) {
	d.mu.RLock()
	h := d.db
	d.mu.RUnlock()
	if h == nil {
		return nil, sql.ErrConnDone
	}
	return h.Query(query, args...)
}

func (d *DB) QueryContext(ctx context.Context, query string, args ...any) (*sql.Rows, error) {
	d.mu.RLock()
	h := d.db
	d.mu.RUnlock()
	if h == nil {
		return nil, sql.ErrConnDone
	}
	return h.QueryContext(ctx, query, args...)
}

func (d *DB) QueryRow(query string, args ...any) *sql.Row {
	d.mu.RLock()
	h := d.db
	d.mu.RUnlock()
	return h.QueryRow(query, args...)
}

func (d *DB) QueryRowContext(ctx context.Context, query string, args ...any) *sql.Row {
	d.mu.RLock()
	h := d.db
	d.mu.RUnlock()
	return h.QueryRowContext(ctx, query, args...)
}

// Path-independent helpers used around the swap.
func (d *DB) DSN() string {
	d.mu.RLock()
	defer d.mu.RUnlock()
	return d.dsn
}

// GetSetting retrieves a setting value by key.
func (d *DB) GetSetting(key string) (string, error) {
	var val string
	err := d.QueryRow("SELECT value FROM settings WHERE key = ?", key).Scan(&val)
	if err != nil {
		return "", err
	}
	return val, nil
}

// SetSetting stores or updates a setting key-value pair.
func (d *DB) SetSetting(key, val string) error {
	_, err := d.Exec(`
		INSERT INTO settings (key, value, updated_at) VALUES (?, ?, CURRENT_TIMESTAMP)
		ON CONFLICT(key) DO UPDATE SET value = excluded.value, updated_at = CURRENT_TIMESTAMP
	`, key, val)
	return err
}

// DeleteSetting removes a setting key-value pair from the database.
func (d *DB) DeleteSetting(key string) error {
	_, err := d.Exec("DELETE FROM settings WHERE key = ?", key)
	return err
}

// PurgeAllData deletes all virtual folders, files, upload sessions, share links, and Telegram session settings.
func (d *DB) PurgeAllData() error {
	queries := []string{
		"DELETE FROM share_links",
		"DELETE FROM upload_sessions",
		"DELETE FROM files",
		"DELETE FROM folders",
		"DELETE FROM settings WHERE key IN ('telegram_session', 'storage_channel_id', 'storage_channel_hash')",
	}
	for _, q := range queries {
		if _, err := d.Exec(q); err != nil {
			return err
		}
	}
	return nil
}

