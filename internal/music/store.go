package music

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"strings"
	"time"

	"teledrive/internal/db"
)

// Job is one music download request: resolve -> stream -> tag -> upload
// into the Storage Channel, tracked in SQLite so an instance restart
// never loses or duplicate-queues in-flight music forever.
type Job struct {
	ID         int64     `json:"id"`
	URL        string    `json:"url"`
	Source     string    `json:"source"` // trigger: telegram|web|api
	Status     string    `json:"status"` // queued|resolving|downloading|uploading|done|error
	Error      string    `json:"error,omitempty"`
	TrackCount int       `json:"track_count"`
	Bytes      int64     `json:"bytes"`
	Artist     string    `json:"artist,omitempty"`
	Album      string    `json:"album,omitempty"`
	Title      string    `json:"title,omitempty"`
	TrackIDs   []string  `json:"track_ids,omitempty"` // virtual file IDs in the cloud
	CreatedAt  time.Time `json:"created_at"`
	UpdatedAt  time.Time `json:"updated_at"`

	// Local file paths produced by the engine for the current attempt.
	// Persisted as JSON in the row; never sent in API responses without
	// stripping (see apiJSON below).
	filesJSON string `json:"-"`
}

const jobColumns = `id, url, source, status, error, track_count, bytes,
	artist, album, title, track_ids, created_at, updated_at, files_json`

var errJobNotFound = errors.New("music job not found")

func rowToJob(row interface{ Scan(...any) error }) (*Job, error) {
	var j Job
	var trackIDsJSON string
	err := row.Scan(&j.ID, &j.URL, &j.Source, &j.Status, &j.Error, &j.TrackCount,
		&j.Bytes, &j.Artist, &j.Album, &j.Title, &trackIDsJSON,
		&j.CreatedAt, &j.UpdatedAt, &j.filesJSON)
	if err != nil {
		if errors.Is(err, sql.ErrNoRows) {
			return nil, errJobNotFound
		}
		return nil, err
	}
	if trackIDsJSON != "" && trackIDsJSON != "null" {
		_ = json.Unmarshal([]byte(trackIDsJSON), &j.TrackIDs)
	}
	if j.filesJSON == "null" {
		j.filesJSON = ""
	}
	return &j, nil
}

// CreateJob enqueues a URL, skipping URLs already queued (dedupe per source
// lifetime). Returns the existing job when a duplicate is submitted.
func (s *Store) CreateJob(ctx context.Context, url, source string) (*Job, error) {
	existing, err := s.FindQueuedByURL(ctx, url)
	if err == nil && existing != nil {
		return existing, nil
	}
	res, err := s.Exec(`INSERT INTO music_jobs (url, source, status) VALUES (?, ?, 'queued')`,
		url, source)
	if err != nil {
		return nil, err
	}
	lastID, err := res.LastInsertId()
	if err != nil {
		return nil, err
	}
	return s.GetJob(ctx, lastID)
}

// ClaimNext takes the oldest claimable queued job and marks it resolving
// atomically. Jobs postponed while the Telegram account was unavailable are
// skipped until their next_attempt_at passes.
func (s *Store) ClaimNext(ctx context.Context) (*Job, error) {
	var id int64
	err := s.QueryRowContext(ctx,
		`SELECT id FROM music_jobs
		 WHERE status = 'queued'
		   AND (next_attempt_at = '' OR next_attempt_at <= CURRENT_TIMESTAMP)
		 ORDER BY id ASC LIMIT 1`).Scan(&id)
	if err != nil {
		if errors.Is(err, sql.ErrNoRows) {
			return nil, nil
		}
		return nil, err
	}
	res, err := s.ExecContext(ctx,
		`UPDATE music_jobs SET status='resolving', updated_at=CURRENT_TIMESTAMP WHERE id = ? AND status='queued'`, id)
	if err != nil {
		return nil, err
	}
	if n, _ := res.RowsAffected(); n == 0 {
		return s.ClaimNext(ctx)
	}
	return s.GetJob(ctx, id)
}

// Update sets progress fields on a job. files may be nil to leave local
// paths untouched; a non-nil files slice replaces them.
func (s *Store) Update(ctx context.Context, id int64, status, errMsg string, trackCount int, bytes int64, trackIDs []string) error {
	filesJSON := ""
	if trackIDs != nil {
		b, _ := json.Marshal(trackIDs)
		filesJSON = string(b)
	}
	_, err := s.ExecContext(ctx, `
		UPDATE music_jobs SET
			status = ?, error = ?, track_count = ?, bytes = ?,
			track_ids = ?, updated_at = CURRENT_TIMESTAMP
		WHERE id = ?`, status, errMsg, trackCount, bytes, filesJSON, id)
	return err
}

// Postpone puts a job back in the queue to be retried after delay, with a
// note explaining why. Used while Telegram is not linked yet: the download
// is not wasted, the job simply waits for the account to come online.
func (s *Store) Postpone(ctx context.Context, id int64, delay time.Duration, note string) error {
	next := time.Now().UTC().Add(delay).Format("2006-01-02 15:04:05")
	_, err := s.ExecContext(ctx, `
		UPDATE music_jobs SET
			status = 'queued', error = ?, next_attempt_at = ?,
			updated_at = CURRENT_TIMESTAMP
		WHERE id = ?`, note, next, id)
	return err
}

// SetIdentity stores the resolved title/artist/album for display.
func (s *Store) SetIdentity(ctx context.Context, id int64, title, artist, album string) error {
	_, err := s.ExecContext(ctx,
		`UPDATE music_jobs SET title=?, artist=?, album=?, updated_at=CURRENT_TIMESTAMP WHERE id=?`,
		title, artist, album, id)
	return err
}

// SetFilesJSON persists the engine's local file paths (for the in-flight
// attempt only; cleared when the job reaches a terminal state).
func (s *Store) SetFilesJSON(ctx context.Context, id int64, paths []string) error {
	b, _ := json.Marshal(paths)
	_, err := s.ExecContext(ctx,
		`UPDATE music_jobs SET files_json = ?, updated_at=CURRENT_TIMESTAMP WHERE id=?`, string(b), id)
	return err
}

// LocalPaths returns the persisted local file paths of the in-flight attempt.
func (s *Store) LocalPaths(j *Job) []string {
	var paths []string
	if j != nil && j.filesJSON != "" {
		_ = json.Unmarshal([]byte(j.filesJSON), &paths)
	}
	return paths
}

// FindQueuedByURL returns a job for this URL that has not finished yet.
func (s *Store) FindQueuedByURL(ctx context.Context, url string) (*Job, error) {
	row := s.QueryRowContext(ctx,
		`SELECT `+jobColumns+` FROM music_jobs WHERE url = ? AND status IN ('queued','resolving','downloading','uploading') ORDER BY id DESC LIMIT 1`, url)
	return rowToJob(row)
}

func (s *Store) GetJob(ctx context.Context, id int64) (*Job, error) {
	row := s.QueryRowContext(ctx,
		`SELECT `+jobColumns+` FROM music_jobs WHERE id = ?`, id)
	return rowToJob(row)
}

// ListJobs returns the most recent jobs, newest first.
func (s *Store) ListJobs(ctx context.Context, limit int) ([]*Job, error) {
	if limit <= 0 {
		limit = 25
	}
	rows, err := s.QueryContext(ctx,
		`SELECT `+jobColumns+` FROM music_jobs ORDER BY id DESC LIMIT ?`, limit)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var out []*Job
	for rows.Next() {
		j, err := rowToJob(rows)
		if err != nil {
			return nil, err
		}
		out = append(out, j)
	}
	return out, rows.Err()
}

// Stats summarizes the queue for the status bar.
type Stats struct {
	Queued     int `json:"queued"`
	Active     int `json:"active"` // resolving|downloading|uploading
	Done       int `json:"done"`   // all time
	Errors     int `json:"errors"` // all time
	BytesAll   int64 `json:"bytes_total"`
	LastEngine string `json:"last_engine,omitempty"`
}

func (s *Store) Stats(ctx context.Context) (*Stats, error) {
	st := &Stats{}
	row := s.QueryRowContext(ctx, `
		SELECT
			COALESCE(SUM(status='queued'),0),
			COALESCE(SUM(status IN ('resolving','downloading','uploading')),0),
			COALESCE(SUM(status='done'),0),
			COALESCE(SUM(status='error'),0),
			COALESCE(SUM(CASE WHEN status='done' THEN bytes ELSE 0 END),0)
		FROM music_jobs`)
	err := row.Scan(&st.Queued, &st.Active, &st.Done, &st.Errors, &st.BytesAll)
	return st, err
}

// CleanupTerminal removes terminal jobs updated before the cutoff. The
// cutoff is compared as text because CURRENT_TIMESTAMP stores UTC text.
func (s *Store) CleanupTerminal(ctx context.Context, maxAge time.Duration) (int64, error) {
	cutoff := time.Now().UTC().Add(-maxAge).Format("2006-01-02 15:04:05")
	res, err := s.ExecContext(ctx,
		`DELETE FROM music_jobs WHERE status IN ('done','error') AND updated_at < ?`, cutoff)
	if err != nil {
		return 0, err
	}
	return res.RowsAffected()
}

// EnsureSchema is idempotent: adds the music tables to an existing database.
func EnsureSchema(database *db.DB) error {
	_, err := database.Exec(`
		CREATE TABLE IF NOT EXISTS music_jobs (
			id INTEGER PRIMARY KEY AUTOINCREMENT,
			url TEXT NOT NULL,
			source TEXT NOT NULL DEFAULT 'web',
			status TEXT NOT NULL DEFAULT 'queued',
			error TEXT NOT NULL DEFAULT '',
			track_count INTEGER NOT NULL DEFAULT 0,
			bytes INTEGER NOT NULL DEFAULT 0,
			artist TEXT NOT NULL DEFAULT '',
			album TEXT NOT NULL DEFAULT '',
			title TEXT NOT NULL DEFAULT '',
			track_ids TEXT NOT NULL DEFAULT '',
			files_json TEXT NOT NULL DEFAULT '',
			next_attempt_at TEXT NOT NULL DEFAULT '',
			created_at DATETIME DEFAULT CURRENT_TIMESTAMP,
			updated_at DATETIME DEFAULT CURRENT_TIMESTAMP
		);
		CREATE INDEX IF NOT EXISTS idx_music_jobs_status ON music_jobs(status);
		-- Permanent record of what has been backed up. Job rows are pruned
		-- after a week, but the discovery sweep revisits the same links every
		-- day; without this table it would re-download the whole library.
		CREATE TABLE IF NOT EXISTS music_seen (
			url TEXT PRIMARY KEY,
			backed_up_at DATETIME DEFAULT CURRENT_TIMESTAMP
		);
		-- Operator-added sources (playlist/album URLs) polled periodically.
		CREATE TABLE IF NOT EXISTS music_seeds (
			url TEXT PRIMARY KEY,
			created_at DATETIME DEFAULT CURRENT_TIMESTAMP
		);
	`)
	if err != nil {
		return err
	}
	// Older installations predate next_attempt_at; adding the column is
	// idempotent (a duplicate-column error means it is already there).
	if _, err := database.Exec(
		`ALTER TABLE music_jobs ADD COLUMN next_attempt_at TEXT NOT NULL DEFAULT ''`); err != nil &&
		!strings.Contains(err.Error(), "duplicate column name") {
		return err
	}
	return nil
}

// Store owns the SQLite state for the music feature. It shares the
// instance database with the virtual fs.
type Store struct {
	*db.DB
}

// NewStore wraps an already-open instance database.
func NewStore(database *db.DB) *Store {
	return &Store{DB: database}
}

// SetAutoWatchPersistent stores the runtime toggle so a restart keeps it.
func (s *Store) SetAutoWatchPersistent(on bool) error {
	val := "0"
	if on {
		val = "1"
	}
	return s.SetSetting("music.autowatch", val)
}

// AutoWatchPersistent reads the persisted toggle (-1 = never set).
func (s *Store) AutoWatchPersistent() int {
	val, err := s.GetSetting("music.autowatch")
	if err != nil {
		return -1
	}
	switch val {
	case "1":
		return 1
	case "0":
		return 0
	}
	return -1
}
// MarkBackedUp records that a URL's music is now in the cloud. The record
// outlives the job row (which is pruned after a week) so a periodic discovery
// sweep does not download the same song again.
func (s *Store) MarkBackedUp(ctx context.Context, url string) error {
	_, err := s.ExecContext(ctx,
		`INSERT INTO music_seen (url) VALUES (?) ON CONFLICT(url) DO NOTHING`, url)
	return err
}

// IsBackedUp reports whether this URL was already backed up successfully.
func (s *Store) IsBackedUp(ctx context.Context, url string) bool {
	var n int
	err := s.QueryRowContext(ctx, `SELECT COUNT(1) FROM music_seen WHERE url = ?`, url).Scan(&n)
	return err == nil && n > 0
}

// BackedUpCount is the number of distinct sources already backed up (the
// dashboard shows progress of the initial sweep).
func (s *Store) BackedUpCount(ctx context.Context) int {
	var n int
	_ = s.QueryRowContext(ctx, `SELECT COUNT(1) FROM music_seen`).Scan(&n)
	return n
}

// DBSeeds is the persistent seed list backed by the instance database.
type DBSeeds struct{ Store *Store }

func (s DBSeeds) Add(ctx context.Context, url string) error {
	_, err := s.Store.ExecContext(ctx,
		`INSERT INTO music_seeds (url) VALUES (?) ON CONFLICT(url) DO NOTHING`, url)
	return err
}

func (s DBSeeds) List() []string {
	rows, err := s.Store.Query(`SELECT url FROM music_seeds ORDER BY url ASC`)
	if err != nil {
		return nil
	}
	defer rows.Close()
	var out []string
	for rows.Next() {
		var u string
		if rows.Scan(&u) == nil {
			out = append(out, u)
		}
	}
	return out
}

func (s DBSeeds) Remove(ctx context.Context, url string) error {
	_, err := s.Store.ExecContext(ctx, `DELETE FROM music_seeds WHERE url = ?`, url)
	return err
}
