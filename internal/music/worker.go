package music

import (
	"context"
	"encoding/json"
	"fmt"
	"io"
	"log/slog"
	"net/url"
	"os"
	"os/exec"
	"path/filepath"
	"regexp"
	"strings"
	"sync"
	"time"

	"teledrive/internal/crypto"
	"teledrive/internal/db"
	"teledrive/internal/telegram"
)

// Worker runs music jobs: sidecar resolve/stream -> tag -> zero-knowledge
// AES-CTR upload into the Storage Channel, sequential so the upload mutex
// and the single MTProto session are never contended by this feature.
type Worker struct {
	store   *Store
	db      *db.DB
	mgr     func() *telegram.ClientManager
	limiter *telegram.SafeLimiter
	cfg     Config

	mu         sync.Mutex
	running    bool
	engineErrs int // consecutive sidecar-level failures (missing python / exit != 0)
}

// NewWorker builds the upload pump. The client is supplied as a getter, not a
// fixed pointer: the server may gain its client only after a browser login,
// and the worker must see it when it appears.
func NewWorker(store *Store, d *db.DB, mgr func() *telegram.ClientManager, limiter *telegram.SafeLimiter, cfg Config) *Worker {
	// The sidecar runs with cmd.Dir = engine repo; a relative script path
	// would then be looked up inside the engine checkout.
	if cfg.SidecarPath != "" {
		if abs, err := filepath.Abs(cfg.SidecarPath); err == nil {
			cfg.SidecarPath = abs
		}
	}
	if cfg.WorkDir != "" {
		if abs, err := filepath.Abs(cfg.WorkDir); err == nil {
			cfg.WorkDir = abs
		}
	}
	return &Worker{store: store, db: d, mgr: mgr, limiter: limiter, cfg: cfg}
}

type engineTrack struct {
	Path     string `json:"path"`
	Name     string `json:"name"`
	Mime     string `json:"mime"`
	Size     int64  `json:"size"`
	Kind     string `json:"kind"`
	Quality  string `json:"quality"`
	Title    string `json:"title"`
	Artist   string `json:"artist"`
	Album    string `json:"album"`
	ISRC     string `json:"isrc"`
	Thumb    string `json:"thumb"`
	Duration int    `json:"duration"`
}

type engineResult struct {
	OK         bool            `json:"ok"`
	Error      string          `json:"error"`
	Source     string          `json:"source"`
	NameHint   string          `json:"name_hint"`
	TrackCount int             `json:"track_count"`
	Tags       json.RawMessage `json:"tags"`
	Tracks     []engineTrack   `json:"tracks"`
}

var (
	musicURLRe = regexp.MustCompile(`https?://[^\s"'<>]+`)
	genNameRe  = regexp.MustCompile(`^dl_[a-z0-9]{6,}\.`)
)

// IsMusicURL reports whether the URL points at a platform the engine
// resolves music from.
func IsMusicURL(u *url.URL) bool {
	host := strings.ToLower(strings.TrimSuffix(u.Host, "."))
	for _, d := range MusicDomains {
		if host == d || strings.HasSuffix(host, "."+d) {
			return true
		}
	}
	if host == "music" || strings.HasSuffix(host, ".music") {
		return true
	}
	return false
}

// isTrackPage rejects pages on a music host that cannot be one song.
//
// A music platform serves the same domain for a song, an album, a playlist and
// an artist profile. Only the first is a job: submitting an artist page made
// the engine resolve the page's marketing metadata and hand back its cover
// image, which was then uploaded as a 5-second ".mp3". Better to say so than to
// put a wrong file in the cloud.
func isTrackPage(u *url.URL) bool {
	path := strings.ToLower(strings.Trim(u.Path, "/"))
	if path == "" {
		return false
	}
	notATrack := []string{"artist/", "artists/", "channel/", "user/", "browse/artist",
		"profile/", "search", "genre/", "label/"}
	for _, p := range notATrack {
		if strings.HasPrefix(path, p) || strings.Contains(path, "/"+p) {
			return false
		}
	}
	// YouTube Music: an artist/channel page is /channel/<id>, a song is /watch.
	if strings.Contains(u.Host, "music.youtube.com") && !strings.HasPrefix(path, "watch") {
		return false
	}
	return true
}

// ExtractURLs returns de-duplicated music-platform URLs found in text.
func ExtractURLs(text string) []string {
	seen := map[string]bool{}
	var out []string
	for _, raw := range musicURLRe.FindAllString(text, -1) {
		u := strings.TrimRight(raw, ".,;:!?)")
		parsed, err := url.Parse(u)
		if err != nil || parsed.Scheme != "https" && parsed.Scheme != "http" || !IsMusicURL(parsed) {
			continue
		}
		if !isTrackPage(parsed) {
			slog.Info("music: skipping a music-host page that is not a track", "url", u)
			continue
		}
		if !seen[u] {
			seen[u] = true
			out = append(out, u)
		}
	}
	return out
}

// Start begins the 24/7 pump loop; concurrent calls are ignored.
func (w *Worker) Start(ctx context.Context) {
	w.mu.Lock()
	defer w.mu.Unlock()
	if w.running {
		return
	}
	w.running = true
	// A redeploy kills the process mid-job; those rows would otherwise stay
	// "active" forever and never be retried.
	if n, err := w.store.RecoverInFlight(ctx); err == nil && n > 0 {
		slog.Info("music: re-queued jobs interrupted by a restart", "jobs", n)
	}
	go func() {
		defer func() {
			w.mu.Lock()
			w.running = false
			w.mu.Unlock()
		}()
		for {
			if ctx.Err() != nil {
				return
			}
			job, err := w.store.ClaimNext(ctx)
			if err != nil {
				slog.Error("music: claim job", "err", err)
				select {
				case <-ctx.Done():
					return
				case <-time.After(5 * time.Second):
				}
				continue
			}
			if job == nil {
				select {
				case <-ctx.Done():
					return
				case <-time.After(2 * time.Second):
				}
				continue
			}
			w.process(ctx, job)
		}
	}()
}

// Submit validates the URL and enqueues the job (deduped against in-flight
// jobs for the same URL).
func (w *Worker) Submit(ctx context.Context, rawURL, source string) (*Job, error) {
	parsed, err := url.Parse(rawURL)
	if err != nil || (parsed.Scheme != "https" && parsed.Scheme != "http") || !IsMusicURL(parsed) {
		return nil, fmt.Errorf("not a supported music URL: %s", rawURL)
	}
	if !isTrackPage(parsed) {
		return nil, fmt.Errorf("that is an artist/playlist page, not a song: paste the link to a track")
	}
	return w.store.CreateJob(ctx, parsed.String(), source)
}

func (w *Worker) process(ctx context.Context, job *Job) {
	slog.Info("music: job start", "id", job.ID, "url", job.URL, "source", job.Source)

	// Three consecutive sidecar-level failures pause auto-triggering; the
	// queue still drains on restart or on a manual submission.
	w.mu.Lock()
	autoPaused := w.engineErrs >= 3
	w.mu.Unlock()
	if job.Source == "telegram" && autoPaused {
		w.store.Update(ctx, job.ID, "error", "music engine paused after repeated failures (manual submit still works)", 0, 0, nil)
		slog.Warn("music: auto-trigger paused, engine failing repeatedly")
		return
	}

	// 24/7 premise: the pipeline only runs once a Telegram account (and its
	// storage channel) is linked. Until then the job waits instead of
	// downloading gigabytes it cannot upload.
	if !w.ready() {
		_ = w.store.Postpone(ctx, job.ID, 60*time.Second,
			"waiting for a linked Telegram account / storage channel")
		slog.Info("music: job postponed until Telegram is linked", "id", job.ID)
		return
	}

	dir := filepath.Join(w.cfg.WorkDir, fmt.Sprintf("job-%d", job.ID))
	w.store.Update(ctx, job.ID, "resolving", "", 0, 0, nil)

	res, err := w.runSidecar(ctx, dir, job.URL)
	if err != nil {
		w.failSidecar(ctx, job.ID, err)
		removeAll(dir)
		return
	}
	if !res.OK || len(res.Tracks) == 0 {
		w.store.Update(ctx, job.ID, "error", firstNonEmpty(res.Error, "engine found no music"), res.TrackCount, 0, nil)
		removeAll(dir)
		return
	}

	artist, album, title := stringsFromTags(res.Tags)
	if title == "" && artist == "" {
		title = res.NameHint
	}
	if res.NameHint != "" && title == "" {
		title = res.NameHint
	}
	_ = w.store.SetIdentity(ctx, job.ID, title, artist, album)
	var total int64
	paths := make([]string, 0, len(res.Tracks))
	audioCount := 0
	for _, t := range res.Tracks {
		fi, serr := os.Stat(t.Path)
		if serr != nil {
			continue
		}
		if t.Kind == "audio" {
			audioCount++
		}
		total += fi.Size()
		paths = append(paths, t.Path)
	}
	if len(paths) == 0 {
		w.store.Update(ctx, job.ID, "error", "engine reported tracks but found none on disk", 0, 0, nil)
		removeAll(dir)
		return
	}
	// No audio at all means the URL was not a song: what came back is the
	// page's artwork or some other asset. Uploading it puts a file in the
	// cloud that looks like music and is not.
	if audioCount == 0 {
		w.store.Update(ctx, job.ID, "error",
			"that link did not resolve to any audio (it may be an artist page, a video, or a dead track)", res.TrackCount, 0, nil)
		removeAll(dir)
		return
	}
	_ = w.store.SetFilesJSON(ctx, job.ID, paths)

	w.store.Update(ctx, job.ID, "uploading", "", res.TrackCount, total, nil)
	trackIDs, upCount, upBytes, err := w.uploadTracks(ctx, res, artist, title)
	if err != nil {
		w.store.Update(ctx, job.ID, "error", "upload: "+err.Error(), res.TrackCount, 0, nil)
		removeAll(dir)
		return
	}
	w.store.Update(ctx, job.ID, "done", "", upCount, upBytes, trackIDs)
	// Remember the source permanently: job rows are pruned after a week, but
	// the discovery sweep revisits the same links, and without this record it
	// would download the entire library again every sweep.
	_ = w.store.MarkBackedUp(ctx, job.URL)
	w.mu.Lock()
	w.engineErrs = 0
	w.mu.Unlock()
	slog.Info("music: job done", "id", job.ID, "tracks", upCount, "bytes", upBytes)
	_ = w.store.SetFilesJSON(ctx, job.ID, nil)
	removeAll(dir)
}

// failSidecar records a sidecar-level failure (no python, crash, bad JSON)
// and counts toward the auto-pause threshold.
func (w *Worker) failSidecar(ctx context.Context, jobID int64, err error) {
	w.mu.Lock()
	w.engineErrs++
	w.mu.Unlock()
	slog.Error("music: sidecar failed", "job", jobID, "err", err)
	msg := err.Error()
	if len(msg) > 300 {
		msg = msg[:300]
	}
	w.store.Update(ctx, jobID, "error", msg, 0, 0, nil)
	_ = w.store.SetFilesJSON(ctx, jobID, nil)
}

// uploadTracks streams every produced file into the Storage Channel using
// the same zero-knowledge contract as the web upload handler: the file's
// database ID is chosen first, the per-file AES-CTR stream key is derived
// from (SecretKey, fileID), parts are encrypted at their exact byte offset,
// and the record is stored with is_encrypted=1.
func (w *Worker) uploadTracks(ctx context.Context, res *engineResult, artist, title string) ([]string, int, int64, error) {
	if !w.ready() {
		return nil, 0, 0, fmt.Errorf("storage channel not ready: Telegram is not linked")
	}

	artistDir := artistFolderName(res.Tags)
	root, err := w.getOrCreateFolder(ctx, "Music", nil)
	if err != nil {
		return nil, 0, 0, err
	}
	target := root
	if artistDir != "" {
		af, err := w.getOrCreateFolder(ctx, artistDir, &root.ID)
		if err != nil {
			return nil, 0, 0, err
		}
		target = af
	}

	var trackIDs []string
	upCount, upBytes := 0, int64(0)
	for _, t := range res.Tracks {
		fi, err := os.Stat(t.Path)
		if err != nil || fi.Size() == 0 {
			continue
		}

		name := filepath.Base(t.Path)
		if genNameRe.MatchString(name) && res.NameHint != "" {
			name = safeFSName(res.NameHint) + extOf(t.Path)
		}
		name = uniqueName(name, target.ID, w.db)

		fileID := db.GenerateID()
		tgFileID := telegram.GenerateRandomID()
		encKey, encIV := crypto.DeriveFileStreamKeyAndIV(w.cfg.SecretKey, fileID)
		// Music is stored in plain form by default: Telegram's own players
		// play the stored bytes as-is, so an AES-CTR body is silence there
		// (only the TeleDrive web, which decrypts, could play it).
		encrypt := w.cfg.Encrypt
		small := fi.Size() <= telegram.BigFileThreshold

		fh, err := os.Open(t.Path)
		if err != nil {
			return trackIDs, upCount, upBytes, fmt.Errorf("open %s: %w", name, err)
		}
		totalParts := int((fi.Size() + telegram.PartSize - 1) / telegram.PartSize)
		buf := make([]byte, telegram.PartSize)
		for partIndex := 0; partIndex < totalParts; partIndex++ {
			if ctxErr := ctx.Err(); ctxErr != nil {
				fh.Close()
				return trackIDs, upCount, upBytes, ctxErr
			}
			n, rerr := io.ReadFull(fh, buf)
			if n > 0 {
				body := buf[:n]
				if encrypt {
					off := int64(partIndex) * int64(telegram.PartSize)
					enc, eerr := crypto.TransformBytes(buf[:n], encKey, encIV, off)
					if eerr != nil {
						fh.Close()
						return trackIDs, upCount, upBytes, fmt.Errorf("encrypt part %d: %w", partIndex, eerr)
					}
					body = enc
				}
				if perr := w.client().UploadPartAuto(ctx, tgFileID, partIndex, totalParts, !small, body, w.limiter); perr != nil {
					fh.Close()
					return trackIDs, upCount, upBytes, fmt.Errorf("upload part %d of %s: %w", partIndex+1, name, perr)
				}
				upBytes += int64(n)
				if perr := w.limiter.Pace(ctx); perr != nil {
					fh.Close()
					return trackIDs, upCount, upBytes, perr
				}
			}
			if rerr != nil && rerr != io.EOF && rerr != io.ErrUnexpectedEOF {
				fh.Close()
				return trackIDs, upCount, upBytes, fmt.Errorf("read %s: %w", name, rerr)
			}
			if rerr == io.EOF || rerr == io.ErrUnexpectedEOF {
				break
			}
		}
		fh.Close()

		meta := telegram.AudioMeta{SmallFile: small}
		if t.Kind == "audio" {
			meta.Title, meta.Performer, meta.Duration = t.Title, t.Artist, t.Duration
			if t.Thumb != "" {
				if b, terr := os.ReadFile(t.Thumb); terr == nil && len(b) <= telegram.PartSize {
					meta.Thumb = b
				}
			}
		}
		msgID, docID, accessHash, err := w.client().CompleteUploadAudio(ctx, tgFileID, totalParts, name, t.Mime, meta, w.limiter)
		if err != nil {
			return trackIDs, upCount, upBytes, fmt.Errorf("commit %s: %w", name, err)
		}

		file, err := w.db.CreateFileWithID(fileID, &target.ID, name, fi.Size(), t.Mime,
			msgID, fmt.Sprintf("%d", docID), fmt.Sprintf("%d", accessHash), "", boolInt(encrypt))
		if err != nil {
			return trackIDs, upCount, upBytes, fmt.Errorf("record %s: %w", name, err)
		}
		trackIDs = append(trackIDs, file.ID)
		upCount++
		if t.Kind == "audio" {
			_ = w.store.MarkTrackSeen(ctx, NormalizeSongKey(t.Artist, t.Title), t.ISRC, "", "done")
		}
		slog.Info("music: uploaded", "name", name, "size", fi.Size(), "quality", t.Quality, "source", res.Source)
	}

	if upCount == 0 {
		return nil, 0, 0, fmt.Errorf("no uploadable files produced by engine")
	}
	return trackIDs, upCount, upBytes, nil
}

func extOf(path string) string {
	ext := filepath.Ext(path)
	if ext == "" {
		return ".bin"
	}
	return strings.ToLower(ext)
}

func firstNonEmpty(vals ...string) string {
	for _, v := range vals {
		if strings.TrimSpace(v) != "" {
			return v
		}
	}
	return ""
}

func stringsFromTags(raw json.RawMessage) (artist, album, title string) {
	if len(raw) == 0 {
		return
	}
	var tags map[string]any
	if json.Unmarshal(raw, &tags) != nil {
		return
	}
	// The engine's canonical key is "performer" (the writer maps it to ARTIST /
	// TPE1 / ©ART); "artist" appears on some providers. Read both, performer
	// first, so the two paths never disagree.
	artist, _ = tags["performer"].(string)
	if strings.TrimSpace(artist) == "" {
		artist, _ = tags["artist"].(string)
	}
	album, _ = tags["album"].(string)
	title, _ = tags["title"].(string)
	return
}

// artistFolderName picks the folder a track is filed under.
//
// Multi-artist tags are common ("Ravyn Lenae, Rex Orange County" for a
// feature, "Earth, Wind & Fire" for a band), and using the raw string as a
// folder both splits one artist's library across near-duplicate folders and
// produces unwieldy names. The library convention — and what Picard, beets and
// every player use — is the ALBUM artist for the folder and the track artist
// for the file. So prefer albumartist, then the artist with only a guest
// credit ("feat.") removed.
//
// Splitting on "&" or "," is deliberately NOT done: those characters appear in
// real band names, and "Earth, Wind & Fire" must not become "Earth".
func artistFolderName(tags json.RawMessage) string {
	artist, albumArtist := readArtistTags(tags)
	if a := safeFSName(albumArtist); a != "" {
		return a
	}
	artist = strings.TrimSpace(artist)
	for _, sep := range []string{" feat.", " feat ", " ft.", " ft ", " featuring "} {
		if i := strings.Index(strings.ToLower(artist), sep); i > 0 {
			artist = artist[:i]
			break
		}
	}
	return safeFSName(artist)
}

// readArtistTags returns (artist/performer, albumartist) from the engine tags.
func readArtistTags(raw json.RawMessage) (artist, albumArtist string) {
	if len(raw) == 0 {
		return "", ""
	}
	var tags map[string]any
	if json.Unmarshal(raw, &tags) != nil {
		return "", ""
	}
	for _, k := range []string{"performer", "artist"} {
		if v, _ := tags[k].(string); strings.TrimSpace(v) != "" {
			artist = v
			break
		}
	}
	albumArtist, _ = tags["albumartist"].(string)
	if strings.TrimSpace(albumArtist) == "" {
		albumArtist, _ = tags["album_artist"].(string)
	}
	return strings.TrimSpace(artist), strings.TrimSpace(albumArtist)
}

// safeFSName makes a string usable as a file or folder name.
//
// It removes only what a filesystem or the UI cannot carry — path separators,
// the Windows-reserved punctuation, and control characters — and keeps
// everything else, including non-ASCII text. The previous version whitelisted
// ASCII letters, which silently emptied any Japanese, Korean, Cyrillic or
// Arabic artist name; those tracks then fell back to the Music/ root (or to
// an empty name) instead of their own folder.
func safeFSName(s string) string {
	var b strings.Builder
	for _, r := range s {
		switch {
		case r < 0x20 || r == 0x7f:
			b.WriteRune(' ') // control char: collapse to a space
		case r == '/' || r == '\\' || r == ':' || r == '*' || r == '?' ||
			r == '"' || r == '<' || r == '>' || r == '|':
			// Reserved on Windows and/or a path separator: dropped.
		default:
			b.WriteRune(r)
		}
	}
	// Collapse runs of spaces, then trim dots and spaces from both ends: a
	// trailing dot or space is not addressable on Windows.
	out := strings.Join(strings.Fields(b.String()), " ")
	out = strings.Trim(out, " .")
	if out == "" {
		return ""
	}
	return out
}

// getOrCreateFolder mirrors the runUpload helper in cmd/teledrive.
func (w *Worker) getOrCreateFolder(ctx context.Context, name string, parentID *string) (*db.Folder, error) {
	f, err := w.db.FindFolderByName(name, parentID)
	if err == nil {
		return f, nil
	}
	folders, err := w.db.ListFolders(parentID)
	if err != nil {
		return nil, err
	}
	lower := strings.ToLower(name)
	for i := range folders {
		if strings.ToLower(folders[i].Name) == lower {
			return &folders[i], nil
		}
	}
	return w.db.CreateFolder(name, parentID)
}

// uniqueName returns name, or "name (2).flac" style when it exists in folder.
func uniqueName(name string, folderID string, d *db.DB) string {
	existing, err := d.FindFileByName(name, &folderID)
	if err != nil || existing == nil {
		return name
	}
	base := strings.TrimSuffix(name, filepath.Ext(name))
	ext := filepath.Ext(name)
	for i := 2; ; i++ {
		cand := fmt.Sprintf("%s (%d)%s", base, i, ext)
		f, err := d.FindFileByName(cand, &folderID)
		if err != nil || f == nil {
			return cand
		}
	}
}

func removeAll(dir string) {
	if dir == "" {
		return
	}
	_ = os.RemoveAll(dir)
}

// runSidecar executes the Python music engine once: full quality-chain
// resolve, streaming download, tag embedding. One process per URL keeps it
// isolated: a hung provider can only kill one job.
func (w *Worker) runSidecar(ctx context.Context, workDir, url string) (*engineResult, error) {
	if err := os.MkdirAll(workDir, 0o755); err != nil {
		return nil, err
	}
	sid, err := os.OpenFile(filepath.Join(workDir, "engine.out"),
		os.O_CREATE|os.O_WRONLY|os.O_APPEND, 0o644)
	if err != nil {
		return nil, err
	}
	defer sid.Close()

	cctx, cancel := context.WithTimeout(ctx, w.cfg.SidecarTimeout)
	defer cancel()

	cmd := exec.CommandContext(cctx, w.cfg.Python, "-I", w.cfg.SidecarPath, url)
	cmd.Dir = w.cfg.EngineRepo
	// ENGINE_REPO: the sidecar adds it to sys.path under -I (isolation).
	cmd.Env = append(os.Environ(),
		"ENGINE_REPO="+w.cfg.EngineRepo,
		"DOWNLOAD_DIR="+workDir,
		"PYTHONUNBUFFERED=1")
	cmd.Stdout = sid
	cmd.Stderr = sid
	if err := cmd.Start(); err != nil {
		return nil, fmt.Errorf("start engine: %w (ENGINE_REPO=%s, python=%s)", err, w.cfg.EngineRepo, w.cfg.Python)
	}
	waitErr := cmd.Wait()

	stdout, _ := os.ReadFile(filepath.Join(workDir, "engine.out"))
	var res engineResult
	if jsonErr := json.Unmarshal(lastLineJSON(stdout), &res); jsonErr != nil {
		if cctx.Err() == context.DeadlineExceeded {
			return nil, fmt.Errorf("engine timed out after %s", w.cfg.SidecarTimeout)
		}
		tail := tail(stdout, 300)
		if waitErr != nil && tail == "" {
			return nil, fmt.Errorf("engine exit: %v", waitErr)
		}
		return nil, fmt.Errorf("engine returned no result (exit=%v): %s", waitErr, tail)
	}
	if waitErr != nil {
		slog.Warn("music: engine exited non-zero with result", "err", waitErr, "ok", res.OK)
	}
	return &res, nil
}

// lastLineJSON finds the last non-empty line that parses as JSON.
func lastLineJSON(stdout []byte) []byte {
	lines := strings.Split(string(stdout), "\n")
	for i := len(lines) - 1; i >= 0; i-- {
		line := strings.TrimSpace(lines[i])
		if line == "" || (line[0] != '{') {
			continue
		}
		if json.Valid([]byte(line)) {
			return []byte(line)
		}
	}
	return nil
}

func tail(b []byte, n int) string {
	s := strings.TrimSpace(string(b))
	if len(s) <= n {
		return s
	}
	return "..." + s[len(s)-n:]
}

// client returns the current Telegram client, or nil when none is linked.
func (w *Worker) client() *telegram.ClientManager {
	if w.mgr == nil {
		return nil
	}
	return w.mgr()
}

// ready reports whether a client exists and has a bound storage channel.
func (w *Worker) ready() bool {
	c := w.client()
	if c == nil {
		return false
	}
	_, _, err := c.StorageChannel()
	return err == nil
}

func boolInt(b bool) int {
	if b {
		return 1
	}
	return 0
}
