package music

import (
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"time"
)

// MusicDomains mirrors the engine's music-platform detection
// (Downloader bot/providers/detect.py, key "mu").
var MusicDomains = []string{
	"spotify.com",
	"deezer.com",
	"tidal.com",
	"music.apple.com",
	"itunes.apple.com",
	"music.youtube.com",
	"soundcloud.com",
}

// Config holds the music feature settings (env TELEDRIVE_MUSIC_*).
type Config struct {
	Enabled        bool    // master switch
	AutoWatch      bool    // enqueue music links seen in Telegram chats
	AutoChats      []int64 // whitelisted chat peer IDs; empty = all dialogs
	WorkDir        string  // local scratch root (jobs get job-<id>/ subdirs)
	Python         string
	EngineRepo     string // Downloader repo the engine imports
	SidecarPath    string
	SidecarTimeout time.Duration

	// Discovery: autonomous 24/7 library builder (charts, genres, related
	// artists, plus Telegram chat history sweep and operator seeds).
	AutoDiscover   bool          // autonomously crawl & back up songs 24/7
	QueueBuffer    int           // target queued tracks maintained by crawler
	ChartRefresh   time.Duration // how often charts & playlists are refreshed
	DiscoverTopics []string      // custom playlist/artist search queries
	SweepOnStart   bool          // walk Telegram history once at start-up
	SweepPerChat   int           // messages read per dialog (0 = default 200)
	SeedURLs       []string      // playlists/albums polled periodically
	SeedInterval   time.Duration // how often each seed is re-checked

	// Encrypt controls whether music uploads are AES-CTR encrypted before
	// sending to Telegram. Default is false: encrypted bytes are silent /
	// unplayable inside Telegram's native audio player, whereas plain tagged
	// audio plays natively in BOTH Telegram and the TeleDrive web dashboard.
	Encrypt bool

	// SecretKey is the instance's zero-knowledge master key (app.Config).
	// Set by the server when wiring the worker; never from env.
	SecretKey string
}

// LoadConfig reads TELEDRIVE_MUSIC_* env vars and locates the engine.
func LoadConfig() Config {
	return loadConfig()
}

func loadConfig() Config {
	home, _ := os.UserHomeDir()
	if home == "" {
		home = "."
	}

	workDir := envMusic("TELEDRIVE_MUSIC_DIR", filepath.Join(home, ".teledrive", "music"))
	python := envMusic("TELEDRIVE_MUSIC_PYTHON", "python3")
	repo := envMusic("TELEDRIVE_ENGINE_REPO", filepath.Join(home, "Downloader"))

	timeout := 5 * time.Minute
	if v := envMusic("TELEDRIVE_MUSIC_TIMEOUT", ""); v != "" {
		if d, err := time.ParseDuration(v); err == nil && d > 0 {
			timeout = d
		}
	}

	var chats []int64
	for _, part := range strings.FieldsFunc(envMusic("TELEDRIVE_MUSIC_CHATS", ""),
		func(r rune) bool { return r == ',' || r == ' ' || r == ';' }) {
		if id, err := strconv.ParseInt(part, 10, 64); err == nil {
			chats = append(chats, id)
		}
	}

	sidecar := resolveSidecar(repo)

	// Discovery settings. The sweep is ON by default: an instance whose whole
	// point is a 24/7 backup should start building the library from what the
	// account already has, not sit idle until somebody pastes a link.
	perChat := 200
	if v := envMusic("TELEDRIVE_MUSIC_SWEEP_PER_CHAT", ""); v != "" {
		if n, err := strconv.Atoi(v); err == nil && n > 0 {
			perChat = n
		}
	}
	seedInterval := 6 * time.Hour
	if v := envMusic("TELEDRIVE_MUSIC_SEED_INTERVAL", ""); v != "" {
		if d, err := time.ParseDuration(v); err == nil && d > 0 {
			seedInterval = d
		}
	}
	var seeds []string
	for _, part := range strings.FieldsFunc(envMusic("TELEDRIVE_MUSIC_SEEDS", ""),
		func(r rune) bool { return r == ',' || r == '\n' || r == ';' || r == ' ' }) {
		if part != "" {
			seeds = append(seeds, part)
		}
	}

	queueBuffer := 15
	if v := envMusic("TELEDRIVE_MUSIC_QUEUE_BUFFER", ""); v != "" {
		if n, err := strconv.Atoi(v); err == nil && n > 0 && n <= 200 {
			queueBuffer = n
		}
	}
	chartRefresh := 6 * time.Hour
	if v := envMusic("TELEDRIVE_MUSIC_CHART_REFRESH", ""); v != "" {
		if d, err := time.ParseDuration(v); err == nil && d >= 10*time.Minute {
			chartRefresh = d
		}
	}
	var topics []string
	for _, part := range strings.FieldsFunc(envMusic("TELEDRIVE_MUSIC_TOPICS", ""),
		func(r rune) bool { return r == ',' || r == '\n' || r == ';' }) {
		if t := strings.TrimSpace(part); t != "" {
			topics = append(topics, t)
		}
	}

	return Config{
		Enabled:        envMusic("TELEDRIVE_MUSIC_ENABLED", "1") != "0" && fileExists(sidecar),
		AutoWatch:      envMusic("TELEDRIVE_MUSIC_AUTOWATCH", "1") != "0",
		AutoChats:      chats,
		WorkDir:        workDir,
		Python:         python,
		EngineRepo:     repo,
		SidecarPath:    sidecar,
		SidecarTimeout: timeout,
		AutoDiscover:   envMusic("TELEDRIVE_MUSIC_AUTODISCOVER", "1") != "0",
		QueueBuffer:    queueBuffer,
		ChartRefresh:   chartRefresh,
		DiscoverTopics: topics,
		SweepOnStart:   envMusic("TELEDRIVE_MUSIC_SWEEP", "1") != "0",
		SweepPerChat:   perChat,
		SeedURLs:       seeds,
		SeedInterval:   seedInterval,
		Encrypt:        envMusic("TELEDRIVE_MUSIC_ENCRYPT", "0") == "1",
	}
}

func envMusic(key, def string) string {
	if v := os.Getenv(key); v != "" {
		return v
	}
	return def
}

// resolveSidecar locates sidecar.py: explicit env, repo-internal copy (the
// committed one), or one next to the binary/engine repo.
//
// The result is always absolute: the worker runs the sidecar with
// cmd.Dir = engine repo, so a relative path would resolve inside the engine
// checkout instead of this repository.
func resolveSidecar(repo string) string {
	abs := func(p string) string {
		if a, err := filepath.Abs(p); err == nil {
			return a
		}
		return p
	}
	if v := os.Getenv("TELEDRIVE_MUSIC_SIDECAR"); v != "" {
		return abs(v)
	}
	candidates := []string{
		filepath.Join("internal", "music", "sidecar.py"), // cwd is the repo
		filepath.Join(repo, "sidecar.py"),
	}
	if ex, err := os.Executable(); err == nil {
		exDir := filepath.Dir(ex)
		candidates = append(candidates,
			filepath.Join(exDir, "internal", "music", "sidecar.py"),
			filepath.Join(exDir, "sidecar.py"))
	}
	// Paths relative to the working directory are resolved against whatever
	// cwd the process happens to have: in a container it is /data, which is on
	// a persistent volume, so a stale absolute path must never win.
	if wd, err := os.Getwd(); err == nil {
		candidates = append(candidates, filepath.Join(wd, "internal", "music", "sidecar.py"))
	}
	for _, c := range candidates {
		if st, err := os.Stat(c); err == nil && !st.IsDir() {
			return abs(c)
		}
	}
	// Not found anywhere. Report the binary-relative path, which is the
	// conventional install location and tells an operator where to copy it.
	if ex, err := os.Executable(); err == nil {
		return abs(filepath.Join(filepath.Dir(ex), "internal", "music", "sidecar.py"))
	}
	return abs(filepath.Join("internal", "music", "sidecar.py"))
}

// fileExists reports whether path names a readable regular file.
func fileExists(path string) bool {
	st, err := os.Stat(path)
	return err == nil && !st.IsDir()
}
