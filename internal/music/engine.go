package music

import (
	"context"
	"fmt"
	"log/slog"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"sync"
	"time"
)

// EngineProbe answers "is the Python music engine usable right now?"
// lazily and slowly: the actual check spawns the interpreter, so results
// are computed in the background and the cached value is read on demand
// (status endpoint, submit gate).
type EngineProbe struct {
	cfg    Config
	mu     sync.Mutex
	ready  bool
	why    string
	active bool
	// lastLogged dedupes the periodic probe so a permanently missing
	// interpreter does not write the same line every minute forever. On a
	// hosted platform that buries real errors under noise.
	lastLogged string
}

func NewEngineProbe(cfg Config) *EngineProbe {
	return &EngineProbe{cfg: cfg}
}

// Status returns the last known probe result (may be the zero value until
// Start's first probe completes).
func (p *EngineProbe) Status() (bool, string) {
	p.mu.Lock()
	defer p.mu.Unlock()
	return p.ready, p.why
}

// Start runs the first probe synchronously and then refreshes on a slow
// timer. The first one is synchronous on purpose: start-up prints a banner
// describing engine state, and an asynchronous probe would leave it blank.
// The cost is bounded by the probe's own timeout.
func (p *EngineProbe) Start(ctx context.Context) {
	p.probeNow()
	go func() {
		tick := time.NewTicker(60 * time.Second)
		defer tick.Stop()
		for {
			select {
			case <-ctx.Done():
				return
			case <-tick.C:
				p.probeNow()
			}
		}
	}()
}

func (p *EngineProbe) probeNow() {
	p.mu.Lock()
	if p.active {
		p.mu.Unlock()
		return
	}
	p.active = true
	p.mu.Unlock()

	ready, why := p.doProbe()

	p.mu.Lock()
	p.active = false
	p.ready = ready
	p.why = why
	p.mu.Unlock()
	// Log transitions, not ticks: the same "not ready" every 60s is noise.
	key := "ready"
	if !ready {
		key = why
	}
	if key != p.lastLogged {
		p.lastLogged = key
		if ready {
			slog.Info("music: engine ready")
		} else {
			slog.Warn("music: engine not ready", "why", why, "retry", "every 60s")
		}
	}
}

func (p *EngineProbe) doProbe() (bool, string) {
	if _, err := os.Stat(p.cfg.SidecarPath); err != nil {
		return false, fmt.Sprintf("sidecar not found at %s", p.cfg.SidecarPath)
	}
	if p.cfg.Python != "" {
		if _, err := exec.LookPath(p.cfg.Python); err != nil {
			return false, fmt.Sprintf("python interpreter not found: %s", p.cfg.Python)
		}
	}
	if p.cfg.EngineRepo != "" {
		if st, err := os.Stat(p.cfg.EngineRepo); err != nil || !st.IsDir() {
			return false, fmt.Sprintf("engine repo not found: %s", p.cfg.EngineRepo)
		}
	}
	// Import the engine the same way the sidecar does: catches a broken
	// dependency set (e.g. missing httpx) without running any job.
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer cancel()
	probe := "import sys; sys.path.insert(0, '.'); import bot"
	cmd := exec.CommandContext(ctx, p.pythonBin(), "-I", "-c", probe)
	cmd.Dir = p.cfg.EngineRepo
	out, err := cmd.CombinedOutput()
	if err != nil {
		msg := strings.TrimSpace(string(out))
		if ctx.Err() == context.DeadlineExceeded {
			return false, "engine import timed out (20s)"
		}
		if len(msg) > 240 {
			msg = msg[len(msg)-240:]
		}
		return false, "engine import failed: " + msg
	}
	return true, "ok"
}

func (p *EngineProbe) pythonBin() string {
	if p.cfg.Python != "" {
		return p.cfg.Python
	}
	return "python3"
}

// AuditCredentials reports which optional engine sources have credentials
// configured, by name only — nothing secret is read into memory beyond
// presence, and the repo .env is never copied by this check.
func AuditCredentials(engineRepo string) []string {
	has := func(keys ...string) bool {
		// Env first (server env wins), then the engine repo .env (presence only).
		for _, k := range keys {
			if os.Getenv(k) != "" {
				return true
			}
		}
		env := filepath.Join(engineRepo, ".env")
		b, err := os.ReadFile(env)
		if err != nil {
			return false
		}
		for _, line := range strings.Split(string(b), "\n") {
			line = strings.TrimSpace(line)
			if line == "" || strings.HasPrefix(line, "#") || !strings.Contains(line, "=") {
				continue
			}
			kv := strings.SplitN(line, "=", 2)
			key := strings.TrimSpace(kv[0])
			val := strings.TrimSpace(strings.Trim(kv[1], `"'`))
			for _, k := range keys {
				if key == k && val != "" {
					return true
				}
			}
		}
		return false
	}
	hasFile := func(paths ...string) bool {
		for _, pth := range paths {
			if pth == "" {
				continue
			}
			if !filepath.IsAbs(pth) {
				pth = filepath.Join(engineRepo, pth)
			}
			if _, err := os.Stat(pth); err == nil {
				return true
			}
		}
		return false
	}

	var out []string
	add := func(name string, ok bool) {
		if ok {
			out = append(out, name)
		}
	}
	add("Amazon Music", has("AMZ_COOKIE", "AMZ_COOKIE_FILE") || hasFile(amzCookieFileVal(), "state/amz_cookie.txt"))
	add("Amazon Widevine L3", hasFile(wvdFileVal()))
	add("TIDAL", has("TIDAL_AUTH_JSON"))
	add("Deezer", has("DEEZER_ARL", "DEEZER_AUTH_JSON"))
	add("Qobuz (default instances)", true) // always available, no credential
	add("YouTube (InnerTube)", true)
	if len(out) == 0 {
		out = append(out, "open sources only")
	}
	return out
}

// The engine reads these from its own env/.env; we only mirror the values
// for the presence check, never exposing them.
func wvdFileVal() string       { return envVal("WVD_FILE", "state/cdm/device.wvd") }
func amzCookieFileVal() string { return envVal("AMZ_COOKIE_FILE", "state/amz_cookie.txt") }

func envVal(key, def string) string {
	if v := os.Getenv(key); v != "" {
		return v
	}
	return def
}
