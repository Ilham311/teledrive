package music

import (
	"context"
	"fmt"
	"log/slog"
	"net/url"
	"sync"
	"sync/atomic"
	"time"
)

// Discovery is the 24/7 library builder: it finds music links the account
// already has, instead of waiting for one to be pasted while the process is
// watching.
//
// The reactive path (Watcher) only sees messages that arrive after start-up,
// so a brand-new instance backs up nothing until somebody shares a link. That
// makes the "oh, it runs 24/7" claim hollow on day one. Discovery closes the
// gap from two directions:
//
//   - Telegram sweep: walks the account's dialogs and each dialog's history,
//     collecting every music track link it finds. This is the backlog — every
//     song the user ever sent themselves, saved, or received.
//   - Seeds: track/album/playlist URLs the operator adds explicitly
//     (TELEDRIVE_MUSIC_SEEDS or the dashboard). These are polled periodically,
//     so a playlist that grows over time keeps being backed up.
//
// Both paths feed the same Worker queue as reactive auto-watch, so dedupe,
// retries, upload and tagging are identical.
type Discovery struct {
	cfg     Config
	enqueue func(ctx context.Context, url, source string) error
	// History is supplied by the Telegram layer: it yields every text body the
	// account can see, newest first, without blocking the event loop for long.
	history func(ctx context.Context, perChat int) (<-chan string, error)
	// Skip reports whether a URL is already backed up, so a repeated sweep does
	// not re-download the same song every hour.
	skip func(ctx context.Context, url string) bool

	running atomic.Bool
	seen    map[string]bool // per-process memory: a URL is looked at once
	seenMu  chan struct{}   // serialises seen map access (1-token semaphore)
	// ready reports whether the Telegram account is linked (and its storage
	// channel bound). The sweep waits for it: at boot the account may arrive
	// only after a browser login, and sweeping before that finds no dialogs.
	ready func() bool
	seeds SeedStore
}

// SeedStore persists operator-added sources across restarts.
type SeedStore interface {
	Add(ctx context.Context, url string) error
	List() []string
	Remove(ctx context.Context, url string) error
}

// memSeeds is the in-memory fallback (tests, or when no database is wired).
type memSeeds struct {
	mu   sync.Mutex
	urls []string
}

func (m *memSeeds) Add(_ context.Context, u string) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	for _, e := range m.urls {
		if e == u {
			return nil
		}
	}
	m.urls = append(m.urls, u)
	return nil
}

func (m *memSeeds) List() []string {
	m.mu.Lock()
	defer m.mu.Unlock()
	return append([]string(nil), m.urls...)
}

func (m *memSeeds) Remove(_ context.Context, u string) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	out := m.urls[:0]
	for _, e := range m.urls {
		if e != u {
			out = append(out, e)
		}
	}
	m.urls = out
	return nil
}

// NewDiscovery wires the sweep. history and skip may be nil; the sweep then
// degrades to seeds-only (or attempts every URL, respectively).
func NewDiscovery(cfg Config, history func(context.Context, int) (<-chan string, error),
	skip func(context.Context, string) bool,
	enqueue func(ctx context.Context, url, source string) error) *Discovery {
	d := &Discovery{cfg: cfg, history: history, skip: skip, enqueue: enqueue,
		seen: map[string]bool{}, seenMu: make(chan struct{}, 1), seeds: &memSeeds{}}
	d.seenMu <- struct{}{}
	return d
}

// SetReadyCheck gives Discovery a way to tell whether the account is linked.
func (d *Discovery) SetReadyCheck(fn func() bool) { d.ready = fn }

// SetSeedStore replaces the default in-memory seed list with a persistent one.
func (d *Discovery) SetSeedStore(s SeedStore) {
	if s != nil {
		d.seeds = s
	}
}

// Seed is one operator-supplied source: a playlist, album or a list of tracks.
type Seed struct {
	URL      string `json:"url"`
	Interval string `json:"interval,omitempty"` // optional override, e.g. "6h"
}

// Start runs the initial backlog sweep and then the seed poller. It is safe to
// call once; a second call is ignored while the first is running.
func (d *Discovery) Start(ctx context.Context) {
	if !d.running.CompareAndSwap(false, true) {
		return
	}
	go func() {
		defer d.running.Store(false)
		// Wait for the account before sweeping. A hosted instance boots without
		// a session (the operator links from the dashboard), and a sweep that
		// starts before that finds no dialogs — indistinguishable from "this
		// account has no music", which is exactly the wrong lesson to learn.
		if !d.waitReady(ctx, 30*time.Minute) {
			return
		}
		if d.cfg.SweepOnStart {
			d.sweep(ctx)
		}
		d.pollSeeds(ctx)
	}()
}

// waitReady blocks until the ready check passes or the overall deadline
// expires. A nil check means "assume ready" (tests and seeds-only setups).
func (d *Discovery) waitReady(ctx context.Context, limit time.Duration) bool {
	if d.ready == nil {
		return true
	}
	deadline := time.Now().Add(limit)
	tick := time.NewTicker(15 * time.Second)
	defer tick.Stop()
	for {
		if d.ready() {
			return true
		}
		if time.Now().After(deadline) {
			slog.Info("music: discovery gave up waiting for a linked Telegram account")
			return false
		}
		select {
		case <-ctx.Done():
			return false
		case <-tick.C:
		}
	}
}

// Running reports whether the sweep loop is active (the dashboard shows it).
func (d *Discovery) Running() bool { return d.running.Load() }

// Enqueue seeds one URL through the same path as a pasted link.
func (d *Discovery) Enqueue(ctx context.Context, rawURL, source string) error {
	return d.enqueue(ctx, rawURL, source)
}

// sweep walks the account's whole visible history once.
func (d *Discovery) sweep(ctx context.Context) {
	if d.history == nil {
		return
	}
	slog.Info("music: discovery sweep starting (walking Telegram history)")
	bodyC, err := d.history(ctx, d.cfg.SweepPerChat)
	if err != nil {
		slog.Warn("music: discovery sweep unavailable", "err", err)
		return
	}
	found, queued, skipped := 0, 0, 0
	for body := range bodyC {
		if ctx.Err() != nil {
			return
		}
		for _, u := range ExtractURLs(body) {
			found++
			if !d.markSeen(u) {
				continue
			}
			if d.skip != nil && d.skip(ctx, u) {
				skipped++
				continue
			}
			if err := d.enqueue(ctx, u, "discovery"); err != nil {
				continue
			}
			queued++
			// Pace the enqueue path: a big backlog is thousands of links and
			// the worker can only download one at a time anyway.
			select {
			case <-ctx.Done():
				return
			case <-time.After(200 * time.Millisecond):
			}
		}
	}
	slog.Info("music: discovery sweep finished", "links", found, "queued", queued, "already_backed_up", skipped)
}

// pollSeeds re-checks each seed on its own interval, forever.
func (d *Discovery) pollSeeds(ctx context.Context) {
	type seedState struct {
		url  string
		every time.Duration
		next  time.Time
	}
	var states []seedState
	def := d.cfg.SeedInterval
	if def <= 0 {
		def = 6 * time.Hour
	}
	now := time.Now()
	all := append([]string(nil), d.cfg.SeedURLs...)
	all = append(all, d.seeds.List()...)
	seenSeed := map[string]bool{}
	for _, s := range all {
		if s == "" || seenSeed[s] {
			continue
		}
		seenSeed[s] = true
		states = append(states, seedState{url: s, every: def, next: now})
	}
	if len(states) == 0 {
		return
	}
	slog.Info("music: seed polling active", "seeds", len(states), "default_interval", def)

	tick := time.NewTicker(time.Minute)
	defer tick.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-tick.C:
		}
		now = time.Now()
		for i := range states {
			s := &states[i]
			if now.Before(s.next) {
				continue
			}
			s.next = now.Add(s.every)
			if err := d.enqueue(ctx, s.url, "seed"); err != nil {
				slog.Debug("music: seed enqueue failed", "url", s.url, "err", err)
			}
		}
	}
}

// markSeen records a URL and reports whether it is newly seen this process.
func (d *Discovery) markSeen(u string) bool {
	<-d.seenMu
	defer func() { d.seenMu <- struct{}{} }()
	if d.seen[u] {
		return false
	}
	d.seen[u] = true
	return true
}

// SweepNow runs the history walk immediately, on demand from the dashboard.
// A sweep already in flight is not duplicated.
func (d *Discovery) SweepNow(ctx context.Context) {
	if d.running.Load() || d.history == nil {
		return
	}
	go func() {
		if !d.running.CompareAndSwap(false, true) {
			return
		}
		defer d.running.Store(false)
		d.sweep(ctx)
	}()
}

// AddSeed validates and registers a playlist/album URL to poll, persisting it
// so it survives a restart.
func (d *Discovery) AddSeed(ctx context.Context, rawURL string) error {
	parsed, err := url.Parse(rawURL)
	if err != nil || (parsed.Scheme != "https" && parsed.Scheme != "http") || !IsMusicURL(parsed) {
		return fmt.Errorf("not a supported music URL: %s", rawURL)
	}
	if err := d.seeds.Add(ctx, parsed.String()); err != nil {
		return err
	}
	return nil
}

// Seeds lists the configured seed URLs.
func (d *Discovery) Seeds() []string { return d.seeds.List() }
