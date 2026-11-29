package main

import (
	"context"
	"fmt"
	"log/slog"
	"os"
	"strconv"
	"time"

	"teledrive/internal/app"
	"teledrive/internal/db"
	"teledrive/internal/music"
	"teledrive/internal/telegram"
	"teledrive/internal/web"
)

// setupMusic wires the music autopilot into `teledrive server` (the only
// entry point: no extra CLI command, no phone app). It returns nil when the
// feature is disabled, leaving the rest of the server untouched.
func setupMusic(ctx context.Context, cfg *app.Config, database *db.DB,
	mgr func() *telegram.ClientManager, limiter *telegram.SafeLimiter) (*web.MusicAPI, *music.Watcher) {

	mcfg := music.LoadConfig()
	if !mcfg.Enabled {
		slog.Info("music: disabled (no sidecar or TELEDRIVE_MUSIC_ENABLED=0)", "sidecar", mcfg.SidecarPath)
		return nil, nil
	}
	mcfg.SecretKey = cfg.SecretKey

	if err := music.EnsureSchema(database); err != nil {
		fmt.Fprintf(os.Stderr, "music: cannot create job table: %v\n", err)
		return nil, nil
	}
	store := music.NewStore(database)
	// Upgrades: record already-finished jobs in the permanent dedupe tables so
	// discovery never downloads them again.
	store.BackfillSeenFromDone(ctx)

	// A persisted Web UI toggle wins over the env default so restarts keep
	// the operator's last choice.
	if persisted := store.AutoWatchPersistent(); persisted >= 0 {
		mcfg.AutoWatch = persisted == 1
	}

	worker := music.NewWorker(store, database, mgr, limiter, mcfg)

	probe := music.NewEngineProbe(mcfg)
	probe.Start(ctx)

	enqueue := func(ctx context.Context, url, source string) error {
		// The update handler's context dies when it returns; the enqueue is a
		// local SQLite write that must survive that, but never outlive
		// shutdown (hence the parent link via WithoutCancel + a deadline).
		enqCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), 10*time.Second)
		defer cancel()
		_, err := worker.Submit(enqCtx, url, source)
		return err
	}

	watcher := music.NewWatcher(mcfg, enqueue)

	// Discovery: build the library from what the account already has (its whole
	// visible history) and keep polling any seeds. Without it a fresh instance
	// backs up nothing until somebody pastes a link, which is not a 24/7 backup.
	discovery := music.NewDiscovery(mcfg,
		func(ctx context.Context, perChat int) (<-chan string, error) {
			c := mgr()
			if c == nil {
				return nil, fmt.Errorf("Telegram is not linked yet")
			}
			out := make(chan string, 64)
			// Run inside the client's single event loop: the API calls are only
			// valid there, and the sweep must not start a second Run.
			go func() {
				if err := c.Run(ctx, func(runCtx context.Context) error {
					return c.EachText(runCtx, perChat, out)
				}); err != nil && ctx.Err() == nil {
					slog.Warn("music: history sweep ended", "err", err)
				}
			}()
			return out, nil
		},
		func(ctx context.Context, url string) bool { return store.IsBackedUp(ctx, url) },
		enqueue)
	// The sweep must not run before an account (and its storage channel) exists:
	// otherwise it reads an empty dialog list and concludes there is no music.
	discovery.SetReadyCheck(func() bool {
		c := mgr()
		if c == nil {
			return false
		}
		_, _, err := c.StorageChannel()
		return err == nil
	})
	discovery.SetSeedStore(music.DBSeeds{Store: store})
	discovery.Start(ctx)

	worker.Start(ctx)
	go func() {
		// Drop finished job rows after a week so the queue table stays small.
		tick := time.NewTicker(24 * time.Hour)
		defer tick.Stop()
		for {
			select {
			case <-ctx.Done():
				return
			case <-tick.C:
				if n, err := store.CleanupTerminal(ctx, 7*24*time.Hour); err == nil && n > 0 {
					slog.Info("music: cleaned terminal jobs", "rows", n)
				}
			}
		}
	}()

	// Report what is actually usable, not what was configured: a banner
	// claiming the autopilot is on while the probe fails sends an operator
	// looking in the wrong place.
	ready, why := probe.Status()
	if ready {
		fmt.Printf("🎵 Music autopilot: on | auto-watch: %v | engine: %s\n", mcfg.AutoWatch, mcfg.EngineRepo)
		if mcfg.AutoWatch {
			fmt.Println("   Post a Spotify/Deezer/TIDAL/Apple Music/YouTube Music/SoundCloud link in any chat:")
			fmt.Println("   it will be downloaded, tagged, encrypted and uploaded to Music/<Artist>/ automatically.")
		}
	} else {
		fmt.Printf("⚠️  Music autopilot: engine unavailable — links will be queued but not downloaded.\n")
		fmt.Printf("   Reason: %s\n", why)
		fmt.Println("   The dashboard, uploads and streaming are unaffected.")
	}

	// One API built from these exact objects: a second probe (or a second
	// store) would report state it never computed — that is how the status
	// endpoint ended up reporting ready=false with an empty reason.
	return web.NewMusicAPI(
		worker,
		watcher,
		store,
		func() bool { return true },
		probe.Status,
		func() []string { return music.AuditCredentials(mcfg.EngineRepo) },
	).WithDiscovery(discovery), watcher
}

// resolveAppCredentials reads the Telegram app id/hash from the environment,
// falling back to the values the login wizard stored in the database.
func resolveAppCredentials(cfg *app.Config, database *db.DB) (int, string) {
	appID, appHash := cfg.TelegramAppID, cfg.TelegramAppHash
	if appID == 0 {
		if stored, err := database.GetSetting("telegram_app_id"); err == nil && stored != "" {
			appID, _ = strconv.Atoi(stored)
		}
	}
	if appHash == "" {
		if stored, err := database.GetSetting("telegram_app_hash"); err == nil {
			appHash = stored
		}
	}
	return appID, appHash
}

// hasStoredSession reports whether an MTProto session is already linked, so
// start-up can tell "configured but not linked" from "ready to serve files".
func hasStoredSession(database *db.DB) bool {
	s, err := database.GetSetting("telegram_session")
	return err == nil && s != ""
}
