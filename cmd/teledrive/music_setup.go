package main

import (
	"context"
	"fmt"
	"log/slog"
	"os"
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
	mgr *telegram.ClientManager, limiter *telegram.SafeLimiter) *web.MusicAPI {

	mcfg := music.LoadConfig()
	if !mcfg.Enabled {
		slog.Info("music: disabled (TELEDRIVE_MUSIC_ENABLED=0)")
		return nil
	}
	mcfg.SecretKey = cfg.SecretKey

	if err := music.EnsureSchema(database); err != nil {
		fmt.Fprintf(os.Stderr, "music: cannot create job table: %v\n", err)
		return nil
	}
	store := music.NewStore(database)

	// A persisted Web UI toggle wins over the env default so restarts keep
	// the operator's last choice.
	if persisted := store.AutoWatchPersistent(); persisted >= 0 {
		mcfg.AutoWatch = persisted == 1
	}

	worker := music.NewWorker(store, database, mgr, limiter, mcfg)

	probe := music.NewEngineProbe(mcfg)
	probe.Start(ctx)

	watcher := music.NewWatcher(mcfg, func(ctx context.Context, url, source string) error {
		// The update handler's context dies when it returns; the enqueue is a
		// local SQLite write that must survive that, but never outlive
		// shutdown (hence the parent link via WithoutCancel + a deadline).
		enqCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), 10*time.Second)
		defer cancel()
		_, err := worker.Submit(enqCtx, url, source)
		return err
	})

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

	fmt.Printf("🎵 Music autopilot: on | auto-watch: %v | engine: %s\n", mcfg.AutoWatch, mcfg.EngineRepo)
	if mcfg.AutoWatch {
		fmt.Println("   Post a Spotify/Deezer/TIDAL/Apple Music/YouTube Music/SoundCloud link in any chat:")
		fmt.Println("   it will be downloaded, tagged, encrypted and uploaded to Music/<Artist>/ automatically.")
	}

	return web.NewMusicAPI(
		worker,
		watcher,
		store,
		func() bool { return true },
		probe.Status,
		func() []string { return music.AuditCredentials(mcfg.EngineRepo) },
	)
}

// hasStoredSession reports whether an MTProto session is already linked, so
// start-up can tell "configured but not linked" from "ready to serve files".
func hasStoredSession(database *db.DB) bool {
	s, err := database.GetSetting("telegram_session")
	return err == nil && s != ""
}
