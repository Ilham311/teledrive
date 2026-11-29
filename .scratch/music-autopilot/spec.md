# Spec: Music Autopilot (server-only)

## Goal

Fold the full music downloader (`~/Downloader`) into `teledrive server` so that,
once a Telegram account is linked, TeleDrive runs 24/7: a music link posted in
any chat — or pasted into the Web UI — is downloaded at the best available
quality, tagged, encrypted and uploaded into the cloud drive automatically.

Hard constraints (from the request):

- **No CLI surface**: the feature is reachable only through the running server
  (chat auto-watch + Web UI/API). No `teledrive music` command.
- **Server only, no APK**: nothing client-side to install; the browser is the
  only front-end.
- Existing zero-knowledge storage contract must not change.

## Behaviour

1. `teledrive server` boots; if `TELEDRIVE_MUSIC_ENABLED=1` (default) it
   creates the `music_jobs` table and starts the worker pump.
2. A listener registers on `telegram.Watcher` before the MTProto loop starts.
   Every new/edited message (all dialog kinds) is scanned for music-platform
   URLs (`spotify.com`, `deezer.com`, `tidal.com`, `music.apple.com`,
   `itunes.apple.com`, `music.youtube.com`, `soundcloud.com`). Optional
   `TELEDRIVE_MUSIC_CHATS` whitelist.
3. Each URL is deduped against in-flight jobs and queued (`source=telegram`).
   The Web UI/API submits with `source=web`.
4. Worker (single-threaded, sequential):
   - If no storage channel is bound yet → postpone 60 s, retry later.
   - Run the Python sidecar in `<MUSIC_DIR>/job-<id>/` with
     `python -I sidecar.py <url>`.
   - Record title/artist/album, produce tracks on disk.
   - Encrypt each 512 KB part with the per-file AES-256-CTR stream key derived
     from `(SecretKey, fileID)`, upload, commit as a document in the Storage
     Channel, and record the file with `is_encrypted=1` under
     `Music/<Artist>/` (unique names get `(2)`, `(3)` suffixes).
   - Mark `done`, persist track IDs, delete the scratch directory.
5. Status is visible in the Web UI **Music** tab (queue stats, engine readiness,
   configured sources, job list polled every 5 s) and via
   `GET /api/music/status|jobs`, `POST /api/music/submit`,
   `PATCH /api/music/autowatch` (all authenticated).

## Non-goals

- Multi-account pooling, per-user music queues.
- Bundling the engine or its credentials in this repository.
- Transcoding or re-encoding audio; quality comes from the engine's chain.

## Acceptance

- Posting a Spotify/Deezer/TIDAL/Apple/YouTube-Music/SoundCloud link in a chat
  produces a playable, correctly named, tagged file in `Music/<Artist>/` and a
  `done` job row.
- With no Telegram session, the job waits in `queued` (no wasted download) and
  completes on its own once the account is linked.
- `go build ./...` and `go test ./internal/music/` pass on Termux aarch64.
- No new CLI command; Web UI shows the Music tab only when the feature is on.
