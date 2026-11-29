# 18. Music Autopilot as a Server-Hosted Python Engine Sidecar

We decided to implement the full music downloader as an always-on feature of
`teledrive server` — no new CLI command, no mobile app, no separate daemon —
by running the existing Python music engine (`Downloader`) as an isolated
subprocess ("sidecar") driven by the Go server.

## Context

The engine already resolves and downloads music from a quality-ordered chain
of providers (TIDAL, Qobuz, Amazon, Deezer, Apple/Deezer gateways, open
sources, YouTube). Reimplementing that chain in Go would duplicate hundreds of
provider-specific rules, signing and DRM-adjacent handling. Conversely pushing
Telegram upload, encryption, job state and Web UI into Python would fork the
storage contract that every other TeleDrive surface (web upload, WebDAV,
shares, snapshots) already implements in Go.

## Decision

- **Go owns everything durable**: the SQLite job queue (`music_jobs`), the
  Telegram update fan-out (`telegram.Watcher`), the 24/7 pump loop, the
  zero-knowledge encrypted upload, the Web UI/API, and the lifecycle.
- **Python is a one-shot worker**: `sidecar.py <url>` with
  `python -I` (isolated: no script dir, no `PYTHONPATH`, no cwd hijack), an
  explicit `ENGINE_REPO` on `sys.path`, `cmd.Dir` in the engine checkout so
  its own `.env` is loaded in place. One process per URL: a hung provider can
  only fail one job.
- **Contract**: exactly one JSON object on stdout
  (`ok/error/source/name_hint/tags/track_count/tracks[]`), exit 0 even for
  engine-level failures; the Go worker reads the last JSON line and tails the
  log otherwise.
- **Single event loop**: after `import bot` (which pins the engine's loop), all
  async work runs in ONE coroutine on that loop. Repeated `asyncio.run()`
  closes the loop under cached `httpx` clients and every later request fails
  with "Event loop is closed" — this is the sidecar's most fragile invariant.
- **Upload uses the standard contract verbatim**: the database file ID is
  chosen first, the per-file AES-256-CTR stream key is derived from
  `(SecretKey, fileID)`, every 512 KB part is encrypted at its exact byte
  offset, and the record is committed with `is_encrypted=1`. Music files are
  indistinguishable from any other encrypted upload on read.
- **24/7 semantics**: auto-watch defaults on. A job arriving before an account
  or storage channel is linked is *postponed* (status `queued`,
  `next_attempt_at` + 60 s) instead of downloading gigabytes it cannot upload.
  Three consecutive sidecar-level failures pause Telegram-triggered jobs but
  leave manual submissions working.

## Consequences

- The engine can be upgraded or replaced inside its own checkout without
  touching TeleDrive, and no engine credentials enter this repository.
- Deployments need Python + engine dependencies present; the Web UI surfaces
  engine readiness and which sources are configured (names only, never
  secrets) rather than failing silently.
- A per-URL subprocess pays interpreter startup (~0.1 s) and re-resolves
  metadata each time; acceptable against multi-minute downloads and it buys
  crash isolation.
