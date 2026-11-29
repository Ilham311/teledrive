# 03 — Chat watcher + job queue

Status: done
Type: task

## What

- `internal/music/watcher.go`: new/edited messages (all dialog kinds) →
  `ExtractURLs` → enqueue. Optional `TELEDRIVE_MUSIC_CHATS` whitelist matching
  the raw id, the Bot-API `-100…` form and the `-chatID` group form.
- `internal/music/store.go`: `music_jobs` table, atomic claim, dedupe,
  postpone/retry (`next_attempt_at`), stats, terminal cleanup, in-place
  migration for databases created before `next_attempt_at`.

## Fixed during review

- Row scanning read 14 columns into 13 destinations (track IDs collided with
  the local-files JSON) — caught by `TestStoreRoundTrip`.
- Whitelist used an arithmetic offset instead of the `-100` string prefix.
