# 04 — Encrypted upload pipeline

Status: done
Type: task

## What

`internal/music/worker.go`: 24/7 pump; sidecar run into
`<MUSIC_DIR>/job-<id>`; then the standard zero-knowledge contract — DB file ID
chosen first, per-file AES-256-CTR key from `(SecretKey, fileID)`, each 512 KB
part encrypted at its exact byte offset, commit, record with `is_encrypted=1`
under `Music/<Artist>/`.

## Notes

- Job is postponed (not failed) while no storage channel is bound, so the
  "24/7 once linked" premise holds without wasting bandwidth.
- Three consecutive sidecar failures pause Telegram-triggered jobs; manual
  submissions keep working.
- Sidecar path is absolutised: `cmd.Dir` is the engine checkout, so a relative
  path would resolve there.
