# 06 — Verification and docs

Status: done
Type: task

## What

- `go build ./...` and `go test ./internal/music/` green on Termux aarch64.
- Live server test: dashboard renders the tab, API auth enforced, bad URL
  rejected (400), auto-watch toggle applied and read back, real job submitted
  and — with no Telegram session — correctly postponed rather than downloaded.
- README features + env table, CHANGELOG, CONTEXT glossary, ADR 0018.

## Open

End-to-end upload into a live Storage Channel still needs a linked account;
the encrypt/upload path itself is the same code the web upload handler uses.
