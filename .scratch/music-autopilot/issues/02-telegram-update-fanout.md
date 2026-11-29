# 02 — Telegram update fan-out

Status: done
Type: task

## What

`internal/telegram/watch.go`: `Watcher` with named listeners, dispatched
serially in name order from the single `UpdateHandler`. Existing instances
register nothing and behave exactly as before.

## Notes

gotd has no unified update type; batches are `*tg.Updates`,
`*tg.UpdatesCombined` and `*tg.UpdateShort`, and messages hide behind
`MessageClass` needing a `*tg.Message` assertion. Channel posts arrive as
`UpdateNewChannelMessage`, not `UpdateNewChannelPost`.
