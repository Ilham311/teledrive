# 05 — Web UI tab + REST API

Status: done
Type: task

## What

`internal/web/handlers_music.go` + `templates/index.html` + `static/app.js`:
authenticated status/jobs/submit/autowatch endpoints, a **Music** tab with
stats, engine readiness and source names, job table polled every 5 s, link
submission, and an auto-watch toggle persisted in settings.

## Notes

`web.NewServer` gained `ServerOption`s (`WithMusicAPI`, `WithLimiter`) so the
signature stays stable and the shared safe-mode limiter is the same instance
the worker paces against.
