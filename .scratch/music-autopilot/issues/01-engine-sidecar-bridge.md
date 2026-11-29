# 01 — Engine sidecar bridge

Status: done
Type: task

## What

`internal/music/sidecar.py`: run the external engine for one URL and emit a
single JSON result on stdout.

## Key decisions

- `python -I` for isolation; `ENGINE_REPO` inserted into `sys.path` explicitly
  because `-I` removes the script dir and ignores `PYTHONPATH`.
- One coroutine on `bot.LOOP`: repeated `asyncio.run()` closes the loop under
  cached httpx clients ("Event loop is closed") and every later download fails.
- Late imports so a broken engine still yields parseable JSON (`ok:false`).
- Tag embedding is best-effort; a tagging failure keeps the untagged file.

## Verified

Real Spotify track → 33 MB FLAC, correctly named and tagged, `ok:true`.
