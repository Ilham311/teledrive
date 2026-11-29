#!/usr/bin/env python3
"""TeleDrive music engine bridge (run by the Go music worker, one URL per process).

Input:  1st CLI argument = music URL
Env:    DOWNLOAD_DIR  folder to download into (set by the Go worker)
        ENGINE_REPO   engine checkout added to sys.path under -I
Output: ONE JSON object on stdout:
        {"ok": bool, "error": str, "source": str,
         "name_hint": str,
         "tags": {...},                      # title/performer/album/isrc/... (strings/numbers only)
         "track_count": int,
         "tracks":  [ {"path","name","mime","size","kind","quality",
                       "title","artist","album","duration"} ],
         "cleanup": {"files": [paths]}}

Exit code 0 = a result was produced (read the JSON; ok may still be false
with an error message). Non-zero = crashed before a result was produced.

Single-loop rule: the engine pins ONE event loop at `import bot` and every
httpx client it caches binds its transport to the loop that created it. So
all engine async calls are awaited inside ONE coroutine on that very loop —
`asyncio.run()` per call would close the loop under the cached clients and
every later request dies with "Event loop is closed".
"""
from __future__ import annotations

import asyncio
import json
import mimetypes
import os
import sys
import traceback


def _audio_exts() -> tuple:
    try:
        from bot.core.constants import AUDIO_EXTS
        return tuple(AUDIO_EXTS)
    except Exception:
        return ("mp3", "m4a", "ogg", "opus", "wav", "flac", "aac")


_MIME_TABLE = {"flac": "audio/flac", "mp3": "audio/mpeg", "ogg": "audio/ogg",
               "opus": "audio/ogg", "wav": "audio/wav", "m4a": "audio/mp4",
               "aac": "audio/aac", "mp4": "video/mp4", "webm": "video/webm",
               "mkv": "video/x-matroska", "mov": "video/quicktime",
               "jpg": "image/jpeg", "jpeg": "image/jpeg", "png": "image/png"}

_TAG_SKIP = {"lyrics", "synced_lyrics", "cover", "cover_url", "own_cover_url",
             "thumbnail", "thumb", "preview", "audio"}


def _ext(path: str) -> str:
    return os.path.basename(path).rsplit(".", 1)[-1].lower()


def _mime(path: str) -> str:
    ext = _ext(path)
    return _MIME_TABLE.get(ext) or mimetypes.guess_type(path)[0] or "application/octet-stream"


def _is_audio(path: str) -> bool:
    try:
        return _ext(path) in _audio_exts()
    except Exception:
        return _ext(path) in ("mp3", "m4a", "ogg", "opus", "wav", "flac", "aac")


def _result() -> dict:
    return {"ok": False, "error": "", "source": "", "name_hint": "",
            "tags": None, "track_count": 0, "tracks": [],
            "cleanup": {"files": []}}


def _safe_tags(tags) -> dict | None:
    if not isinstance(tags, dict):
        return None
    out = {k: v for k, v in tags.items()
           if k not in _TAG_SKIP and (v is None or isinstance(v, (str, int, float, bool)))}
    return out or None


def _clean_name(name: str, limit: int = 90) -> str:
    """Turn a candidate track name into something usable as a filename.

    When the engine resolves a page instead of a song it returns the page's
    marketing sentence ("With the YouTube Music app, enjoy over 100 million
    songs at your fingertips, plus albums, playlists, …") as the caption, and
    `_media_name` hands that back verbatim. A sentence like that is not a
    title: it is bounded to a readable length at a word boundary and stripped
    of trailing punctuation, so it becomes a filename a person can recognise
    instead of a 200-character paragraph.
    """
    name = " ".join(str(name or "").split())
    if len(name) > limit:
        cut = name[:limit]
        if " " in cut:
            cut = cut[:cut.rindex(" ")]
        name = cut.rstrip(" ,;:-—–")
    return name.strip() or "track"


def _log(msg: str) -> None:
    print(f"td-music: {msg}", file=sys.stderr, flush=True)


async def _name_tracks(items: list[dict], trash: list[str], fallback: str) -> list[tuple]:
    """Give every item a readable filename and return (item, final basename).

    Telegram takes a document's name from its path, so an unnamed file arrives
    as `dl_a1b2c3.flac` and stays that way forever in the cloud. The engine's
    own `_rename_items` names files "Artist - Title", which is right for a chat
    upload but wrong here: files land in Music/<Artist>/, so the artist would
    be repeated on every track.

    So: "01 - Title.flac" for multi-track (album/playlist, where order matters),
    "Title.flac" for a single track. The title is read from the file after
    tagging — the engine just wrote the authoritative one there — through
    mutagen, which is in-process: ffprobe per track would spawn a process per
    song and block the pinned loop for an album's worth of them.
    """
    from bot.core.text import safe_filename

    out: list[tuple] = []
    many = len(items) > 1
    for i, it in enumerate(items):
        path, ext = it["path"], it["ext"]
        title = _title_of(path) if _is_audio(path) else ""
        base = title or os.path.splitext(os.path.basename(path))[0]
        # A provider's temporary name ("dl_a1b2c3") is not a title; prefer the
        # resolved identity over it.
        if not base or base.startswith("dl_"):
            base = fallback
        # The engine already de-duplicates titles for collections; a track
        # number is what makes an album sort correctly, so it leads the name.
        if many:
            base = f"{i + 1:02d} - {base}"
        safe = safe_filename(base, ext, fallback="")
        if safe:
            dst = os.path.join(os.path.dirname(path), safe)
            if dst != path and not os.path.exists(dst):
                try:
                    os.rename(path, dst)
                    it["path"] = dst
                    for j, old in enumerate(trash):
                        if old == path:
                            trash[j] = dst
                except OSError as e:
                    _log(f"rename failed ({path}): {e}")
        out.append((it, os.path.basename(it["path"])))
    return out


def _title_of(path: str) -> str:
    """Read TITLE straight from the file with mutagen.

    Returns "" when the format is unknown or the tag is absent — the caller
    then falls back to the engine's own name.
    """
    try:
        import mutagen

        f = mutagen.File(path)
        if f is None:
            return ""
        tags = f.tags or {}
        # Vorbis comments keep their original case; MP4 uses atom names; ID3
        # returns frames. Cover all three without importing each format.
        for key in ("TITLE", "title", "©nam", "TIT2"):
            try:
                val = tags.get(key)
            except Exception:  # noqa: BLE001 - some tag objects raise on unknown keys
                continue
            if hasattr(val, "text"):  # ID3 frame
                val = val.text
            if isinstance(val, (list, tuple)):
                val = val[0] if val else ""
            text = str(val or "").strip()
            if text:
                return text
    except Exception as e:  # noqa: BLE001 - naming is cosmetic
        _log(f"read title failed ({path}): {type(e).__name__}: {e}")
    return ""


def main() -> int:
    res = _result()
    if len(sys.argv) < 2:
        res["error"] = "usage: sidecar.py <url>"
        print(json.dumps(res, ensure_ascii=False))
        return 0
    url = sys.argv[1]

    try:
        work_dir = os.path.abspath(os.environ.get("DOWNLOAD_DIR")
                                   or os.path.join(os.getcwd(), "downloads"))
        os.makedirs(work_dir, exist_ok=True)
        os.environ["DOWNLOAD_DIR"] = work_dir  # engine reads it once at import

        # `-I` strips the script dir and PYTHONPATH, which is exactly what we
        # want for isolation (no cwd hijack of stdlib modules) — the engine is
        # imported from its own checkout explicitly. ENGINE_REPO is passed by
        # the Go worker (cmd.Dir already points there).
        engine_root = os.environ.get("ENGINE_REPO") or os.getcwd()
        if engine_root not in sys.path:
            sys.path.insert(0, engine_root)

        # Imports are deliberately late: a broken import must still produce a
        # parseable JSON result, not a bare traceback on stdout.
        import bot  # noqa: F401 - installs + pins the single asyncio loop
        from bot.domain.media.download import fetch_media
        from bot.domain.media.meta import audio_meta
        from bot.pipeline.resolve import resolve_media
        from bot.pipeline.result import rotation_reset
        from bot.telegram.sender import (  # noqa: N812
            _media_name, _prepare_items, _tag_items)

        async def run() -> None:
            # Identity (best-effort) for the cloud folder layout Artist/Title.ext
            try:
                from bot.providers.music import music_meta
                meta = await music_meta(url) or {}
                artist = str(meta.get("artist") or meta.get("performer") or "").strip()
                title = str(meta.get("title") or "").strip()
                if artist and title:
                    res["name_hint"] = f"{artist} - {title}"
                elif title:
                    res["name_hint"] = title
            except Exception:  # noqa: BLE001 - identity is never fatal
                pass

            rotation_reset(url)
            data, source = await resolve_media(url)
            if not data:
                res["error"] = (f"no music source found for {url} "
                                f"({source or 'all providers failed'})")
                return

            res["source"] = str(data.get("source") or source or "")
            tags = data.get("tags") or {}
            res["tags"] = _safe_tags(tags)
            res["name_hint"] = res.get("name_hint") or _media_name(data)

            # Collect local files: already-present (collections download
            # eagerly) or our own streaming download for single-track URLs.
            items: list[dict] = []
            for p in (data.get("files") or []):
                if p:
                    items.append({"path": str(p), "ext": _ext(str(p))})
            urls = [u for u in (data.get("urls") or []) if u]
            if urls:
                _log(f"downloading {len(urls)} file(s)...")

                async def one(u: str):
                    try:
                        return await fetch_media(u, kind_hint=data.get("kind_hint") or "audio",
                                                 referer=url)
                    except Exception as e:  # noqa: BLE001
                        _log(f"fetch failed: {type(e).__name__}: {e}")
                        return (None, None)

                for item in await asyncio.gather(*[one(u) for u in urls]):
                    if isinstance(item, tuple) and item[0]:
                        items.append({"path": str(item[0]),
                                      "ext": str(item[1] or _ext(str(item[0])))})

            if not items:
                res["error"] = "engine produced no downloadable files"
                return

            _log(f"{len(items)} file(s) on disk, tagging...")
            trash: list[str] = []
            items, _dropped = await _prepare_items(items, trash)
            if not items:
                res["error"] = "all downloaded files were invalid or over the size limit"
                return

            # Use the engine's own pipeline order — prepare -> tag -> rename —
            # instead of reimplementing it. Two things depend on that order:
            #
            #  * tags_per_track is keyed by the PRE-rename basename, so tagging
            #    after the rename silently falls back to the album-level tag for
            #    every track (that is how albums arrived with one shared tag).
            #  * _tag_items, unlike a bare embed_tags call, also fetches and
            #    embeds the cover art and the lyrics. Calling embed_tags directly
            #    with cover=None is why every upload so far had zero pictures.
            base_name = _clean_name(_media_name(data) or res.get("name_hint") or "track")
            await _tag_items(items, trash, tags, data.get("tags_per_track") or None)

            # TeleDrive files land in Music/<Artist>/, so repeating the artist
            # in the filename ("Raim Laode - iqro'.flac" inside "Raim Laode/")
            # is noise. Name each track after its own title, prefixed with the
            # track number when it belongs to an album — the layout every player
            # and every library tool expects.
            renamed = await _name_tracks(items, trash, base_name)
            res["name_hint"] = base_name

            quality = str(tags.get("quality_note") or data.get("quality_note") or "")
            for it, name in renamed:
                try:
                    size = os.path.getsize(it["path"])
                except OSError:
                    continue
                own = (data.get("tags_per_track") or {}).get(it.get("tag_key") or "") or tags
                # The file on disk is the source of truth after tagging (the
                # engine writes real title/artist there); read them back so the
                # Telegram document carries a playable title/performer too.
                meta = audio_meta(it["path"]) if _is_audio(it["path"]) else {}

                # An audio EXTENSION is not an audio FILE. A URL that resolved to
                # a page rather than a track (an artist page, a marketing page)
                # yields the page's cover image named ".mp3" — uploading that
                # gives the cloud a 5-second "song" that is really a JPEG. Report
                # it as non-audio so the worker uploads it as a plain file and
                # never claims it is playable.
                kind = "audio" if (meta.get("duration") or 0) > 0 and _is_audio(it["path"]) else "other"
                res["tracks"].append({
                    "path": it["path"], "name": name,
                    "mime": _mime(it["path"]) if kind == "audio" else "application/octet-stream",
                    "size": size,
                    "kind": kind,
                    "quality": quality if kind == "audio" else "",
                    "title": str(meta.get("title") or own.get("title") or ""),
                    "artist": str(meta.get("performer") or own.get("performer") or ""),
                    "album": str(own.get("album") or ""),
                    "duration": int(meta.get("duration") or 0)})
                res["cleanup"]["files"].append(it["path"])

            res["track_count"] = len(res["tracks"])
            res["ok"] = bool(res["tracks"])

        # Run on the engine's own pinned loop (never asyncio.run, which would
        # create and close a different loop and break cached httpx clients).
        loop = getattr(bot, "LOOP", None)
        if loop is None:  # older engine without a pinned loop
            asyncio.run(run())
        else:
            loop.run_until_complete(run())

    except SystemExit as e:
        res["error"] = f"engine exited: {e}"
    except Exception:  # noqa: BLE001
        res["error"] = "engine error: " \
            + traceback.format_exc(limit=3).replace("\n", " | ")
        res["error"] = res["error"][-800:]

    # Last line on stdout is the contract; the Go worker reads the last
    # JSON object.
    print(json.dumps(res, ensure_ascii=False), flush=True)
    return 0


if __name__ == "__main__":
    sys.exit(main())
