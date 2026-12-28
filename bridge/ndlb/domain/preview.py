"""ndlb domain/preview.py — moved verbatim from bridge.py at S3 (plan 1 v2)."""

from __future__ import annotations

import hashlib
import json
import re
import secrets
import threading
import time
import urllib.error
import urllib.parse
import urllib.request

from ndlb.config import BridgeError, DISCOVER_UA, NAVIDROME_PASS, NAVIDROME_PREVIEW_PASS, NAVIDROME_PREVIEW_USER, NAVIDROME_URL, NAVIDROME_USER, PREVIEW_CACHE_TTL, _REMIX_PREVIEW_TTL, log
from ndlb.parsers.misc import _remix_plain
from ndlb.upstream.deezer import _deezer_chart_track, _deezer_get, _deezer_track_search


def _latest_song_previews(songs: list[dict], max_calls: int = 12) -> None:
    """Fill preview/deezerId/cover on feed-song rows (bounded Deezer lookups)."""
    done = 0
    for song in songs:
        if done >= max_calls:
            break
        if not isinstance(song, dict) or song.get("preview") or song.get("deezerId"):
            continue
        artist = str(song.get("artist") or "").strip()
        title = str(song.get("title") or "").strip()
        # feed titles often read "Artist - Title": strip the artist part for the lookup
        if artist and title.lower().startswith(artist.lower()):
            title = re.sub(r"^" + re.escape(artist) + r"\s*[-–—]\s*", "", title, flags=re.I)
        if not artist or not title:
            continue
        done += 1
        try:
            hit = _deezer_track_search(artist, title)
        except Exception as exc:  # noqa: BLE001 - a preview miss must not break /latest
            log.warning("latest: deezer search for %r - %r failed: %s", artist, title, exc)
            continue
        if hit:
            song.update({k: v for k, v in hit.items() if v})


_PREVIEW_LOCK = threading.Lock()

_PREVIEW_CALLS: list[float] = []


def library_preview_url(song_id: str, base_url: str | None = None) -> dict:
    """GET /libpreview?id= — Navidrome stream URL (mp3, 64 kbps) for a 30 s own-library preview.
    base_url is NAVIDROME_PUBLIC_URL when set (NAVIDROME_URL is 127.0.0.1 inside the bridge
    container, which a remote player cannot reach); never the request's Host header."""
    song_id = (song_id or "").strip()
    if not re.fullmatch(r"[A-Za-z0-9_-]{4,64}", song_id):
        raise BridgeError(f"{song_id!r} is not a song id")
    # The preview account is all-or-nothing: a half-set pair would pair a user from one account
    # with the password of the other and hand out a stream URL that 403s (cassandra L2).
    preview_user = (NAVIDROME_PREVIEW_USER or "").strip()
    preview_pass = (NAVIDROME_PREVIEW_PASS or "").strip()
    if preview_user or preview_pass:
        if not (preview_user and preview_pass):
            raise BridgeError(
                "NAVIDROME_PREVIEW_USER and NAVIDROME_PREVIEW_PASS must be set together (or both left empty)")
    else:
        preview_user, preview_pass = NAVIDROME_USER, NAVIDROME_PASS
    if not (preview_user and preview_pass):
        raise BridgeError("NAVIDROME_USER / NAVIDROME_PASS are not set")
    salt = secrets.token_hex(8)
    digest = hashlib.md5((preview_pass + salt).encode(), usedforsecurity=False)
    query = urllib.parse.urlencode({
        "u": preview_user, "t": digest.hexdigest(), "s": salt, "v": "1.16.1",
        "c": "navidrome-lidarr-bridge", "f": "json", "id": song_id,
        "format": "mp3", "maxBitRate": "64",
    })
    return {"id": song_id, "url": f"{(base_url or NAVIDROME_URL).rstrip('/')}/rest/stream?{query}"}


_REMIX_PREVIEW_CACHE: dict[tuple[str, str], tuple[float, dict]] = {}


def _remix_preview_fill(ptitle: str, partist: str) -> dict:
    """Find a playable 30 s preview for a preview-less remix row (MusicBrainz / mixlane rows).

    Deezer search first (a deezerId the client can re-mint through /preview), then iTunes
    (stable previewUrl). Exact remix-plain title match; misses are cached too, so a remix
    the providers do not know costs one lookup per month, not one per window open.
    """
    key = (ptitle.strip().lower(), partist.strip().lower())
    hit = _REMIX_PREVIEW_CACHE.get(key)
    if hit and time.time() - hit[0] < _REMIX_PREVIEW_TTL:
        return hit[1]
    want = _remix_plain(ptitle)
    out: dict = {}
    q = f"{ptitle} {partist}".strip()
    if q:
        try:
            payload = _deezer_get("/search/track?q=" + urllib.parse.quote(q) + "&limit=8")
            for item in payload.get("data") or []:
                row = _deezer_chart_track(item)
                if not row or _remix_plain(row.get("title") or "") != want:
                    continue
                if row.get("deezerId") or row.get("preview"):
                    out = {"deezerId": row.get("deezerId") or "",
                           "preview": row.get("preview") or ""}
                    break
        except Exception as exc:  # noqa: BLE001 - a lookup miss is not an error
            log.debug("remix preview deezer lookup failed for %r: %s", ptitle, exc)
    if not out.get("preview"):
        try:
            url = "https://itunes.apple.com/search?" + urllib.parse.urlencode(
                {"term": f"{ptitle} {partist}".strip(), "entity": "song", "limit": "8"})
            req = urllib.request.Request(url, headers={"User-Agent": DISCOVER_UA})
            with urllib.request.urlopen(req, timeout=20) as resp:
                payload = json.loads(resp.read().decode() or "{}")
            for it in payload.get("results") or []:
                if not isinstance(it, dict):
                    continue
                if _remix_plain(str(it.get("trackName") or "")) != want:
                    continue
                prev = str(it.get("previewUrl") or "")
                if prev:
                    out = {**out, "preview": prev}
                    rel = str(it.get("releaseDate") or "")[:4]
                    if not out.get("year") and rel.isdigit():
                        out["year"] = rel
                    break
        except Exception as exc:  # noqa: BLE001
            log.debug("remix preview itunes lookup failed for %r: %s", ptitle, exc)
    _REMIX_PREVIEW_CACHE[key] = (time.time(), out)
    if len(_REMIX_PREVIEW_CACHE) > 400:
        for k, _ in sorted(_REMIX_PREVIEW_CACHE.items(), key=lambda kv: kv[1][0])[:100]:
            _REMIX_PREVIEW_CACHE.pop(k, None)
    return out


def _enrich_remix_previews(items: list[dict]) -> None:
    """At most 8 paced lookups per response: preview-less rows get a preview/deezerId."""
    looked = 0
    for row in items:
        if not isinstance(row, dict) or row.get("preview") or row.get("deezerId"):
            continue
        if looked >= 8:
            break
        looked += 1
        fill = _remix_preview_fill(str(row.get("title") or ""), str(row.get("artist") or ""))
        for k, v in (fill or {}).items():
            if v and not row.get(k):
                row[k] = v


PREVIEW_CACHE_MAX = 512

_PREVIEW_URL_LOCK = threading.Lock()

_PREVIEW_URL_CACHE: dict[str, tuple[float, dict]] = {}


def fresh_preview(deezer_id: str) -> dict:
    """GET /preview?deezerId= — a 30 s Deezer preview URL (Deezer signs them valid ~15 min).

    The answer per Deezer id is held PREVIEW_CACHE_TTL (10 min): long enough that replaying or
    preloading the same row does not hit Deezer again, short enough that the URL is still alive
    when it is served. A fresh id is one Deezer call, exactly as before.
    """
    deezer_id = (deezer_id or "").strip()
    if not deezer_id.isdigit():
        raise BridgeError(f"{deezer_id!r} is not a Deezer track id")
    now = time.time()
    with _PREVIEW_URL_LOCK:
        hit = _PREVIEW_URL_CACHE.get(deezer_id)
        if hit is not None and now - hit[0] < PREVIEW_CACHE_TTL:
            return dict(hit[1])
    det = _deezer_get(f"/track/{deezer_id}")
    out = {"deezerId": deezer_id, "preview": str(det.get("preview") or "")}
    with _PREVIEW_URL_LOCK:
        if len(_PREVIEW_URL_CACHE) >= PREVIEW_CACHE_MAX:
            for key in sorted(_PREVIEW_URL_CACHE, key=lambda k: _PREVIEW_URL_CACHE[k][0])[:128]:
                _PREVIEW_URL_CACHE.pop(key, None)
        _PREVIEW_URL_CACHE[deezer_id] = (now, dict(out))
    return out
