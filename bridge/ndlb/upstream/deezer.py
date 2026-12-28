"""ndlb upstream/deezer.py — moved verbatim from bridge.py at S2 (plan 1 v2)."""

from __future__ import annotations

import json
import os
import re
import threading
import time
import urllib.error
import urllib.parse
import urllib.request

from ndlb.cache import _load, _save
from ndlb.config import BridgeError, DISCOVER_UA, STATE_DIR, log
from ndlb.parsers.misc import norm_title


def _deezer_artist_image(name: str) -> str | None:
    """Deezer is keyless and returns an artist picture; exact-name match preferred."""
    if not name:
        return None
    try:
        q = urllib.parse.urlencode({"q": name, "limit": 3})
        req = urllib.request.Request(f"https://api.deezer.com/search/artist?{q}",
                                     headers={"User-Agent": DISCOVER_UA})
        with urllib.request.urlopen(req, timeout=15) as resp:
            payload = json.loads(resp.read().decode() or "{}")
    except Exception as exc:  # noqa: BLE001 - a missing picture is not an error
        log.warning("deezer artist image lookup failed for %r: %s", name, exc)
        return None
    best = None
    for cand in (payload.get("data") or []):
        if not isinstance(cand, dict):
            continue
        if (cand.get("name") or "").strip().lower() == name.strip().lower():
            best = cand
            break
        if best is None:
            best = cand
    if not best:
        return None
    url = best.get("picture_xl") or best.get("picture_big") or best.get("picture_medium")
    return url if isinstance(url, str) and url.startswith("http") else None


_DEEZER_SUFFIX = re.compile(r"(?i)\s+-\s+(Single|EP)\s*$")


def _library_deezer_albums(name: str, raw_titles: dict[str, str]) -> set[str]:
    """A second, MEASURED identity signal for the all-zero tie: the owned title is often
    a single (Ares' "Pimeä onni"), so ask Deezer for its exact artist and use that
    artist's album titles. Bounded to two searches, one artist-album list."""
    for title in list(raw_titles)[:2]:
        try:
            q = urllib.parse.quote(f'track:"{title}" artist:"{name}"')
            payload = _deezer_get(f"/search?q={q}")
        except Exception as exc:  # noqa: BLE001 - evidence is optional
            log.warning("deezer evidence search failed for %r: %s", title, exc)
            continue
        for row in payload.get("data") or []:
            if not isinstance(row, dict):
                continue
            art = row.get("artist") if isinstance(row.get("artist"), dict) else {}
            if str(row.get("title") or "").strip().lower() != title.strip().lower():
                continue
            if str(art.get("name") or "").strip().lower() != name.strip().lower():
                continue
            did = art.get("id")
            if not did:
                continue
            try:
                albums = _deezer_get(f"/artist/{did}/albums?limit=100")
            except Exception as exc:  # noqa: BLE001
                log.warning("deezer evidence albums failed for %s: %s", did, exc)
                continue
            return {norm_title(str(a.get("title") or "")) for a in (albums.get("data") or [])
                    if isinstance(a, dict) and a.get("title")}
    return set()


TOP_CACHE_PATH = os.path.join(STATE_DIR, "top_songs_cache.json")

_TOP_LOCK = threading.Lock()

_TOP_CACHE: dict[str, dict] = {}

_TOP_LOADED = [False]

DEEZER_API = "https://api.deezer.com"


def _top_cache_load() -> None:
    if _TOP_LOADED[0]:
        return
    _TOP_LOADED[0] = True
    raw = _load(TOP_CACHE_PATH, {})
    if isinstance(raw, dict):
        for key, entry in raw.items():
            if isinstance(entry, dict) and isinstance(entry.get("tracks"), list):
                _TOP_CACHE[str(key)] = entry


def _top_cache_save() -> None:
    try:
        with _TOP_LOCK:
            _save(TOP_CACHE_PATH, dict(_TOP_CACHE))
    except OSError as exc:
        log.warning("could not persist the top-songs cache: %s", exc)


def _deezer_get(path: str, timeout: float = 20.0) -> dict:
    req = urllib.request.Request(f"{DEEZER_API}{path}",
                                 headers={"User-Agent": DISCOVER_UA, "Accept": "application/json"})
    with urllib.request.urlopen(req, timeout=timeout) as resp:
        payload = json.loads(resp.read().decode() or "{}")
    if not isinstance(payload, dict):
        raise BridgeError(f"deezer {path}: unexpected response")
    return payload


def _deezer_artist_candidates(name: str) -> list[dict]:
    q = urllib.parse.urlencode({"q": name, "limit": 5})
    payload = _deezer_get(f"/search/artist?{q}")
    return [c for c in (payload.get("data") or [])
            if isinstance(c, dict) and c.get("id") and (c.get("name") or "").strip().lower() == name.strip().lower()]


def _deezer_albums_for(cand_id: str) -> list[dict]:
    try:
        return list(_deezer_get(f"/artist/{cand_id}/albums?limit=100").get("data") or [])
    except Exception as exc:  # noqa: BLE001
        log.warning("deezer albums lookup failed for %s: %s", cand_id, exc)
        return []


def _deezer_track_search(artist: str, title: str) -> dict | None:
    """Deezer search for one track by artist+title: {deezerId, preview, cover, durationMs}."""
    artist = (artist or "").strip()
    title = (title or "").strip()
    if not artist or not title:
        return None
    q = f'artist:"{artist}" track:"{title}"'
    data = _deezer_paced("/search?" + urllib.parse.urlencode({"q": q, "limit": 1}))
    rows = [r for r in (data.get("data") or []) if isinstance(r, dict)]
    if not rows:
        # a plain q without field filters catches odd feed titles ("Artist - Title")
        data = _deezer_paced("/search?" + urllib.parse.urlencode(
            {"q": f"{artist} {title}", "limit": 1}))
        rows = [r for r in (data.get("data") or []) if isinstance(r, dict)]
    if not rows:
        return None
    t = rows[0]
    return {
        "deezerId": str(t.get("id") or ""),
        "preview": str(t.get("preview") or ""),
        "cover": str((t.get("album") or {}).get("cover_medium") or ""),
        "durationMs": int(t.get("duration") or 0) * 1000,
    }


def _deezer_related_artists(deezer_id: str, limit: int = 12) -> list[dict]:
    """Deezer's related-artist list for an artist id (name + id); [] on failure."""
    if not deezer_id:
        return []
    try:
        payload = _deezer_get(f"/artist/{deezer_id}/related?limit={int(limit)}")
    except Exception as exc:  # noqa: BLE001 - the fallback lane must not raise
        log.warning("deezer related for %s failed: %s", deezer_id, exc)
        return []
    out = []
    for it in payload.get("data") or []:
        if isinstance(it, dict) and str(it.get("name") or "").strip():
            out.append({"name": str(it["name"]).strip(), "deezerId": str(it.get("id") or "")})
    return out


_KW_DEEZER_PACE = threading.Lock()

_KW_DEEZER_LAST = [0.0]


def _deezer_chart_track(item: dict) -> dict | None:
    if not isinstance(item, dict):
        return None
    title = str(item.get("title") or item.get("title_short") or "").strip()
    if not title:
        return None
    artist = item.get("artist") if isinstance(item.get("artist"), dict) else {}
    album = item.get("album") if isinstance(item.get("album"), dict) else {}
    return {
        "title": title,
        "artist": str(artist.get("name") or ""),
        "album": str(album.get("title") or ""),
        "cover": str(album.get("cover_medium") or ""),
        "preview": str(item.get("preview") or ""),
        "durationMs": int(item.get("duration") or 0) * 1000,
        "deezerId": str(item.get("id") or ""),
    }


def _deezer_paced(path: str) -> dict:
    """Deezer GET paced across threads (0.14 s spacing = 35.7 req / 5 s, under the 50/5 s quota)."""
    with _KW_DEEZER_PACE:
        wait = max(0.0, _KW_DEEZER_LAST[0] + 0.14 - time.time())
        _KW_DEEZER_LAST[0] = time.time() + wait
    if wait > 0:
        time.sleep(wait)
    return _deezer_get(path)


def _enrich_previews(rows: list[dict], max_calls: int = 60) -> bool:
    """Fill missing preview URLs via /track/<id> (bounded, concurrent, paced). Returns True if any filled."""
    missing = [r for r in rows if not r.get("preview") and r.get("deezerId")][:max_calls]
    if not missing:
        return False
    from concurrent.futures import ThreadPoolExecutor
    filled = [0]

    def _one(row: dict) -> None:
        try:
            det = _deezer_paced(f"/track/{row['deezerId']}")
            pv = str(det.get("preview") or "")
            if pv:
                row["preview"] = pv
                filled[0] += 1
        except Exception:  # noqa: BLE001 - a track without preview stays previewless
            pass

    with ThreadPoolExecutor(max_workers=6) as ex:
        list(ex.map(_one, missing))
    return filled[0] > 0


def _kw_deezer_lookup(artist: str, title: str) -> dict | None:
    """One paced Deezer search for a kworb row -> album/cover/deezerId/preview."""
    try:
        q = urllib.parse.urlencode({"q": f"{artist} {title}", "limit": 1})
        payload = _deezer_paced(f"/search/track?{q}")
        data = payload.get("data") or []
        if not data:
            return None
        row = _deezer_chart_track(data[0])
        if not row:
            return None
        # Loose bidirectional containment is deliberate: chart titles carry mix/version suffixes
        # ("(Extended Mix)") Deezer titles lack. kworb rows drop on no-match (Spotify has 100s of
        # candidates and the preview is the point); Traxsource/Beatport rows are kept even
        # unmatched (the chart itself is the value; they still show label/date/sourceUrl).
        nt = norm_title(row["title"])
        want = norm_title(title)
        if want not in nt and nt not in want:
            return None
        return row
    except Exception:  # noqa: BLE001
        return None
