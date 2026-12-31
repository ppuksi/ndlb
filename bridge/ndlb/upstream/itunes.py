"""ndlb upstream/itunes.py — moved verbatim from bridge.py at S2 (plan 1 v2)."""

from __future__ import annotations

import hashlib
import json
import threading
import time
import urllib.error
import urllib.parse
import urllib.request

from ndlb.config import DISCOVER_UA, _ITUNES_TTL, _PODCAST_TTL, log
from ndlb.parsers.misc import _REMIX_WORDS, _alias_accept, _parse_rss_items, _query_words, _remix_plain, _title_hits, norm_title


def _itunes_remixes(title: str, artist: str, limit: int,
                    aliases: set[str] | None = None) -> list[dict]:
    aliases = aliases or {norm_title(artist)}
    term = f"{title} {artist} remix".strip()
    url = "https://itunes.apple.com/search?" + urllib.parse.urlencode(
        {"term": term, "entity": "song", "limit": str(min(max(limit * 4, 25), 50))})
    req = urllib.request.Request(url, headers={"User-Agent": DISCOVER_UA})
    with urllib.request.urlopen(req, timeout=25) as resp:
        payload = json.loads(resp.read().decode() or "{}")
    base = norm_title(title)
    out = []
    for it in payload.get("results") or []:
        if not isinstance(it, dict):
            continue
        name = str(it.get("trackName") or "").strip()
        art = str(it.get("artistName") or "").strip()
        norm_n = norm_title(name)
        plain_n = _remix_plain(name)
        if not name or plain_n == _remix_plain(title):
            continue
        if base not in plain_n and not (len(base) > 8 and base[: max(8, len(base) // 2)] in plain_n):
            continue
        if not _REMIX_WORDS.search(name):
            continue
        if artist and not _alias_accept(art, aliases, name):
            continue
        out.append({"title": name, "artist": art, "album": str(it.get("collectionName") or ""),
                    "cover": str(it.get("artworkUrl100") or "").replace("100x100bb", "300x300bb"),
                    "preview": str(it.get("previewUrl") or ""),
                    "durationMs": int(it.get("trackTimeMillis") or 0), "deezerId": "",
                    "year": (lambda d: d if d.isdigit() else "")(
                        str(it.get("releaseDate") or "")[:4]),
                    "source": "itunes"})
    return out


_PODCAST_CACHE: dict = {}

_PODCAST_LOCK = threading.Lock()


def _podcast_feed_items(feed: dict, force: bool = False) -> list[dict]:
    now = time.time()
    with _PODCAST_LOCK:
        hit = _PODCAST_CACHE.get(feed["id"])
        if hit and not force and now - float(hit[0]) < _PODCAST_TTL:
            return hit[1]
    try:
        req = urllib.request.Request(feed["url"], headers={"User-Agent": DISCOVER_UA})
        with urllib.request.urlopen(req, timeout=20) as resp:
            xml_text = resp.read(2_000_000).decode("utf-8", "replace")
        items = _parse_rss_items(xml_text, feed)
    except Exception as exc:  # noqa: BLE001 - one dead feed must not kill the list
        log.warning("podcast feed %s failed: %s", feed["url"], exc)
        items = hit[1] if hit else []
    with _PODCAST_LOCK:
        _PODCAST_CACHE[feed["id"]] = (now, items)
        if len(_PODCAST_CACHE) > _PODCAST_CACHE_MAX:
            cutoff = time.time() - _PODCAST_TTL
            for k in [k for k, v in _PODCAST_CACHE.items() if float(v[0]) < cutoff]:
                _PODCAST_CACHE.pop(k, None)
    return items


_ITUNES_CACHE: dict = {}

_ITUNES_LOCK = threading.Lock()

_ITUNES_CALL_LOCK = threading.Lock()

_PODCAST_CACHE_MAX = 300

_ITUNES_MIN_INTERVAL = 3.2   # the Search API allows about 20 calls a minute

_ITUNES_LAST = {"at": 0.0}


def _itunes_paced_get(url: str, timeout: float = 20.0) -> dict:
    """One iTunes Search API GET, serialised by the same 3.2 s spacing as every other caller.

    Apple allows about 20 calls a minute: a second caller (the chart preview fill) must queue
    behind the podcast lookup instead of firing its own unpaced bursts (audit ndlb.80 M4)."""
    with _ITUNES_CALL_LOCK:
        wait = _ITUNES_MIN_INTERVAL - (time.time() - float(_ITUNES_LAST["at"]))
        if _ITUNES_LAST["at"] and wait > 0:
            time.sleep(min(wait, _ITUNES_MIN_INTERVAL))
        _ITUNES_LAST["at"] = time.time()
        req = urllib.request.Request(url, headers={"User-Agent": DISCOVER_UA})
        with urllib.request.urlopen(req, timeout=timeout) as resp:
            return json.loads(resp.read().decode("utf-8", "replace") or "{}")


def _itunes_search(q: str, limit: int = 8) -> list[dict]:
    """iTunes Search API podcast lookup (keyless). Cached 6 h per query, paced to 20/min.

    The network call is serialised by _ITUNES_CALL_LOCK so the 3.2 s gap holds between call
    STARTS (concurrent mixed searches cannot stampede the API). A failed lookup is not cached,
    and the feed id falls back to a sha1 of the feed URL so it survives a process restart."""
    key = (q or "").strip().lower()
    with _ITUNES_LOCK:
        hit = _ITUNES_CACHE.get(key)
        if hit and time.time() - hit[0] < _ITUNES_TTL:
            return hit[1]
    with _ITUNES_CALL_LOCK:
        with _ITUNES_LOCK:
            hit = _ITUNES_CACHE.get(key)
            if hit and time.time() - hit[0] < _ITUNES_TTL:
                return hit[1]
            wait = _ITUNES_MIN_INTERVAL - (time.time() - float(_ITUNES_LAST["at"]))
        if _ITUNES_LAST["at"] and wait > 0:
            time.sleep(min(wait, _ITUNES_MIN_INTERVAL))
        _ITUNES_LAST["at"] = time.time()
        url = "https://itunes.apple.com/search?" + urllib.parse.urlencode(
            {"media": "podcast", "term": q, "limit": limit})
        out: list[dict] = []
        ok = False
        try:
            req = urllib.request.Request(url, headers={"User-Agent": DISCOVER_UA})
            with urllib.request.urlopen(req, timeout=20) as resp:
                data = json.loads(resp.read().decode("utf-8", "replace") or "{}")
            ok = True
            for r in data.get("results") or []:
                feed = str(r.get("feedUrl") or "").strip()
                if not feed:
                    continue
                sid = r.get("collectionId") or hashlib.sha1(feed.encode("utf-8", "replace")).hexdigest()[:10]
                out.append({
                    "id": "itunes:%s" % sid,
                    "label": ("%s — %s" % (r.get("artistName") or "", r.get("collectionName") or "")).strip(" —"),
                    "url": feed,
                    "artwork": r.get("artworkUrl600") or r.get("artworkUrl100") or "",
                })
        except Exception as exc:  # noqa: BLE001 - discovery failure must not kill the search
            log.warning("itunes search %r failed: %s", q, exc)
        if ok:
            with _ITUNES_LOCK:
                _ITUNES_CACHE[key] = (time.time(), out)
        return out


def _itunes_mixes(q: str, limit: int = 12, force: bool = False) -> dict:
    """Apple Podcasts discovery engine: iTunes Search -> feedUrl -> the same RSS matcher the
    podcast engine uses. Rows carry source 'itunes' for provenance; the id stays pod:<hash>, so a
    mixed-bag merge dedupes them against the podcast engine's own rows."""
    shows = _itunes_search(q, 8)
    words = _query_words(q)
    scored: list[tuple] = []
    for idx, show in enumerate(shows[:6]):
        feed = {"id": show["id"], "label": show["label"], "url": show["url"]}
        for it in _podcast_feed_items(feed, force=force):
            hits = _title_hits(str(it.get("title") or ""), words)
            if words and hits == 0:
                continue
            row = dict(it)
            row["source"] = "itunes"
            if show.get("artwork"):
                row["thumbnail"] = show["artwork"]
            # hits first, then Apple's own show relevance (idx 0 = best match), then recency
            scored.append((hits, idx, str(it.get("uploadDate") or ""), row))
    scored.sort(key=lambda t: (t[0], -t[1], t[2]), reverse=True)
    seen: set[str] = set()
    items: list[dict] = []
    for _, _, _, it in scored:
        if it["id"] in seen:
            continue
        seen.add(it["id"])
        items.append(it)
        if len(items) >= limit:
            break
    return {"items": items, "query": q, "source": "itunes", "count": len(items),
            "feeds": [s["label"] for s in shows[:6]]}
