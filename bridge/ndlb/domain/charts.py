"""ndlb domain/charts.py — moved verbatim from bridge.py at S3 (plan 1 v2)."""

from __future__ import annotations

import json
import os
import queue
import threading
import time
import urllib.error
import urllib.parse
import urllib.request

from ndlb.cache import _load, _save
from ndlb.config import BridgeError, CHARTS_PLAYLIST_TTL, CHART_GENRES, CHART_WARM_AGE, CHART_WARM_SCAN, CHART_WORK_PACE, STATE_DIR, log
from ndlb.parsers.charts import _beatport_releases, _beatport_tracks, _hardstyle_com_tracks, _traxsource_tracks
from ndlb.parsers.misc import _remix_plain, norm_title
from ndlb.domain.preview import _enrich_chart_previews
from ndlb.store import _db_label, _db_load, _db_store
from ndlb.upstream.deezer import _deezer_chart_track, _deezer_get, _enrich_previews, _kw_deezer_lookup
from ndlb.upstream.lanes import _bf_fetch, _kworb_tracks, _plain_html
from ndlb.upstream.musicdb import _musicdb_warm
from ndlb.upstream.navidrome import _owned_plain_ids, _owned_titles_many


# --- Discover v5: charts, remixes, mixes, previews -------------------------------------------
CHARTS_CACHE_PATH = os.path.join(STATE_DIR, "charts_cache.json")

_CHARTS_LOCK = threading.Lock()

_CHARTS_CACHE: dict[str, dict] = {}

_CHARTS_LOADED = [False]


def _charts_cache_load() -> None:
    if _CHARTS_LOADED[0]:
        return
    _CHARTS_LOADED[0] = True
    raw = _load(CHARTS_CACHE_PATH, {})
    if isinstance(raw, dict):
        for key, entry in raw.items():
            if isinstance(entry, dict):
                _CHARTS_CACHE[str(key)] = entry


def _charts_cache_save() -> None:
    try:
        with _CHARTS_LOCK:
            _save(CHARTS_CACHE_PATH, dict(_CHARTS_CACHE))
    except OSError as exc:
        log.warning("could not persist the charts cache: %s", exc)


def _chart_playlist_for(genre: str, spec: dict, force: bool = False) -> dict:
    """Find (and cache) the best Deezer playlist for '<genre> top 100'."""
    key = f"playlist:{genre}"
    now = time.time()
    with _CHARTS_LOCK:
        _charts_cache_load()
        hit = _CHARTS_CACHE.get(key)
    if not force and isinstance(hit, dict) and now - float(hit.get("at") or 0) < CHARTS_PLAYLIST_TTL and hit.get("id"):
        return hit
    query = str(spec.get("query") or f"{genre} top 100")
    payload = _deezer_get("/search/playlist?q=" + urllib.parse.quote(query) + "&limit=10")
    words = [w for w in norm_title(query).split() if w not in ("top", "100")]
    best = None
    best_score = -1
    for pl in payload.get("data") or []:
        if not isinstance(pl, dict) or not pl.get("id"):
            continue
        title_n = norm_title(str(pl.get("title") or ""))
        if not all(w in title_n for w in words):
            continue
        nb = int(pl.get("nb_tracks") or 0)
        if nb < 40:
            continue
        score = (100 - abs(nb - 100)) + (20 if "top" in title_n and "100" in title_n else 0)
        if score <= best_score:
            continue
        try:
            probe = _deezer_get(f"/playlist/{pl['id']}/tracks?limit=3")
        except Exception:  # noqa: BLE001
            continue
        if not any(str(x.get("preview") or "").strip() for x in (probe.get("data") or [])
                   if isinstance(x, dict)):
            continue  # a playlist without preview URLs is useless for the preview feature
        best_score = score
        best = {"at": now, "id": str(pl["id"]), "title": str(pl.get("title") or "").replace("\n", " "),
                "nbTracks": nb}
    if not best:
        raise BridgeError(f"no Deezer Top-100 playlist found for {genre!r}")
    with _CHARTS_LOCK:
        _CHARTS_CACHE[key] = best
    _charts_cache_save()
    return best


_HISTORY_FILE = os.path.join(STATE_DIR, "chart_history.json")

_HISTORY_DAYS = 30

_HISTORY_LOCK = threading.Lock()

SNAPSHOT_GENRES = ["beatport-top", "beatport-hype", "beatport-hard-dance", "beatport-house",
                   "beatport-techno", "beatport-trance", "beatport-tech-house",
                   "beatport-drum-bass", "beatport-releases-top", "traxsource-top",
                   "traxsource-preorders", "spotify-global", "spotify-finland"]

SNAPSHOT_HOUR, SNAPSHOT_MINUTE = 5, 30

_HISTORY_MEM: list = [None, {"snapshots": {}}]  # [mtime, data]


def _history_load() -> dict:
    try:
        mtime = os.path.getmtime(_HISTORY_FILE)
    except OSError:
        return {"snapshots": {}}
    if _HISTORY_MEM[0] != mtime:
        try:
            with open(_HISTORY_FILE, encoding="utf-8") as fh:
                _HISTORY_MEM[1] = json.load(fh)
            _HISTORY_MEM[0] = mtime
        except Exception:  # noqa: BLE001
            return {"snapshots": {}}
    return _HISTORY_MEM[1]


def _history_save(data: dict) -> None:
    tmp = _HISTORY_FILE + ".tmp"
    with open(tmp, "w", encoding="utf-8") as fh:
        json.dump(data, fh, separators=(",", ":"))
    os.replace(tmp, _HISTORY_FILE)
    try:
        _HISTORY_MEM[0] = os.path.getmtime(_HISTORY_FILE)
        _HISTORY_MEM[1] = data
    except OSError:
        pass


def _record_snapshot(genre: str, source: str, items: list[dict]) -> None:
    """Store today's rank list for a genre (once per day; later refreshes update the same day)."""
    if not items:
        return
    day = time.strftime("%Y-%m-%d", time.localtime())
    rows = [{"rank": int(it.get("rank") or i + 1), "title": str(it.get("title") or ""),
             "artist": str(it.get("artist") or ""), "label": str(it.get("album") or it.get("label") or ""),
             "deezerId": str(it.get("deezerId") or ""), "songId": str(it.get("songId") or ""),
             "owned": bool(it.get("owned")), "cover": str(it.get("cover") or "")}
            for i, it in enumerate(items)]
    with _HISTORY_LOCK:
        try:
            data = _history_load()
            snaps = data.setdefault("snapshots", {})
            existing = ((snaps.get(day) or {}).get(genre) or {}).get("rows")
            if existing == rows:
                return  # identical to what is stored: no rewrite (cached visits are free)
            if existing and len(existing) > len(rows):
                # a 50-row UI fetch must never shrink the nightly 100-row record (phantom "new")
                rows = [r for r in existing]
                # keep the newer rows' rank updates where the keys overlap? no: existing rows win
                return
            snaps.setdefault(day, {})[genre] = {"at": int(time.time()), "source": source,
                                                "rows": rows}
            cutoff = time.strftime("%Y-%m-%d", time.localtime(time.time() - _HISTORY_DAYS * 86400))
            for d in sorted(snaps):
                if d < cutoff:
                    snaps.pop(d, None)
            _history_save(data)
            try:
                _musicdb_warm(sorted({str(r.get("artist") or "").strip() for r in rows} - {""}), 3)
            except Exception:  # noqa: BLE001 - warming must never break a snapshot
                pass
        except Exception:  # noqa: BLE001 - snapshotting must never break a charts response
            log.warning("snapshot write failed for %s", genre, exc_info=True)


def _movers(genre: str, against: str | None = None) -> dict:
    spec = CHART_GENRES.get(genre)
    if not spec:
        raise BridgeError(f"unknown genre {genre!r}")
    data = _history_load().get("snapshots") or {}
    dates = sorted(d for d in data if isinstance(data.get(d), dict) and genre in data[d])
    if len(dates) < 2 and not against:
        return {"genre": genre, "label": spec["label"], "trackedDays": len(dates), "dates": dates,
                "enough": False, "message": "Tracking started " + (dates[-1] if dates else "now")
                + ": movers appear once there is a previous day to compare."}
    cur_day = dates[-1] if dates else None
    if against:
        prev_day = against if against in dates and against != cur_day else next(
            (d for d in reversed(dates) if d < (cur_day or "")), None)
    else:
        prev_day = dates[-2] if len(dates) >= 2 else None
    if not cur_day or not prev_day:
        raise BridgeError("no earlier snapshot to compare against")
    cur = data[cur_day][genre].get("rows") or []
    prev = data[prev_day][genre].get("rows") or []

    def k(r: dict) -> str:
        return f"{norm_title(str(r.get('artist') or ''))}|{norm_title(str(r.get('title') or ''))}"

    prev_rank = {k(r): int(r.get("rank") or 0) for r in prev}
    cur_keys = set()
    items = []
    for r in cur:
        key = k(r)
        cur_keys.add(key)
        now_rank = int(r.get("rank") or 0)
        old_rank = prev_rank.get(key)
        if old_rank is None:
            change = "new"
        else:
            change = old_rank - now_rank
        if change == "new" or change != 0:
            items.append({"rank": now_rank, "prevRank": old_rank, "change": change,
                          "title": r.get("title") or "", "artist": r.get("artist") or "",
                          "label": r.get("label") or "", "cover": r.get("cover") or "",
                          "deezerId": r.get("deezerId") or "", "songId": r.get("songId") or "",
                          "owned": bool(r.get("owned"))})
    items.sort(key=lambda x: (0 if x["change"] == "new" else 1,
                               -(x["change"] if isinstance(x["change"], int) else 0), x["rank"]))
    gone = sum(1 for key in prev_rank if key not in cur_keys)
    return {"genre": genre, "label": spec["label"], "date": cur_day, "against": prev_day,
            "enough": True, "trackedDays": len(dates), "new": sum(1 for x in items if x["change"] == "new"),
            "up": sum(1 for x in items if isinstance(x["change"], int) and x["change"] > 0),
            "down": sum(1 for x in items if isinstance(x["change"], int) and x["change"] < 0),
            "gone": gone, "count": len(items), "items": items}


def _history(genre: str, limit: int = 14) -> dict:
    spec = CHART_GENRES.get(genre)
    if not spec:
        raise BridgeError(f"unknown genre {genre!r}")
    data = _history_load().get("snapshots") or {}
    out = []
    for day in sorted(d for d in data if genre in data[d]):
        entry = data[day][genre]
        rows = entry.get("rows") or []
        out.append({"date": day, "count": len(rows), "at": entry.get("at"),
                    "top": [{"rank": r.get("rank"), "title": r.get("title"),
                             "artist": r.get("artist")} for r in rows[:3]]})
    return {"genre": genre, "label": spec["label"], "days": len(out), "items": out[-limit:]}


def _snapshot_loop() -> None:
    """Nightly refresh of the tracked charts so the snapshot history fills without a browser."""
    while True:
        try:
            lt = time.localtime()
            nxt = time.mktime((lt.tm_year, lt.tm_mon, lt.tm_mday, SNAPSHOT_HOUR,
                               SNAPSHOT_MINUTE, 0, 0, 0, -1))
            if nxt <= time.time():
                nxt += 86400
            time.sleep(max(60.0, nxt - time.time()))
            log.info("chart snapshot run: %d genres", len(SNAPSHOT_GENRES))
            for g in SNAPSHOT_GENRES:
                try:
                    charts(g, limit=100, refresh=True)
                except Exception as exc:  # noqa: BLE001
                    log.warning("snapshot: %s failed: %s", g, exc)
                time.sleep(3)
        except Exception:  # noqa: BLE001
            log.warning("snapshot loop error", exc_info=True)
            time.sleep(300)


def _charts_fetch_raw(genre: str, spec: dict, limit: int, key: str, now: float):
    """Fetch + parse one chart lane. The slow upstream half of charts(); raises BridgeError."""
    playlist = None
    if spec["kind"] == "beatport-releases":
        html_text = _bf_fetch(str(spec["url"]))
        rels = _beatport_releases(html_text, limit)
        if not rels:
            raise BridgeError(f"Beatport returned no releases for {genre!r}")
        # A release row carries no sample of its own (Beatport's release pages embed none
        # either): fill a preview per row from Deezer/iTunes so the row can be auditioned.
        _charts_preview_fill(rels, key, genre)
        raw_items = rels
        source = "beatport-releases"
        with _CHARTS_LOCK:
            _CHARTS_CACHE[key] = {"at": now, "raw": raw_items, "source": source,
                                  "playlist": None}
        _charts_cache_save()
    elif spec["kind"] == "beatport":
        html_text = _bf_fetch(str(spec["url"]))
        bp_rows = _beatport_tracks(html_text, limit)
        if not bp_rows:
            raise BridgeError(f"Beatport returned no rows for {genre!r}")
        from concurrent.futures import ThreadPoolExecutor
        with ThreadPoolExecutor(max_workers=4) as ex:
            lookups = list(ex.map(lambda r: _kw_deezer_lookup(r["artist"], r["title"]), bp_rows))
        enriched = []
        for bp, dz in zip(bp_rows, lookups):
            row = {**bp}
            if dz:
                # the Beatport page's own artwork/sample win; Deezer only fills what is missing
                row["cover"] = row.get("cover") or dz.get("cover") or ""
                row["preview"] = row.get("preview") or dz.get("preview") or ""
                row["deezerId"] = dz.get("deezerId") or ""
                row["album"] = row.get("album") or dz.get("album")
            enriched.append(row)
        _charts_preview_fill(enriched, key, genre)
        raw_items = enriched
        source = "beatport"
        with _CHARTS_LOCK:
            _CHARTS_CACHE[key] = {"at": now, "raw": raw_items, "source": source,
                                  "playlist": None}
        _charts_cache_save()
    elif spec["kind"] == "traxsource":
        html_text = _bf_fetch(str(spec["url"]))
        tx_rows = _traxsource_tracks(html_text, limit)
        if not tx_rows:
            raise BridgeError(f"Traxsource returned no rows for {genre!r}")
        from concurrent.futures import ThreadPoolExecutor
        with ThreadPoolExecutor(max_workers=4) as ex:
            lookups = list(ex.map(lambda r: _kw_deezer_lookup(r["artist"], r["title"]), tx_rows))
        enriched = []
        for tx, dz in zip(tx_rows, lookups):
            row = {**tx}
            if dz:
                row.update({"cover": dz.get("cover") or row.get("cover"),
                            "deezerId": dz.get("deezerId"),
                            "preview": dz.get("preview"),
                            "album": row.get("album") or dz.get("album")})
            enriched.append(row)
        _charts_preview_fill(enriched, key, genre)
        raw_items = enriched
        source = "traxsource"
        with _CHARTS_LOCK:
            _CHARTS_CACHE[key] = {"at": now, "raw": raw_items, "source": source,
                                  "playlist": None}
        _charts_cache_save()
    elif spec["kind"] == "kworb":
        kw_rows = _kworb_tracks(str(spec["url"]), limit)
        if not kw_rows:
            raise BridgeError(f"kworb returned no rows for {genre!r}")
        from concurrent.futures import ThreadPoolExecutor
        enriched = []
        with ThreadPoolExecutor(max_workers=4) as ex:
            lookups = list(ex.map(lambda r: _kw_deezer_lookup(r["artist"], r["title"]), kw_rows))
        for kw, dz in zip(kw_rows, lookups):
            if not dz:
                continue  # no Deezer match -> no preview, skip the row (keeps the list useful)
            enriched.append({**dz, "rank": kw.get("rank") or len(enriched) + 1,
                             "streams": kw.get("streams", 0)})
        raw_items = enriched
        if not raw_items:
            raise BridgeError(f"kworb rows for {genre!r} matched nothing on Deezer")
        source = "kworb-spotify"
        with _CHARTS_LOCK:
            _CHARTS_CACHE[key] = {"at": now, "raw": raw_items, "source": source,
                                  "playlist": None}
        _charts_cache_save()
    elif spec["kind"] == "hardstyle-com":
        html_text = _plain_html(str(spec["url"]))
        hs_rows = _hardstyle_com_tracks(html_text, limit)
        if not hs_rows:
            raise BridgeError(f"hardstyle.com returned no rows for {genre!r}")
        raw_items = hs_rows
        source = "hardstyle-com"
        with _CHARTS_LOCK:
            _CHARTS_CACHE[key] = {"at": now, "raw": raw_items, "source": source,
                                  "playlist": None}
        _charts_cache_save()
    elif spec["kind"] == "chart":
        payload = _deezer_get(f"/chart/{spec['id']}/tracks?limit={limit}")
        source = "deezer-chart"
    else:
        payload = {}
        last_exc: Exception | None = None
        for attempt in (0, 1):
            try:
                playlist = _chart_playlist_for(genre, spec, force=(attempt == 1))
                payload = _deezer_get(f"/playlist/{playlist['id']}/tracks?limit={limit}")
                if payload.get("data"):
                    break
                raise BridgeError("playlist has no tracks")
            except Exception as exc:  # noqa: BLE001
                last_exc = exc
                # a dead/rotated cached playlist must not brick the genre for 7 days
                log.warning("charts: playlist for %s failed (%s) - picking another", genre, exc)
                with _CHARTS_LOCK:
                    _CHARTS_CACHE.pop(f"playlist:{genre}", None)
        else:
            raise BridgeError(f"no usable Deezer playlist for {genre!r}: {last_exc}")
        source = "deezer-playlist"
    if spec["kind"] not in ("kworb", "traxsource", "beatport", "beatport-releases",
                            "hardstyle-com"):
        raw_items = [x for x in (_deezer_chart_track(it) for it in payload.get("data") or []) if x]
        if not raw_items:
            raise BridgeError(f"Deezer returned no tracks for {genre!r}")
        _enrich_previews(raw_items)
        # a Deezer track can exist without a preview (region-locked / not readable): the same
        # generic filler finds a playable copy on Deezer's search or on iTunes, so no row is a
        # dead preview glyph (measured: 10/10 of the hardstyle gaps filled in 2 s)
        _charts_preview_fill(raw_items, key, genre)
        with _CHARTS_LOCK:
            _CHARTS_CACHE[key] = {"at": now, "raw": raw_items, "source": source,
                                  "playlist": playlist}
        _charts_cache_save()
    return list(raw_items or []), str(source or ""), playlist


_CHARTS_WORK_Q: "queue.Queue[str]" = queue.Queue()

_CHARTS_WORK_PENDING: set[str] = set()

_CHARTS_WORK_LOCK = threading.Lock()


def _charts_db_save(genre: str) -> None:
    """Write the in-memory chart entry into the bridge DB (replaces the previous row)."""
    key = f"tracks:{genre}"
    with _CHARTS_LOCK:
        entry = _CHARTS_CACHE.get(key)
    if not isinstance(entry, dict) or not entry.get("raw"):
        return
    try:
        _db_store("chart", genre, _db_label(genre=genre), {
            "at": float(entry.get("at") or time.time()),
            "raw": list(entry.get("raw") or []),
            "source": entry.get("source"),
            "playlist": entry.get("playlist"),
        })
    except Exception as exc:  # noqa: BLE001 - storage must not break the chart
        log.warning("chart db save %s failed: %s", genre, exc)


def _charts_preview_fill(raw_items: list[dict], key: str, genre: str) -> None:
    """Chart preview fill in two stages so a request never waits on the paced iTunes leg.

    Stage 1 (inline, fast): the Deezer legs, paced at 0.14 s per call.
    Stage 2 (background thread): the iTunes leg (3.2 s per call, shared with the podcast
    search), then the cache + DB row are rewritten so the next read already carries it.
    """
    _enrich_chart_previews(raw_items, allow_itunes=False)
    if not any(isinstance(r, dict) and not r.get("preview") for r in raw_items):
        return

    def _itunes_leg() -> None:
        try:
            if not _enrich_chart_previews(raw_items, allow_itunes=True):
                return
            with _CHARTS_LOCK:
                entry = _CHARTS_CACHE.get(key)
                if isinstance(entry, dict):
                    entry["raw"] = raw_items
            _charts_cache_save()
            _charts_db_save(genre)
            log.info("charts: background preview fill finished for %s", genre)
        except Exception as exc:  # noqa: BLE001 - a background fill never breaks a chart
            log.warning("charts: background preview fill failed for %s: %s", genre, exc)

    threading.Thread(target=_itunes_leg, name="chart-preview-%s" % genre, daemon=True).start()


def _charts_load_hit(genre: str) -> dict | None:
    """Chart entry from the memory cache, else the bridge DB row (hydrating the cache)."""
    key = f"tracks:{genre}"
    with _CHARTS_LOCK:
        _charts_cache_load()
        hit = _CHARTS_CACHE.get(key)
    if isinstance(hit, dict) and hit.get("raw"):
        return hit
    try:
        stored = _db_load("chart", genre)
    except Exception as exc:  # noqa: BLE001
        log.warning("chart db load %s failed: %s", genre, exc)
        stored = None
    if stored is not None and isinstance(stored[0], dict) and stored[0].get("raw"):
        payload = stored[0]
        entry = {"at": float(payload.get("at") or stored[1] or 0),
                 "raw": list(payload.get("raw") or []),
                 "source": payload.get("source"),
                 "playlist": payload.get("playlist")}
        with _CHARTS_LOCK:
            _CHARTS_CACHE[key] = entry
        return entry
    return None


def _charts_refresh_async(genre: str) -> None:
    """Queue one chart refresh for the background worker (deduplicated)."""
    with _CHARTS_WORK_LOCK:
        if genre in _CHARTS_WORK_PENDING:
            return
        _CHARTS_WORK_PENDING.add(genre)
    _CHARTS_WORK_Q.put(genre)


def _charts_worker_loop() -> None:
    """One upstream chart render at a time, paced, written to the cache + DB."""
    while True:
        genre = _CHARTS_WORK_Q.get()
        try:
            spec = CHART_GENRES.get(genre)
            if spec is not None:
                _charts_fetch_raw(genre, spec, 100, f"tracks:{genre}", time.time())
                _charts_db_save(genre)
                log.info("charts worker: refreshed %s", genre)
        except Exception as exc:  # noqa: BLE001
            log.warning("charts worker: %s refresh failed: %s", genre, exc)
        finally:
            with _CHARTS_WORK_LOCK:
                _CHARTS_WORK_PENDING.discard(genre)
            time.sleep(CHART_WORK_PACE)


def _charts_db_ensure(genre: str) -> None:
    """Make sure the DB holds the row for a warm in-memory chart (first run, file-only state)."""
    try:
        stored = _db_load("chart", genre)
    except Exception:  # noqa: BLE001
        stored = None
    if stored is None or not isinstance(stored[0], dict) or not stored[0].get("raw"):
        _charts_db_save(genre)


def _charts_warm_loop() -> None:
    """Keep every lane warm: refresh the DB copy hours before a client asks for it."""
    time.sleep(45)   # let the HTTP server and the db worker come up first
    while True:
        try:
            for genre in sorted(CHART_GENRES):
                entry = _charts_load_hit(genre)
                age = (time.time() - float(entry.get("at") or 0)) if entry else 1e18
                if entry and age <= CHART_WARM_AGE:
                    _charts_db_ensure(genre)
                elif age > CHART_WARM_AGE:
                    _charts_refresh_async(genre)
        except Exception as exc:  # noqa: BLE001
            log.warning("charts warm scan failed: %s", exc)
        time.sleep(CHART_WARM_SCAN)


def charts(genre: str, limit: int = 50, refresh: bool = False) -> dict:
    genre = (genre or "all").strip().lower()
    if genre not in CHART_GENRES:
        raise BridgeError(f"unknown genre {genre!r} (known: {', '.join(sorted(CHART_GENRES))})")
    spec = CHART_GENRES[genre]
    limit = max(1, min(int(limit or 50), 100))
    now = time.time()
    key = f"tracks:{genre}"
    with _CHARTS_LOCK:
        _charts_cache_load()
    hit = _charts_load_hit(genre)
    stale_note = ""
    playlist = None
    have = isinstance(hit, dict) and bool(hit.get("raw"))
    if not have and not refresh:
        # Never seen (fresh install / wiped db). The bridge fetches charts in the background;
        # the request only asks for it and says so, so a click never waits on a render.
        _charts_refresh_async(genre)
        return {"genre": genre, "label": spec["label"], "source": None, "playlist": None,
                "items": [], "count": 0, "cached": False, "pending": True,
                "generatedAt": 0,
                "note": "the bridge is fetching this chart in the background"}
    fresh = True
    if have and not refresh:
        # The DB row is the answer. It stays the answer even when it is hours old: the warm loop
        # refreshes every lane twice a day on its own (CHART_WARM_AGE), so there is no per-request
        # staleness to heal. The queue call below is only a safety net if the loop has stalled.
        raw_items = list(hit.get("raw") or [])
        source = hit.get("source")
        if any(not r.get("preview") for r in raw_items) and _enrich_previews(raw_items, max_calls=10):
            with _CHARTS_LOCK:
                if key in _CHARTS_CACHE:
                    _CHARTS_CACHE[key]["raw"] = list(raw_items)
            _charts_cache_save()
        if now - float(hit.get("at") or 0) > CHART_WARM_AGE:
            _charts_refresh_async(genre)
    else:
        try:
            raw_items, source, playlist = _charts_fetch_raw(genre, spec, 100, key, now)
            _charts_db_save(genre)
            fresh = False
        except BridgeError as exc:
            # A refresh that fails (beatport/browserfetch down, playlist rotated) must not take
            # the chart off the screen: serve what the cache holds and say it is the old list.
            if have:
                log.warning("charts %s refresh failed (%s) - serving the cached list", genre, exc)
                raw_items = list(hit.get("raw") or [])
                source = hit.get("source")
                stale_note = str(exc)
            else:
                raise
    owned_map = _owned_titles_many([str(r.get("artist") or "") for r in raw_items[:limit]])
    items = []
    for idx, row in enumerate(raw_items[:limit], 1):
        owned_titles = owned_map.get(str(row.get("artist") or ""), {})
        nt = norm_title(str(row.get("title") or ""))
        artist_name = str(row.get("artist") or "")
        # ownership is bracket-exact (a chart remix is not owned by the plain title) AND the row
        # must carry the songId: an owned row without an id is a dead "In library" badge
        sid = _owned_plain_ids(artist_name).get(_remix_plain(str(row.get("title") or "")), "")
        item = {**row, "rank": row.get("rank") or idx, "owned": bool(sid)}
        if sid:
            item["songId"] = sid
        items.append(item)
    with _CHARTS_LOCK:
        entry = _CHARTS_CACHE.get(key) or {}
        at = int(entry.get("at") or 0)
        pl = entry.get("playlist")
    # snapshot budget is fixed at 100 rows regardless of the caller's limit (the nightly loop
    # records 100; a 50-row UI fetch must not shrink the day and create phantom "new" entries)
    snap_src = raw_items[:100]
    owned_all = owned_map if len(snap_src) <= limit else _owned_titles_many(
        [str(r.get("artist") or "") for r in snap_src])
    snap_rows = []
    for idx, row in enumerate(snap_src, 1):
        artist_name = str(row.get("artist") or "")
        sid_s = _owned_plain_ids(artist_name).get(_remix_plain(str(row.get("title") or "")), "")
        entry = {**row, "rank": row.get("rank") or idx, "owned": bool(sid_s)}
        if sid_s:
            entry["songId"] = sid_s
        snap_rows.append(entry)
    _record_snapshot(genre, source, snap_rows)
    out = {"genre": genre, "label": spec["label"], "source": source, "playlist": pl,
           "items": items, "count": len(items), "cached": fresh, "generatedAt": at}
    if stale_note:
        out["stale"] = True
        out["note"] = f"serving the cached chart ({stale_note})"
    return out


TAG_CHART_ALIASES = {
    "trance": "beatport-trance", "dutch trance": "beatport-trance",
    "uplifting trance": "beatport-trance", "progressive trance": "beatport-trance",
    "vocal trance": "beatport-trance", "hard trance": "beatport-hard-dance",
    "hardstyle": "beatport-hard-dance", "hardcore": "beatport-hard-dance",
    "hard dance": "beatport-hard-dance", "house": "beatport-house",
    "techno": "beatport-techno", "tech house": "beatport-tech-house",
    "drum and bass": "beatport-drum-bass", "drum & bass": "beatport-drum-bass",
}


def _chart_genre_for_tag(tag: str) -> str | None:
    """Bridge's own CHART_GENRES map (TAG_CHART_ALIASES lives in the fork)."""
    key = (tag or "").strip().lower()
    g = TAG_CHART_ALIASES.get(key)
    if g in CHART_GENRES:
        return g
    for name, spec in CHART_GENRES.items():
        if str(spec.get("label") or "").strip().lower() == key:
            return name
    return None


# The genre-lane's curated table (the tag page): a MusicBrainz tag -> the chart lane it shows and
# the wording that lane gets on screen. It lives in the bridge now — the tag page carried it as a
# 26-line client table — and its labels are curated (not the chart's own label): the client draws
# `label` verbatim in the tag page. `tag_aliases` above is the coarser map /genre-hub resolves with.
TAG_LANES: dict[str, tuple[str, str]] = {
    "big room house": ("house", "House"),
    "deep house": ("beatport-house", "Beatport House"),
    "drum and bass": ("beatport-drum-bass", "Beatport Drum & Bass"),
    "dutch trance": ("beatport-trance", "Beatport Trance"),
    "edm": ("dance", "Dance"),
    "electro house": ("electro", "Electro"),
    "electronic": ("electro", "Electro"),
    "happy hardcore": ("hardcore-com", "Hardstyle.com Hardcore Top 100"),
    "hardcore": ("hardcore-com", "Hardstyle.com Hardcore Top 100"),
    "hard dance": ("beatport-hard-dance", "Beatport Hard Dance / Hardcore"),
    "hardstyle": ("hardstyle-com", "Hardstyle.com Top 100"),
    "hard techno": ("beatport-hard-techno", "Beatport Hard Techno"),
    "hard trance": ("beatport-trance", "Beatport Trance"),
    "house": ("house", "House"),
    "melodic house": ("beatport-melodic", "Beatport Melodic House & Techno"),
    "progressive trance": ("trance", "Trance"),
    "psy trance": ("beatport-psy-trance", "Beatport Psy-Trance"),
    "psytrance": ("beatport-psy-trance", "Beatport Psy-Trance"),
    "rawstyle": ("hardstyle-com", "Hardstyle.com Top 100"),
    "tech house": ("beatport-tech-house", "Beatport Tech House"),
    "techno": ("beatport-techno", "Beatport Techno"),
    "trance": ("trance", "Trance"),
    "uplifting trance": ("trance", "Trance"),
    "uptempo hardcore": ("hardcore-com", "Hardstyle.com Hardcore Top 100"),
    "vocal trance": ("trance", "Trance"),
}

# The whole-word half of the tag -> lane resolution, in table order (the hardstyle family is
# checked first: "rawstyle" would otherwise match nothing). Tokens, not substrings - "hard techno"
# must not resolve to the hardcore family.
TAG_LANE_WORDS: tuple[tuple[str, str, tuple[str, ...]], ...] = (
    ("hardstyle-com", "Hardstyle.com Top 100", ("hardstyle", "rawstyle", "rawphoric")),
    (
        "hardcore-com",
        "Hardstyle.com Hardcore Top 100",
        ("gabber", "hardcore", "uptempo", "terror", "speedcore", "frenchcore"),
    ),
)

# `-`, `/`, `&`, `,`, `+` and whitespace all separate a tag into words ("drum-and-bass" ->
# drum, and, bass), the same split the tag page used.
_TAG_SEPARATORS = str.maketrans({char: " " for char in "-/&,+ "})


def _tag_tokens(value: str) -> list[str]:
    return [token for token in (value or "").translate(_TAG_SEPARATORS).strip().lower().split() if token]


def _tag_word_lane(tag: str) -> dict | None:
    tokens = _tag_tokens(tag)
    for genre, label, words in TAG_LANE_WORDS:
        if any(word in tokens for word in words):
            return {"genre": genre, "label": label}
    return None


def resolve_tag_lane(tag: str, similar: list[dict] | None = None) -> dict | None:
    """The chart lane a MusicBrainz tag dives into, or None.

    Three steps, in this order (the tag page did this in the client until v80, when the page
    became a spec: a spec substitutes, it does not compute, so the resolution moved next to the
    tables it reads):

        (a) the curated TAG_LANES hit for the tag as written;
        (b) a whole-word rule over the tag (the hardstyle / hardcore families);
        (c) ONE hop through the hub's similar genres, best lift first, resolved by (a) or (b).

    `via` is the similar genre the lane was borrowed from - it is drawn on screen ("mapped
    through …"), so it is the tag as the hub spelled it, not a normalised copy.
    """
    hit = TAG_LANES.get((tag or "").strip().lower())
    if hit:
        return {"genre": hit[0], "label": hit[1]}
    word = _tag_word_lane(tag)
    if word:
        return word
    for sg in sorted(similar or [], key=lambda item: -(item.get("lift") or 0)):
        name = (sg.get("tag") or "").strip()
        if not name:
            continue
        hit = TAG_LANES.get(name.lower()) or _tag_word_lane(name)
        if hit:
            return {"genre": hit[0], "label": hit[1], "via": sg.get("tag") or name}
    return None


# The picker grouping of the chart list. The desktop client drew these groups itself (an 80-line
# table in charts-page.tsx); a chart that exists in CHART_GENRES but in no group here still shows
# up, appended as a trailing "Bridge" group by the client, so this table only decides the layout
# order and the group names.
CHART_GROUPS: list[tuple[str, str, list[tuple[str, str]]]] = [
    ("tracking", "New & Rising", [("__movers__", "New & Rising")]),
    (
        "deezer",
        "Deezer",
        [
            ("all", "Global Top"),
            ("pop", "Pop"),
            ("rap", "Rap / Hip-Hop"),
            ("rock", "Rock"),
            ("dance", "Dance"),
            ("electro", "Electro"),
            ("rnb", "R&B"),
            ("alternative", "Alternative"),
        ],
    ),
    (
        "edm",
        "EDM Top 100",
        [
            ("hardstyle", "Hardstyle"),
            ("trance", "Trance"),
            ("techno", "Techno"),
            ("tech-house", "Tech House"),
            ("house", "House"),
            ("drum-and-bass", "Drum & Bass"),
            ("dubstep", "Dubstep"),
            ("hardcore", "Hardcore"),
        ],
    ),
    (
        "hardstyle",
        "Hardstyle.com",
        [
            ("hardstyle-com", "Hardstyle Top 100"),
            ("hardcore-com", "Hardcore Top 100"),
        ],
    ),
    (
        "beatport",
        "Beatport",
        [
            ("beatport-top", "Beatport Top 100"),
            ("beatport-releases-top", "Top 100 Releases"),
            ("beatport-hype", "Beatport Hype Top 100"),
            ("beatport-hard-dance", "Hard Dance / Hardcore"),
            ("beatport-hard-techno", "Hard Techno"),
            ("beatport-trance", "Trance"),
            ("beatport-techno", "Techno"),
            ("beatport-tech-house", "Tech House"),
            ("beatport-house", "House"),
            ("beatport-drum-bass", "Drum & Bass"),
            ("beatport-dubstep", "Dubstep"),
            ("beatport-psy-trance", "Psy-Trance"),
            ("beatport-melodic", "Melodic House & Techno"),
        ],
    ),
    (
        "traxsource",
        "Traxsource",
        [
            ("traxsource-top", "Traxsource Top 100"),
            ("traxsource-preorders", "Traxsource Pre-orders"),
        ],
    ),
    (
        "spotify",
        "Spotify",
        [
            ("spotify-global", "Spotify Global"),
            ("spotify-global-weekly", "Spotify Global Weekly"),
            ("spotify-finland", "Spotify Finland"),
            ("spotify-finland-weekly", "Spotify Finland Weekly"),
        ],
    ),
]


def chart_catalog() -> dict:
    """GET /chart-catalog — every chart this bridge serves, its label and the tag aliases.

    The clients used to carry their own copy of the chart list (Tempus' TL_KEYS / TL_LABELS, the
    Feishin chip groups) and their own tag → chart guesses for the genre lane (/genre-hub). Both
    read this instead: a chart added to CHART_GENRES shows up in every client with no client
    change, and `tag_aliases` is the same map /genre-hub resolves a tag with.

    Pure data: no upstream call, so the answer is cheap and always the same while the code runs.
    """
    charts = [
        {
            "key": key,
            "label": str(spec.get("label") or key),
            "kind": str(spec.get("kind") or "chart"),
        }
        for key, spec in CHART_GENRES.items()
    ]
    return {
        "charts": charts,
        "default": "all",
        "groups": [
            {
                "key": gkey,
                "label": glabel,
                "items": [{"key": k, "label": l} for k, l in items],
            }
            for gkey, glabel, items in CHART_GROUPS
        ],
        "tag_lanes": {tag: {"genre": g, "label": l} for tag, (g, l) in TAG_LANES.items()},
        "tag_aliases": dict(TAG_CHART_ALIASES),
    }
