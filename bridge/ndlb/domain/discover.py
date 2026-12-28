"""ndlb domain/discover.py — moved verbatim from bridge.py at S3 (plan 1 v2)."""

from __future__ import annotations

import json
import os
import threading
import time
import urllib.error
import urllib.parse
import urllib.request

from ndlb.cache import _load, _save
from ndlb.config import BridgeError, DB_ENABLED, DB_REFRESH_INTERVAL, DB_REFRESH_PACE, DISCOVER_ALGORITHM, DISCOVER_ENABLED, DISCOVER_ERROR_COOLDOWN, DISCOVER_TTL, DISCOVER_WAIT, FETCH_ERRORS, LATEST_TTL, MUSICDB_ENABLED, SIMILAR_SONGS_TTL, STATE_DIR, log
from ndlb.domain.artist import _CREDIT_SPLIT, _credit_base, _deezer_artist_identity, _top_songs_tracks, artist_by_library_id, artist_info, genre, top_songs
from ndlb.domain.missing import missing_albums
from ndlb.domain.mixes import _warm_owned_tracklists, adjacent_artists, all_dj_sets, library_mixes, mixes, recent_additions
from ndlb.domain.preview import _latest_song_previews
from ndlb.domain.remixes import remixes, track_search
from ndlb.domain.shows import show_follow
from ndlb.parsers.misc import _is_mbid, _remix_plain, norm_title
from ndlb.store import _DB_QUEUE, _DB_QUEUED, _DB_QUEUE_LOCK, _db_hot_candidates, _db_key_base, _db_label, _db_load, _db_log_refresh, _db_prune, _db_store
from ndlb.upstream.deezer import _deezer_related_artists
from ndlb.upstream.lanes import _DISCOVER_LOCK, _listenbrainz_similar
from ndlb.upstream.musicbrainz import _mb_artist_by_mbid, _mb_name_candidates
from ndlb.upstream.musicdb import _musicdb_discovery_get, _musicdb_get, _musicdb_similar_items
from ndlb.upstream.navidrome import _nd_artist_id_by_name, _owned_artist_index, _owned_plain_ids, subsonic
from ndlb.upstream.wiki import _kiwix_summary


def _db_refresh_entity(kind: str, key, label: str) -> tuple[bool, str]:
    """Refresh through the SAME upstream function (force). A failure leaves the row."""
    if not DB_ENABLED:
        return False, "db disabled"
    # ok=1 means "data refreshed", not "no exception": compare fetched_at (v10 audit F4)
    before = _db_load(kind, key)
    before_at = float(before[1]) if before else 0.0
    try:
        args = json.loads(label or "{}")
        if not isinstance(args, dict):
            args = {}
    except ValueError:
        args = {}
    try:
        if kind == "artist":
            artist_info(key, refresh=True)
        elif kind == "artist_resolve":
            artist_by_library_id(key, refresh=True)
        elif kind == "top_songs":
            top_songs(args.get("mbid") or "", args.get("name") or "",
                      limit=args.get("limit") or 20, refresh=True)
        elif kind == "remixes":
            remixes(args.get("title") or "", args.get("artist") or "",
                    limit=args.get("limit") or 25, force=True)
        elif kind == "mixes":
            src, _, qkey = _db_key_base(key).partition("|")
            q = args.get("q") or qkey.replace("_", " ")
            mixes(q, limit=args.get("limit") or 12, source=src or "youtube", force=True)
        elif kind == "lib_mixes":
            library_mixes(args.get("artist") or _db_key_base(key), limit=args.get("limit") or 10,
                          force=True)
        elif kind == "search_tracks":
            track_search(args.get("q") or _db_key_base(key), limit=args.get("limit") or 20, force=True)
        elif kind == "genre":
            genre(args.get("tag") or _db_key_base(key), limit=args.get("limit") or 30, refresh=True)
        elif kind == "bio":
            lang, _, title = str(key).partition("|")
            _kiwix_summary(lang, title, force=True)
        elif kind == "missing":
            missing_albums(args.get("artist_id") or str(key), refresh=True)
        elif kind == "dj_sets":
            all_dj_sets(limit=args.get("limit") or 200, force=True)
        elif kind == "recent":
            recent_additions(limit=args.get("limit") or 12, refresh=True)
        elif kind == "shows":
            show_follow(force=True)
        elif kind == "adjacent":
            adjacent_artists(force=True)
        else:
            return False, "unknown kind"
        after = _db_load(kind, key)
        after_at = float(after[1]) if after else 0.0
        if after_at > before_at:
            return True, "forced upstream"
        return False, "forced upstream; fetched_at unchanged (upstream produced no new row)"
    except Exception as exc:  # noqa: BLE001
        return False, (f"{type(exc).__name__}: {exc}")[:200]


def _db_queue_loop() -> None:
    """Single worker: one refresh at a time, paced, never holding the DB lock while waiting."""
    while True:
        time.sleep(1.0)
        try:
            with _DB_QUEUE_LOCK:
                if not _DB_QUEUE:
                    continue
                kind, key, label = _DB_QUEUE.pop(0)
            try:
                ok, detail = _db_refresh_entity(kind, key, label)
                _db_log_refresh(kind, key, ok, detail)
            finally:
                with _DB_QUEUE_LOCK:
                    _DB_QUEUED.discard((kind, key))
            time.sleep(DB_REFRESH_PACE)
        except Exception:  # noqa: BLE001
            log.warning("discover db queue loop error", exc_info=True)
            time.sleep(5)


def _db_refresh_once() -> None:
    for kind, key, label in _db_hot_candidates():
        ok, detail = _db_refresh_entity(kind, key, label)
        _db_log_refresh(kind, key, ok, detail)
        time.sleep(DB_REFRESH_PACE)  # existing MB/Deezer pacing is inside the callers
    try:
        _warm_owned_tracklists()
    except Exception:  # noqa: BLE001 - never let the warm step break the refresh loop
        log.warning("owned tracklist warm step failed", exc_info=True)
    _db_prune()


def _db_refresh_loop() -> None:
    """Daemon from main(): every DB_REFRESH_INTERVAL s, refresh the hot stale rows."""
    while True:
        time.sleep(max(1, DB_REFRESH_INTERVAL))
        try:
            _db_refresh_once()
        except Exception:  # noqa: BLE001
            log.warning("discover db refresh loop error", exc_info=True)


# --- Discover (item 4) -------------------------------------------------------------------
# Similar artists come from ListenBrainz Labs (keyless, 1 req/s, algorithm string = dataset
# version). Results are cached persistently for DISCOVER_TTL seconds with stale-while-revalidate
# and single-flight; provider errors are never cached (short DISCOVER_ERROR_COOLDOWN instead).
DISCOVER_CACHE_PATH = os.path.join(STATE_DIR, "discover_cache.json")

_DISCOVER_CACHE: dict[str, dict] = {}

_DISCOVER_LOADED = [False]

_DISCOVER_INFLIGHT: dict[str, threading.Event] = {}

_DISCOVER_LAST_ERROR: dict[str, tuple[float, str]] = {}


def _discover_load() -> None:
    """Lazy-load the persisted discover cache (caller holds _DISCOVER_LOCK)."""
    if _DISCOVER_LOADED[0]:
        return
    _DISCOVER_LOADED[0] = True
    raw = _load(DISCOVER_CACHE_PATH, {})
    if isinstance(raw, dict):
        for key, entry in raw.items():
            if isinstance(entry, dict) and isinstance(entry.get("rows"), list):
                try:
                    _DISCOVER_CACHE[str(key)] = {"at": float(entry.get("at") or 0),
                                                 "rows": entry["rows"]}
                except (TypeError, ValueError):
                    continue


def _discover_save() -> None:
    try:
        with _DISCOVER_LOCK:
            snapshot = {k: {"at": v["at"], "rows": v["rows"]} for k, v in _DISCOVER_CACHE.items()}
            _save(DISCOVER_CACHE_PATH, snapshot)
    except OSError as exc:
        log.warning("could not persist the discover cache: %s", exc)


def _discover_key(mbid: str) -> str:
    return f"{DISCOVER_ALGORITHM}|{mbid}"


def _discover_get(mbid: str) -> dict:
    """Cache with stale-while-revalidate and single-flight.

    fresh   -> cached rows
    stale   -> stale rows now, refresh in a background thread (one per key)
    missing -> fetch in a background thread, wait up to DISCOVER_WAIT s; a concurrent caller
               waits on the same event; not ready in time -> pending with empty rows (the fetch
               keeps running, the next request finds it cached). Provider errors are not cached:
               they leave a short DISCOVER_ERROR_COOLDOWN marker instead.
    """
    key = _discover_key(mbid)
    now = time.time()
    with _DISCOVER_LOCK:
        _discover_load()
        entry = _DISCOVER_CACHE.get(key)
    if entry is not None and now - entry["at"] < DISCOVER_TTL:
        return {"rows": entry["rows"], "stale": False, "pending": False,
                "generatedAt": int(entry["at"])}
    err = _DISCOVER_LAST_ERROR.get(key)
    if err is not None and now - err[0] < DISCOVER_ERROR_COOLDOWN:
        return {"rows": entry["rows"] if entry else [], "stale": entry is not None,
                "pending": False, "error": err[1],
                "generatedAt": int(entry["at"]) if entry else None}

    def _refresh() -> None:
        try:
            rows = _listenbrainz_similar(mbid)
        except Exception as exc:  # noqa: BLE001 - a provider failure is a cache miss, not a crash
            with _DISCOVER_LOCK:
                _DISCOVER_LAST_ERROR[key] = (time.time(), f"{type(exc).__name__}: {exc}")
                event_done = _DISCOVER_INFLIGHT.pop(key, None)
            log.warning("discover: ListenBrainz lookup failed for %s: %s", mbid, exc)
            if event_done is not None:
                event_done.set()
            return
        with _DISCOVER_LOCK:
            _discover_load()
            _DISCOVER_CACHE[key] = {"at": time.time(), "rows": rows}
            _DISCOVER_LAST_ERROR.pop(key, None)
            event_done = _DISCOVER_INFLIGHT.pop(key, None)
        _discover_save()
        if event_done is not None:
            event_done.set()

    with _DISCOVER_LOCK:
        event = _DISCOVER_INFLIGHT.get(key)
        starter = event is None
        if starter:
            event = threading.Event()
            _DISCOVER_INFLIGHT[key] = event
    if starter:
        threading.Thread(target=_refresh, name=f"discover-{mbid[:8]}", daemon=True).start()
    if entry is not None:
        return {"rows": entry["rows"], "stale": True, "pending": False,
                "generatedAt": int(entry["at"])}
    event.wait(DISCOVER_WAIT)
    with _DISCOVER_LOCK:
        _discover_load()
        entry = _DISCOVER_CACHE.get(key)
    if entry is not None:
        return {"rows": entry["rows"], "stale": False, "pending": False,
                "generatedAt": int(entry["at"])}
    err = _DISCOVER_LAST_ERROR.get(key)
    if err is not None:
        return {"rows": [], "stale": False, "pending": False, "error": err[1]}
    return {"rows": [], "stale": False, "pending": True}


def discover_for_artist(nd_artist_id: str | None = None, refresh: bool = False) -> dict:
    """GET /discover?artist=<nd id> — similar artists (ListenBrainz) mapped onto the library.

    Without an artist id a random owned artist that has a MusicBrainz id is the seed.
    """
    if not DISCOVER_ENABLED:
        raise BridgeError("discover is disabled (DISCOVER_ENABLED=0)")
    if nd_artist_id:
        artist = subsonic("getArtist", id=nd_artist_id).get("artist") or {}
    else:
        import random
        owned_seed = [(m, a) for m, a in _owned_artist_index()["byMbid"].items()
                      if a.get("albumCount")]
        if not owned_seed:
            raise BridgeError("no owned artists with MusicBrainz ids to seed Discover")
        pick_mbid, pick = random.choice(owned_seed)
        artist = {"id": pick["id"], "name": pick["name"], "musicBrainzId": pick_mbid}
    mbid = (artist.get("musicBrainzId") or "").strip().lower()
    if not mbid and artist.get("id"):
        lookup = next((m for m, a in _owned_artist_index()["byMbid"].items()
                       if a.get("id") == artist.get("id")), "")
        mbid = (lookup or "").lower()
    out: dict = {"artist": {"id": artist.get("id"), "name": artist.get("name"),
                            "mbid": mbid if _is_mbid(mbid) else None},
                 "source": "listenbrainz", "algorithm": DISCOVER_ALGORITHM, "similar": []}
    if not _is_mbid(mbid):
        out["error"] = "this artist has no MusicBrainz id in Navidrome"
        return out
    if refresh:
        with _DISCOVER_LOCK:
            _discover_load()
            _DISCOVER_CACHE.pop(_discover_key(mbid), None)
            # a forced refresh also clears the provider-error cooldown, or refresh=1 would just
            # re-answer the recorded error for up to DISCOVER_ERROR_COOLDOWN seconds
            _DISCOVER_LAST_ERROR.pop(_discover_key(mbid), None)
    result = _discover_get(mbid)
    owned = _owned_artist_index()
    rows = []
    for row in result["rows"]:
        by_mbid = owned["byMbid"].get(row["mbid"])
        match = by_mbid or owned["byName"].get((row["name"] or "").strip().lower())
        matched_by = "mbid" if by_mbid else ("name" if match else None)
        rows.append({**row, "owned": bool(match), "artistId": match["id"] if match else None,
                     "albumCount": match["albumCount"] if match else 0, "matchedBy": matched_by})
    out["similar"] = rows
    out["stale"] = bool(result.get("stale"))
    out["pending"] = bool(result.get("pending"))
    out["generatedAt"] = result.get("generatedAt")
    if result.get("error"):
        out["error"] = result["error"]
    return out


def _discover_seed_canonical(artist: dict, mbid: str, canon_name: str) -> dict:
    """The /discover seed: canonical name, and the library artist row when one exists.

    A track credit ("R3hab & Trevor Guthrie") resolves to R3HAB's mbid; the seed must then BE
    R3HAB (name + library id), or Navidrome's top songs / similar artists answer about a
    library artist nobody owns and the page is all empty sections.
    """
    name = (canon_name or "").strip() or str(artist.get("name") or "")
    new_id = str(artist.get("id") or "")
    try:
        owned_hit = _owned_artist_index()["byMbid"].get(mbid)
    except Exception:  # noqa: BLE001 - ownership index is best effort
        owned_hit = None
    if owned_hit and owned_hit.get("id"):
        new_id = str(owned_hit["id"])
        name = str(owned_hit.get("name") or name)
    elif not _is_mbid(str(artist.get("musicBrainzId") or "").strip().lower()):
        nd_id = _nd_artist_id_by_name(name)
        if nd_id:
            new_id = nd_id
    out = {**artist, "name": name}
    if new_id:
        out["id"] = new_id
    return out


def latest_discoveries(limit: int = 12) -> dict:
    """GET /latest — the freshest things the store learned: new artists, new albums, feed tracks.

    Backed by musicdb's /latest (artist.enriched_at, release_group.first_release, feed_item),
    with library ownership merged onto the artists so the strip can show "In library".
    """
    limit = max(1, min(int(limit or 12), 40))
    key = f"v3:{limit}"   # v3: musicdb /latest dedupes albums by (title, artist)
    label = _db_label(limit=limit)
    hit = _db_load("latest", key)
    if hit is not None and isinstance(hit[0], dict) and time.time() - float(hit[1]) < LATEST_TTL:
        out = dict(hit[0])
        out["cached"] = True
        return out
    md = _musicdb_get(f"/latest?limit={limit}")
    if md is None:
        if hit is not None and isinstance(hit[0], dict):
            out = dict(hit[0])
            out["cached"] = True
            out["stale"] = True
            return out
        raise BridgeError("musicdb is not answering /latest")
    try:
        idx = _owned_artist_index()
    except Exception:  # noqa: BLE001 - ownership is a nicety
        idx = {"byMbid": {}, "byName": {}}
    artists = []
    for a in md.get("artists") or []:
        if not isinstance(a, dict):
            continue
        row = dict(a)
        hit_a = idx["byMbid"].get(str(row.get("mbid") or "").lower())
        if not hit_a:
            hit_a = idx["byName"].get(str(row.get("name") or "").strip().lower())
        row["owned"] = bool(hit_a)
        row["artistId"] = hit_a["id"] if hit_a else None
        artists.append(row)
    songs = [dict(s) for s in (md.get("songs") or []) if isinstance(s, dict)]
    try:
        _latest_song_previews(songs)
    except Exception as exc:  # noqa: BLE001
        log.warning("latest: song preview enrichment skipped: %s", exc)
    out = {"artists": artists, "albums": md.get("albums") or [], "songs": songs,
           "cached": False, "generatedAt": int(time.time())}
    _db_store("latest", key, label, out)
    return out


def similar_songs(nd_artist_id: str, limit: int = 20, refresh: bool = False) -> dict:
    """GET /similar-songs?artist=<nd id> — fresh tracks from the seed's neighbours.

    The lane this replaces was Navidrome's getSimilarSongs2, which can only answer with songs
    already in the library: no new music, just the same shelves. This walks the explore engine's
    similar artists (musicdb) and takes their Deezer top tracks, dropping what the library
    already holds, so the list is genuinely new material.
    """
    nd_artist_id = (nd_artist_id or "").strip()
    if not nd_artist_id:
        raise BridgeError("missing 'artist' (Navidrome artist id)")
    limit = max(1, min(int(limit or 20), 40))
    key = f"v1:{nd_artist_id}:{limit}"
    label = _db_label(artist_id=nd_artist_id, limit=limit)
    hit = _db_load("similar_songs", key)
    if hit is not None and isinstance(hit[0], dict) and isinstance(hit[0].get("items"), list):
        if not refresh and time.time() - float(hit[1]) < SIMILAR_SONGS_TTL:
            payload = dict(hit[0])
            payload["items"] = list(payload["items"])[:limit]
            payload["count"] = len(payload["items"])
            payload["cached"] = True
            return payload
    # the same seed resolution /discover uses (Navidrome mbid -> musicdb resolve -> MB name
    # search -> canonical library artist): the legacy discover_for_artist() gave up on any seed
    # whose Navidrome tag carries no MusicBrainz id, so "Similar songs" died on such a seed.
    disc = _discover_from_musicdb(nd_artist_id, False, "balanced", 0, allow_pending=True)
    if not disc:
        disc = discover_for_artist(nd_artist_id)
    seed = disc.get("artist") or {}
    sims = [s for s in (disc.get("similar") or [])
            if isinstance(s, dict) and str(s.get("name") or "").strip()]
    # unowned neighbours first: an owned one mostly contributes songs we already have
    sims.sort(key=lambda s: bool(s.get("owned")))
    if not sims:
        # The explore graph has not caught up with this seed yet (a brand new artist, or the
        # first sight of a pending seed). Deezer's related artists answer the same question
        # well enough to keep the section useful instead of printing an apology.
        seed_name = str(seed.get("name") or "").strip()
        seed_mbid = str(seed.get("mbid") or "").strip().lower() or None
        dz_id, _matched = (None, "")
        if seed_name:
            try:
                dz_id, _matched = _deezer_artist_identity(seed_name, seed_mbid)
            except Exception as exc:  # noqa: BLE001
                log.warning("similar-songs: deezer identity for %r failed: %s", seed_name, exc)
        related = _deezer_related_artists(dz_id or "")
        if related:
            log.info("similar-songs: %r has no explore neighbours yet - using %d Deezer related",
                     seed_name or nd_artist_id, len(related))
            sims = related
    pools: list[list[dict]] = []
    used: list[str] = []
    for s in sims[:10]:
        nm = str(s.get("name") or "").strip()
        mb = str(s.get("mbid") or "").strip().lower() or None
        try:
            tracks, _cached, _dz, _matched = _top_songs_tracks(nm, mb)
        except Exception as exc:  # noqa: BLE001 - one dead neighbour must not kill the list
            log.warning("similar-songs: top tracks for %r failed: %s", nm, exc)
            continue
        try:
            owned = _owned_plain_ids(nm, mb)
        except Exception:  # noqa: BLE001
            owned = {}
        keep = []
        for t in tracks:
            plain = _remix_plain(str(t.get("title") or ""))
            if plain and plain in owned:
                continue
            keep.append({**t, "similarTo": nm, "similarMbid": mb or "",
                         "owned": False, "source": "deezer"})
        if keep:
            pools.append(keep[:6])
            used.append(nm)
        if len(pools) >= 6:
            break
    items: list[dict] = []
    seen: set[str] = set()
    round_i = 0
    while len(items) < limit and pools:
        progressed = False
        for pool in pools:
            if round_i < len(pool):
                progressed = True
                row = pool[round_i]
                k = norm_title(f"{row.get('artist')} {row.get('title')}")
                if not k or k in seen:
                    continue
                seen.add(k)
                items.append(row)
                if len(items) >= limit:
                    break
        if not progressed:
            break
        round_i += 1
    payload = {"artist": seed, "source": "deezer", "via": "musicdb explore",
               "neighbours": used, "items": items, "count": len(items),
               "cached": False, "generatedAt": int(time.time())}
    if items:
        _db_store("similar_songs", key, label, payload)
    return payload


def _discover_from_musicdb(nd_artist_id: str | None, refresh: bool,
                           mode: str, nonce: int, allow_pending: bool = False) -> dict | None:
    """Today's /discover shape from musicdb /similar; None -> the old ListenBrainz path."""
    if not MUSICDB_ENABLED:
        return None
    mode = mode if mode in ("conservative", "balanced", "adventurous") else "balanced"
    if refresh:
        nonce = int(time.time())
    if nd_artist_id:
        try:
            artist = subsonic("getArtist", id=nd_artist_id).get("artist") or {}
        except FETCH_ERRORS:
            return None
    else:
        import random
        owned_seed = [(m, a) for m, a in _owned_artist_index()["byMbid"].items()
                      if a.get("albumCount")]
        if not owned_seed:
            return None
        pick_mbid, pick = random.choice(owned_seed)
        artist = {"id": pick["id"], "name": pick["name"], "musicBrainzId": pick_mbid}
    mbid = (artist.get("musicBrainzId") or "").strip().lower()
    if not mbid and artist.get("id"):
        mbid = next((m for m, a in _owned_artist_index()["byMbid"].items()
                     if a.get("id") == artist.get("id")), "")
    if not _is_mbid(mbid) and artist.get("id"):
        # Navidrome has no MusicBrainz tag on this artist (e.g. Ares, Cosmic Gate): musicdb
        # resolved it from the owned-album evidence, ask the store instead of giving up.
        nd = urllib.parse.quote(str(artist.get("id")), safe="")
        try:
            res = _musicdb_discovery_get("/artist/by-navidrome/" + nd, timeout=2.0)
        except Exception:  # noqa: BLE001
            res = None
        cand = str(((res or {}).get("artist") or {}).get("mbid") or "").strip().lower()
        if _is_mbid(cand):
            mbid = cand
    canon_checked = False
    if not _is_mbid(mbid) and artist.get("name"):
        # A collab / track credit with no MusicBrainz match of its own ("Armin van Buuren &
        # SACHA", "Armin van Buuren presents ..."): resolve the primary credit by name and
        # seed from the canonical library artist when we own it.
        nm = str(artist.get("name") or "").strip()
        for probe in (nm, _credit_base(nm)):
            if not probe:
                continue
            try:
                cands = _mb_name_candidates(probe)
            except FETCH_ERRORS as exc:
                log.warning("discover seed name search failed for %r: %s", probe, exc)
                cands = []
            if cands:
                hit = cands[0]
                mbid = str(hit.get("mbid") or "").strip().lower()
                log.info("discover seed %r -> %s (%s)", nm, mbid, hit.get("name"))
                artist = _discover_seed_canonical(artist, mbid, str(hit.get("name") or nm))
                canon_checked = True
                break
    if not _is_mbid(mbid):
        return None
    # A library artist can carry a credit name but a real MusicBrainz id (tag or by-navidrome
    # resolve, e.g. "R3hab & Trevor Guthrie" -> R3HAB): seed the canonical artist anyway, so
    # Navidrome's top songs and similar artists answer about a page that actually exists.
    nm_now = str(artist.get("name") or "").strip()
    if nm_now and not canon_checked and _CREDIT_SPLIT.search(nm_now):
        try:
            canon = _mb_artist_by_mbid(mbid)
        except FETCH_ERRORS as exc:
            log.warning("discover seed mbid lookup failed for %r: %s", nm_now, exc)
            canon = {}
        if canon.get("name") and norm_title(str(canon["name"])) != norm_title(nm_now):
            artist = _discover_seed_canonical(artist, mbid, str(canon["name"]))
            log.info("discover seed %r -> canonical %r", nm_now, artist.get("name"))
    q = urllib.parse.urlencode({"mbid": mbid, "limit": 25, "mode": mode, "nonce": nonce})
    md = _musicdb_discovery_get("/similar?" + q)
    if md is None:
        return None
    if md.get("pending") or not (md.get("items") or []):
        if not allow_pending:
            return None
        return {"artist": {"id": artist.get("id"), "name": artist.get("name"), "mbid": mbid},
                "source": "musicdb", "algorithm": "explore", "mode": mode, "similar": [],
                "stale": False, "pending": True, "generatedAt": md.get("generatedAt"),
                "note": "the explore graph for this artist is being fetched, try again shortly"}
    similar = []
    for row in _musicdb_similar_items(md):
        reason = row.get("reason") or {}
        similar.append({
            "mbid": row.get("mbid"), "name": row.get("name"), "score": row.get("score"),
            "comment": reason.get("text") if isinstance(reason, dict) else str(reason or ""),
            "owned": row.get("owned"), "artistId": row.get("artistId"),
            "albumCount": row.get("albumCount"), "matchedBy": row.get("matchedBy"),
            "reason": reason, "tier": row.get("tier"), "nbFan": row.get("nbFan"),
            "newRelease": row.get("newRelease"),
        })
    return {"artist": {"id": artist.get("id"), "name": artist.get("name"), "mbid": mbid},
            "source": "musicdb", "algorithm": "explore", "mode": mode,
            "similar": similar, "stale": False, "pending": False,
            "generatedAt": md.get("generatedAt")}
