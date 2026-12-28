"""ndlb domain/mixes.py — moved verbatim from bridge.py at S3 (plan 1 v2)."""

from __future__ import annotations

import json
import os
import re
import time
import urllib.error
import urllib.parse
import urllib.request

from ndlb.config import ADJACENT_TTL, BridgeError, DB_REFRESH_PACE, DISCOVER_UA, DJ_SETS_TTL, FETCH_ERRORS, MIXLANE_TOKEN, MIXLANE_URL, MIX_PER_SOURCE, OPENANY_API_KEY, PHONEFETCH_TOKEN, STATE_DIR, TL1001_NEG_TTL, TL1001_TTL, TL_LINE_MISS_TTL, TL_LINE_TTL, TRACKLIST_NEG_TTL, TRACKLIST_TTL, TRACKLIST_WARM_BATCH, log
from ndlb.domain.artist import _deezer_artist_identity
from ndlb.parsers.misc import _query_words, _remix_plain, _title_hits, norm_title
from ndlb.parsers.tracklist import _parse_tracklist, _tl1001_lines, _tl1001_lines_from_html, _tl1001_words, _tl_line_key
from ndlb.store import _LIBMIX_TTL, _db_hit, _db_label, _db_limited_key, _db_load, _db_log_refresh, _db_queue_refresh, _db_stale, _db_store
from ndlb.upstream.deezer import _deezer_related_artists, _kw_deezer_lookup
from ndlb.upstream.itunes import _PODCAST_CACHE, _PODCAST_LOCK, _itunes_mixes, _podcast_feed_items
from ndlb.upstream.lanes import _hearthis_mixes, _house_mixes, _mixcloud_mixes, _mixlane_landed, _nts_mixes, _openany_tracklist, _phonefetch_html, _tl1001_find_url, _youtube_description
from ndlb.upstream.musicdb import _musicdb_library_mixes, _musicdb_mixes
from ndlb.upstream.navidrome import _LIBTRACK_LOCK, _dj_sets_lib_stamp, _mix_album_id, _owned_plain_ids, subsonic


def _warm_owned_tracklists(batch: int | None = None) -> int:
    """Owned DJ sets get their tracklist fetched into the DB ahead of the first click.

    Runs inside the existing DB refresh loop (every DB_REFRESH_INTERVAL s) a couple of sets at
    a time, so the paced 1001Tracklists/description lookups never pile up. A set whose stored
    tracklist is still fresh (TRACKLIST_TTL for a hit, TRACKLIST_NEG_TTL for a miss) is skipped;
    the loop therefore walks the owned shelf once and then only picks up new sets.
    """
    limit = TRACKLIST_WARM_BATCH if batch is None else batch
    if limit <= 0:
        return 0
    try:
        items = all_dj_sets(limit=400).get("items") or []
    except Exception as exc:  # noqa: BLE001 - the shelf itself can be cold
        log.debug("tracklist warm: dj-sets shelf unavailable: %s", exc)
        return 0
    now = time.time()
    done = 0
    for it in items:
        if not isinstance(it, dict):
            continue
        album_id = str(it.get("albumId") or "")
        if not album_id:
            continue
        key = "v4:al:" + album_id
        try:
            hit = _db_load("tracklist", key)
        except Exception:  # noqa: BLE001
            continue
        if hit is not None and isinstance(hit[0], dict):
            ttl = TRACKLIST_TTL if (hit[0].get("lines") or []) else TRACKLIST_NEG_TTL
            if now - float(hit[1]) < ttl:
                continue
        try:
            out = tracklist(album_id=album_id, title=str(it.get("name") or ""),
                            artist=str(it.get("artist") or ""),
                            duration_sec=int(it.get("durationSec") or 0) or 0, refresh=True)
            _db_log_refresh("tracklist", key, True,
                            "owned set: source=%s lines=%d" % (out.get("source"),
                                                               len(out.get("lines") or [])))
            done += 1
            time.sleep(DB_REFRESH_PACE)
        except Exception as exc:  # noqa: BLE001
            log.warning("tracklist warm for album %s failed: %s", album_id, exc)
            _db_log_refresh("tracklist", key, False, str(exc)[:160])
        if done >= limit:
            break
    return done


_LIBMIX_CACHE: dict[str, tuple[float, list[dict]]] = {}

MIX_GENRE_HINTS = ("dj mix", "dj-mix", "mix", "set", "radio show", "podcast")

# --- /lib-mixes scoop: find DJ sets we already own (2026-12-19) -----------------------
_LIBMIX_NAME_RULES = re.compile(
    r"(?i)(year\s?mix|episode|dj\s?set|live\s+(?:at|from)|essential\s+mix|"
    r"radio\s+show|podcast|\bmix\b|b2b|\bset\b)")

_LIBMIX_EXCLUDE = re.compile(r"(?i)unmixed")

# "(Original Mix)", "(Extended Mix)", "(Club Mix)" ... are SINGLE track variants, not DJ sets:
# deadmau5 "Polaris (Original Mix)" landed in the artist's DJ sets because \bmix\b matched it.
_DJMIX_WORDS = re.compile(
    r"(?i)\b(?:dj\s?mix|year\s?mix|essential\s?mix|continuous\s?mix|live\s+(?:at|from)|"
    r"b2b|radio\s+show|podcast|episode)\b")


def _strip_variant_parens(name: str) -> str:
    """Drop bracketed track-variant notes ("(Original Mix)", "(Extended Mix)") but keep a DJ
    mix note ("(Yearmix 2005)", "(Essential Mix)") so the name rules still see it."""

    def repl(m: re.Match) -> str:
        body = m.group(1)
        if _DJMIX_WORDS.search(body):
            return m.group(0)
        if re.search(r"(?i)\b(?:mix|edit|remix|version|rework|bootleg|vip)\b", body):
            return " "
        return m.group(0)

    return re.sub(r"\(([^()]*)\)", repl, name)


def _libmix_why(al: dict, full: dict, genres: str) -> str | None:
    """Rule 1 genre hint, rule 2 name pattern, rule 3 continuous-mix shape, else None."""
    if any(h in genres for h in MIX_GENRE_HINTS):
        return "genre"
    nm = str(al.get("name") or "")
    if _LIBMIX_EXCLUDE.search(nm):
        return None
    if _LIBMIX_NAME_RULES.search(_strip_variant_parens(nm)):
        return "name"
    try:
        sc = int(al.get("songCount") or 0)
        dur = int(full.get("duration") or al.get("duration") or 0)
    except (TypeError, ValueError):
        return None
    if sc <= 3 and dur >= 1800:
        return "shape"
    return None


def library_mixes(artist: str, limit: int = 10, force: bool = False) -> dict:
    """DJ sets already owned: genre hint, name pattern or continuous-mix shape."""
    artist = (artist or "").strip()
    if not artist:
        raise BridgeError("missing 'artist'")
    try:
        limit = max(1, min(int(limit or 10), 25))
    except (TypeError, ValueError):
        limit = 10
    key = artist.lower()

    md = _musicdb_library_mixes(artist, limit, force)
    if md is not None:
        return md
    now = time.time()
    with _LIBTRACK_LOCK:
        hit = _LIBMIX_CACHE.get(key)
    dbkey = _db_limited_key(norm_title(artist), limit)
    label = _db_label(artist=artist, limit=limit)
    if hit and not force and now - hit[0] < _LIBMIX_TTL:
        _db_hit("lib_mixes", dbkey)
        return {"artist": artist, "items": hit[1][:limit], "count": min(limit, len(hit[1]))}
    if not force:
        stale = _db_stale("lib_mixes", dbkey, label)
        if stale is not None:
            return stale
    try:
        body = subsonic("search3", query=artist, artistCount=5, albumCount=0, songCount=0)
    except FETCH_ERRORS as exc:
        raise BridgeError(f"Navidrome search3 failed: {exc}")
    artists = ((body.get("searchResult3") or {}).get("artist")) or []
    want = norm_title(artist)
    artist_id = next((str(a.get("id")) for a in artists if norm_title(str(a.get("name") or "")) == want), "")
    if not artist_id:
        return {"artist": artist, "items": [], "count": 0}
    try:
        ab = subsonic("getArtist", id=artist_id)
    except FETCH_ERRORS as exc:
        raise BridgeError(f"Navidrome getArtist failed: {exc}")
    albums = ((ab.get("artist") or {}).get("album")) or []
    items: list[dict] = []
    for al in albums:
        try:
            full = subsonic("getAlbum", id=str(al.get("id"))).get("album") or {}
        except Exception:  # noqa: BLE001 - one album read failing must not kill the list
            continue
        genres = " ".join(str(g.get("name") or "").lower() for g in (full.get("genres") or []))
        why = _libmix_why(al, full, genres)
        if not why:
            continue
        items.append({
            "albumId": str(al.get("id") or ""),
            "name": str(al.get("name") or ""),
            "year": al.get("year"),
            "songCount": al.get("songCount"),
            "durationSec": al.get("duration"),
            "cover": al.get("coverArt"),
            "why": why,
        })
    with _LIBTRACK_LOCK:
        _LIBMIX_CACHE[key] = (now, items)
    answer = {"artist": artist, "items": items[:limit], "count": min(limit, len(items))}
    if items:
        _db_store("lib_mixes", dbkey, label, answer)
    return answer


def adjacent_artists(force: bool = False) -> dict:
    """GET /adjacent-artists — artists adjacent to the artists whose DJ sets you own.

    Seeds are the named artists of the library's DJ sets (Various Artists excluded), ranked by how
    many sets you own. Each seed's Deezer related artists become suggestions, minus artists you
    already own sets from. DB-cached 24 h, background refresh, `pending: true` on the first call.
    """
    dbkey = "v1"
    label = _db_label()
    hit = _db_load("adjacent", dbkey)
    have = hit is not None and isinstance(hit[0], dict) and isinstance(hit[0].get("items"), list)
    if have and not force:
        age = time.time() - float(hit[1])
        if age > ADJACENT_TTL:
            _db_queue_refresh("adjacent", dbkey, label)
        out = dict(hit[0])
        out["cached"] = True
        if age > ADJACENT_TTL:
            out["refreshing"] = True
        return out
    if not have and not force:
        _db_queue_refresh("adjacent", dbkey, label)
        return {"items": [], "cached": False, "pending": True,
                "note": "looking up artists next to your sets in the background"}
    sets = all_dj_sets(limit=400).get("items") or []
    # case-insensitive merge: Navidrome holds both "Armin van Buuren" and "Armin Van Buuren"
    counts: dict[str, int] = {}
    shown: dict[str, str] = {}
    for m in sets:
        name = str(m.get("artist") or "").strip()
        if not name or re.search(r"(?i)various", name):
            continue
        key = name.lower()
        counts[key] = counts.get(key, 0) + 1
        if key not in shown or name.isupper() is False:
            shown.setdefault(key, name)
    seeds = [shown[k] for k in sorted(counts, key=lambda k: (-counts[k], k))[:4]]
    owned_names = {n.lower() for n in counts}
    seen: set[str] = set()
    items: list[dict] = []
    for seed in seeds:
        if len(items) >= 14:
            break
        related: list[dict] = []
        try:
            dz_id, _matched = _deezer_artist_identity(seed, None)
            if dz_id:
                related = _deezer_related_artists(dz_id, limit=8)
        except Exception as exc:  # noqa: BLE001
            log.warning("adjacent-artists: related for %r failed: %s", seed, exc)
        added_for_seed = 0
        for r in related:
            nm = str(r.get("name") or "").strip()
            if not nm or nm.lower() in owned_names or nm.lower() in seen:
                continue
            seen.add(nm.lower())
            items.append({"name": nm, "from": seed, "image": r.get("image") or "",
                          "deezerId": str(r.get("deezerId") or r.get("id") or "")})
            added_for_seed += 1
            if added_for_seed >= 3 or len(items) >= 14:
                break
    out = {"items": items, "seeds": seeds, "cached": False, "generatedAt": int(time.time())}
    _db_store("adjacent", dbkey, label, out)
    return out


def tracklist_1001(artist: str, title: str, duration_sec: int = 0) -> dict | None:
    """1001Tracklists tracklist for a set: SearXNG finds the URL, OpenAny fetches it.

    Cached 30 days per (artist, title); a miss is cached 7 days so it is never paid for twice.
    Returns None on no key / no URL / no rows / a clearly different length. Never raises.
    """
    if not (OPENANY_API_KEY or PHONEFETCH_TOKEN):
        return None
    artist, title = (artist or "").strip(), (title or "").strip()
    if not title:
        return None
    key = "v1:" + " ".join(_tl1001_words(artist + " " + title))[:200]
    hit = _db_load("tracklist1001", key)
    if hit is not None and isinstance(hit[0], dict):
        payload, at = hit[0], float(hit[1])
        ttl = TL1001_TTL if payload.get("lines") else TL1001_NEG_TTL
        if time.time() - at < ttl:
            if payload.get("lines"):
                return {"source": "1001tracklists", "lines": payload["lines"],
                        "url": payload.get("url"), "title": payload.get("title") or ""}
            return None
    try:
        url = _tl1001_find_url(artist, title)
    except Exception as exc:  # noqa: BLE001
        log.warning("tracklist_1001: search for %r failed: %s", title[:60], exc)
        return None
    if not url:
        _db_store("tracklist1001", key, _db_label(artist=artist, title=title),
                  {"lines": [], "url": None, "title": ""})
        return None
    lines: list[dict] = []
    data: dict = {}
    if PHONEFETCH_TOKEN:
        try:
            lines = _tl1001_lines_from_html(_phonefetch_html(url))
        except Exception as exc:  # noqa: BLE001
            log.warning("tracklist_1001: phonefetch %s failed: %s", url, exc)
    if not lines:
        if not OPENANY_API_KEY:
            return None
        try:
            data = _openany_tracklist(url)
        except Exception as exc:  # noqa: BLE001
            log.warning("tracklist_1001: fetch %s failed: %s", url, exc)
            return None
        if not isinstance(data, dict):
            return None
        lines = _tl1001_lines(data)
    dur = int(data.get("duration_seconds") or 0)
    if lines and duration_sec and dur and abs(dur - duration_sec) > max(0.25 * duration_sec, 240):
        log.info("tracklist_1001: duration %ss vs %ss — not our set, skipped (%s)",
                 dur, duration_sec, url)
        lines = []
    out = {"lines": lines, "url": (data.get("url") or url) if lines else None,
           "title": str(data.get("title") or ""), "tracklistId": str(data.get("id") or "")}
    _db_store("tracklist1001", key, _db_label(artist=artist, title=title), out)
    if not lines:
        return None
    log.info("tracklist_1001: %r -> %s (%d lines, %s credits)",
             title[:60], out["tracklistId"], len(lines), data.get("credits_used"))
    return {"source": "1001tracklists", "lines": lines, "url": out["url"], "title": out["title"]}


def _tl_line_lookup(artist: str, title: str) -> dict:
    """Deezer match (deezerId/preview/cover/album/durationMs) + library ownership for one
    tracklist line. Deezer fields cached in the bridge DB (30 d hit, 14 d empty miss); ownership
    is ALWAYS live (bracket-exact map with the songId): the stored row may predate today's
    fetch and an owned row without an id is only a dead "In library" badge. Never raises."""
    artist, title = (artist or "").strip(), (title or "").strip()
    if not title:
        return {}
    key = _tl_line_key(artist, title)
    hit = _db_load("tl_line", key)
    out: dict | None = None
    if hit is not None and isinstance(hit[0], dict):
        payload, at = hit[0], float(hit[1])
        ttl = TL_LINE_TTL if payload else TL_LINE_MISS_TTL
        if time.time() - at < ttl:
            out = dict(payload)
    fresh = out is None
    if out is None:
        out = {}
        if artist:
            try:
                d = _kw_deezer_lookup(artist, title)
                if d:
                    out.update({
                        "deezerId": d.get("deezerId") or "",
                        "preview": d.get("preview") or "",
                        "cover": d.get("cover") or "",
                        "album": d.get("album") or "",
                        "durationMs": int(d.get("durationMs") or 0),
                    })
            except Exception as exc:  # noqa: BLE001 - a lookup miss is not an error
                log.debug("tracklist line deezer lookup failed for %r: %s", title, exc)
    if artist:
        try:
            sid = _owned_plain_ids(artist).get(_remix_plain(title), "")
            if sid:
                out["owned"] = True
                out["songId"] = sid
            elif out.get("owned"):
                out["owned"] = False
                out.pop("songId", None)
        except Exception as exc:  # noqa: BLE001
            log.debug("tracklist line ownership lookup failed for %r: %s", title, exc)
    if fresh:
        _db_store("tl_line", key, _db_label(artist=artist, title=title), out)
    return out


def _tl_enrich_lines(lines: list[dict]) -> None:
    """Attach Deezer preview/cover + ownership to every tracklist line, in place.

    Same data a Charts / Discover TrackRow carries, so the tracklist rows get the preview, the
    Fetch button and the golden play when the track is already owned. Deezer calls go through
    `_deezer_paced` (shared 0.14 s spacing); per-line lookups are cached, so a second tracklist
    open of the same set costs nothing.
    """
    todo = [ln for ln in lines if isinstance(ln, dict) and not ln.get("songId")]
    if not todo:
        return
    from concurrent.futures import ThreadPoolExecutor

    def one(ln: dict) -> None:
        info = _tl_line_lookup(str(ln.get("artist") or ""), str(ln.get("title") or ""))
        for k, v in info.items():
            if v and not ln.get(k):
                ln[k] = v

    with ThreadPoolExecutor(max_workers=6) as ex:
        list(ex.map(one, todo))


def tracklist(album_id: str = "", video_id: str = "", title: str = "", artist: str = "",
              duration_sec: int = 0, refresh: bool = False) -> dict:
    """GET /tracklist?albumId=<id> | ?videoId=<yt id>[&title=&artist=&durationSec=] — what is in the mix.

    Order: the library's own tracks (multi-track album, free) -> 1001Tracklists through the
    OpenAny gateway (SearXNG finds the tracklist URL; 30-day cache, 7-day negative cache) -> the
    video's description. DB-cached 7 days per target.
    """
    album_id = (album_id or "").strip()
    video_id = (video_id or "").strip()
    title = (title or "").strip()
    artist = (artist or "").strip()
    if not album_id and not video_id:
        raise BridgeError("missing 'albumId' or 'videoId'")
    try:
        duration_sec = int(duration_sec or 0)
    except (TypeError, ValueError):
        duration_sec = 0
    key = ("v4:al:" + album_id) if album_id else ("v4:yt:" + video_id)
    label = _db_label(album_id=album_id, videoId=video_id)
    hit = _db_load("tracklist", key)
    if hit is not None and isinstance(hit[0], dict) and not refresh:
        ttl = TRACKLIST_TTL if (hit[0].get("lines") or []) else TRACKLIST_NEG_TTL
        if time.time() - float(hit[1]) < ttl:
            out = dict(hit[0])
            # ownership/songId are live, not from the 7-day cached answer: a line fetched an
            # hour ago must offer the golden play, not "Fetch" again or a dead badge
            try:
                _tl_enrich_lines([ln for ln in (out.get("lines") or []) if isinstance(ln, dict)])
            except Exception as exc:  # noqa: BLE001 - ownership is a nicety
                log.debug("tracklist cached-line ownership refresh failed: %s", exc)
            out["cached"] = True
            return out
    out: dict = {"source": "none", "lines": [], "cached": False}
    if album_id:
        full = subsonic("getAlbum", id=album_id).get("album") or {}
        songs = [s for s in (full.get("song") or []) if isinstance(s, dict)]
        if len(songs) > 2:
            lines = []
            for idx, s in enumerate(songs, start=1):
                lines.append({
                    "n": int(s.get("track") or idx),
                    "artist": str(s.get("artist") or ""),
                    "title": str(s.get("title") or ""),
                    "durationSec": int(s.get("duration") or 0),
                    "songId": str(s.get("id") or ""),
                })
            out = {"source": "library", "lines": lines, "albumId": album_id,
                   "name": str(full.get("name") or ""),
                   "artist": str(full.get("artist") or "")}
        else:
            # a continuous mix: 1001Tracklists first, then the video description
            nm = str(full.get("name") or "").replace("_", " ").strip()
            ar_name = str(full.get("artist") or "").strip()
            dur = duration_sec or int(full.get("duration") or 0)
            found = tracklist_1001(ar_name, nm, duration_sec=dur)
            if found:
                out = dict(found)
                out.update({"albumId": album_id, "name": nm, "artist": ar_name})
            else:
                vid = ""
                try:
                    res = mixes(nm, limit=3, source="youtube")
                    for it in res.get("items") or []:
                        if it.get("id"):
                            vid = str(it.get("id"))
                            break
                except Exception as exc:  # noqa: BLE001
                    log.warning("tracklist: mixlane search for %r failed: %s", nm, exc)
                if vid:
                    try:
                        desc = _youtube_description(vid)
                    except Exception as exc:  # noqa: BLE001
                        log.warning("tracklist: youtube description %s failed: %s", vid, exc)
                        desc = None
                    lines = _parse_tracklist(desc or "")
                    out = {"source": "youtube" if lines else "none", "lines": lines,
                           "videoId": vid, "albumId": album_id, "name": nm,
                           "url": f"https://www.youtube.com/watch?v={vid}"}
                else:
                    out = {"source": "none", "lines": [], "albumId": album_id, "name": nm,
                           "note": "continuous mix: no video match for a tracklist"}
    else:
        found = tracklist_1001(artist, title, duration_sec=duration_sec) if title else None
        if found:
            out = dict(found)
            out["videoId"] = video_id
        else:
            desc = None
            try:
                desc = _youtube_description(video_id)
            except Exception as exc:  # noqa: BLE001
                log.warning("tracklist: youtube description %s failed: %s", video_id, exc)
            lines = _parse_tracklist(desc or "")
            out = {"source": "youtube" if lines else "none", "lines": lines,
                   "videoId": video_id, "url": f"https://www.youtube.com/watch?v={video_id}"}
    if out["lines"]:
        if out.get("source") == "library":
            for ln in out["lines"]:
                if isinstance(ln, dict) and ln.get("songId"):
                    ln["owned"] = True
        else:
            _tl_enrich_lines(out["lines"])
        _db_store("tracklist", key, label, out)
    return out


# single-release junk that carries a "mix" word in its title
_DJSET_JUNK = re.compile(r"(?i)\b(?:incl|includes|cds)\b|__incl|_incl")


def all_dj_sets(limit: int = 200, force: bool = False) -> dict:
    """GET /dj-sets — every DJ set the library holds, from the same rules as /lib-mixes.

    Walks all albums (alphabetical paging, 500 per call), keeps the plausible mixes (20 min+ or a
    mix-ish name) and runs `_libmix_why` on them (genre hint, name pattern, continuous-mix shape).
    The scan is a few seconds the first time, so the row is DB-cached for 12 h and a cold call
    answers `pending: true` while the background worker fills it.
    """
    limit = max(1, min(int(limit or 200), 400))
    dbkey = "v2:all"   # v2: rows carry `created` (when the album entered the library)
    label = _db_label(limit=limit)
    hit = _db_load("dj_sets", dbkey)
    have = hit is not None and isinstance(hit[0], dict) and isinstance(hit[0].get("items"), list)
    if have and not force:
        stamp = _dj_sets_lib_stamp()
        if stamp and str(hit[0].get("libStamp") or "") != stamp:
            # a new album landed since the scan: the stored list is stale, recompute now
            log.info("dj-sets: library changed, rescanning (%s -> %s)",
                     str(hit[0].get("libStamp") or "")[:40], stamp[:40])
            force = True
    if have and not force:
        age = time.time() - float(hit[1])
        if age > DJ_SETS_TTL:
            _db_queue_refresh("dj_sets", dbkey, label)
        out = dict(hit[0])
        out["items"] = list(hit[0].get("items") or [])[:limit]
        out["count"] = len(out["items"])
        out["cached"] = True
        if age > DJ_SETS_TTL:
            out["refreshing"] = True
        return out
    if not have and not force:
        _db_queue_refresh("dj_sets", dbkey, label)
        return {"items": [], "count": 0, "total": 0, "cached": False, "pending": True,
                "note": "first DJ-set scan of the library is running in the background"}
    albums: list[dict] = []
    offset = 0
    while offset < 5000:
        body = subsonic("getAlbumList2", type="alphabeticalByName", size=500, offset=offset)
        page = ((body.get("albumList2") or {}).get("album")) or []
        if not page:
            break
        albums.extend(page)
        if len(page) < 500:
            break
        offset += 500
    items: list[dict] = []
    for al in albums:
        if not isinstance(al, dict) or not al.get("id"):
            continue
        nm = str(al.get("name") or "")
        try:
            dur = int(al.get("duration") or 0)
        except (TypeError, ValueError):
            dur = 0
        # a DJ set is 20 minutes or more: a 7-minute "Sultans Of Swing (Live At BBC)" or a 12-minute
        # "Sandcastle Disco (Incl Freemasons Club Mix)" single is not a set, whatever it is called
        if dur < 1200:
            continue
        if _DJSET_JUNK.search(nm):
            continue
        try:
            full = subsonic("getAlbum", id=str(al.get("id"))).get("album") or {}
        except Exception:  # noqa: BLE001 - one unreadable album must not kill the scan
            continue
        genres = " ".join(str(g.get("name") or "").lower() for g in (full.get("genres") or []))
        genres = (genres + " " + str(al.get("genre") or "").lower()).strip()
        why = _libmix_why(al, full, genres)
        if not why:
            continue
        items.append({
            "albumId": str(al.get("id") or ""),
            "name": nm,
            "artist": str(al.get("artist") or ""),
            "year": al.get("year"),
            "created": str(al.get("created") or ""),
            "songCount": al.get("songCount"),
            "durationSec": al.get("duration"),
            "cover": al.get("coverArt"),
            "why": why,
        })
    items.sort(key=lambda r: (str(r.get("year") or ""), str(r.get("name") or "")), reverse=True)
    # the row always holds the FULL list (up to 400): the key is shared by every caller, so a
    # small first request must never truncate what everybody else will read
    all_items = items[:400]
    stored = {"items": all_items, "total": len(items), "cached": False,
              "libStamp": _dj_sets_lib_stamp(), "generatedAt": int(time.time())}
    _db_store("dj_sets", dbkey, label, stored)
    out = dict(stored)
    out["items"] = all_items[:limit]
    out["count"] = len(out["items"])
    return out


def recent_additions(limit: int = 12, refresh: bool = False) -> dict:
    """GET /recent — what came into the library lately: newest albums and their tracks."""
    limit = max(1, min(int(limit or 12), 40))
    key = f"v2:{limit}"   # v2: rows carry `cover` (2026-12-21, blank grid fix)
    label = _db_label(limit=limit)
    hit = _db_load("recent", key)
    if hit is not None and isinstance(hit[0], dict) and not refresh:
        if time.time() - float(hit[1]) < 300:
            out = dict(hit[0])
            out["cached"] = True
            return out
    body = subsonic("getAlbumList2", type="newest", size=limit)
    rows = ((body.get("albumList2") or {}).get("album") or [])
    albums: list[dict] = []
    cover_by_album: dict[str, str] = {}
    for alb in rows:
        if not isinstance(alb, dict) or not alb.get("id"):
            continue
        album_id = str(alb.get("id"))
        # Navidrome's `coverArt` when the album has art; otherwise the album id itself, which
        # getCoverArt also answers (the client's cover id for a row: owner hit blank covers in the
        # Downloads -> Albums grid because /recent carried no art field at all, 2026-12-21)
        cover = str(alb.get("coverArt") or ("al-" + album_id))
        cover_by_album[album_id] = cover
        albums.append({
            "albumId": album_id,
            "title": str(alb.get("name") or ""),
            "artist": str(alb.get("artist") or ""),
            "artistId": str(alb.get("artistId") or ""),
            "cover": cover,
            "coverArt": cover,
            "songCount": int(alb.get("songCount") or 0),
            "duration": int(alb.get("duration") or 0),
            "year": alb.get("year"),
            "created": str(alb.get("created") or ""),
        })
    tracks: list[dict] = []
    for alb in albums:
        try:
            det = subsonic("getAlbum", id=alb["albumId"]).get("album") or {}
        except FETCH_ERRORS:
            continue
        for song in det.get("song") or []:
            if len(tracks) >= limit * 4:
                break
            if not isinstance(song, dict):
                continue
            tracks.append({
                "songId": str(song.get("id") or ""),
                "title": str(song.get("title") or ""),
                "artist": str(song.get("artist") or alb["artist"]),
                "album": str(song.get("album") or alb["title"]),
                "albumId": alb["albumId"],
                "cover": cover_by_album.get(alb["albumId"], ""),
                "durationMs": int(song.get("duration") or 0) * 1000,
                "owned": True,
            })
        if len(tracks) >= limit * 4:
            break
    out = {"albums": albums, "tracks": tracks[: limit * 4], "cached": False,
           "generatedAt": int(time.time())}
    _db_store("recent", key, label, out)
    return out


def _mix_owned_overlay(payload: dict) -> dict:
    """Stamp a FRESH inLibrary (pool/inbox ids) and libraryAlbumId on a /mixes answer.

    Both are computed per request: the cached rows keep whatever was true when the musicdb job
    ran, so a downloaded set would keep showing its Download button until the cache expired."""
    items = payload.get("items") if isinstance(payload, dict) else None
    if not isinstance(items, list):
        return payload
    landed = _mixlane_landed()
    for it in items:
        if not isinstance(it, dict):
            continue
        mid = str(it.get("id") or "")
        owned = bool(it.get("inLibrary"))
        if landed is not None and mid:
            owned = owned or mid in landed
            it["inLibrary"] = owned
        if owned and not it.get("libraryAlbumId") and it.get("title"):
            album_id = _mix_album_id(str(it.get("title") or ""))
            if album_id:
                it["libraryAlbumId"] = album_id
    return payload


# ------------------------------------------------------------------ mix engines / mixed bag
MIX_FEEDS_PATH = os.path.join(STATE_DIR, "mix_feeds.json")

MIX_ENGINES = ("youtube", "mixcloud", "soundcloud", "podcast", "itunes", "hearthis", "nts", "house-mixes")   # what this build can search

DEFAULT_MIX_FEEDS = [
    {"id": "ra-podcast", "label": "RA Podcast", "url": "https://ra.co/xml/podcast.xml"},
]


def mix_feeds() -> list[dict]:
    """Feeds the podcast engine reads: the built-in defaults + the user's own in STATE/mix_feeds.json."""
    feeds = [dict(f) for f in DEFAULT_MIX_FEEDS]
    try:
        with open(MIX_FEEDS_PATH, encoding="utf-8") as fh:
            extra = json.load(fh)
    except Exception:  # noqa: BLE001 - missing or corrupt file = defaults only
        extra = []
    ids = {f["id"] for f in feeds}
    for row in extra if isinstance(extra, list) else []:
        if not isinstance(row, dict) or not row.get("url"):
            continue
        fid = str(row.get("id") or row["url"])[:60]
        if fid in ids:
            continue
        ids.add(fid)
        feeds.append({"id": fid, "label": str(row.get("label") or fid), "url": str(row["url"])})
    return feeds


def mix_feeds_payload() -> dict:
    """GET /mix-feeds — every feed the podcast engine reads, defaults flagged."""
    defaults = {f["id"] for f in DEFAULT_MIX_FEEDS}
    return {"feeds": [dict(f, default=(f["id"] in defaults)) for f in mix_feeds()]}


def user_mix_feeds_update(body: dict) -> dict:
    """POST /mix-feeds {add: {label, url}} appends; {remove: "<id or url>"} drops.
    Writes STATE/mix_feeds.json and clears the per-feed cache so the next search refetches."""
    rows: list[dict] = []
    try:
        with open(MIX_FEEDS_PATH, encoding="utf-8") as fh:
            raw = json.load(fh)
        rows = [r for r in raw if isinstance(r, dict) and r.get("url")] if isinstance(raw, list) else []
    except Exception:  # noqa: BLE001 - missing file = no user feeds yet
        rows = []
    remove = str((body or {}).get("remove") or "").strip()
    add = (body or {}).get("add") if isinstance((body or {}).get("add"), dict) else None
    if remove:
        rows = [r for r in rows
                if str(r.get("id") or "") != remove and str(r.get("url") or "") != remove]
    if add and str(add.get("url") or "").strip():
        url = str(add.get("url")).strip()
        if not url.lower().startswith(("http://", "https://")):
            return {"error": "feed url must be http(s)"}
        if not any(str(r.get("url") or "") == url for r in rows):
            label = str(add.get("label") or "").strip() or url
            rows.append({"id": _feed_id(label, url), "label": label, "url": url})
    try:
        tmp = MIX_FEEDS_PATH + ".tmp"
        with open(tmp, "w", encoding="utf-8") as fh:
            json.dump(rows, fh, ensure_ascii=False, indent=1)
        os.replace(tmp, MIX_FEEDS_PATH)
    except Exception as exc:  # noqa: BLE001
        log.warning("mix feeds write failed: %s", exc)
        return {"error": "could not save the feed list"}
    with _PODCAST_LOCK:
        _PODCAST_CACHE.clear()
    return {"ok": True, **mix_feeds_payload()}


def _feed_id(label: str, url: str) -> str:
    import urllib.parse as _u
    host = (_u.urlparse(url).netloc or "feed").replace(".", "-")
    slug = re.sub(r"[^a-z0-9]+", "-", (label or "").lower()).strip("-")[:24]
    return (host + ("-" + slug if slug else ""))[:60]


def _podcast_mixes(q: str, limit: int = 12, force: bool = False) -> dict:
    """Podcast RSS engine: every configured feed, items ranked by query-token hits then recency."""
    words = _query_words(q)
    scored: list[tuple] = []
    for feed in mix_feeds():
        for it in _podcast_feed_items(feed, force=force):
            hits = _title_hits(str(it.get("title") or ""), words)
            if words and hits == 0:
                continue
            scored.append((hits, str(it.get("uploadDate") or ""), it))
    scored.sort(key=lambda t: (t[0], t[1]), reverse=True)
    seen: set[str] = set()
    items: list[dict] = []
    for _, _, it in scored:
        if it["id"] in seen:
            continue
        seen.add(it["id"])
        items.append(it)
        if len(items) >= limit:
            break
    return {"items": items, "query": q, "source": "podcast", "count": len(items),
            "feeds": [f["id"] for f in mix_feeds()]}


def _mix_merge_key(it: dict) -> str:
    return norm_title(str(it.get("title") or "")) or str(it.get("id") or "")


def mixes_mixed(q: str, limit: int = 12, sources: str = "", per_source: int = 0,
                force: bool = False) -> dict:
    """Mixed bag: ask each enabled engine for its top N, fuse with reciprocal rank fusion
    (score = sum 1/(60 + rank)) and dedupe by normalised title. One engine failing only
    lands in `engines` as `error`; the rest still answer."""
    per = max(1, min(int(per_source or MIX_PER_SOURCE or 4), 25))
    asked = [s.strip().lower() for s in (sources or "").split(",") if s.strip()]
    engines = [e for e in MIX_ENGINES if (not asked or e in asked)]
    # ask each engine for enough rows to fill the page: max(perSource, ceil(limit / engines))
    per = max(1, min(25, max(per, -(-limit // max(1, len(engines))))))
    # routing: a pasted link wins over the bag. An NTS link -> the NTS engine (episode lookup);
    # an RA / EX episode number or an ra.co link -> the podcast engine (the RA feed carries them).
    if re.search(r"(?i)(?:^|[\s/])(?:www\.)?nts\.live(?:/|\b)", q or ""):
        engines = ["nts"]
    elif re.match(r"(?i)^\s*(ra|ex)\.?\s*\d{2,4}\b", q or "") or re.search(
            r"(?i)(?:^|[\s/])(?:www\.)?ra\.co(?:/|\b)", q or ""):
        engines = ["podcast"]
    status: dict = {}
    rows: dict = {}
    scores: dict = {}
    for eng in engines:
        try:
            part = _mixes_raw_single(q, per, eng, force)
            items = [i for i in (part.get("items") or []) if isinstance(i, dict)]
            status[eng] = "ok" if items else "empty"
        except Exception as exc:  # noqa: BLE001 - failure isolation per engine
            log.warning("mixed: engine %s failed: %s", eng, exc)
            status[eng] = "error"
            items = []
        for i, it in enumerate(items):
            key = _mix_merge_key(it)
            scores[key] = scores.get(key, 0.0) + 1.0 / (60 + i + 1)
            row = rows.get(key)
            if row is None:
                row = dict(it)
                row["sources"] = [eng]
                if not row.get("source"):
                    row["source"] = eng
                rows[key] = row
            else:
                srcs = row.setdefault("sources", [eng])
                if eng not in srcs:
                    srcs.append(eng)
    merged_all = sorted(rows.values(), key=lambda r: -scores.get(_mix_merge_key(r), 0.0))
    merged = merged_all[:limit]
    # total is the whole fused pool, not the page: the client needs it to know more exists
    return {"items": merged, "query": q, "source": "mixed", "count": len(merged),
            "total": len(merged_all), "engines": status, "perSource": per, "asked": engines}


def mix_engines_payload() -> dict:
    """GET /mix-engines — what this bridge can search (for the client's source dropdown)."""
    return {"engines": list(MIX_ENGINES), "perSource": MIX_PER_SOURCE,
            "feeds": [{"id": f["id"], "label": f["label"]} for f in mix_feeds()]}


def _mixes_raw(q: str, limit: int = 12, source: str = "youtube", force: bool = False,
               sources: str = "", per_source: int = 0) -> dict:
    """Dispatcher: a single engine, or `source=mixed` (top N per engine, RRF-fused)."""
    q = (q or "").strip()
    if not q:
        raise BridgeError("missing 'q'")
    limit = max(1, min(int(limit or 12), 25))
    src = (source or "youtube").strip().lower()
    if src == "mixed":
        return mixes_mixed(q, limit, sources, per_source, force)
    return _mixes_raw_single(q, limit, src, force)


def _mixes_raw_single(q: str, limit: int, src: str, force: bool = False) -> dict:
    """One engine: mixlane (youtube/soundcloud), keyless Mixcloud, or a podcast RSS feed."""
    src = (src or "youtube").strip().lower()
    if src == "mixcloud":
        return _mixcloud_mixes(q, limit, force=force)
    if src == "podcast":
        return _podcast_mixes(q, limit, force=force)
    if src == "itunes":
        return _itunes_mixes(q, limit, force=force)
    if src == "hearthis":
        return _hearthis_mixes(q, limit, force=force)
    if src == "nts":
        return _nts_mixes(q, limit, force=force)
    if src == "house-mixes":
        return _house_mixes(q, limit, force=force)
    if src not in ("youtube", "soundcloud"):
        src = "youtube"

    md = _musicdb_mixes(q, limit, src, force)
    if md is not None:
        return md
    dbkey = _db_limited_key("v2:" + src + "|" + norm_title(q), limit)
    label = _db_label(q=q, limit=limit, source=src)
    if not force:
        stale = _db_stale("mixes", dbkey, label)
        if stale is not None:
            return stale
    _db_hit("mixes", dbkey)
    url = f"{MIXLANE_URL}/search?" + urllib.parse.urlencode(
        {"q": q, "limit": limit, "source": src})
    try:
        headers = {"User-Agent": DISCOVER_UA}
        if MIXLANE_TOKEN:
            headers["X-Mix-Token"] = MIXLANE_TOKEN
        req = urllib.request.Request(url, headers=headers)
        with urllib.request.urlopen(req, timeout=75) as resp:
            payload = json.loads(resp.read().decode() or "{}")
    except Exception as exc:  # noqa: BLE001
        raise BridgeError(f"mixes lane unreachable: {exc}")
    if not isinstance(payload, dict):
        raise BridgeError("mixes lane: unexpected response")
    payload.setdefault("query", q)
    if payload.get("items"):
        _db_store("mixes", dbkey, label, payload)
    return payload


def mixes(q: str, limit: int = 12, source: str = "youtube", force: bool = False,
          sources: str = "", per_source: int = 0) -> dict:
    """GET /mixes — one mix search with a FRESH ownership stamp on every row (inLibrary +
    libraryAlbumId), whether the rows came from the musicdb cache, the mixlane fallback,
    a podcast feed, or the mixed-bag merge of several engines."""
    return _mix_owned_overlay(_mixes_raw(q, limit, source, force, sources, per_source))
