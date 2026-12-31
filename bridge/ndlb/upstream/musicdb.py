"""ndlb upstream/musicdb.py — moved verbatim from bridge.py at S2 (plan 1 v2)."""

from __future__ import annotations

import json
import time
import urllib.error
import urllib.parse
import urllib.request

from ndlb import settings
from ndlb.config import FETCH_ERRORS, MUSICDB_ENABLED, MUSICDB_FEED_EVERY, MUSICDB_TIMEOUT, MUSICDB_TOKEN, MUSICDB_URL, log
from ndlb.parsers.misc import _is_mbid, _remix_plain, norm_title
from ndlb.upstream.lidarr import lidarr_get
from ndlb.upstream.musicbrainz import MB_UA
from ndlb.upstream.navidrome import _navidrome_album_track_ids, _navidrome_artist_track_titles, _navidrome_owned_albums, _owned_artist_index, _owned_plain_ids


def _db_on() -> bool:
    """The cache is on: MUSICDB_ENABLED (admin page value first, then the env constant)."""
    return settings.setting_bool("MUSICDB_ENABLED", MUSICDB_ENABLED)


def _db_base() -> str:
    return (settings.setting("MUSICDB_URL", MUSICDB_URL) or "").rstrip("/")


def _db_timeout() -> float:
    return settings.setting_float("MUSICDB_TIMEOUT", MUSICDB_TIMEOUT)


def _musicdb_headers() -> dict:
    headers = {"User-Agent": MB_UA, "Accept": "application/json"}
    if MUSICDB_TOKEN:
        headers["X-MusicDB-Token"] = MUSICDB_TOKEN
    return headers


def _musicdb_get(path: str):
    """GET musicdb; None on any failure or a pending answer -> the caller falls back."""
    if not _db_on():
        return None
    try:
        req = urllib.request.Request(_db_base() + path, headers=_musicdb_headers())
        with urllib.request.urlopen(req, timeout=_db_timeout()) as resp:
            payload = json.loads(resp.read().decode() or "{}")
    except Exception as exc:  # noqa: BLE001 - a dead or slow store must never break a route
        log.debug("musicdb get %s failed: %s", path, exc)
        return None
    if not isinstance(payload, dict) or payload.get("pending"):
        return None
    return payload


def _musicdb_get_soft(path: str):
    """GET musicdb and KEEP a `pending` answer that still carries data (owner 2026-12-22).

    `_musicdb_get` throws the whole payload away when `pending` is set. Two routes lost their
    local answer that way: `/artist/search` (local hits + pending -> fell through to a
    MusicBrainz search: 8 s -> pending -> `artists: []`) and a locally SEEDED artist row
    (name/picture/Deezer albums + pending -> fell through to MusicBrainz). Callers decide
    whether the payload is usable and pass `pending` on so the client keeps polling.
    """
    if not _db_on():
        return None
    try:
        req = urllib.request.Request(_db_base() + path, headers=_musicdb_headers())
        with urllib.request.urlopen(req, timeout=_db_timeout()) as resp:
            payload = json.loads(resp.read().decode() or "{}")
    except Exception as exc:  # noqa: BLE001 - a dead or slow store must never break a route
        log.debug("musicdb soft get %s failed: %s", path, exc)
        return None
    return payload if isinstance(payload, dict) else None


def _musicdb_artist_usable(md: dict) -> bool:
    """Does a (possibly pending) musicdb artist payload carry anything worth serving?

    A local seed row has a name (and maybe a picture / Deezer rows); a pending shell with no
    name is not an answer and must fall through to the legacy path.
    """
    artist = md.get("artist") if isinstance(md.get("artist"), dict) else {}
    return bool(str(artist.get("name") or "").strip()) or bool(md.get("discography")) \
        or bool(md.get("singles"))


def _musicdb_post(path: str, body: dict) -> None:
    """Fire-and-forget POST (enqueue / resolve); never raises, short timeout."""
    if not _db_on():
        return
    try:
        data = json.dumps(body).encode()
        headers = {**_musicdb_headers(), "Content-Type": "application/json"}
        req = urllib.request.Request(_db_base() + path, data=data, headers=headers, method="POST")
        with urllib.request.urlopen(req, timeout=_db_timeout()) as resp:
            resp.read()
    except Exception as exc:  # noqa: BLE001
        log.debug("musicdb post %s failed: %s", path, exc)


def _musicdb_enqueue(kind: str, key: str, priority: int = 8) -> None:
    _musicdb_post("/enqueue", {"kind": kind, "key": key, "priority": priority})


_MUSICDB_LIDARR_FEED_AT = [0.0]


def _musicdb_warm(names, priority: int = 1) -> None:
    """Queue chart artist NAMES for musicdb to resolve + enrich (musicdb 'warm' job)."""
    if not _db_on() or not names:
        return
    clean = list(dict.fromkeys(str(n).strip() for n in names if str(n).strip()))
    for i in range(0, len(clean), 200):
        _musicdb_post("/enqueue", {"kind": "warm", "keys": clean[i:i + 200], "priority": priority})


def _musicdb_feed_lidarr(force: bool = False) -> int:
    """Once a day: queue every Lidarr artist's mbid for musicdb enrich (low priority)."""
    if not _db_on():
        return 0
    now = time.time()
    if not force and now - _MUSICDB_LIDARR_FEED_AT[0] < MUSICDB_FEED_EVERY:
        return 0
    _MUSICDB_LIDARR_FEED_AT[0] = now
    try:
        artists = lidarr_get("/api/v1/artist") or []
    except Exception as exc:  # noqa: BLE001 - Lidarr down must not fail the sync loop
        log.debug("musicdb lidarr feed: %s", exc)
        return 0
    mbids = sorted({str(a.get("foreignArtistId") or "").strip().lower() for a in artists
                    if isinstance(a, dict) and _is_mbid(str(a.get("foreignArtistId") or ""))})
    for i in range(0, len(mbids), 200):
        _musicdb_post("/enqueue", {"kind": "artist", "keys": mbids[i:i + 200], "priority": 2})
    if mbids:
        log.info("musicdb lidarr feed: %d artist mbids queued", len(mbids))
    return len(mbids)


def _musicdb_artist_info(mbid: str, refresh: bool = False):
    """musicdb-first /artist?mbid=; live ownership flags merged; None -> legacy path."""
    if not _db_on():
        return None
    if refresh:
        _musicdb_enqueue("artist", mbid, 9)
    md = _musicdb_get_soft("/artist/" + urllib.parse.quote(mbid, safe=""))
    if not isinstance(md, dict) or (md.get("pending") and not _musicdb_artist_usable(md)):
        if not refresh:
            _musicdb_enqueue("artist", mbid, 9)
        return None
    try:
        idx = _owned_artist_index()
    except Exception:  # noqa: BLE001 - ownership is a nicety
        idx = {"byMbid": {}, "byName": {}}
    data = dict(md.get("artist") or {})
    name = str(data.get("name") or "")
    by_mbid = idx["byMbid"].get(mbid)
    match = by_mbid or idx["byName"].get(name.strip().lower())
    matched_by = "mbid" if by_mbid else ("name" if match else None)
    owned_titles, owned_mbids = {}, {}
    if match:
        try:
            owned_titles, owned_mbids = _navidrome_owned_albums(name, mbid)
        except Exception:  # noqa: BLE001
            owned_titles, owned_mbids = {}, {}

    def _rows(rows):
        out = []
        for row in rows or []:
            if not isinstance(row, dict):
                continue
            rf = dict(row)
            album_mbid = str(rf.get("mbid") or "").lower()
            album_id = owned_mbids.get(album_mbid) or owned_titles.get(
                norm_title(str(rf.get("title") or "")))
            rf["owned"] = bool(album_id)
            rf["albumId"] = album_id
            out.append(rf)
        return out

    disc = _rows(md.get("discography"))
    singles = _rows(md.get("singles"))
    data["discography"] = disc
    data["singles"] = singles
    return {**md, "artist": data, "discography": disc, "singles": singles,
            "owned": bool(match), "artistId": match["id"] if match else None,
            "albumCount": match["albumCount"] if match else 0,
            "matchedBy": matched_by, "cached": True}


def _musicdb_top_songs(mbid: str, name: str, limit: int, refresh: bool = False):
    """musicdb-first /top-songs; owned/songId live, preview minted per play by /preview."""
    if not _db_on():
        return None
    key = mbid or f"name:{name.lower()}"
    if refresh:
        _musicdb_enqueue("top_songs", key, 9)
    q = urllib.parse.urlencode({"name": name, "limit": "50"})
    md = _musicdb_get("/top-songs/" + urllib.parse.quote(mbid or "-", safe="") + "?" + q)
    if md is None:
        if not refresh:
            _musicdb_enqueue("top_songs", key, 9)
        return None
    try:
        owned_plain = _owned_plain_ids(name, mbid or None)
    except Exception:  # noqa: BLE001
        owned_plain = {}
    songs = []
    for track in (md.get("songs") or [])[:limit]:
        if not isinstance(track, dict):
            continue
        row = dict(track)
        row["preview"] = ""            # signed Deezer URLs expire; the client asks /preview
        entry = dict(row)
        sid = owned_plain.get(_remix_plain(str(row.get("title") or "")), "")
        entry["owned"] = bool(sid)
        if sid:
            entry["songId"] = sid
        songs.append(entry)
    answer = {"artist": md.get("artist") or {"name": name, "mbid": mbid},
              "source": "deezer", "songs": songs, "count": len(songs), "cached": True,
              "generatedAt": int(md.get("generatedAt") or 0)}
    if md.get("message"):
        answer["message"] = md["message"]
    return answer


def _musicdb_genre(tag: str, limit: int, refresh: bool = False):
    """musicdb-first /genre; ownership recomputed from the live owned-artist index."""
    if not _db_on():
        return None
    if refresh:
        _musicdb_enqueue("tag", tag, 9)
    q = urllib.parse.urlencode({"tag": tag, "limit": "100"})
    md = _musicdb_get("/genre?" + q)
    if md is None:
        if not refresh:
            _musicdb_enqueue("tag", tag, 9)
        return None
    try:
        idx = _owned_artist_index()
    except Exception:  # noqa: BLE001
        idx = {"byMbid": {}, "byName": {}}
    artists = []
    for a in (md.get("artists") or []):
        if not isinstance(a, dict):
            continue
        mbid = str(a.get("mbid") or "").lower()
        match = idx["byMbid"].get(mbid) or idx["byName"].get(
            str(a.get("name") or "").strip().lower())
        artists.append({**a, "owned": bool(match),
                        "albumCount": int(match.get("albumCount") or 0) if match else 0})
    artists = artists[:limit]
    return {"tag": tag, "source": "musicbrainz-tag", "count": len(artists),
            "artists": artists, "cached": True}


def _musicdb_remixes(title: str, artist: str, limit: int, force: bool = False):
    """musicdb-first /remixes (merged MB/iTunes/Deezer/mixlane rows already stored)."""
    if not _db_on():
        return None
    key = f"{title} || {artist}"
    if force:
        _musicdb_enqueue("remixes", key, 9)
    q = urllib.parse.urlencode({"title": title, "artist": artist, "limit": str(limit)})
    md = _musicdb_get("/remixes?" + q)
    if md is None:
        if not force:
            _musicdb_enqueue("remixes", key, 9)
        return None
    return {**md, "cached": True}


def _musicdb_library_mixes(artist: str, limit: int, force: bool = False):
    if not _db_on():
        return None
    if force:
        _musicdb_enqueue("mixes", artist, 9)
    q = urllib.parse.urlencode({"artist": artist, "limit": "25", "source": "library"})
    md = _musicdb_get("/mixes?" + q)
    if md is None:
        if not force:
            _musicdb_enqueue("mixes", artist, 9)
        return None
    items = [dict(it) for it in (md.get("items") or [])
             if isinstance(it, dict) and it.get("source") == "library"][:limit]
    for it in items:
        it.pop("source", None)
    if not items:
        return None                    # cold row = pending, not "you own no sets": let the scan run
    return {"artist": artist, "items": items, "count": len(items)}


def _musicdb_mixes(q: str, limit: int, src: str, force: bool = False):
    """musicdb-first mixlane search (youtube only; mixcloud keeps its own code)."""
    if not _db_on() or src != "youtube":
        return None
    if force:
        _musicdb_enqueue("mixes", q, 9)
    query = urllib.parse.urlencode({"artist": q, "limit": "25", "source": "mixlane"})
    md = _musicdb_get("/mixes?" + query)
    if md is None:
        if not force:
            _musicdb_enqueue("mixes", q, 9)
        return None
    items = [dict(it) for it in (md.get("items") or [])
             if isinstance(it, dict) and it.get("source") == "mixlane"][:limit]
    for it in items:
        it.pop("source", None)
    if not items:
        # a cold row answers pending: true + an empty list: that is not "no mixes found", so the
        # mixlane/DB fallback below must answer instead of an empty section
        return None
    out = {"query": q, "items": items, "count": len(items)}
    total = (md.get("total") or {}).get("mixlane") if isinstance(md.get("total"), dict) else None
    if isinstance(total, int) and total > len(items):
        out["total"] = total           # so the client knows Show more has more rows to give
    return out


def _musicdb_artist_search(q: str, limit: int):
    if not _db_on():
        return None
    query = urllib.parse.urlencode({"q": q, "limit": "10"})
    md = _musicdb_get_soft("/artist/search?" + query)
    artists = (md or {}).get("artists") or []
    if not artists:
        if md is None:
            _musicdb_enqueue("search", q, 8)
        return None
    out = {"query": q, "artists": artists[:limit], "cached": True}
    if (md or {}).get("pending"):
        out["pending"] = True     # local hits now, the background fill keeps polling
    return out


def _musicdb_artist_image(mbid: str):
    """musicdb-first artist picture URL; None -> legacy Deezer lookup."""
    if not _db_on():
        return None
    q = urllib.parse.urlencode({"mbid": mbid})
    md = _musicdb_get("/artist-image?" + q)
    if md is None:
        _musicdb_enqueue("artist", mbid, 8)
        return None
    return md


def _musicdb_release_group(rg_mbid: str, refresh: bool = False):
    """musicdb-first /release-group; live ownership + per-track owned flags merged here."""
    if not _db_on():
        return None
    if refresh:
        _musicdb_enqueue("album", rg_mbid, 9)
    q = urllib.parse.urlencode({"mbid": rg_mbid})
    md = _musicdb_get("/release-group?" + q)
    if md is None:
        if not refresh:
            _musicdb_enqueue("album", rg_mbid, 8)
        return None
    data = dict(md.get("album") or {})
    artist_name = str(data.get("artistName") or "")
    artist_mbid = str(data.get("artistMbid") or "").lower()
    owned_titles: dict[str, str] = {}
    owned_mbids: dict[str, str] = {}
    if artist_name or artist_mbid:
        try:
            owned_titles, owned_mbids = _navidrome_owned_albums(artist_name, artist_mbid)
        except FETCH_ERRORS as exc:
            log.warning("release-group(musicdb): ownership lookup failed for %r: %s",
                        artist_name, exc)
    album_id = owned_mbids.get(rg_mbid) or owned_titles.get(norm_title(str(data.get("title") or "")))
    if album_id:
        known_ids = _navidrome_album_track_ids(album_id)
    else:
        known_ids = _navidrome_artist_track_titles(artist_name, artist_mbid or None)
    tracks = []
    for tr in data.get("tracks") or []:
        if not isinstance(tr, dict):
            continue
        key = norm_title(str(tr.get("title") or ""))
        row = {**tr, "owned": key in known_ids}
        if known_ids.get(key):
            row["songId"] = known_ids[key]
        tracks.append(row)
    data["tracks"] = tracks
    data["owned"] = bool(album_id)
    data["albumId"] = album_id
    return {"album": data, "artist": {"name": artist_name, "mbid": artist_mbid},
            "owned": bool(album_id), "albumId": album_id,
            "partial": bool(md.get("partial")), "cached": True,
            "generatedAt": int(md.get("generatedAt") or 0)}


# --- discovery engine proxy (musicdb v3, 2026-12-19) --------------------------------------
# Unlike _musicdb_get, this keeps the `pending` answer so the caller can decide between
# "answer 200 with pending" (rails the UI hides) and "fall back to ListenBrainz" (/discover).
def _musicdb_discovery_get(path: str, timeout: float | None = None):
    if not _db_on():
        return None
    try:
        req = urllib.request.Request(_db_base() + path, headers=_musicdb_headers())
        with urllib.request.urlopen(req, timeout=timeout or _db_timeout()) as resp:
            payload = json.loads(resp.read().decode() or "{}")
    except Exception as exc:  # noqa: BLE001 - a dead store must never break a route
        log.debug("musicdb discovery get %s failed: %s", path, exc)
        return None
    return payload if isinstance(payload, dict) else None


def _musicdb_similar_items(md: dict) -> list[dict]:
    """Live ownership merge, exactly like _musicdb_artist_info does for discography rows."""
    try:
        idx = _owned_artist_index()
    except Exception:  # noqa: BLE001 - ownership is a nicety
        idx = {"byMbid": {}, "byName": {}}
    out = []
    for it in md.get("items") or []:
        if not isinstance(it, dict):
            continue
        row = dict(it)
        mbid = str(row.get("mbid") or "").lower()
        by_mbid = idx["byMbid"].get(mbid)
        match = by_mbid or idx["byName"].get(str(row.get("name") or "").strip().lower())
        row["owned"] = bool(match)
        row["artistId"] = match["id"] if match else None
        row["albumCount"] = match["albumCount"] if match else 0
        row["matchedBy"] = "mbid" if by_mbid else ("name" if match else None)
        out.append(row)
    return out
