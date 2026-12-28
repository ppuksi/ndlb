"""ndlb upstream/navidrome.py — moved verbatim from bridge.py at S2 (plan 1 v2)."""

from __future__ import annotations

import hashlib
import json
import secrets
import threading
import time
import urllib.error
import urllib.parse
import urllib.request

from ndlb.config import BridgeError, FETCH_ERRORS, NAVIDROME_PASS, NAVIDROME_URL, NAVIDROME_USER, OWNED_CACHE_TTL, log
from ndlb.parsers.misc import _is_mbid, _remix_plain, norm_title


_OWNED_LOCK = threading.Lock()

_OWNED_CACHE: dict[str, dict] = {}


def _get_json(url: str, headers: dict | None = None) -> object:
    req = urllib.request.Request(url, headers=headers or {})
    with urllib.request.urlopen(req, timeout=30) as resp:
        return json.load(resp)


def subsonic(endpoint: str, **params) -> dict:
    """Call a Subsonic endpoint using salted-token auth."""
    if not (NAVIDROME_USER and NAVIDROME_PASS):
        raise BridgeError("NAVIDROME_USER / NAVIDROME_PASS are not set")
    salt = secrets.token_hex(8)
    digest = hashlib.md5((NAVIDROME_PASS + salt).encode(), usedforsecurity=False)
    query = urllib.parse.urlencode({
        "u": NAVIDROME_USER, "t": digest.hexdigest(), "s": salt,
        "v": "1.16.1", "c": "navidrome-lidarr-bridge", "f": "json",
        **params,
    })
    payload = _get_json(f"{NAVIDROME_URL}/rest/{endpoint}?{query}")
    if not isinstance(payload, dict):
        raise BridgeError(f"{endpoint}: unexpected response body")
    # Navidrome answers auth failures with HTTP 200 and status "failed", so the
    # envelope is the only place a bad password shows up.
    body = payload.get("subsonic-response", {})
    if body.get("status") != "ok":
        raise BridgeError(f"{endpoint}: {body.get('error', {}).get('message', 'unknown error')}")
    return body


def starred_artists() -> dict[str, dict]:
    """Starred artist names -> {"id": Navidrome id, "mbid": tagged id or None}.

    The Navidrome id is carried along because disambiguating a shared name needs
    to know which albums the library actually holds for it.
    """
    body = subsonic("getStarred2")
    out: dict[str, dict] = {}
    for artist in body.get("starred2", {}).get("artist", []) or []:
        name = (artist.get("name") or "").strip()
        if not name:
            continue
        tagged = artist.get("musicBrainzId")
        entry = out.setdefault(name, {"id": artist.get("id"), "mbid": None})
        # A duplicate name must not erase an id seen on an earlier entry.
        if _is_mbid(tagged):
            entry["mbid"] = tagged.strip().lower()
    return out


def owned_titles(nd_artist_id: str) -> set[str]:
    """Normalised album titles the library holds for a Navidrome artist."""
    artist = subsonic("getArtist", id=nd_artist_id).get("artist", {})
    return {norm_title(a["name"]) for a in artist.get("album", []) if a.get("name")}


def _owned_artist_index() -> dict:
    """Owned Navidrome artists indexed by MBID and by lowercase name (OWNED_CACHE_TTL)."""
    now = time.time()
    with _OWNED_LOCK:
        cached = _OWNED_CACHE.get("idx")
    if cached is not None and now - cached["at"] < OWNED_CACHE_TTL:
        return cached
    body = subsonic("getArtists")
    by_mbid: dict[str, dict] = {}
    by_name: dict[str, dict] = {}
    for index in (body.get("artists") or {}).get("index") or []:
        for a in index.get("artist") or []:
            entry = {"id": a.get("id"), "name": a.get("name"),
                     "albumCount": int(a.get("albumCount") or 0)}
            mbid = (a.get("musicBrainzId") or "").strip().lower()
            if _is_mbid(mbid):
                by_mbid[mbid] = entry
            nm = (entry["name"] or "").strip().lower()
            if nm and (nm not in by_name or entry["albumCount"] > by_name[nm]["albumCount"]):
                by_name[nm] = entry
    idx = {"at": now, "byMbid": by_mbid, "byName": by_name}
    with _OWNED_LOCK:
        _OWNED_CACHE["idx"] = idx
    return idx


def _navidrome_owned_albums(artist_name: str, artist_mbid: str) -> tuple[dict[str, str], dict[str, str]]:
    """What Navidrome already holds for this artist, as Navidrome album ids:
    normalised album title -> album id, and release-group id -> album id."""
    idx = _owned_artist_index()
    entry = idx["byMbid"].get(artist_mbid) or idx["byName"].get((artist_name or "").strip().lower())
    if not entry:
        return {}, {}
    try:
        body = subsonic("getArtist", id=entry["id"])
    except FETCH_ERRORS as exc:
        log.warning("discover: could not list Navidrome albums for %r: %s", artist_name, exc)
        return {}, {}
    titles: dict[str, str] = {}
    mbids: dict[str, str] = {}
    for album in (body.get("artist") or {}).get("album") or []:
        album_id = str(album.get("id") or "")
        if not album_id:
            continue
        title = norm_title(album.get("name") or "")
        if title:
            titles.setdefault(title, album_id)
        album_mbid = (album.get("musicBrainzId") or "").strip().lower()
        if album_mbid:
            mbids.setdefault(album_mbid, album_id)
    return titles, mbids


def _library_artist(nd_artist_id: str) -> tuple[str, str, set[str], dict[str, str]]:
    """(name, tagged mbid, normalised owned titles, raw album name -> Navidrome album id).

    One getArtist call: the same call /missing makes, with the same no-such-id wording.
    """
    try:
        artist = subsonic("getArtist", id=nd_artist_id).get("artist", {})
    except FETCH_ERRORS as exc:
        if "Artist not found" in str(exc):
            raise BridgeError(f"no Navidrome artist with id {nd_artist_id!r}") from exc
        raise
    name = (artist.get("name") or "").strip()
    if not name:
        raise BridgeError(f"no Navidrome artist with id {nd_artist_id!r}")
    raw: dict[str, str] = {}
    for album in artist.get("album", []) or []:
        if isinstance(album, dict) and album.get("name"):
            raw.setdefault(str(album["name"]), str(album.get("id") or ""))
    return name, str(artist.get("musicBrainzId") or ""), {norm_title(t) for t in raw}, raw


def _nd_artist_id_by_name(name: str) -> str:
    """Navidrome artist id for an exact name (norm_title), preferring the one with albums."""
    want = norm_title(name)
    if not want:
        return ""
    try:
        body = subsonic("search3", query=name, artistCount=10, albumCount=0, songCount=0)
    except FETCH_ERRORS as exc:
        log.warning("artist id lookup failed for %r: %s", name, exc)
        return ""
    rows = ((body.get("searchResult3") or {}).get("artist")) or []
    best, best_albums = "", -1
    for a in rows:
        if not isinstance(a, dict):
            continue
        if norm_title(str(a.get("name") or "")) != want:
            continue
        try:
            albums = int(a.get("albumCount") or 0)
        except (TypeError, ValueError):
            albums = 0
        if albums > best_albums and a.get("id"):
            best_albums = albums
            best = str(a.get("id"))
    return best


_LIBTRACK_LOCK = threading.Lock()

_LIBTRACK_CACHE: dict[str, tuple[float, dict[str, str]]] = {}

_LIBRAW: dict[str, tuple[float, list[str]]] = {}   # raw (bracket-preserving) library titles

_LIBRAW_IDS: dict[str, tuple[float, dict[str, str]]] = {}  # _remix_plain(title) -> songId

LIBTRACK_TTL = 600.0


def _owned_artist_id(artist_name: str, artist_mbid: str | None) -> str | None:
    try:
        idx = _owned_artist_index()
    except FETCH_ERRORS:
        return None
    ent = None
    if artist_mbid:
        ent = idx["byMbid"].get((artist_mbid or "").lower())
    if not ent:
        ent = idx["byName"].get((artist_name or "").strip().lower())
    return str(ent["id"]) if ent else None


def _navidrome_artist_track_titles(artist_name: str, artist_mbid: str | None = None) -> dict[str, str]:
    """Normalised track titles the library holds for THIS artist (10 min cache).
    search3 matches any field, so hits are filtered: the song's artistId when the artist is
    owned, otherwise the song's artist name must equal the artist name."""
    name_key = (artist_name or "").strip().lower()
    if not name_key:
        return {}
    artist_id = _owned_artist_id(artist_name, artist_mbid)
    key = f"id:{artist_id}" if artist_id else f"name:{name_key}"
    now = time.time()
    with _LIBTRACK_LOCK:
        hit = _LIBTRACK_CACHE.get(key)
    if hit and now - hit[0] < LIBTRACK_TTL:
        return dict(hit[1])
    try:
        body = subsonic("search3", query=artist_name, songCount=500, songOffset=0,
                        artistCount=0, albumCount=0)
    except FETCH_ERRORS as exc:
        log.warning("top-songs: Navidrome search3 failed for %r: %s", artist_name, exc)
        return {}
    songs = ((body.get("searchResult3") or {}).get("song")) or []
    want_name = norm_title(artist_name)
    titles: dict[str, str] = {}
    raws: list[str] = []
    raw_ids: dict[str, str] = {}
    for s in songs:
        if not isinstance(s, dict):
            continue
        if artist_id:
            if str(s.get("artistId") or "") != artist_id:
                continue
        elif norm_title(str(s.get("artist") or "")) != want_name:
            continue
        title = norm_title(str(s.get("title") or ""))
        if title and title not in titles:
            titles[title] = str(s.get("id") or "")
        raw = str(s.get("title") or "")
        if raw:
            raws.append(raw)
            # bracket-exact key: a remix/variant title is NOT the plain track (norm_title
            # strips the parenthetical, which marked "In And Out Of Love" owned by a library
            # that only holds "In And Out Of Love (The Blizzard Remix)").
            raw_ids.setdefault(_remix_plain(raw), str(s.get("id") or ""))
    with _LIBTRACK_LOCK:
        _LIBTRACK_CACHE[key] = (now, titles)
        _LIBRAW[key] = (now, raws)
        _LIBRAW_IDS[key] = (now, raw_ids)
    return titles


def _navidrome_album_track_titles(album_id: str) -> set[str]:
    try:
        body = subsonic("getAlbum", id=album_id)
    except FETCH_ERRORS as exc:
        log.warning("album detail: getAlbum %s failed: %s", album_id, exc)
        return set()
    songs = (body.get("album") or {}).get("song") or []
    titles = {norm_title(str(s.get("title") or "")) for s in songs if isinstance(s, dict)}
    titles.discard("")
    return titles


def _navidrome_album_track_ids(album_id: str) -> dict[str, str]:
    """norm_title -> Navidrome songId for the songs of one library album (empty on failure)."""
    try:
        body = subsonic("getAlbum", id=album_id)
    except FETCH_ERRORS as exc:
        log.warning("album detail: getAlbum %s failed: %s", album_id, exc)
        return {}
    songs = (body.get("album") or {}).get("song") or []
    out: dict[str, str] = {}
    for s in songs:
        if not isinstance(s, dict):
            continue
        key = norm_title(str(s.get("title") or ""))
        if key and s.get("id"):
            out.setdefault(key, str(s["id"]))
    return out


def _owned_titles_for_artist(artist: str) -> dict[str, str]:
    if not artist:
        return {}
    try:
        return _navidrome_artist_track_titles(artist, None)
    except Exception:  # noqa: BLE001 - ownership is best-effort on charts
        return {}


def _owned_titles_many(artists: list[str]) -> dict[str, dict[str, str]]:
    """Per-artist owned track titles, fetched concurrently (Navidrome search3, 10 min cache)."""
    from concurrent.futures import ThreadPoolExecutor
    unique = sorted({a for a in artists if a})
    out: dict[str, set[str]] = {}
    if not unique:
        return out
    with ThreadPoolExecutor(max_workers=8) as ex:
        for artist, titles in zip(unique, ex.map(_owned_titles_for_artist, unique)):
            out[artist] = titles
    return out


def _owned_plain_ids(artist: str, mbid: str | None = None) -> dict[str, str]:
    """Bracket-exact owned track map for an artist: `_remix_plain(title)` -> songId.

    Top songs use this instead of the norm_title map: norm_title strips the parenthetical, so
    "In And Out Of Love" matched a library that only holds "(The Blizzard Remix)" and the
    golden play started the remix (owner, 2026-12-19).
    """
    if not artist:
        return {}
    try:
        _navidrome_artist_track_titles(artist, mbid)   # warms _LIBRAW_IDS
    except Exception:  # noqa: BLE001 - ownership is best-effort
        return {}
    artist_id = _owned_artist_id(artist, mbid)
    key = f"id:{artist_id}" if artist_id else f"name:{(artist or '').strip().lower()}"
    with _LIBTRACK_LOCK:
        hit = _LIBRAW_IDS.get(key)
    return dict(hit[1]) if hit else {}


def _owned_plain_set(artist: str, owned_map: dict | None = None) -> set[str]:
    """Bracket-preserving owned keys for an artist (chart / search rows).

    `owned_map` is the norm_title -> id map already computed for a batch; when it is given we still
    read the raw titles from the cache that populating it filled in, so the caller pays nothing.
    """
    if not artist:
        return set()
    try:
        _owned_remix_plain(artist)   # warms _LIBRAW via _navidrome_artist_track_titles
    except Exception:  # noqa: BLE001
        pass
    artist_id = _owned_artist_id(artist, None)
    key = f"id:{artist_id}" if artist_id else f"name:{(artist or '').strip().lower()}"
    with _LIBTRACK_LOCK:
        hit = _LIBRAW.get(key)
    if not hit:
        return set()
    return {_remix_plain(t) for t in hit[1]}


def _owned_remix_plain(artist: str) -> set[str]:
    """Library titles for this artist, bracket-preserving (`_remix_plain`), for /remixes ownership.

    norm_title() strips "(PvD's E-Werk Club Mix)" so every remix of an owned song looked owned.
    """
    if not artist:
        return set()
    try:
        _navidrome_artist_track_titles(artist, None)   # populates the raw cache as a side effect
    except Exception:  # noqa: BLE001
        pass
    artist_id = _owned_artist_id(artist, None)
    key = f"id:{artist_id}" if artist_id else f"name:{(artist or '').strip().lower()}"
    with _LIBTRACK_LOCK:
        hit = _LIBRAW.get(key)
    if not hit:
        return set()
    return {_remix_plain(t) for t in hit[1]}


def _dj_sets_lib_stamp() -> str:
    """Cheap library-change stamp for the DJ-sets shelf: newest album id + created time.

    One getAlbumList2 call (~30 ms). The shelf row is cached 12 h, which hid a set downloaded an
    hour ago from "Recently added" and from the library list until the cache expired (the owner
    hit exactly that). Recomputing the scan when the newest album changed costs ~1.4 s and is
    done only when something new actually landed."""
    try:
        body = subsonic("getAlbumList2", type="newest", size=1)
    except FETCH_ERRORS as exc:
        log.warning("dj-sets library stamp failed: %s", exc)
        return ""
    rows = ((body.get("albumList2") or {}).get("album")) or []
    if not rows or not isinstance(rows[0], dict):
        return ""
    return f"{rows[0].get('id') or ''}|{rows[0].get('created') or ''}"


_MIX_ALBUM_CACHE: dict[str, tuple[float, str]] = {}

_MIX_ALBUM_TTL = 1800

_MIX_ALBUM_MISS_TTL = 120


def _mix_album_id(title: str) -> str:
    """Navidrome album id for a mix title (so the client can offer the golden library play)."""
    key = norm_title(title or "")
    if not key:
        return ""
    now = time.time()
    hit = _MIX_ALBUM_CACHE.get(key)
    if hit is not None:
        ttl = _MIX_ALBUM_TTL if hit[1] else _MIX_ALBUM_MISS_TTL
        if now - float(hit[0]) < ttl:
            return hit[1]
    try:
        body = subsonic("search3", query=title, albumCount=8, artistCount=0, songCount=0)
    except Exception as exc:  # noqa: BLE001 - never cache a transient Navidrome failure
        log.warning("mix album lookup failed for %r: %s", title, exc)
        return ""
    albums = ((body.get("searchResult3") or {}).get("album")) or []
    album_id = ""
    for al in albums:
        if norm_title(str(al.get("name") or "")) == key:
            album_id = str(al.get("id") or "")
            break
    if not album_id and albums:
        # a Navidrome album can carry a suffix the video title lacks (or the other way round):
        # accept a containment match only when the shorter title is nearly the whole title
        cands: list[tuple[int, str]] = []
        for al in albums:
            n = norm_title(str(al.get("name") or ""))
            aid = str(al.get("id") or "")
            if not n or not aid:
                continue
            short, long_ = (n, key) if len(n) <= len(key) else (key, n)
            if len(short) >= 12 and short in long_ and len(short) >= 0.8 * len(long_):
                cands.append((len(short), aid))
        if cands:
            cands.sort(reverse=True)
            album_id = cands[0][1]
    _MIX_ALBUM_CACHE[key] = (now, album_id)
    return album_id


def _navidrome_artist_id_for_name(name: str) -> str | None:
    body = subsonic("search3", query=name, artistCount=10, songCount=0, albumCount=0)
    for a in (body.get("searchResult3") or {}).get("artist") or []:
        if (a.get("name") or "").strip().lower() == name.strip().lower():
            return a.get("id")
    return None


def _landed_song_id(artist: str, title: str) -> str:
    """Navidrome song id for a track the single-song lane just filed ("" until Navidrome scans it).

    Fresh search3 (no 10 min artist-map cache: the file is seconds old). Bracket-exact title
    match with the artist in the song's artist/albumArtist; a unique title-only exact match is
    accepted when the artist pass finds nothing (the lane tags the file under the requested
    artist, so the artist pass is normally the hit). Without this id the app can only show the
    dead "In library" badge after a fetch instead of the golden play."""
    artist = (artist or "").strip()
    title = (title or "").strip()
    if not artist or not title:
        return ""
    try:
        body = subsonic("search3", query=title, songCount=40, songOffset=0,
                        artistCount=0, albumCount=0)
    except FETCH_ERRORS as exc:
        log.debug("landed song id: search3 failed for %r: %s", title, exc)
        return ""
    songs = [s for s in ((body.get("searchResult3") or {}).get("song") or [])
             if isinstance(s, dict)]
    want_title = _remix_plain(title)
    want_artist = norm_title(artist)
    hits: list[dict] = []
    for s in songs:
        if _remix_plain(str(s.get("title") or "")) != want_title:
            continue
        hits.append(s)
        who = f"{norm_title(str(s.get('artist') or ''))} {norm_title(str(s.get('albumArtist') or ''))}"
        if want_artist and want_artist in who and s.get("id"):
            return str(s["id"])
    if len(hits) == 1 and hits[0].get("id"):
        return str(hits[0]["id"])
    return ""


def _invalidate_artist_track_cache() -> None:
    """Drop the cached per-artist owned-track maps (10 min TTL) after a single lands.

    `/top-songs`, `/artist`, `/remixes` and the chart rows read ownership from
    `_LIBTRACK_CACHE` / `_LIBRAW` / `_LIBRAW_IDS`. Without this the row kept answering
    `owned: false` after the download button had finished, so the UI fell back to the
    download button and only a second POST (tracklane `already`) restored the golden play.
    """
    with _LIBTRACK_LOCK:
        _LIBTRACK_CACHE.clear()
        _LIBRAW.clear()
        _LIBRAW_IDS.clear()


def _stamp_landed_song_id(payload: object) -> object:
    """Add `songId` to a finished track job (tracklane reports the file path, not a Navidrome id)."""
    if not isinstance(payload, dict) or payload.get("status") != "done":
        return payload
    if payload.get("songId"):
        return payload
    sid = _landed_song_id(str(payload.get("artist") or ""), str(payload.get("title") or ""))
    if sid:
        payload["songId"] = sid
        # the file is in Navidrome now: the cached owned-track maps are stale for this artist
        _invalidate_artist_track_cache()
    return payload
