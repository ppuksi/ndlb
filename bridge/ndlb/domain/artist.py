"""ndlb domain/artist.py — moved verbatim from bridge.py at S3 (plan 1 v2)."""

from __future__ import annotations

import os
import re
import threading
import time
import urllib.error
import urllib.parse
import urllib.request

from ndlb.cache import _kick_async, _load, _save
from ndlb.config import ALBUM_TTL, ARTIST_FALLBACK_TTL, ARTIST_IMAGE_TTL, ARTIST_RESOLVE_TTL, ARTIST_RESOLVE_UNRESOLVED_TTL, ARTIST_TTL, BridgeError, FETCH_ERRORS, GENRE_TTL, MUSICDB_ENABLED, STATE_DIR, TOP_SONGS_TTL, log
from ndlb.parsers.misc import _ASOT_TITLE, _is_mbid, _mb_rows, _remix_plain, _row_type, _split_dz, norm_title
from ndlb.store import _db_hit, _db_label, _db_limited_key, _db_load, _db_normal_ttl, _db_queue_refresh, _db_retention, _db_stale, _db_store
from ndlb.upstream.deezer import _DEEZER_SUFFIX, _TOP_CACHE, _TOP_LOCK, _deezer_albums_for, _deezer_artist_candidates, _deezer_artist_image, _deezer_get, _library_deezer_albums, _top_cache_load, _top_cache_save
from ndlb.upstream.lidarr import lidarr_lookup
from ndlb.upstream.musicbrainz import _ARTIST_LOCK, _fetch_release_group, _mb_browse_release_groups, _mb_get, _mb_name_candidates
from ndlb.upstream.musicdb import _musicdb_artist_image, _musicdb_artist_info, _musicdb_artist_search, _musicdb_artist_usable, _musicdb_enqueue, _musicdb_genre, _musicdb_get_soft, _musicdb_post, _musicdb_release_group, _musicdb_top_songs
from ndlb.upstream.navidrome import _library_artist, _navidrome_album_track_ids, _navidrome_artist_track_titles, _navidrome_owned_albums, _owned_artist_index, _owned_plain_ids, owned_titles
from ndlb.upstream.wiki import _artist_bio


# --- Discover artist detail cache (item 4 follow-up) ----------------------------------
ARTIST_CACHE_PATH = os.path.join(STATE_DIR, "artist_cache.json")

_ARTIST_CACHE: dict[str, dict] = {}

_ARTIST_IMAGES: dict[str, dict] = {}

_ARTIST_LOADED = [False]


def resolve(name: str, nd_artist_id: str | None = None) -> tuple[str | None, str, list[dict]]:
    """Map an artist name to a MusicBrainz id.

    Returns (mbid, reason, candidates). The library decides, not the name: a
    candidate is right when its catalogue contains albums already owned. When
    several artists share a name, that picks the one; when only one artist
    carries the name, it still has to pass, because being the only match is not
    the same as being the right band. Only a name that nothing distinguishes,
    or that everything contradicts, is left for a human.

    The check is a veto, never a requirement. A catalogue that cannot be read,
    or that lists nothing, proves nothing and lets the match stand.

    A failed lookup must never abort the caller's whole sync, so every network
    and decoding error is turned into an unresolved result.
    """
    try:
        results = lidarr_lookup(name)
    except FETCH_ERRORS as exc:
        return None, f"lookup failed: {type(exc).__name__}: {exc}", []

    exact = [
        a for a in results
        if isinstance(a, dict)
        and a.get("artistName", "").strip().lower() == name.lower()
        and _is_mbid(a.get("foreignArtistId"))
    ]
    if not exact:
        return None, "not found in MusicBrainz", []

    if not nd_artist_id:
        if len(exact) == 1:
            return exact[0]["foreignArtistId"], "ok", []
        return None, f"ambiguous: {len(exact)} artists share this name", [
            {"mbid": a["foreignArtistId"], "disambiguation": a.get("disambiguation") or ""}
            for a in exact
        ]

    try:
        owned = owned_titles(nd_artist_id)
    except FETCH_ERRORS as exc:
        if len(exact) == 1:
            # Nothing to check it against, and nothing else it could be.
            return exact[0]["foreignArtistId"], "ok", []
        return None, f"ambiguous, and the library could not be read: {exc}", []

    if len(exact) == 1:
        only = exact[0]
        mbid = only["foreignArtistId"]
        overlap, catalogue = catalogue_overlap(mbid, owned)
        if overlap or not catalogue:
            return mbid, "ok", []
        return None, (
            f"the only MusicBrainz artist by this name lists {catalogue} albums "
            f"and shares none of the {len(owned)} the library holds"
        ), [{"mbid": mbid,
             "disambiguation": only.get("disambiguation") or "",
             "albums_in_common": []}]

    winner, report = disambiguate(exact, owned)
    if winner is None:
        return None, (f"ambiguous: {len(exact)} artists share this name, and none "
                      f"of their catalogues is a better match for what is owned"), report
    log.info("%r disambiguated by discography -> %s (%s)",
             name, winner["foreignArtistId"], winner.get("disambiguation") or "no note")
    return winner["foreignArtistId"], "ok", []


def _artist_cache_load() -> None:
    """Lazy-load the persisted artist cache (caller holds _ARTIST_LOCK)."""
    if _ARTIST_LOADED[0]:
        return
    _ARTIST_LOADED[0] = True
    raw = _load(ARTIST_CACHE_PATH, {})
    if isinstance(raw, dict):
        arts = raw.get("artists")
        imgs = raw.get("images")
        if isinstance(arts, dict):
            for key, entry in arts.items():
                if isinstance(entry, dict) and isinstance(entry.get("data"), dict):
                    # A failed/empty discography from an older build must never be served
                    # as a fresh answer; make the next /artist call retry upstream.
                    if entry.get("partial") and not ((entry["data"].get("discography") or [])
                                                     or (entry["data"].get("singles") or [])):
                        continue
                    if entry.get("partial"):
                        entry = {**entry, "fallback": True}
                    _ARTIST_CACHE[str(key)] = entry
        if isinstance(imgs, dict):
            for key, entry in imgs.items():
                if isinstance(entry, dict):
                    _ARTIST_IMAGES[str(key)] = entry


def _artist_cache_save() -> None:
    try:
        with _ARTIST_LOCK:
            snapshot = {"artists": dict(_ARTIST_CACHE), "images": dict(_ARTIST_IMAGES)}
            _save(ARTIST_CACHE_PATH, snapshot)
    except OSError as exc:
        log.warning("could not persist the artist cache: %s", exc)


def _deezer_artist_albums(name: str, mbid: str | None) -> list[dict]:
    """Album/single/EP rows from Deezer when MusicBrainz is not answering.

    Exact-name artist identity only (never a fuzzy first hit), same row shape as the
    MusicBrainz discography so the app's Request/owned code keeps working. Deezer albums
    carry no release-group mbid, so ownership falls back to title matching. " - Single" /
    " - EP" suffixes and ASOT-style podcast titles are stripped before dedupe.
    """
    deezer_id, _matched = _deezer_artist_identity(name, mbid)
    if not deezer_id:
        return []
    payload = _deezer_get(f"/artist/{deezer_id}/albums?limit=100")
    out: list[dict] = []
    seen: set[str] = set()
    for alb in payload.get("data") or []:
        if not isinstance(alb, dict):
            continue
        title = str(alb.get("title") or "").strip()
        suffix = _DEEZER_SUFFIX.search(title)
        if suffix:
            title = title[:suffix.start()].strip()
        if not title or _ASOT_TITLE.search(title):
            continue
        key = norm_title(title)
        if key in seen:
            continue
        seen.add(key)
        date = str(alb.get("release_date") or "")
        out.append({"mbid": "", "title": title,
                    "year": date[:4] if date[:4].isdigit() else "",
                    "cover": str(alb.get("cover_medium") or alb.get("cover") or ""),
                    "type": _row_type(alb), "source": "deezer"})
    out.sort(key=lambda a: a.get("year") or "0000", reverse=True)
    return out


def _fetch_artist_info(mbid: str) -> dict:
    """Fetch one artist from MusicBrainz (+ Wikipedia bio, Deezer picture); returns cache entry."""
    artist = _mb_get(f"artist/{mbid}", {"inc": "url-rels+tags+genres+aliases"})
    name = artist.get("name")
    if not name:
        raise BridgeError(f"MusicBrainz has no artist {mbid}")
    links: list[dict] = []
    seen_types: set[str] = set()
    for rel in artist.get("relations") or []:
        if not isinstance(rel, dict):
            continue
        url_obj = rel.get("url")
        url = url_obj.get("resource") if isinstance(url_obj, dict) else None
        rtype = rel.get("type")
        if not (isinstance(url, str) and url.startswith("http") and isinstance(rtype, str)):
            continue
        key = rtype.lower()
        if key in seen_types and key not in ("wikipedia",):
            continue
        seen_types.add(key)
        links.append({"type": rtype, "url": url})
    wiki_url = next((l["url"] for l in links if "wikipedia" in l["type"].lower()), None)
    tags = []
    for tag in sorted(artist.get("tags") or [], key=lambda x: int(x.get("count") or 0), reverse=True):
        if isinstance(tag, dict) and tag.get("name"):
            tags.append(str(tag["name"]))
        if len(tags) >= 6:
            break
    genres = [str(g.get("name")) for g in (artist.get("genres") or [])
              if isinstance(g, dict) and g.get("name")][:4]
    life = artist.get("life-span") if isinstance(artist.get("life-span"), dict) else {}
    area = artist.get("area") if isinstance(artist.get("area"), dict) else {}
    begin_area = artist.get("begin-area") if isinstance(artist.get("begin-area"), dict) else None

    now = time.time()
    with _ARTIST_LOCK:
        _artist_cache_load()
        img_entry = _ARTIST_IMAGES.get(mbid)
    image = None
    if isinstance(img_entry, dict) and now - float(img_entry.get("at") or 0) < ARTIST_IMAGE_TTL:
        image = img_entry.get("url")
    if not image:
        image = _deezer_artist_image(str(name))
        if image:
            with _ARTIST_LOCK:
                _ARTIST_IMAGES[mbid] = {"at": now, "url": image}
            _artist_cache_save()

    skips = {"live", "compilation", "demo", "soundtrack", "remix", "dj-mix", "mixtape/street",
             "spokenword", "interview", "audiobook"}
    albums: list[dict] = []
    singles: list[dict] = []
    partial = False
    try:
        # Album stays 5 pages; singles/EPs are browsed too and live in their own array
        # (the mobile client and the UI treat `discography` as the studio-album list).
        # 4 x 100 singles is the 400-row cap, EPs are one page. All behind ARTIST_TTL.
        groups = _mb_browse_release_groups(mbid, "album", 5, skips)
        groups += _mb_browse_release_groups(mbid, "single", 4, set())
        groups += _mb_browse_release_groups(mbid, "ep", 1, set())
        albums, singles = _mb_rows(groups, skips)
    except Exception as exc:  # noqa: BLE001 - the discography is optional, the artist card is not
        log.warning("release-group lookup failed for %s: %s", mbid, exc)
        partial = True
    source = "musicbrainz"
    if partial or not (albums or singles):
        # MusicBrainz 502/503/504 (or an empty answer): get a usable discography elsewhere
        # instead of freezing an empty list. Mark where the list came from.
        try:
            dz = _deezer_artist_albums(str(name), mbid)
        except Exception as exc:  # noqa: BLE001 - the artist card survives a Deezer outage
            log.warning("deezer album fallback failed for %s: %s", mbid, exc)
            dz = []
        if dz:
            albums, singles = _split_dz(dz)
            source, partial = "deezer", False
        else:
            source = "none"

    data = {
        "mbid": mbid,
        "name": str(name),
        "sortName": artist.get("sort-name") or "",
        "disambiguation": artist.get("disambiguation") or "",
        "type": artist.get("type") or "",
        "gender": artist.get("gender") or "",
        "country": artist.get("country") or "",
        "area": area.get("name") or "",
        "begin": life.get("begin") or "",
        "end": life.get("end") or "",
        "ended": bool(life.get("ended")),
        "tags": tags,
        "genres": genres,
        "links": links,
        "image": image,
        # Exact article title from the MB wikipedia url-rel or the Wikidata
        # sitelinks; local Kiwix first, online Wikipedia as fallback.
        "bio": _artist_bio(mbid, links, name, str(artist.get("country") or ""),
                           str(area.get("name") or "")),
        "discography": albums,
        "singles": singles,
        "discographySource": source,
    }
    return {"at": now, "data": data, "partial": partial, "fallback": source == "deezer"}


def _artist_payload(mbid: str, entry: dict | None, fresh: bool) -> dict:
    """Build the /artist response (same keys as before) with fresh ownership flags."""
    data = dict((entry or {}).get("data") or {})
    owned_idx = _owned_artist_index()
    by_mbid = owned_idx["byMbid"].get(mbid)
    match = by_mbid or owned_idx["byName"].get((data.get("name") or "").strip().lower())
    matched_by = "mbid" if by_mbid else ("name" if match else None)
    owned_titles: dict[str, str] = {}
    owned_mbids: dict[str, str] = {}
    if match:
        owned_titles, owned_mbids = _navidrome_owned_albums(data.get("name") or "", mbid)

    def _rows(rows: list) -> list[dict]:
        out = []
        for album in rows or []:
            if not isinstance(album, dict):
                continue
            title = str(album.get("title") or "")
            album_mbid = str(album.get("mbid") or "").lower()
            album_id = owned_mbids.get(album_mbid) or owned_titles.get(norm_title(title))
            out.append({**album, "owned": bool(album_id), "albumId": album_id})
        return out

    discography = _rows(data.get("discography") or [])
    singles = _rows(data.get("singles") or [])
    counts = {"album": 0, "single": 0, "ep": 0}
    for row in discography + singles:
        t = str(row.get("type") or "").lower()
        if t in counts:
            counts[t] += 1
    partial = bool((entry or {}).get("partial"))
    return {"artist": data, "discography": discography, "owned": bool(match),
            "discographyError": partial and not discography,
            "discographySource": data.get("discographySource") or "none",
            "partial": partial,
            "artistId": match["id"] if match else None,
            "albumCount": match["albumCount"] if match else 0,
            "matchedBy": matched_by, "cached": fresh,
            "singles": singles, "discographyCounts": counts,
            "generatedAt": int((entry or {}).get("at") or 0)}


def _musicdb_artist_by_navidrome(nd_artist_id: str, refresh: bool = False):
    """musicdb-first /artist?id=; library-id ownership merged live; None -> legacy path."""
    if not MUSICDB_ENABLED:
        return None
    if refresh:
        _musicdb_post("/resolve", {"navidrome_id": nd_artist_id})
    md = _musicdb_get_soft("/artist/by-navidrome/" + urllib.parse.quote(nd_artist_id, safe=""))
    if not isinstance(md, dict) or (md.get("pending") and not _musicdb_artist_usable(md)):
        if not refresh:
            _musicdb_enqueue("resolve", nd_artist_id, 9)
        return None
    if not md.get("resolved"):
        return md                      # the unresolved shape is already the bridge's shape
    try:
        _name, _tag, _owned, raw = _library_artist(nd_artist_id)
    except Exception:  # noqa: BLE001 - keep musicdb's snapshot flags
        raw = {}
    if raw:
        owned_titles = {norm_title(k): v for k, v in raw.items()}
        for row in (md.get("discography") or []) + (md.get("singles") or []):
            if not isinstance(row, dict):
                continue
            hit = owned_match(set(owned_titles), str(row.get("title") or ""))
            album_id = owned_titles.get(hit) if hit else None
            row["owned"] = bool(album_id)
            row["albumId"] = album_id
    md.setdefault("artistId", nd_artist_id)
    md["libraryId"] = nd_artist_id
    md["cached"] = True
    if isinstance(md.get("artist"), dict):
        md["artist"]["discography"] = md.get("discography") or []
        md["artist"]["singles"] = md.get("singles") or []
    return md


def artist_info(mbid: str, refresh: bool = False) -> dict:
    """GET /artist?mbid= — cached MB/Wikipedia/Deezer detail + fresh ownership flags.

    A failed/empty discography is NEVER cached: the phone's retry must reach MusicBrainz
    (and the Deezer fallback) again instead of re-reading a 5-minute-old failure.
    """
    mbid = (mbid or "").strip().lower()
    if not _is_mbid(mbid):
        raise BridgeError(f"{mbid!r} is not a MusicBrainz id")
    now = time.time()

    md = _musicdb_artist_info(mbid, refresh)
    if md is not None:
        return md
    with _ARTIST_LOCK:
        _artist_cache_load()
        entry = _ARTIST_CACHE.get(mbid)
    ttl = ARTIST_FALLBACK_TTL if isinstance(entry, dict) and entry.get("fallback") else ARTIST_TTL
    fresh = isinstance(entry, dict) and not refresh and now - float(entry.get("at") or 0) < ttl
    if fresh:
        _db_hit("artist", mbid)
    if not fresh:
        if not refresh:
            stale = _db_stale("artist", mbid, _db_label(mbid=mbid))
            if stale is not None:
                return stale
            # Never block on MusicBrainz here: a cold artist fetch measured 120 s+ while MB was
            # slow. Kick the blocking path in the background, serve the cached card when there is
            # one, and otherwise answer `pending` at once (the client polls until it lands).
            _kick_async(("artist", mbid), artist_info, mbid, True)
            cached_data = dict((entry or {}).get("data") or {}) if isinstance(entry, dict) else {}
            if cached_data.get("discography") or cached_data.get("singles"):
                return _artist_payload(mbid, entry if isinstance(entry, dict) else None, False)
            return {"artist": {"mbid": mbid, "name": str(cached_data.get("name") or "")},
                    "discography": [], "singles": [], "discographyError": False,
                    "discographySource": "pending",
                    "discographyCounts": {"album": 0, "single": 0, "ep": 0},
                    "pending": True, "owned": False, "artistId": None}
        previous = entry if isinstance(entry, dict) else None
        try:
            new = _fetch_artist_info(mbid)
        except Exception as exc:  # noqa: BLE001 - MB's artist lookup itself 502'd
            log.warning("artist fetch failed for %s: %s (last-good card + Deezer)", mbid, exc)
            new = None
        if new is None:
            prev_data = dict((previous or {}).get("data") or {})
            name = str(prev_data.get("name") or "")
            dz: list[dict] = []
            if name:
                try:
                    dz = _deezer_artist_albums(name, mbid)
                except Exception as exc:  # noqa: BLE001
                    log.warning("deezer album fallback failed for %s: %s", mbid, exc)
            if dz:
                dz_albums, dz_singles = _split_dz(dz)
                new = {"at": now, "data": {**prev_data, "discography": dz_albums,
                                            "singles": dz_singles,
                                            "discographySource": "deezer"},
                       "partial": False, "fallback": True}
        if isinstance(new, dict):
            if new.get("partial"):
                # 502/503/504 or a 0-row answer: serve the last-good list (or [] + partial)
                # without writing ANY cache entry, so the next request retries upstream.
                log.warning("not caching a failed discography for %s", mbid)
                prev_data = dict((previous or {}).get("data") or {})
                entry = {"at": float((previous or {}).get("at") or now),
                         "data": {**prev_data,
                                  "discography": prev_data.get("discography") or [],
                                  "singles": prev_data.get("singles") or [],
                                  "discographySource": prev_data.get("discographySource") or "none"},
                         "partial": True, "fallback": True}
            else:
                with _ARTIST_LOCK:
                    _ARTIST_CACHE[mbid] = new
                _artist_cache_save()
                entry = new
        if entry is None:
            entry = {"at": now, "data": {"mbid": mbid, "discography": [],
                                          "discographySource": "none"},
                     "partial": True, "fallback": True}
        fresh = False
    answer = _artist_payload(mbid, entry if isinstance(entry, dict) else None, fresh)
    # Write-through: only a successful, non-empty upstream answer (never partial/empty/error).
    if not answer.get("discographyError") and (answer.get("discography") or answer.get("singles")):
        _db_store("artist", mbid, _db_label(mbid=mbid), answer)
    return answer


# --- GET /artist?id=<Navidrome artist id> ----------------------------------------------------
# The library's artist page only has a Navidrome id, while /artist?mbid= is keyed on a
# MusicBrainz id the library does not carry (and Navidrome's musicBrainzId tag cannot be
# trusted). Resolve once, remember it, then serve exactly the /artist?mbid= payload.
ARTIST_RESOLVE_PATH = os.path.join(STATE_DIR, "artist_resolve_cache.json")

VARIOUS_ARTISTS_MBID = "89ad4ac3-54be-368b-8c30-5dc2e22cd6cc"

_ARTIST_RESOLVE_LOCK = threading.Lock()

_ARTIST_RESOLVE_CACHE: dict[str, dict] = {}

_ARTIST_RESOLVE_LOADED = [False]


def _artist_resolve_load() -> None:
    """Lazy-load the persisted (nd id) -> (mbid | unresolved, at) map; caller holds the lock."""
    if _ARTIST_RESOLVE_LOADED[0]:
        return
    _ARTIST_RESOLVE_LOADED[0] = True
    for key, entry in _load(ARTIST_RESOLVE_PATH, {}).items():
        if isinstance(entry, dict):
            _ARTIST_RESOLVE_CACHE[str(key)] = entry


def _artist_resolve_save() -> None:
    try:
        with _ARTIST_RESOLVE_LOCK:
            _save(ARTIST_RESOLVE_PATH, dict(_ARTIST_RESOLVE_CACHE))
    except OSError as exc:
        log.warning("could not persist the artist resolution cache: %s", exc)


_CREDIT_SPLIT = re.compile(
    r"\s*(?:,|&|\b(?:feat\.?|featuring|presents|with|vs\.?)\b)\s*", re.I)


def _credit_base(name: str) -> str:
    """Leading credit of a compound artist name: 'Armin van Buuren presents' -> 'Armin van Buuren'.

    Only a fallback when MusicBrainz has no artist under the full string (a Navidrome track
    credit like 'Armin Van Buuren & DJ Shah' otherwise dead-ended as "could not be matched").
    """
    raw = (name or "").strip()
    head = _CREDIT_SPLIT.split(raw, maxsplit=1)[0].strip(" -")
    if not head or len(head) < 3 or head.lower() == raw.lower():
        return ""
    return head


def _library_candidates(name: str, tagged: str, owned: set[str],
                        strict: bool = False) -> list[dict]:
    """Ordered candidate list scored by owned-album overlap, at most 5 paced MB lookups.

    strict=True lets a MusicBrainz fetch error propagate instead of becoming "no match": a 503
    must fail the resolve job (which retries) and never be stored as a permanent `none`."""
    budget = [5]

    def overlap(mbid: str) -> int:
        if budget[0] <= 0:
            return 0
        budget[0] -= 1
        hits, _total = catalogue_overlap(mbid, owned)
        return len(hits)

    scored: list[dict] = []
    seen: set[str] = set()
    tag = (tagged or "").strip().lower()
    by_tag = False
    if _is_mbid(tag) and tag != VARIOUS_ARTISTS_MBID and owned:
        common = overlap(tag)
        if common:
            by_tag = True
            scored.append({"mbid": tag, "name": name, "disambiguation": "",
                           "type": "", "country": "", "score": 100,
                           "albumsInCommon": common, "resolvedBy": "library-tag"})
            seen.add(tag)
    if not by_tag:
        try:
            cands = _mb_name_candidates(name)
        except FETCH_ERRORS as exc:
            if strict:
                raise
            log.warning("artist name search failed for %r: %s", name, exc)
            cands = []
        if not cands:
            # 'X presents', 'X & Y' collab credits: retry with the leading artist name.
            base = _credit_base(name)
            if base:
                try:
                    cands = _mb_name_candidates(base)
                    if cands:
                        log.info("artist resolve: %r -> credit base %r", name, base)
                except FETCH_ERRORS as exc:
                    if strict:
                        raise
                    log.warning("artist name search failed for credit base %r: %s", base, exc)
                    cands = []
        # Exact SPELLING is the last tie-breaker the overlap count cannot give: a library credit
        # "FISHER" is the artist FISHER, not "Fisher" (singer), "Fisher" (duo), ... — when exactly
        # one candidate carries the same spelling, the overlap tie at 0 must not throw it away.
        if len(cands) > 1:
            exact_case = [c for c in cands if str(c.get("name") or "").strip() == name.strip()]
            if len(exact_case) == 1:
                cands = exact_case
        for cand in cands:
            if cand["mbid"] in seen:
                continue
            seen.add(cand["mbid"])
            cand["albumsInCommon"] = overlap(cand["mbid"])
            cand["resolvedBy"] = "library-name"
            scored.append(cand)
    return scored


def _library_pick(scored: list[dict]) -> dict | None:
    """Most overlapping wins; ties (including a tie at zero) are not an answer."""
    if not scored:
        return None
    ranked = sorted(scored, key=lambda c: (c["albumsInCommon"], c["score"]), reverse=True)
    if len(ranked) > 1 and ranked[0]["albumsInCommon"] == ranked[1]["albumsInCommon"]:
        return None
    return ranked[0]


def _library_evidence_pick(scored: list[dict], name: str, raw_titles: dict[str, str]) -> dict | None:
    """Only for an all-zero tie: separate the candidates with Deezer evidence, never a guess."""
    evidence = _library_deezer_albums(name, raw_titles)
    if not evidence:
        return None
    hits_by_mbid: dict[str, int] = {}
    for cand in scored[:5]:
        try:
            # _mb_get has the pace + retry/backoff the raw musicbrainz_albums() lacks.
            rgs = _mb_get("release-group", {"artist": cand["mbid"], "type": "album", "limit": "100"})
        except FETCH_ERRORS as exc:
            log.warning("evidence discography lookup failed for %s: %s", cand["mbid"], exc)
            continue
        albums = {norm_title(str(g.get("title") or "")) for g in (rgs.get("release-groups") or [])
                  if isinstance(g, dict) and g.get("primary-type") == "Album" and g.get("title")}
        hits_by_mbid[cand["mbid"]] = len({a for a in albums if owns_title(evidence, a)})
    if not hits_by_mbid:
        return None
    ranked = sorted(hits_by_mbid.items(), key=lambda kv: kv[1], reverse=True)
    if not ranked[0][1] or (len(ranked) > 1 and ranked[0][1] == ranked[1][1]):
        return None
    return next(c for c in scored if c["mbid"] == ranked[0][0])


def _library_payload(nd_artist_id: str, entry: dict, refresh: bool) -> dict:
    """The /artist?mbid= payload with authoritative library-id keys, or the unresolved shape."""
    name = str(entry.get("libraryName") or "")
    mbid = str(entry.get("mbid") or "")
    base = {"resolved": bool(mbid), "libraryName": name, "libraryId": nd_artist_id}
    if not mbid:
        return {"artist": {"name": name, "mbid": ""}, "discography": [],
                "discographyError": False, "discographySource": "none",
                "singles": [], "discographyCounts": {"album": 0, "single": 0, "ep": 0},
                "candidates": list(entry.get("candidates") or []), **base}
    payload = artist_info(mbid, refresh=refresh)
    # _artist_payload matches ownership through the owned-artist index by mbid/name;
    # for a library id the albums we already read are authoritative. One in-memory pass,
    # no extra Navidrome calls.
    raw = entry.get("owned") or {}
    if isinstance(raw, dict) and raw:
        owned_titles = {norm_title(k): v for k, v in raw.items()}
        for row in payload.get("discography") or []:
            if not isinstance(row, dict):
                continue
            hit = owned_match(set(owned_titles), str(row.get("title") or ""))
            album_id = owned_titles.get(hit) if hit else None
            row["owned"] = bool(album_id)
            row["albumId"] = album_id
    payload.update({**base, "artistId": nd_artist_id})
    payload["resolvedBy"] = str(entry.get("resolvedBy") or "library-name")
    return payload


def artist_by_library_id(nd_artist_id: str, refresh: bool = False) -> dict:
    """GET /artist?id=<Navidrome artist id>[&refresh=1] — resolve, then /artist?mbid=."""
    nd_artist_id = (nd_artist_id or "").strip()
    if not nd_artist_id:
        raise BridgeError("missing 'id' (Navidrome artist id)")

    md = _musicdb_artist_by_navidrome(nd_artist_id, refresh)
    if md is not None:
        return md
    now = time.time()
    with _ARTIST_RESOLVE_LOCK:
        _artist_resolve_load()
        cached = _ARTIST_RESOLVE_CACHE.get(nd_artist_id)
    if isinstance(cached, dict) and not refresh:
        ttl = ARTIST_RESOLVE_TTL if cached.get("mbid") else ARTIST_RESOLVE_UNRESOLVED_TTL
        if now - float(cached.get("at") or 0) < ttl:
            _db_hit("artist_resolve", nd_artist_id)
            return _library_payload(nd_artist_id, cached, refresh=False)
    if not refresh:
        hit = _db_load("artist_resolve", nd_artist_id)
        if (hit and isinstance(hit[0], dict) and hit[0].get("mbid")
                and now - hit[1] < _db_retention("artist_resolve")):
            mapping = dict(hit[0])
            mapping["at"] = hit[1]
            age = now - hit[1]
            if age > _db_normal_ttl("artist_resolve"):
                _db_queue_refresh("artist_resolve", nd_artist_id, _db_label(id=nd_artist_id))
                answer = _library_payload(nd_artist_id, mapping, refresh=False)
                answer["stale"] = True
                if "cached" in answer:
                    answer["cached"] = True
                return answer
            # young row: same TTL guard as _db_stale -> stale:false, no queue (v10 audit F6)
            answer = _library_payload(nd_artist_id, mapping, refresh=False)
            answer["stale"] = False
            if "cached" in answer:
                answer["cached"] = True
            return answer
    name, tagged, owned, raw = _library_artist(nd_artist_id)
    scored = _library_candidates(name, tagged, owned)
    winner = _library_pick(scored)
    if winner is None and scored and all(c["albumsInCommon"] == 0 for c in scored):
        # The strict all-zero tie is "do not guess"; measured evidence is not a guess.
        winner = _library_evidence_pick(scored, name, raw)
    entry = {"at": now, "libraryName": name, "owned": raw, "mbid": ""}
    if winner is not None:
        entry["mbid"] = str(winner["mbid"])
        entry["resolvedBy"] = str(winner.get("resolvedBy") or "library-name")
    else:
        fields = ("mbid", "name", "disambiguation", "type", "country", "score", "albumsInCommon")
        entry["candidates"] = [{k: c[k] for k in fields} for c in scored]
    with _ARTIST_RESOLVE_LOCK:
        _ARTIST_RESOLVE_CACHE[nd_artist_id] = entry
    _artist_resolve_save()
    if entry.get("mbid"):  # resolved mapping only; never pin an unresolved guess
        _db_store("artist_resolve", nd_artist_id, _db_label(id=nd_artist_id), entry)
    return _library_payload(nd_artist_id, entry, refresh=refresh)


def artist_image_url(mbid: str, name: str | None = None) -> str | None:
    """Cached Deezer artist picture for an mbid (the name is passed by the card that drew the img)."""
    mbid = (mbid or "").strip().lower()
    if not _is_mbid(mbid):
        return None
    md = _musicdb_artist_image(mbid)
    if md is not None:
        return md.get("url") or None
    now = time.time()
    with _ARTIST_LOCK:
        _artist_cache_load()
        entry = _ARTIST_IMAGES.get(mbid)
    if isinstance(entry, dict) and entry.get("url") and now - float(entry.get("at") or 0) < ARTIST_IMAGE_TTL:
        return str(entry["url"])
    nm = (name or "").strip()
    if not nm:
        with _ARTIST_LOCK:
            art = _ARTIST_CACHE.get(mbid)
        if isinstance(art, dict):
            nm = str(((art.get("data") or {}).get("name")) or "").strip()
    if not nm:
        try:
            nm = str((_mb_get(f"artist/{mbid}", {}) or {}).get("name") or "").strip()
        except Exception as exc:  # noqa: BLE001
            log.warning("artist-image: name lookup failed for %s: %s", mbid, exc)
            return None
    url = _deezer_artist_image(nm)
    if url:
        with _ARTIST_LOCK:
            _ARTIST_IMAGES[mbid] = {"at": now, "url": url}
        _artist_cache_save()
    return url


# --- Discover v4: album detail (release-group) + top songs -----------------------------------
ALBUM_CACHE_PATH = os.path.join(STATE_DIR, "album_cache.json")

ALBUM_PARTIAL_TTL = 300.0

_ALBUM_LOCK = threading.Lock()

_ALBUM_CACHE: dict[str, dict] = {}

_ALBUM_LOADED = [False]


def _album_cache_load() -> None:
    if _ALBUM_LOADED[0]:
        return
    _ALBUM_LOADED[0] = True
    raw = _load(ALBUM_CACHE_PATH, {})
    if isinstance(raw, dict):
        for key, entry in raw.items():
            if isinstance(entry, dict) and isinstance(entry.get("data"), dict):
                _ALBUM_CACHE[str(key)] = entry


def _album_cache_save() -> None:
    try:
        with _ALBUM_LOCK:
            _save(ALBUM_CACHE_PATH, dict(_ALBUM_CACHE))
    except OSError as exc:
        log.warning("could not persist the album cache: %s", exc)


def _mb_album_titles(mbid: str) -> set[str]:
    """Normalised album titles for an MB artist (cache first, one paced browse otherwise)."""
    titles: set[str] = set()
    if mbid:
        with _ARTIST_LOCK:
            _artist_cache_load()
            art = _ARTIST_CACHE.get((mbid or "").lower())
        for row in (((art or {}).get("data") or {}).get("discography") or []):
            if isinstance(row, dict) and row.get("title"):
                titles.add(norm_title(str(row["title"])))
    if titles or not mbid:
        return titles
    try:
        rgs = _mb_get("release-group", {"artist": mbid, "type": "album", "limit": "100"})
        for g in rgs.get("release-groups") or []:
            if isinstance(g, dict) and g.get("title"):
                titles.add(norm_title(str(g["title"])))
    except Exception as exc:  # noqa: BLE001 - evidence is optional
        log.warning("MB discography lookup failed for %s: %s", mbid, exc)
    return titles


def _deezer_artist_identity(name: str, mbid: str | None) -> tuple[str | None, str]:
    """Pick the Deezer artist for a MusicBrainz artist: an MB url-relation is authoritative.

    Without a link, exact-name candidates only (never the first fuzzy hit). A same-name
    tie is NOT settled by taking the first — that is how the Dutch rap Ares got the Finnish
    artist's top songs (measured 2026-12-19). Returns (id, matchedBy).
    """
    if mbid:
        try:
            artist = _mb_get(f"artist/{mbid}", {"inc": "url-rels"})
            for rel in artist.get("relations") or []:
                if not isinstance(rel, dict):
                    continue
                url_obj = rel.get("url") if isinstance(rel.get("url"), dict) else {}
                url = url_obj.get("resource")
                if isinstance(url, str) and "deezer.com/artist/" in url:
                    found = re.search(r"deezer\.com/artist/(\d+)", url)
                    if found:
                        return found.group(1), "mbid-link"
        except Exception as exc:  # noqa: BLE001 - the name-based path still works
            log.warning("MB url-rels lookup failed for %s: %s", mbid, exc)
    try:
        cands = _deezer_artist_candidates(name)
    except Exception as exc:  # noqa: BLE001
        log.warning("deezer artist search failed for %r: %s", name, exc)
        return None, "none"
    if not cands:
        return None, "none"
    if len(cands) == 1 and not mbid:
        return str(cands[0]["id"]), "name-exact"
    mb_titles = _mb_album_titles(mbid or "")
    if not mb_titles:
        # MusicBrainz browse unavailable: a unique exact-name Deezer artist is still the
        # only honest fallback; a same-name tie is not.
        return (str(cands[0]["id"]), "name-exact") if len(cands) == 1 else (None, "ambiguous")
    scored: list[tuple[str, int]] = []
    for cand in cands[:3]:
        hits = sum(1 for alb in _deezer_albums_for(str(cand["id"]))
                   if isinstance(alb, dict) and norm_title(str(alb.get("title") or "")) in mb_titles)
        scored.append((str(cand["id"]), hits))
    scored.sort(key=lambda kv: kv[1], reverse=True)
    if len(scored) > 1 and scored[0][1] == scored[1][1]:
        return None, "ambiguous"
    if scored[0][1] > 0:
        return scored[0][0], "mbid-discography"
    return None, "ambiguous"


def _top_songs_tracks(name: str, mbid: str | None = None,
                      force: bool = False) -> tuple[list[dict], bool, str | None, str]:
    """Top tracks from Deezer for an artist; cached under the mbid (name key only without one).
    force=True refetches but never discards a cached list on failure.
    Returns (tracks, cached, deezerArtistId, matchedBy). No identity -> ([], False, None, matchedBy).
    """
    key = "v4:" + ((mbid or "").strip().lower() or f"name:{(name or '').strip().lower()}")
    if not (name or "").strip():
        raise BridgeError("missing artist name")
    now = time.time()
    with _TOP_LOCK:
        _top_cache_load()
        entry = _TOP_CACHE.get(key)
    fresh = isinstance(entry, dict) and now - float(entry.get("at") or 0) < TOP_SONGS_TTL
    if fresh and not force:
        return (list(entry.get("tracks") or []), True, entry.get("deezerArtistId"),
                str(entry.get("matchedBy") or ""))
    try:
        deezer_id, matched = _deezer_artist_identity(name, mbid)
        if not deezer_id:
            return [], False, None, matched
        payload = _deezer_get(f"/artist/{deezer_id}/top?limit=50")
    except Exception:
        if isinstance(entry, dict) and entry.get("tracks"):
            return (list(entry.get("tracks") or []), True, entry.get("deezerArtistId"),
                    str(entry.get("matchedBy") or ""))
        raise
    tracks = []
    seen: set[str] = set()
    for item in payload.get("data") or []:
        if not isinstance(item, dict):
            continue
        title = str(item.get("title") or "").strip()
        if not title or norm_title(title) in seen:
            continue
        seen.add(norm_title(title))
        album = item.get("album") if isinstance(item.get("album"), dict) else {}
        artist_obj = item.get("artist") if isinstance(item.get("artist"), dict) else {}
        tracks.append({
            "title": title,
            "artist": str(artist_obj.get("name") or ""),
            "preview": str(item.get("preview") or ""),
            "deezerId": str(item.get("id") or ""),
            "album": str(album.get("title") or ""),
            "cover": str(album.get("cover_medium") or ""),
            "durationMs": int(item.get("duration") or 0) * 1000,
        })
    if not tracks:
        raise BridgeError(f"Deezer returned no top tracks for {name!r}")
    with _TOP_LOCK:
        _TOP_CACHE[key] = {"at": now, "tracks": tracks, "deezerArtistId": deezer_id,
                           "matchedBy": matched}
    _top_cache_save()
    return tracks, False, deezer_id, matched


def top_songs(mbid: str, name: str, limit: int = 20, refresh: bool = False) -> dict:
    """GET /top-songs — Deezer top tracks with fresh ownership flags (cache keyed by mbid)."""
    name = (name or "").strip()
    mbid = (mbid or "").strip().lower()
    if not name:
        raise BridgeError("missing 'name' (artist name)")
    limit = max(1, min(int(limit or 20), 50))
    # v5: ownership is bracket-exact now (a remix no longer marks the plain track owned)
    dbkey = _db_limited_key("v5:" + (mbid or f"name:{name.lower()}"), limit)

    md = _musicdb_top_songs(mbid, name, limit, refresh)
    if md is not None:
        return md
    label = _db_label(mbid=mbid, name=name, limit=limit)
    if not refresh:
        stale = _db_stale("top_songs", dbkey, label)
        if stale is not None:
            return stale
    _db_hit("top_songs", dbkey)
    tracks, cached, deezer_id, matched = _top_songs_tracks(name, mbid or None, force=refresh)
    if deezer_id is None:
        # No trustworthy identity: an empty answer with a reason beats another artist's songs.
        return {"artist": {"name": name, "mbid": mbid, "deezerArtistId": "",
                           "matchedBy": matched or "ambiguous"},
                "source": "deezer", "songs": [], "count": 0, "cached": cached,
                "generatedAt": 0,
                "message": ("No trustworthy Deezer identity for this MusicBrainz artist "
                            "(same-name candidates or no Deezer link); showing no songs.")}
    owned_plain = _owned_plain_ids(name, mbid or None)
    songs = []
    for track in tracks[:limit]:
        entry = {**track, "owned": False}
        sid = owned_plain.get(_remix_plain(str(track.get("title") or "")), "")
        if sid:
            entry["owned"] = True
            entry["songId"] = sid
        songs.append(entry)
    key = "v4:" + (mbid or f"name:{name.lower()}")
    with _TOP_LOCK:
        entry = _TOP_CACHE.get(key) or {}
        at = int(entry.get("at") or 0)
        matched = str(entry.get("matchedBy") or "")
    answer = {"artist": {"name": name, "mbid": mbid, "deezerArtistId": deezer_id or "",
                        "matchedBy": matched}, "source": "deezer", "songs": songs,
             "count": len(songs), "cached": cached, "generatedAt": at}
    if songs:
        _db_store("top_songs", dbkey, label, answer)
    return answer


def release_group_info(rg_mbid: str, refresh: bool = False) -> dict:
    """GET /release-group — MusicBrainz album detail with tracklist and fresh ownership."""
    rg_mbid = (rg_mbid or "").strip().lower()
    if not _is_mbid(rg_mbid):
        raise BridgeError(f"{rg_mbid!r} is not a MusicBrainz id")
    md = _musicdb_release_group(rg_mbid, refresh)
    if md is not None:
        return md
    now = time.time()
    with _ALBUM_LOCK:
        _album_cache_load()
        entry = _ALBUM_CACHE.get(rg_mbid)
    fresh = isinstance(entry, dict) and not refresh and now - float(entry.get("at") or 0) < ALBUM_TTL
    if not fresh and not refresh:
        # Same rule as /artist: MusicBrainz is too slow to sit on the request path (a cold album
        # fetch measured 13-79 s). Serve the cached tracks when there are any and refresh in the
        # background; on a total miss answer `pending` right away and let the client poll.
        _kick_async(("album", rg_mbid), release_group_info, rg_mbid, True)
        cached_data = dict((entry or {}).get("data") or {}) if isinstance(entry, dict) else {}
        if not cached_data.get("tracks"):
            return {"album": {"mbid": rg_mbid, "title": str(cached_data.get("title") or ""),
                              "year": str(cached_data.get("year") or ""),
                              "artistName": str(cached_data.get("artistName") or ""),
                              "artistMbid": str(cached_data.get("artistMbid") or ""),
                              "tracks": [], "trackCount": 0, "type": "Album"},
                    "artist": {"name": str(cached_data.get("artistName") or ""),
                               "mbid": str(cached_data.get("artistMbid") or "")},
                    "owned": False, "albumId": None, "partial": True, "pending": True,
                    "cached": False, "generatedAt": 0}
        fresh = True
    if not fresh:
        previous = entry if isinstance(entry, dict) else None
        entry = _fetch_release_group(rg_mbid)
        if entry.get("partial"):
            old_tracks = ((previous or {}).get("data") or {}).get("tracks") or []
            old_data = (previous or {}).get("data") or {}
            if old_tracks and len(old_tracks) > len((entry.get("data") or {}).get("tracks") or []):
                entry["data"]["tracks"] = old_tracks
                entry["data"]["trackCount"] = len(old_tracks)
                entry["data"]["lengthMs"] = old_data.get("lengthMs", entry["data"].get("lengthMs"))
                entry["data"]["label"] = old_data.get("label") or entry["data"].get("label")
                entry["data"]["releaseTitle"] = old_data.get("releaseTitle") or entry["data"].get("releaseTitle")
            entry["at"] = now - ALBUM_TTL + ALBUM_PARTIAL_TTL
        with _ALBUM_LOCK:
            _ALBUM_CACHE[rg_mbid] = entry
        _album_cache_save()
    data = dict((entry or {}).get("data") or {})
    artist_name = str(data.get("artistName") or "")
    artist_mbid = str(data.get("artistMbid") or "").lower()
    owned_titles: dict[str, str] = {}
    owned_mbids: dict[str, str] = {}
    if artist_name or artist_mbid:
        try:
            owned_titles, owned_mbids = _navidrome_owned_albums(artist_name, artist_mbid)
        except FETCH_ERRORS as exc:
            log.warning("release-group: ownership lookup failed for %r: %s", artist_name, exc)
    album_id = owned_mbids.get(rg_mbid) or owned_titles.get(norm_title(str(data.get("title") or "")))
    known_ids: dict[str, str] = {}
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
        song_id = known_ids.get(key)
        if song_id:
            # the golden play button on the album page needs the library song id
            row["songId"] = song_id
        tracks.append(row)
    data["tracks"] = tracks
    data["owned"] = bool(album_id)
    data["albumId"] = album_id
    return {"album": data, "artist": {"name": artist_name, "mbid": artist_mbid},
            "owned": bool(album_id), "albumId": album_id,
            "partial": bool((entry or {}).get("partial")),
            "cached": fresh, "generatedAt": int((entry or {}).get("at") or 0)}


_SEARCH_LOCK = threading.Lock()

_SEARCH_CACHE: dict[str, tuple[float, list[dict]]] = {}

SEARCH_TTL = 3600.0

# --- Genre dive: GET /genre?tag=<tag> (also /tag) ---------------------------------------------
_GENRE_LOCK = threading.Lock()

_GENRE_CACHE: dict[tuple[str, int], tuple[float, dict]] = {}


def genre(tag: str, limit: int = 30, refresh: bool = False) -> dict:
    """MusicBrainz artist tag search — the keyless arbitrary-tag source (Q3)."""
    tag = (tag or "").strip()
    if not tag:
        raise BridgeError("missing 'tag'")
    limit = max(1, min(int(limit or 30), 100))
    key = (tag.lower(), limit)

    md = _musicdb_genre(tag, limit, refresh)
    if md is not None:
        return md
    now = time.time()
    with _GENRE_LOCK:
        hit = _GENRE_CACHE.get(key)
    dbkey = _db_limited_key(norm_title(tag), limit)
    label = _db_label(tag=tag, limit=limit)
    if not refresh and hit and now - hit[0] < GENRE_TTL:
        _db_hit("genre", dbkey)
        return {**hit[1], "cached": True}
    if not refresh:
        stale = _db_stale("genre", dbkey, label)
        if stale is not None:
            return stale
    if not refresh:
        # never wait on MusicBrainz on the request path: fill in the background, answer pending
        _kick_async(("genre", tag.lower(), limit), genre, tag, limit, True)
        return {"tag": tag, "source": "musicbrainz-tag", "count": 0, "artists": [],
                "pending": True, "cached": False}
    escaped = tag.replace('"', " ")
    payload = _mb_get("artist", {"query": f'tag:"{escaped}"', "limit": str(limit)})
    try:
        idx = _owned_artist_index()
    except Exception as exc:  # noqa: BLE001 - ownership is best effort
        log.warning("genre: owned artist index failed: %s", exc)
        idx = {"byMbid": {}, "byName": {}}
    artists = []
    for a in payload.get("artists") or []:
        if not isinstance(a, dict) or not a.get("id"):
            continue
        mbid = str(a["id"]).lower()
        area = a.get("area") if isinstance(a.get("area"), dict) else {}
        nm = str(a.get("name") or "").strip().lower()
        match = idx["byMbid"].get(mbid) or idx["byName"].get(nm)
        artists.append({
            "name": str(a.get("name") or ""), "mbid": mbid,
            "disambiguation": str(a.get("disambiguation") or ""),
            "type": str(a.get("type") or ""),
            "country": str(a.get("country") or ""),
            "area": str(area.get("name") or ""),
            "score": int(a.get("score") or 0),
            "owned": bool(match),
            "albumCount": int(match.get("albumCount") or 0) if match else 0,
        })
    result = {"tag": tag, "source": "musicbrainz-tag", "count": len(artists),
              "artists": artists, "cached": False}
    if artists:  # never cache an empty/failed payload
        with _GENRE_LOCK:
            _GENRE_CACHE[key] = (now, result)
            if len(_GENRE_CACHE) > 120:
                for k, _ in sorted(_GENRE_CACHE.items(), key=lambda kv: kv[1][0])[:len(_GENRE_CACHE) - 120]:
                    _GENRE_CACHE.pop(k, None)
        _db_store("genre", dbkey, label, result)
        _db_hit("genre", dbkey)
    return result


def artist_search(q: str, limit: int = 5, refresh: bool = False) -> dict:
    """GET /search?q= — MusicBrainz artist search (name -> mbid candidates)."""
    q = (q or "").strip()
    if not q:
        raise BridgeError("missing 'q' (artist name)")
    limit = max(1, min(int(limit or 5), 10))
    key = q.lower()

    md = _musicdb_artist_search(q, limit)
    if md is not None:
        return md
    now = time.time()
    with _SEARCH_LOCK:
        hit = _SEARCH_CACHE.get(key)
    if hit and now - hit[0] < SEARCH_TTL:
        return {"query": q, "artists": hit[1][:limit], "cached": True}
    if not refresh:
        # MusicBrainz artist search takes ~8 s here: fill in the background, answer pending
        _kick_async(("search", key, limit), artist_search, q, limit, True)
        return {"query": q, "artists": [], "pending": True, "cached": False}
    escaped = q.replace('"', " ")
    want_case = q.strip()
    want = norm_title(q)
    artists: list[dict] = []
    seen: set[str] = set()
    # Same ranking trap as _mb_name_candidates: the quoted query puts famous partial matches
    # ("India Fisher") above the exact all-caps artist, so scan a deeper page and fall back to
    # the plain word query when the exact spelling is still missing.
    for query in (f'artist:"{escaped}"', escaped):
        payload = _mb_get("artist", {"query": query, "limit": "25"})
        for a in payload.get("artists") or []:
            if not isinstance(a, dict) or not a.get("id"):
                continue
            mbid = str(a["id"]).lower()
            if mbid in seen:
                continue
            seen.add(mbid)
            area = a.get("area") if isinstance(a.get("area"), dict) else {}
            artists.append({
                "name": str(a.get("name") or ""),
                "mbid": mbid,
                "disambiguation": str(a.get("disambiguation") or ""),
                "type": str(a.get("type") or ""),
                "country": str(a.get("country") or ""),
                "area": str(area.get("name") or ""),
                "score": int(a.get("score") or 0),
            })
        if any(str(r.get("name") or "").strip() == want_case for r in artists):
            break
    artists.sort(key=lambda r: (str(r.get("name") or "").strip() == want_case,
                                norm_title(str(r.get("name") or "")) == want,
                                int(r.get("score") or 0)), reverse=True)
    with _SEARCH_LOCK:
        _SEARCH_CACHE[key] = (now, artists)
    return {"query": q, "artists": artists[:limit], "cached": False}


# Deferred imports: these edges sit inside a same-layer import cycle.
# A module-level import here would deadlock it; by this point every def above
# is already bound, so the partially initialised module answers correctly.
from ndlb.domain.missing import catalogue_overlap, disambiguate, owned_match, owns_title  # noqa: E402
