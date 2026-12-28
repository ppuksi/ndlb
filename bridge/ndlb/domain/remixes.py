"""ndlb domain/remixes.py — moved verbatim from bridge.py at S3 (plan 1 v2)."""

from __future__ import annotations

import re
import time
import urllib.error
import urllib.parse
import urllib.request

from ndlb.cache import _kick_async
from ndlb.config import BridgeError, _REMIX_TTL, log
from ndlb.domain.preview import _enrich_remix_previews
from ndlb.parsers.misc import _REMIX_WORDS, _alias_accept, _bp_remix_rows, _remix_artist_key, _remix_plain, norm_title
from ndlb.store import _db_hit, _db_label, _db_limited_key, _db_stale, _db_store
from ndlb.upstream.deezer import _deezer_chart_track, _deezer_get
from ndlb.upstream.discogs import _discogs_remixes
from ndlb.upstream.itunes import _itunes_remixes
from ndlb.upstream.lanes import _bf_fetch, _mixlane_remixes
from ndlb.upstream.musicbrainz import _artist_aliases, _mb_recording_remixes
from ndlb.upstream.musicdb import _musicdb_remixes
from ndlb.upstream.navidrome import _owned_plain_ids


def track_search(q: str, limit: int = 20, force: bool = False) -> dict:
    """GET /search-tracks?q=<title or artist + title>[&limit=20] — Deezer track search, with
    ownership flags computed against the library (same rule as the charts)."""
    q = (q or "").strip()
    if not q:
        raise BridgeError("missing 'q'")
    try:
        limit = max(1, min(int(limit or 20), 50))
    except (TypeError, ValueError):
        limit = 20
    dbkey = _db_limited_key(norm_title(q), limit)
    label = _db_label(q=q, limit=limit)
    if not force:
        stale = _db_stale("search_tracks", dbkey, label)
        if stale is not None:
            return stale
    _db_hit("search_tracks", dbkey)
    payload = _deezer_get("/search/track?q=" + urllib.parse.quote(q) + f"&limit={max(limit * 2, 25)}")
    out: list[dict] = []
    seen: set[str] = set()
    for item in payload.get("data") or []:
        row = _deezer_chart_track(item)
        if not row or not row.get("title"):
            continue
        key = f"{norm_title(row['title'])}|{norm_title(row.get('artist') or '')}"
        if key in seen:
            continue
        seen.add(key)
        try:
            # bracket-exact: a remix/variant row is NOT owned just because the plain title is in the
            # library (norm_title strips brackets) - see /remixes. The map gives the songId too:
            # an owned row without an id can only print the useless "In library" badge.
            sid = _owned_plain_ids(row.get("artist") or "").get(
                _remix_plain(str(row.get("title") or "")), "")
            row["owned"] = bool(sid)
            if sid:
                row["songId"] = sid
        except Exception:  # noqa: BLE001 - ownership is a nicety, never a reason to fail
            row["owned"] = False
        out.append(row)
        if len(out) >= limit:
            break
    answer = {"query": q, "items": out, "count": len(out)}
    if out:
        _db_store("search_tracks", dbkey, label, answer)
    return answer


def _beatport_remixes(title: str, artist: str, limit: int,
                      aliases: set[str] | None = None) -> list[dict]:
    """Beatport search through the host browserfetch lane (~16 s for one rendered page).

    The query is the TITLE only: Beatport's search with "artist title" returns noise or
    nothing (measured), so the artist check is _alias_accept on the row credits instead.
    """
    aliases = aliases or {norm_title(artist)}
    target = "https://www.beatport.com/search?q=" + urllib.parse.quote(title)
    return _bp_remix_rows(_bf_fetch(target), title, artist, limit, aliases)


def _remix_dedupe_key(cand_title: str, cand_artist: str, aliases: set[str],
                      requested: str) -> str:
    """Dedupe key: separator/bracket-normalised title + alias-collapsed artist.

    iTunes writes "X - Solar Stone Remix" where Beatport/Discogs write "X (Solar Stone Remix)";
    both are the same variant, so " - " and the brackets fold to plain spaces in the KEY only
    (audit F5, 2026-12-22). Ownership keeps the bracket-preserving _remix_plain.
    """
    title = re.sub(r"\s+-\s+", " ", _remix_plain(cand_title or ""))
    title = re.sub(r"[()\[\]]+", " ", title)
    title = re.sub(r"\s+", " ", title).strip()
    return f"{title}|{_remix_artist_key(cand_artist or '', aliases, requested)}"


_REMIX_CACHE: dict[tuple[str, str, int], tuple[float, dict]] = {}


def _remix_rows_ownership(rows: list[dict], seed_artist: str) -> None:
    """Live ownership + songId for remix rows.

    The stored payload is a snapshot (musicdb kv 14 d, bridge memory/DB 1 h): a variant fetched
    an hour ago is still `owned: false` there. `_owned_plain_ids(artist)` is the bracket-exact
    map `_remix_plain(title)` -> Navidrome songId (10 min cache), so ownership AND the id the
    golden play needs are recomputed here on every answer. The seed artist's map is the fallback
    when a row is credited to the remixer name."""
    cache: dict[str, dict[str, str]] = {}

    def ids(artist: str) -> dict[str, str]:
        if not artist:
            return {}
        if artist not in cache:
            try:
                cache[artist] = _owned_plain_ids(artist, None)
            except Exception:  # noqa: BLE001 - ownership is best-effort
                cache[artist] = {}
        return cache[artist]

    seed_map = ids(seed_artist)
    for row in rows:
        if not isinstance(row, dict):
            continue
        plain = _remix_plain(str(row.get("title") or ""))
        if not plain:
            continue
        sid = ids(str(row.get("artist") or "")).get(plain) or seed_map.get(plain) or ""
        row["owned"] = bool(sid)
        row["songId"] = sid


def remixes(title: str, artist: str = "", limit: int = 25, force: bool = False) -> dict:
    """Remix variants from seven sources: iTunes, Deezer, SoundCloud, MusicBrainz,
    mixlane, Beatport (gap fill), Discogs (gap fill).

    Every row keeps `source`; the response carries a per-source count map. Ranking: owned
    first, then rows with a playable preview (iTunes/Deezer), then musicbrainz, then mixlane.
    A dead source is skipped with a zero in the map, never a failed route.
    """
    title = (title or "").strip()
    artist = (artist or "").strip()
    if not title:
        raise BridgeError("missing 'title'")
    limit = max(1, min(int(limit or 25), 25))
    key = (title.lower(), artist.lower(), limit)

    md = _musicdb_remixes(title, artist, limit, force)
    # A forced answer (the app's reload button, `refresh=1`) skips the stored musicdb answer and
    # runs the seven-source fan-out right now: the stored one can be an empty row that will only
    # be refilled in the background, and "reload" has to mean "look again", not "hand back the
    # same empty answer" (owner, 2026-12-22).
    if md is not None and not force:
        items = [r for r in (md.get("items") or []) if isinstance(r, dict)]
        _remix_rows_ownership(items, artist)
        items.sort(key=lambda r: 0 if r.get("owned") else 1)
        md["items"] = items
        try:
            _enrich_remix_previews(items)
        except Exception as exc:  # noqa: BLE001 - enrichment never fails the route
            log.debug("remix preview enrichment failed: %s", exc)
        return md
    now = time.time()
    hit = _REMIX_CACHE.get(key)
    dbkey = _db_limited_key("v3:" + f"{norm_title(title)}|{norm_title(artist)}", limit)
    label = _db_label(title=title, artist=artist, limit=limit)
    if hit and not force and now - hit[0] < _REMIX_TTL:
        _db_hit("remixes", dbkey)
        payload = {**hit[1], "cached": True}
        _remix_rows_ownership([r for r in (payload.get("items") or []) if isinstance(r, dict)],
                              artist)
        return payload
    if not force:
        stale = _db_stale("remixes", dbkey, label)
        if stale is not None:
            _remix_rows_ownership([r for r in (stale.get("items") or []) if isinstance(r, dict)],
                                  artist)
            return stale
        # remixes fan out to four sources (MusicBrainz is the slow one): fill in the background
        _kick_async(("remixes", title.lower(), artist.lower(), limit),
                    remixes, title, artist, limit, True)
        return {"title": title, "artist": artist, "items": [], "count": 0,
                "sources": {"musicbrainz": 0, "itunes": 0, "deezer": 0, "mixlane": 0,
                            "soundcloud": 0, "beatport": 0, "discogs": 0},
                "pending": True, "cached": False}
    aliases = _artist_aliases(artist)
    sources = {"musicbrainz": 0, "itunes": 0, "deezer": 0, "mixlane": 0,
               "soundcloud": 0, "beatport": 0, "discogs": 0}
    buckets: dict[str, list[dict]] = {k: [] for k in sources}

    def _collect(name: str, fn) -> None:
        try:
            buckets[name] = list(fn())
        except Exception as exc:  # noqa: BLE001 - one dead source never fails the route
            log.warning("%s remix source failed for %r: %s", name, title, exc)

    _collect("itunes", lambda: _itunes_remixes(title, artist, limit, aliases))

    def _deezer_rows() -> list[dict]:
        rows: list[dict] = []
        queries = []
        if artist:
            queries.append(f"{title} {artist} remix")
        queries.append(f"{title} remix")
        base = norm_title(title)
        for q in queries:
            try:
                payload = _deezer_get("/search/track?q=" + urllib.parse.quote(q)
                                      + f"&limit={max(limit * 3, 25)}")
            except Exception:  # noqa: BLE001 - the second query may still answer
                continue
            for item in payload.get("data") or []:
                row = _deezer_chart_track(item)
                if not row:
                    continue
                plain_t = _remix_plain(row["title"])
                if plain_t == _remix_plain(title):
                    continue
                if base not in plain_t and not (len(base) > 8 and base[: max(8, len(base) // 2)] in plain_t):
                    continue
                if not _REMIX_WORDS.search(row["title"]):
                    continue
                if artist and not _alias_accept(row.get("artist") or "", aliases, row["title"]):
                    continue
                rows.append({**row, "source": "deezer"})
        return rows

    _collect("deezer", _deezer_rows)
    _collect("musicbrainz", lambda: _mb_recording_remixes(title, artist, limit, aliases)
             if artist else [])
    _collect("mixlane", lambda: _mixlane_remixes(title, artist, limit, aliases))
    _collect("soundcloud", lambda: _mixlane_remixes(title, artist, limit, aliases,
                                                   source="soundcloud"))
    # Gap fill only: a Beatport search is a ~16 s browserfetch render and Discogs
    # costs up to 3 x 1.1 s throttled release reads. If the five quick sources
    # already fill the requested list they cannot change what the owner sees;
    # when they come up SHORT that is the "still many songs don't find the
    # remixes" case (owner, 2026-12-19) and the slow two are worth their time.
    # Every source runs on every fan-out (owner 2026-12-22: "I rather see all").
    # Beatport is ~16 s on a first render (the browserfetch lane caches by URL) and
    # Discogs ~1.1 s per call; both sit inside _collect, so a dead source is a zero
    # in `sources`, never an error on the route.
    _collect("beatport", lambda: _beatport_remixes(title, artist, limit, aliases))
    _collect("discogs", lambda: _discogs_remixes(title, artist, limit, aliases))

    priority = {"itunes": 0, "deezer": 0, "soundcloud": 1, "musicbrainz": 1,
                "mixlane": 2, "beatport": 2, "discogs": 2}
    order = ("itunes", "deezer", "soundcloud", "musicbrainz", "mixlane", "beatport",
             "discogs")
    per_source: dict[str, list[dict]] = {
        name: [row for row in buckets[name] if isinstance(row, dict)] for name in order}
    ranked: list[dict] = [row for name in order for row in per_source[name]]
    # Ownership for a REMIX compares the full recording name (norm_title strips the bracket) AND
    # carries the songId: an owned row without an id is only the dead "In library" badge.
    _remix_rows_ownership(ranked, artist)
    _enrich_remix_previews(ranked)
    for name in order:
        per_source[name].sort(key=lambda r: (0 if r.get("owned") else 1,
                                             0 if r.get("preview") else 1))
    seen: set[str] = set()
    out: list[dict] = []

    def _take(row: dict) -> bool:
        if len(out) >= limit:
            return False
        dkey = _remix_dedupe_key(row.get("title") or "", row.get("artist") or "",
                                 aliases, artist)
        if dkey in seen:
            return False
        seen.add(dkey)
        out.append(row)
        src = str(row.get("source") or "")
        if src in sources:
            sources[src] += 1
        return True

    # 1) owned variants first, any source
    for row in sorted(ranked, key=lambda r: (0 if r.get("preview") else 1,
                                             priority.get(str(r.get("source") or ""), 3))):
        if row.get("owned"):
            _take(row)
    # 2) one row per source per round: store previews no longer crowd SoundCloud / Beatport /
    #    Discogs / mixlane out of the list, so a full answer still shows every source that has
    #    rows (owner 2026-12-22: "I rather see all").
    idx = {name: 0 for name in order}
    while len(out) < limit:
        progressed = False
        for name in order:
            rows = per_source[name]
            while idx[name] < len(rows):
                row = rows[idx[name]]
                idx[name] += 1
                if _take(row):
                    progressed = True
                    break
        if not progressed:
            break
    result = {"title": title, "artist": artist, "items": out, "count": len(out),
              "sources": sources, "cached": False}
    if out:
        _REMIX_CACHE[key] = (now, result)
        if len(_REMIX_CACHE) > 120:
            for k, _ in sorted(_REMIX_CACHE.items(), key=lambda kv: kv[1][0])[:len(_REMIX_CACHE) - 120]:
                _REMIX_CACHE.pop(k, None)
        _db_store("remixes", dbkey, label, result)
        _db_hit("remixes", dbkey)
    return result
