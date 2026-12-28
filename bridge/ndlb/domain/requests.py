"""ndlb domain/requests.py — moved verbatim from bridge.py at S3 (plan 1 v2)."""

from __future__ import annotations

import os
import threading
import time
import urllib.error
import urllib.parse
import urllib.request

from ndlb.cache import CACHE_PATH, State, _BACKOFF, _load, _save
from ndlb.config import BridgeError, DISCOVER_ALBUM_WAIT, ESCALATE_AFTER, ESCALATE_COOLDOWN, ESCALATE_MIN_REQUESTED, FETCH_ERRORS, IMPORT_WAIT_SECONDS, LIDARR_API_KEY, LIDARR_URL, LOOKUP_DELAY_SECONDS, MAX_BACKOFF_SECONDS, REFRESH_SECONDS, STALLED_HOURS, STATE_DIR, log
from ndlb.parsers.misc import _is_mbid, norm_title
from ndlb.upstream.lidarr import _delete, _post_json, _queue_album_ids, album_id_for_mbid, catalogue_album, ensure_monitored, importlist_defaults, lidarr_get, notify_lidarr, unmonitor_album
from ndlb.upstream.navidrome import _OWNED_CACHE, _OWNED_LOCK, _navidrome_artist_id_for_name, _navidrome_owned_albums, _owned_artist_index, starred_artists


OVERRIDES_PATH = os.path.join(STATE_DIR, "overrides.json")

# The set Lidarr was last told about. Persisted so a restart does not look like
# a change and refresh the list for nothing.
PUBLISHED_PATH = os.path.join(STATE_DIR, "published.json")

# Albums somebody actually asked for. Lidarr's monitored flag was standing in
# for this, and it cannot: Lidarr monitors an album the moment it enters the
# catalogue, whether or not a human ever wanted it. On this library that made
# eighty-six records the panel reported as "Requested" that nobody had ever
# requested — and it made the phantoms indistinguishable from real requests, so
# neither could be cleaned up without losing the other.
REQUESTED_PATH = os.path.join(STATE_DIR, "requested.json")

# How much was left to fetch last time each download was looked at, and when it
# was first seen at that figure. Progress is what decides a stall, not age: a
# twenty-gigabyte discography crawling along is working, and a two-megabyte
# single that has not moved since yesterday is not.
STALLED_PATH = os.path.join(STATE_DIR, "stalled.json")

# Only one sync may run at a time: the background loop and every GET /sync
# request (ThreadingHTTPServer serves each connection on its own thread) would
# otherwise interleave their writes to resolved.json.
SYNC_LOCK = threading.Lock()

# requested.json is read-modify-written by both /request and /request-discography (and
# the request thread pool is threaded), so its writers take a lock of their own. SYNC_LOCK
# is the sync loop's and can be held for a whole sync, so not that one.
REQUESTED_LOCK = threading.Lock()

ESCALATED_PATH = os.path.join(STATE_DIR, "escalated.json")


def import_artist_for(mbid: str) -> int:
    """Add the artist owning this album to Lidarr, and return the album's id.

    Lidarr resolves an album's MusicBrainz id to its artist even for artists it
    has never imported, so a request for an unmonitored artist does not have to
    bounce back to the user asking them to add it first.

    The artist is added with monitor "none": the caller monitors the one album
    that was actually requested. Adding with the usual "all" would queue the
    entire discography off a single click.
    """
    artist = catalogue_album(mbid).get("artist") or {}
    # Also read by the panel's requestFailureText.
    if not artist.get("foreignArtistId"):
        raise BridgeError(f"Lidarr's catalogue has no artist for album {mbid}")

    # The artist may already be there while this particular release is not:
    # Lidarr's metadata profile decides which release types it lists, and a
    # single, a bootleg or a live set is often left out of an artist it fully
    # holds. Adding the artist again answers "This artist has already been
    # added" with a 400, which reached the panel as a bare "Failed".
    held = next((a for a in lidarr_get("/api/v1/artist")
                 if a.get("foreignArtistId") == artist["foreignArtistId"]), None)
    if held is not None:
        log.info("artist %r already in Lidarr; refreshing for album %s",
                 held.get("artistName"), mbid)
        try:
            _post_json(f"{LIDARR_URL}/api/v1/command",
                       {"name": "RefreshArtist", "artistId": held["id"]},
                       {"X-Api-Key": LIDARR_API_KEY})
        except FETCH_ERRORS as exc:
            log.warning("could not refresh %s: %s", held.get("artistName"), exc)
        deadline = time.monotonic() + IMPORT_WAIT_SECONDS
        while time.monotonic() < deadline:
            album_id = album_id_for_mbid(mbid)
            if album_id is not None:
                return album_id
            time.sleep(1)
        # Read by the panel's requestFailureText ("does not list this release").
        raise BridgeError(
            f"Lidarr holds {held.get('artistName')!r} but does not list this "
            f"release — its metadata profile leaves out singles, bootlegs and "
            f"live sets, and nothing here can add one it will not carry")

    payload = dict(artist)
    payload.update(monitored=True, **importlist_defaults())
    payload["addOptions"] = {"monitor": "none", "searchForMissingAlbums": False}
    _post_json(f"{LIDARR_URL}/api/v1/artist", payload, {"X-Api-Key": LIDARR_API_KEY})
    log.info("imported artist %r for album %s", artist.get("artistName"), mbid)

    # The discography is fetched asynchronously, so the album is not there the
    # instant the artist is.
    deadline = time.monotonic() + IMPORT_WAIT_SECONDS
    while time.monotonic() < deadline:
        album_id = album_id_for_mbid(mbid)
        if album_id is not None:
            return album_id
        time.sleep(1)
    # Read by the panel's requestFailureText ("has not listed the album yet"),
    # which shows it as "Still importing…" rather than as a failure. The artist
    # *is* imported by now, but retrying takes the already-held branch above and
    # costs another full IMPORT_WAIT_SECONDS, so nothing here retries on its own.
    raise BridgeError(
        f"added {artist.get('artistName')!r}, but Lidarr has not listed the album yet")


def request_album(album_id: int) -> dict:
    """Ask Lidarr to monitor an album and go look for it now."""
    album = lidarr_get(f"/api/v1/album/{album_id}")

    # The tile that sent this request may have been drawn from a cached /missing. If Lidarr
    # already holds the files there is nothing to monitor or search: a stale click must not
    # start a duplicate grab.
    stats = album.get("statistics") or {}
    if album.get("hasFile") or (stats.get("percentOfTracks") or 0) >= 100:
        return {"requested": album.get("title"), "albumId": album_id, "alreadyOwned": True}

    # An album will not stay monitored while its artist is not: Lidarr accepts
    # the write and drops the flag. An artist imported on demand arrives
    # unmonitored — that is what keeps its whole discography out of the queue —
    # so the artist has to be lifted before the one requested album can be.
    # Both "could not keep ... monitored" strings are read by the panel's
    # requestFailureText, which shows them as "Lidarr is busy".
    artist_id = album.get("artistId") or (album.get("artist") or {}).get("id")
    if artist_id and not ensure_monitored("artist", artist_id):
        raise BridgeError(f"could not keep artist {artist_id} monitored")

    # Searching an unmonitored album finds releases and grabs none of them, so
    # a request that could not monitor it has failed, however healthy it looks.
    if not ensure_monitored("album", album_id):
        raise BridgeError(f"could not keep album {album_id} monitored")
    try:
        _post_json(f"{LIDARR_URL}/api/v1/command",
                   {"name": "AlbumSearch", "albumIds": [album_id]},
                   {"X-Api-Key": LIDARR_API_KEY})
    except FETCH_ERRORS:
        # The search never went out: undo the monitoring so the album does not read as
        # "requested" (via the monitored flag) without anything having been searched.
        unmonitor_album(album_id)
        raise
    remember_request(album_id, album.get("foreignAlbumId"), album.get("title"),
                     artist_id=artist_id)
    invalidate_missing_cache()
    return {"requested": album.get("title"), "albumId": album_id}


def remember_request(album_id: int, mbid: str | None, title: str | None,
                     artist_id: int | None = None, nd_artist_id: str | None = None,
                     source: str | None = None) -> None:
    """Write down that a person asked for this one.

    Only what came through here counts. Everything else Lidarr monitors, it
    monitors on its own account, and a tool that cannot tell those apart can
    neither trust the flag nor clear it.

    A failure to record is logged and swallowed: the album is already monitored
    and already being searched for, and losing the note is a smaller harm than
    reporting a request that did happen as if it had failed.
    """
    try:
        with REQUESTED_LOCK:
            seen = _load(REQUESTED_PATH, {})
            entry = {"mbid": mbid, "title": title, "at": int(time.time())}
            if artist_id is not None:
                entry["lidarrArtistId"] = int(artist_id)
            if nd_artist_id:
                entry["ndArtistId"] = nd_artist_id
            if source:
                entry["source"] = source
            seen[str(album_id)] = entry
            _save(REQUESTED_PATH, seen)
    except OSError as exc:
        log.warning("could not record the request for album %s: %s", album_id, exc)


def request_discography(nd_artist_id: str, include_requested: bool = False) -> dict:
    """Ask Lidarr for every studio album this artist has that the library lacks.

    The same calls request_album makes for one album (artist monitored, album
    monitored, remembered, searched) done in bulk: one artist check, one
    AlbumSearch command carrying every id. Albums already requested (or held
    by the library) are skipped and named so the caller can say so; albums
    only Discogs knows cannot be requested because Lidarr has no id for them.
    """
    # Refresh on purpose: a grab must act on the library as it is now, not on a cached
    # /missing answer (stale data could re-request an album that was imported meanwhile).
    data = missing_albums(nd_artist_id, refresh=True)
    lidarr_artist_id = data.get("lidarrArtistId")
    if not lidarr_artist_id:
        raise BridgeError("Lidarr does not hold this artist yet")
    if not ensure_monitored("artist", lidarr_artist_id):
        raise BridgeError(f"could not keep artist {lidarr_artist_id} monitored")

    requested, skipped, failed, album_ids, to_remember = [], [], [], [], []
    for entry in data.get("missing", []):
        title = entry.get("title") or ""
        album_id = entry.get("id")
        if album_id is None or entry.get("requestable") is False:
            skipped.append(title)
            continue
        if entry.get("requested") and not include_requested:
            skipped.append(title)
            continue
        try:
            if not ensure_monitored("album", int(album_id)):
                failed.append({"title": title, "error": "could not keep it monitored"})
                continue
            album_ids.append(int(album_id))
            to_remember.append((int(album_id), entry.get("mbid"), title))
            requested.append(title)
        except FETCH_ERRORS as exc:
            # ensure_monitored may have raised after its PUT had already stuck: undo it so the
            # album stays requestable instead of reading as "requested" via the monitored flag.
            # Unless a concurrent /request has recorded it meanwhile: that request is the user's
            # and must keep its monitoring.
            if str(album_id) not in _load(REQUESTED_PATH, {}):
                unmonitor_album(int(album_id))
            log.warning("request failed for %r: %s: %s", title, type(exc).__name__, exc)
            failed.append({"title": title, "error": "lookup failed"})

    if album_ids:
        try:
            _post_json(f"{LIDARR_URL}/api/v1/command",
                       {"name": "AlbumSearch", "albumIds": album_ids},
                       {"X-Api-Key": LIDARR_API_KEY})
        except FETCH_ERRORS:
            # The command never went out: roll back the monitoring this grab just did, or the
            # albums would read "requested" (monitored) while nothing was ever searched and a
            # later grab would skip them. Albums a concurrent /request recorded meanwhile are
            # left alone (its search must find them still monitored).
            asked_now = _load(REQUESTED_PATH, {})
            for album_id, _mbid, _title in to_remember:
                if str(album_id) not in asked_now:
                    unmonitor_album(album_id)
            raise
        # Only once the search is actually queued: remembering first meant a failed command
        # left every album recorded as requested (and therefore skipped by every later grab)
        # without any search ever having run. request_album has the same order.
        for album_id, mbid, title in to_remember:
            remember_request(album_id, mbid, title, artist_id=lidarr_artist_id,
                             nd_artist_id=nd_artist_id, source="discography")
        invalidate_missing_cache()
    return {"artist": data.get("artist"), "requested": requested,
            "skipped": skipped, "failed": failed, "count": len(requested)}


STATE = State()


def _read_overrides() -> tuple[dict[str, str], dict[str, object]]:
    """Hand-pinned name -> mbid, split into usable and malformed entries."""
    raw = _load(OVERRIDES_PATH, {})
    good: dict[str, str] = {}
    bad: dict[str, object] = {}
    for name, mbid in raw.items():
        key = str(name).strip()
        if not key:
            continue
        if _is_mbid(mbid):
            good[key] = mbid.strip().lower()
        else:
            bad[key] = mbid
    return good, bad


def sync() -> None:
    with SYNC_LOCK:
        _sync_locked()


def _sync_locked() -> None:
    """Refresh the resolved-id cache from Navidrome's starred artists."""
    cache = _load(CACHE_PATH, {})          # name -> mbid, resolved once and kept
    overrides, bad_overrides = _read_overrides()
    unresolved: dict[str, dict] = {}

    starred = starred_artists()
    names = sorted(starred)
    log.info("navidrome: %d starred artists", len(names))

    now = time.monotonic()
    for name in names:
        # Overrides are merged at publish time, never written into the cache:
        # persisting them would keep a pin alive after it is deleted by hand.
        if name in overrides:
            continue
        if name in bad_overrides:
            unresolved[name] = {
                "reason": f"overrides.json: {bad_overrides[name]!r} is not a MusicBrainz id",
                "candidates": [],
            }
            continue
        tagged = starred[name].get("mbid")
        if tagged:
            cache[name] = tagged  # Navidrome is tagged: a free, exact answer
            continue
        if name in cache:
            continue

        pending = _BACKOFF.get(name)
        if pending and now < pending["retry_at"]:
            unresolved[name] = {
                "reason": pending["reason"],
                "candidates": pending["candidates"],
                "retry_in_seconds": int(pending["retry_at"] - now),
            }
            continue

        mbid, reason, candidates = resolve(name, starred[name].get("id"))
        if mbid:
            cache[name] = mbid
            _BACKOFF.pop(name, None)
            log.info("resolved %r -> %s", name, mbid)
        else:
            attempts = (pending["attempts"] + 1) if pending else 1
            delay = min(REFRESH_SECONDS * (2 ** (attempts - 1)), MAX_BACKOFF_SECONDS)
            _BACKOFF[name] = {
                "attempts": attempts,
                "retry_at": time.monotonic() + delay,
                "reason": reason,
                "candidates": candidates,
            }
            unresolved[name] = {
                "reason": reason,
                "candidates": candidates,
                "retry_in_seconds": int(delay),
            }
            log.warning("unresolved %r: %s (retrying in %ds)", name, reason, delay)
        if LOOKUP_DELAY_SECONDS > 0:
            time.sleep(LOOKUP_DELAY_SECONDS)

    # Drop artists that are no longer starred so unstarring actually removes them.
    cache = {k: v for k, v in cache.items() if k in starred}
    for name in list(_BACKOFF):
        if name not in starred:
            _BACKOFF.pop(name, None)

    try:
        _save(CACHE_PATH, cache)
    except OSError as exc:
        # A cache we could not persist only costs re-resolution after a restart;
        # it must not throw away the artists this pass just resolved.
        log.error("could not persist %s: %s", CACHE_PATH, exc)

    published = dict(cache)
    published.update({n: overrides[n] for n in names if n in overrides})
    mbids = sorted(set(published.values()))
    changed = mbids != _load(PUBLISHED_PATH, [])

    # Publish before telling Lidarr, so the refresh it runs reads the new list.
    with STATE.lock:
        STATE.mbids = mbids
        STATE.unresolved = unresolved
        STATE.last_sync = time.strftime("%Y-%m-%dT%H:%M:%S%z")
        STATE.last_error = None

    if not changed:
        return
    try:
        _save(PUBLISHED_PATH, mbids)
    except OSError as exc:
        # Only costs one redundant refresh after a restart.
        log.error("could not persist %s: %s", PUBLISHED_PATH, exc)
    try:
        outcome = notify_lidarr()
        log.info("list changed (%d artists): %s", len(mbids), outcome)
    except FETCH_ERRORS as exc:
        # Lidarr still picks the change up on its own 6h refresh.
        outcome = f"{type(exc).__name__}: {exc}"
        log.warning("could not refresh lidarr: %s", outcome)
    with STATE.lock:
        STATE.last_push = f"{time.strftime('%Y-%m-%dT%H:%M:%S%z')} {outcome}"


def reap_stalled() -> dict:
    """Give up on downloads that have stopped moving, and let Lidarr try again.

    Age alone is a bad test — a large release legitimately takes hours — so what
    is measured is progress. A download whose remaining bytes have not changed
    for STALLED_HOURS is not slow, it is stuck: nobody in the swarm has the
    data, and no amount of waiting produces it.

    Removed with the release blocklisted, so Lidarr does not immediately grab
    the same dead copy again, and with a fresh search asked for, so the album
    stays wanted rather than quietly disappearing.

    Anything already fully downloaded is left alone. A finished download that
    will not import is a different failure with a different cause, and guessing
    at it here would delete files somebody may still want.
    """
    if STALLED_HOURS <= 0:
        return {"reaped": [], "watching": 0, "disabled": True}

    queue = lidarr_get("/api/v1/queue?pageSize=500&includeAlbum=true")
    seen = _load(STALLED_PATH, {})
    now = time.time()
    fresh: dict[str, dict] = {}
    reaped: list[dict] = []

    for item in queue.get("records", []):
        key = str(item.get("downloadId") or item.get("id"))
        size = item.get("size") or 0
        left = item.get("sizeleft") or 0
        if size > 0 and left <= 0:
            # Finished. Whatever is wrong with it, it is not a stall.
            continue
        # Both figures, because a torrent still waiting on its metadata reports
        # zero for each — and testing the remaining bytes alone read that as a
        # completed download and skipped it forever. Those are precisely the
        # ones worth dropping: five sat at zero for up to twenty-five hours,
        # never having learned what they were supposed to be fetching.
        before = seen.get(key)
        if before and before.get("size") == size and before.get("left") == left:
            since = before.get("since", now)
        else:
            since = now
        fresh[key] = {"size": size, "left": left, "since": since}

        if now - since < STALLED_HOURS * 3600:
            continue
        title = (item.get("album") or {}).get("title") or item.get("title") or "?"
        try:
            _delete(f"{LIDARR_URL}/api/v1/queue/{item['id']}"
                    "?removeFromClient=true&blocklist=true&skipRedownload=false",
                    {"X-Api-Key": LIDARR_API_KEY})
        except FETCH_ERRORS as exc:
            log.warning("could not drop stalled download %s: %s", title, exc)
            continue
        fresh.pop(key, None)
        hours = (now - since) / 3600
        reaped.append({"album": title, "stalled_hours": round(hours, 1)})
        log.info("dropped %r after %.1f h without a byte", title, hours)

    # Anything no longer in the queue is no longer this function's business.
    _save(STALLED_PATH, fresh)
    return {"reaped": reaped, "watching": len(fresh), "disabled": False}


def request_artist_by_mbid(mbid: str) -> dict:
    """Grab a Discover artist Lidarr does not hold yet: add it, then monitor + search its studio
    albums. Mirrors request_discography but sources albums from Lidarr (no Navidrome /missing)."""
    if not _is_mbid(mbid):
        raise BridgeError(f"{mbid!r} is not a MusicBrainz id")
    held = next((a for a in lidarr_get("/api/v1/artist")
                 if a.get("foreignArtistId") == mbid), None)
    if held is None:
        found = lidarr_get("/api/v1/artist/lookup?" + urllib.parse.urlencode({"term": f"lidarr:{mbid}"}))
        if not isinstance(found, list) or not found:
            raise BridgeError("Lidarr's metadata server does not know this artist")
        artist = found[0] or {}
        payload = dict(artist)
        payload.update(monitored=True, **importlist_defaults())
        payload["addOptions"] = {"monitor": "none", "searchForMissingAlbums": False}
        _post_json(f"{LIDARR_URL}/api/v1/artist", payload, {"X-Api-Key": LIDARR_API_KEY})
        log.info("discover: imported artist %r (%s)", artist.get("artistName"), mbid)
        deadline = time.monotonic() + IMPORT_WAIT_SECONDS
        while time.monotonic() < deadline:
            held = next((a for a in lidarr_get("/api/v1/artist")
                         if a.get("foreignArtistId") == mbid), None)
            if held is not None:
                break
            time.sleep(1)
        if held is None:
            raise BridgeError("Lidarr accepted the artist but has not listed it yet")
    artist_id = int(held["id"])
    # A freshly added artist has no album list until Lidarr has parsed its metadata server
    # release (the same asynchronous fetch import_artist_for waits out).
    albums = lidarr_get(f"/api/v1/album?artistId={artist_id}") or []
    deadline = time.monotonic() + DISCOVER_ALBUM_WAIT
    while not albums and time.monotonic() < deadline:
        time.sleep(1)
        albums = lidarr_get(f"/api/v1/album?artistId={artist_id}") or []
    # Navidrome is the ownership authority (same principle as _missing_albums_uncached): an artist
    # the library holds untagged or under a variant name is a Discover row the MBID index missed,
    # and sourcing albums from Lidarr alone would re-download what the library already has.
    owned_titles, owned_mbids = _navidrome_owned_albums(held.get("artistName") or "", mbid)
    requested, skipped, failed, album_ids, to_remember = [], [], [], [], []
    for album in albums:
        if not is_studio(album):
            continue
        stats = album.get("statistics") or {}
        if album.get("hasFile") or (stats.get("percentOfTracks") or 0) >= 100:
            continue
        title = album.get("title") or ""
        aid = album.get("id")
        if aid is None:
            continue
        album_mbid = (album.get("foreignAlbumId") or "").strip().lower()
        if album_mbid in owned_mbids or (owned_titles and norm_title(title) in owned_titles):
            skipped.append(title)
            continue
        try:
            if not ensure_monitored("album", int(aid)):
                failed.append({"title": title, "error": "could not keep it monitored"})
                continue
        except FETCH_ERRORS as exc:
            log.warning("request failed for %r: %s: %s", title, type(exc).__name__, exc)
            failed.append({"title": title, "error": "lookup failed"})
            continue
        album_ids.append(int(aid))
        to_remember.append((int(aid), album.get("foreignAlbumId"), title))
        requested.append(title)
    if album_ids:
        # Monitor the artist only now: an artist with nothing to grab (singles-only, all owned)
        # must not be left monitored in Lidarr as a silent future-release subscription.
        if not ensure_monitored("artist", artist_id):
            raise BridgeError(f"could not keep artist {artist_id} monitored")
        try:
            _post_json(f"{LIDARR_URL}/api/v1/command",
                       {"name": "AlbumSearch", "albumIds": album_ids},
                       {"X-Api-Key": LIDARR_API_KEY})
        except FETCH_ERRORS:
            asked_now = _load(REQUESTED_PATH, {})
            for aid, _mbid, _title in to_remember:
                if str(aid) not in asked_now:
                    unmonitor_album(aid)
            raise
        for aid, album_mbid, title in to_remember:
            remember_request(aid, album_mbid, title, artist_id=artist_id, source="discover")
        with _OWNED_LOCK:
            _OWNED_CACHE.pop("idx", None)
        invalidate_missing_cache()
    return {"artist": held.get("artistName"), "lidarrArtistId": artist_id,
            "requested": requested, "skipped": skipped, "failed": failed,
            "count": len(requested)}


def escalate_requests() -> list[dict]:
    """Auto-escalation: individual requests Lidarr could not satisfy -> grab the discography.

    When ESCALATE_MIN_REQUESTED (default 3) or more requested albums of one artist are still
    unsatisfied ESCALATE_AFTER seconds (default 3600) after they were requested -- Lidarr holds
    no files for them and nothing for them is in its download queue -- the individual request
    entries are dropped and request_discography(nd, include_requested=True) is run: every
    missing studio album is monitored and searched in one AlbumSearch. Those albums are then
    re-recorded with source "discography". ESCALATE_COOLDOWN (default 21600 s) per artist keeps
    an artist whose discography has no usable releases from being re-searched on every pass.
    """
    asked = _load(REQUESTED_PATH, {})
    if not asked:
        return []
    cooldown = _load(ESCALATED_PATH, {})
    now = time.time()
    groups: dict[int, list[str]] = {}
    filled: dict[str, int] = {}
    for aid, meta in asked.items():
        if not isinstance(meta, dict):
            continue
        if (meta.get("source") or "") == "discography":
            # Already produced by an escalation: not a user request any more. This is what
            # gives an unsatisfiable discography a terminal state instead of re-grabbing it
            # every ESCALATE_COOLDOWN forever.
            continue
        art = meta.get("lidarrArtistId")
        if art is None:
            # Entries recorded before the metadata existed: ask Lidarr which artist holds the
            # album, and remember the answer so the lookup happens once.
            try:
                album = lidarr_get(f"/api/v1/album/{aid}")
            except FETCH_ERRORS:
                continue
            art = album.get("artistId") or (album.get("artist") or {}).get("id")
            if art is None:
                continue
            try:
                filled[str(aid)] = int(art)
            except (TypeError, ValueError):
                continue
        try:
            groups.setdefault(int(art), []).append(str(aid))
        except (TypeError, ValueError):
            continue
    if filled:
        with REQUESTED_LOCK:
            cur = _load(REQUESTED_PATH, {})
            for aid, art in filled.items():
                if isinstance(cur.get(aid), dict):
                    cur[aid]["lidarrArtistId"] = art
            _save(REQUESTED_PATH, cur)
    if not groups:
        return []
    queued = _queue_album_ids()
    escalated: list[dict] = []
    for art_id, album_ids in groups.items():
        last = cooldown.get(str(art_id))
        try:
            if last is not None and now - float(last) < ESCALATE_COOLDOWN:
                continue
        except (TypeError, ValueError):
            pass
        unsatisfied: list[str] = []
        for aid in album_ids:
            meta = asked.get(aid, {})
            try:
                if now - float(meta.get("at") or 0) < ESCALATE_AFTER:
                    continue
            except (TypeError, ValueError):
                continue
            try:
                album = lidarr_get(f"/api/v1/album/{aid}")
            except FETCH_ERRORS:
                continue
            stats = album.get("statistics") or {}
            if album.get("hasFile") or (stats.get("percentOfTracks") or 0) >= 100:
                continue
            try:
                if int(aid) in queued:
                    continue
            except (TypeError, ValueError):
                continue
            unsatisfied.append(aid)
        if len(unsatisfied) < ESCALATE_MIN_REQUESTED:
            continue
        try:
            artist = lidarr_get(f"/api/v1/artist/{art_id}")
            name = (artist.get("artistName") or "").strip()
            # MBID first: a name match can land on a different artist that shares the name, and
            # request_discography would then grab the wrong discography. Name search stays only as
            # a fallback for artists whose Navidrome entry carries no MusicBrainz id.
            artist_mbid = (artist.get("foreignArtistId") or "").strip().lower()
            match = (_owned_artist_index()["byMbid"].get(artist_mbid)
                     if _is_mbid(artist_mbid) else None)
            nd_id = match["id"] if match else (_navidrome_artist_id_for_name(name) if name else None)
        except FETCH_ERRORS as exc:
            log.warning("escalation: could not resolve artist %s: %s", art_id, exc)
            continue
        if not nd_id:
            log.warning("escalation: no Navidrome artist for %r (lidarr %s)", name, art_id)
            continue
        # No pre-drop: request_discography(include_requested=True) sees every missing album
        # anyway, and its remember_request overwrites these entries with source "discography"
        # on success (which is the drop). If it fails, the user's request entries are still
        # there and the next pass retries; nothing is erased.
        try:
            result = request_discography(nd_id, include_requested=True)
        except FETCH_ERRORS as exc:
            log.warning("escalation: discography grab failed for %r: %s", name, exc)
            continue
        cooldown = _load(ESCALATED_PATH, {})
        cooldown[str(art_id)] = now
        _save(ESCALATED_PATH, cooldown)
        entry = {"artist": name, "lidarrArtistId": art_id, "ndArtistId": nd_id,
                 "dropped": unsatisfied, "requested": result.get("count", 0),
                 "at": int(now)}
        log.info("escalated %r: %d unsatisfied requests dropped, discography grab %d albums",
                 name, len(unsatisfied), result.get("count", 0))
        escalated.append(entry)
    return escalated


# Deferred imports: these edges sit inside a same-layer import cycle.
# A module-level import here would deadlock it; by this point every def above
# is already bound, so the partially initialised module answers correctly.
from ndlb.domain.artist import resolve  # noqa: E402

from ndlb.domain.missing import invalidate_missing_cache, is_studio, missing_albums  # noqa: E402
