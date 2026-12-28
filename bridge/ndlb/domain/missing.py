"""ndlb domain/missing.py — moved verbatim from bridge.py at S3 (plan 1 v2)."""

from __future__ import annotations

import os
import re
import threading
import time

from ndlb.cache import CACHE_PATH, _load, _save
from ndlb.config import BridgeError, FETCH_ERRORS, MISSING_CACHE_TTL, STATE_DIR, log
from ndlb.parsers.misc import norm_title
from ndlb.store import _db_clear_kind, _db_hit, _db_label, _db_queue_refresh, _db_stale, _db_store
from ndlb.upstream.discogs import _discogs_artist_id_cached, _discogs_cached_extra, _discogs_discography_cached
from ndlb.upstream.lidarr import lidarr_get
from ndlb.upstream.musicbrainz import musicbrainz_albums
from ndlb.upstream.navidrome import subsonic


MISSING_CACHE_LOCK = threading.Lock()

_MISSING_CACHE: dict[str, tuple[float, dict]] = {}

MISSING_CACHE_PATH = os.path.join(STATE_DIR, "missing_cache.json")

_MISSING_CACHE_LOADED = [False]


def owns_title(owned: set[str], title: str) -> bool:
    """Whether the library already holds this catalogue title.

    An owned copy often carries an edition suffix the catalogue title does not
    — "Raping Uranus: The Lost Tracks Of Alien Fucker" against plain "Raping
    Uranus" — and those suffixes are not always parenthesised, so a prefix
    match catches them. Only in that direction: an owned plain title must not
    satisfy a distinct catalogue entry that extends it, such as a live
    recording named after the studio album.

    Both the missing list and identity checking ask this question, and they
    have to answer it the same way. When they disagreed, an artist whose only
    shared record carried such a suffix looked like a different band entirely.
    """
    return owned_match(owned, title) is not None


# A split is credited to two acts, and no two catalogues write it the same way:
# the library calls one here "Mizar vs Spasm" where MusicBrainz has
# "Spasm / Mizar". Same record, same two bands, reversed — and compared as
# strings it read as an album nobody owns.
_SPLIT = re.compile(r"\s+vs\s+")


def split_parts(key: str) -> frozenset[str] | None:
    """The acts named by a split title, or None when it is not one.

    Only titles that name more than one act qualify, so an ordinary album is
    never compared this way — matching by unordered parts is looser than
    matching by string, and it is only safe where the order genuinely carries
    no meaning.
    """
    parts = {p.strip() for p in _SPLIT.split(key) if p.strip()}
    return frozenset(parts) if len(parts) > 1 else None


def owned_match(owned, title: str) -> str | None:
    """The owned title that satisfies this catalogue title, or None.

    Same rule as owns_title, which is written in terms of this one so the two
    can never drift. Callers that need to know *which* copy matched — to name
    its Navidrome id, say — ask here instead of matching titles a second time.
    """
    key = norm_title(title)
    for have in owned:
        if have == key or have.startswith(key + " "):
            return have
    parts = split_parts(key)
    if parts is not None:
        for have in owned:
            if split_parts(have) == parts:
                return have
    return None


def catalogue_overlap(mbid: str, owned: set[str]) -> tuple[set[str], int]:
    """What an artist's catalogue shares with the library, and its size.

    A catalogue that could not be read, or that lists nothing at all, reports
    zero for both. That distinction matters: absence of evidence is not
    evidence of a mismatch, and only a real discography that shares nothing
    with a real library says anything about identity.
    """
    try:
        albums = musicbrainz_albums(mbid)
    except FETCH_ERRORS as exc:
        log.warning("discography lookup failed for %s: %s", mbid, exc)
        return set(), 0
    return {t for t in albums if owns_title(owned, t)}, len(albums)


def disambiguate(candidates: list[dict], owned: set[str]) -> tuple[dict | None, list[dict]]:
    """Pick the artist whose discography contains the albums already owned.

    Several unrelated bands share a name, but they do not share a back
    catalogue. Holding "Abismo" and "Los signos del Fauno" identifies exactly
    one of the ten artists called Delirium, and no human has to be asked.

    Returns the winner and, either way, every candidate with its overlap so an
    unresolved name can show its working.
    """
    scored = []
    for cand in candidates:
        overlap, total = catalogue_overlap(cand["foreignArtistId"], owned)
        scored.append({"candidate": cand, "overlap": overlap, "total": total})
    scored.sort(key=lambda s: len(s["overlap"]), reverse=True)

    report = [
        {"mbid": s["candidate"]["foreignArtistId"],
         "disambiguation": s["candidate"].get("disambiguation") or "",
         "albums_in_common": sorted(s["overlap"])}
        for s in scored
    ]
    best = scored[0] if scored else None
    if not best or not best["overlap"]:
        return None, report
    # A tie is not an answer: two catalogues matching equally well means the
    # library cannot tell them apart either.
    runner_up = scored[1]["overlap"] if len(scored) > 1 else set()
    if len(best["overlap"]) == len(runner_up):
        return None, report
    return best["candidate"], report


# Secondary types that describe a record rather than add one to a discography.
_NOT_A_GAP = {
    "compilation", "live", "remix", "soundtrack", "dj-mix", "mixtape/street",
    "demo", "interview", "audiobook", "audio drama", "spokenword",
}


def is_studio(album: dict) -> bool:
    """Whether a Lidarr album counts as a gap when the library lacks it.

    Lidarr's metadata profile is deliberately wide, so that every record the
    library already holds — demos, EPs, live sets — is catalogued and can carry
    a quality badge. That same width would otherwise fill the missing list with
    singles nobody considers absent.
    """
    if (album.get("albumType") or "") != "Album":
        return False
    return not any((s or "").lower() in _NOT_A_GAP
                   for s in (album.get("secondaryTypes") or []))


def enumerating_pressings(added: int, catalogue: int) -> bool:
    """Whether a second catalogue is naming records or listing pressings.

    Discogs earns its place by covering what MusicBrainz missed: for a band
    nobody catalogued properly it found three records that were genuinely
    absent, one of them already on the shelf.

    For a band everybody catalogued it does something else entirely. It lists
    every pressing, so AC/DC — whose seventeen albums MusicBrainz has in full —
    came back with sixty-one more singles, promos and radio specials, burying
    the thirteen records that could actually be requested.

    Adding more than the catalogue holds is the signal. A source filling gaps
    adds a few; one enumerating pressings adds more than exist. An empty
    catalogue proves nothing either way and is left alone, because that is the
    case where the second source is all there is.
    """
    return catalogue > 0 and added > catalogue


def _missing_albums_uncached(nd_artist_id: str, force_discogs: bool = False) -> dict:
    """Albums Lidarr knows for this artist that Navidrome does not have.

    Lidarr's own "missing" count is useless here: it only sees its own root
    folder, so every album already in the wider library reads as missing.
    Navidrome is the authority on what is actually owned.
    """
    artist = subsonic("getArtist", id=nd_artist_id).get("artist", {})
    name = (artist.get("name") or "").strip()
    if not name:
        raise BridgeError(f"no Navidrome artist with id {nd_artist_id!r}")
    # Titles are how the catalogues are compared, but they are a poor way to
    # pair a browser tile with its entry afterwards: MusicBrainz files the 1999
    # demo as "Ultra Vomit" while the library calls the folder "Demo", and no
    # amount of normalising makes those two strings meet. The Navidrome id does
    # meet, exactly, so it travels with the answer.
    owned_ids: dict[str, str] = {}
    for album in artist.get("album", []):
        if album.get("name") and album.get("id"):
            owned_ids.setdefault(norm_title(album["name"]), album["id"])
    owned = set(owned_ids)

    def is_owned(title: str) -> bool:
        return owns_title(owned, title)

    overrides, _ = _read_overrides()
    mbid = overrides.get(name) or _load(CACHE_PATH, {}).get(name)

    catalogue = lidarr_get("/api/v1/artist")
    match = next((a for a in catalogue if a.get("foreignArtistId") == mbid), None) if mbid else None
    if match is None:
        # An artist can be in Lidarr without ever having been starred: pressing
        # Request on one imports it on the spot. Looking only in the starred
        # cache then answered "not monitored yet" about an artist Lidarr was
        # already holding and searching for — and hid, from the one page that
        # should show it, the fact that those albums had been asked for.
        match = next((a for a in catalogue
                      if norm_title(a.get("artistName", "")) == norm_title(name)), None)

    if match is None:
        return {"artist": name, "monitored": False, "owned": len(owned), "missing": [],
                "generatedAt": int(time.time()),
                "hint": ("starred, but Lidarr has not imported it yet" if mbid
                         else "not monitored yet — star this artist in Navidrome")}

    # Lidarr's catalogue is what can actually be requested, because everything
    # it does is keyed on MusicBrainz ids.
    asked = _load(REQUESTED_PATH, {})
    entries = []
    for album in lidarr_get(f"/api/v1/album?artistId={match['id']}"):
        entries.append((album, {
            "id": album["id"], "title": album["title"],
            "year": (album.get("releaseDate") or "")[:4],
            "type": album.get("albumType", ""), "requestable": True,
            # The release-group id, so a caller can fetch cover art for an
            # album nobody owns a copy of.
            "mbid": album.get("foreignAlbumId"),
            # A request this service was actually asked to make, kept in the
            # state volume: it survives a cleared browser and reads the same on
            # every device, which a note in one browser's storage does not.
            #
            # Lidarr's monitored flag is still honoured for anything predating
            # that record, so a request already in flight is never forgotten —
            # but it is no longer the whole answer, because Lidarr monitors
            # albums nobody asked for and the panel then called them requested.
            "requested": str(album["id"]) in asked or bool(album.get("monitored")),
        }))

    # Pair each catalogue album with the copy on the shelf, exact titles first.
    # The prefix rule exists for edition suffixes, and it is greedy: "Ultra
    # Vomit" — MusicBrainz's name for the 1999 demo — is a prefix of "Ultra
    # Vomit et le pouvoir de la puissance", so on a single pass the demo claimed
    # the 2024 album and the button on that tile would have gone looking for the
    # wrong record. Letting exact matches take their copy first, and letting no
    # copy be claimed twice, keeps the pairing honest.
    claimed: dict[str, dict] = {}
    for _, entry in entries:
        key = norm_title(entry["title"])
        if key in owned_ids and key not in claimed:
            claimed[key] = entry
    for _, entry in entries:
        if entry.get("ndId"):
            continue
        matched = owned_match(owned, entry["title"])
        if matched is not None and claimed.get(matched) in (None, entry):
            claimed[matched] = entry
            entry["ndId"] = owned_ids[matched]
    for key, entry in claimed.items():
        entry["ndId"] = owned_ids[key]

    requestable, held = {}, []
    for album, entry in entries:
        if entry.get("ndId"):
            # Owned is not the same as finished. A record held only as MP3 can
            # still be asked for, and the panel cannot ask without an id — so
            # the ones already on the shelf are named too, and whoever draws
            # them decides which are worth offering to improve. Every type
            # belongs here: a demo held as a 160 kbps rip is still worth
            # offering to replace, even though nobody would call it a gap.
            held.append(entry)
        elif is_studio(album):
            # A gap in a collection is a studio album. Singles, live records
            # and demos are catalogued so the ones already owned can carry a
            # badge, but listing them as missing would bury the four records
            # that actually are under forty that never were.
            requestable[norm_title(entry["title"])] = entry
    missing = dict(requestable)

    # Discogs lists records MusicBrainz has never heard of — this band's 2017
    # album among them — so it decides what the discography really is. What it
    # adds cannot be requested, since Lidarr has no id for it, but a record you
    # did not know existed is worth naming even when nothing can fetch it.
    #
    # Discogs is the slow half (throttled searches, seconds per artist), so it is cached in
    # the bridge DB and never blocks the answer: a cold artist answers at once from the
    # Lidarr catalogue and queues the Discogs pass for the background worker.
    extra: list[dict] = []
    if force_discogs:
        try:
            discogs_id = _discogs_artist_id_cached(name, owned)
            extra = _discogs_discography_cached(discogs_id) if discogs_id else []
        except FETCH_ERRORS as exc:
            log.warning("discogs lookup failed for %r: %s", name, exc)
            extra = []
    else:
        cached_extra = _discogs_cached_extra(name)
        if cached_extra is None:
            _db_queue_refresh("missing", nd_artist_id, _db_label(artist_id=nd_artist_id))
        else:
            extra = cached_extra
    # Discogs is here to cover what MusicBrainz missed, and for a band nobody
    # catalogued properly that is exactly what it does: seven albums against
    # ten, including the 2017 record already on the shelf.
    #
    # For a band everybody catalogued it does something else. Discogs lists
    # every pressing, so AC/DC — whose seventeen albums MusicBrainz has in full
    # — came back with sixty-one more: singles, promos, radio specials, box
    # sets. Thirteen records that could actually be requested were buried under
    # sixty-one that never could be.
    #
    # Adding more than the catalogue holds is the signal. A source filling gaps
    # adds a few; one enumerating pressings adds more than exist.
    unseen = [a for a in extra
              if not is_owned(a["title"]) and norm_title(a["title"]) not in missing]
    pressings = 0
    if enumerating_pressings(len(unseen), len(entries)):
        pressings = len(unseen)
        log.info("discogs added %d entries to a catalogue of %d for %r: "
                 "pressings rather than records, dropped",
                 len(unseen), len(entries), name)
        extra = [a for a in extra if norm_title(a["title"]) in missing]

    for album in extra:
        key = norm_title(album["title"])
        if is_owned(album["title"]):
            continue
        if key in missing:
            # Cover Art Archive only has what somebody uploaded, and for an
            # obscure pressing that is often nothing. Discogs came with a
            # thumbnail already, so keep it as the fallback.
            missing[key].setdefault("cover", album.get("cover") or "")
            continue
        missing[key] = {"id": None, "title": album["title"], "year": album["year"],
                        "type": "Album", "requestable": False, "source": "discogs",
                        "cover": album.get("cover") or ""}

    missing = sorted(missing.values(), key=lambda a: a["year"] or "9999")
    return {"artist": name, "monitored": True, "owned": len(owned),
            "artistMbid": mbid, "lidarrArtistId": match["id"],
            # Named rather than silently dropped: a caller that hides something
            # should be able to say how much, and a count nobody can see is
            # indistinguishable from a bug.
            "discogsPressingsHidden": pressings,
            "missing": missing, "held": held, "generatedAt": int(time.time())}


def _missing_cache_persist() -> None:
    try:
        with MISSING_CACHE_LOCK:
            # Snapshot AND write under the lock: a concurrent invalidate could otherwise write
            # the empty file first and this stale snapshot on top of it.
            snapshot = {k: [ts, v] for k, (ts, v) in _MISSING_CACHE.items()}
            _save(MISSING_CACHE_PATH, snapshot)
    except OSError as exc:
        log.warning("could not persist the missing-albums cache: %s", exc)


def missing_albums(nd_artist_id: str, refresh: bool = False) -> dict:
    """Missing-albums list for one Navidrome artist: memory cache -> bridge DB -> live compute.

    The list is a stored fact (bridge DB, 7 d fresh / 14 d stale-while-revalidate), not a 10 min
    cache: every visit is answered from cache/DB within milliseconds, and a stale row is
    refreshed by the background queue. `invalidate_missing_cache()` drops it the moment a
    request is queued or an import lands, so the list does not sit stale for a week.
    """
    with MISSING_CACHE_LOCK:
        if not _MISSING_CACHE_LOADED[0]:
            _MISSING_CACHE_LOADED[0] = True
            raw = _load(MISSING_CACHE_PATH, {})
            for k, v in raw.items():
                if isinstance(v, list) and len(v) == 2 and isinstance(v[1], dict):
                    try:
                        _MISSING_CACHE[str(k)] = (float(v[0]), v[1])
                    except (TypeError, ValueError):
                        continue
        hit = _MISSING_CACHE.get(nd_artist_id)
    if not refresh:
        if hit is not None and time.time() - hit[0] < MISSING_CACHE_TTL:
            _db_hit("missing", nd_artist_id)
            return hit[1]
        stale = _db_stale("missing", nd_artist_id, _db_label(artist_id=nd_artist_id))
        if stale is not None:
            with MISSING_CACHE_LOCK:
                _MISSING_CACHE[nd_artist_id] = (time.time(), stale)
            return stale
    data = _missing_albums_uncached(nd_artist_id, force_discogs=refresh)
    with MISSING_CACHE_LOCK:
        _MISSING_CACHE[nd_artist_id] = (time.time(), data)
    _db_store("missing", nd_artist_id, _db_label(artist_id=nd_artist_id), data)
    _db_hit("missing", nd_artist_id)
    _missing_cache_persist()
    return data


def invalidate_missing_cache() -> None:
    with MISSING_CACHE_LOCK:
        _MISSING_CACHE.clear()
    _missing_cache_persist()
    _db_clear_kind("missing")


# Deferred imports: these edges sit inside a same-layer import cycle.
# A module-level import here would deadlock it; by this point every def above
# is already bound, so the partially initialised module answers correctly.
from ndlb.domain.requests import REQUESTED_PATH, _read_overrides  # noqa: E402
