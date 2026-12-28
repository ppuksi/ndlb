"""ndlb upstream/discogs.py — moved verbatim from bridge.py at S2 (plan 1 v2)."""

from __future__ import annotations

import json
import threading
import time
import urllib.error
import urllib.parse
import urllib.request

from ndlb.config import DISCOGS_KEY, DISCOGS_MIN_INTERVAL, DISCOGS_SECRET, DISCOGS_TOKEN, FETCH_ERRORS, MB_USER_AGENT, log
from ndlb.parsers.misc import _discogs_release_rows, _remix_plain, norm_title
from ndlb.store import _db_label, _db_load, _db_store


_DISCOGS_LAST = [0.0]

_DISCOGS_LOCK = threading.Lock()


def discogs_get(path: str) -> dict:
    """Call Discogs, throttled, identifying ourselves as it requires."""
    with _DISCOGS_LOCK:            # per process; two hosts can still overlap (audit F7)
        wait = DISCOGS_MIN_INTERVAL - (time.monotonic() - _DISCOGS_LAST[0])
        if wait > 0:
            time.sleep(wait)
        _DISCOGS_LAST[0] = time.monotonic()
    headers = {"User-Agent": MB_USER_AGENT}
    if DISCOGS_KEY and DISCOGS_SECRET:
        headers["Authorization"] = f"Discogs key={DISCOGS_KEY}, secret={DISCOGS_SECRET}"
    elif DISCOGS_TOKEN:
        headers["Authorization"] = f"Discogs token={DISCOGS_TOKEN}"
    req = urllib.request.Request("https://api.discogs.com" + path, headers=headers)
    with urllib.request.urlopen(req, timeout=30) as resp:
        return json.load(resp)


def discogs_artist_id(name: str, owned: set[str]) -> int | None:
    """Find the Discogs artist by searching for a record it is known to have.

    Discogs lists 326 artists called "Delirium", so asking it by name is
    hopeless. Asking for one of their records is not: a release title that
    returns a single hit has identified the artist, because no other band by
    that name released a record by that title.

    Titles are tried until one is that specific. A title shared with other
    bands simply returns several hits and is skipped.
    """
    # Longest titles first: a long title is the distinctive one, and every probe is a Discogs
    # call (throttled): the old alphabetical walk could spend a dozen calls before a hit.
    titles = [t for t in sorted(owned, key=lambda t: (-len(t), t)) if t][:10]
    for title in titles:
        query = urllib.parse.urlencode({
            "type": "release", "artist": name, "release_title": title, "per_page": 5,
        })
        try:
            found = discogs_get(f"/database/search?{query}").get("results") or []
        except FETCH_ERRORS as exc:
            log.warning("discogs search failed for %r / %r: %s", name, title, exc)
            continue
        if len(found) != 1:
            continue
        try:
            release = discogs_get(f"/releases/{found[0]['id']}")
        except FETCH_ERRORS as exc:
            log.warning("discogs release %s unreadable: %s", found[0]["id"], exc)
            continue
        artists = release.get("artists") or []
        if artists:
            log.info("discogs: %r identified as %r via %r",
                     name, artists[0].get("name"), title)
            return int(artists[0]["id"])
    return None


def discogs_discography(artist_id: int) -> list[dict]:
    """Albums Discogs credits to this artist, newest title kept once.

    Only main-artist entries count: an appearance on somebody else's record is
    not part of a discography. Compilations are dropped for the same reason a
    "Greatest Hits" is not a missing album.
    """
    data = discogs_get(f"/artists/{artist_id}/releases?per_page=100&sort=year")
    out: dict[str, dict] = {}
    for rel in data.get("releases", []):
        if rel.get("role") != "Main":
            continue
        fmt = str(rel.get("format") or "")
        if "Comp" in fmt or "Single" in fmt:
            continue
        title = (rel.get("title") or "").strip()
        if not title:
            continue
        key = norm_title(title)
        year = str(rel.get("year") or "")
        # The same album appears as a master and again per pressing; keep the
        # earliest year, which is the one a discography should show.
        prev = out.get(key)
        if prev is None or (year and (not prev["year"] or year < prev["year"])):
            # The listing already carries a thumbnail per release, so cover art
            # costs nothing beyond this one request.
            out[key] = {"title": title, "year": year, "cover": rel.get("thumb") or ""}
    return sorted(out.values(), key=lambda a: a["year"] or "9999")


# Discogs is the slow half of /missing (a throttled search per owned title, then a releases
# page): caching both the artist id and the discography in the bridge DB turns the 8 s cold
# /missing into milliseconds. Re-derived at most weekly.
def _discogs_artist_id_cached(name: str, owned: set[str]) -> int | None:
    key = norm_title(name)
    if not key:
        return None
    hit = _db_load("discogs_artist", key)
    if hit is not None and isinstance(hit[0], dict) and hit[0].get("id"):
        return int(hit[0]["id"])
    did = discogs_artist_id(name, owned)
    if did:
        _db_store("discogs_artist", key, _db_label(name=name), {"id": int(did)})
    else:
        # remember the miss too: without it every visit would queue another Discogs search
        _db_store("discogs_artist", key, _db_label(name=name), {"id": 0})
    return did


def _discogs_discography_cached(discogs_id: int) -> list[dict]:
    key = str(discogs_id)
    hit = _db_load("discogs_disc", key)
    if hit is not None and isinstance(hit[0], dict) and isinstance(hit[0].get("items"), list):
        if time.time() - float(hit[1]) < 7 * 86400:
            return list(hit[0]["items"])
    items = discogs_discography(discogs_id)
    if items is not None:
        _db_store("discogs_disc", key, _db_label(discogs_id=discogs_id), {"items": items})
    return items


def _discogs_cached_extra(name: str) -> list[dict] | None:
    """Cached Discogs extras for an artist; None when the artist id or discography is cold."""
    key = norm_title(name)
    if not key:
        return None
    hit = _db_load("discogs_artist", key)
    if hit is None or not isinstance(hit[0], dict) or "id" not in hit[0]:
        return None
    if int(hit[0].get("id") or 0) == 0:
        return []  # known miss: this artist has no Discogs match (cached for 7 days too)
    hit2 = _db_load("discogs_disc", str(int(hit[0]["id"])))
    if hit2 is not None and isinstance(hit2[0], dict) and isinstance(hit2[0].get("items"), list):
        if time.time() - float(hit2[1]) < 7 * 86400:
            return list(hit2[0]["items"])
    return None


def _discogs_remixes(title: str, artist: str, limit: int,
                     aliases: set[str] | None = None) -> list[dict]:
    """Discogs release search then up to three tracklists (needs DISCOGS_TOKEN or key+secret).

    Discogs has no flat "remixes of X" list: /database/search answers RELEASES and the remix
    names live in each release's tracklist, so the search narrows to releases whose title
    carries the base title and discogs_get (throttled, ~1.1 s/call with the token) reads at
    most three of them. Without a credential /database/search is 401, so return [].
    """
    if not (DISCOGS_TOKEN or (DISCOGS_KEY and DISCOGS_SECRET)):
        return []
    aliases = aliases or {norm_title(artist)}
    q = urllib.parse.urlencode({"q": f"{artist} {title}".strip(), "type": "release",
                                "per_page": "25"})
    found = discogs_get(f"/database/search?{q}").get("results") or []
    base = norm_title(title)
    out: list[dict] = []
    seen: set[str] = set()
    checked = 0
    for hit in found:
        if checked >= 3 or len(out) >= limit:
            break
        if not isinstance(hit, dict) or not hit.get("id"):
            continue
        if base not in norm_title(str(hit.get("title") or "")):
            continue
        checked += 1
        try:
            rel = discogs_get(f"/releases/{hit['id']}")
        except FETCH_ERRORS as exc:
            log.warning("discogs release %s unreadable: %s", hit.get("id"), exc)
            continue
        for row in _discogs_release_rows(rel, title, artist, limit, aliases):
            if len(out) >= limit:
                break
            dkey = f"{_remix_plain(row['title'])}|{norm_title(row['artist'])}"
            if dkey in seen:
                continue
            seen.add(dkey)
            out.append(row)
    return out
