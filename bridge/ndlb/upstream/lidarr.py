"""ndlb upstream/lidarr.py — moved verbatim from bridge.py at S2 (plan 1 v2)."""

from __future__ import annotations

import json
import time
import urllib.error
import urllib.parse
import urllib.request

from ndlb.config import BridgeError, FETCH_ERRORS, LIDARR_API_KEY, LIDARR_IMPORTLIST_ID, LIDARR_URL, log
from ndlb.parsers.misc import _is_mbid
from ndlb.upstream.navidrome import _get_json


def lidarr_lookup(name: str) -> list[dict]:
    if not LIDARR_API_KEY:
        raise BridgeError("LIDARR_API_KEY is not set")
    url = f"{LIDARR_URL}/api/v1/artist/lookup?" + urllib.parse.urlencode({"term": name})
    results = _get_json(url, {"X-Api-Key": LIDARR_API_KEY})
    if not isinstance(results, list):
        raise BridgeError("artist/lookup did not return a list")
    return results


def _send_json(url: str, body: object, method: str, headers: dict | None = None) -> object:
    payload = json.dumps(body).encode()
    req = urllib.request.Request(url, data=payload, method=method,
                                 headers={"Content-Type": "application/json", **(headers or {})})
    with urllib.request.urlopen(req, timeout=30) as resp:
        raw = resp.read()
        return json.loads(raw) if raw else None


def _post_json(url: str, body: object, headers: dict | None = None) -> object:
    return _send_json(url, body, "POST", headers)


def _put_json(url: str, body: object, headers: dict | None = None) -> object:
    return _send_json(url, body, "PUT", headers)


def _delete(url: str, headers: dict | None = None) -> None:
    """A DELETE whose reply is not worth reading.

    Lidarr answers an empty body here, and json.load on nothing raises — which
    would report a removal that worked as a failure.
    """
    req = urllib.request.Request(url, headers=headers or {}, method="DELETE")
    with urllib.request.urlopen(req, timeout=60) as resp:
        resp.read()


# Resolved once per process: the id only changes if the list is recreated.
_IMPORTLIST_ID: int | None = None


def importlist_id() -> int | None:
    """The Lidarr import list to refresh, from config or by discovery."""
    global _IMPORTLIST_ID
    if LIDARR_IMPORTLIST_ID.isdigit():
        return int(LIDARR_IMPORTLIST_ID)
    if _IMPORTLIST_ID is not None:
        return _IMPORTLIST_ID

    lists = _get_json(f"{LIDARR_URL}/api/v1/importlist", {"X-Api-Key": LIDARR_API_KEY})
    if not isinstance(lists, list):
        raise BridgeError("importlist did not return a list")
    custom = [item for item in lists
              if isinstance(item, dict) and item.get("implementation") == "CustomImport"]
    if len(custom) != 1:
        # Guessing between several would refresh somebody else's list.
        raise BridgeError(
            f"found {len(custom)} CustomImport lists; set LIDARR_IMPORTLIST_ID to pick one")
    _IMPORTLIST_ID = int(custom[0]["id"])
    log.info("lidarr import list discovered: id=%d", _IMPORTLIST_ID)
    return _IMPORTLIST_ID


def notify_lidarr() -> str:
    """Ask Lidarr to re-read the list now.

    A plain ImportListSync respects the list's MinRefreshInterval (6h for
    CustomImport) and would silently do nothing; passing definitionId takes the
    single-list path, which fetches immediately.
    """
    list_id = importlist_id()
    if list_id is None:
        return "no import list to refresh"
    _post_json(f"{LIDARR_URL}/api/v1/command",
               {"name": "ImportListSync", "definitionId": list_id},
               {"X-Api-Key": LIDARR_API_KEY})
    return f"refreshed import list {list_id}"


def lidarr_get(path: str) -> object:
    if not LIDARR_API_KEY:
        raise BridgeError("LIDARR_API_KEY is not set")
    return _get_json(f"{LIDARR_URL}{path}", {"X-Api-Key": LIDARR_API_KEY})


def importlist_defaults() -> dict:
    """Quality profile, metadata profile and root folder for a newly added artist.

    Taken from the import list rather than from configuration of our own: an
    artist arriving through a request should land exactly where a starred one
    would, and there is no reason to have two places that can disagree.
    """
    list_id = importlist_id()
    for item in lidarr_get("/api/v1/importlist"):
        if item.get("id") != list_id:
            continue
        # Named rather than subscripted. A raw KeyError here is not a fetch
        # error, so it escapes the request handler entirely and drops the
        # connection — the panel sees a dead socket for a list that is merely
        # configured oddly, which is the least informative failure available.
        missing = [k for k in ("qualityProfileId", "metadataProfileId", "rootFolderPath")
                   if item.get(k) is None]
        if missing:
            raise BridgeError(
                f"import list {list_id} has no {', '.join(missing)}; "
                f"set them on the list in Lidarr")
        return {k: item[k] for k in
                ("qualityProfileId", "metadataProfileId", "rootFolderPath")}
    raise BridgeError(f"import list {list_id} disappeared")


def catalogue_album_or_none(mbid: str) -> dict | None:
    """What Lidarr's metadata server holds for a MusicBrainz release-group id.

    Lidarr resolves an album's MusicBrainz id to its artist even for artists it
    has never imported, which is what makes requesting an unknown band possible
    at all. It is also the only honest way to ask beforehand whether a request
    can succeed: MusicBrainz lists bands this metadata server has never carried,
    and for the obscure ones the panel's search is written for, the two
    catalogues disagree often.

    Shared by the import and by /importable so they cannot drift into
    disagreeing about what "Lidarr has this" means.

    An empty answer is returned as None rather than raised, because for one of
    those two callers it is the answer rather than a failure. /importable exists
    to distinguish "Lidarr does not have this" from "Lidarr could not be asked",
    and a BridgeError is a member of FETCH_ERRORS: raised here, the one
    definitive no was caught by the clause meant for transport failures and
    answered as importable/unknown, so the ?mbid= branch could never say no at
    all. Only a genuinely failed call raises out of this now.
    """
    found = lidarr_get("/api/v1/album/lookup?" + urllib.parse.urlencode({"term": f"lidarr:{mbid}"}))
    if not isinstance(found, list) or not found:
        return None
    return found[0] or {}


def catalogue_album(mbid: str) -> dict:
    """catalogue_album_or_none for the callers that cannot proceed without one."""
    found = catalogue_album_or_none(mbid)
    # Read by the panel's requestFailureText, which turns it into "Not in
    # Lidarr" on the button itself — reword it there too, or it degrades to a
    # bare "Failed" with this sentence hidden in a tooltip.
    if found is None:
        raise BridgeError(f"no album in Lidarr's catalogue for {mbid}")
    return found


def album_id_for_mbid(mbid: str) -> int | None:
    """The Lidarr album for a MusicBrainz release-group id, if it knows one.

    Lidarr's foreignAlbumId is the release-group id, which is also what the
    Navidrome panel carries, so no title matching is needed here. Lidarr only
    holds albums of artists it has imported, so an unknown id means the artist
    is not monitored rather than that the album does not exist.
    """
    if not _is_mbid(mbid):
        raise BridgeError(f"{mbid!r} is not a MusicBrainz id")
    found = lidarr_get("/api/v1/album?" + urllib.parse.urlencode({"foreignAlbumId": mbid}))
    return int(found[0]["id"]) if found else None


def ensure_monitored(kind: str, item_id: int, tries: int = 6) -> bool:
    """Set monitored on an artist or album, and confirm it actually stuck.

    Lidarr answers 202 to a write it has merely accepted. Right after an artist
    is imported it is also refreshing that artist, and a refresh landing after
    the write clears the flag again — so the write has to be read back rather
    than trusted. Backing off between attempts lets the refresh finish.
    """
    path = f"/api/v1/{kind}/{item_id}"
    for attempt in range(tries):
        item = lidarr_get(path)
        if item.get("monitored"):
            return True
        item["monitored"] = True
        _put_json(f"{LIDARR_URL}{path}", item, {"X-Api-Key": LIDARR_API_KEY})
        time.sleep(1 + attempt)
    return bool(lidarr_get(path).get("monitored"))


def unmonitor_album(album_id: int) -> None:
    """Best-effort undo: put an album back to unmonitored after a grab could not be finished.

    Nothing here raises: the caller is already on a failure path, and the point is to leave the
    album requestable again (Lidarr's monitored flag makes /missing call it "requested", so a
    monitored-but-unsearched album would otherwise be skipped by every later grab).
    """
    try:
        album = lidarr_get(f"/api/v1/album/{album_id}")
        if album.get("monitored"):
            album["monitored"] = False
            _put_json(f"{LIDARR_URL}/api/v1/album/{album_id}", album, {"X-Api-Key": LIDARR_API_KEY})
    except FETCH_ERRORS as exc:
        log.warning("could not unmonitor album %s after a failed grab: %s", album_id, exc)


def _queue_album_ids() -> set[int]:
    """Lidarr album ids that currently have a download in the queue (any state)."""
    try:
        q = lidarr_get("/api/v1/queue?pageSize=1000&includeAlbum=true")
    except FETCH_ERRORS:
        return set()
    recs = q.get("records") if isinstance(q, dict) else None
    out: set[int] = set()
    for r in recs or []:
        if not isinstance(r, dict):
            continue
        aid = r.get("albumId") or (r.get("album") or {}).get("id")
        if aid is not None:
            try:
                out.add(int(aid))
            except (TypeError, ValueError):
                continue
    return out
