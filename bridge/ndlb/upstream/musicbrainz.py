"""ndlb upstream/musicbrainz.py — moved verbatim from bridge.py at S2 (plan 1 v2)."""

from __future__ import annotations

import json
import os
import re
import threading
import time
import urllib.error
import urllib.parse
import urllib.request

from ndlb.cache import _load, _save
from ndlb.config import ARTIST_ALIAS_TTL, BridgeError, MB_API, MB_MIN_INTERVAL, MB_USER_AGENT, STATE_DIR, log
from ndlb.parsers.misc import _alias_accept, _is_mbid, _remix_plain, norm_title
from ndlb.store import _db_label, _db_load, _db_store


MB_UA = "navidrome-lidarr-bridge/1.0 (+homelab)"

_ARTIST_LOCK = threading.Lock()

_ARTIST_LAST_MB_CALL = [0.0]

_MB_LAST = [0.0]


def musicbrainz_albums(mbid: str) -> set[str]:
    """Normalised studio album titles MusicBrainz lists for an artist.

    Called only to break a tie between artists sharing a name, so the one
    request per second MusicBrainz asks for costs nothing in the common case.
    """
    wait = MB_MIN_INTERVAL - (time.monotonic() - _MB_LAST[0])
    if wait > 0:
        time.sleep(wait)
    _MB_LAST[0] = time.monotonic()
    url = ("https://musicbrainz.org/ws/2/release-group?"
           + urllib.parse.urlencode({"artist": mbid, "type": "album",
                                     "limit": "100", "fmt": "json"}))
    req = urllib.request.Request(url, headers={"User-Agent": MB_USER_AGENT})
    with urllib.request.urlopen(req, timeout=30) as resp:
        data = json.load(resp)
    return {norm_title(g["title"]) for g in data.get("release-groups", [])
            if g.get("primary-type") == "Album" and g.get("title")}


def _mb_get(path: str, params: dict) -> dict:
    """MusicBrainz ws/2 GET, 1 req/s paced (the pacing sleep runs outside the lock)."""
    with _ARTIST_LOCK:
        now = time.monotonic()
        wait = max(0.0, _ARTIST_LAST_MB_CALL[0] + MB_MIN_INTERVAL - now)
        _ARTIST_LAST_MB_CALL[0] = now + wait
    if wait > 0:
        time.sleep(wait)
    query = urllib.parse.urlencode({**params, "fmt": "json"})
    req = urllib.request.Request(f"{MB_API}/{path}?{query}",
                                 headers={"User-Agent": MB_UA, "Accept": "application/json"})
    last_error: Exception | None = None
    for attempt in range(3):
        try:
            with urllib.request.urlopen(req, timeout=25) as resp:
                payload = json.loads(resp.read().decode() or "{}")
            break
        except urllib.error.HTTPError as exc:
            last_error = exc
            if exc.code in (429, 502, 503, 504) and attempt < 2:
                # MusicBrainz throttles with short 503 bursts; two paced retries usually clear it
                time.sleep(1.5 * (attempt + 1))
                continue
            raise
        except (urllib.error.URLError, TimeoutError, OSError) as exc:
            last_error = exc
            if attempt < 2:
                time.sleep(1.5 * (attempt + 1))
                continue
            raise
    else:
        raise last_error or BridgeError(f"MusicBrainz {path}: request failed")
    if not isinstance(payload, dict):
        raise BridgeError(f"MusicBrainz {path}: unexpected response")
    return payload


def _mb_browse_release_groups(mbid: str, kind: str, pages: int, skips: set[str]) -> list[dict]:
    """Paginated release-group browse for one primary type; skipped secondary types dropped."""
    out: list[dict] = []
    offset = 0
    for _page in range(pages):
        rgs = _mb_get("release-group", {"artist": mbid, "type": kind, "limit": "100",
                                        "offset": str(offset)})
        batch = [rg for rg in (rgs.get("release-groups") or []) if isinstance(rg, dict)]
        out.extend(batch)
        offset += 100
        if len(batch) < 100 or offset >= int(rgs.get("release-group-count") or 0):
            break
    return [rg for rg in out
            if not any(str(s).lower() in skips for s in (rg.get("secondary-types") or []))]


def _mb_name_candidates(name: str) -> list[dict]:
    """MusicBrainz artist search by name; exact normalised-name matches only. The same
    call artist_search() makes, with its result rows kept in the same shape.

    Cached in the bridge DB (30 d): a Discover seed that is a track credit resolves by name, and
    a failed MusicBrainz name search (503 + retry pacing) cost ~7 s on every seed page load.
    """
    key = ("v2:" + norm_title(name)) if norm_title(name) else ""
    if key:
        hit = _db_load("mb_name", key)
        if hit is not None and isinstance(hit[0], dict) and isinstance(hit[0].get("rows"), list):
            return list(hit[0]["rows"])
    escaped = name.replace('"', " ")
    want_case = name.strip()
    want = norm_title(name)
    out: list[dict] = []
    seen: set[str] = set()
    # `artist:"FISHER"` ranks the famous Fishers (India Fisher, Eddie Fisher ...) above the exact
    # all-caps artist, so the exact name never reaches the top 5 (that is how a library credit
    # "FISHER" ended up "no MusicBrainz match"). Scan a deeper page of the quoted query and, when
    # still no case-exact hit, the plain word query too (same results, different ranking).
    for query in (f'artist:"{escaped}"', escaped):
        payload = _mb_get("artist", {"query": query, "limit": "25"})
        for a in payload.get("artists") or []:
            if not isinstance(a, dict) or not _is_mbid(a.get("id")):
                continue
            nm = str(a.get("name") or "")
            mbid = str(a["id"]).strip().lower()
            if norm_title(nm) != want or mbid in seen:
                continue
            seen.add(mbid)
            out.append({
                "mbid": mbid, "name": nm,
                "disambiguation": str(a.get("disambiguation") or ""),
                "type": str(a.get("type") or ""), "country": str(a.get("country") or ""),
                "score": int(a.get("score") or 0), "albumsInCommon": 0,
            })
        if out and any(str(r.get("name") or "").strip() == want_case for r in out):
            break
    # the exact spelling counts: "FISHER" before "Fisher" (stable sort keeps the MB order inside)
    out.sort(key=lambda r: (str(r.get("name") or "").strip() == want_case, int(r.get("score") or 0)),
             reverse=True)
    if key and out:
        _db_store("mb_name", key, _db_label(name=name), {"rows": out})
    return out


def _mb_artist_by_mbid(mbid: str) -> dict:
    """Canonical MusicBrainz artist row for an mbid (name only); {} when the lookup fails."""
    if not _is_mbid(mbid):
        return {}
    payload = _mb_get(f"artist/{mbid}", {})
    if isinstance(payload, dict) and payload.get("name"):
        return {"name": str(payload.get("name") or ""),
                "disambiguation": str(payload.get("disambiguation") or "")}
    return {}


def _fetch_release_group(rg_mbid: str) -> dict:
    """MusicBrainz release-group + best release recordings -> cache entry {at, data, partial}."""
    rg = _mb_get(f"release-group/{rg_mbid}", {"inc": "artists+tags+releases"})
    title = str(rg.get("title") or "")
    if not title:
        raise BridgeError(f"MusicBrainz has no release group {rg_mbid}")
    credits = rg.get("artist-credit") or []
    artist_mbid, artist_name = "", ""
    if credits and isinstance(credits[0], dict) and isinstance(credits[0].get("artist"), dict):
        artist_mbid = str(credits[0]["artist"].get("id") or "").lower()
        artist_name = str(credits[0]["artist"].get("name") or "")
    releases = []
    for rel in rg.get("releases") or []:
        if isinstance(rel, dict) and rel.get("id"):
            releases.append(rel)
    official = [r for r in releases if str(r.get("status") or "").lower() == "official"]
    pool = list(official or releases)
    # The release-group inc=releases payload carries no media formats, so a format preference is
    # impossible: try the candidates (official first, then earliest date) and take the first one
    # whose track numbers are all plain digits (digital/CD editions) - vinyl gives "A1".
    pool.sort(key=lambda r: str(r.get("date") or "9999"))
    tracks: list[dict] = []
    label = ""
    length_ms = 0
    release_id = ""
    release_title = ""
    release_date = ""
    partial = bool(not pool)

    def _parse_release(rel: dict) -> tuple[list[dict], str, int]:
        out: list[dict] = []
        lab = ""
        total = 0
        for info in rel.get("label-info") or []:
            if isinstance(info, dict) and isinstance(info.get("label"), dict) and info["label"].get("name"):
                lab = str(info["label"]["name"])
                break
        media = rel.get("media") or []
        for disc_no, medium in enumerate(media, 1):
            if not isinstance(medium, dict):
                continue
            for tr in medium.get("tracks") or []:
                if not isinstance(tr, dict):
                    continue
                name_t = str(tr.get("title") or "").strip()
                if not name_t:
                    continue
                ms = int(tr.get("length") or 0) or 0
                total += ms
                number = str(tr.get("number") or tr.get("position") or "").strip()
                pos = f"{disc_no}-{number}" if len(media) > 1 and number else number
                out.append({"position": pos, "title": name_t, "lengthMs": ms})
        return out, lab, total

    best_numeric_len = 0
    for cand in pool[:4]:
        cand_id = str(cand.get("id") or "")
        try:
            rel = _mb_get(f"release/{cand_id}", {"inc": "recordings+labels"})
        except Exception as exc:  # noqa: BLE001 - the release may be missing at MusicBrainz
            log.warning("release recordings lookup failed for %s (%s): %s", rg_mbid, cand_id, exc)
            continue
        cand_tracks, cand_label, cand_len = _parse_release(rel)
        numeric = bool(cand_tracks) and all(str(t.get("position") or "").isdigit() for t in cand_tracks)
        if numeric and len(cand_tracks) > best_numeric_len:
            # among plain-numbered (digital/CD) editions prefer the richest one (deluxe > standard)
            best_numeric_len = len(cand_tracks)
            tracks, label, length_ms = cand_tracks, cand_label, cand_len
            release_id = cand_id
            release_title = str(rel.get("title") or cand.get("title") or "")
            release_date = str(rel.get("date") or cand.get("date") or "")
        elif not release_id:
            tracks, label, length_ms = cand_tracks, cand_label, cand_len
            release_id = cand_id
            release_title = str(rel.get("title") or cand.get("title") or "")
            release_date = str(rel.get("date") or cand.get("date") or "")
    partial = not release_id or not tracks
    tags = []
    for tag in sorted(rg.get("tags") or [], key=lambda x: int(x.get("count") or 0), reverse=True):
        if isinstance(tag, dict) and tag.get("name"):
            tags.append(str(tag["name"]))
        if len(tags) >= 6:
            break
    date = str(rg.get("first-release-date") or "")
    data = {
        "mbid": rg_mbid,
        "title": title,
        "year": date[:4] if date[:4].isdigit() else "",
        "date": date,
        "type": str(rg.get("primary-type") or "Album"),
        "secondaryTypes": [str(s) for s in (rg.get("secondary-types") or [])],
        "tags": tags,
        "label": label,
        "cover": f"https://coverartarchive.org/release-group/{rg_mbid}/front-500",
        "releaseId": release_id,
        "releaseTitle": release_title,
        "releaseDate": release_date,
        "trackCount": len(tracks),
        "lengthMs": length_ms,
        "tracks": tracks,
        "artistName": artist_name,
        "artistMbid": artist_mbid,
    }
    return {"at": time.time(), "data": data, "partial": partial}


# --- /remixes v2: MusicBrainz recording search + artist aliases ---------------------------
ARTIST_ALIAS_PATH = os.path.join(STATE_DIR, "artist_alias_cache.json")

_ARTIST_ALIAS_LOCK = threading.Lock()

_ARTIST_ALIAS_CACHE: dict[str, dict] = {}

_ARTIST_ALIAS_LOADED = [False]

_MB_REMIX_VARIANT = re.compile(
    r"\b(remix|rmx|re-?mix|extended|edit|vip|bootleg|rework|dub|club|flip|refix|mashup|version)\b", re.I)


def _artist_alias_load() -> None:
    """Lazy-load the on-disk alias cache (caller holds the lock)."""
    if _ARTIST_ALIAS_LOADED[0]:
        return
    _ARTIST_ALIAS_LOADED[0] = True
    raw = _load(ARTIST_ALIAS_PATH, {})
    if isinstance(raw, dict):
        for key, entry in raw.items():
            if isinstance(entry, dict) and isinstance(entry.get("aliases"), list):
                _ARTIST_ALIAS_CACHE[str(key)] = entry


def _artist_alias_save() -> None:
    try:
        with _ARTIST_ALIAS_LOCK:
            _save(ARTIST_ALIAS_PATH, dict(_ARTIST_ALIAS_CACHE))
    except OSError as exc:
        log.warning("could not persist the artist alias cache: %s", exc)


def _artist_aliases(name: str) -> set[str]:
    """Normalised names MusicBrainz knows for this artist (name + aliases + sort-name).

    Costs one artist search + one alias lookup on a cold name, nothing on a warm one; stored
    on disk for 7 d. A failed lookup falls back to the exact name, so /remixes never fails
    because MusicBrainz is having a 503 spell.
    """
    name = (name or "").strip()
    if not name:
        return set()
    key = name.lower()
    now = time.time()
    with _ARTIST_ALIAS_LOCK:
        _artist_alias_load()
        hit = _ARTIST_ALIAS_CACHE.get(key)
    if isinstance(hit, dict) and now - float(hit.get("at") or 0) < ARTIST_ALIAS_TTL:
        return {str(a) for a in (hit.get("aliases") or [])}
    aliases = {norm_title(name)}
    try:
        escaped = name.replace('"', " ")
        payload = _mb_get("artist", {"query": f'artist:"{escaped}"', "limit": "5"})
        exact = [a for a in (payload.get("artists") or [])
                 if isinstance(a, dict) and a.get("id")
                 and norm_title(str(a.get("name") or "")) == norm_title(name)]
        if exact:
            detail = _mb_get(f"artist/{exact[0]['id']}", {"inc": "aliases"})
            aliases.add(norm_title(str(detail.get("name") or "")))
            aliases.add(norm_title(str(detail.get("sort-name") or "")))
            for a in detail.get("aliases") or []:
                if isinstance(a, dict) and a.get("name"):
                    aliases.add(norm_title(str(a["name"])))
    except Exception as exc:  # noqa: BLE001 - aliases are an improvement, never a requirement
        log.warning("artist alias lookup failed for %r: %s", name, exc)
    aliases.discard("")
    if aliases != {norm_title(name)}:
        with _ARTIST_ALIAS_LOCK:
            _ARTIST_ALIAS_CACHE[key] = {"at": now, "aliases": sorted(aliases)}
        _artist_alias_save()
    return aliases


def _mb_recording_remixes(title: str, artist: str, limit: int, aliases: set[str]) -> list[dict]:
    """Keyless MusicBrainz recording search: the deep remix/variant catalogue."""
    q = f'recording:"{title.replace(chr(34), " ")}" AND artist:"{artist.replace(chr(34), " ")}"'
    payload = _mb_get("recording", {"query": q, "limit": "100"})
    base = norm_title(title)
    out: list[dict] = []
    for rec in payload.get("recordings") or []:
        if not isinstance(rec, dict):
            continue
        rec_title = str(rec.get("title") or "").strip()
        plain = _remix_plain(rec_title)
        if not rec_title or plain == _remix_plain(title) or not _MB_REMIX_VARIANT.search(rec_title):
            continue
        if base not in plain and not (len(base) > 8 and base[: max(8, len(base) // 2)] in plain):
            continue
        credits = ""
        for c in rec.get("artist-credit") or []:
            if isinstance(c, dict):
                credits = str(c.get("name") or (c.get("artist") or {}).get("name") or "").strip()
                break
        if artist and not _alias_accept(credits, aliases, rec_title):
            continue
        date = str(rec.get("first-release-date") or "")
        row = {"title": rec_title, "artist": credits or artist, "album": "",
               "durationMs": int(rec.get("length") or 0), "deezerId": "", "preview": "",
               "cover": "", "owned": False, "source": "musicbrainz"}
        if date[:4].isdigit():
            row["year"] = date[:4]
        out.append(row)
    return out
