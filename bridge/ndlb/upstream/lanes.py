"""ndlb upstream/lanes.py — moved verbatim from bridge.py at S2 (plan 1 v2)."""

from __future__ import annotations

import json
import re
import threading
import time
import urllib.error
import urllib.parse
import urllib.request

from ndlb.config import BROWSERFETCH_TOKEN, BROWSERFETCH_URL, BridgeError, DISCOVER_ALGORITHM, DISCOVER_ENABLED, DISCOVER_LIMIT, DISCOVER_MIN_INTERVAL, DISCOVER_UA, MB_USER_AGENT, MIXLANE_TOKEN, MIXLANE_URL, OPENANY_API_KEY, OPENANY_BASE, PHONEFETCH_TOKEN, PHONEFETCH_URL, SEARXNG_URL, TRACKLANE_TOKEN, TRACKLANE_URL, USERSCRIPT_SOURCE, USERSCRIPT_TTL, _MIXCLOUD_TTL, _MIXENG_MIN_SEC, _MIXENG_TTL, log
from ndlb.parsers.charts import _KworbParser
from ndlb.parsers.misc import _MIXENG_STOP, _NTS_EP_RE, _REMIX_WORDS, _alias_accept, _dur_seconds, _is_mbid, _nts_row, _remix_plain, norm_title
from ndlb.parsers.tracklist import _tl1001_words
from ndlb.store import _db_hit, _db_label, _db_limited_key, _db_stale, _db_store


_DISCOVER_LOCK = threading.Lock()

_DISCOVER_LAST_CALL = [0.0]

_USERSCRIPT_CACHE: dict = {"body": "", "fetched": 0.0, "version": ""}


def userscript(public_url: str) -> str:
    """The panel userscript, mirrored from its repository.

    @updateURL and @downloadURL are rewritten to point back here. Tampermonkey
    re-checks whatever those lines say, so leaving them pointing at GitHub would
    mean the install updates from an address the browser may not reach — which
    is the whole reason for serving it at all.
    """
    age = time.monotonic() - _USERSCRIPT_CACHE["fetched"]
    if not _USERSCRIPT_CACHE["body"] or age > USERSCRIPT_TTL:
        req = urllib.request.Request(USERSCRIPT_SOURCE, headers={"User-Agent": MB_USER_AGENT})
        with urllib.request.urlopen(req, timeout=30) as resp:
            body = resp.read().decode("utf-8")
        found = re.search(r"@version\s+(\S+)", body)
        version = found.group(1) if found else "?"
        if version != _USERSCRIPT_CACHE["version"]:
            log.info("userscript mirrored: %s -> %s",
                     _USERSCRIPT_CACHE["version"] or "(none)", version)
        _USERSCRIPT_CACHE.update(body=body, fetched=time.monotonic(), version=version)

    return re.sub(
        r"^(//\s*@(?:update|download)URL\s+)\S+$",
        lambda m: m.group(1) + public_url,
        _USERSCRIPT_CACHE["body"],
        flags=re.MULTILINE,
    )


def _listenbrainz_similar(mbid: str) -> list[dict]:
    """One ListenBrainz Labs call (1 req/s, descriptive UA) -> [{mbid, name, score, comment}]."""
    if not DISCOVER_ENABLED:
        raise BridgeError("discover is disabled (DISCOVER_ENABLED=0)")
    with _DISCOVER_LOCK:
        now = time.monotonic()
        wait = max(0.0, _DISCOVER_LAST_CALL[0] + DISCOVER_MIN_INTERVAL - now)
        # reserve this slot (now + wait), so a second caller queues behind it instead of
        # racing; the sleep itself runs outside the lock.
        _DISCOVER_LAST_CALL[0] = now + wait
    if wait > 0:
        time.sleep(wait)
    query = urllib.parse.urlencode({"artist_mbids": mbid, "algorithm": DISCOVER_ALGORITHM})
    req = urllib.request.Request(
        f"https://labs.api.listenbrainz.org/similar-artists/json?{query}",
        headers={"User-Agent": DISCOVER_UA, "Accept": "application/json"})
    with urllib.request.urlopen(req, timeout=30) as resp:
        payload = json.loads(resp.read().decode() or "[]")
    rows: list[dict] = []
    if isinstance(payload, list):
        for item in payload:
            if not isinstance(item, dict):
                continue
            other = str(item.get("artist_mbid") or "").strip().lower()
            if not _is_mbid(other) or other == mbid:
                continue
            rows.append({"mbid": other, "name": item.get("name") or other,
                         "score": int(item.get("score") or 0),
                         "comment": item.get("comment") or ""})
    rows.sort(key=lambda r: r["score"], reverse=True)
    return rows[:DISCOVER_LIMIT]


def _kworb_tracks(url: str, limit: int) -> list[dict]:
    """Parse a kworb Spotify chart page into [{rank, artist, title, streams}]."""
    req = urllib.request.Request(url, headers={"User-Agent": DISCOVER_UA, "Accept": "text/html"})
    with urllib.request.urlopen(req, timeout=30) as resp:
        html_text = resp.read().decode("utf-8", "replace")
    parser = _KworbParser()
    parser.feed(html_text)
    out: list[dict] = []
    seen: set[str] = set()
    for cells in parser.rows:
        if len(cells) < 7:
            continue
        if not cells[0].strip().isdigit():
            continue
        title_cell = ""
        for c in cells[1:6]:
            if " - " in c and len(c) > 3:
                title_cell = c
                break
        if not title_cell or " - " not in title_cell:
            continue
        artist, title = title_cell.split(" - ", 1)
        artist, title = artist.strip(), title.strip()
        key = f"{norm_title(artist)}|{norm_title(title)}"
        if not title or key in seen:
            continue
        seen.add(key)
        streams = 0
        for c in cells[5:9]:
            digits = c.replace(",", "")
            if digits.isdigit():
                streams = max(streams, int(digits))
        out.append({"rank": int(cells[0].strip()), "artist": artist, "title": title,
                    "streams": streams})
        if len(out) >= limit:
            break
    return out


def _bf_fetch(url: str) -> str:
    """Fetch a Cloudflare-protected page through the host browserfetch lane (android trick)."""
    q = urllib.parse.urlencode({"url": url})
    headers = {"User-Agent": DISCOVER_UA}
    if BROWSERFETCH_TOKEN:
        headers["X-BF-Token"] = BROWSERFETCH_TOKEN
    req = urllib.request.Request(f"{BROWSERFETCH_URL}/fetch?{q}", headers=headers)
    try:
        with urllib.request.urlopen(req, timeout=100) as resp:
            payload = json.loads(resp.read().decode() or "{}")
    except urllib.error.HTTPError as exc:
        try:
            detail = str(json.loads(exc.read().decode() or "{}").get("error") or "")
        except Exception:  # noqa: BLE001
            detail = ""
        raise BridgeError(f"browserfetch HTTP {exc.code}: {detail or exc.reason}")
    except Exception as exc:  # noqa: BLE001
        raise BridgeError(f"browserfetch unreachable: {exc}")
    html = str(payload.get("html") or "")
    if not html:
        raise BridgeError(f"browserfetch: {payload.get('error') or 'empty page'}")
    return html


_HS_CHART_UA = ("Mozilla/5.0 (X11; Linux x86_64) AppleWebKit/537.36 (KHTML, like Gecko) "
                "Chrome/131.0.0.0 Safari/537.36")


def _plain_html(url: str) -> str:
    """Plain GET for sites that answer a normal browser UA without Cloudflare (hardstyle.com)."""
    req = urllib.request.Request(url, headers={"User-Agent": _HS_CHART_UA,
                                               "Accept": "text/html,application/xhtml+xml"})
    with urllib.request.urlopen(req, timeout=30) as resp:
        return resp.read().decode("utf-8", "replace")


# A bracketed YouTube variant note, or a remix word right after the requested song.
_MIXLANE_BRACKET = re.compile(r"[(\[].*?[)\]]")

_MIXLANE_VARIANT_WORD = re.compile(
    r"\b(remix|rmx|re-?mix|extended|edit|vip|bootleg|rework|dub|club|flip|"
    r"refix|mashup|mix(?:es)?|version|non-?stop|hour|loop|vocal|instrumental|radio|original|long)\b", re.I)

_MIXLANE_JUNK = re.compile(
    r"\b(how to|tutorial|lesson|reaction|review|making of|behind the scenes)\b", re.I)


def _mixlane_remixes(title: str, artist: str, limit: int,
                     aliases: set[str] | None = None,
                     source: str = "youtube") -> list[dict]:
    """mixlane source (YouTube or SoundCloud): yt-dlp search on the host mixlane service.

    mixlane's /search only returns long-form videos (its 600 s floor), so this is a
    best-effort source for extended/one-hour/loop variants of the exact song; every hit
    is checked against the same strict title/artist rules as iTunes and Deezer.
    source="soundcloud" runs ONE query and drops sub-minute rows: SoundCloud is where the
    bootlegs and unofficial edits live, and its 30 s preview snippets are not tracks.
    """
    if not MIXLANE_URL:
        return []      # the host mixlane service is not configured: nothing to search, no warning
    soundcloud = source == "soundcloud"
    queries = []
    if soundcloud:
        queries.append(f"{artist} {title} remix" if artist else f"{title} remix")
    elif artist:
        queries.append(f"{artist} {title} remix")
        queries.append(f"{artist} - {title} extended mix")
    else:
        queries.append(f"{title} remix")
    base = _remix_plain(title)
    want = norm_title(artist)
    out: list[dict] = []
    for q in queries:
        if len(out) >= limit:
            break
        try:
            payload = _mixlane_call("/search", {"q": q, "limit": 25, "minSec": 30,
                                               "source": source})
        except Exception as exc:  # noqa: BLE001 - a dead mixlane must not fail /remixes
            log.warning("mixlane remix search failed for %r: %s", q, exc)
            continue
        for it in payload.get("items") or []:
            if not isinstance(it, dict):
                continue
            raw = str(it.get("title") or "").strip()
            if not raw or _MIXLANE_JUNK.search(raw):
                continue
            if soundcloud and int(it.get("durationSec") or 0) < 60:
                continue                      # SoundCloud 30 s preview snippet, not a track
            # YouTube convention: "Artist - Song (Variant)" or just "Song (Variant)"
            if " - " in raw:
                cand_artist, cand_title = raw.split(" - ", 1)
            else:
                cand_artist, cand_title = str(it.get("channel") or ""), raw
            cand_artist, cand_title = cand_artist.strip(), cand_title.strip()
            p = _remix_plain(cand_title)
            if not p.startswith(base) or p == base:
                continue                      # title must be THE requested song + a variant
            tail = p[len(base):].strip()
            if not tail or tail[0] in ".:;,!?|/\\":
                continue                      # "the song. some tutorial remix" is not a variant
            groups = _MIXLANE_BRACKET.findall(tail)
            if not (_REMIX_WORDS.search(tail)
                    or any(_MIXLANE_VARIANT_WORD.search(g) for g in groups)):
                continue
            if artist and not _alias_accept(cand_artist, aliases or {want}, raw):
                continue                      # artist must match ANY alias
            out.append({"title": cand_title, "artist": cand_artist or artist,
                        "album": "", "cover": str(it.get("thumbnail") or ""),
                        "preview": "", "durationMs": int(it.get("durationSec") or 0) * 1000,
                        "deezerId": "", "url": str(it.get("url") or ""),
                        "source": "soundcloud" if soundcloud else "mixlane"})
            if len(out) >= limit:
                return out
    return out


_MIXCLOUD_CACHE: dict[tuple[str, int], tuple[float, dict]] = {}


def _mixcloud_mixes(q: str, limit: int, force: bool = False) -> dict:
    """Keyless Mixcloud search (type=cloudcast) -> mix cards. Fresh + play_count included."""
    ckey = (q.strip().lower(), limit)
    hit = _MIXCLOUD_CACHE.get(ckey)
    dbkey = _db_limited_key("mixcloud|" + norm_title(q), limit)
    label = _db_label(q=q, limit=limit, source="mixcloud")
    if hit and not force and time.time() - hit[0] < _MIXCLOUD_TTL:
        _db_hit("mixes", dbkey)
        return {**hit[1], "cached": True}
    if not force:
        stale = _db_stale("mixes", dbkey, label)
        if stale is not None:
            return stale
    params = urllib.parse.urlencode({"q": q, "type": "cloudcast", "limit": limit})
    req = urllib.request.Request(f"https://api.mixcloud.com/search/?{params}",
                                 headers={"User-Agent": DISCOVER_UA, "Accept": "application/json"})
    try:
        with urllib.request.urlopen(req, timeout=30) as resp:
            payload = json.loads(resp.read().decode() or "{}")
    except Exception as exc:  # noqa: BLE001
        raise BridgeError(f"Mixcloud API unreachable: {exc}")
    items = []
    for it in payload.get("data") or []:
        if not isinstance(it, dict):
            continue
        user = it.get("user") or {}
        pics = it.get("pictures") or {}
        key = str(it.get("key") or "")
        items.append({
            "id": key,
            "title": str(it.get("name") or ""),
            "channel": str(user.get("name") or ""),
            "durationSec": int(it.get("audio_length") or 0),
            "thumbnail": str(pics.get("large") or pics.get("medium") or pics.get("320wx320h") or ""),
            "url": str(it.get("url") or ""),
            "views": int(it.get("play_count") or 0),
            "created": str(it.get("created_time") or ""),
            "tags": [str(x.get("name") or "") for x in (it.get("tags") or [])][:5],
            "source": "mixcloud",
        })
    result = {"query": q, "count": len(items), "items": items, "source": "mixcloud"}
    if items:
        _MIXCLOUD_CACHE[ckey] = (time.time(), result)
        if len(_MIXCLOUD_CACHE) > 60:
            for k, _ in sorted(_MIXCLOUD_CACHE.items(), key=lambda kv: kv[1][0])[: len(_MIXCLOUD_CACHE) - 60]:
                _MIXCLOUD_CACHE.pop(k, None)
        _db_store("mixes", dbkey, label, result)
        _db_hit("mixes", dbkey)
    return result


def _mixlane_call(path: str, params: dict | None = None, method: str = "GET") -> dict:
    """One call into the host mixlane service (token lives here, never on the phone)."""
    if not MIXLANE_URL:
        raise BridgeError("mixlane service is not configured (MIXLANE_URL)")
    url = f"{MIXLANE_URL}{path}"
    if params:
        url += "?" + urllib.parse.urlencode(params)
    headers = {"User-Agent": DISCOVER_UA}
    if MIXLANE_TOKEN:
        headers["X-Mix-Token"] = MIXLANE_TOKEN
    req = urllib.request.Request(url, headers=headers, method=method)
    if method == "POST":
        req.data = b""
    try:
        with urllib.request.urlopen(req, timeout=75) as resp:
            payload = json.loads(resp.read().decode() or "{}")
    except urllib.error.HTTPError as exc:
        body = ""
        try:
            body = exc.read().decode()[:200]
        except Exception:  # noqa: BLE001
            pass
        raise BridgeError(f"mixlane {exc.code}: {body or exc.reason}")
    except Exception as exc:  # noqa: BLE001
        raise BridgeError(f"mixes lane unreachable: {exc}")
    if not isinstance(payload, dict):
        raise BridgeError("mixes lane: unexpected response")
    return payload


def mix_meta(video_id: str) -> dict:
    """GET /mix-meta?id= — one mix's real metadata (the search payload has no upload date)."""
    video_id = (video_id or "").strip()
    if not video_id:
        raise BridgeError("missing 'id'")
    return _mixlane_call("/meta", {"id": video_id})


def mix_fetch(video_id: str, artist: str = "", url: str = "", title: str = "") -> dict:
    """POST /mix-fetch — download one mix's audio into the Navidrome mixes folder.

    `artist` is the album artist for the tags (the artist page knows the DJ; without it mixlane
    falls back to the YouTube channel). `url` is the source page (or stream) mixlane hands to
    yt-dlp: the hearthis / NTS / house-mixes rows need it, their ids are not YouTube ids.
    `title` fixes the file name + song tag where yt-dlp has no real title (house-mixes reports
    the stream's file hash).
    """
    video_id = (video_id or "").strip()
    if not video_id:
        raise BridgeError("missing 'id'")
    params = {"id": video_id}
    if (artist or "").strip():
        params["artist"] = artist.strip()
    if (url or "").strip():
        params["url"] = url.strip()
    if (title or "").strip():
        params["title"] = title.strip()
    return _mixlane_call("/fetch", params, method="POST")


def mix_job(video_id: str) -> dict:
    """GET /mix-job?id= — state of a mix download."""
    video_id = (video_id or "").strip()
    if not video_id:
        raise BridgeError("missing 'id'")
    return _mixlane_call("/job", {"id": video_id})


def _youtube_description(video_id: str) -> str | None:
    """The video's own description text from the watch page (shortDescription), no API key."""
    video_id = (video_id or "").strip()
    if not re.fullmatch(r"[A-Za-z0-9_-]{6,20}", video_id):
        return None
    url = f"https://www.youtube.com/watch?v={video_id}&hl=en"
    req = urllib.request.Request(url, headers={
        "User-Agent": _HS_CHART_UA,
        "Accept": "text/html,application/xhtml+xml",
        "Accept-Language": "en-US,en;q=0.9",
    })
    with urllib.request.urlopen(req, timeout=25) as resp:
        html_text = resp.read().decode("utf-8", "replace")
    m = re.search(r'"shortDescription":"((?:[^"\\]|\\.)*)"', html_text)
    if not m:
        return None
    try:
        return json.loads('"' + m.group(1) + '"')
    except Exception:  # noqa: BLE001
        return m.group(1)


def _tl1001_find_url(artist: str, title: str) -> str | None:
    """Resolve the 1001Tracklists tracklist URL for a set through SearXNG.

    The slug of a tracklist URL carries the artist, the event and the date, so the pick is the
    result whose slug shares the most words with `artist title` AND contains an artist word.
    Returns None when no candidate clears the bar (a miss is cheaper than a wrong tracklist).
    """
    if not SEARXNG_URL:
        return None
    q_words = _tl1001_words(artist + " " + title)
    art_words = _tl1001_words(artist)
    if len(q_words) < 2 or not art_words:
        return None
    q = "site:1001tracklists.com " + (artist + " " + title).strip()
    url = SEARXNG_URL + "/search?" + urllib.parse.urlencode({"q": q, "format": "json"})
    req = urllib.request.Request(url, headers={"User-Agent": _HS_CHART_UA, "Accept": "application/json"})
    with urllib.request.urlopen(req, timeout=20) as resp:
        data = json.loads(resp.read().decode("utf-8", "replace"))
    best, best_score = None, 0.0
    for r in (data.get("results") or [])[:25]:
        u = str(r.get("url") or "")
        if "1001tracklists.com/tracklist/" not in u:
            continue
        slug = u.split("/tracklist/", 1)[1].split("?")[0].lower()
        slug_words = set(re.findall(r"[a-z0-9]+", slug))
        if not any(w in slug_words for w in art_words):
            continue
        hit = sum(1 for w in q_words if w in slug_words)
        score = hit / float(len(q_words))
        if hit >= 2 and score > best_score:
            best, best_score = u.split("#")[0].split("?")[0], score
    return best if best_score >= 0.5 else None


def _openany_tracklist(url: str) -> dict:
    """One 1001Tracklists tracklist from the OpenAny gateway (Bearer key). 1 API.SH credit."""
    api = OPENANY_BASE + "/1001tracklists/v1/tracklist?" + urllib.parse.urlencode(
        {"url": url, "raw": "0"})
    req = urllib.request.Request(api, headers={
        "Authorization": "Bearer " + OPENANY_API_KEY, "Accept": "application/json"})
    with urllib.request.urlopen(req, timeout=45) as resp:
        return json.loads(resp.read().decode("utf-8", "replace"))


def _phonefetch_html(url: str, timeout: int = 180) -> str:
    """Fetch a Cloudflare-walled page through the phonefetch service (real Android Chrome)."""
    q = urllib.parse.urlencode({"url": url})
    req = urllib.request.Request(PHONEFETCH_URL + "/fetch?" + q,
                                 headers={"X-PF-Token": PHONEFETCH_TOKEN})
    try:
        with urllib.request.urlopen(req, timeout=timeout) as resp:
            payload = json.loads(resp.read().decode("utf-8", "replace"))
    except urllib.error.HTTPError as exc:
        raise BridgeError(f"phonefetch HTTP {exc.code}") from exc
    except Exception as exc:  # noqa: BLE001
        raise BridgeError(f"phonefetch unreachable: {exc}") from exc
    if not isinstance(payload, dict) or not payload.get("ok"):
        raise BridgeError("phonefetch: " + str((payload or {}).get("error") or "empty page"))
    return str(payload.get("html") or "")


_MIX_LANDED: dict = {"at": 0.0, "ids": None}

_MIX_LANDED_TTL = 30


def _mixlane_landed() -> set[str] | None:
    """Mix ids already on the pool/inbox (mixlane GET /landed; 30 s here, 120 s there).

    The mix rows come from the musicdb kv cache, where `inLibrary` is a snapshot taken when the
    search job ran: a set downloaded five minutes ago stayed "Download" for the whole cache life.
    This is the fresh answer. None = the lane did not answer (keep whatever the row carried)."""
    now = time.time()
    if _MIX_LANDED["ids"] is not None and now - float(_MIX_LANDED["at"]) < _MIX_LANDED_TTL:
        return _MIX_LANDED["ids"]
    try:
        payload = _mixlane_call("/landed")
    except Exception as exc:  # noqa: BLE001 - an ownership check must never fail /mixes
        log.warning("mixlane /landed failed: %s", exc)
        return _MIX_LANDED["ids"]
    ids = payload.get("ids") if isinstance(payload, dict) else None
    if not isinstance(ids, list):
        return _MIX_LANDED["ids"]
    out = {str(i) for i in ids if i}
    _MIX_LANDED["at"] = now
    _MIX_LANDED["ids"] = out
    return out


# --- keyless mix engines: hearthis.at, NTS, house-mixes.com (probed 2026-12-20) ----------------
#
# All three answer a plain desktop browser UA with no key, no cookie and no render. The old
# "blocked cheap paths" note was wrong about each: hearthis' key wall is only on
# api-v2.hearthis.at (the site's own POST /api/v2/search/tracks/ is anonymous), NTS search only
# returns rows with version=2, and house-mixes has its own JSON API host. Rows are mix length
# only (>= MIXENGINE_MIN_SEC), like the mixlane lanes.
_MIXENG_UA = ("Mozilla/5.0 (X11; Linux x86_64) AppleWebKit/537.36 (KHTML, like Gecko) "
              "Chrome/131.0.0.0 Safari/537.36")

_MIXENG_CACHE: dict = {}

_MIXENG_LOCK = threading.Lock()


def _mixeng_cached(engine: str, q: str, limit: int, force: bool, build) -> dict:
    """One 6 h in-process cache for the keyless engines (per engine + query + limit)."""
    key = (engine, (q or "").strip().lower(), int(limit))
    now = time.time()
    with _MIXENG_LOCK:
        hit = _MIXENG_CACHE.get(key)
        if hit and not force and now - float(hit[0]) < _MIXENG_TTL:
            return {**hit[1], "cached": True}
    payload = build()
    with _MIXENG_LOCK:
        if payload.get("items"):
            _MIXENG_CACHE[key] = (now, payload)
            if len(_MIXENG_CACHE) > 120:
                for k, _ in sorted(_MIXENG_CACHE.items(),
                                   key=lambda kv: kv[1][0])[: len(_MIXENG_CACHE) - 120]:
                    _MIXENG_CACHE.pop(k, None)
    return payload


def _mixeng_relevant(q: str, *texts) -> bool:
    """True when the query asks nothing specific (no real tokens) or one token shows up in the
    row's title/channel/tags. hearthis' own search is fuzzy: an unmatched query falls back to
    unrelated mixes, which would otherwise read as a real answer."""
    toks = [t for t in re.findall(r"[a-z0-9]+", (q or "").lower())
            if len(t) >= 3 and t not in _MIXENG_STOP]
    if not toks:
        return True
    blob = " ".join(str(x or "") for x in texts).lower()
    return any(t in blob for t in toks)


def _mixeng_json(url: str, data: bytes | None = None, headers: dict | None = None,
                 timeout: int = 25):
    hdrs = {"User-Agent": _MIXENG_UA, "Accept": "application/json"}
    hdrs.update(headers or {})
    req = urllib.request.Request(url, data=data, headers=hdrs)
    with urllib.request.urlopen(req, timeout=timeout) as resp:
        return json.loads(resp.read().decode("utf-8", "replace") or "{}")


def _hearthis_mixes(q: str, limit: int = 12, force: bool = False) -> dict:
    """hearthis.at: the site's own v2 search JSON (POST form `searchtext`, desktop UA).

    The /search/?q= HTML is a client-side skeleton and api-v2.hearthis.at is key-limited, but the
    site's own endpoint answers 10 rows per call anonymously (page/step are ignored, done:false).
    The track page URL is what mixlane fetches (yt-dlp's HearThisAt extractor -> mp3 listen
    stream); the id is the numeric track id.
    """
    def build() -> dict:
        qq = (q or "").strip()
        data = urllib.parse.urlencode({"searchtext": qq}).encode()
        try:
            payload = _mixeng_json(
                "https://hearthis.at/api/v2/search/tracks/", data=data,
                headers={"X-Requested-With": "XMLHttpRequest",
                         "Content-Type": "application/x-www-form-urlencoded",
                         "Referer": "https://hearthis.at/search/?q=" + urllib.parse.quote(qq)})
        except Exception as exc:  # noqa: BLE001
            raise BridgeError(f"hearthis.at search failed: {exc}")
        items: list[dict] = []
        dropped = 0
        for row in payload.get("rows") or []:
            m = (row or {}).get("model") if isinstance(row, dict) else None
            if not isinstance(m, dict) or not m.get("id") or not m.get("title"):
                continue
            try:
                dur = int(m.get("duration") or 0)
            except (TypeError, ValueError):
                dur = 0
            if dur and dur < _MIXENG_MIN_SEC:
                continue
            art = m.get("artist") if isinstance(m.get("artist"), dict) else {}
            path = str(m.get("url") or "")
            if not path:
                continue
            title = str(m.get("title") or "").strip()
            chan = str(art.get("name") or "").strip()
            genre = str(m.get("genre") or "")
            if not _mixeng_relevant(q, title, chan, genre):
                dropped += 1
                continue
            try:
                pub = int(m.get("published") or 0)
                pub_s = time.strftime("%Y-%m-%d", time.gmtime(pub)) if pub > 0 else ""
            except (TypeError, ValueError, OSError):
                pub_s = ""
            items.append({
                "id": str(m.get("id")),
                "title": title,
                "channel": chan,
                "durationSec": dur,
                "thumbnail": str(m.get("cover_large") or m.get("cover") or ""),
                "url": ("https://hearthis.at" + path) if path.startswith("/") else path,
                "uploadDate": pub_s,
                "tags": [genre] if genre else [],
                "source": "hearthis",
            })
        return {"query": q, "source": "hearthis", "count": len(items[:limit]),
                "items": items[:limit], "dropped": dropped}
    return _mixeng_cached("hearthis", q, limit, force, build)


def _nts_mixes(q: str, limit: int = 12, force: bool = False) -> dict:
    """NTS: the public Radio API, keyless with version=2 (version=1 and typed calls answer []).

    Search returns shows/episodes/tracks mixed; only episodes are mixes. A pasted nts.live
    episode link is resolved through /api/v2/shows/<show>/episodes/<alias> instead of search.
    """
    def build() -> dict:
        qq = (q or "").strip()
        m = _NTS_EP_RE.search(qq)
        if m:
            show, alias = m.group(1), m.group(2)
            try:
                ep = _mixeng_json("https://www.nts.live/api/v2/shows/%s/episodes/%s" % (show, alias))
            except Exception as exc:  # noqa: BLE001
                raise BridgeError(f"NTS episode lookup failed: {exc}")
            ep = dict(ep or {})
            ep.setdefault("article", {"path": "/shows/%s/episodes/%s" % (show, alias)})
            ep.setdefault("local_date", ep.get("broadcast") or "")
            row = _nts_row(ep)
            items = [row] if row else []
            return {"query": q, "source": "nts", "count": len(items), "items": items[:limit]}
        url = "https://www.nts.live/api/v2/search?" + urllib.parse.urlencode(
            {"q": qq, "version": "2"})
        try:
            payload = _mixeng_json(url)
        except Exception as exc:  # noqa: BLE001
            raise BridgeError(f"NTS search failed: {exc}")
        items: list[dict] = []
        for r in payload.get("results") or []:
            if not isinstance(r, dict) or str(r.get("article_type") or "") != "episode":
                continue
            row = _nts_row(r)
            if row:
                items.append(row)
        return {"query": q, "source": "nts", "count": len(items[:limit]),
                "items": items[:limit]}
    return _mixeng_cached("nts", q, limit, force, build)


def _house_mixes(q: str, limit: int = 12, force: bool = False) -> dict:
    """house-mixes.com: the site's JSON API (api.house-mixes.com/api/search), plain desktop UA.

    The mix page is www.house-mixes.com/<artist>/<identifier> (the page URL is for the link);
    the mp3 is api.house-mixes.com/api/stream/<id> -> 302 signed files URL (a bare curl gets
    403, yt-dlp's generic extractor follows it), so that is the row's downloadUrl.
    """
    def build() -> dict:
        qq = (q or "").strip()
        url = "https://api.house-mixes.com/api/search?" + urllib.parse.urlencode(
            {"q": qq, "limit": max(int(limit), 1)})
        try:
            payload = _mixeng_json(url)
        except Exception as exc:  # noqa: BLE001
            raise BridgeError(f"house-mixes search failed: {exc}")
        items: list[dict] = []
        for m in payload.get("mixes") or []:
            if not isinstance(m, dict) or not m.get("id") or not m.get("name"):
                continue
            dur = _dur_seconds(str(m.get("length") or "")) or 0
            if dur and dur < _MIXENG_MIN_SEC:
                continue
            ch = str(m.get("artistUsername") or "").strip()
            ident = str(m.get("identifier") or "").strip()
            page = ("https://www.house-mixes.com/%s/%s" % (urllib.parse.quote(ch), ident)
                    if ch and ident else "")
            items.append({
                "id": str(m.get("id")),
                "title": str(m.get("name") or "").strip(),
                "channel": ch,
                "durationSec": dur,
                "thumbnail": str(m.get("imageUrl") or ""),
                "url": page,
                "downloadUrl": "https://api.house-mixes.com/api/stream/%s" % m.get("id"),
                "uploadDate": str(m.get("dateAdded") or "")[:10],
                "views": int(m.get("totalPlays") or 0),
                "tags": [str(t) for t in (m.get("tags") or [])][:5],
                "source": "house-mixes",
            })
        return {"query": q, "source": "house-mixes", "count": len(items[:limit]),
                "items": items[:limit]}
    return _mixeng_cached("house-mixes", q, limit, force, build)


# ONLY the fields the form renders. Nothing else: `candidates`/`responses`/`format` were in the
# first allowlist and dropped - a candidates list is exactly where a peer username would live if
# tracklane ever returned one (the audit: "prove the values, or narrow the list").
TRACK_JOB_FIELDS = frozenset({"id", "artist", "title", "status", "error", "already", "path",
                              "songId"})


def tracklane_call(method: str, path: str, body: object = None, timeout: float = 15.0) -> tuple[int, object]:
    """Call tracklane; returns (status, payload) and never raises for HTTP errors."""
    data = json.dumps(body).encode() if body is not None else None
    headers = {"X-Track-Token": TRACKLANE_TOKEN, "Content-Type": "application/json"}
    req = urllib.request.Request(f"{TRACKLANE_URL}{path}", data=data, method=method, headers=headers)
    try:
        with urllib.request.urlopen(req, timeout=timeout) as resp:
            raw = resp.read()
            return resp.status, (json.loads(raw) if raw else {})
    except urllib.error.HTTPError as exc:
        raw = exc.read()
        try:
            payload = json.loads(raw) if raw else {"error": f"tracklane HTTP {exc.code}"}
        except ValueError:
            payload = {"error": f"tracklane HTTP {exc.code}: {raw[:200].decode('utf-8', 'replace')}"}
        return exc.code, payload
    except Exception as exc:  # noqa: BLE001
        log.warning("tracklane call failed: %s: %s", type(exc).__name__, exc)
        return 502, {"error": "tracklane unreachable"}
