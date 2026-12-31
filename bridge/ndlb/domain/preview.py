"""ndlb domain/preview.py — moved verbatim from bridge.py at S3 (plan 1 v2)."""

from __future__ import annotations

import hashlib
import json
import os
import re
import secrets
import threading
import time
import urllib.error
import urllib.parse
import urllib.request

from ndlb.config import BridgeError, DISCOVER_UA, NAVIDROME_PASS, NAVIDROME_PREVIEW_PASS, NAVIDROME_PREVIEW_USER, NAVIDROME_URL, NAVIDROME_USER, PREVIEW_CACHE_TTL, _REMIX_PREVIEW_TTL, log
from ndlb.parsers.misc import _remix_plain, norm_title
from ndlb.upstream.deezer import _deezer_chart_track, _deezer_get, _deezer_paced, _deezer_track_search
from ndlb.upstream.itunes import _itunes_paced_get


def _latest_song_previews(songs: list[dict], max_calls: int = 12) -> None:
    """Fill preview/deezerId/cover on feed-song rows (bounded Deezer lookups)."""
    done = 0
    for song in songs:
        if done >= max_calls:
            break
        if not isinstance(song, dict) or song.get("preview") or song.get("deezerId"):
            continue
        artist = str(song.get("artist") or "").strip()
        title = str(song.get("title") or "").strip()
        # feed titles often read "Artist - Title": strip the artist part for the lookup
        if artist and title.lower().startswith(artist.lower()):
            title = re.sub(r"^" + re.escape(artist) + r"\s*[-–—]\s*", "", title, flags=re.I)
        if not artist or not title:
            continue
        done += 1
        try:
            hit = _deezer_track_search(artist, title)
        except Exception as exc:  # noqa: BLE001 - a preview miss must not break /latest
            log.warning("latest: deezer search for %r - %r failed: %s", artist, title, exc)
            continue
        if hit:
            song.update({k: v for k, v in hit.items() if v})


_PREVIEW_LOCK = threading.Lock()

_PREVIEW_CALLS: list[float] = []


def library_preview_url(song_id: str, base_url: str | None = None) -> dict:
    """GET /libpreview?id= — Navidrome stream URL (mp3, 64 kbps) for a 30 s own-library preview.
    base_url is NAVIDROME_PUBLIC_URL when set (NAVIDROME_URL is 127.0.0.1 inside the bridge
    container, which a remote player cannot reach); never the request's Host header."""
    song_id = (song_id or "").strip()
    if not re.fullmatch(r"[A-Za-z0-9_-]{4,64}", song_id):
        raise BridgeError(f"{song_id!r} is not a song id")
    # The preview account is all-or-nothing: a half-set pair would pair a user from one account
    # with the password of the other and hand out a stream URL that 403s (cassandra L2).
    preview_user = (NAVIDROME_PREVIEW_USER or "").strip()
    preview_pass = (NAVIDROME_PREVIEW_PASS or "").strip()
    if preview_user or preview_pass:
        if not (preview_user and preview_pass):
            raise BridgeError(
                "NAVIDROME_PREVIEW_USER and NAVIDROME_PREVIEW_PASS must be set together (or both left empty)")
    else:
        preview_user, preview_pass = NAVIDROME_USER, NAVIDROME_PASS
    if not (preview_user and preview_pass):
        raise BridgeError("NAVIDROME_USER / NAVIDROME_PASS are not set")
    salt = secrets.token_hex(8)
    digest = hashlib.md5((preview_pass + salt).encode(), usedforsecurity=False)
    query = urllib.parse.urlencode({
        "u": preview_user, "t": digest.hexdigest(), "s": salt, "v": "1.16.1",
        "c": "navidrome-lidarr-bridge", "f": "json", "id": song_id,
        "format": "mp3", "maxBitRate": "64",
    })
    return {"id": song_id, "url": f"{(base_url or NAVIDROME_URL).rstrip('/')}/rest/stream?{query}"}


_REMIX_PREVIEW_CACHE: dict[tuple[str, str], tuple[float, dict]] = {}


def _remix_preview_fill(ptitle: str, partist: str) -> dict:
    """Find a playable 30 s preview for a preview-less remix row (MusicBrainz / mixlane rows).

    Deezer search first (a deezerId the client can re-mint through /preview), then iTunes
    (stable previewUrl). Exact remix-plain title match; misses are cached too, so a remix
    the providers do not know costs one lookup per month, not one per window open.
    """
    key = (ptitle.strip().lower(), partist.strip().lower())
    hit = _REMIX_PREVIEW_CACHE.get(key)
    if hit and time.time() - hit[0] < _REMIX_PREVIEW_TTL:
        return hit[1]
    want = _remix_plain(ptitle)
    out: dict = {}
    q = f"{ptitle} {partist}".strip()
    if q:
        try:
            payload = _deezer_get("/search/track?q=" + urllib.parse.quote(q) + "&limit=8")
            for item in payload.get("data") or []:
                row = _deezer_chart_track(item)
                if not row or _remix_plain(row.get("title") or "") != want:
                    continue
                if row.get("deezerId") or row.get("preview"):
                    out = {"deezerId": row.get("deezerId") or "",
                           "preview": row.get("preview") or ""}
                    break
        except Exception as exc:  # noqa: BLE001 - a lookup miss is not an error
            log.debug("remix preview deezer lookup failed for %r: %s", ptitle, exc)
    if not out.get("preview"):
        try:
            url = "https://itunes.apple.com/search?" + urllib.parse.urlencode(
                {"term": f"{ptitle} {partist}".strip(), "entity": "song", "limit": "8"})
            req = urllib.request.Request(url, headers={"User-Agent": DISCOVER_UA})
            with urllib.request.urlopen(req, timeout=20) as resp:
                payload = json.loads(resp.read().decode() or "{}")
            for it in payload.get("results") or []:
                if not isinstance(it, dict):
                    continue
                if _remix_plain(str(it.get("trackName") or "")) != want:
                    continue
                prev = str(it.get("previewUrl") or "")
                if prev:
                    out = {**out, "preview": prev}
                    rel = str(it.get("releaseDate") or "")[:4]
                    if not out.get("year") and rel.isdigit():
                        out["year"] = rel
                    break
        except Exception as exc:  # noqa: BLE001
            log.debug("remix preview itunes lookup failed for %r: %s", ptitle, exc)
    _REMIX_PREVIEW_CACHE[key] = (time.time(), out)
    if len(_REMIX_PREVIEW_CACHE) > 400:
        for k, _ in sorted(_REMIX_PREVIEW_CACHE.items(), key=lambda kv: kv[1][0])[:100]:
            _REMIX_PREVIEW_CACHE.pop(k, None)
    return out


# --- chart rows: a preview from whatever provider can answer ------------------------------------

_CHART_PREVIEW_CACHE: dict[tuple[str, str], tuple[float, dict]] = {}

# a hit is good for the remix TTL; a miss is retried sooner (a pre-order gets released)
_CHART_MISS_TTL = float(os.environ.get("CHART_PREVIEW_MISS_TTL", "21600"))

_CHART_PREVIEW_LOCK = threading.Lock()


def _credit_parts(name: str) -> set[str]:
    """The single-artist parts of a credit line ('A, B & C' -> {a, b, c}), folded and >= 3 chars."""
    out: set[str] = set()
    for chunk in re.split(r",|&|;|/|\bfeat\.?|\bft\.?|\bwith\b|\bx\b", name or "", flags=re.I):
        c = re.sub(r"[^a-z0-9]+", " ", _remix_plain(chunk)).strip()
        if len(c) >= 3:
            out.add(c)
    return out


def _words_overlap(a: str, b: str) -> bool:
    """True when two folded strings share a word (whole word, not a substring: "one" never
    matches "someone")."""
    wa = [w for w in norm_title(a).split() if len(w) >= 2]
    wb = [w for w in norm_title(b).split() if len(w) >= 2]
    for x in wa:
        for y in wb:
            if x == y or (len(x) >= 4 and len(y) >= 4 and (x in y or y in x)):
                return True
    return False


def _chart_artist_ok(want: str, got: str) -> bool:
    """Chart credits and provider artist names overlap when a single artist name is shared.

    Fails CLOSED: a credit that yields no parseable part ("KI/KI") is compared whole, never
    wildcarded (audit ndlb.80 M6 — the old fail-open accepted any artist for such a row)."""
    a, b = _credit_parts(want), _credit_parts(got)
    if not a or not b:
        return norm_title(want) == norm_title(got)
    for x in a:
        for y in b:
            if x == y or (len(x) >= 4 and len(y) >= 4 and (x in y or y in x)):
                return True
    return False


def _chart_title_ok(want: str, got: str) -> bool:
    """Containment on both the album form (brackets dropped) and the remix form (brackets kept),
    with a floor on the shorter side so a 3-letter title cannot match everything."""
    nw, ng = norm_title(want), norm_title(got)
    if nw and ng:
        if nw == ng:
            return True
        if len(min(nw, ng, key=len)) >= 5 and (nw in ng or ng in nw):
            return True
    pw, pg = _remix_plain(want), _remix_plain(got)
    if pw and pg:
        if pw == pg:
            return True
        if len(min(pw, pg, key=len)) >= 5 and (pw in pg or pg in pw):
            return True
    return _credit_tokens_ok(want, got)


def _credit_tokens_ok(a: str, b: str) -> bool:
    """Word-level fallback: the same title with one word added or dropped ("... (Extended Mix)"
    vs the plain release) still matches when every shared word set is a subset."""
    wa, wb = set(norm_title(a).split()), set(norm_title(b).split())
    if not wa or not wb:
        return False
    small, big = (wa, wb) if len(wa) <= len(wb) else (wb, wa)
    return len(small) >= 2 and small.issubset(big) and len(big) - len(small) <= 2


# the iTunes leg is the expensive one (3.2 s of shared pacing per call): a chart pass gets a
# small budget of them so a 100-row refresh cannot queue 100 paced iTunes calls (audit M4/M8)
_ITUNES_FILL_MAX = int(os.environ.get("CHART_ITUNES_FILL_MAX", "40"))

_ITUNES_FILL_LOCK = threading.Lock()


def _chart_preview_fill(artist: str, title: str, allow_itunes: bool = True) -> dict:
    """A playable 30 s preview for a chart row that carries none: Deezer, then iTunes.

    Traxsource and Beatport chart rows often have no preview of their own (Traxsource serves none
    in its listings, Beatport's release rows and their pages embed no sample). One paced Deezer
    track search (10 candidates, matched on title containment plus an artist overlap) finds the
    track on a provider that does have one; a Deezer album search answers release rows whose
    title is an album name; iTunes answers when Deezer has no match. Misses are cached too, so a
    row the providers do not know costs one lookup per TTL, not one per refresh.
    """
    key = ((artist or "").strip().lower(), (title or "").strip().lower())
    now = time.time()
    with _CHART_PREVIEW_LOCK:
        hit = _CHART_PREVIEW_CACHE.get(key)
    if hit:
        ttl = _REMIX_PREVIEW_TTL if hit[1].get("preview") else _CHART_MISS_TTL
        if now - hit[0] < ttl:
            return dict(hit[1])
    out: dict = {}
    errored = False
    want_title = (title or "").strip()
    want_artist = (artist or "").strip()
    if want_title:
        q = f"{want_artist} {want_title}".strip()
        try:
            payload = _deezer_paced("/search/track?" + urllib.parse.urlencode({"q": q, "limit": "10"}))
            for item in payload.get("data") or []:
                row = _deezer_chart_track(item)
                if not row or not row.get("preview"):
                    continue
                if not _chart_title_ok(want_title, row.get("title") or ""):
                    continue
                if want_artist and not _chart_artist_ok(want_artist, row.get("artist") or ""):
                    continue
                out = {"deezerId": row.get("deezerId") or "", "preview": row.get("preview") or "",
                       "cover": row.get("cover") or ""}
                break
        except Exception as exc:  # noqa: BLE001 - a lookup miss is not an error
            errored = True
            log.debug("chart preview deezer lookup failed for %r - %r: %s", want_artist, want_title, exc)
    if not out.get("preview") and want_title:
        try:
            payload = _deezer_paced("/search/album?" + urllib.parse.urlencode(
                {"q": f"{want_artist} {want_title}".strip(), "limit": "6"}))
            for al in payload.get("data") or []:
                if not isinstance(al, dict) or not al.get("id"):
                    continue
                if not _chart_title_ok(want_title, str(al.get("title") or "")):
                    continue
                if want_artist and not _chart_artist_ok(
                        want_artist, str((al.get("artist") or {}).get("name") or "")):
                    continue
                tracks = _deezer_paced(f"/album/{al['id']}/tracks?limit=50")
                for tr in tracks.get("data") or []:
                    if not isinstance(tr, dict) or not str(tr.get("preview") or ""):
                        continue
                    out = {"deezerId": str(tr.get("id") or ""), "preview": str(tr.get("preview") or ""),
                           "cover": ""}
                    break
                if out.get("preview"):
                    break
        except Exception as exc:  # noqa: BLE001
            errored = True
            log.debug("chart preview deezer album lookup failed for %r - %r: %s",
                      want_artist, want_title, exc)
    if not out.get("preview") and want_title and allow_itunes:
        try:
            url = "https://itunes.apple.com/search?" + urllib.parse.urlencode(
                {"term": f"{want_artist} {want_title}".strip(), "entity": "song",
                 "media": "music", "limit": "10"})
            payload = _itunes_paced_get(url)   # the same 3.2 s pacing every iTunes caller shares
            for it in payload.get("results") or []:
                if not isinstance(it, dict):
                    continue
                prev = str(it.get("previewUrl") or "")
                if not prev:
                    continue
                if not _chart_title_ok(want_title, str(it.get("trackName") or "")):
                    continue
                if want_artist and not _chart_artist_ok(want_artist, str(it.get("artistName") or "")):
                    continue
                out = {"deezerId": "", "preview": prev,
                       "cover": str(it.get("artworkUrl100") or "").replace("100x100bb", "300x300bb")}
                break
        except Exception as exc:  # noqa: BLE001
            errored = True
            log.debug("chart preview itunes lookup failed for %r - %r: %s", want_artist, want_title, exc)
    # a transient provider error must not pin the row as a miss (audit M5), and neither may a
    # pass that ran out of its iTunes budget: that row is simply re-tried on the next pass
    if not errored and (out.get("preview") or allow_itunes):
        with _CHART_PREVIEW_LOCK:
            if len(_CHART_PREVIEW_CACHE) > 4000:
                for k, _ in sorted(_CHART_PREVIEW_CACHE.items(), key=lambda kv: kv[1][0])[:800]:
                    _CHART_PREVIEW_CACHE.pop(k, None)
            _CHART_PREVIEW_CACHE[key] = (now, dict(out))
    return out


def _enrich_chart_previews(rows: list[dict], max_calls: int = 100, allow_itunes: bool = True) -> int:
    """Fill preview/deezerId on chart rows that carry none (bounded, concurrent, paced).

    `allow_itunes=False` runs the Deezer legs only: the fast pass the request path takes, while
    the paced iTunes leg is left to the background fill (3.2 s per call)."""
    from concurrent.futures import ThreadPoolExecutor
    todo = [r for r in rows if isinstance(r, dict) and not r.get("preview")
            and (r.get("artist") or r.get("title"))][:max_calls]
    if not todo:
        return 0
    filled = [0]

    itunes_left = [_ITUNES_FILL_MAX if allow_itunes else 0]

    def _one(row: dict) -> None:
        with _ITUNES_FILL_LOCK:
            allow = itunes_left[0] > 0
            if allow:
                itunes_left[0] -= 1
        fill = _chart_preview_fill(str(row.get("artist") or ""), str(row.get("title") or ""), allow)
        if fill:
            for k, v in fill.items():
                if v and not row.get(k):
                    row[k] = v
            filled[0] += 1

    with ThreadPoolExecutor(max_workers=4) as ex:
        list(ex.map(_one, todo))
    return filled[0]


def _enrich_remix_previews(items: list[dict], bank: int = 12) -> None:
    """Preview fill for the remix rows: the same generic filler a chart row gets.

    Remix rows come from sources that carry no audio at all (Discogs, MusicBrainz, Beatport) and
    a Deezer row can carry a deezerId whose track has no preview — both used to end as a dead
    glyph (the old filler skipped any row with a deezerId and matched only an exact
    remix-plain title, unpaced). Up to `bank` rows per response go through `_chart_preview_fill`
    (paced Deezer search -> Deezer album -> iTunes), the first four may use the iTunes leg.
    """
    looked = 0
    for row in items:
        if not isinstance(row, dict) or row.get("preview"):
            continue
        if looked >= bank:
            break
        allow_itunes = looked < 4
        looked += 1
        try:
            fill = _chart_preview_fill(str(row.get("artist") or ""), str(row.get("title") or ""),
                                       allow_itunes)
        except Exception as exc:  # noqa: BLE001 - enrichment never fails the route
            log.debug("remix preview fill failed for %r: %s", row.get("title"), exc)
            continue
        for k, v in (fill or {}).items():
            if v and not row.get(k):
                row[k] = v


PREVIEW_CACHE_MAX = 512

_PREVIEW_URL_LOCK = threading.Lock()

_PREVIEW_URL_CACHE: dict[str, tuple[float, dict]] = {}


def fresh_preview(deezer_id: str) -> dict:
    """GET /preview?deezerId= — a 30 s Deezer preview URL (Deezer signs them valid ~15 min).

    The answer per Deezer id is held PREVIEW_CACHE_TTL (10 min): long enough that replaying or
    preloading the same row does not hit Deezer again, short enough that the URL is still alive
    when it is served. A fresh id is one Deezer call, exactly as before.
    """
    deezer_id = (deezer_id or "").strip()
    if not deezer_id.isdigit():
        raise BridgeError(f"{deezer_id!r} is not a Deezer track id")
    now = time.time()
    with _PREVIEW_URL_LOCK:
        hit = _PREVIEW_URL_CACHE.get(deezer_id)
        if hit is not None and now - hit[0] < PREVIEW_CACHE_TTL:
            return dict(hit[1])
    det = _deezer_get(f"/track/{deezer_id}")
    out = {"deezerId": deezer_id, "preview": str(det.get("preview") or "")}
    with _PREVIEW_URL_LOCK:
        if len(_PREVIEW_URL_CACHE) >= PREVIEW_CACHE_MAX:
            for key in sorted(_PREVIEW_URL_CACHE, key=lambda k: _PREVIEW_URL_CACHE[k][0])[:128]:
                _PREVIEW_URL_CACHE.pop(key, None)
        _PREVIEW_URL_CACHE[deezer_id] = (now, dict(out))
    return out
