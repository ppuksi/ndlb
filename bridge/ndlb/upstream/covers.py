"""ndlb upstream/covers.py — moved verbatim from bridge.py at S2 (plan 1 v2)."""

from __future__ import annotations

from pathlib import Path
import hashlib
import json
import re
import threading
import time
import urllib.error
import urllib.parse
import urllib.request

from ndlb.config import BridgeError, COVER_FALLBACK_TIMEOUT, COVER_MISS_TTL, COVER_TIMEOUT, DISCOVER_UA, STATE_DIR, log
from ndlb.parsers.misc import _is_mbid, norm_title


# --- cover art proxy: /cover?rg=<release-group mbid>&size=250&artist=&title= -------------------
# coverartarchive answers a front-250 through a 307 to archive.org: 4-11 s from this network, and
# nothing at all for many release groups (the tiles showed a broken image). The bridge fetches it
# once, falls back to Deezer then iTunes, and serves the cached bytes from disk after that.
_COVER_DIR = Path(STATE_DIR) / "covers"

_COVER_LOCK = threading.Lock()


def _cover_bytes_from(url: str, timeout: float) -> tuple[bytes, str] | None:
    try:
        req = urllib.request.Request(url, headers={"User-Agent": DISCOVER_UA, "Accept": "image/*"})
        with urllib.request.urlopen(req, timeout=timeout) as resp:
            ctype = (resp.headers.get("Content-Type") or "").split(";")[0].strip().lower()
            body = resp.read(8_000_000)
        if body and ctype.startswith("image/"):
            return body, ctype
    except Exception as exc:  # noqa: BLE001 - a missing cover is not an error
        log.info("cover fetch failed for %s: %s", url, exc)
    return None


def _same_artist(a: str, b: str) -> bool:
    left, right = norm_title(a or ""), norm_title(b or "")
    if not left or not right:
        return False
    return left == right or left in right or right in left


def _cover_deezer(artist: str, title: str) -> tuple[bytes, str] | None:
    """Deezer album search: a plain "artist title" query works where field syntax returns 0."""
    try:
        q = urllib.parse.quote(f"{artist} {title}")
        req = urllib.request.Request(
            f"https://api.deezer.com/search/album?q={q}&limit=8",
            headers={"User-Agent": DISCOVER_UA},
        )
        with urllib.request.urlopen(req, timeout=COVER_FALLBACK_TIMEOUT) as resp:
            payload = json.loads(resp.read().decode() or "{}")
    except Exception as exc:  # noqa: BLE001
        log.info("deezer cover search failed for %r / %r: %s", artist, title, exc)
        return None
    want = norm_title(title or "")
    rows = [r for r in (payload.get("data") or []) if isinstance(r, dict)]
    # prefer an exact title with the right artist, then a containment hit, then the first title hit
    ranked = sorted(
        rows,
        key=lambda r: (
            norm_title(str(r.get("title") or "")) == want,
            _same_artist(str((r.get("artist") or {}).get("name") or ""), artist),
            want in norm_title(str(r.get("title") or "")),
        ),
        reverse=True,
    )
    for row in ranked:
        row_title = norm_title(str(row.get("title") or ""))
        if want and want not in row_title and row_title not in want:
            continue
        cover = str(row.get("cover_big") or row.get("cover_xl") or row.get("cover_medium") or "")
        if cover:
            got = _cover_bytes_from(cover, COVER_FALLBACK_TIMEOUT)
            if got:
                return got
    return None


def _cover_itunes(artist: str, title: str) -> tuple[bytes, str] | None:
    try:
        term = urllib.parse.quote(f"{artist} {title}")
        req = urllib.request.Request(
            f"https://itunes.apple.com/search?term={term}&media=music&entity=album&limit=3",
            headers={"User-Agent": DISCOVER_UA},
        )
        with urllib.request.urlopen(req, timeout=COVER_FALLBACK_TIMEOUT) as resp:
            payload = json.loads(resp.read().decode() or "{}")
    except Exception as exc:  # noqa: BLE001
        log.info("itunes cover search failed for %r / %r: %s", artist, title, exc)
        return None
    for row in payload.get("results") or []:
        if not isinstance(row, dict):
            continue
        art = str(row.get("artworkUrl100") or "")
        if art:
            got = _cover_bytes_from(art.replace("100x100", "500x500"), COVER_FALLBACK_TIMEOUT)
            if got:
                return got
    return None


def cover_art(rg_mbid: str, size: int = 250, artist: str = "", title: str = "",
              refresh: bool = False) -> tuple[bytes, str]:
    """Cover bytes + content type: CAA front-<size>, then Deezer, then iTunes, disk cached."""
    size = 500 if int(size or 250) >= 500 else 250
    rg_slug = re.sub(r"[^a-z0-9]", "", (rg_mbid or "").lower())[:32]
    if not rg_slug:
        # An rg-less lookup (artist + title: artless albums, DJ sets) used to share ONE cache file
        # ("nombid"), so every album served whichever cover was fetched first (aria audit,
        # 2026-12-21: two different pairs answered byte-identical 19,637-byte JPEGs). Key on the
        # pair instead.
        pair = "%s|%s" % ((artist or "").strip().lower(), (title or "").strip().lower())
        rg_slug = ("p_" + hashlib.sha1(pair.encode("utf-8")).hexdigest()[:24]) if pair != "|" else "nombid"
    rg_key = rg_slug
    path = _COVER_DIR / f"{rg_key}-{size}"
    meta = _COVER_DIR / f"{rg_key}-{size}.type"
    if not refresh:
        with _COVER_LOCK:
            if path.exists():
                data = path.read_bytes()
                ctype = meta.read_text().strip() if meta.exists() else "image/jpeg"
                if data:
                    return data, ctype
            miss = _COVER_DIR / f"{rg_key}-{size}.miss"
            if miss.exists() and time.time() - miss.stat().st_mtime < COVER_MISS_TTL:
                raise BridgeError(f"no cover art for {rg_mbid or title!r} (cached miss)")
    found: tuple[bytes, str] | None = None
    # Deezer first: a plain search answers in ~0.3 s and has art for nearly every release;
    # coverartarchive 404s for many release groups and takes 4-11 s when it does answer.
    if artist and title:
        found = _cover_deezer(artist, title)
    if found is None and _is_mbid((rg_mbid or "").lower()):
        found = _cover_bytes_from(
            f"https://coverartarchive.org/release-group/{rg_mbid}/front-{size}", COVER_TIMEOUT)
    if found is None and artist and title:
        found = _cover_itunes(artist, title)
    if found is None:
        # remember the miss so a tile with no art does not re-ask three services on every visit
        try:
            _COVER_DIR.mkdir(parents=True, exist_ok=True)
            (_COVER_DIR / f"{rg_key}-{size}.miss").write_text(str(int(time.time())))
        except OSError as exc:
            log.warning("cover miss write failed: %s", exc)
        raise BridgeError(f"no cover art for {rg_mbid or title!r}")
    data, ctype = found
    try:
        _COVER_DIR.mkdir(parents=True, exist_ok=True)
        with _COVER_LOCK:
            path.write_bytes(data)
            meta.write_text(ctype)
    except OSError as exc:
        log.warning("cover cache write failed: %s", exc)
    return data, ctype
