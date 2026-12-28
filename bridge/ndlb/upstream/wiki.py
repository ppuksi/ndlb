"""ndlb upstream/wiki.py — moved verbatim from bridge.py at S2 (plan 1 v2)."""

from __future__ import annotations

import html
import html.parser
import json
import re
import threading
import time
import urllib.error
import urllib.parse
import urllib.request

from ndlb.config import KIWIX_ENABLED, KIWIX_FAIL_TTL, KIWIX_TTL, KIWIX_URL, log
from ndlb.parsers.misc import _kiwix_first_paragraph
from ndlb.store import _db_label, _db_load, _db_store
from ndlb.upstream.musicbrainz import MB_UA


_KIWIX_BOOKS_LOCK = threading.Lock()

_KIWIX_BOOKS: dict[str, str] = {}

_KIWIX_BOOKS_AT = [0.0]

_KIWIX_SUMMARY_LOCK = threading.Lock()

_KIWIX_SUMMARY: dict[str, tuple[float, str | None]] = {}

_KIWIX_FAIL_AT = [0.0]

_KIWIX_TITLE_FAIL: dict[str, float] = {}


def _kiwix_cooling(now: float, key: str | None = None) -> bool:
    """A dead catalog or a failed suggest/content round trip is not re-probed on every cold
    artist fetch (20 s timeout per card when packets drop) -- v10 audit F3."""
    with _KIWIX_BOOKS_LOCK:
        if now - _KIWIX_FAIL_AT[0] < KIWIX_FAIL_TTL:
            return True
        return bool(key and now - _KIWIX_TITLE_FAIL.get(key, 0.0) < KIWIX_FAIL_TTL)


def _kiwix_mark_fail(now: float, key: str | None = None, catalog: bool = False) -> None:
    with _KIWIX_BOOKS_LOCK:
        if catalog:
            _KIWIX_FAIL_AT[0] = now
        if key:
            _KIWIX_TITLE_FAIL[key] = now
            if len(_KIWIX_TITLE_FAIL) > 256:
                for k in [k for k, at in _KIWIX_TITLE_FAIL.items()
                          if now - at >= KIWIX_FAIL_TTL]:
                    _KIWIX_TITLE_FAIL.pop(k, None)


def _kiwix_books() -> dict[str, str]:
    """Language -> book name, resolved from the live catalog (book names carry a snapshot
    date and change on a ZIM refresh); cached for KIWIX_TTL. Never guess a book name."""
    now = time.time()
    with _KIWIX_BOOKS_LOCK:
        if _KIWIX_BOOKS and now - _KIWIX_BOOKS_AT[0] < KIWIX_TTL:
            return dict(_KIWIX_BOOKS)
    if not KIWIX_ENABLED:
        return dict(_KIWIX_BOOKS)
    if _kiwix_cooling(now):
        return dict(_KIWIX_BOOKS)
    try:
        req = urllib.request.Request(KIWIX_URL + "/catalog/v2/entries?count=-1",
                                     headers={"User-Agent": MB_UA})
        with urllib.request.urlopen(req, timeout=20) as resp:
            text = resp.read().decode("utf-8", "replace")
    except Exception as exc:  # noqa: BLE001 - a Kiwix miss must never break /artist
        _kiwix_mark_fail(now, catalog=True)
        log.warning("kiwix catalog failed: %s", exc)
        return dict(_KIWIX_BOOKS)
    found: dict[str, tuple[int, str]] = {}
    for entry in re.findall(r"<entry>(.*?)</entry>", text, re.S):
        def field(tag: str) -> str:
            m = re.search(r"<%s>(.*?)</%s>" % (tag, tag), entry, re.S)
            return m.group(1).strip() if m else ""
        lang, name = field("language"), field("name")
        flavour, tags = field("flavour"), field("tags")
        link = re.search(r'<link type="text/html" href="([^"]+)"', entry)
        book = ""
        if link and "/content/" in link.group(1):
            book = link.group(1).split("/content/", 1)[1].split("/", 1)[0]
        code = {"eng": "en", "fin": "fi", "swe": "sv", "nob": "no"}.get(lang, lang)
        if not book or not name.startswith("wikipedia_"):
            continue
        # prefer wikipedia_<lang>_all, full-text indexed / maxi, newest snapshot date
        score = ((4 if name.startswith("wikipedia_%s_all" % code) else 0)
                 + (2 if "_ftindex:yes" in tags else 0)
                 + (1 if flavour == "maxi" else 0))
        if code not in found or (score, book) > found[code]:
            found[code] = (score, book)
    with _KIWIX_BOOKS_LOCK:
        _KIWIX_BOOKS.clear()
        _KIWIX_BOOKS.update({k: v[1] for k, v in found.items()})
        _KIWIX_BOOKS_AT[0] = now
    return dict(_KIWIX_BOOKS)


def _kiwix_norm(s) -> str:
    return re.sub(r"\s+", " ", html.unescape(str(s or "")).replace("_", " ")).strip().lower()


def _kiwix_summary(lang: str, title: str, force: bool = False) -> str | None:
    """suggest (exact title only) -> content -> first paragraph; DB `bio` + memory cache."""
    if not KIWIX_ENABLED or not title:
        return None
    key = f"{lang}|{title}"
    now = time.time()
    if not force:
        with _KIWIX_SUMMARY_LOCK:
            hit = _KIWIX_SUMMARY.get(key)
            if hit and now - hit[0] < KIWIX_TTL:
                return hit[1]
        dbhit = _db_load("bio", key)
        if dbhit and isinstance(dbhit[0], dict) and now - dbhit[1] < KIWIX_TTL:
            text = dbhit[0].get("bio")
            if isinstance(text, str) and text:
                with _KIWIX_SUMMARY_LOCK:
                    _KIWIX_SUMMARY[key] = (now, text)
                return text
    if _kiwix_cooling(now, key):
        return None
    book = _kiwix_books().get(lang)
    if not book:
        return None
    want = _kiwix_norm(title)
    plain = _kiwix_norm(re.sub(r"\s*\([^)]*\)\s*$", "", str(title)).strip())
    try:
        params = urllib.parse.urlencode({"content": book, "term": title})
        req = urllib.request.Request(KIWIX_URL + "/suggest?" + params,
                                     headers={"User-Agent": MB_UA})
        with urllib.request.urlopen(req, timeout=20) as resp:
            hits = json.loads(resp.read().decode("utf-8", "replace") or "[]")
        path = ""
        for h in hits:
            if not isinstance(h, dict) or h.get("kind") != "path" or not h.get("path"):
                continue
            if _kiwix_norm(h.get("value")) in (want, plain):
                path = html.unescape(str(h["path"]))
                break
        if not path:
            return None
        url = KIWIX_URL + "/content/" + book + "/" + urllib.parse.quote(path)
        with urllib.request.urlopen(urllib.request.Request(url, headers={"User-Agent": MB_UA}),
                                    timeout=20) as resp:
            doc = resp.read().decode("utf-8", "replace")
        text = _kiwix_first_paragraph(doc)
    except Exception as exc:  # noqa: BLE001 - generous timeout, never break /artist
        _kiwix_mark_fail(now, key=key)
        log.warning("kiwix summary failed for %s: %s", key, exc)
        return None
    if text:
        _db_store("bio", key, _db_label(lang=lang, title=title), {"bio": text})
        with _KIWIX_SUMMARY_LOCK:
            _KIWIX_SUMMARY[key] = (now, text)
    return text


def _wiki_title_for(mbid, links, name, country="", area=""):
    """(lang, exact article title) from the MB wikipedia url-rel or the Wikidata
    sitelinks; never guess from the artist name."""
    for l in links or []:
        if not isinstance(l, dict):
            continue
        url = str(l.get("url") or "")
        if "wikipedia" in str(l.get("type") or "").lower() and "/wiki/" in url:
            parsed = urllib.parse.urlparse(url)
            lang = (parsed.netloc.split(".")[0] or "en").lower()
            title = urllib.parse.unquote(parsed.path.split("/wiki/", 1)[1]).replace("_", " ").strip()
            if title:
                return (lang, title)
    qid = None
    for l in links or []:
        if not isinstance(l, dict):
            continue
        url = str(l.get("url") or "")
        if ("wikidata" in str(l.get("type") or "").lower()
                and "wikidata.org/wiki/" in url):
            cand = url.rstrip("/").rsplit("/", 1)[-1]
            if re.fullmatch(r"Q\d+", cand):
                qid = cand
                break
    if not qid:
        return None
    try:
        url = "https://www.wikidata.org/wiki/Special:EntityData/%s.json" % qid
        req = urllib.request.Request(url, headers={"User-Agent": MB_UA})
        with urllib.request.urlopen(req, timeout=20) as resp:
            payload = json.loads(resp.read().decode("utf-8", "replace") or "{}")
        sl = ((payload.get("entities") or {}).get(qid) or {}).get("sitelinks") or {}
    except Exception as exc:  # noqa: BLE001
        log.warning("wikidata sitelinks failed for %s: %s", qid, exc)
        return None
    order = ["enwiki", "fiwiki", "svwiki", "nowiki"]
    c, a = str(country or "").strip().lower(), str(area or "").strip().lower()
    if c == "fi" or "finland" in a or "suomi" in a:
        order = ["fiwiki", "enwiki", "svwiki", "nowiki"]
    elif c == "se" or "sweden" in a or "sverige" in a:
        order = ["svwiki", "enwiki", "fiwiki", "nowiki"]
    elif c == "no" or "norway" in a or "norge" in a:
        order = ["nowiki", "enwiki", "fiwiki", "svwiki"]
    lang_of = {"enwiki": "en", "fiwiki": "fi", "svwiki": "sv", "nowiki": "no"}
    for site in order:
        title = (sl.get(site) or {}).get("title")
        if title:
            return (lang_of[site], str(title))
    return None


def _artist_bio(mbid, links, name, country="", area=""):
    """Exact title -> local Kiwix -> online Wikipedia API; both failing -> None."""
    info = _wiki_title_for(mbid, links, name, country, area)
    if info is None:
        return None
    lang, title = info
    bio = _kiwix_summary(lang, title)
    if bio:
        return bio
    return _wikipedia_summary("https://%s.wikipedia.org/wiki/" % lang
                              + urllib.parse.quote(str(title).replace(" ", "_")))


def _wikipedia_summary(url: str) -> str | None:
    try:
        parsed = urllib.parse.urlparse(url)
        netloc = parsed.netloc or ""
        if "wikipedia.org" not in netloc:
            return None
        path = parsed.path or ""
        title = urllib.parse.unquote(path.split("/wiki/", 1)[1] if "/wiki/" in path else path.strip("/"))
        title = title.rstrip("/")
        if not title:
            return None
        lang = netloc.split(".")[0] or "en"
        api = f"https://{lang}.wikipedia.org/api/rest_v1/page/summary/" + urllib.parse.quote(title)
        req = urllib.request.Request(api, headers={"User-Agent": MB_UA})
        with urllib.request.urlopen(req, timeout=15) as resp:
            payload = json.loads(resp.read().decode() or "{}")
        extract = payload.get("extract")
        return extract.strip() if isinstance(extract, str) and extract.strip() else None
    except Exception as exc:  # noqa: BLE001
        log.warning("wikipedia summary failed for %s: %s", url, exc)
        return None


def _wikidata_bio(links: list[dict]) -> str | None:
    """Resolve the enwiki sitelink of an MB-linked Wikidata entity; never guess by name."""
    wd = next((l.get("url") for l in links
               if isinstance(l, dict) and "wikidata" in str(l.get("type") or "").lower()), None)
    if not (isinstance(wd, str) and "wikidata.org/wiki/" in wd):
        return None
    qid = wd.rstrip("/").rsplit("/", 1)[-1]
    if not re.fullmatch(r"Q\d+", qid):
        return None
    try:
        params = urllib.parse.urlencode({"action": "wbgetentities", "ids": qid,
                                        "props": "sitelinks", "sitefilter": "enwiki",
                                        "format": "json"})
        req = urllib.request.Request("https://www.wikidata.org/w/api.php?" + params,
                                     headers={"User-Agent": MB_UA})
        with urllib.request.urlopen(req, timeout=15) as resp:
            payload = json.loads(resp.read().decode() or "{}")
        sl = ((payload.get("entities") or {}).get(qid) or {}).get("sitelinks") or {}
        title = (sl.get("enwiki") or {}).get("title")
        if not title:
            return None
        return _wikipedia_summary("https://en.wikipedia.org/wiki/"
                                  + urllib.parse.quote(str(title).replace(" ", "_")))
    except Exception as exc:  # noqa: BLE001 - a missing bio is not an artist-card failure
        log.warning("wikidata sitelink lookup failed for %s: %s", qid, exc)
        return None
