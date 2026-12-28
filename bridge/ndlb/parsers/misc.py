"""ndlb parsers/misc.py — moved verbatim from bridge.py at S1 (plan 1 v2)."""

from __future__ import annotations

import hashlib
import html
import html.parser
import json
import re
import unicodedata
import uuid


def _is_mbid(value: object) -> bool:
    """True for a canonical MusicBrainz id (a dashed UUID, any case)."""
    if not isinstance(value, str):
        return False
    try:
        return str(uuid.UUID(value)) == value.strip().lower()
    except (ValueError, AttributeError, TypeError):
        return False


# Edition markers that distinguish pressings of one album, not different albums.
_EDITION = re.compile(
    r"\b(remaster(ed)?|deluxe|expanded|anniversary|edition|reissue|bonus|disc|cd\d*)\b")

# One word, spelled two ways on either side of the comparison. The library holds
# "Mr Patate" where MusicBrainz lists "M. Patate", and once the period is gone
# "mr" no longer looks anything like "m" — so the album the library already has
# is reported as missing, and offered for download a second time.
_ABBREV = {
    "m": "mr", "mister": "mr", "monsieur": "mr",
    "mme": "mrs", "madame": "mrs", "missus": "mrs",
    "st": "saint", "ste": "saint", "sainte": "saint",
    "dr": "doctor",
    "vol": "volume", "pt": "part", "no": "number", "num": "number",
    "versus": "vs", "v": "vs",
}


def norm_title(title: str) -> str:
    """Compare album titles across catalogues that disagree on how to spell them.

    Navidrome reports whatever the files are tagged with, Lidarr reports
    MusicBrainz, Discogs transcribes the sleeve. They differ in case, in
    apostrophes (' vs U+2019), in parenthesised edition notes, and in accents —
    Discogs has "Xibalbá" where MusicBrainz has "Xibalba".

    Accents are folded rather than stripped: dropping the character outright
    would turn "Xibalbá" into "xibalb a" and stop it matching at all. An
    ampersand becomes the word for the same reason: deleting it leaves "rock
    roll" against "rock and roll", which are the same record.
    """
    folded = unicodedata.normalize("NFKD", title.lower())
    folded = "".join(c for c in folded if not unicodedata.combining(c))
    # Only a bracketed group that stands on its own is an edition note. One
    # written inside a word is part of the title: "Pussy(De)Luxe" reduced to
    # "pussy luxe" while the same record spelled "Pussy De Luxe" reduced to
    # "pussy de luxe", so one album was listed twice as two different missing
    # records — and offered for download twice.
    text = re.sub(r"(?:^|(?<=\s))[(\[].*?[)\]]", " ", folded)
    text = _EDITION.sub(" ", text)
    text = text.replace("&", " and ")
    # A slash between two names means the same thing as "vs", and it has to
    # survive as a word: stripped to whitespace it left "spasm mizar" against
    # "mizar vs spasm", which no longer look like the same split at all.
    text = re.sub(r"\s*[/\\]\s*", " vs ", text)
    words = re.sub(r"[^a-z0-9]+", " ", text).split()
    return " ".join(_ABBREV.get(w, w) for w in words)


def _kiwix_first_paragraph(doc: str) -> str | None:
    """First <p> with >= 60 characters of text; skip infobox/table/meta boxes."""
    for p in re.findall(r"<p\b[^>]*>(.*?)</p>", doc, re.S | re.I):
        # Strip template CSS/JS first: it mentions "infobox" and would otherwise make us
        # skip the real lead paragraph (measured: Armin's IPA template styles, 2026-12-19).
        p = re.sub(r"<(style|script|sup)\b.*?</\1>", " ", p, flags=re.S | re.I)
        if "<table" in p.lower() or "infobox" in p.lower():
            continue
        p = re.sub(r"<table\b.*?</table>", " ", p, flags=re.S | re.I)
        text = html.unescape(re.sub(r"<[^>]+>", " ", p))
        text = re.sub(r"\[\s*\d+\s*\]", "", text)
        text = re.sub(r"\s+", " ", text).strip()
        if len(text) >= 60:
            return text[:1200]
    return None


# --- /artist discography v2: singles/EPs, per-row type+source, ASOT filter -------------------
_ASOT_TITLE = re.compile(
    r"(?i)(\bASOT\s*\d+\b|A State of Trance Episode|A State of Trance Top \d+|Future Favorites Top \d+)")


def _row_type(rg: dict, default: str = "album") -> str:
    """Lower-case primary type from a MusicBrainz release-group / Deezer record_type."""
    raw = str(rg.get("primary-type") or rg.get("record_type") or default).strip().lower()
    return raw if raw in ("album", "single", "ep") else default


def _mb_rows(release_groups: list[dict], skips: set[str]) -> tuple[list[dict], list[dict]]:
    """(album rows, single+ep rows) with type + source; dedupe by rg id, newest first."""
    albums: list[dict] = []
    singles: list[dict] = []
    seen: set[str] = set()
    for rg in release_groups:
        if not isinstance(rg, dict):
            continue
        kind = _row_type(rg)
        # The secondary-type skip belongs to the ALBUM list (studio albums only, as today).
        # Singles/EPs carry "Remix"/"Soundtrack" secondary types on legitimate releases;
        # applying it there cost W&W 10 of 127 and Armin ~100 of 376 primary rows.
        if kind == "album" and any(str(s).lower() in skips for s in (rg.get("secondary-types") or [])):
            continue
        rgid = str(rg.get("id") or "").strip().lower()
        if not rgid or rgid in seen:
            continue
        title = str(rg.get("title") or "")
        if not title or _ASOT_TITLE.search(title):
            continue
        seen.add(rgid)
        date = str(rg.get("first-release-date") or "")
        row = {"mbid": rgid, "title": title, "year": date[:4] if date[:4].isdigit() else "",
               "cover": f"https://coverartarchive.org/release-group/{rgid}/front-250",
               "type": kind, "source": "musicbrainz"}
        (albums if row["type"] == "album" else singles).append(row)
    albums.sort(key=lambda a: a.get("year") or "0000", reverse=True)
    singles.sort(key=lambda a: a.get("year") or "0000", reverse=True)
    return albums, singles


def _split_dz(rows: list[dict]) -> tuple[list[dict], list[dict]]:
    """Deezer-fallback rows into (albums, singles) — same shape /artist is built from."""
    albums = [r for r in rows if isinstance(r, dict) and r.get("type") == "album"]
    singles = [r for r in rows if isinstance(r, dict) and r.get("type") in ("single", "ep")]
    return albums, singles


_REMIX_WORDS = re.compile(
    r"\b(remix|rmx|re-?mix|extended|edit|vip|bootleg|rework|dub|club|flip|refix|mashup)\b", re.I)


def _strip_tags(s: str) -> str:
    return html.unescape(re.sub(r"\s+", " ", re.sub(r"<[^>]+>", " ", s or "")).strip())


def _alias_accept(cand_artist: str, aliases: set[str], cand_title: str = "") -> bool:
    """True when a row's artist credit (or title) matches ANY alias of the requested artist."""
    cand = norm_title(cand_artist or "")
    title = norm_title(cand_title or "")
    return any(a and (a == cand or a in cand or a in title) for a in aliases)


def _remix_artist_key(cand_artist: str, aliases: set[str], requested: str) -> str:
    """Dedupe key: alias-equivalent credits collapse onto the requested artist."""
    if _alias_accept(cand_artist, aliases):
        return norm_title(requested)
    return norm_title(cand_artist)


def _remix_plain(title: str) -> str:
    """Lowercase + accent-folded, but BRACKETS KEPT.

    norm_title() drops bracketed edition notes on purpose, which is right for album matching and
    fatal for remixes: "Everlasting (Rising Star Remix)" and "Everlasting" both became
    "everlasting", so the remix was rejected as "the same track". Remix comparisons need the
    parenthetical to survive.
    """
    folded = unicodedata.normalize("NFKD", (title or "").lower())
    folded = "".join(c for c in folded if not unicodedata.combining(c))
    return re.sub(r"\s+", " ", folded).strip()


# --- /remixes v3: SoundCloud (mixlane), Beatport (browserfetch), Discogs (token) -----------
def _bp_remix_rows(html_text: str, title: str, artist: str, limit: int,
                   aliases: set[str]) -> list[dict]:
    """Beatport search rows out of the page's Next.js payload (tracks.data[]).

    The search page ships the full track objects under
    props.pageProps.dehydratedState.queries[].state.data.tracks.data: track_name, mix_name,
    artists[].artist_name, length (ms), publish_date, release.release_name / release_image_uri.
    Pure (html in, rows out), so it can be tested without the browserfetch lane.
    """
    m = re.search(r'<script id="__NEXT_DATA__" type="application/json">(.*?)</script>',
                  html_text or "", re.S)
    if not m:
        return []
    try:
        nd = json.loads(m.group(1))
    except ValueError:
        return []
    if not isinstance(nd, dict):
        return []                      # valid JSON that is not an object (audit F3)
    props = nd.get("props")
    queries = (((props if isinstance(props, dict) else {}).get("pageProps") or {})
               .get("dehydratedState") or {}).get("queries") or []
    if not isinstance(queries, list):
        return []
    tracks: list[dict] = []
    for qq in queries:
        if not isinstance(qq, dict):
            continue
        state = qq.get("state")
        data = (state.get("data") if isinstance(state, dict) else {}) or {}
        tr = data.get("tracks") if isinstance(data, dict) else None
        if isinstance(tr, dict) and isinstance(tr.get("data"), list):
            tracks.extend(t for t in tr["data"] if isinstance(t, dict))
    base = norm_title(title)
    plain_want = _remix_plain(title)
    out: list[dict] = []
    for t in tracks:
        name = str(t.get("track_name") or "").strip()
        mix = str(t.get("mix_name") or "").strip()
        if not name:
            continue
        row_title = f"{name} ({mix})" if mix and mix.lower() not in name.lower() else name
        plain_t = _remix_plain(row_title)
        if plain_t == plain_want or not _REMIX_WORDS.search(row_title):
            continue
        if base not in plain_t and not (len(base) > 8 and base[: max(8, len(base) // 2)] in plain_t):
            continue
        credits = ", ".join(str(a.get("artist_name") or "").strip()
                            for a in (t.get("artists") or []) if isinstance(a, dict))
        credits = credits.strip(", ")
        if artist and not _alias_accept(credits, aliases, row_title):
            continue
        rel = t.get("release") if isinstance(t.get("release"), dict) else {}
        tid = str(t.get("track_id") or "")
        slug = re.sub(r"[^a-z0-9]+", "-", f"{name}-{mix}".lower()).strip("-") or "x"
        cover = str(rel.get("release_image_uri") or t.get("track_image_uri") or "")
        cover = re.sub(r"/image_size/\d+x\d+/", "/image_size/500x500/", cover)
        try:
            duration_ms = int(float(t.get("length") or 0))
        except (TypeError, ValueError):
            duration_ms = 0
        row = {"title": row_title, "artist": credits or artist,
               "album": str(rel.get("release_name") or ""), "cover": cover,
               "preview": "", "durationMs": duration_ms, "deezerId": "",
               "url": f"https://www.beatport.com/track/{slug}/{tid}" if tid else "",
               "source": "beatport"}
        date = str(t.get("publish_date") or "")
        if date[:4].isdigit():
            row["year"] = date[:4]
        out.append(row)
        if len(out) >= limit:
            break
    return out


def _discogs_release_rows(rel: dict, title: str, artist: str, limit: int,
                          aliases: set[str]) -> list[dict]:
    """Variant tracks out of one Discogs release payload (tracklist)."""
    if not isinstance(rel, dict):
        return []
    rel_artists = [re.sub(r"\s*\(\d+\)$", "", str(a.get("name") or "").strip())
                   for a in (rel.get("artists") or []) if isinstance(a, dict)]
    credits = ", ".join(a for a in rel_artists if a)
    base = norm_title(title)
    plain_want = _remix_plain(title)
    cover = str(rel.get("thumb") or "")
    for img in rel.get("images") or []:
        if isinstance(img, dict) and img.get("uri"):
            if img.get("type") == "primary" or not cover:
                cover = str(img.get("uri"))
            if img.get("type") == "primary":
                break
    rid = str(rel.get("id") or "")
    out: list[dict] = []
    for tr in rel.get("tracklist") or []:
        if not isinstance(tr, dict) or tr.get("type_") != "track":
            continue
        tname = str(tr.get("title") or "").strip()
        if not tname:
            continue
        plain_t = _remix_plain(tname)
        if plain_t == plain_want or not _REMIX_WORDS.search(tname):
            continue
        if base not in plain_t and not (len(base) > 8 and base[: max(8, len(base) // 2)] in plain_t):
            continue
        t_credits = ", ".join(re.sub(r"\s*\(\d+\)$", "", str(a.get("name") or "").strip())
                              for a in (tr.get("artists") or []) if isinstance(a, dict))
        row_artist = (t_credits or credits or artist).strip(", ")
        if artist and not _alias_accept(row_artist, aliases, tname):
            continue
        mm = re.match(r"^(\d+):(\d{1,2})$", str(tr.get("duration") or "").strip())
        ms = (int(mm.group(1)) * 60 + int(mm.group(2))) * 1000 if mm else 0
        out.append({"title": tname, "artist": row_artist,
                    "album": str(rel.get("title") or ""), "cover": cover,
                    "preview": "", "durationMs": ms, "deezerId": "",
                    "url": f"https://www.discogs.com/release/{rid}" if rid else "",
                    "source": "discogs"})
        if len(out) >= limit:
            break
    return out


def _rss_text(fragment: str, tag: str) -> str:
    m = re.search(r"<%s[^>]*>(.*?)</%s>" % (tag, tag), fragment, re.S | re.I)
    if not m:
        return ""
    val = m.group(1)
    m2 = re.search(r"<!\[CDATA\[(.*?)\]\]>", val, re.S)
    if m2:
        return html.unescape(m2.group(1).strip())
    return html.unescape(re.sub(r"<[^>]+>", "", val)).strip()


def _rss_attr(fragment: str, tag: str, attr: str) -> str:
    m = re.search(r"<%s[^>]*\b%s=[\"']([^\"']+)[\"']" % (tag, attr), fragment, re.I)
    return m.group(1).strip() if m else ""


def _dur_seconds(text: str) -> int | None:
    text = (text or "").strip()
    if not text:
        return None
    if text.isdigit():
        return int(text)
    parts = text.split(":")
    try:
        nums = [int(x) for x in parts]
    except ValueError:
        return None
    secs = 0
    for n in nums:
        secs = secs * 60 + n
    return secs


def _parse_rss_items(xml_text: str, feed: dict) -> list[dict]:
    """Tolerant RSS/Atom item parse: title, audio enclosure, link, date, duration."""
    out: list[dict] = []
    parts = re.split(r"(?i)<item[\s>]", xml_text)[1:]
    closing = "</item>"
    if not parts:
        parts = re.split(r"(?i)<entry[\s>]", xml_text)[1:]
        closing = "</entry>"
    for part in parts:
        item = re.split(r"(?i)" + re.escape(closing), part)[0]
        title = _rss_text(item, "title")
        audio = _rss_attr(item, "enclosure", "url") or _rss_attr(item, "media:content", "url")
        if not title or not audio:
            continue
        link = _rss_text(item, "link") or _rss_attr(item, "link", "href")
        date = _rss_text(item, "pubDate") or _rss_text(item, "updated") or _rss_text(item, "published")
        dur = _rss_text(item, "itunes:duration")
        guid = _rss_text(item, "guid") or _rss_text(item, "id") or link or audio
        out.append({
            "id": "pod:" + hashlib.sha1(guid.encode("utf-8", "replace")).hexdigest()[:12],
            "title": title,
            "channel": feed.get("label") or feed.get("id") or "podcast",
            "url": link or audio,
            "audioUrl": audio,
            "uploadDate": date,
            "durationSec": _dur_seconds(dur),
            "source": "podcast",
            "feed": feed.get("id"),
        })
    return out


def _query_words(q: str) -> list[str]:
    """Query tokens (accent-folded, lower case) worth matching: 2+ chars."""
    return [w for w in norm_title(q or "").split() if len(w) > 1]


def _title_hits(title: str, words: list[str]) -> int:
    """How many query words appear in the TITLE as whole words (accents folded).

    The channel/show name is deliberately not searched: iTunes matches shows by name, so a show
    called 'Fuera de Tiesto' used to pull every one of its episodes in for the query 'tiesto'."""
    t = norm_title(title or "")
    if not t or not words:
        return 0
    return sum(1 for w in words if re.search(r"(?:^|\s)" + re.escape(w) + r"(?:\s|$)", t))


_NTS_EP_RE = re.compile(r"(?i)nts\.live/(?:shows/)?([A-Za-z0-9_%~.-]+)/episodes/([A-Za-z0-9_%~.-]+)")

_MIXENG_MONTHS = {m: i + 1 for i, m in enumerate(
    ("jan", "feb", "mar", "apr", "may", "jun", "jul", "aug", "sep", "oct", "nov", "dec"))}

_MIXENG_STOP = {"dj", "set", "live", "mix", "mixes", "radio", "show", "shows", "podcast", "music"}


def _nts_date(raw) -> str:
    """NTS `local_date` is '24 Mar 2026' (search) and `broadcast` is ISO (episode detail)."""
    s = str(raw or "").strip()
    if not s:
        return ""
    m = re.match(r"^(\d{1,2})\s+([A-Za-z]{3,9})\s+(\d{4})$", s)
    if m:
        mo = _MIXENG_MONTHS.get(m.group(2)[:3].lower())
        if mo:
            return "%04d-%02d-%02d" % (int(m.group(3)), mo, int(m.group(1)))
    m = re.match(r"^(\d{4})-(\d{2})-(\d{2})", s)
    return m.group(0) if m else s[:10]


def _nts_row(r: dict) -> dict | None:
    """One NTS search result / episode detail -> a mix row (episodes only; shows/tracks skipped)."""
    path = str(((r.get("article") or {}).get("path")) or "")
    title = str(r.get("title") or r.get("name") or "").strip()
    if not path or not title:
        return None
    # the episode detail payload has no `image`; its artwork sits under `media`
    img = r.get("image") if isinstance(r.get("image"), dict) else {}
    media = r.get("media") if isinstance(r.get("media"), dict) else {}
    thumb = str(img.get("medium_large") or img.get("large") or img.get("medium") or "")
    if not thumb:
        thumb = str(media.get("background_medium_large") or media.get("background_large") or "")
    audio = ""
    for src in r.get("audio_sources") or []:
        if isinstance(src, dict) and str(src.get("url") or "").startswith("http"):
            audio = str(src["url"])
            break
    tags = []
    for g in r.get("genres") or []:
        if isinstance(g, dict):
            nm = str(g.get("name") or g.get("value") or "").strip()
            if nm:
                tags.append(nm)
    return {
        # 20 chars, VID_RE-clean: mixlane needs the id to fit its filename [tag] + job map
        "id": "nts" + hashlib.sha1(path.encode("utf-8", "replace")).hexdigest()[:17],
        "title": title,
        "channel": "NTS Radio",
        "thumbnail": thumb,
        "url": "https://www.nts.live" + path,
        "audioUrl": audio,   # the SoundCloud mirror, so the row can offer Listen too
        "uploadDate": _nts_date(r.get("local_date") or r.get("broadcast") or ""),
        "tags": tags[:5],
        "source": "nts",
    }
