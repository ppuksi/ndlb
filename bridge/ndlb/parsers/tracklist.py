"""ndlb parsers/tracklist.py — moved verbatim from bridge.py at S1 (plan 1 v2)."""

from __future__ import annotations

import html
import html.parser
import re
import unicodedata


_TL1001_STOP = frozenset(
    "the of a an at live and with feat featuring van de den der in on for by to vs from pres".split())

# the timestamp alternative MUST come first: on "00:00:31 Artist - Title" the bare-number branch
# would eat "00:" and leave the rest of the clock glued to the artist (seen on ABGT descriptions)
_TRACKLINE_RE = re.compile(
    r"^\s*(?:(\d{1,2}:\d{2}(?::\d{2})?)|(\d{1,3})[.\):])\s*[-–—]?\s*(.+?)\s+[-–—]\s+(.+?)\s*$")

_TRACKLINE_SKIP = re.compile(
    r"(?i)^(?:subscribe|follow|listen|download|stream|http|www\.|tracklist|full set|out now|"
    r"available|support|enjoy|like|comment|share|patreon|spotify|apple|beatport|bandcamp|"
    r"instagram|twitter|facebook|tiktok|soundcloud|youtube)")


def _parse_tracklist(text: str, limit: int = 80) -> list[dict]:
    """Tracklist lines from a description: '01. Artist - Title', '0:00 Artist - Title', 'Artist - Title'."""
    lines: list[dict] = []
    for raw in (text or "").splitlines():
        line = raw.strip()
        if not line or len(line) > 120 or "http" in line:
            continue
        if _TRACKLINE_SKIP.match(line):
            continue
        m = _TRACKLINE_RE.match(line)
        if not m:
            continue
        stamp, num, artist, title = m.group(1), m.group(2), m.group(3).strip(), m.group(4).strip()
        if len(artist) > 60 or len(title) > 90:
            continue
        if num is None and stamp is None and len(lines) == 0 and " - " not in line:
            continue
        row: dict = {"artist": artist, "title": title}
        if num is not None:
            row["n"] = int(num)
        if stamp is not None:
            row["time"] = stamp
        lines.append(row)
        if len(lines) >= limit:
            break
    return lines


def _tl1001_words(text: str) -> list[str]:
    """Normalised matching words (lowercase, accent-folded, no stopwords / 1-char tokens)."""
    t = unicodedata.normalize("NFKD", text or "")
    t = "".join(ch for ch in t if not unicodedata.combining(ch)).lower()
    return [w for w in re.findall(r"[a-z0-9]+", t) if len(w) > 1 and w not in _TL1001_STOP]


_TL1001_ROW_SPLIT = re.compile(r'(?=<div id="tlp_\d+" class="tlpTog)')


def _tl1001_lines_from_html(html_text: str, limit: int = 120) -> list[dict]:
    """1001Tracklists HTML (phonefetch) -> the panel's line shape (n, time, artist, title, label, durationSec)."""
    lines: list[dict] = []
    for block in _TL1001_ROW_SPLIT.split(html_text)[1:]:
        num_m = re.search(r'_tracknumber_value"[^>]*>\s*(\d+)\s*<', block)
        name_m = re.search(r'<meta itemprop="name" content="([^"]*)"', block)
        art_m = re.search(r'<meta itemprop="byArtist" content="([^"]*)"', block)
        cue_m = re.search(r'id="cue_\d+"[^>]*>\s*([0-9:]+)\s*<', block)
        dur_m = re.search(r'<meta itemprop="duration" content="PT(\d+)M(\d+)S"', block)
        pub_m = re.search(r'<meta itemprop="publisher" content="([^"]*)"', block)
        if not (name_m or art_m):
            continue
        row: dict = {
            "n": int(num_m.group(1)) if num_m else len(lines) + 1,
            "artist": html.unescape(art_m.group(1)).strip() if art_m else "",
            "title": html.unescape(name_m.group(1)).strip() if name_m else "",
        }
        if not row["artist"] and " - " in row["title"]:
            row["artist"], row["title"] = (x.strip() for x in row["title"].split(" - ", 1))
        elif row["artist"] and row["title"].startswith(row["artist"] + " - "):
            row["title"] = row["title"][len(row["artist"]) + 3:].strip()
        if cue_m:
            row["time"] = cue_m.group(1)
        if dur_m:
            row["durationSec"] = int(dur_m.group(1)) * 60 + int(dur_m.group(2))
        if pub_m:
            unesc = html.unescape(pub_m.group(1))
            lab = re.search(r'trackLabel[^>]*>.*?<a[^>]*>([^<]+)</a>', unesc)
            if lab:
                row["label"] = html.unescape(lab.group(1)).strip()
        lines.append(row)
        if len(lines) >= limit:
            break
    return lines


def _tl1001_lines(payload: dict, limit: int = 120) -> list[dict]:
    """OpenAny tracklist JSON -> the panel's line shape (n, time, artist, title, label, durationSec)."""
    lines: list[dict] = []
    for t in (payload.get("tracks") or []):
        if not isinstance(t, dict):
            continue
        artist = str(t.get("artist") or "").strip()
        title = str(t.get("title") or "").strip()
        if not artist and not title:
            name = str(t.get("name") or "").strip()
            if " - " in name:
                artist, title = (x.strip() for x in name.split(" - ", 1))
        if not artist and not title:
            continue
        row: dict = {"n": int(t.get("position") or len(lines) + 1), "artist": artist, "title": title}
        if t.get("cue"):
            row["time"] = str(t.get("cue"))
        if t.get("duration_seconds"):
            try:
                row["durationSec"] = int(t.get("duration_seconds"))
            except (TypeError, ValueError):
                pass
        lab = t.get("label")
        if isinstance(lab, dict) and lab.get("name"):
            row["label"] = str(lab.get("name"))
        lines.append(row)
        if len(lines) >= limit:
            break
    return lines


def _tl_line_key(artist: str, title: str) -> str:
    """DB key for one tracklist line lookup: folded, alnum-only artist|title."""
    raw = (artist or "").strip() + "|" + (title or "").strip()
    t = unicodedata.normalize("NFKD", raw)
    t = "".join(ch for ch in t if not unicodedata.combining(ch)).lower()
    t = re.sub(r"[^a-z0-9|]+", " ", t)
    return "v1:" + re.sub(r"\s+", " ", t).strip()[:200]
