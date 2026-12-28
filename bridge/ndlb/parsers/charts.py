"""ndlb parsers/charts.py — moved verbatim from bridge.py at S1 (plan 1 v2)."""

from __future__ import annotations

import html
import html.parser
import re

from ndlb.parsers.misc import _strip_tags, norm_title


class _KworbParser(html.parser.HTMLParser):
    """Rows of kworb's Spotify chart table: Pos | ... | Artist - Title | ... | Streams ..."""

    def __init__(self) -> None:
        super().__init__()
        self.rows: list[list[str]] = []
        self._in_td = False
        self._cells: list[str] = []
        self._buf: list[str] = []

    def handle_starttag(self, tag, attrs):
        if tag == "tr":
            self._cells = []
        elif tag == "td":
            self._in_td = True
            self._buf = []

    def handle_endtag(self, tag):
        if tag == "td" and self._in_td:
            self._in_td = False
            self._cells.append(" ".join("".join(self._buf).split()))
        elif tag == "tr" and self._cells:
            self.rows.append(self._cells)

    def handle_data(self, data):
        if self._in_td:
            self._buf.append(data)


def _traxsource_tracks(html_text: str, limit: int) -> list[dict]:
    """Parse Traxsource `trk-row play-trk` blocks (Top 100 tracks / Pre-orders pages)."""
    chunks = html_text.split('<div data-trid="')[1:]
    out: list[dict] = []
    seen: set[str] = set()
    for chunk in chunks:
        m_id = re.match(r"(\d+)", chunk)
        if not m_id:
            continue
        trid = m_id.group(1)
        if 'trk-row play-trk' not in chunk[:120]:
            continue
        m_pos = re.search(r'class="tnum">(\d+)<', chunk)
        m_title = re.search(r'href="/track/\d+[^"]*">([^<]+)</a>', chunk)
        if not (m_pos and m_title):
            continue
        title = _strip_tags(m_title.group(1))
        m_ver = re.search(r'class="version">(.*?)<span class="duration">\((\d+):(\d+)\)', chunk, re.S)
        version = _strip_tags(m_ver.group(1)).rstrip("-").strip() if m_ver else ""
        dur_ms = (int(m_ver.group(2)) * 60 + int(m_ver.group(3))) * 1000 if m_ver else 0
        artists = [_strip_tags(a) for a in re.findall(r'class="com-artists"[^>]*>([^<]+)</a>', chunk)]
        artist = ", ".join(dict.fromkeys(a for a in artists if a))
        m_lab = re.search(r'class="trk-cell label">\s*<a[^>]*>([^<]+)</a>', chunk)
        label = _strip_tags(m_lab.group(1)) if m_lab else ""
        m_gen = re.search(r'class="trk-cell genre">\s*<a[^>]*>([^<]+)</a>', chunk)
        genre = _strip_tags(m_gen.group(1)) if m_gen else ""
        m_date = re.search(r'class="trk-cell r-date">([^<]+)<', chunk)
        rel_date = _strip_tags(m_date.group(1)) if m_date else ""
        m_thumb = re.search(r'class="trk-cell thumb">\s*<img src="([^"]+)"', chunk)
        thumb = m_thumb.group(1) if m_thumb else ""
        key = f"{norm_title(artist)}|{norm_title(title)}|{norm_title(version)}"
        if not artist or key in seen:
            continue
        seen.add(key)
        out.append({
            "rank": int(m_pos.group(1)),
            "title": f"{title} ({version})"
                     if version and version.lower() not in title.lower() else title,
            "artist": artist,
            "album": label or None,
            "cover": thumb or None,
            "durationMs": dur_ms or None,
            "label": label or None,
            "genreTag": genre or None,
            "releaseDate": rel_date or None,
            "trackId": trid,
            "sourceUrl": f"https://www.traxsource.com/track/{trid}",
        })
        if len(out) >= limit:
            break
    return out


_BP_TRACK_RE = re.compile(
    r'<a title="([^"]+)"[^>]*href="/track/([a-z0-9-]+)/(\d+)"[^>]*>(.*?)</a>', re.S)


def _bp_samples(html_text: str) -> dict[str, str]:
    """trackId -> Beatport 30 s preview mp3, from the rendered page's Next.js flight payload.

    The page ships the full track objects, each with `sample_url` (geo-samples...LOFI.mp3) next to
    its catalog url (`/v4/catalog/tracks/<id>/`). Those previews stream fine from anywhere (a
    Range GET answers 206 audio/mpeg), so a Beatport row needs no Deezer match to be playable.
    """
    out: dict[str, str] = {}
    pat = re.compile(
        r'"sample_url":"(https://geo-samples\.beatport\.com/track/[^"]+\.mp3)"'
        r'.{0,400}?"url":"https://api-internal\.beatportprod\.com/v4/catalog/tracks/(\d+)/"',
        re.S)
    for sample, tid in pat.findall(html_text):
        out[str(tid)] = sample
    return out


def _bp_cover(text: str) -> str:
    """Row artwork from the rendered DOM, at 500x500 instead of the thumbnail's 95x95.

    The art cell sits BEFORE the title anchor in the row, so the caller passes the region that
    ends at the anchor; the LAST image in it is this row's artwork.
    """
    hits = re.findall(r'<img[^>]+src="(https://geo-media\.beatport\.com/image_size/\d+x\d+/[^"]+)"', text)
    if not hits:
        return ""
    return re.sub(r"/image_size/\d+x\d+/", "/image_size/500x500/", hits[-1])


def _beatport_tracks(html_text: str, limit: int) -> list[dict]:
    """Parse Beatport Top-100 rendered DOM (track anchors + artist/label anchors per row)."""
    matches = list(_BP_TRACK_RE.finditer(html_text))
    samples = _bp_samples(html_text)
    out: list[dict] = []
    seen: set[str] = set()
    for idx, m in enumerate(matches):
        title = _strip_tags(m.group(1))
        slug, tid, inner = m.group(2), m.group(3), m.group(4)
        mix = ""
        mm = re.search(r'class="[^"]*MixName[^"]*">([^<]+)</span>', inner)
        if mm:
            mix = _strip_tags(mm.group(1))
        end = matches[idx + 1].start() if idx + 1 < len(matches) else m.end() + 2500
        chunk = html_text[m.end():min(end, m.end() + 4000)]
        pre = html_text[max(0, m.start() - 3000):m.start()]
        artists = re.findall(r'<a title="([^"]+)"[^>]*href="/artist/[^"]*"', chunk)
        artist = ", ".join(dict.fromkeys(_strip_tags(a) for a in artists[:4] if _strip_tags(a)))
        label = ""
        ml = re.search(r'<a title="([^"]+)"[^>]*href="/label/[^"]*"', chunk)
        if ml:
            label = _strip_tags(ml.group(1))
        full_title = f"{title} ({mix})" if mix and mix.lower() not in title.lower() else title
        key = f"{norm_title(artist)}|{norm_title(full_title)}"
        if not artist or key in seen:
            continue
        seen.add(key)
        out.append({
            "rank": idx + 1,  # page position: a dropped row leaves a visible gap
            "title": full_title,
            "artist": artist,
            "album": label or None,
            "label": label or None,
            "cover": _bp_cover(pre) or _bp_cover(chunk),
            "preview": samples.get(str(tid), ""),
            "trackId": tid,
            "sourceUrl": f"https://www.beatport.com/track/{slug}/{tid}",
        })
        if len(out) >= limit:
            break
    return out


_BP_RELEASE_RE = re.compile(
    r'<a title="([^"]+)"[^>]*href="/release/([a-z0-9-]+)/(\d+)"[^>]*>(.*?)</a>', re.S)


def _beatport_releases(html_text: str, limit: int) -> list[dict]:
    """Parse Beatport release rows (Top 100 Releases): release anchor + artist/label anchors."""
    matches = list(_BP_RELEASE_RE.finditer(html_text))
    out: list[dict] = []
    seen: set[str] = set()
    for idx, m in enumerate(matches):
        title = _strip_tags(m.group(1))
        slug, rid = m.group(2), m.group(3)
        end = matches[idx + 1].start() if idx + 1 < len(matches) else m.end() + 2500
        chunk = html_text[m.end():min(end, m.end() + 4000)]
        pre = html_text[max(0, m.start() - 3000):m.start()]
        artists = re.findall(r'<a title="([^"]+)"[^>]*href="/artist/[^"]*"', chunk)
        artist = ", ".join(dict.fromkeys(_strip_tags(a) for a in artists[:4] if _strip_tags(a)))
        ml = re.search(r'<a title="([^"]+)"[^>]*href="/label/[^"]*"', chunk)
        label = _strip_tags(ml.group(1)) if ml else ""
        key = f"{norm_title(artist)}|{norm_title(title)}"
        if not title or key in seen:
            continue
        seen.add(key)
        out.append({"rank": idx + 1, "title": title, "artist": artist,
                    "album": label or None, "label": label or None, "releaseId": rid,
                    "cover": _bp_cover(pre) or _bp_cover(chunk),
                    "sourceUrl": f"https://www.beatport.com/release/{slug}/{rid}"})
        if len(out) >= limit:
            break
    return out


def _hardstyle_com_tracks(html_text: str, limit: int) -> list[dict]:
    """Parse hardstyle.com chart rows (`div.track.listView`, Hardstyle / Hardcore Top 100).

    Rows carry rank, title (+ mix name), artists, duration, label and the site's own cover and
    30 s preview URLs (`/track_image/<uuid>/250x250/335`, `/track_preview/335/<uuid>` — the
    endpoint is audio/mpeg, served without Cloudflare).
    """
    out: list[dict] = []
    chunks = html_text.split('class="track listView')[1:]
    for chunk in chunks:
        if len(out) >= limit:
            break
        tid = re.search(r'data-track-id="([0-9a-fA-F-]{8,})"', chunk)
        if not tid:
            continue
        uid = tid.group(1)
        rank_m = re.search(r'class="number">\s*(\d+)', chunk)
        title_m = re.search(
            r'class="linkTitle trackTitle"[^>]*>\s*<span class="innerLink">(.*?)</span>', chunk, re.S)
        mix_m = re.search(r'class="linkTitle"(?![^>]*trackTitle)[^>]*>\s*([^<]+?)\s*</a>', chunk, re.S)
        art_m = re.search(r'<span class="artists">(.*?)</div>', chunk, re.S)
        artists = ""
        if art_m:
            # the anchors carry the clean name in title=... (the inner spans also hold a
            # "verified" badge, so stripping tags would leak badge text)
            names = [html.unescape(t).strip()
                     for t in re.findall(r'<a class="highlight"[^>]*title="([^"]*)"', art_m.group(1))]
            names = [n for n in dict.fromkeys(names) if n]
            artists = ", ".join(names) if names else html.unescape(
                _strip_tags(art_m.group(1))).strip()
        lab_m = re.search(r'class="link label"[^>]*title="([^"]*)"', chunk)
        url_m = re.search(r'class="linkTitle trackTitle"[^>]*href="([^"]+)"', chunk)
        dur_m = re.search(r'class="innerDuration">\s*([0-9:]+)', chunk)
        if not title_m:
            continue
        title = html.unescape(_strip_tags(title_m.group(1)))
        if not title:
            continue
        mix = html.unescape(_strip_tags(mix_m.group(1))) if mix_m else ""
        full_title = title if (not mix or mix.lower() in title.lower()) else f"{title} ({mix})"
        dur_ms = 0
        if dur_m:
            parts = [int(x) for x in dur_m.group(1).split(":") if x.isdigit()]
            for p_ in parts:
                dur_ms = dur_ms * 60 + p_
            dur_ms *= 1000
        # the image path carries the label id (`.../250x250/335`), and the preview endpoint is
        # keyed the same way: /track_preview/<labelId>/<track uuid> (needs a Range request, which
        # an <audio> element always sends)
        img_m = re.search(r'<img[^>]+src="([^"]+)"', chunk)
        cover_url = html.unescape(img_m.group(1)) if img_m else ""
        if cover_url.startswith("/"):
            cover_url = "https://hardstyle.com" + cover_url
        lab_id_m = re.search(r"/track_image/[^/]+/\d+x\d+/(\d+)", cover_url)
        lab_id = lab_id_m.group(1) if lab_id_m else "335"
        row = {
            "rank": int(rank_m.group(1)) if rank_m else len(out) + 1,
            "title": full_title,
            "artist": artists,
            "album": html.unescape(lab_m.group(1)) if lab_m else "",
            "label": html.unescape(lab_m.group(1)) if lab_m else "",
            "cover": cover_url or f"https://hardstyle.com/track_image/{uid}/250x250/335",
            "preview": f"https://hardstyle.com/track_preview/{lab_id}/{uid}",
            "durationMs": dur_ms,
            "trackId": uid,
            "sourceUrl": ("https://hardstyle.com" + url_m.group(1)) if url_m else "",
            "source": "hardstyle-com",
        }
        out.append(row)
    return out
