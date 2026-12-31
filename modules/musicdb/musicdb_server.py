#!/usr/bin/env python3
"""musicdb — the local artist data store (default :8691).

A small SQLite store + background worker + HTTP API that answers the shapes the
The ndlb clients consume the bridge (:8687), so the bridge
becomes a thin reader with musicdb as its primary source and the old per-request
code as fallback.

Enrichment rules (identity resolution, discography typing, ASOT filtering, remix
merging, Kiwix bio lookup, artist alias matching) are NOT re-implemented here:
`bridge_lib.py` is a pinned copy of the audited bridge.py and this server calls
its functions. The DB layer, the paced queue and the HTTP surface are new.

Jobs (fetch_queue.kind): artist | resolve | top_songs | remixes | tag | search | mixes
"""
import hmac
import html as html_lib
import json
import math
import xml.etree.ElementTree as ET
import logging
import os
import re
import sqlite3
import sys
import threading
import time
import traceback
import urllib.parse
import urllib.request
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from collections import defaultdict

HERE = os.path.dirname(os.path.abspath(__file__))
BASE = os.environ.get("MUSICDB_HOME", "/srv/musicdb")
STATE_DIR = os.environ.get("MUSICDB_STATE_DIR", os.path.join(BASE, "state"))
os.environ["STATE_DIR"] = STATE_DIR          # bridge_lib reads this at import
os.environ.setdefault("MB_MIN_INTERVAL", "1.5")
DB_PATH = os.environ.get("MUSICDB_DB", os.path.join(BASE, "music.db"))
SCHEMA_PATH = os.environ.get("MUSICDB_SCHEMA", os.path.join(HERE, "schema.sql"))
TOKEN_PATH = os.environ.get("MUSICDB_TOKEN_FILE", "/etc/musicdb/token")
PORT = int(os.environ.get("MUSICDB_PORT", "8691"))
VERSION = 4
SERVICE_VERSION = "1.4.2"

OWNED_SYNC_INTERVAL = float(os.environ.get("MUSICDB_OWNED_SYNC_INTERVAL", "600"))
BATCH = int(os.environ.get("MUSICDB_BATCH", "3"))
TICK = float(os.environ.get("MUSICDB_TICK", "2.0"))
# nightly maintenance: re-enrich stale artists, drop persistent failures, prune old logs/caches
NIGHTLY_INTERVAL = float(os.environ.get("MUSICDB_NIGHTLY_INTERVAL", str(24 * 3600)))
REENRICH_AGE = float(os.environ.get("MUSICDB_REENRICH_AGE", str(90 * 86400)))
REENRICH_CAP = int(os.environ.get("MUSICDB_REENRICH_CAP", "200"))
LOG_KEEP = float(os.environ.get("MUSICDB_LOG_KEEP", str(7 * 86400)))
GIVE_UP_ATTEMPTS = int(os.environ.get("MUSICDB_GIVE_UP_ATTEMPTS", "8"))
WARM_TTL = float(os.environ.get("MUSICDB_WARM_TTL", str(90 * 86400)))
WARM_MISS_TTL = float(os.environ.get("MUSICDB_WARM_MISS_TTL", str(180 * 86400)))
CHART_INTERVAL = float(os.environ.get("MUSICDB_CHART_INTERVAL", str(12 * 3600)))
CHART_HISTORY_KEEP = float(os.environ.get("MUSICDB_CHART_HISTORY_KEEP", str(400 * 86400)))
FEED_INTERVAL = float(os.environ.get("MUSICDB_FEED_INTERVAL", str(12 * 3600)))
CHART_SOURCES = {
    "hardstyle.com": {
        "hardstyle": "https://hardstyle.com/en/charts?genre=hardstyle",
        "hardcore": "https://hardstyle.com/en/charts?genre=hardcore",
    },
    # hdrr.info: Astro SSR HTML (NOT JSON); different population from hardstyle.com
    "hdrr.info": {
        "hardstyle": "https://www.hdrr.info/hardstyle-top-100",
        "hardcore": "https://www.hdrr.info/hardcore-top-100",
        "hardtechno": "https://www.hdrr.info/hard-techno-top-100",
    },
}
FEED_SOURCES = {
    "hdrr.info": "https://www.hdrr.info/feed.xml",
}
CHART_UA = ("Mozilla/5.0 (X11; Linux x86_64) AppleWebKit/537.36 (KHTML, like Gecko) "
            "Chrome/131 Safari/537.36")

# payload freshness (seconds) -- TTLs mirror the bridge's own caches
KV_TTL = {
    "search": float(os.environ.get("MUSICDB_SEARCH_TTL", "3600")),
    "genre": float(os.environ.get("MUSICDB_GENRE_TTL", "3600")),
    # Vera Q4.1 TTL table: MB-bound payloads get the longest TTL the feature tolerates
    "top_songs": float(os.environ.get("MUSICDB_TOPSONGS_TTL", str(7 * 86400))),
    "remixes": float(os.environ.get("MUSICDB_REMIXES_TTL", str(14 * 86400))),
    "mixes": float(os.environ.get("MUSICDB_MIXES_TTL", str(7 * 86400))),
    "album": float(os.environ.get("MUSICDB_ALBUM_TTL", str(30 * 86400))),
    "warm": WARM_TTL,
    "deezer_related": float(os.environ.get("MUSICDB_DEEZER_RELATED_TTL", str(30 * 86400))),
    "deezer_id": float(os.environ.get("MUSICDB_DEEZER_ID_TTL", str(30 * 86400))),
    "resolve_fallback": float(os.environ.get("MUSICDB_RESOLVE_FALLBACK_TTL", str(7 * 86400))),
}
EMPTY_TTL = 300.0          # an empty upstream answer is never treated as final for long

sys.path.insert(0, HERE)
import bridge_lib as bl  # noqa: E402  pinned copy of bridge.py (rules live there)
import discover_engine as de  # noqa: E402  pure-stdlib scoring module (v3)

logging.basicConfig(level=os.environ.get("LOG_LEVEL", "INFO"),
                    format="%(asctime)s %(levelname)s %(name)s: %(message)s")
log = logging.getLogger("musicdb")

_TLS = threading.local()
DB_LOCK = threading.Lock()
WORKER = {"busy": False, "last_tick": 0.0, "last_ok": None, "last_err": None, "current": None}
LAST_SYNC = [0.0]
LAST_NIGHTLY = [0.0]
LAST_CHART = [0.0]
LAST_FEED = [0.0]
NIGHTLY = {"last_at": 0.0, "last_detail": None}

ARTIST_JOB_PRIORITY = {"owned": 4, "on_demand": 8}
ALLOWED_KINDS = ("artist", "resolve", "top_songs", "remixes", "tag", "search", "mixes",
                 "album", "warm", "chart", "deezer_related", "similar_build", "artist_stat",
                 "feed", "lb_similar")


# --- pacing: one MusicBrainz clock in this process ------------------------------------------
def _mb_albums_paced(mbid):
    """catalogue_overlap()'s album set, on the shared _mb_get pacing clock (1 clock, not 2)."""
    payload = bl._mb_get("release-group", {"artist": mbid, "type": "album", "limit": "100"})
    return {bl.norm_title(str(g.get("title") or "")) for g in payload.get("release-groups") or []
            if isinstance(g, dict) and g.get("primary-type") == "Album" and g.get("title")}


bl.musicbrainz_albums = _mb_albums_paced

# MusicBrainz also throws the occasional bare HTTP 500 (seen live 2026-12-19 13:28 during the W&W
# re-enrich); the bridge's _mb_get retries 429/502/503/504 only. One extra retry here, same clock.
_bl_mb_get = bl._mb_get
MB_SLOW_UNTIL = [0.0]          # set when MusicBrainz answers 429/503 after its own retries
MB_SLOW_EXTRA = float(os.environ.get("MUSICDB_MB_SLOW_EXTRA", "1.5"))
MB_SLOW_FOR = float(os.environ.get("MUSICDB_MB_SLOW_FOR", "120"))


def _mb_get_retry(path, params):
    import urllib.error
    if time.time() < MB_SLOW_UNTIL[0]:
        # musicdb and the bridge share one public egress IP; when MB throttles us (503/429 after
        # its own retries) the worker backs off on top of the 1.5 s clock for a while
        time.sleep(MB_SLOW_EXTRA)
    try:
        return _bl_mb_get(path, params)
    except urllib.error.HTTPError as exc:
        if exc.code == 500:
            time.sleep(3.0)
            return _bl_mb_get(path, params)
        if exc.code in (429, 503):
            MB_SLOW_UNTIL[0] = time.time() + MB_SLOW_FOR
        raise


bl._mb_get = _mb_get_retry


# --- SQLite ----------------------------------------------------------------------------------
def db():
    conn = getattr(_TLS, "conn", None)
    if conn is None:
        conn = sqlite3.connect(DB_PATH, timeout=15)
        conn.row_factory = sqlite3.Row
        conn.execute("PRAGMA journal_mode=WAL")
        conn.execute("PRAGMA busy_timeout=5000")
        conn.execute("PRAGMA synchronous=NORMAL")
        _TLS.conn = conn
    return conn


def _ensure_composite_rg(conn):
    """v1 -> v2: release_group PK (mbid) -> (artist_mbid, mbid); a collab release group is
    credited to both artists and a single-column PK let a co-artist's job steal the row."""
    info = conn.execute("PRAGMA table_info(release_group)").fetchall()
    if sum(1 for row in info if row[5]) >= 2:
        return
    conn.executescript(
        "ALTER TABLE release_group RENAME TO release_group_old;"
        "CREATE TABLE release_group ("
        "  mbid TEXT NOT NULL, artist_mbid TEXT NOT NULL, title TEXT NOT NULL, type TEXT,"
        "  secondary_types TEXT, first_release TEXT, cover_url TEXT, deezer_id TEXT,"
        "  itunes_id TEXT, source TEXT, native_id TEXT, PRIMARY KEY (artist_mbid, mbid));"
        "INSERT OR REPLACE INTO release_group SELECT mbid,artist_mbid,title,type,secondary_types,"
        "  first_release,cover_url,deezer_id,itunes_id,source,native_id FROM release_group_old;"
        "DROP TABLE release_group_old;"
        "CREATE INDEX IF NOT EXISTS rg_artist ON release_group(artist_mbid, type, first_release);")
    conn.commit()


def _ensure_v3(conn):
    """v2 -> v3: discovery graph tables. Additive only, same style as _ensure_composite_rg."""
    conn.executescript(
        "CREATE TABLE IF NOT EXISTS artist_edge ("
        "  a_mbid TEXT, b_mbid TEXT, b_name TEXT, b_nb_fan INTEGER,"
        "  kind TEXT, rank INTEGER, weight REAL, meta TEXT, fetched_at REAL,"
        "  PRIMARY KEY (a_mbid, kind, b_mbid));"
        "CREATE INDEX IF NOT EXISTS edge_b ON artist_edge(b_mbid, kind);"
        "CREATE TABLE IF NOT EXISTS similar ("
        "  seed_mbid TEXT, other_mbid TEXT, score REAL, tier TEXT, components TEXT,"
        "  computed_at REAL, PRIMARY KEY (seed_mbid, other_mbid));"
        "CREATE TABLE IF NOT EXISTS artist_stat ("
        "  day TEXT, mbid TEXT, nb_fan INTEGER, releases INTEGER, plays INTEGER,"
        "  PRIMARY KEY (day, mbid));"
        "CREATE TABLE IF NOT EXISTS release_label ("
        "  rg_mbid TEXT, label TEXT, release_mbid TEXT, PRIMARY KEY (rg_mbid, label));")
    conn.commit()


def _ensure_v4(conn):
    """v3 -> v4 (Vera Q3/Q6): chart_history, feed_item, artist.deezer_id, artist.bio_fetched_at."""
    cols = {r[1] for r in conn.execute("PRAGMA table_info(artist)")}
    if "deezer_id" not in cols:
        conn.execute("ALTER TABLE artist ADD COLUMN deezer_id TEXT")
    if "bio_fetched_at" not in cols:
        conn.execute("ALTER TABLE artist ADD COLUMN bio_fetched_at REAL")
    conn.executescript(
        "CREATE TABLE IF NOT EXISTS chart_history ("
        "  source TEXT NOT NULL, chart TEXT NOT NULL, day TEXT NOT NULL, rank INTEGER NOT NULL,"
        "  track_id TEXT, title TEXT, mix TEXT, artist TEXT, label TEXT, duration TEXT,"
        "  last_week TEXT, peak TEXT, weeks INTEGER, url TEXT, cover_url TEXT, fetched_at REAL,"
        "  PRIMARY KEY (source, chart, day, rank));"
        "CREATE INDEX IF NOT EXISTS chart_history_day ON chart_history(source, chart, day);"
        "CREATE TABLE IF NOT EXISTS feed_item ("
        "  source TEXT NOT NULL, link TEXT NOT NULL, title TEXT, artist TEXT, genre TEXT,"
        "  published_at TEXT, fetched_at REAL, PRIMARY KEY (source, link));")
    conn.commit()


def init_db():
    os.makedirs(os.path.dirname(DB_PATH) or ".", exist_ok=True)
    os.makedirs(STATE_DIR, exist_ok=True)
    conn = sqlite3.connect(DB_PATH, timeout=15)
    with open(SCHEMA_PATH, "r", encoding="utf-8") as fh:
        conn.executescript(fh.read())
    _ensure_composite_rg(conn)
    _ensure_v3(conn)
    _ensure_v4(conn)
    conn.execute("INSERT OR REPLACE INTO meta(key,value) VALUES('schema_version',?)", (str(VERSION),))
    conn.commit()
    conn.close()


def meta_get(conn, key, default=None):
    row = conn.execute("SELECT value FROM meta WHERE key=?", (key,)).fetchone()
    return row["value"] if row else default


def meta_set(conn, key, value):
    conn.execute("INSERT OR REPLACE INTO meta(key,value) VALUES(?,?)", (key, str(value)))


def enqueue(conn, kind, key, priority=5, reset=False):
    now = time.time()
    if reset:
        conn.execute(
            "INSERT INTO fetch_queue(kind,key,priority,attempts,queued_at) VALUES(?,?,?,0,?) "
            "ON CONFLICT(kind,key) DO UPDATE SET priority=MAX(fetch_queue.priority, excluded.priority), "
            "next_attempt_at=NULL",
            (kind, str(key), int(priority), now))
    else:
        conn.execute(
            "INSERT INTO fetch_queue(kind,key,priority,attempts,queued_at) VALUES(?,?,?,0,?) "
            "ON CONFLICT(kind,key) DO UPDATE SET priority=MAX(fetch_queue.priority, excluded.priority)",
            (kind, str(key), int(priority), now))
    conn.commit()


def _feed_key_fresh(conn, kind, key):
    """True when a BATCH feed key is already satisfied and must not be queued again.

    Cost guard 2026-12-19: the daily Lidarr feed re-sent all 796 mbids and every chart snapshot
    re-sent 1,153 names; without this the worker would re-enrich fresh artists every day and
    churn 1,152 warm rows per snapshot.
    """
    now = time.time()
    if kind == "artist":
        k = str(key).strip().lower()
        row = conn.execute("SELECT enriched_at FROM artist WHERE mbid=?", (k,)).fetchone()
        if row is not None and row["enriched_at"] and float(row["enriched_at"]) > now - REENRICH_AGE:
            return True
        if conn.execute("SELECT 1 FROM fetch_queue WHERE kind='artist' AND key=?", (k,)).fetchone():
            return True
    elif kind == "warm":
        row = conn.execute("SELECT payload,cached_at FROM kv_cache WHERE kind='warm' AND key=?",
                           (str(key).strip().lower(),)).fetchone()
        if row is not None:
            try:
                is_miss = not (json.loads(row["payload"]) or {}).get("mbid")
            except ValueError:
                is_miss = False
            ttl = WARM_MISS_TTL if is_miss else WARM_TTL
            if float(row["cached_at"]) > now - ttl:
                return True
    return False


def kv_put(conn, kind, key, payload):
    conn.execute("INSERT OR REPLACE INTO kv_cache(kind,key,payload,cached_at) VALUES(?,?,?,?)",
                 (kind, str(key), json.dumps(payload), time.time()))
    conn.commit()


def kv_get(conn, kind, key, is_empty=None):
    row = conn.execute("SELECT payload,cached_at FROM kv_cache WHERE kind=? AND key=?",
                       (kind, str(key))).fetchone()
    if not row:
        return None
    ttl = KV_TTL.get(kind, 3600.0)
    try:
        payload = json.loads(row["payload"])
    except ValueError:
        return None
    if is_empty is not None and is_empty(payload):
        ttl = min(ttl, EMPTY_TTL)
    if kind == "warm":
        # a miss (mbid "") is a different kind of answer from a hit: keep it longer (180 d)
        try:
            if not payload.get("mbid"):
                ttl = max(ttl, WARM_MISS_TTL)
        except AttributeError:
            pass
    if time.time() - float(row["cached_at"]) > ttl:
        return None
    return payload


def wlog(conn, kind, key, ok, detail=""):
    conn.execute("INSERT INTO worker_log(at,kind,key,ok,detail) VALUES(?,?,?,?,?)",
                 (time.time(), kind, str(key), 1 if ok else 0, str(detail)[:400]))
    conn.commit()


# --- owned snapshot helpers -------------------------------------------------------------------
def owned_index(conn):
    by_mbid, by_name = {}, {}
    for r in conn.execute("SELECT navidrome_id,name,mbid,album_count FROM owned_artist"):
        e = {"id": r["navidrome_id"], "name": r["name"] or "",
             "albumCount": int(r["album_count"] or 0)}
        mbid = (r["mbid"] or "").strip().lower()
        if mbid and bl._is_mbid(mbid):
            by_mbid[mbid] = e
        nm = (r["name"] or "").strip().lower()
        if nm and (nm not in by_name or e["albumCount"] > by_name[nm]["albumCount"]):
            by_name[nm] = e
    return {"byMbid": by_mbid, "byName": by_name}


def owned_albums_for(conn, nd_artist_id):
    titles, mbids = {}, {}
    for r in conn.execute("SELECT navidrome_album_id,title,title_norm,mbid FROM owned_album "
                          "WHERE navidrome_artist_id=?", (nd_artist_id,)):
        tn = r["title_norm"] or bl.norm_title(r["title"] or "")
        if tn:
            titles.setdefault(tn, r["navidrome_album_id"])
        am = (r["mbid"] or "").strip().lower()
        if am:
            mbids.setdefault(am, r["navidrome_album_id"])
    return titles, mbids


def owned_sync():
    """Refresh owned_artist / owned_album from Navidrome (one getArtists + one album listing)."""
    body = bl.subsonic("getArtists")
    artists = []
    for idx in ((body.get("artists") or {}).get("index") or []):
        for a in idx.get("artist") or []:
            if isinstance(a, dict) and a.get("id"):
                artists.append((str(a["id"]), str(a.get("name") or ""),
                                str(a.get("musicBrainzId") or "").strip().lower(),
                                int(a.get("albumCount") or 0)))
    albums = []
    offset = 0
    while offset < 100000:
        page = bl.subsonic("getAlbumList2", type="alphabeticalByName", size=500, offset=offset)
        rows = (page.get("albumList2") or {}).get("album") or []
        for al in rows:
            if not isinstance(al, dict) or not al.get("id"):
                continue
            name = str(al.get("name") or "")
            albums.append((str(al["id"]), str(al.get("artistId") or ""), str(al.get("artist") or ""),
                           name, bl.norm_title(name), int(al.get("year") or 0) or None,
                           int(al.get("songCount") or 0), int(al.get("duration") or 0),
                           str(al.get("musicBrainzId") or "").strip().lower()))
        offset += 500
        if len(rows) < 500:
            break
    conn = db()
    with DB_LOCK:
        conn.execute("DELETE FROM owned_artist")
        conn.execute("DELETE FROM owned_album")
        conn.executemany("INSERT OR REPLACE INTO owned_artist VALUES(?,?,?,?)", artists)
        conn.executemany("INSERT OR REPLACE INTO owned_album VALUES(?,?,?,?,?,?,?,?,?)", albums)
        meta_set(conn, "owned_synced_at", time.time())
        conn.commit()
    known = {r["navidrome_id"] for r in conn.execute("SELECT navidrome_id FROM artist_resolve")}
    for aid, _name, _mbid, _cnt in artists:
        if aid not in known:
            enqueue(conn, "resolve", aid, priority=3)
    LAST_SYNC[0] = time.time()
    log.info("owned sync: %d artists, %d albums", len(artists), len(albums))
    return len(artists), len(albums)


# --- worker jobs ------------------------------------------------------------------------------
def _split_artist_credits(rels):
    links, seen_types = [], set()
    for rel in rels or []:
        if not isinstance(rel, dict):
            continue
        url_obj = rel.get("url")
        url = url_obj.get("resource") if isinstance(url_obj, dict) else None
        rtype = rel.get("type")
        if not (isinstance(url, str) and url.startswith("http") and isinstance(rtype, str)):
            continue
        key = rtype.lower()
        if key in seen_types and key not in ("wikipedia",):
            continue
        seen_types.add(key)
        links.append({"type": rtype, "url": url})
    return links


def job_resolve(conn, nd_id):
    name, tagged, owned_titles, raw = bl._library_artist(nd_id)
    # strict: a MusicBrainz 503 must FAIL the job (queue backoff retries it) instead of being
    # stored as a permanent "no match" — that is how a transient outage used to kill a credit.
    scored = bl._library_candidates(name, tagged, owned_titles, strict=True)
    winner = bl._library_pick(scored)
    method = ""
    if winner is None and scored and all(int(c.get("albumsInCommon") or 0) == 0 for c in scored):
        w = bl._library_evidence_pick(scored, name, raw)
        if w is not None:
            winner = w
            method = "evidence"
    cands_field = ("mbid", "name", "disambiguation", "type", "country", "score", "albumsInCommon")
    if winner is not None:
        mbid = str(winner.get("mbid") or "").lower()
        method = method or str(winner.get("resolvedBy") or "library-name")
        confidence = ("high" if int(winner.get("albumsInCommon") or 0) > 0
                      else ("medium" if method == "evidence" else "low"))
        cands = []
    else:
        mbid, confidence = "", "none"
        cands = [{k: c.get(k, "") for k in cands_field} for c in scored]
    conn.execute("INSERT OR REPLACE INTO artist_resolve(navidrome_id,mbid,method,confidence,"
                 "candidates,decided_at) VALUES(?,?,?,?,?,?)",
                 (nd_id, mbid, method, confidence, json.dumps(cands), time.time()))
    conn.commit()
    if mbid:
        enqueue(conn, "artist", mbid, priority=6)
    return f"resolved={bool(mbid)} mbid={mbid or '-'} by={method or '-'} cands={len(scored)}"


def job_artist(conn, mbid):
    # artist-rels folded into the ONE existing artist call (Vera Q6 #10: 0 extra MB calls; a
    # second MB caller would only burn the shared 1.5 s egress clock)
    artist = bl._mb_get(f"artist/{mbid}", {"inc": "url-rels+tags+genres+aliases+artist-rels"})
    name = str(artist.get("name") or "")
    if not name:
        raise RuntimeError(f"MusicBrainz has no artist {mbid}")
    links = _split_artist_credits(artist.get("relations"))
    tags_raw = [t for t in artist.get("tags") or [] if isinstance(t, dict) and t.get("name")]
    tags_raw.sort(key=lambda x: int(x.get("count") or 0), reverse=True)
    tags = [{"tag": str(t["name"]), "count": int(t.get("count") or 0)} for t in tags_raw]
    genres = [str(g.get("name")) for g in artist.get("genres") or []
              if isinstance(g, dict) and g.get("name")][:4]
    aliases = [str(a.get("name")) for a in artist.get("aliases") or []
               if isinstance(a, dict) and a.get("name")]
    life = artist.get("life-span") if isinstance(artist.get("life-span"), dict) else {}
    area = artist.get("area") if isinstance(artist.get("area"), dict) else {}
    country = str(artist.get("country") or "")
    area_name = str(area.get("name") or "")
    prev_bio = conn.execute("SELECT bio FROM artist WHERE mbid=?", (mbid,)).fetchone()
    bio_new = False
    if prev_bio is not None and prev_bio["bio"]:
        bio = None      # Vera Q4.1: a stored bio is never re-fetched (saves 1-2 HTTP calls)
    else:
        try:
            bio = bl._artist_bio(mbid, links, name, country, area_name)
            bio_new = bool(bio)
        except Exception as exc:  # noqa: BLE001 - a missing bio never fails the card
            log.warning("bio lookup failed for %s: %s", mbid, exc)
            bio = None
    try:
        image = bl._deezer_artist_image(name)
    except Exception:  # noqa: BLE001
        image = None
    popularity = None
    dzid_found = ""
    try:
        for rel in artist.get("relations") or []:
            if not isinstance(rel, dict):
                continue
            url_obj = rel.get("url") if isinstance(rel.get("url"), dict) else {}
            url = url_obj.get("resource")
            m = re.search(r"deezer\.com/artist/(\d+)", url) if isinstance(url, str) else None
            if m:
                dzid_found = m.group(1)
                dz = bl._deezer_get(f"/artist/{m.group(1)}")
                if isinstance(dz, dict) and dz.get("nb_fan") is not None:
                    popularity = int(dz.get("nb_fan") or 0)
                break
    except Exception as exc:  # noqa: BLE001 - popularity is a nicety, never a failure
        log.debug("popularity lookup failed for %s: %s", mbid, exc)
    skips = {"live", "compilation", "demo", "soundtrack", "remix", "dj-mix", "mixtape/street",
             "spokenword", "interview", "audiobook"}
    albums, singles, partial, source = [], [], False, "musicbrainz"
    sec: dict[str, list[str]] = {}
    try:
        groups = bl._mb_browse_release_groups(mbid, "album", 5, skips)
        groups += bl._mb_browse_release_groups(mbid, "single", 4, set())
        groups += bl._mb_browse_release_groups(mbid, "ep", 1, set())
        for g in groups:
            gid = str(g.get("id") or "").lower()
            if gid and g.get("secondary-types"):
                sec[gid] = [str(s) for s in g.get("secondary-types") or []]
        albums, singles = bl._mb_rows(groups, skips)
        if not (albums or singles):
            partial = True
    except Exception as exc:  # noqa: BLE001 - discography is optional for the card, not for the row
        log.warning("release-group lookup failed for %s: %s", mbid, exc)
        partial = True
    if partial or not (albums or singles):
        try:
            dz = bl._deezer_artist_albums(name, mbid)
        except Exception:  # noqa: BLE001
            dz = []
        if dz:
            albums, singles = bl._split_dz(dz)
            source, partial = "deezer", False
        else:
            source = "none"
    prev = conn.execute("SELECT * FROM artist WHERE mbid=?", (mbid,)).fetchone()
    fields = {
        "name": name, "sort_name": str(artist.get("sort-name") or ""),
        "disambiguation": str(artist.get("disambiguation") or ""),
        "type": str(artist.get("type") or ""), "gender": str(artist.get("gender") or ""),
        "country": country, "area": area_name,
        "begin_date": str(life.get("begin") or ""), "end_date": str(life.get("end") or ""),
        "ended": 1 if life.get("ended") else 0,
        "tags": json.dumps(tags), "genres": json.dumps(genres),
        "links": json.dumps(links),
        "bio": bio or (prev["bio"] if prev is not None and prev["bio"] else None),
        "image_url": image or (prev["image_url"] if prev is not None else None),
        "popularity": popularity if popularity is not None else (prev["popularity"] if prev is not None else None),
        "mb_score": None,
    }
    if not (albums or singles):
        # A failed/empty discography is recorded as an attempt, never as a good row.
        conn.execute("INSERT INTO artist(mbid,name,sort_name,disambiguation,type,gender,country,area,"
                     "begin_date,end_date,ended,tags,genres,bio,image_url,links,last_attempt_at,"
                     "attempt_error) VALUES(?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?) "
                     "ON CONFLICT(mbid) DO UPDATE SET last_attempt_at=excluded.last_attempt_at, "
                     "attempt_error=excluded.attempt_error",
                     (mbid, fields["name"], fields["sort_name"], fields["disambiguation"],
                      fields["type"], fields["gender"], fields["country"], fields["area"],
                      fields["begin_date"], fields["end_date"], fields["ended"], fields["tags"],
                      fields["genres"], fields["bio"], fields["image_url"], fields["links"],
                      time.time(), "empty discography (musicbrainz and deezer)"))
        conn.commit()
        raise RuntimeError("empty discography from musicbrainz and deezer")
    now = time.time()
    conn.execute(
        "INSERT INTO artist(mbid,name,sort_name,disambiguation,type,gender,country,area,begin_date,"
        "end_date,ended,tags,genres,bio,image_url,links,popularity,enriched_at,last_attempt_at,"
        "attempt_error) "
        "VALUES(?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?) "
        "ON CONFLICT(mbid) DO UPDATE SET name=excluded.name, sort_name=excluded.sort_name, "
        "disambiguation=excluded.disambiguation, type=excluded.type, gender=excluded.gender, "
        "country=excluded.country, area=excluded.area, begin_date=excluded.begin_date, "
        "end_date=excluded.end_date, ended=excluded.ended, tags=excluded.tags, "
        "genres=excluded.genres, "
        "bio=CASE WHEN excluded.bio IS NOT NULL AND excluded.bio<>'' THEN excluded.bio ELSE artist.bio END, "
        "image_url=COALESCE(excluded.image_url, artist.image_url), links=excluded.links, "
        "popularity=COALESCE(excluded.popularity, artist.popularity), "
        "enriched_at=excluded.enriched_at, last_attempt_at=excluded.last_attempt_at, "
        "attempt_error=NULL",
        (mbid, fields["name"], fields["sort_name"], fields["disambiguation"], fields["type"],
         fields["gender"], fields["country"], fields["area"], fields["begin_date"],
         fields["end_date"], fields["ended"], fields["tags"], fields["genres"], fields["bio"],
         fields["image_url"], fields["links"], fields["popularity"], now, now, None))
    conn.execute("DELETE FROM artist_alias WHERE mbid=?", (mbid,))
    conn.executemany("INSERT OR IGNORE INTO artist_alias(mbid,alias,locale) VALUES(?,?,?)",
                     [(mbid, name, ""), (mbid, fields["sort_name"], "")]
                     + [(mbid, a, "") for a in aliases])
    conn.execute("DELETE FROM artist_tag WHERE mbid=?", (mbid,))
    conn.executemany("INSERT OR REPLACE INTO artist_tag(mbid,tag,count) VALUES(?,?,?)",
                     [(mbid, t["tag"], t["count"]) for t in tags])
    conn.execute("DELETE FROM release_group WHERE artist_mbid=?", (mbid,))
    for row in list(albums) + list(singles):
        rgid = str(row.get("mbid") or "").lower()
        if not rgid:
            rgid = "dz:" + bl.norm_title(str(row.get("title") or ""))
        st = sec.get(rgid)
        conn.execute(
            "INSERT OR REPLACE INTO release_group(mbid,artist_mbid,title,type,secondary_types,"
            "first_release,cover_url,source,native_id) VALUES(?,?,?,?,?,?,?,?,?)",
            (rgid, mbid, str(row.get("title") or ""), str(row.get("type") or "album"),
             json.dumps(st) if st else None, str(row.get("year") or ""),
             str(row.get("cover") or ""), str(row.get("source") or source), None))
    if dzid_found:
        conn.execute("UPDATE artist SET deezer_id=? WHERE mbid=?", (dzid_found, mbid))
    if bio_new:
        conn.execute("UPDATE artist SET bio_fetched_at=? WHERE mbid=?", (now, mbid))
    # artist-rels (band membership / collaboration) -> artist_edge, from the SAME MB response
    try:
        rel_rows, ridx = [], 0
        for rel in artist.get("relations") or []:
            if not isinstance(rel, dict):
                continue
            rtype = str(rel.get("type") or "").lower()
            if rtype not in ("member of band", "collaboration", "founder", "subgroup"):
                continue
            other = rel.get("artist") if isinstance(rel.get("artist"), dict) else {}
            oid = str(other.get("id") or "").lower()
            if not oid or oid == mbid:
                continue
            ridx += 1
            kind = "member_of" if rtype in ("member of band", "founder") else "collab"
            rel_rows.append((mbid, kind, oid, str(other.get("name") or ""), ridx, 1.0,
                             json.dumps({"rel": rtype, "direction": rel.get("direction") or "",
                                         "begin": rel.get("begin") or "",
                                         "end": rel.get("end") or "",
                                         "attributes": rel.get("attributes") or []}), now))
        if rel_rows:
            conn.execute("DELETE FROM artist_edge WHERE a_mbid=? AND kind IN ('member_of','collab')",
                         (mbid,))
            conn.executemany("INSERT OR REPLACE INTO artist_edge"
                             "(a_mbid,kind,b_mbid,b_name,rank,weight,meta,fetched_at) "
                             "VALUES(?,?,?,?,?,?,?,?)", rel_rows)
    except Exception as exc:  # noqa: BLE001 - rels are a nicety, never fail the enrich
        log.debug("artist-rels edges failed for %s: %s", mbid, exc)
    conn.commit()
    # follow-ups: top_songs is cheap (one Deezer call) and stays auto; mixes is EXPENSIVE
    # (mixlane yt-dlp search, 30-75 s per artist) and is now ON-DEMAND only: the bridge
    # /mixes and /lib-mixes routes enqueue it when someone actually opens the artist.
    # (measured cost guard 2026-12-19: 289 auto mixes jobs were queued from 293 artist jobs)
    enqueue(conn, "top_songs", mbid, priority=4)
    return f"albums={len(albums)} singles={len(singles)} source={source} bio={'yes' if fields['bio'] else 'no'}"


def _artist_name_for(conn, mbid):
    row = conn.execute("SELECT name FROM artist WHERE mbid=?", (mbid,)).fetchone()
    if row and row["name"]:
        return str(row["name"])
    idx = owned_index(conn)
    e = idx["byMbid"].get(mbid)
    return e["name"] if e else ""


def job_top_songs(conn, key):
    key = str(key)
    if key.startswith("name:"):
        mbid, name = None, key[5:].strip()
    else:
        mbid, name = key.strip().lower(), _artist_name_for(conn, key.strip().lower())
        if not name:
            raise RuntimeError(f"no artist name known for {mbid}")
    try:
        tracks, _cached, deezer_id, matched = bl._top_songs_tracks(name, mbid or None, force=True)
    except bl.BridgeError as exc:
        # a permanently trackless Deezer identity is an empty ANSWER, not a failed job: cache
        # the empty payload (EMPTY_TTL 300 s) instead of re-enqueuing on every request
        # (audit correction 2 - observed 'Bare', 'Barack Obama', 'Adam Nickey' retried 3x in 5 min)
        if "no top tracks" in str(exc).lower():
            kv_put(conn, "top_songs", key, {
                "artist": {"name": name, "mbid": mbid or "", "deezerArtistId": "", "matchedBy": ""},
                "source": "deezer", "songs": [], "count": 0, "generatedAt": int(time.time()),
                "message": f"Deezer returned no top tracks for {name!r}."})
            return "no top tracks (empty answer cached, TTL 300 s)"
        raise
    songs = []
    for t in tracks or []:
        songs.append({"title": str(t.get("title") or ""), "artist": str(t.get("artist") or ""),
                      "deezerId": str(t.get("deezerId") or ""), "album": str(t.get("album") or ""),
                      "cover": str(t.get("cover") or ""),
                      "durationMs": int(t.get("durationMs") or 0)})
    payload = {"artist": {"name": name, "mbid": mbid or "", "deezerArtistId": deezer_id or "",
                          "matchedBy": matched or ""},
               "source": "deezer", "songs": songs, "count": len(songs),
               "generatedAt": int(time.time())}
    if deezer_id is None:
        payload["message"] = ("No trustworthy Deezer identity for this MusicBrainz artist "
                              "(same-name candidates or no Deezer link); showing no songs.")
    kv_put(conn, "top_songs", key, payload)
    return f"songs={len(songs)} deezerArtistId={deezer_id or '-'} matchedBy={matched or '-'}"


def job_tag(conn, tag):
    payload = bl.genre(str(tag), 100, refresh=True)
    kv_put(conn, "genre", str(tag).strip().lower(), payload)
    return f"artists={len(payload.get('artists') or [])}"


def job_search(conn, q):
    payload = bl.artist_search(str(q), 10)
    kv_put(conn, "search", "v2:" + str(q).strip().lower(), payload)
    return f"artists={len(payload.get('artists') or [])}"


def job_warm(conn, key):
    """Name -> MusicBrainz artist id -> artist enrich (for chart artists, who have no mbid).

    An exact normalised-name match wins; otherwise the top result is taken only at MB score >=
    95. The verdict is cached 30 d under kv_cache('warm', name), hit or miss, so the same unknown
    name is not re-searched every nightly feed.
    """
    name = str(key).strip()
    if not name:
        raise RuntimeError("empty artist name")
    hit = kv_get(conn, "warm", name.lower())
    if hit is not None:
        return f"already checked: mbid={hit.get('mbid') or '-'}"
    escaped = name.replace('"', " ")
    queries = [f'artist:"{escaped}"']
    bare = re.sub(r"\s*[\(\[].*?[\)\]]\s*$", "", name).strip()
    if bare and bare.lower() != name.lower():
        queries.append(f'artist:"{bare.replace(chr(34), " ")}"')
    cands = []
    for q in queries:
        payload = bl._mb_get("artist", {"query": q, "limit": "5"})
        cands = [c for c in (payload.get("artists") or [])
                 if isinstance(c, dict) and c.get("id")]
        if cands:
            break
    want = bl.norm_title(name)
    pick = next((c for c in cands if bl.norm_title(str(c.get("name") or "")) == want), None)
    if pick is None and cands and int(cands[0].get("score") or 0) >= 95:
        pick = cands[0]
    mbid = str(pick.get("id") or "").lower() if pick else ""
    kv_put(conn, "warm", name.lower(), {"mbid": mbid, "name": name,
                                        "score": int(pick.get("score") or 0) if pick else 0,
                                        "at": int(time.time())})
    if mbid:
        # only enrich an artist we do not hold fresh: a chart warm for an artist already
        # enriched within REENRICH_AGE must not trigger a full MB re-fetch (cost guard)
        prev = conn.execute("SELECT enriched_at FROM artist WHERE mbid=?", (mbid,)).fetchone()
        fresh = (prev is not None and prev["enriched_at"]
                 and float(prev["enriched_at"]) > time.time() - REENRICH_AGE)
        if not fresh:
            enqueue(conn, "artist", mbid, priority=5)
        return (f"mbid={mbid} cands={len(cands)} "
                f"score={int(pick.get('score') or 0) if pick else 0} artist_queued={not fresh}")
    return f"mbid={mbid or '-'} cands={len(cands)} score={int(pick.get('score') or 0) if pick else 0}"


def job_remixes(conn, key):
    key = str(key)
    title, _sep, artist = key.partition(" || ")
    title, artist = title.strip(), artist.strip()
    payload = bl.remixes(title, artist, limit=25, force=True)
    kv_key = f"{bl.norm_title(title)}|{bl.norm_title(artist)}"
    # previews: Deezer URLs are signed and expire (~15 min) -> never stored; the client
    # mints a fresh one through the bridge /preview?deezerId=. iTunes preview URLs are
    # stable unsigned CDN links and are kept as the row's playable url.
    for row in payload.get("items") or []:
        if isinstance(row, dict) and str(row.get("source") or "") == "deezer":
            row["preview"] = ""
    kv_put(conn, "remixes", kv_key, payload)
    now = time.time()
    for row in payload.get("items") or []:
        if not isinstance(row, dict):
            continue
        src = str(row.get("source") or "")
        native = str(row.get("deezerId") or "") or bl.norm_title(str(row.get("title") or ""))
        rid = f"{src}:{native}"
        conn.execute(
            "INSERT OR REPLACE INTO remix(id,base_title_norm,title,artist_credit,source,deezer_id,"
            "native_url,duration,first_seen) VALUES(?,?,?,?,?,?,?,?,?)",
            (rid, bl.norm_title(str(row.get("title") or "")), str(row.get("title") or ""),
             str(row.get("artist") or ""), src, str(row.get("deezerId") or ""),
             str(row.get("url") or ""), int(row.get("durationMs") or 0) // 1000, now))
    conn.commit()
    return f"items={payload.get('count')} sources={json.dumps(payload.get('sources') or {})}"


MIX_JOB_TIMEOUT = float(os.environ.get("MUSICDB_MIX_TIMEOUT", "90"))


def job_mixes(conn, artist):
    artist = str(artist).strip()
    lib_items: list[dict] = []
    mix_items: list[dict] = []
    mix_err = ""
    try:
        lib = bl.library_mixes(artist, limit=25, force=True)
        for it in lib.get("items") or []:
            if isinstance(it, dict):
                lib_items.append({**it, "source": "library"})
    except Exception as exc:  # noqa: BLE001 - library scoop failing must not kill the mixlane half
        log.warning("library_mixes failed for %r: %s", artist, exc)
    try:
        # 25 rows: the client's Show more walks up to MIX_MAX = 25, so a 12-row row meant "Show
        # more" could never add anything past the first page (kv key v4 for the wider rows).
        mx = bl.mixes(artist, limit=25, force=True)
        for it in mx.get("items") or []:
            if isinstance(it, dict):
                mix_items.append({**it, "source": "mixlane"})
    except Exception as exc:  # noqa: BLE001
        mix_err = str(exc)[:200]
        log.warning("mixlane mixes failed for %r: %s", artist, exc)
    now = time.time()
    for it in lib_items:
        conn.execute(
            "INSERT OR REPLACE INTO mix(id,source,title,channel,duration,thumb_url,url,why,owned,"
            "library_album_id,first_seen) VALUES(?,?,?,?,?,?,?,?,?,?,?)",
            (f"lib:{it.get('albumId') or it.get('name')}", "library", str(it.get("name") or ""),
             "", int(it.get("durationSec") or 0), str(it.get("cover") or ""), "", str(it.get("why") or ""),
             1, str(it.get("albumId") or ""), now))
    for it in mix_items:
        conn.execute(
            "INSERT OR REPLACE INTO mix(id,source,title,channel,duration,thumb_url,url,why,owned,"
            "first_seen) VALUES(?,?,?,?,?,?,?,?,?,?)",
            (str(it.get("id") or ""), "mixlane", str(it.get("title") or ""),
             str(it.get("channel") or ""), int(it.get("durationSec") or 0),
             str(it.get("thumbnail") or ""), str(it.get("url") or ""), "search", 0, now))
    conn.commit()
    payload = {"artist": artist, "items": lib_items + mix_items,
               "sources": {"library": len(lib_items), "mixlane": len(mix_items)},
               "generatedAt": int(now)}
    if mix_err:
        payload["mixlaneError"] = mix_err
    if not (lib_items or mix_items) and mix_err:
        raise RuntimeError(f"no mixes and mixlane failed: {mix_err}")
    kv_put(conn, "mixes", "v4:" + artist.lower(), payload)
    return f"library={len(lib_items)} mixlane={len(mix_items)}"


def job_album(conn, mbid):
    """Release-group detail (Discover album page): tracks + labels + cover, from bridge_lib."""
    mbid = str(mbid).strip().lower()
    if not bl._is_mbid(mbid):
        raise ValueError(f"{mbid!r} is not a MusicBrainz id")
    payload = bl.release_group_info(mbid, refresh=True)
    album = payload.get("album") or {}
    if not album.get("title") and not album.get("tracks"):
        raise RuntimeError("release-group returned no album data")
    payload = {**payload, "cached": False}
    kv_put(conn, "album", mbid, payload)
    return f"tracks={len(album.get('tracks') or [])} partial={payload.get('partial')}"


def _fetch_text(url: str, timeout: float = 25.0) -> str:
    req = urllib.request.Request(url, headers={"User-Agent": CHART_UA,
                                               "Accept-Language": "en"})
    with urllib.request.urlopen(req, timeout=timeout) as resp:
        return resp.read().decode("utf-8", "replace")


_HS_TITLE = re.compile(r'class="linkTitle trackTitle"[^>]*title="([^"]*)"')
_HS_MIX = re.compile(r'class="linkTitle"[^>]*title="([^"]*)"')


def parse_hs_chart(text: str) -> list[dict]:
    """hardstyle.com chart HTML -> rows (server-rendered; one <div class="track listView"> per rank)."""
    rows = []
    for block in re.split(r'(?=<div class="track listView)', text):
        tid = re.search(r'data-track-id="([0-9a-fA-F-]{36})"', block)
        num = re.search(r'class="number"[^>]*>\s*0*(\d+)\s*</a>', block)
        if not (tid and num):
            continue
        tm = _HS_TITLE.search(block)
        mm = _HS_MIX.search(block)
        dur = re.search(r'class="innerDuration">\s*([0-9:]+)\s*<', block)
        label = re.search(r'class="link label"[^>]*title="([^"]*)"', block)
        artists = [html_lib.unescape(a)
                   for a in re.findall(r'class="highlight"[^>]*title="([^"]*)"', block)]
        if not artists:
            # unregistered artists render as plain text inside <span class="artists"> (no link)
            span = re.search(r'<span class="artists">(.*?)</span>', block, re.S)
            if span:
                plain = re.sub(r"\s+", " ", re.sub(r"<[^>]+>", " ", span.group(1))).strip()
                artists = [a.strip() for a in re.split(r"\s*(?:,|&)\s*", plain) if a.strip()]
        pm = re.search(r'<div class="positions">(.*?)</div>\s*<div class="states">', block, re.S)
        pos = [html_lib.unescape(p).strip()
               for p in re.findall(r'<div class="item[^"]*">\s*([^<]*?)\s*</div>', pm.group(1))] \
            if pm else []
        pos = pos[1:4] if len(pos) >= 4 else (pos + ["", "", ""])[:3]
        slug = re.search(r'href="(/en/tracks/[0-9a-fA-F-]{36}/[^"]*)"', block)
        img = re.search(r'src="(/track_image/[0-9a-fA-F-]{36}/[^"]*)"', block)
        weeks = re.sub(r"\D", "", pos[2]) or "0"
        rows.append({
            "rank": int(num.group(1)), "track_id": tid.group(1),
            "title": html_lib.unescape(tm.group(1)) if tm else "",
            "mix": html_lib.unescape(mm.group(1)) if mm else "",
            "artist": ", ".join(artists),
            "label": html_lib.unescape(label.group(1)) if label else "",
            "duration": dur.group(1) if dur else "",
            "last_week": pos[0], "peak": pos[1],
            "weeks": int(weeks) if weeks.isdigit() else 0,
            "url": "https://hardstyle.com" + slug.group(1) if slug else "",
            "cover": "https://hardstyle.com" + img.group(1) if img else "",
        })
    rows.sort(key=lambda r: r["rank"])
    return rows


def parse_hdrr_chart(text: str) -> list[dict]:
    """hdrr.info Top-100 HTML -> rows. Astro SSR: one <li data-position="N"> per rank.

    No label/duration/weeks on this site; the movement prose ("Up 10 places since last week")
    goes into last_week and real deltas come from chart_history.
    """
    rows = []
    for block in re.split(r'(?=<li data-position=")', text)[1:]:
        num = re.search(r'data-position="(\d+)"', block)
        if not num:
            continue
        tr = re.search(r'href="(/tracks/[^"]+)"\s+aria-label="([^"]*)"', block)
        if not tr:
            continue
        slug = tr.group(1)
        aria = html_lib.unescape(tr.group(2))
        title, _sep, aria_artists = aria.partition(" by ")
        artists = [html_lib.unescape(a).strip()
                   for a in re.findall(r'<a href="/artists/[^"]+"[^>]*>([^<]+)</a>', block)]
        artists = [a for a in artists if a]
        artist = ", ".join(artists) if artists else aria_artists.strip()
        img = re.search(r'src="(/media/img/covers/[^"]+)"', block)
        mv = re.search(r'aria-label="((?:Up|Down) \d+ places? since last week|'
                       r'No change since last week|New[^"]*)"', block)
        mv_txt = ""
        if mv:
            raw = mv.group(1)
            m2 = re.match(r"(Up|Down) (\d+)", raw)
            if m2:
                mv_txt = f"{m2.group(1).lower()} {m2.group(2)}"
            elif raw.startswith("New"):
                mv_txt = "new"
            else:
                mv_txt = "-"
        elif re.search(r">New</span>", block):
            mv_txt = "new"          # new-entry rows carry a text badge, no aria-label
        rows.append({
            "rank": int(num.group(1)), "track_id": slug.rsplit("/", 1)[-1],
            "title": title.strip(), "mix": "", "artist": artist, "label": "",
            "duration": "", "last_week": mv_txt, "peak": "", "weeks": 0,
            "url": "https://www.hdrr.info" + slug if slug.startswith("/") else slug,
            "cover": "https://www.hdrr.info" + img.group(1) if img else "",
        })
    rows.sort(key=lambda r: r["rank"])
    return rows


def _chart_parser_for(source, url):
    return parse_hdrr_chart if "hdrr" in (str(source) + str(url)) else parse_hs_chart


def _parse_atom_feed(text):
    """Atom 1.0 feed -> [{title, link, artist, genre, published}] (stdlib ElementTree)."""
    out = []
    try:
        root = ET.fromstring(text)
    except ET.ParseError:
        return out
    ns = "{http://www.w3.org/2005/Atom}"
    for e in root.findall(f"{ns}entry"):
        title = (e.findtext(f"{ns}title") or "").strip()
        link_el = e.find(f"{ns}link")
        link = link_el.get("href") if link_el is not None else ""
        authors = [(a.findtext(f"{ns}name") or "").strip() for a in e.findall(f"{ns}author")]
        authors = [a for a in authors if a]
        cat = e.find(f"{ns}category")
        genre = cat.get("term") if cat is not None else ""
        pub = (e.findtext(f"{ns}updated") or e.findtext(f"{ns}published") or "").strip()
        if link and title:
            out.append({"title": title, "link": link, "artist": ", ".join(authors),
                        "genre": genre or "", "published": pub})
    return out


def job_chart(conn, source):
    """Fetch one chart source (all its charts), store chart_row + chart_history, warm the artists."""
    source = str(source).strip().lower()
    src = CHART_SOURCES.get(source)
    if src is None:
        raise RuntimeError(f"unknown chart source {source!r}")
    now = time.time()
    day = time.strftime("%Y-%m-%d", time.gmtime(now))
    counts = {}
    names: set[str] = set()
    for chart, url in src.items():
        rows = _chart_parser_for(source, url)(_fetch_text(url))
        if not rows:
            raise RuntimeError(f"chart {chart}: parser found 0 rows (page layout changed?)")
        conn.execute("DELETE FROM chart_row WHERE source=? AND chart=?", (source, chart))
        conn.executemany(
            "INSERT OR REPLACE INTO chart_row(source,chart,rank,track_id,title,mix,artist,label,"
            "duration,last_week,peak,weeks,url,cover_url,fetched_at) "
            "VALUES(?,?,?,?,?,?,?,?,?,?,?,?,?,?,?)",
            [(source, chart, r["rank"], r["track_id"], r["title"], r["mix"], r["artist"],
              r["label"], r["duration"], r["last_week"], r["peak"], r["weeks"], r["url"],
              r["cover"], now) for r in rows])
        # V4 chart_history: the daily snapshot survives the DELETE above (rank deltas)
        conn.executemany(
            "INSERT OR REPLACE INTO chart_history(source,chart,day,rank,track_id,title,mix,"
            "artist,label,duration,last_week,peak,weeks,url,cover_url,fetched_at) "
            "VALUES(?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?)",
            [(source, chart, day, r["rank"], r["track_id"], r["title"], r["mix"], r["artist"],
              r["label"], r["duration"], r["last_week"], r["peak"], r["weeks"], r["url"],
              r["cover"], now) for r in rows])
        counts[chart] = len(rows)
        for r in rows:
            for a in (r["artist"] or "").split(","):
                a = a.strip()
                if a:
                    names.add(a)
    conn.commit()
    LAST_CHART[0] = now
    meta_set(conn, "chart_at", now)
    meta_set(conn, "chart_detail", json.dumps(counts))
    conn.commit()
    warmed = 0
    for name in sorted(names):
        if _feed_key_fresh(conn, "warm", name):
            continue
        enqueue(conn, "warm", name, priority=1)
        warmed += 1
    return f"charts={counts} names={len(names)} warm_queued={warmed}"


def job_feed(conn, source):
    """hdrr.info Atom feed -> feed_item rows + warm the artist names (Vera Q6 #6)."""
    source = str(source).strip().lower()
    url = FEED_SOURCES.get(source)
    if url is None:
        raise RuntimeError(f"unknown feed source {source!r}")
    items = _parse_atom_feed(_fetch_text(url))
    if not items:
        raise RuntimeError(f"feed {source}: parsed 0 entries")
    now = time.time()
    conn.executemany(
        "INSERT OR REPLACE INTO feed_item(source,link,title,artist,genre,published_at,fetched_at)"
        " VALUES(?,?,?,?,?,?,?)",
        [(source, it["link"], it["title"], it["artist"], it["genre"], it["published"], now)
         for it in items])
    conn.commit()
    LAST_FEED[0] = now
    meta_set(conn, "feed_at", now)
    meta_set(conn, "feed_detail", json.dumps({"entries": len(items)}))
    conn.commit()
    names = set()
    for it in items:
        for a in (it["artist"] or "").split(","):
            a = a.strip()
            if a:
                names.add(a)
    warmed = 0
    for name in sorted(names):
        if _feed_key_fresh(conn, "warm", name):
            continue
        enqueue(conn, "warm", name, priority=2)
        warmed += 1
    return f"entries={len(items)} artists={len(names)} warm_queued={warmed}"


LB_SIMILAR_URL = ("https://labs.api.listenbrainz.org/similar-artists/json?artist_mbids={mbid}"
                  "&algorithm=session_based_days_9000_session_300_contribution_5_threshold_15"
                  "_limit_50_skip_30")


def _fetch_json(url, timeout=25.0):
    req = urllib.request.Request(url, headers={"User-Agent": "musicdb/1.3 (+homelab)",
                                               "Accept": "application/json"})
    with urllib.request.urlopen(req, timeout=timeout) as resp:
        return json.loads(resp.read().decode("utf-8", "replace"))


def job_lb_similar(conn, key):
    """ListenBrainz similar-artists (100 rows, MBIDs included) -> artist_edge('listenbrainz')."""
    mbid = str(key).strip().lower()
    if not bl._is_mbid(mbid):
        raise RuntimeError(f"{mbid!r} is not a MusicBrainz id")
    payload = _fetch_json(LB_SIMILAR_URL.format(mbid=mbid))
    rows = payload if isinstance(payload, list) else []
    rows = [r for r in rows if isinstance(r, dict) and r.get("artist_mbid") and r.get("name")]
    if not rows:
        raise RuntimeError(f"empty ListenBrainz similar list for {mbid}")
    now = time.time()
    own = conn.execute("SELECT name FROM artist WHERE mbid=?", (mbid,)).fetchone()
    own_norm = de.norm_name(own["name"]) if own else ""
    n = 0
    for i, r in enumerate(rows[:100], 1):
        b_mbid = str(r["artist_mbid"]).lower()
        b_name = str(r["name"] or "")
        if b_mbid == mbid or (own_norm and de.norm_name(b_name) == own_norm):
            continue
        conn.execute(
            "INSERT OR REPLACE INTO artist_edge"
            "(a_mbid,kind,b_mbid,b_name,b_nb_fan,rank,weight,meta,fetched_at) "
            "VALUES(?,?,?,?,?,?,?,?,?)",
            (mbid, "listenbrainz", b_mbid, b_name, None, i, 1 - (i - 1) / 100.0,
             json.dumps({"score": r.get("score"), "type": r.get("type") or ""}), now))
        n += 1
    conn.commit()
    return f"mbid={mbid} lb_edges={n}"


# --- discovery engine jobs (schema v3, 2026-12-19) -----------------------------------------
# One Deezer clock: the related-graph job (and its id lookup) never exceeds 1 request/second.
_DEEZER_LOCK = threading.Lock()
_DEEZER_LAST = [0.0]
DEEZER_MIN_INTERVAL = float(os.environ.get("MUSICDB_DEEZER_INTERVAL", "1.0"))
STAT_INTERVAL = float(os.environ.get("MUSICDB_STAT_INTERVAL", str(24 * 3600)))
NAVIDROME_DB_PATH = os.environ.get("MUSICDB_NAVIDROME_DB",
                                   os.path.join(BASE, "state", "navidrome.db"))
LAST_STAT = [0.0]


def _deezer_paced(path):
    """Module-level Deezer rate gate (1 r/s) over bridge_lib's keyless GET."""
    with _DEEZER_LOCK:
        now = time.monotonic()
        wait = max(0.0, _DEEZER_LAST[0] + DEEZER_MIN_INTERVAL - now)
        _DEEZER_LAST[0] = now + wait
    if wait > 0:
        time.sleep(wait)
    return bl._deezer_get(path)


def _dz_id_for(conn, key, name, links):
    """Deezer artist id: MB url-rel first, then exact-normalised-name Deezer search/artist."""
    for link in links or []:
        m = re.search(r"deezer\.com/artist/(\d+)", str(link.get("url") or ""))
        if m:
            return m.group(1)
    hit = kv_get(conn, "deezer_id", key.lower())
    if hit and hit.get("id"):
        return str(hit["id"])
    if not name:
        raise RuntimeError("no artist name for a Deezer id lookup")
    q = urllib.parse.urlencode({"q": name, "limit": 5})
    payload = _deezer_paced("/search/artist?" + q)
    want = de.norm_name(name)
    pick = next((d for d in payload.get("data") or []
                 if isinstance(d, dict) and d.get("id")
                 and de.norm_name(d.get("name")) == want), None)
    if pick is None:
        raise RuntimeError(f"no exact Deezer artist for {name!r}")
    dzid = str(pick["id"])
    kv_put(conn, "deezer_id", key.lower(), {"id": dzid, "name": name, "at": time.time()})
    return dzid


def _mb_name_search(name):
    """ONE MusicBrainz artist search on the shared _mb_get clock (never a second MB caller)."""
    payload = bl.artist_search(name, 5)          # bl._mb_get is the paced _mb_get_retry here
    want = de.norm_name(name)
    pick = next((a for a in payload.get("artists") or []
                 if isinstance(a, dict) and a.get("mbid")
                 and de.norm_name(a.get("name")) == want), None)
    return str(pick["mbid"]).lower() if pick else ""


def _name_index(conn):
    """normalised name -> mbid from artist + artist_alias (local only, no MB calls)."""
    out = {}
    for r in conn.execute("SELECT mbid,name FROM artist"):
        nm = de.norm_name(r["name"])
        if nm:
            out.setdefault(nm, r["mbid"])
    for r in conn.execute("SELECT mbid,alias FROM artist_alias"):
        nm = de.norm_name(r["alias"])
        if nm:
            out.setdefault(nm, r["mbid"])
    return out


def job_deezer_related(conn, key):
    """Fetch /artist/<dzid>/related?limit=25 -> artist_edge('deezer_related') rows.

    Key is an artist mbid, or 'dz:<deezer artist id>' when no mbid exists yet.
    Self (same mbid / same normalised name / any known alias, e.g. NWYR = W&W) is skipped.
    """
    key = str(key).strip()
    mbid, dzid, name, links = "", "", "", []
    if key.lower().startswith("dz:"):
        dzid = key[3:].strip()
    else:
        mbid = key.lower()
        row = conn.execute("SELECT name,links,enriched_at FROM artist WHERE mbid=?",
                           (mbid,)).fetchone()
        if row is None or not row["enriched_at"]:
            raise RuntimeError(f"artist {mbid} is not enriched yet")
        name = row["name"] or ""
        try:
            links = json.loads(row["links"] or "[]")
        except ValueError:
            links = []
        dzid = _dz_id_for(conn, mbid, name, links)
    if not dzid.isdigit():
        raise RuntimeError(f"bad Deezer artist id {dzid!r}")
    a_mbid = mbid or ("dz:" + dzid)
    payload = _deezer_paced(f"/artist/{dzid}/related?limit=25")
    kv_put(conn, "deezer_related", dzid, payload)      # raw payload cache (30 d, kind-aware prune)
    data = [d for d in (payload.get("data") or []) if isinstance(d, dict) and d.get("name")]
    if not data:
        raise RuntimeError(f"empty Deezer related list for {dzid}")
    # seed nb_fan: related rows carry the neighbours' counts, so /artist/<id> for the seed
    own = _deezer_paced(f"/artist/{dzid}")
    if own.get("nb_fan") is not None and mbid:
        conn.execute("UPDATE artist SET popularity=? WHERE mbid=?",
                     (int(own.get("nb_fan") or 0), mbid))
    aliases = {de.norm_name(name)} if name else set()
    if mbid:
        aliases |= {de.norm_name(a["alias"]) for a in conn.execute(
            "SELECT alias FROM artist_alias WHERE mbid=?", (mbid,))}
    names = _name_index(conn)
    now = time.time()
    unresolved = []
    n_edges, n_queued = 0, 0
    for i, d in enumerate(data[:25], 1):
        b_name = str(d.get("name") or "")
        b_fans = int(d.get("nb_fan") or 0) or None
        nm = de.norm_name(b_name)
        if not nm or nm in aliases or (mbid and names.get(nm) == mbid):
            continue                                   # self or known alias (NWYR -> W&W)
        b_mbid = names.get(nm, "")
        if not b_mbid:
            unresolved.append(b_name)
            b_mbid = "nm:" + nm
        weight = 1 - (i - 1) / 24.0
        conn.execute("INSERT OR REPLACE INTO artist_edge"
                     "(a_mbid,kind,b_mbid,b_name,b_nb_fan,rank,weight,meta,fetched_at) "
                     "VALUES(?,?,?,?,?,?,?,?,?)",
                     (a_mbid, "deezer_related", b_mbid, b_name, b_fans, i, weight,
                      json.dumps({"dzid": dzid, "deezer_id": d.get("id")}), now))
        n_edges += 1
        if not b_mbid.startswith("nm:"):
            prev = conn.execute("SELECT enriched_at FROM artist WHERE mbid=?", (b_mbid,)).fetchone()
            fresh = prev and prev["enriched_at"] and float(prev["enriched_at"]) > now - REENRICH_AGE
            if not fresh:
                enqueue(conn, "artist", b_mbid, priority=5)
                n_queued += 1
    # ONE MB search per job for the first unresolved name (shared 1.5 s clock); the rest are
    # queued by the /similar read path at priority 5, so we never add a second MB caller.
    if unresolved:
        try:
            found = _mb_name_search(unresolved[0])
        except Exception as exc:  # noqa: BLE001 - MB 503 is normal on this shared egress
            log.debug("deezer_related name search failed: %s", exc)
            found = ""
        if found:
            nm = de.norm_name(unresolved[0])
            conn.execute("UPDATE artist_edge SET b_mbid=? WHERE a_mbid=? AND kind=? AND b_mbid=?",
                         (found, a_mbid, "deezer_related", "nm:" + nm))
            enqueue(conn, "artist", found, priority=5)
            n_queued += 1
    conn.commit()
    return f"dzid={dzid} edges={n_edges} unresolved={len(unresolved)} artist_queued={n_queued}"


def job_similar_build(conn, key):
    """Rebuild `similar` (top 50 by S) for one seed from edges + tags + context."""
    seed = str(key).strip().lower()
    if not seed:
        return "empty seed"
    day = time.strftime("%Y-%m-%d", time.gmtime())
    res = de.similar_for(seed, "precompute", 50, 0, day, conn=conn)
    rows = sorted(res["items"], key=lambda r: -r["score"])
    conn.execute("DELETE FROM similar WHERE seed_mbid=?", (seed,))
    now = time.time()
    for r in rows[:50]:
        conn.execute("INSERT OR REPLACE INTO similar"
                     "(seed_mbid,other_mbid,score,tier,components,computed_at) VALUES(?,?,?,?,?,?)",
                     (seed, r["_key"], r["score"], r["tier"],
                      json.dumps(r["_components"]), now))
    conn.commit()
    meta_set(conn, "similar_build_at", now)
    conn.commit()
    return f"seed={seed} rows={min(len(rows), 50)}"


def _nav_play_index():
    """artist normalised name -> play_count, from a read-only COPY of Navidrome's DB.

    Never opens the live bridge state file: musicdb has no mount for it. If the copy is missing,
    locked or has a different schema, return {} so `plays` stays NULL (never faked).
    """
    try:
        conn = sqlite3.connect(f"file:{NAVIDROME_DB_PATH}?mode=ro", uri=True, timeout=2)
        conn.row_factory = sqlite3.Row
        cur = conn.cursor()
        plays = {}
        for r in cur.execute("SELECT item_id,item_type,play_count FROM annotation "
                             "WHERE play_count > 0"):
            n = int(r["play_count"] or 0)
            if r["item_type"] == "media_file":
                a = cur.execute("SELECT artist FROM media_file WHERE id=?", (r["item_id"],)).fetchone()
            elif r["item_type"] == "album":
                a = cur.execute("SELECT album_artist FROM album WHERE id=?", (r["item_id"],)).fetchone()
            elif r["item_type"] == "artist":
                a = cur.execute("SELECT name FROM artist WHERE id=?", (r["item_id"],)).fetchone()
            else:
                a = None
            if a and a[0]:
                nm = de.norm_name(a[0])
                plays[nm] = plays.get(nm, 0) + n
        conn.close()
        return plays
    except Exception as exc:  # noqa: BLE001 - unavailable / locked / different schema -> NULL
        log.debug("navidrome play snapshot unavailable: %s", exc)
        return {}


def job_artist_stat(conn, key):
    """Daily snapshot: one row per artist (nb_fan, releases, plays)."""
    day = str(key or time.strftime("%Y-%m-%d", time.gmtime()))
    plays = _nav_play_index()
    have_plays = bool(plays)
    rows = conn.execute("SELECT mbid,name,popularity FROM artist").fetchall()
    for r in rows:
        releases = conn.execute("SELECT COUNT(*) c FROM release_group WHERE artist_mbid=?",
                                (r["mbid"],)).fetchone()["c"]
        pl = plays.get(de.norm_name(r["name"])) if have_plays else None
        conn.execute("INSERT OR REPLACE INTO artist_stat(day,mbid,nb_fan,releases,plays) "
                     "VALUES(?,?,?,?,?)", (day, r["mbid"], r["popularity"], releases, pl))
    conn.commit()
    meta_set(conn, "stat_at", time.time())
    meta_set(conn, "stat_detail", f"day={day} artists={len(rows)} plays={'yes' if have_plays else 'NULL'}")
    conn.commit()
    return f"day={day} artists={len(rows)} plays={'yes' if have_plays else 'NULL'}"


def stat_pass(conn):
    """At most once/24 h (like nightly_pass): enqueue one daily artist_stat snapshot."""
    LAST_STAT[0] = float(meta_get(conn, "stat_at", 0) or 0)
    if time.time() - LAST_STAT[0] < STAT_INTERVAL:
        return
    LAST_STAT[0] = time.time()
    enqueue(conn, "artist_stat", time.strftime("%Y-%m-%d", time.gmtime()), priority=1)


JOBS = {
    "resolve": job_resolve,
    "artist": job_artist,
    "album": job_album,
    "top_songs": job_top_songs,
    "tag": job_tag,
    "search": job_search,
    "warm": job_warm,
    "chart": job_chart,
    "remixes": job_remixes,
    "mixes": job_mixes,
    "deezer_related": job_deezer_related,
    "similar_build": job_similar_build,
    "artist_stat": job_artist_stat,
    "feed": job_feed,
    "lb_similar": job_lb_similar,
}


def pick_due(conn):
    now = time.time()
    return conn.execute(
        "SELECT kind,key,attempts,priority FROM fetch_queue "
        "WHERE next_attempt_at IS NULL OR next_attempt_at <= ? "
        "ORDER BY priority DESC, COALESCE(last_attempt_at, 0) ASC, queued_at ASC LIMIT 1",
        (now,)).fetchone()


def run_item(conn, row):
    kind, key, attempts = row["kind"], row["key"], int(row["attempts"] or 0)
    fn = JOBS.get(kind)
    if fn is None:
        conn.execute("DELETE FROM fetch_queue WHERE kind=? AND key=?", (kind, key))
        conn.commit()
        wlog(conn, kind, key, False, "unknown job kind dropped")
        return
    WORKER["current"] = f"{kind}:{key}"
    try:
        detail = fn(conn, key)
    except Exception as exc:  # noqa: BLE001
        # roll back any partial writes the failed job left in this connection's transaction,
        # or the backoff UPDATE's commit below would land them (audit correction 1)
        try:
            conn.rollback()
        except Exception:  # noqa: BLE001
            pass
        err = f"{type(exc).__name__}: {exc}"
        n = attempts + 1
        backoff = min(3600.0, 60.0 * (2 ** min(n - 1, 6)))
        now = time.time()
        conn.execute("UPDATE fetch_queue SET attempts=?, last_attempt_at=?, next_attempt_at=?, "
                     "last_error=? WHERE kind=? AND key=?",
                     (n, now, now + backoff, err[:300], kind, key))
        conn.commit()
        wlog(conn, kind, key, False, err)
        WORKER["last_err"] = {"at": now, "kind": kind, "key": key, "error": err[:200]}
        log.warning("job %s:%s failed (attempt %d, backoff %.0fs): %s", kind, key, n, backoff, err)
    else:
        conn.execute("DELETE FROM fetch_queue WHERE kind=? AND key=?", (kind, key))
        conn.commit()
        wlog(conn, kind, key, True, detail)
        WORKER["last_ok"] = {"at": time.time(), "kind": kind, "key": key, "detail": detail}
        log.info("job %s:%s ok: %s", kind, key, detail)
    finally:
        WORKER["current"] = None


def nightly_pass(conn):
    """Once a day: re-enqueue stale artists, give up on persistent queue failures, prune old rows."""
    now = time.time()
    LAST_NIGHTLY[0] = now        # advance the worker_loop gate (audit C1: it used to stay stale)
    cut = now - REENRICH_AGE
    stale = conn.execute("SELECT mbid FROM artist WHERE enriched_at IS NOT NULL AND enriched_at < ? "
                         "ORDER BY enriched_at ASC LIMIT ?", (cut, REENRICH_CAP)).fetchall()
    for r in stale:
        enqueue(conn, "artist", r["mbid"], priority=2)
    dropped = conn.execute("DELETE FROM fetch_queue WHERE attempts >= ?",
                           (GIVE_UP_ATTEMPTS,)).rowcount
    old = now - LOG_KEEP
    logdel = conn.execute("DELETE FROM worker_log WHERE at < ?", (old,)).rowcount
    # kind-aware kv prune (audit C2): long-lived kinds get their own TTL
    # warm hit 90 d / warm miss 180 d (Vera Q4.1), deezer_related + deezer_id 30 d, rest 7 d
    kvdel = conn.execute("DELETE FROM kv_cache WHERE kind='warm' AND cached_at < ? "
                         "AND payload NOT LIKE '%\"mbid\": \"\"%'", (now - WARM_TTL,)).rowcount
    kvdel += conn.execute("DELETE FROM kv_cache WHERE kind='warm' AND cached_at < ?",
                          (now - WARM_MISS_TTL,)).rowcount
    kvdel += conn.execute("DELETE FROM kv_cache WHERE kind IN ('deezer_related','deezer_id') "
                          "AND cached_at < ?", (now - WARM_TTL,)).rowcount
    kvdel += conn.execute("DELETE FROM kv_cache WHERE kind NOT IN "
                          "('warm','deezer_related','deezer_id') AND cached_at < ?",
                          (old,)).rowcount
    histdel = conn.execute("DELETE FROM chart_history WHERE fetched_at < ?",
                           (now - CHART_HISTORY_KEEP,)).rowcount
    conn.commit()
    detail = (f"reenqueued={len(stale)} dropped={dropped} worker_log_pruned={logdel} "
              f"kv_pruned={kvdel} chart_history_pruned={histdel}")
    meta_set(conn, "nightly_at", now)
    meta_set(conn, "nightly_detail", detail)
    conn.commit()
    NIGHTLY.update({"last_at": now, "last_detail": detail})
    wlog(conn, "nightly", "-", True, detail)
    return detail


def worker_loop():
    conn = db()
    LAST_NIGHTLY[0] = float(meta_get(conn, "nightly_at", 0) or 0)
    NIGHTLY["last_at"] = LAST_NIGHTLY[0]
    NIGHTLY["last_detail"] = meta_get(conn, "nightly_detail")
    LAST_CHART[0] = float(meta_get(conn, "chart_at", 0) or 0)
    LAST_STAT[0] = float(meta_get(conn, "stat_at", 0) or 0)
    LAST_FEED[0] = float(meta_get(conn, "feed_at", 0) or 0)
    while True:
        try:
            WORKER["busy"] = True
            if time.time() - LAST_SYNC[0] > OWNED_SYNC_INTERVAL:
                try:
                    owned_sync()
                except Exception as exc:  # noqa: BLE001
                    log.warning("owned sync failed: %s", exc)
                    conn.commit()
            if time.time() - LAST_NIGHTLY[0] > NIGHTLY_INTERVAL:
                try:
                    nightly_pass(conn)
                except Exception as exc:  # noqa: BLE001
                    log.warning("nightly pass failed: %s", exc)
                    try:
                        conn.rollback()
                    except Exception:  # noqa: BLE001
                        pass
            if time.time() - LAST_STAT[0] > STAT_INTERVAL:
                try:
                    stat_pass(conn)
                except Exception as exc:  # noqa: BLE001
                    log.warning("stat pass failed: %s", exc)
                    try:
                        conn.rollback()
                    except Exception:  # noqa: BLE001
                        pass
            if time.time() - LAST_CHART[0] > CHART_INTERVAL:
                LAST_CHART[0] = time.time()
                for source in CHART_SOURCES:
                    enqueue(conn, "chart", source, priority=1)
            if time.time() - LAST_FEED[0] > FEED_INTERVAL:
                LAST_FEED[0] = time.time()
                for source in FEED_SOURCES:
                    enqueue(conn, "feed", source, priority=1)
            for _ in range(BATCH):
                row = pick_due(conn)
                if row is None:
                    break
                run_item(conn, row)
            WORKER["last_tick"] = time.time()
        except Exception:  # noqa: BLE001
            log.error("worker loop error: %s", traceback.format_exc()[-600:])
        finally:
            WORKER["busy"] = False
        time.sleep(TICK)


# --- read-side payload builders ----------------------------------------------------------------
def _empty_artist_payload(mbid):
    return {"artist": {"mbid": mbid, "name": "", "discography": [], "singles": [],
                       "discographySource": "none"},
            "discography": [], "singles": [],
            "discographyCounts": {"album": 0, "single": 0, "ep": 0},
            "discographyError": False, "discographySource": "none", "partial": True,
            "owned": False, "artistId": None, "albumCount": 0, "matchedBy": None,
            "cached": False, "generatedAt": 0, "pending": True}


def artist_payload(conn, mbid, enqueue_miss=True, compat=False):
    mbid = (mbid or "").strip().lower()
    if not bl._is_mbid(mbid):
        raise ValueError(f"{mbid!r} is not a MusicBrainz id")
    row = conn.execute("SELECT * FROM artist WHERE mbid=?", (mbid,)).fetchone()
    if row is None or not row["enriched_at"]:
        if enqueue_miss:
            enqueue(conn, "artist", mbid, priority=ARTIST_JOB_PRIORITY["on_demand"], reset=True)
        payload = _empty_artist_payload(mbid)
        if row is not None:
            payload["artist"]["name"] = row["name"] or ""
            payload["artist"]["bio"] = row["bio"]
        return payload
    idx = owned_index(conn)
    by_mbid = idx["byMbid"].get(mbid)
    match = by_mbid or idx["byName"].get((row["name"] or "").strip().lower())
    matched_by = "mbid" if by_mbid else ("name" if match else None)
    owned_titles, owned_mbids = (owned_albums_for(conn, match["id"]) if match else ({}, {}))

    def _rg(r):
        rid = r["mbid"] or ""
        out_mbid = "" if rid.startswith("dz:") else rid
        title = r["title"] or ""
        album_id = owned_mbids.get(out_mbid) or owned_titles.get(bl.norm_title(title))
        yr = (r["first_release"] or "")[:4]
        return {"mbid": out_mbid, "title": title, "year": yr if yr.isdigit() else "",
                "cover": r["cover_url"] or "", "type": r["type"] or "album",
                "source": r["source"] or "musicbrainz", "owned": bool(album_id), "albumId": album_id}

    rows = conn.execute("SELECT * FROM release_group WHERE artist_mbid=? "
                        "ORDER BY first_release DESC, title ASC", (mbid,)).fetchall()
    albums = [_rg(r) for r in rows if (r["type"] or "album") == "album"]
    singles = [_rg(r) for r in rows if (r["type"] or "") in ("single", "ep")]
    counts = {"album": len(albums), "single": 0, "ep": 0}
    for r in singles:
        if r["type"] in counts:
            counts[r["type"]] += 1
    src = "musicbrainz" if any((r["source"] or "") == "musicbrainz" for r in rows) else (
        "deezer" if rows else "none")
    try:
        tags = [t["tag"] for t in json.loads(row["tags"] or "[]")][:6]
    except ValueError:
        tags = []
    try:
        genres = json.loads(row["genres"] or "[]")[:4]
    except ValueError:
        genres = []
    try:
        links = json.loads(row["links"] or "[]")
    except ValueError:
        links = []
    data = {"mbid": mbid, "name": row["name"] or "", "sortName": row["sort_name"] or "",
            "disambiguation": row["disambiguation"] or "", "type": row["type"] or "",
            "gender": row["gender"] or "", "country": row["country"] or "",
            "area": row["area"] or "", "begin": row["begin_date"] or "",
            "end": row["end_date"] or "", "ended": bool(row["ended"]),
            "tags": tags, "genres": genres, "links": links, "image": row["image_url"] or None,
            "bio": row["bio"], "discographySource": src}
    if compat:
        # ?compat=1 keeps the legacy inner copies (49% of the payload; the bridge rebuilds them
        # from the top-level keys, so the default drops them) -- Vera Q6 #4
        data["discography"] = albums
        data["singles"] = singles
    return {"artist": data, "discography": albums, "singles": singles, "owned": bool(match),
            "discographyError": False, "discographySource": src, "partial": False,
            "artistId": match["id"] if match else None,
            "albumCount": match["albumCount"] if match else 0,
            "matchedBy": matched_by, "cached": True, "discographyCounts": counts,
            "generatedAt": int(row["enriched_at"] or 0)}


RESOLVE_RETRY_AGE = float(os.environ.get("MUSICDB_RESOLVE_RETRY_AGE", str(6 * 3600)))


def _wikipedia_artist_bio(name: str) -> str:
    """Bio for a credit MusicBrainz cannot name: Wikipedia search + page summary.

    The search adds a music hint and the article title must contain the artist name, so a random
    top hit is never glued onto the wrong artist."""
    name = (name or "").strip()
    if not name:
        return ""
    UA = getattr(bl, "MB_USER_AGENT", "musicdb/1.0")
    want = bl.norm_title(name)
    for hint in ("musician DJ", "DJ", "musician"):
        try:
            q = urllib.parse.urlencode({"action": "query", "list": "search", "format": "json",
                                        "srlimit": "5", "srsearch": f"{name} {hint}"})
            req = urllib.request.Request("https://en.wikipedia.org/w/api.php?" + q,
                                         headers={"User-Agent": UA})
            with urllib.request.urlopen(req, timeout=12) as resp:
                payload = json.loads(resp.read().decode("utf-8", "replace") or "{}")
            for hit in ((payload.get("query") or {}).get("search") or []):
                title = str((hit or {}).get("title") or "").strip()
                if not title or want not in bl.norm_title(title):
                    continue
                bio = bl._wikipedia_summary(
                    "https://en.wikipedia.org/wiki/" + title.replace(" ", "_"))
                if bio:
                    return bio[:600]
        except Exception as exc:  # noqa: BLE001 - a bio is a nicety, never a failure
            log.warning("wikipedia bio fallback failed for %r: %s", name, exc)
    return ""


def _resolve_fallback(conn, name: str) -> dict:
    """Discography + bio for a library credit MusicBrainz has no artist for.

    Deezer provides the releases/artwork (the exact-spelling artist first, then the most fans -
    an ambiguous name never becomes the first fuzzy hit) and Wikipedia the bio. Cached 7 d in
    kv_cache('resolve_fallback'); a Deezer failure is NOT cached."""
    name = (name or "").strip()
    key = bl.norm_title(name) or name.lower()
    empty = {"source": "none", "albums": [], "singles": [], "bio": "", "image": ""}
    if not key:
        return empty
    hit = kv_get(conn, "resolve_fallback", key)
    if hit is not None:
        return hit
    out = dict(empty)
    try:
        cands = bl._deezer_artist_candidates(name)
    except Exception as exc:  # noqa: BLE001
        log.warning("resolve fallback: deezer search failed for %r: %s", name, exc)
        return empty
    if cands:
        exact_case = [c for c in cands if str(c.get("name") or "").strip() == name]
        pool = exact_case or cands
        pool.sort(key=lambda c: int(c.get("nb_fan") or 0), reverse=True)
        dz = pool[0]
        out["image"] = str(dz.get("picture_xl") or dz.get("picture_big") or "")
        rows = []
        seen = set()
        for alb in bl._deezer_albums_for(str(dz.get("id"))):
            if not isinstance(alb, dict):
                continue
            title = str(alb.get("title") or "").strip()
            suffix = bl._DEEZER_SUFFIX.search(title)
            if suffix:
                title = title[:suffix.start()].strip()
            if not title or bl._ASOT_TITLE.search(title):
                continue
            k = bl.norm_title(title)
            if not k or k in seen:
                continue
            seen.add(k)
            date = str(alb.get("release_date") or "")
            rows.append({"mbid": "", "title": title,
                         "year": date[:4] if date[:4].isdigit() else "",
                         "cover": str(alb.get("cover_medium") or alb.get("cover") or ""),
                         "type": bl._row_type(alb), "source": "deezer",
                         "owned": False, "albumId": None})
        rows.sort(key=lambda a: str(a.get("year") or "0000"), reverse=True)
        out["albums"] = [r for r in rows if r["type"] == "album"]
        out["singles"] = [r for r in rows if r["type"] in ("single", "ep")]
        out["source"] = "deezer" if rows else "none"
    bio = _wikipedia_artist_bio(name)
    if bio:
        out["bio"] = bio
    if out["source"] != "none" or out["bio"]:
        kv_put(conn, "resolve_fallback", key, out)
    return out


def artist_by_navidrome(conn, nd_id):
    nd_id = (nd_id or "").strip()
    oa = conn.execute("SELECT * FROM owned_artist WHERE navidrome_id=?", (nd_id,)).fetchone()
    lib_name = (oa["name"] if oa else "") or ""
    res = conn.execute("SELECT * FROM artist_resolve WHERE navidrome_id=?", (nd_id,)).fetchone()
    if res is None:
        enqueue(conn, "resolve", nd_id, priority=9, reset=True)
        return {"artist": {"name": lib_name, "mbid": ""}, "discography": [], "singles": [],
                "discographyError": False, "discographySource": "none",
                "discographyCounts": {"album": 0, "single": 0, "ep": 0}, "candidates": [],
                "resolved": False, "libraryName": lib_name, "libraryId": nd_id,
                "cached": False, "pending": True}
    try:
        candidates = json.loads(res["candidates"] or "[]")
    except ValueError:
        candidates = []
    mbid = (res["mbid"] or "").strip().lower()
    if not mbid:
        # No MusicBrainz artist answers this credit: never a dead end. Deezer + Wikipedia fill the
        # page (discography, artwork, bio) and an older miss is re-checked (name matching improved
        # and MB 503s are transient), so a stored `none` is not final forever.
        fb = {}
        try:
            fb = _resolve_fallback(conn, lib_name)
        except Exception as exc:  # noqa: BLE001 - the fallback is optional
            log.warning("resolve fallback failed for %r: %s", lib_name, exc)
        try:
            decided = float(res["decided_at"] or 0)
        except (TypeError, ValueError):
            decided = 0.0
        if time.time() - decided > RESOLVE_RETRY_AGE:
            enqueue(conn, "resolve", nd_id, priority=7)
        albums = fb.get("albums") or []
        singles = fb.get("singles") or []
        owned_titles, owned_mbids = owned_albums_for(conn, nd_id)
        for row in albums + singles:
            if not isinstance(row, dict):
                continue
            hit = owned_titles.get(bl.norm_title(str(row.get("title") or "")))
            row["owned"] = bool(hit)
            row["albumId"] = hit
        counts = {"album": len(albums),
                  "single": sum(1 for r in singles if r.get("type") == "single"),
                  "ep": sum(1 for r in singles if r.get("type") == "ep")}
        src = fb.get("source") or "none"
        return {"artist": {"name": lib_name, "mbid": "", "bio": fb.get("bio") or None,
                           "image": fb.get("image") or None, "discographySource": src},
                "discography": albums, "singles": singles,
                "discographyError": False, "discographySource": src,
                "discographyCounts": counts, "candidates": candidates, "resolved": False,
                "libraryName": lib_name, "libraryId": nd_id, "cached": True}
    payload = artist_payload(conn, mbid, enqueue_miss=True)
    # the library's own owned albums are authoritative for this artist page
    owned_titles, owned_mbids = owned_albums_for(conn, nd_id)
    for arr in (payload.get("discography"), payload.get("singles")):
        for row in arr or []:
            if not isinstance(row, dict):
                continue
            hit = owned_mbids.get(str(row.get("mbid") or "").lower()) or owned_titles.get(
                bl.norm_title(str(row.get("title") or "")))
            row["owned"] = bool(hit)
            row["albumId"] = hit
    payload.update({"resolved": True, "libraryName": lib_name, "libraryId": nd_id,
                    "resolvedBy": res["method"] or "library-name",
                    "artistId": nd_id, "owned": True, "matchedBy": "mbid"})
    return payload


def _owned_backfill_rows(conn, rows):
    """Fill owned/albumCount on a list of artist rows from the owned snapshot."""
    idx = owned_index(conn)
    out = []
    for r in rows:
        e = idx["byMbid"].get(r.get("mbid") or "") or idx["byName"].get(
            (r.get("name") or "").strip().lower())
        out.append({**r, "owned": bool(e), "albumCount": int(e["albumCount"]) if e else 0})
    return out


def artist_search_payload(conn, q, limit):
    q = (q or "").strip()
    if not q:
        raise ValueError("missing 'q' (artist name)")
    limit = max(1, min(int(limit or 5), 10))
    hit = kv_get(conn, "search", "v2:" + q.lower(),
                 is_empty=lambda p: not (p.get("artists") or []))
    if hit is not None:
        return {"query": q, "artists": (hit.get("artists") or [])[:limit], "cached": True}
    enqueue(conn, "search", q, priority=8, reset=True)
    local = []
    seen = set()
    for r in conn.execute("SELECT mbid,name,disambiguation,type,country,area FROM artist "
                          "WHERE lower(name) LIKE ? LIMIT ?", ("%" + q.lower() + "%", limit)):
        if r["mbid"] not in seen:
            seen.add(r["mbid"])
            local.append({"name": r["name"] or "", "mbid": r["mbid"], "disambiguation":
                          r["disambiguation"] or "", "type": r["type"] or "",
                          "country": r["country"] or "", "area": r["area"] or "", "score": 0})
    for r in conn.execute("SELECT navidrome_id,name FROM owned_artist WHERE lower(name) LIKE ? LIMIT ?",
                          ("%" + q.lower() + "%", limit)):
        local.append({"name": r["name"] or "", "mbid": "", "disambiguation": "",
                      "type": "", "country": "", "area": "", "score": 0})
    return {"query": q, "artists": local[:limit], "cached": False, "pending": True}


def top_songs_payload(conn, mbid, name, limit):
    name = (name or "").strip()
    mbid = (mbid or "").strip().lower()
    if not name and mbid:
        name = _artist_name_for(conn, mbid)
    if not name:
        raise ValueError("missing 'name' (artist name)")
    limit = max(1, min(int(limit or 20), 50))
    key = mbid if bl._is_mbid(mbid) else f"name:{name.lower()}"
    hit = kv_get(conn, "top_songs", key, is_empty=lambda p: not (p.get("songs") or []))
    if hit is None:
        enqueue(conn, "top_songs", key, priority=8, reset=True)
        return {"artist": {"name": name, "mbid": mbid, "deezerArtistId": "", "matchedBy": ""},
                "source": "deezer", "songs": [], "count": 0, "cached": False,
                "generatedAt": 0, "pending": True}
    songs = []
    for s in (hit.get("songs") or [])[:limit]:
        row = dict(s)
        row["preview"] = ""        # signed Deezer URLs expire; the bridge mints a fresh one
        row["owned"] = False       # ownership is computed live by the bridge
        songs.append(row)
    out = {"artist": hit.get("artist") or {"name": name, "mbid": mbid},
           "source": "deezer", "songs": songs, "count": len(songs), "cached": True,
           "generatedAt": hit.get("generatedAt") or 0}
    if hit.get("message"):
        out["message"] = hit["message"]
    return out


def remixes_payload(conn, title, artist, limit):
    title = (title or "").strip()
    artist = (artist or "").strip()
    if not title:
        raise ValueError("missing 'title'")
    limit = max(1, min(int(limit or 25), 25))
    kv_key = f"{bl.norm_title(title)}|{bl.norm_title(artist)}"
    hit = kv_get(conn, "remixes", kv_key,
                 is_empty=lambda p: len(p.get("items") or []) < 10)   # a thin answer is not final
    if hit is None:
        enqueue(conn, "remixes", f"{title} || {artist}", priority=8, reset=True)
        return {"title": title, "artist": artist, "items": [], "count": 0,
                "sources": {"musicbrainz": 0, "itunes": 0, "deezer": 0, "mixlane": 0},
                "cached": False, "pending": True}
    items = list(hit.get("items") or [])[:limit]
    sources = {"musicbrainz": 0, "itunes": 0, "deezer": 0, "mixlane": 0}
    for row in items:
        s = str(row.get("source") or "")
        if s in sources:
            sources[s] += 1
    return {"title": title, "artist": artist, "items": items, "count": len(items),
            "sources": sources, "cached": True}


def genre_payload(conn, tag, limit):
    tag = (tag or "").strip()
    if not tag:
        raise ValueError("missing 'tag'")
    limit = max(1, min(int(limit or 30), 100))
    hit = kv_get(conn, "genre", tag.lower(), is_empty=lambda p: not (p.get("artists") or []))
    if hit is None:
        enqueue(conn, "tag", tag, priority=8, reset=True)
        return {"tag": tag, "source": "musicbrainz-tag", "count": 0, "artists": [],
                "cached": False, "pending": True}
    rows = _owned_backfill_rows(conn, list(hit.get("artists") or []))
    sliced = rows[:limit]
    return {"tag": tag, "source": "musicbrainz-tag", "count": len(sliced), "total": len(rows),
            "artists": sliced, "cached": True}


def mixes_payload(conn, artist, limit, source=""):
    artist = (artist or "").strip()
    if not artist:
        raise ValueError("missing 'artist'")
    limit = max(1, min(int(limit or 10), 25))
    src = (source or "").strip().lower()
    # v4: the mixlane half stores 25 rows (v3 rows held 12, so Show more could not grow the list)
    hit = kv_get(conn, "mixes", "v4:" + artist.lower(),
                 is_empty=lambda p: not (p.get("items") or []))
    if hit is None:
        enqueue(conn, "mixes", artist, priority=8, reset=True)
        return {"artist": artist, "items": [], "count": 0,
                "sources": {"library": 0, "mixlane": 0}, "cached": False, "pending": True}
    items = list(hit.get("items") or [])
    if src in ("library", "mixlane"):
        items = [it for it in items if (it.get("source") or "") == src]
    sliced = items[:limit]
    lib_n = sum(1 for it in sliced if it.get("source") == "library")
    mix_n = sum(1 for it in sliced if it.get("source") == "mixlane")
    out = {"artist": artist, "items": sliced, "count": len(sliced),
           "sources": {"library": lib_n, "mixlane": mix_n},
           "total": {"library": sum(1 for it in items if it.get("source") == "library"),
                     "mixlane": sum(1 for it in items if it.get("source") == "mixlane")},
           "cached": True}
    if hit.get("mixlaneError"):
        out["mixlaneError"] = hit["mixlaneError"]
    return out


def artist_image_payload(conn, mbid):
    """Artist picture URL for the card <img> tag (stored during the artist enrich job)."""
    mbid = (mbid or "").strip().lower()
    if not bl._is_mbid(mbid):
        raise ValueError(f"{mbid!r} is not a MusicBrainz id")
    row = conn.execute("SELECT image_url, enriched_at FROM artist WHERE mbid=?", (mbid,)).fetchone()
    if row is None or not row["enriched_at"]:
        enqueue(conn, "artist", mbid, priority=8, reset=True)
        return {"mbid": mbid, "url": None, "pending": True}
    if row["image_url"]:
        return {"mbid": mbid, "url": row["image_url"], "cached": True}
    # audit C3: an enriched-but-imageless artist must NOT re-enqueue a full artist job on every
    # read (the job would succeed again without an image and the row would be deleted -> loop).
    if time.time() - float(row["enriched_at"] or 0) > REENRICH_AGE:
        enqueue(conn, "artist", mbid, priority=8, reset=True)
        return {"mbid": mbid, "url": None, "pending": True}
    return {"mbid": mbid, "url": None, "cached": True}


def album_payload(conn, mbid):
    """Release-group detail (the Discover album page): stored payload, refreshed in background."""
    mbid = (mbid or "").strip().lower()
    if not bl._is_mbid(mbid):
        raise ValueError(f"{mbid!r} is not a MusicBrainz id")
    if conn.execute("SELECT 1 FROM artist WHERE mbid=?", (mbid,)).fetchone() is not None:
        # a caller passed an ARTIST mbid (seen live: two album jobs for known artist ids -> MB 404s
        # and useless backoff rows): answer pending WITHOUT queueing anything.
        return {"album": {"mbid": mbid, "title": "", "tracks": []},
                "artist": {"name": "", "mbid": ""}, "owned": False, "albumId": None,
                "partial": True, "cached": False, "generatedAt": 0, "pending": True}
    hit = kv_get(conn, "album", mbid, is_empty=lambda p: not (p.get("album") or {}).get("tracks"))
    if hit is not None:
        return {**hit, "cached": True}
    row = conn.execute("SELECT payload FROM kv_cache WHERE kind='album' AND key=?",
                       (mbid,)).fetchone()
    if row is not None:
        # expired but present: answer the stale row and let the worker refresh it
        try:
            payload = json.loads(row["payload"])
        except ValueError:
            payload = None
        if isinstance(payload, dict) and (payload.get("album") or {}).get("tracks"):
            enqueue(conn, "album", mbid, priority=7, reset=True)
            return {**payload, "cached": True}
    enqueue(conn, "album", mbid, priority=9, reset=True)
    return {"album": {"mbid": mbid, "title": "", "tracks": []},
            "artist": {"name": "", "mbid": ""}, "owned": False, "albumId": None,
            "partial": True, "cached": False, "generatedAt": 0, "pending": True}


def resolve_status_payload(conn, nd_id):
    nd_id = (nd_id or "").strip()
    res = conn.execute("SELECT * FROM artist_resolve WHERE navidrome_id=?", (nd_id,)).fetchone()
    oa = conn.execute("SELECT name FROM owned_artist WHERE navidrome_id=?", (nd_id,)).fetchone()
    lib_name = (oa["name"] if oa else "") or ""
    if res is None:
        enqueue(conn, "resolve", nd_id, priority=9, reset=True)
        return {"resolved": False, "libraryId": nd_id, "libraryName": lib_name,
                "candidates": [], "pending": True}
    try:
        cands = json.loads(res["candidates"] or "[]")
    except ValueError:
        cands = []
    return {"resolved": bool(res["mbid"]), "libraryId": nd_id, "libraryName": lib_name,
            "mbid": res["mbid"] or "", "resolvedBy": res["method"] or "",
            "confidence": res["confidence"] or "", "candidates": cands,
            "decidedAt": int(res["decided_at"] or 0)}


def chart_payload(conn, source, chart, limit):
    source = (source or "hardstyle.com").strip().lower()
    if source not in CHART_SOURCES:
        raise ValueError(f"unknown source {source!r} (known: {', '.join(CHART_SOURCES)})")
    charts = list(CHART_SOURCES[source].keys())
    chart = (chart or charts[0]).strip().lower()
    if chart not in charts:
        raise ValueError(f"unknown chart {chart!r} (known: {', '.join(charts)})")
    limit = max(1, min(int(limit or 100), 100))
    rows = conn.execute("SELECT * FROM chart_row WHERE source=? AND chart=? ORDER BY rank",
                        (source, chart)).fetchall()
    if not rows:
        enqueue(conn, "chart", source, priority=9, reset=True)
        return {"source": source, "chart": chart, "charts": charts, "rows": [], "count": 0,
                "total": 0, "pending": True, "fetchedAt": 0}
    idx = owned_index(conn)
    out = []
    for r in rows[:limit]:
        names = [a.strip().lower() for a in str(r["artist"] or "").split(",") if a.strip()]
        owned_artist = any(idx["byName"].get(n) for n in names)
        out.append({"rank": int(r["rank"]), "title": r["title"] or "", "mix": r["mix"] or "",
                    "artist": r["artist"] or "", "label": r["label"] or "",
                    "duration": r["duration"] or "", "lastWeek": r["last_week"] or "",
                    "peak": r["peak"] or "", "weeks": int(r["weeks"] or 0),
                    "trackId": r["track_id"] or "", "url": r["url"] or "",
                    "cover": r["cover_url"] or "", "ownedArtist": bool(owned_artist)})
    return {"source": source, "chart": chart, "charts": charts, "rows": out, "count": len(out),
            "total": len(rows), "cached": True, "fetchedAt": int(rows[0]["fetched_at"] or 0)}


def chart_history_payload(conn, source, chart, days):
    """Daily chart snapshots with rank deltas (Vera Q5 #3): day N vs day N-1."""
    source = (source or "hardstyle.com").strip().lower()
    if source not in CHART_SOURCES:
        raise ValueError(f"unknown source {source!r} (known: {', '.join(CHART_SOURCES)})")
    charts = list(CHART_SOURCES[source].keys())
    chart = (chart or charts[0]).strip().lower()
    if chart not in charts:
        raise ValueError(f"unknown chart {chart!r} (known: {', '.join(charts)})")
    days = max(1, min(int(days or 14), 60))
    day_rows = conn.execute("SELECT DISTINCT day FROM chart_history WHERE source=? AND chart=? "
                            "ORDER BY day DESC LIMIT ?", (source, chart, days)).fetchall()
    day_list = [r["day"] for r in day_rows]
    if not day_list:
        return {"source": source, "chart": chart, "count": 0, "days": [], "pending": True}
    prev_rank = {}
    out_by_day = {}
    for day in sorted(day_list):
        rows = conn.execute("SELECT * FROM chart_history WHERE source=? AND chart=? AND day=? "
                            "ORDER BY rank", (source, chart, day)).fetchall()
        cur = {}
        day_out = []
        for r in rows:
            key = r["track_id"] or ((r["title"] or "") + "|" + (r["artist"] or ""))
            cur[key] = int(r["rank"])
            pr = prev_rank.get(key)
            day_out.append({
                "rank": int(r["rank"]), "trackId": r["track_id"] or "",
                "title": r["title"] or "", "artist": r["artist"] or "",
                "label": r["label"] or "", "mix": r["mix"] or "",
                "delta": (pr - int(r["rank"])) if pr is not None else None,
                "isNew": pr is None})
        out_by_day[day] = day_out
        prev_rank = cur
    ordered = sorted(day_list, reverse=True)
    return {"source": source, "chart": chart, "count": len(ordered),
            "days": [{"day": d, "rows": out_by_day[d]} for d in ordered],
            "latest": out_by_day.get(ordered[0], []) if ordered else []}


def genres_payload(conn, min_count, limit):
    """Canonical tag/genre list with artist counts (Vera Q5 #5) - local SQL, no MB call."""
    min_count = max(1, int(min_count or 1))
    limit = max(1, min(int(limit or 100), 500))
    out = []
    for r in conn.execute("SELECT tag, COUNT(*) c FROM artist_tag GROUP BY tag "
                          "HAVING c >= ? ORDER BY c DESC, tag ASC LIMIT ?",
                          (min_count, limit)):
        out.append({"genre": r["tag"], "count": int(r["c"])})
    return {"genres": out, "count": len(out), "minCount": min_count}


def artists_bulk_payload(conn, mbids):
    """Bulk hydrate up to 100 artists in one request (Vera Q5 #6) - discovery candidate rail."""
    keys = list(dict.fromkeys(k.strip().lower() for k in (mbids or "").split(",") if k.strip()))
    if not keys:
        raise ValueError("missing 'mbids' (comma-separated MusicBrainz ids)")
    if len(keys) > 100:
        raise ValueError("too many mbids (max 100)")
    idx = owned_index(conn)
    items = {}
    for m in keys:
        row = conn.execute("SELECT mbid,name,image_url,popularity,enriched_at FROM artist "
                           "WHERE mbid=?", (m,)).fetchone()
        if row is None:
            items[m] = {"mbid": m, "name": "", "image": None, "popularity": None, "owned": False,
                        "artistId": None, "enriched": False}
            continue
        match = idx["byMbid"].get(m) or idx["byName"].get((row["name"] or "").strip().lower())
        items[m] = {"mbid": m, "name": row["name"] or "", "image": row["image_url"] or None,
                    "popularity": row["popularity"], "owned": bool(match),
                    "artistId": match["id"] if match else None, "enriched": bool(row["enriched_at"])}
    return {"count": len(items), "items": items}


def feed_payload(conn, source, limit):
    """New-release feed items (hdrr.info Atom -> feed_item, Vera Q6 #6)."""
    source = (source or "hdrr.info").strip().lower()
    if source not in FEED_SOURCES:
        raise ValueError(f"unknown feed source {source!r} (known: {', '.join(FEED_SOURCES)})")
    limit = max(1, min(int(limit or 50), 200))
    rows = conn.execute("SELECT * FROM feed_item WHERE source=? ORDER BY published_at DESC, "
                        "fetched_at DESC LIMIT ?", (source, limit)).fetchall()
    if not rows:
        enqueue(conn, "feed", source, priority=9, reset=True)
        return {"source": source, "items": [], "count": 0, "pending": True}
    return {"source": source, "count": len(rows), "fetchedAt": int(rows[0]["fetched_at"] or 0),
            "items": [{"title": r["title"] or "", "artist": r["artist"] or "",
                       "genre": r["genre"] or "", "link": r["link"] or "",
                       "published": r["published_at"] or ""} for r in rows]}


def latest_payload(conn, limit=12):
    """Freshest discoveries on record: newly enriched artists, newest album releases, feed tracks.

    Built for the Discover page's bottom strip. `enriched_at` is when the store learned about an
    artist (row was filled), `first_release` sorts albums newest first, and the release feed
    (hdrr.info etc.) is where new single/remix titles show up before anyone charts them.
    """
    limit = max(1, min(int(limit or 12), 50))
    artists = []
    for r in conn.execute(
            "SELECT mbid, name, country, genres, image_url FROM artist "
            "WHERE enriched_at IS NOT NULL ORDER BY enriched_at DESC LIMIT ?", (limit,)):
        genres = []
        try:
            parsed = json.loads(r["genres"] or "[]")
            if isinstance(parsed, list):
                genres = [str(g) for g in parsed[:3]]
        except Exception:  # noqa: BLE001 - genres are decoration
            genres = []
        artists.append({"mbid": r["mbid"], "name": r["name"], "country": r["country"] or "",
                        "genres": genres, "image": r["image_url"] or ""})
    albums = []
    seen_albums: set[tuple[str, str]] = set()
    for r in conn.execute(
            "SELECT rg.mbid AS mbid, rg.title AS title, rg.artist_mbid AS artist_mbid, "
            "rg.first_release AS first_release, rg.cover_url AS cover_url, a.name AS artist "
            "FROM release_group rg LEFT JOIN artist a ON a.mbid = rg.artist_mbid "
            "WHERE rg.first_release IS NOT NULL AND rg.first_release != '' "
            "ORDER BY rg.first_release DESC LIMIT ?", (max(limit * 5, 60),)):
        # MusicBrainz carries one release as several release groups (curly vs straight
        # apostrophe, a re-titled import): New & Fresh listed "Don't Forget Where You Came
        # From" three times. One row per (title, artist); the newest first_release wins.
        key = (bl.norm_title(r["title"] or ""), bl.norm_title(r["artist"] or ""))
        if key in seen_albums:
            continue
        seen_albums.add(key)
        albums.append({"mbid": r["mbid"], "title": r["title"] or "",
                       "artist": r["artist"] or "", "artistMbid": r["artist_mbid"] or "",
                       "date": r["first_release"] or "", "cover": r["cover_url"] or ""})
        if len(albums) >= limit:
            break
    songs = []
    for r in conn.execute(
            "SELECT source, title, artist, genre, link, published_at FROM feed_item "
            "ORDER BY published_at DESC, fetched_at DESC LIMIT ?", (limit,)):
        songs.append({"title": r["title"] or "", "artist": r["artist"] or "",
                      "genre": r["genre"] or "", "link": r["link"] or "",
                      "published": r["published_at"] or "", "source": r["source"] or ""})
    return {"artists": artists, "albums": albums, "songs": songs,
            "count": len(artists) + len(albums) + len(songs)}


def stats_payload(conn, breakdown=False):
    counts = {}
    for t in ("artist", "artist_alias", "artist_tag", "release_group", "remix", "mix",
              "owned_artist", "owned_album", "artist_resolve", "fetch_queue", "kv_cache",
              "chart_row", "chart_history", "feed_item", "artist_edge", "similar",
              "artist_stat", "release_label"):
        counts[t] = conn.execute(f"SELECT COUNT(*) c FROM {t}").fetchone()["c"]
    try:
        db_size = os.path.getsize(DB_PATH)
    except OSError:
        db_size = 0
    due = conn.execute("SELECT COUNT(*) c FROM fetch_queue WHERE next_attempt_at IS NULL OR "
                       "next_attempt_at <= ?", (time.time(),)).fetchone()["c"]
    errs = [dict(r) for r in conn.execute(
        "SELECT at,kind,key,detail FROM worker_log WHERE ok=0 ORDER BY at DESC LIMIT 10")]
    out = {"counts": counts, "dbSizeBytes": db_size, "queue": {"total": counts["fetch_queue"],
           "due": due}, "lastOwnedSync": float(meta_get(conn, "owned_synced_at", 0) or 0),
           "nightly": {"at": float(meta_get(conn, "nightly_at", 0) or 0),
                       "detail": meta_get(conn, "nightly_detail")},
           "charts": {"at": float(meta_get(conn, "chart_at", 0) or 0),
                      "detail": meta_get(conn, "chart_detail")},
           "feed": {"at": float(meta_get(conn, "feed_at", 0) or 0),
                    "detail": meta_get(conn, "feed_detail")},
           "worker": {"busy": WORKER["busy"], "current": WORKER["current"],
                      "lastTick": WORKER["last_tick"], "lastOk": WORKER["last_ok"],
                      "lastError": WORKER["last_err"]},
           "recentErrors": errs,
           "discovery": {"edgesByKind": {r["kind"]: r["c"] for r in conn.execute(
                             "SELECT kind,COUNT(*) c FROM artist_edge GROUP BY kind")},
                         "similarRows": conn.execute("SELECT COUNT(*) c FROM similar").fetchone()["c"],
                         "artistStatRows": conn.execute(
                             "SELECT COUNT(*) c FROM artist_stat").fetchone()["c"]}}
    if breakdown:
        # Vera Q5 #9: /stats?breakdown=1 - what the queue and the cache are actually made of
        out["breakdown"] = {
            "queueByKind": {r["kind"]: r["c"] for r in conn.execute(
                "SELECT kind,COUNT(*) c FROM fetch_queue GROUP BY kind ORDER BY c DESC")},
            "queueByPriority": {str(r["priority"]): r["c"] for r in conn.execute(
                "SELECT priority,COUNT(*) c FROM fetch_queue GROUP BY priority ORDER BY priority")},
            "kvByKind": {r["kind"]: r["c"] for r in conn.execute(
                "SELECT kind,COUNT(*) c FROM kv_cache GROUP BY kind ORDER BY c DESC")},
            "edgesByKind": {r["kind"]: r["c"] for r in conn.execute(
                "SELECT kind,COUNT(*) c FROM artist_edge GROUP BY kind")},
            "lastFeedAt": float(meta_get(conn, "feed_at", 0) or 0),
        }
    return out


def health_payload(conn):
    counts = {}
    for t in ("artist", "owned_artist", "owned_album", "artist_resolve", "release_group",
              "remix", "mix", "artist_edge", "similar"):
        counts[t] = conn.execute(f"SELECT COUNT(*) c FROM {t}").fetchone()["c"]
    pending = conn.execute("SELECT COUNT(*) c FROM fetch_queue").fetchone()["c"]
    return {"ok": True, "db": DB_PATH, "counts": counts, "queue": pending,
            "worker": "running" if WORKER["busy"] else "idle", "version": VERSION,
            "build": SERVICE_VERSION}


# --- discovery read payloads (Vera §7 shapes) ----------------------------------------------
def _public_items(res):
    """Strip the engine's internal breakdown keys; the API shape is Vera §7.1 exactly."""
    return [{k: v for k, v in it.items() if not k.startswith("_")} for it in res["items"]]


def _enqueue_candidates(conn, res, cap=6):
    """Vera's measured gap (4/20 resolved): queue search jobs for graph candidates with no
    artist row, at priority 5, so the corpus fills itself without blocking this answer."""
    n = 0
    for it in res["items"]:
        if n >= cap:
            break
        key = it.get("_key") or ""
        if key.startswith("nm:") or (it.get("mbid") and not it.get("albumCountInDb")
                                     and not it.get("nbFan")):
            name = str(it.get("name") or "").strip()
            if not name:
                continue
            low = name.lower()
            if kv_get(conn, "search", "v2:" + low,
                      is_empty=lambda p: not (p.get("artists") or [])):
                continue
            if conn.execute("SELECT 1 FROM fetch_queue WHERE kind='search' AND key=?",
                            (name,)).fetchone():
                continue
            enqueue(conn, "search", name, priority=5)
            n += 1
    return n


def similar_payload(conn, mbid, limit, mode, nonce, exclude_owned):
    mbid = (mbid or "").strip().lower()
    if not bl._is_mbid(mbid):
        raise ValueError(f"{mbid!r} is not a MusicBrainz id")
    limit = max(1, min(int(limit or 12), 50))
    mode = mode if mode in de.MODES else "balanced"
    nonce = int(nonce or 0)
    day = time.strftime("%Y-%m-%d", time.gmtime())
    row = conn.execute("SELECT name,enriched_at FROM artist WHERE mbid=?", (mbid,)).fetchone()
    empty = {"artist": {"mbid": mbid, "name": (row["name"] if row else "") or ""},
             "mode": mode, "generatedAt": int(time.time()), "pending": True, "items": [],
             "excluded": {"above_seed": 0, "self_alias": []}, "sources": []}
    if row is None or not row["enriched_at"]:
        enqueue(conn, "artist", mbid, priority=9, reset=True)
        enqueue(conn, "deezer_related", mbid, priority=8)
        return empty
    edges = conn.execute("SELECT COUNT(*) c FROM artist_edge WHERE a_mbid=? "
                         "AND kind='deezer_related'", (mbid,)).fetchone()["c"]
    if not edges:
        enqueue(conn, "deezer_related", mbid, priority=9, reset=True)
        return empty
    res = de.similar_for(mbid, mode, limit, nonce, day, bool(exclude_owned), conn=conn)
    items = _public_items(res)
    out = {"artist": res["artist"], "mode": mode, "generatedAt": res["generatedAt"],
           "pending": res["pending"], "items": items,
           "excluded": res["excluded"], "sources": res["sources"]}
    if res["pending"]:
        enqueue(conn, "deezer_related", mbid, priority=9, reset=True)
    _enqueue_candidates(conn, res)
    # precompute top-50 `similar` rows on read (pure local SQL/Python, no network); the
    # nightly similar_build job refreshes them for the rest of the corpus.
    try:
        last = conn.execute("SELECT MAX(computed_at) t FROM similar WHERE seed_mbid=?",
                            (mbid,)).fetchone()["t"]
        if not last or time.time() - float(last) > 3600:
            job_similar_build(conn, mbid)
    except Exception as exc:  # noqa: BLE001 - precompute never fails a read
        log.debug("similar precompute failed: %s", exc)
    return out


_CHAPTER = re.compile(r"(?i)\bchapter\s+(one|two|three|four|1|2|3|4)\b|&|\band\b")


def _chapter_key(title):
    """'MOSAIIK Chapter One & Two' / 'MOSAIIK Chapter Two' / 'Mosaiik Chapter One'
    -> 'mosaik'; used so near-duplicate chapter variants do not fill the album rail."""
    t = de.norm_name(title)
    t = re.sub(r"(?i)\bchapter\s+\w+\b", " ", t)
    t = re.sub(r"(?i)\b(one|two|three|four|part|vol|volume)\b", " ", t)
    return re.sub(r"\s+", " ", t).strip()


def _owned_album_id(conn, title, rg_mbid, artist_name):
    r = conn.execute("SELECT navidrome_album_id FROM owned_album WHERE lower(mbid)=? LIMIT 1",
                     (str(rg_mbid or "").lower(),)).fetchone()
    if r:
        return r["navidrome_album_id"]
    nt = bl.norm_title(str(title or ""))
    r = conn.execute("SELECT navidrome_album_id FROM owned_album WHERE title_norm=? "
                     "AND lower(artist_name)=? LIMIT 1",
                     (nt, str(artist_name or "").lower())).fetchone()
    return r["navidrome_album_id"] if r else None


def _similar_artist_scores(conn, seed_mbid):
    """(mbid -> score) from the precomputed `similar` table, else from the engine on read."""
    rows = conn.execute("SELECT other_mbid,score FROM similar WHERE seed_mbid=?",
                        (seed_mbid,)).fetchall()
    if rows:
        return {r["other_mbid"]: float(r["score"]) for r in rows}
    try:
        res = de.similar_for(seed_mbid, "precompute", 20, 0,
                             time.strftime("%Y-%m-%d", time.gmtime()), conn=conn)
        return {it["_key"]: it["score"] for it in res["items"]}
    except Exception as exc:  # noqa: BLE001
        log.debug("similar-albums fallback scoring failed: %s", exc)
        return {}


def similar_albums_payload(conn, rg, limit, mode, nonce):
    rg = (rg or "").strip().lower()
    if not bl._is_mbid(rg):
        raise ValueError(f"{rg!r} is not a MusicBrainz release-group id")
    limit = max(1, min(int(limit or 10), 25))
    nonce = int(nonce or 0)
    seed_rows = conn.execute("SELECT * FROM release_group WHERE mbid=? LIMIT 1", (rg,)).fetchall()
    if not seed_rows:
        enqueue(conn, "album", rg, priority=8, reset=True)
        return {"seed": {"rgMbid": rg, "title": "", "artistMbid": "", "artist": "", "year": ""},
                "items": [], "pending": True}
    s = seed_rows[0]
    a = conn.execute("SELECT name FROM artist WHERE mbid=?", (s["artist_mbid"],)).fetchone()
    artist_name = (a["name"] if a else "") or ""
    sy = int(str(s["first_release"] or "")[:4] or 0)
    seed = {"rgMbid": rg, "title": s["title"] or "", "artistMbid": s["artist_mbid"] or "",
            "artist": artist_name, "year": str(sy or "")}
    scores = _similar_artist_scores(conn, s["artist_mbid"])
    cand, seen_rg = [], {rg}
    # 1. same artist, neighbouring era (|year-y| <= 3, else nearest 2 before/after)
    same = [r for r in conn.execute(
        "SELECT * FROM release_group WHERE artist_mbid=? AND mbid<>? "
        "AND (type IS NULL OR type='album')", (s["artist_mbid"], rg))]
    near = [r for r in same if sy and int(str(r["first_release"] or "")[:4] or 0)
            and abs(int(str(r["first_release"] or "")[:4]) - sy) <= 3]
    if not near and same:
        near = sorted(same, key=lambda r: abs(int(str(r["first_release"] or "")[:4] or 0) - sy))[:4]
    for r in near:
        cand.append((r, "same", 0.55 if scores else 0.5))
        seen_rg.add(r["mbid"])
    # 2. similar artists, same era (|year-y| <= 4); <=2 per artist below
    for other, score in sorted(scores.items(), key=lambda kv: -kv[1])[:20]:
        if other.startswith("nm:") or other == s["artist_mbid"]:
            continue
        rows = [r for r in conn.execute(
            "SELECT * FROM release_group WHERE artist_mbid=? AND (type IS NULL OR type='album')",
            (other,)) if r["mbid"] not in seen_rg]
        for r in rows:
            cy = int(str(r["first_release"] or "")[:4] or 0)
            if sy and cy and abs(cy - sy) <= 4:
                cand.append((r, "similar", score))
                seen_rg.add(r["mbid"])
    # 3. singles/EPs as filler (album x1 / ep x0.6 / single x0.2, compilation x0.5)
    for r in conn.execute("SELECT * FROM release_group WHERE artist_mbid=? AND type IN "
                          "('single','ep') ORDER BY first_release DESC LIMIT 12",
                          (s["artist_mbid"],)):
        if r["mbid"] not in seen_rg:
            cand.append((r, "filler", 0.3))
    type_w = {"album": 1.0, "ep": 0.6, "single": 0.2}
    out, per_artist, chapters = [], defaultdict(int), set()
    for r, origin, s_sim in cand:
        if per_artist[r["artist_mbid"]] >= 2:
            continue
        ck = _chapter_key(r["title"] or "")
        if ck and ck in chapters:
            continue
        cy = int(str(r["first_release"] or "")[:4] or 0)
        tw = type_w.get((r["type"] or "album").lower(), 1.0)
        try:
            sec = json.loads(r["secondary_types"] or "[]")
        except ValueError:
            sec = []
        comp = 0.5 if any(str(x).lower() in ("compilation", "live", "dj-mix") for x in sec) else 1.0
        aid = _owned_album_id(conn, r["title"], r["mbid"], artist_name if origin == "same" else "")
        score = (0.45 * s_sim + 0.25 * (math.exp(-abs(cy - sy) / 3) if sy and cy else 0.3)
                 + 0.10 * tw + 0.05 * (0.0 if aid else 1.0)) * comp
        an = conn.execute("SELECT name FROM artist WHERE mbid=?", (r["artist_mbid"],)).fetchone()
        aname = (an["name"] if an else "") or ""
        bits = (["same artist"] if origin == "same" else
                ["similar artist"] if origin == "similar" else ["same artist · filler"])
        if sy and cy:
            bits.append(f"{abs(cy - sy)} year{'s' if abs(cy - sy) != 1 else ''} "
                        + ("earlier" if cy < sy else "later" if cy > sy else "same era"))
        bits.append("in your library" if aid else "not in your library")
        out.append({"rgMbid": r["mbid"], "title": r["title"] or "", "artist": aname,
                    "artistMbid": r["artist_mbid"], "year": str(cy or ""),
                    "type": (r["type"] or "album"), "cover": r["cover_url"] or "",
                    "owned": bool(aid), "albumId": aid,
                    "reason": " · ".join(bits), "score": round(score, 4),
                    "_origin": origin})
        per_artist[r["artist_mbid"]] += 1
        if ck:
            chapters.add(ck)
    # stable day/nonce rotation over the score-ranked pool (same idiom as /similar)
    for i, it in enumerate(sorted(out, key=lambda x: -x["score"])):
        it["_es"] = de._u(time.strftime("%Y-%m-%d", time.gmtime()), rg, nonce, it["rgMbid"])
    out.sort(key=lambda x: (-(x["score"] * (0.75 + 0.5 * x["_es"]))))
    for it in out:
        it.pop("_es", None)
        it.pop("_origin", None)
    return {"seed": seed, "items": out[:limit], "pending": False}


def genre_hub_payload(conn, tag, limit):
    tag = (tag or "").strip()
    if not tag:
        raise ValueError("missing 'tag'")
    limit = max(1, min(int(limit or 12), 50))
    low = tag.lower()
    hit = kv_get(conn, "genre", low, is_empty=lambda p: not (p.get("artists") or []))
    out = {"tag": tag, "cached": hit is not None,
           "pending": hit is None,
           "hot": {"movers": [], "rising": [],
                   "note": "movers start once 2 chart days exist"},
           "new": [], "similar_genres": [], "artists": [], "note": ""}
    if hit is None:
        enqueue(conn, "tag", tag, priority=8, reset=True)
        out["note"] = "genre slice is cold; tag job queued"
        return out
    rows = _owned_backfill_rows(conn, list(hit.get("artists") or []))
    out["artists"] = [{"mbid": r.get("mbid"), "name": r.get("name"),
                       "owned": bool(r.get("owned")),
                       "albumCount": int(r.get("albumCount") or 0),
                       "reason": f"tagged {tag}"} for r in rows[:limit]]
    # `new`: albums/EPs by artists carrying the tag, first_release in the last 180 days
    tagged = {r["mbid"] for r in conn.execute(
        "SELECT DISTINCT mbid FROM artist_tag WHERE lower(tag)=?", (low,))}
    for r in conn.execute("SELECT mbid,genres FROM artist"):
        try:
            if low in [str(g).lower() for g in json.loads(r["genres"] or "[]")]:
                tagged.add(r["mbid"])
        except ValueError:
            pass
    cutoff = time.strftime("%Y-%m-%d", time.gmtime(time.time() - 180 * 86400))
    new = []
    for mbid in tagged:
        a = conn.execute("SELECT name FROM artist WHERE mbid=?", (mbid,)).fetchone()
        for r in conn.execute("SELECT * FROM release_group WHERE artist_mbid=? AND "
                              "type IN ('album','ep') AND first_release>=?", (mbid, cutoff)):
            aid = _owned_album_id(conn, r["title"], r["mbid"], (a["name"] if a else "") or "")
            new.append({"rgMbid": r["mbid"], "title": r["title"] or "",
                        "artist": (a["name"] if a else "") or "",
                        "year": str(r["first_release"] or "")[:4],
                        "firstRelease": r["first_release"] or "", "owned": bool(aid),
                        "albumId": aid or None})
    new.sort(key=lambda x: x["firstRelease"], reverse=True)
    out["new"] = new[:50]
    if not new:
        # the tag slice returns MBIDs but those artists have no rows yet (no release_group ->
        # nothing to show under "new"): queue at most 10 of them once, so the next visit has data.
        queued = 0
        for r in rows[:10]:
            mb = str(r.get("mbid") or "").strip().lower()
            if not bl._is_mbid(mb):
                continue
            a = conn.execute("SELECT enriched_at FROM artist WHERE mbid=?", (mb,)).fetchone()
            if a is not None and a["enriched_at"]:
                continue
            enqueue(conn, "artist", mb, priority=4)
            queued += 1
        if queued:
            out["note"] = (f"new releases arrive after the tag's artists are enriched "
                           f"({queued} queued)")
    # similar genres: tag co-occurrence lift over artist_tag (Vera §5)
    pairs, n_t = defaultdict(int), defaultdict(int)
    per_artist = defaultdict(list)
    for r in conn.execute("SELECT mbid,tag FROM artist_tag"):
        per_artist[r["mbid"]].append(str(r["tag"]).lower())
    N = len(per_artist)
    for tags in per_artist.values():
        for t in set(tags):
            n_t[t] += 1
            for t2 in set(tags):
                if t2 != t:
                    pairs[(t, t2)] += 1
    sims = []
    if N >= 20 and n_t.get(low):
        for (t1, t2), co in pairs.items():
            if t1 != low or co < 3:
                continue
            lift = ((co + 1) / (n_t[low] + 2)) / ((n_t[t2] + 1) / (N + 2))
            if lift >= 1.3:
                sims.append({"tag": t2, "lift": round(lift, 3), "co": co})
        sims.sort(key=lambda x: -x["lift"])
        out["similar_genres"] = sims[:6]
    if not out["similar_genres"]:
        out["note"] = ("tag co-occurrence corpus too small for honest lift values"
                       if N < 20 else f"no tag pair with co>=3 and lift>=1.3 for {tag}")
    # rising needs >=2 daily artist_stat snapshots
    days = conn.execute("SELECT COUNT(DISTINCT day) c FROM artist_stat").fetchone()["c"]
    if days >= 2:
        out["hot"]["note"] = "rising appears once 2 artist_stat days exist"
    return out


def similar_stats_payload(conn):
    edges = {r["kind"]: r["c"] for r in conn.execute(
        "SELECT kind,COUNT(*) c FROM artist_edge GROUP BY kind")}
    n_art = conn.execute("SELECT COUNT(*) c FROM artist").fetchone()["c"]
    tagged = conn.execute("SELECT COUNT(DISTINCT mbid) c FROM artist_tag").fetchone()["c"]
    graphed = conn.execute("SELECT COUNT(DISTINCT a_mbid) c FROM artist_edge "
                           "WHERE kind='deezer_related'").fetchone()["c"]
    return {"edges": edges, "edgesTotal": sum(edges.values()),
            "similarRows": conn.execute("SELECT COUNT(*) c FROM similar").fetchone()["c"],
            "similarSeeds": conn.execute("SELECT COUNT(DISTINCT seed_mbid) c FROM similar").fetchone()["c"],
            "artistStatRows": conn.execute("SELECT COUNT(*) c FROM artist_stat").fetchone()["c"],
            "tagCoveragePct": round(100.0 * tagged / n_art, 2) if n_art else 0.0,
            "graphCoveragePct": round(100.0 * graphed / n_art, 2) if n_art else 0.0,
            "queue": conn.execute("SELECT COUNT(*) c FROM fetch_queue").fetchone()["c"],
            "queueByKind": {r["kind"]: r["c"] for r in conn.execute(
                "SELECT kind,COUNT(*) c FROM fetch_queue GROUP BY kind")},
            "lastSimilarBuild": float(meta_get(conn, "similar_build_at", 0) or 0),
            "lastStat": float(meta_get(conn, "stat_at", 0) or 0)}


# --- HTTP API ----------------------------------------------------------------------------------
class Handler(BaseHTTPRequestHandler):
    protocol_version = "HTTP/1.1"
    timeout = 30

    def _send(self, body: bytes, content_type: str, status: int = 200) -> None:
        self.send_response(status)
        self.send_header("Content-Type", content_type)
        self.send_header("Content-Length", str(len(body)))
        self.send_header("Access-Control-Allow-Origin", "*")
        self.send_header("Access-Control-Allow-Headers", "Content-Type, X-MusicDB-Token")
        self.send_header("Access-Control-Allow-Methods", "GET, POST, OPTIONS")
        self.end_headers()
        if self.command != "HEAD":
            self.wfile.write(body)

    def _respond(self, payload, status: int = 200) -> None:
        self._send(json.dumps(payload, indent=2).encode(), "application/json", status)

    def _err(self, msg: str, status: int) -> None:
        self._respond({"error": msg}, status)

    def _drain_body(self) -> None:
        try:
            n = int(self.headers.get("Content-Length") or 0)
        except (TypeError, ValueError):
            return
        if 0 < n <= 1_048_576:
            try:
                self.rfile.read(n)
            except OSError:
                pass

    def do_OPTIONS(self):  # noqa: N802
        self._send(b"", "text/plain", 204)

    def log_message(self, fmt, *args):
        log.debug("%s - %s", self.address_string(), fmt % args)

    def do_GET(self):  # noqa: N802
        parsed = urllib.parse.urlparse(self.path)
        path = parsed.path
        query = urllib.parse.parse_qs(parsed.query)
        q1 = lambda k, d="": (query.get(k) or [d])[0]  # noqa: E731
        conn = db()
        try:
            if path == "/health":
                return self._respond(health_payload(conn))
            if path == "/stats":
                bd = q1("breakdown", "0").lower() in ("1", "true", "yes")
                return self._respond(stats_payload(conn, breakdown=bd))
            if path == "/genres":
                return self._respond(genres_payload(conn, q1("min_count", "1") or 1,
                                                    q1("limit", "100") or 100))
            if path == "/artists":
                try:
                    return self._respond(artists_bulk_payload(conn, q1("mbids")))
                except ValueError as exc:
                    return self._err(str(exc), 400)
            if path == "/feed":
                try:
                    return self._respond(feed_payload(conn, q1("source", "hdrr.info"),
                                                      q1("limit", "50") or 50))
                except ValueError as exc:
                    return self._err(str(exc), 400)
            if path == "/latest":
                try:
                    return self._respond(latest_payload(conn, q1("limit", "12") or 12))
                except ValueError as exc:
                    return self._err(str(exc), 400)
            if path == "/chart-history":
                try:
                    return self._respond(chart_history_payload(
                        conn, q1("source", "hardstyle.com"), q1("chart"), q1("days", "14") or 14))
                except ValueError as exc:
                    return self._err(str(exc), 400)
            if path == "/similar-stats":
                return self._respond(similar_stats_payload(conn))
            if path == "/similar":
                try:
                    return self._respond(similar_payload(
                        conn, q1("mbid"), q1("limit", "12") or 12, q1("mode", "balanced"),
                        q1("nonce", "0") or 0, q1("exclude_owned", "0")))
                except ValueError as exc:
                    return self._err(str(exc), 400)
            if path == "/similar-albums":
                try:
                    return self._respond(similar_albums_payload(
                        conn, q1("rg"), q1("limit", "10") or 10, q1("mode", "balanced"),
                        q1("nonce", "0") or 0))
                except ValueError as exc:
                    return self._err(str(exc), 400)
            if path == "/genre-hub":
                try:
                    return self._respond(genre_hub_payload(conn, q1("tag"), q1("limit", "12") or 12))
                except ValueError as exc:
                    return self._err(str(exc), 400)
            if path == "/artist/search":
                return self._respond(artist_search_payload(conn, q1("q"), q1("limit", "5") or 5))
            if path.startswith("/artist/by-navidrome/"):
                nd = urllib.parse.unquote(path[len("/artist/by-navidrome/"):]).strip("/")
                if not nd:
                    return self._err("missing Navidrome artist id", 400)
                return self._respond(artist_by_navidrome(conn, nd))
            if path == "/artist":
                mbid = q1("mbid").strip()
                nd = q1("id").strip()
                if not mbid and nd:
                    return self._respond(artist_by_navidrome(conn, nd))
                if not mbid:
                    return self._err("missing 'mbid' (MusicBrainz id) or 'id' (Navidrome artist id)", 400)
                return self._respond(artist_payload(
                    conn, mbid, compat=q1("compat", "0").lower() in ("1", "true", "yes")))
            if path.startswith("/artist/"):
                mbid = urllib.parse.unquote(path[len("/artist/"):]).strip("/")
                try:
                    return self._respond(artist_payload(
                        conn, mbid, compat=q1("compat", "0").lower() in ("1", "true", "yes")))
                except ValueError as exc:
                    return self._err(str(exc), 400)
            if path.startswith("/top-songs/"):
                mbid = urllib.parse.unquote(path[len("/top-songs/"):]).strip("/")
                try:
                    return self._respond(top_songs_payload(
                        conn, "" if mbid == "-" else mbid, q1("name"), q1("limit", "20") or 20))
                except ValueError as exc:
                    return self._err(str(exc), 400)
            if path == "/artist-image":
                try:
                    return self._respond(artist_image_payload(conn, q1("mbid")))
                except ValueError as exc:
                    return self._err(str(exc), 400)
            if path in ("/release-group", "/album"):
                try:
                    return self._respond(album_payload(conn, q1("mbid")))
                except ValueError as exc:
                    return self._err(str(exc), 400)
            if path.startswith("/album/"):
                mbid = urllib.parse.unquote(path[len("/album/"):]).strip("/")
                try:
                    return self._respond(album_payload(conn, mbid))
                except ValueError as exc:
                    return self._err(str(exc), 400)
            if path == "/remixes":
                try:
                    return self._respond(remixes_payload(conn, q1("title"), q1("artist"),
                                                         q1("limit", "25") or 25))
                except ValueError as exc:
                    return self._err(str(exc), 400)
            if path in ("/genre", "/tag"):
                try:
                    return self._respond(genre_payload(conn, q1("tag"), q1("limit", "30") or 30))
                except ValueError as exc:
                    return self._err(str(exc), 400)
            if path == "/mixes":
                try:
                    return self._respond(mixes_payload(conn, q1("artist") or q1("q"),
                                                       q1("limit", "10") or 10, q1("source")))
                except ValueError as exc:
                    return self._err(str(exc), 400)
            if path.startswith("/resolve/status/"):
                nd = urllib.parse.unquote(path[len("/resolve/status/"):]).strip("/")
                return self._respond(resolve_status_payload(conn, nd))
            if path in ("/charts", "/chart"):
                try:
                    return self._respond(chart_payload(
                        conn, q1("source", "hardstyle.com"), q1("chart"), q1("limit", "100") or 100))
                except ValueError as exc:
                    return self._err(str(exc), 400)
            if path == "/resolve/status":
                return self._respond(resolve_status_payload(conn, q1("navidrome_id")))
            return self._err("not found", 404)
        except Exception as exc:  # noqa: BLE001
            log.exception("GET %s failed", path)
            return self._err(f"{type(exc).__name__}: {exc}", 500)

    def do_POST(self):  # noqa: N802
        path = urllib.parse.urlparse(self.path).path
        # read the token ONCE and compare against that single read: a failed second read used to
        # silently disable auth (audit correction 3)
        try:
            with open(TOKEN_PATH, "r", encoding="utf-8") as fh:
                want = fh.read().strip()
        except OSError:
            want = ""
        if want:
            tok = (self.headers.get("X-MusicDB-Token") or "").strip()
            if not hmac.compare_digest(tok.encode(), want.encode()):
                self._drain_body()
                return self._err("missing or bad X-MusicDB-Token", 403)
        try:
            length = int(self.headers.get("Content-Length") or 0)
            body = json.loads(self.rfile.read(length) or b"{}") if length else {}
        except ValueError:
            return self._err("body is not JSON", 400)
        if not isinstance(body, dict):
            return self._err("expected a JSON object", 400)
        conn = db()
        try:
            if path == "/enqueue":
                kind = str(body.get("kind") or "").strip()
                if kind not in ALLOWED_KINDS:
                    return self._err(f"kind must be one of {', '.join(ALLOWED_KINDS)}", 400)
                prio = int(body.get("priority") or 8)
                keys_in = body.get("keys")
                if isinstance(keys_in, list):
                    # batch form (chart artist names / Lidarr mbids): {"kind": ..., "keys": [...]}
                    # feeds skip keys already satisfied (fresh artist / fresh warm verdict) and
                    # never clear an existing backoff (reset=False) — cost guard 2026-12-19
                    keys = list(dict.fromkeys(str(k).strip() for k in keys_in if str(k).strip()))
                    queued_n = 0
                    for k in keys:
                        if kind == "artist":
                            k = k.lower()
                        if _feed_key_fresh(conn, kind, k):
                            continue
                        enqueue(conn, kind, k, priority=prio, reset=False)
                        queued_n += 1
                    return self._respond({"queued": True, "kind": kind, "count": queued_n,
                                          "skipped": len(keys) - queued_n}, 202)
                key = str(body.get("key") or "").strip()
                if not key:
                    return self._err("missing 'key' (or 'keys' list)", 400)
                if kind == "album" and conn.execute(
                        "SELECT 1 FROM artist WHERE mbid=?", (key.lower(),)).fetchone() is not None:
                    # an artist mbid can never be a release-group id: don't burn an MB call on it
                    return self._respond({"queued": False, "kind": kind, "key": key,
                                          "reason": "key is a known MusicBrainz artist id"}, 202)
                enqueue(conn, kind, key, priority=prio, reset=True)
                return self._respond({"queued": True, "kind": kind, "key": key}, 202)
            if path == "/resolve":
                nd = str(body.get("navidrome_id") or body.get("id") or "").strip()
                if not nd:
                    return self._err("missing 'navidrome_id'", 400)
                enqueue(conn, "resolve", nd, priority=9, reset=True)
                payload = artist_by_navidrome(conn, nd)
                payload["queued"] = True
                return self._respond(payload)
            self._drain_body()
            return self._err("not found", 404)
        except Exception as exc:  # noqa: BLE001
            log.exception("POST %s failed", path)
            return self._err(f"{type(exc).__name__}: {exc}", 500)


def main() -> None:
    init_db()
    threading.Thread(target=worker_loop, name="musicdb-worker", daemon=True).start()
    log.info("musicdb serving on :%d db=%s worker=batch:%d ttl:%.0fs", PORT, DB_PATH, BATCH, TICK)
    ThreadingHTTPServer(("0.0.0.0", PORT), Handler).serve_forever()


if __name__ == "__main__":
    main()
