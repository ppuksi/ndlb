#!/usr/bin/env python3
"""gigs_server.py — Gigs & Festivals service (default :8692).

Stdlib HTTP + sqlite + a worker thread. Owns the gigs tables, the crawler jobs,
the library snapshot (gig_lib_artist) and the /gigs/* API. It never touches
musicdb (:8691) or the bridge (:8687) except as read-only snapshot sources.
"""
import hashlib
import http.cookiejar
import json
import logging
import math
import os
import re
import secrets
import sqlite3
import sys
import threading
import time
import unicodedata
import urllib.error
import urllib.parse
import urllib.request
from datetime import date, datetime, timedelta, timezone
from html import unescape as html_unescape
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from zoneinfo import ZoneInfo

SERVICE_VERSION = "1.0.0"

BASE = os.environ.get("GIGS_HOME", "/srv/gigs")
DB_PATH = os.environ.get("GIGS_DB", os.path.join(BASE, "gigs.db"))
SCHEMA_PATH = os.environ.get("GIGS_SCHEMA", os.path.join(BASE, "gigs_schema.sql"))
PORT = int(os.environ.get("GIGS_PORT", "8692"))
# Default origin when GIGS_HOME_* are unset: Helsinki (set your own in .env).
HOME_LAT = float(os.environ.get("GIGS_HOME_LAT", "60.1699"))
HOME_LON = float(os.environ.get("GIGS_HOME_LON", "24.9384"))
HOME_LABEL = os.environ.get("GIGS_HOME_LABEL", "Helsinki")
CACHE_TTL = int(os.environ.get("GIGS_CACHE_TTL", "300"))
FUTURE_DAYS = int(os.environ.get("GIGS_FUTURE_DAYS", "180"))
RA_AREAS = [x.strip() for x in os.environ.get("GIGS_RA_AREAS", "").split(",") if x.strip()]
RA_WINDOW_DAYS = int(os.environ.get("GIGS_RA_WINDOW_DAYS", "180"))
LE_PAGE_SIZE = int(os.environ.get("GIGS_LE_PAGE_SIZE", "100"))
TIKETTI_RPS = float(os.environ.get("GIGS_TIKETTI_RPS", "0.5"))
NAVIDROME_URL = os.environ.get("NAVIDROME_URL", "").rstrip("/")
NAVIDROME_USER = os.environ.get("NAVIDROME_USER", "")
NAVIDROME_PASS = os.environ.get("NAVIDROME_PASS", "")
LIB_BRIDGE = os.environ.get("GIGS_LIB_BRIDGE", "").rstrip("/")
LIB_MUSICDB = os.environ.get("GIGS_LIB_MUSICDB", "").rstrip("/")
BROWSERFETCH_URL = os.environ.get("BROWSERFETCH_URL", "").rstrip("/")
TICKETMASTER_API_KEY = os.environ.get("TICKETMASTER_API_KEY", "")
BANDSINTOWN_APP_ID = os.environ.get("BANDSINTOWN_APP_ID", "")
LE_BASE = "https://api.hel.fi/linkedevents/v1/event/"
LE_KEYWORDS = [k.strip() for k in os.environ.get(
    "GIGS_LE_KEYWORDS", "yso:p11185,yso:p1304,yso:p27962,yso:p19863").split(",") if k.strip()]
LE_INCLUDE = "keywords,location"
RA_URL = "https://ra.co/graphql"
RA_TZ_BY_COUNTRY = {"FI": "Europe/Helsinki", "SE": "Europe/Stockholm", "NO": "Europe/Oslo",
                    "DK": "Europe/Copenhagen", "EE": "Europe/Tallinn", "DE": "Europe/Berlin",
                    "NL": "Europe/Amsterdam", "GB": "Europe/London", "US": "America/New_York"}
# RA GraphQL (probed 2026-12-20): facetedSearch(types:[EVENT], filters:{areas:{any:[<int>]}, date:{gte,lte}})
# returns FacetedSearchResult{id:"Event_<num>"}; events(type: BYIDS, ids:[<num>]) returns the Event objects.
# startTime/endTime come WITHOUT a timezone and are LOCAL venue time (Sydney events start 21-23 local).
RA_FS_QUERY = """
query($filters:FilterInputDtoInput, $page:Int, $size:Int){
  facetedSearch(types:[EVENT], page:$page, pageSize:$size, filters:$filters) {
    totalResults
    results { id }
  }
}
"""
RA_BYIDS_QUERY = """
query($ids:[ID], $l:Int){
  events(type:BYIDS, ids:$ids, limit:$l){
    id title date startTime endTime isFestival contentUrl content
    venue { id name address location { latitude longitude } area { id name } country { name urlCode } }
    artists { id name }
    genres { id name }
    flyerFront
  }
}
"""
UA = "Mozilla/5.0 (X11; Linux x86_64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/159.0 Safari/537.36"

# City-centre coordinates for distances when a source gives no lat/lon (Tiketti offers the venue city only).
# Nominatim, 2026-12-20 (probe_city_centroids.py): lat, lon per Finnish city.
CITY_CENTROIDS = {
    "Helsinki": (60.1666, 24.9435), "Espoo": (60.205, 24.656), "Vantaa": (60.293, 25.0437),
    "Kauniainen": (60.2111, 24.7293), "Tampere": (61.4978, 23.7616), "Turku": (60.4516, 22.267),
    "Oulu": (65.0118, 25.4702), "Jyväskylä": (62.2417, 25.7496), "Kuopio": (62.8925, 27.6784),
    "Lahti": (60.9826, 25.6613), "Pori": (61.4866, 21.7972), "Joensuu": (62.6006, 29.762),
    "Lappeenranta": (61.0583, 28.1862), "Hämeenlinna": (60.9966, 24.4651),
    "Seinäjoki": (62.7907, 22.8397), "Rovaniemi": (66.5026, 25.7304), "Vaasa": (63.0958, 21.6159),
    "Kokkola": (63.8391, 23.1337), "Mikkeli": (61.6878, 27.2732), "Kajaani": (64.2247, 27.7339),
    "Rauma": (61.1289, 21.5039), "Savonlinna": (61.8699, 28.88), "Kemi": (65.7333, 24.5666),
    "Tornio": (65.8458, 24.1464), "Iisalmi": (63.5589, 27.191), "Varkaus": (62.3152, 27.8748),
    "Salo": (60.2947, 23.2696), "Porvoo": (60.3944, 25.662), "Kotka": (60.4673, 26.9459),
    "Hyvinkää": (60.6311, 24.8604), "Riihimäki": (60.7385, 24.7731), "Imatra": (61.1959, 28.7767),
    "Jämsä": (61.8638, 25.1897), "Forssa": (60.8145, 23.6241), "Nokia": (61.4782, 23.5096),
    "Kaarina": (60.4072, 22.3678), "Raisio": (60.4855, 22.1693), "Hanko": (59.8248, 22.9679),
    "Kouvola": (60.8679, 26.7041), "Lohja": (60.2512, 24.0677), "Järvenpää": (60.4711, 25.0876),
    "Kerava": (60.4032, 25.1012),
    # more Tiketti towns (probe_city_centroids2.py)
    "Levi": (67.7844, 24.8557), "Raahe": (64.6845, 24.4816), "Petäjävesi": (62.2505, 25.2005),
    "Ylläsjärvi": (67.5245, 24.3063), "Äänekoski": (62.6032, 25.7301), "Lempäälä": (61.3136, 23.7548),
    "Vieremä": (63.75, 27.0167), "Vesilahti": (61.297, 23.6388), "Vihti": (60.417, 24.3237),
    "Pyhtää": (60.4946, 26.7392), "Vuokatti": (64.1475, 28.2739), "Nakkila": (61.3665, 22.0),
    "Kuusankoski": (60.9069, 26.6242), "Vierumäki": (61.1046, 25.9324), "Harjavalta": (61.3125, 22.1357),
    "Tallinna": (59.4372, 24.7573),
}
CITY_NORM = {"".join(ch for ch in unicodedata.normalize("NFKD", k).casefold()
                     if not unicodedata.combining(ch)): v for k, v in CITY_CENTROIDS.items()}


def city_centroid(city):
    if not city:
        return None
    return CITY_NORM.get(name_norm(city))

logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(name)s: %(message)s")
log = logging.getLogger("gigs")

TZ = ZoneInfo("Europe/Helsinki")


# --------------------------------------------------------------------------- db

def db():
    conn = sqlite3.connect(DB_PATH, timeout=30)
    conn.row_factory = sqlite3.Row
    conn.execute("PRAGMA foreign_keys = ON")
    conn.execute("PRAGMA busy_timeout = 30000")
    return conn


def ensure_schema():
    sql = ""
    for p in (SCHEMA_PATH, os.path.join(os.path.dirname(os.path.abspath(__file__)), "schema.sql")):
        if os.path.exists(p):
            with open(p, encoding="utf-8") as fh:
                sql = fh.read()
            break
    if not sql:
        raise RuntimeError("no schema file found (%s)" % SCHEMA_PATH)
    conn = db()
    conn.executescript(sql)
    conn.commit()
    conn.close()


# ------------------------------------------------------------------ normalisation

def name_norm(s):
    s = unicodedata.normalize("NFKC", s or "").casefold()
    s = unicodedata.normalize("NFKD", s)
    s = "".join(ch for ch in s if not unicodedata.combining(ch))
    s = re.sub(r"[^a-z0-9]+", " ", s).strip()
    return s


def norm_title(s):
    return name_norm(s)


def haversine(lat1, lon1, lat2, lon2):
    if None in (lat1, lon1, lat2, lon2):
        return None
    r = 6371.0
    p1, p2 = math.radians(lat1), math.radians(lat2)
    dp = p2 - p1
    dl = math.radians(lon2 - lon1)
    a = math.sin(dp / 2) ** 2 + math.cos(p1) * math.cos(p2) * math.sin(dl / 2) ** 2
    return 2 * r * math.asin(min(1.0, math.sqrt(a)))


# --------------------------------------------------------------------------- http

def http_get_json(url, headers=None, timeout=20):
    req = urllib.request.Request(url, headers=dict({"User-Agent": UA, "Accept": "application/json"},
                                                   **(headers or {})))
    with urllib.request.urlopen(req, timeout=timeout) as r:
        return json.loads(r.read().decode("utf-8", "replace"))


def http_post_json(url, body, headers=None, timeout=20):
    h = dict({"User-Agent": UA, "Content-Type": "application/json", "Accept": "application/json"},
             **(headers or {}))
    req = urllib.request.Request(url, data=json.dumps(body).encode("utf-8"), headers=h, method="POST")
    with urllib.request.urlopen(req, timeout=timeout) as r:
        return json.loads(r.read().decode("utf-8", "replace"))


def ra_gql(query, variables=None):
    """POST one GraphQL document to ra.co; raises on transport or GraphQL errors."""
    d = http_post_json(RA_URL, {"query": query, "variables": variables or {}},
                       headers={"Referer": "https://ra.co/events/fi/helsinki"})
    if d.get("errors"):
        raise RuntimeError("ra graphql: %s" % str(d["errors"])[:300])
    return d.get("data") or {}


# ----------------------------------------------------------------------- source state

def mark_source(source, ok=None, err=None, cursor=None, fetched=None):
    conn = db()
    now = int(time.time())
    row = conn.execute("SELECT * FROM gig_source_state WHERE source=?", (source,)).fetchone()
    if row is None:
        conn.execute("INSERT INTO gig_source_state(source,last_ok_at,last_err_text,error_count,cursor,fetched)"
                     " VALUES(?,?,?,?,?,?)", (source, None, None, 0, None, 0))
    if ok:
        conn.execute("UPDATE gig_source_state SET last_ok_at=?, last_err_text=NULL, error_count=0,"
                     " fetched=COALESCE(?,fetched), cursor=COALESCE(?,cursor) WHERE source=?",
                     (now, fetched, cursor, source))
    if err:
        conn.execute("UPDATE gig_source_state SET last_err_text=?, error_count=error_count+1 WHERE source=?",
                     (str(err)[:500], source))
    if cursor is not None and not ok:
        conn.execute("UPDATE gig_source_state SET cursor=? WHERE source=?", (cursor, source))
    conn.commit()
    conn.close()


# ------------------------------------------------------------------- library snapshot

def subsonic_artists():
    """Subsonic getArtists against Navidrome -> list of dicts (name, mbid, id, albumCount)."""
    if not (NAVIDROME_USER and NAVIDROME_PASS):
        raise RuntimeError("NAVIDROME_USER/NAVIDROME_PASS missing")
    salt = secrets.token_hex(4)
    tok = hashlib.md5((NAVIDROME_PASS + salt).encode("utf-8")).hexdigest()
    q = urllib.parse.urlencode({"u": NAVIDROME_USER, "t": tok, "s": salt, "v": "1.16.1",
                                "c": "gigs", "f": "json"})
    body = http_get_json("%s/rest/getArtists.view?%s" % (NAVIDROME_URL, q), timeout=30)
    resp = (body.get("subsonic-response") or body.get("response") or {})
    if resp.get("status") not in (None, "ok"):
        raise RuntimeError("subsonic error: %s" % (resp.get("error") or resp.get("status")))
    out = []
    for idx in ((resp.get("artists") or {}).get("index") or []):
        for a in (idx.get("artist") or []):
            name = (a.get("name") or "").strip()
            if not name:
                continue
            out.append({"name": name, "mbid": (a.get("musicBrainzId") or "").strip().lower() or None,
                        "id": a.get("id"), "albumCount": int(a.get("albumCount") or 0)})
    return out


def job_gigs_lib():
    ts = int(time.time())
    # 1. owned (Navidrome)
    owned = subsonic_artists()
    conn = db()
    n_own = 0
    for a in owned:
        nn = name_norm(a["name"])
        if not nn:
            continue
        conn.execute(
            "INSERT INTO gig_lib_artist(name_norm,name,mbid,owned,adjacent,synced_at) VALUES(?,?,?,1,0,?)"
            " ON CONFLICT(name_norm) DO UPDATE SET name=excluded.name,"
            " mbid=COALESCE(excluded.mbid, gig_lib_artist.mbid), owned=1, synced_at=excluded.synced_at",
            (nn, a["name"], a["mbid"], ts))
        n_own += 1
    conn.execute("UPDATE gig_lib_artist SET owned=0 WHERE owned=1 AND synced_at < ?", (ts,))
    conn.commit()
    conn.close()
    mark_source("lib:navidrome", ok=True, fetched=n_own)
    log.info("gigs_lib: navidrome owned=%d", n_own)

    # 2. adjacent (bridge /adjacent-artists)
    try:
        adj = http_get_json("%s/adjacent-artists" % LIB_BRIDGE, timeout=30)
        items = adj.get("items") if isinstance(adj, dict) else None
        if items is None:
            raise RuntimeError("bridge /adjacent-artists: no items (pending=%s)" % (adj or {}).get("pending"))
        conn = db()
        for it in items:
            nm = (it.get("name") or "").strip()
            nn = name_norm(nm)
            if not nn:
                continue
            conn.execute(
                "INSERT INTO gig_lib_artist(name_norm,name,adjacent,adjacent_from,synced_at) VALUES(?,?,1,?,?)"
                " ON CONFLICT(name_norm) DO UPDATE SET name=excluded.name, adjacent=1,"
                " adjacent_from=excluded.adjacent_from, synced_at=excluded.synced_at",
                (nn, nm, (it.get("from") or "").strip() or None, ts))
        conn.execute("UPDATE gig_lib_artist SET adjacent=0, adjacent_from=NULL WHERE adjacent=1 AND synced_at < ?", (ts,))
        conn.commit()
        conn.close()
        mark_source("lib:bridge-adjacent", ok=True, fetched=len(items))
        log.info("gigs_lib: adjacent=%d", len(items))
    except Exception as exc:  # keep the old snapshot on failure
        mark_source("lib:bridge-adjacent", err=exc)
        log.warning("gigs_lib: adjacent failed: %s", exc)

    # 3. genres (musicdb /genres?limit=100)
    try:
        g = http_get_json("%s/genres?limit=100" % LIB_MUSICDB, timeout=30)
        genres = g.get("genres") or []
        mark_source("lib:musicdb-genres", ok=True, cursor=json.dumps(genres), fetched=len(genres))
        log.info("gigs_lib: genres=%d", len(genres))
    except Exception as exc:
        mark_source("lib:musicdb-genres", err=exc)
        log.warning("gigs_lib: genres failed: %s", exc)

    conn = db()
    conn.execute("DELETE FROM gig_lib_artist WHERE owned=0 AND adjacent=0")
    conn.commit()
    conn.close()
    return {"owned": n_own}


def snapshot_map():
    conn = db()
    rows = conn.execute("SELECT name_norm, name, owned, adjacent, mbid, adjacent_from FROM gig_lib_artist").fetchall()
    conn.close()
    return {r["name_norm"]: dict(r) for r in rows}


def genre_counts():
    conn = db()
    row = conn.execute("SELECT cursor FROM gig_source_state WHERE source='lib:musicdb-genres'").fetchone()
    conn.close()
    if row and row["cursor"]:
        try:
            return {name_norm(x.get("genre") or ""): int(x.get("count") or 0) for x in json.loads(row["cursor"])}
        except Exception:
            return {}
    return {}


# ----------------------------------------------------------------------- event upsert

def source_row(conn, event_id, source, source_id, source_url, ts):
    conn.execute(
        "INSERT INTO gig_event_source(event_id,source,source_id,source_url,fetched_at) VALUES(?,?,?,?,?)"
        " ON CONFLICT(source,source_id) DO UPDATE SET event_id=excluded.event_id,"
        " source_url=COALESCE(excluded.source_url, gig_event_source.source_url), fetched_at=excluded.fetched_at",
        (event_id, source, source_id, source_url, ts))


def find_by_fingerprint(conn, fp, own_id):
    r = conn.execute("SELECT id FROM gig_event WHERE fingerprint=? AND id<>? LIMIT 1", (fp, own_id)).fetchone()
    return r["id"] if r else None


def upsert_venue(conn, vid, name, city, country, address, lat, lon, source, source_id, ts):
    if not vid or not name:
        return None
    conn.execute(
        "INSERT INTO gig_venue(id,name,city,region,country,address,lat,lon,slug,home_url,source,source_id,updated_at)"
        " VALUES(?,?,?,?,?,?,?,?,?,?,?,?,?)"
        " ON CONFLICT(id) DO UPDATE SET name=excluded.name, city=COALESCE(excluded.city, gig_venue.city),"
        " country=COALESCE(excluded.country, gig_venue.country),"
        " address=COALESCE(excluded.address, gig_venue.address),"
        " lat=COALESCE(excluded.lat, gig_venue.lat), lon=COALESCE(excluded.lon, gig_venue.lon),"
        " updated_at=excluded.updated_at",
        (vid, name, city, None, country, address, lat, lon, None, None, source, source_id, ts))
    return vid


def upsert_event(conn, ev, lineup, ts):
    """ev: dict of gig_event columns (without first_seen_at/last_seen_at/fetched_at). Returns row id."""
    fp = ev["fingerprint"]
    merge_into = find_by_fingerprint(conn, fp, ev["id"])
    eid = merge_into or ev["id"]
    old = conn.execute("SELECT * FROM gig_event WHERE id=?", (eid,)).fetchone()
    if old is None:
        cols = ["id", "title", "kind", "start_ts", "end_ts", "all_day", "venue_id", "city", "country", "lat", "lon",
                "image_url", "event_url", "site_url", "ticket_url", "ticket_vendor", "price_min", "price_max",
                "currency", "sold_out", "sale_start_ts", "description", "status", "genres", "fingerprint",
                "first_seen_at", "last_seen_at", "fetched_at"]
        vals = [ev.get("id"), ev.get("title"), ev.get("kind") or "other", int(ev["start_ts"]), ev.get("end_ts"),
                int(ev.get("all_day") or 0), ev.get("venue_id"), ev.get("city"), ev.get("country"), ev.get("lat"),
                ev.get("lon"), ev.get("image_url"), ev.get("event_url"), ev.get("site_url"), ev.get("ticket_url"),
                ev.get("ticket_vendor"), ev.get("price_min"), ev.get("price_max"), ev.get("currency"),
                int(ev.get("sold_out") or 0), ev.get("sale_start_ts"), ev.get("description"),
                ev.get("status") or "onsale", ev.get("genres"), fp, ts, ts, ts]
        conn.execute("INSERT INTO gig_event(%s) VALUES(%s)" % (",".join(cols), ",".join("?" * len(cols))), vals)
    else:
        conn.execute(
            "UPDATE gig_event SET last_seen_at=?, fetched_at=?, title=COALESCE(NULLIF(title,''),?),"
            " kind=COALESCE(NULLIF(kind,''),?), start_ts=?, end_ts=COALESCE(?, end_ts),"
            " venue_id=COALESCE(?, venue_id), city=COALESCE(city,?), country=COALESCE(country,?),"
            " lat=COALESCE(lat,?), lon=COALESCE(lon,?), image_url=COALESCE(image_url,?),"
            " event_url=COALESCE(event_url,?), site_url=COALESCE(site_url,?), ticket_url=COALESCE(ticket_url,?),"
            " ticket_vendor=COALESCE(ticket_vendor,?), price_min=COALESCE(price_min,?),"
            " price_max=COALESCE(price_max,?), currency=COALESCE(currency,?), sold_out=COALESCE(?, sold_out),"
            " sale_start_ts=COALESCE(?, sale_start_ts), description=COALESCE(description,?),"
            " status=COALESCE(NULLIF(?, ''), status), genres=COALESCE(genres, ?), fingerprint=?"
            " WHERE id=?",
            (ts, ts, ev.get("title"), ev.get("kind"), int(ev["start_ts"]), ev.get("end_ts"), ev.get("venue_id"),
             ev.get("city"), ev.get("country"), ev.get("lat"), ev.get("lon"), ev.get("image_url"),
             ev.get("event_url"), ev.get("site_url"), ev.get("ticket_url"), ev.get("ticket_vendor"),
             ev.get("price_min"), ev.get("price_max"), ev.get("currency"), int(ev.get("sold_out") or 0),
             ev.get("sale_start_ts"), ev.get("description"), ev.get("status") or "", ev.get("genres"),
             fp, eid))
    for i, (nm, mbid) in enumerate(lineup or []):
        if not nm:
            continue
        conn.execute(
            "INSERT INTO gig_lineup(event_id,position,artist_name,artist_mbid,billing) VALUES(?,?,?,?,NULL)"
            " ON CONFLICT(event_id,artist_name) DO NOTHING", (eid, i, nm, mbid))
    return eid


def prune_past(conn):
    now = int(time.time())
    conn.execute("UPDATE gig_event SET status='past' WHERE start_ts < ? AND status='onsale'", (now,))
    conn.execute("DELETE FROM gig_event WHERE status='past' AND start_ts < ?", (now - 30 * 86400,))


# --------------------------------------------------------------------- LinkedEvents (Helsinki)

MUSIC_KW = ("musiikki", "konsertti", "concert", "keikka", "klubi", "club", "kerho", "festivaali", "festival",
            "rock", "pop", "jazz", "tekno", "techno", "trance", "elektro", "electronic", "hip hop", "hiphop",
            "rap", "punk", "metal", "blues", "soul", "funk", "reggae", "ooppera", "opera", "sinfonia",
            "symphony", "kuoro", "choir", "dj", "rave", "indie", "folk", "kansanmusiikki", "bändi", "band",
            "laulaja", "singer", "r&b", "country", "klassinen", "classical", "musiikkifestivaali")


def _loc_text(block, langs=("fi", "en", "sv")):
    if isinstance(block, dict):
        for lg in langs:
            v = block.get(lg)
            if v:
                return str(v).strip()
        for v in block.values():
            if v:
                return str(v).strip()
    elif isinstance(block, str):
        return block.strip()
    return None


def _iso_ts(s):
    if not s:
        return None
    try:
        return int(datetime.fromisoformat(s.replace("Z", "+00:00")).timestamp())
    except Exception:
        return None


def _le_kind(title, kw_ids, kws):
    names = [k.lower() for k in kws]
    t = (title or "").lower()
    if "yso:p1304" in kw_ids or any("festivaali" in k or "festival" in k for k in names) \
            or "festival" in t or "festivaali" in t:
        return "festival"
    if "yso:p20421" in kw_ids or "yso:p19863" in kw_ids \
            or any(("klubi" in k or "club" in k or "kerho" in k) for k in names):
        return "club"
    return "concert"


def fetch_linkedevents(max_pages=4):
    """Walk GIGS_LE_KEYWORDS (music keywords, ids probed 2026-12-20), include=keywords,location."""
    today = datetime.now(TZ).strftime("%Y-%m-%d")
    ts = int(time.time())
    n_ev = n_seen = pages = 0
    conn = db()
    for kid in LE_KEYWORDS:
        url = "%s?%s" % (LE_BASE, urllib.parse.urlencode({
            "keyword": kid, "start": today, "page_size": LE_PAGE_SIZE, "sort": "start_time",
            "include": LE_INCLUDE}))
        kid_pages = 0
        while url and kid_pages < max_pages:
            kid_pages += 1
            pages += 1
            page = http_get_json(url, timeout=30)
            for e in (page.get("data") or []):
                kw_ids = []
                kws = []
                for k in (e.get("keywords") or []):
                    if isinstance(k, dict):
                        kname = _loc_text(k.get("name")) or ""
                        kidv = k.get("id") or (str(k.get("@id", "")).rstrip("/").rsplit("/", 1)[-1])
                        kw_ids.append(kidv or "")
                        if kname:
                            kws.append(kname)
                kws_l = [k.lower() for k in kws if k]
                title = _loc_text(e.get("name")) or ""
                if not title or not e.get("start_time"):
                    continue
                n_seen += 1
                start_ts = _iso_ts(e.get("start_time"))
                if not start_ts or start_ts < ts - 3600:
                    continue
                end_ts = _iso_ts(e.get("end_time"))
                loc = e.get("location") or {}
                pos = (loc.get("position") or {}).get("coordinates") or [None, None]
                lat = pos[1] if len(pos) > 1 else None
                lon = pos[0] if len(pos) > 0 else None
                city = None
                for dv in (loc.get("divisions") or []):
                    if isinstance(dv, dict) and dv.get("type") == "muni":
                        city = _loc_text(dv.get("name")) or city
                        break
                if not city:
                    city = _loc_text(loc.get("locality"))
                lid = loc.get("id") or (str(loc.get("@id", "")).rstrip("/").rsplit("/", 1)[-1] if loc.get("@id") else None)
                venue_id = ("le:" + lid) if lid else None
                if venue_id:
                    upsert_venue(conn, venue_id, _loc_text(loc.get("name")) or lid,
                                 city, "FI", _loc_text(loc.get("street_address")), lat, lon,
                                 "linkedevents", lid, ts)
                offers = e.get("offers") or []
                ticket_url = ticket_vendor = None
                price_min = price_max = None
                currency = "EUR"
                sold_out = 0
                for o in offers:
                    iu = _loc_text(o.get("info_url"))
                    if iu:
                        ticket_url = iu
                        ticket_vendor = "LinkedEvents offer"
                        p = o.get("price")
                        ptxt = _loc_text(p) or ""
                        nums = [float(x.replace(",", ".")) for x in re.findall(r"\d+(?:[.,]\d+)?", ptxt)]
                        if nums:
                            price_min = min(nums) if price_min is None else min(price_min, min(nums))
                            price_max = max(nums) if price_max is None else max(price_max, max(nums))
                        if o.get("is_free"):
                            price_min = 0.0
                            price_max = price_max if price_max is not None else 0.0
                        break
                img = None
                for im in (e.get("images") or []):
                    if im.get("url"):
                        img = im["url"]
                        break
                ext = None
                for el in (e.get("external_links") or []):
                    if el.get("link"):
                        ext = el["link"]
                        break
                ev = {
                    "id": "le:" + str(e.get("id")),
                    "title": title,
                    "kind": _le_kind(title, kw_ids, kws_l),
                    "start_ts": start_ts,
                    "end_ts": end_ts,
                    "all_day": 1 if e.get("all_day") else 0,
                    "venue_id": venue_id,
                    "city": city,
                    "country": "FI",
                    "lat": lat,
                    "lon": lon,
                    "image_url": img,
                    "event_url": _loc_text(e.get("info_url")),
                    "site_url": ext,
                    "ticket_url": ticket_url,
                    "ticket_vendor": ticket_vendor,
                    "price_min": price_min,
                    "price_max": price_max,
                    "currency": currency,
                    "sold_out": sold_out,
                    "sale_start_ts": None,
                    "description": _loc_text(e.get("short_description")) or _loc_text(e.get("description")),
                    "status": "cancelled" if (e.get("event_status") or "").lower() in ("eventcancelled", "cancelled")
                    else "onsale",
                    "genres": json.dumps(sorted({k for k in kws_l if len(k) < 30})),
                    "fingerprint": "%s|%s|%s" % (norm_title(title),
                                                 datetime.fromtimestamp(start_ts, tz=timezone.utc).strftime("%Y-%m-%d"),
                                                 name_norm(city or "")),
                }
                try:
                    eid = upsert_event(conn, ev, [], ts)
                    source_row(conn, eid, "linkedevents", str(e.get("id")), ev["event_url"], ts)
                    n_ev += 1
                except Exception as exc:
                    log.warning("linkedevents row failed: %s (%s)", exc, title)
            url = (page.get("meta") or {}).get("next")
    prune_past(conn)
    conn.commit()
    conn.close()
    mark_source("linkedevents", ok=True, fetched=n_ev)
    log.info("gigs_open: linkedevents events=%d (seen=%d) pages=%d", n_ev, n_seen, pages)
    return {"events": n_ev, "pages": pages}


# ------------------------------------------------------------------------ job stubs (phase 2)

def job_gigs_ra():
    """Resident Advisor GraphQL: facetedSearch (area + date) -> ids -> events(type: BYIDS) -> upsert."""
    if not RA_AREAS:
        mark_source("ra", err="GIGS_RA_AREAS not configured")
        return {"skipped": "no RA areas"}
    now = datetime.now(TZ)
    from_iso = now.strftime("%Y-%m-%dT00:00:00.000Z")
    to_iso = (now + timedelta(days=RA_WINDOW_DAYS)).strftime("%Y-%m-%dT00:00:00.000Z")
    ids = []
    for aid in RA_AREAS:
        page = 1
        while page <= 5:
            d = ra_gql(RA_FS_QUERY, {"filters": {"areas": {"any": [int(aid)]},
                                                  "date": {"gte": from_iso, "lte": to_iso}},
                                      "page": page, "size": 100})
            res = (d.get("facetedSearch") or {}).get("results") or []
            for r in res:
                rid = r.get("id") or ""
                if "_" in rid:
                    ids.append(rid.split("_", 1)[1])
            if len(res) < 100:
                break
            page += 1
    ids = list(dict.fromkeys(ids))
    events = []
    for i in range(0, len(ids), 100):
        chunk = ids[i:i + 100]
        d = ra_gql(RA_BYIDS_QUERY, {"ids": chunk, "l": len(chunk)})
        events.extend(d.get("events") or [])
    ts = int(time.time())
    conn = db()
    n = 0
    for e in events:
        try:
            eid = ra_ingest_event(conn, e, ts)
            if eid:
                n += 1
        except Exception as exc:  # noqa: BLE001
            log.warning("ra row failed: %s (%s)", exc, e.get("title"))
    prune_past(conn)
    conn.commit()
    conn.close()
    mark_source("ra", ok=True, fetched=n)
    log.info("gigs_ra: events=%d (ids=%d)", n, len(ids))
    return {"events": n}


def _ra_ts(s, tz):
    if not s:
        return None
    try:
        dt = datetime.fromisoformat(s.replace("Z", "+00:00"))
        if dt.tzinfo is None:
            dt = dt.replace(tzinfo=tz)
        return int(dt.timestamp())
    except Exception:
        return None


def _ra_float(v):
    try:
        return float(v)
    except Exception:
        return None


def ra_ingest_event(conn, e, ts):
    """One RA Event object -> gig_event/gig_venue/gig_lineup/gig_event_source rows."""
    title = (e.get("title") or "").strip()
    if not title or not e.get("startTime"):
        return None
    v = e.get("venue") or {}
    country = ((v.get("country") or {}).get("urlCode") or "FI").upper()
    tz = ZoneInfo(RA_TZ_BY_COUNTRY.get(country, "Europe/Helsinki")) if country != "FI" else TZ
    start_ts = _ra_ts(e.get("startTime"), tz)
    if not start_ts:
        return None
    end_ts = _ra_ts(e.get("endTime"), tz)
    if end_ts is not None and end_ts < start_ts:
        end_ts = None
    loc = v.get("location") or {}
    lat, lon = _ra_float(loc.get("latitude")), _ra_float(loc.get("longitude"))
    city = (v.get("area") or {}).get("name")
    vid = ("ra:venue:" + str(v.get("id"))) if v.get("id") else None
    if vid:
        upsert_venue(conn, vid, (v.get("name") or str(v.get("id"))), city, country,
                     (v.get("address") or None), lat, lon, "ra", str(v.get("id")), ts)
    genres = []
    for g in (e.get("genres") or []):
        nm = (g.get("name") or "").strip()
        for part in re.split(r"\s*/\s*", nm):
            part = part.strip().lower()
            if part:
                genres.append(part)
    lineup = []
    for a in (e.get("artists") or []):
        nm = (a.get("name") or "").strip()
        if nm:
            lineup.append((nm, None))
    url = "https://ra.co" + (e.get("contentUrl") or ("/events/%s" % e.get("id")))
    ev = {
        "id": "ra:event:" + str(e.get("id")),
        "title": title,
        "kind": "festival" if e.get("isFestival") else "club",
        "start_ts": start_ts,
        "end_ts": end_ts,
        "all_day": 0,
        "venue_id": vid,
        "city": city,
        "country": country,
        "lat": lat,
        "lon": lon,
        "image_url": e.get("flyerFront"),
        "event_url": url,
        "site_url": None,
        "ticket_url": None,
        "ticket_vendor": None,
        "price_min": None,
        "price_max": None,
        "currency": "EUR" if country == "FI" else None,
        "sold_out": 0,
        "sale_start_ts": None,
        "description": (e.get("content") or "").strip()[:4000] or None,
        "status": "onsale",
        "genres": json.dumps(sorted(set(genres))),
        "fingerprint": "%s|%s|%s" % (norm_title(title),
                                     datetime.fromtimestamp(start_ts, tz=timezone.utc).strftime("%Y-%m-%d"),
                                     name_norm(city or "")),
    }
    eid = upsert_event(conn, ev, lineup, ts)
    source_row(conn, eid, "ra", str(e.get("id")), url, ts)
    return eid


# ------------------------------------------------------------------ Tiketti (ticket vendor, FI)

TIKETTI_BASE = "https://www.tiketti.fi"
TIKETTI_EVENT_RE = re.compile(r"-(?:lippuja|tickets|biljetter)/(\d+)$")
TIKETTI_GENRE_MAP = {
    "elektroninen musiikki": ["electronic"], "blues/jazz": ["jazz", "blues"], "hiphop/rap": ["hip hop", "rap"],
    "punk/hardcore": ["punk", "hardcore"], "hevi": ["metal"], "metalli": ["metal"], "iskelmä": ["iskelma"],
    "rock": ["rock"], "pop": ["pop"], "jazz": ["jazz"], "blues": ["blues"], "funk": ["funk"],
    "soul": ["soul"], "disco": ["disco"], "reggae": ["reggae"], "folk": ["folk"], "kansanmusiikki": ["folk"],
    "ooppera": ["opera"], "klassinen": ["classical"], "metallimusiikki": ["metal"], "hard rock": ["hard rock"],
}
# Tiketti tags that are bookkeeping, not genres
TIKETTI_SKIP_TAGS = {"musiikki", "klubi", "festivaali", "festival", "kotimaiset artistit", "ulkomaiset artistit",
                     "joulukalenteri", "kausikortti", "sarjalippu"}
_TIKETTI_OPENER = None


def tiketti_opener():
    """urllib opener with a cookie jar. Tiketti puts a Queue-it waiting room in front of event pages:
    302 -> tiketti.queue-it.net sets its session cookie -> 302 back to the page -> 200. Without the
    cookie jar every page bounces (curl -L alone loops on the same 302)."""
    global _TIKETTI_OPENER
    if _TIKETTI_OPENER is None:
        jar = http.cookiejar.CookieJar()
        op = urllib.request.build_opener(urllib.request.HTTPCookieProcessor(jar))
        op.addheaders = [("User-Agent", UA),
                         ("Accept", "text/html,application/xhtml+xml,application/xml;q=0.9,*/*;q=0.8"),
                         ("Accept-Language", "fi-FI,fi;q=0.9,en;q=0.8")]
        _TIKETTI_OPENER = op
    return _TIKETTI_OPENER


def tiketti_get(url, timeout=30):
    with tiketti_opener().open(url, timeout=timeout) as r:
        return r.status, r.read().decode("utf-8", "replace")


def _tiketti_ts(s):
    s = (s or "").strip()
    if not s:
        return None
    try:
        dt = datetime.fromisoformat(s.replace("Z", "+00:00"))
    except Exception:
        return None
    if dt.tzinfo is None:
        dt = dt.replace(tzinfo=TZ)
    return int(dt.timestamp())


def _tiketti_tags(page):
    blk = re.search(r'class="event-tag-list"[^>]*>(.*?)</div>', page, re.S)
    if not blk:
        return []
    return [t.strip() for t in re.findall(r">([^<>]+)</a>", blk.group(1)) if t.strip()]


def parse_tiketti_page(url, page):
    """Event page -> record dict. Data from the JSON-LD block (name, startDate, location, offers) plus
    the `event-tag-list` links: tag "Musiikki" is the music filter, other tags are genres."""
    m = TIKETTI_EVENT_RE.search(url)
    if not m:
        return None
    num = m.group(1)
    base = {"num": num, "url": url, "music": False, "title": "", "start_ts": None}
    ld = re.search(r'<script[^>]*type="application/ld\+json"[^>]*>(.*?)</script>', page, re.S)
    if not ld:
        return base
    try:
        d = json.loads(ld.group(1))
    except Exception:
        return base
    tags = _tiketti_tags(page)
    tl = [t.lower() for t in tags]
    music = (d.get("@type") == "MusicEvent") or ("musiikki" in tl)
    loc = d.get("location") or {}
    addr = loc.get("address") or {}
    start_s = str(d.get("startDate") or "")
    start_ts = _tiketti_ts(start_s)
    end_ts = _tiketti_ts(d.get("endDate") or "")
    if end_ts is not None and start_ts is not None and end_ts <= start_ts:
        end_ts = None
    genres = []
    for t in tl:
        if t in TIKETTI_SKIP_TAGS:
            continue
        gens = TIKETTI_GENRE_MAP.get(t)
        if gens is None:
            gens = [p.strip() for p in t.split("/") if p.strip()]
        genres.extend(gens)
    desc = html_unescape(re.sub(r"<[^>]+>", " ", d.get("description") or ""))
    desc = re.sub(r"\s+", " ", desc).strip()[:4000] or None
    price = None
    for of in (d.get("offers") or []):
        p = of.get("price")
        if p is None:
            continue
        try:
            price = float(str(p).replace(",", "."))
        except Exception:
            continue
        break
    image = d.get("image")
    if isinstance(image, list):
        image = image[0] if image else None
    if isinstance(image, dict):
        image = image.get("url")
    return {"num": num, "url": url, "music": music, "title": (d.get("name") or "").strip(),
            "start_ts": start_ts, "all_day": 1 if len(start_s) <= 10 else 0, "end_ts": end_ts,
            "venue_name": (loc.get("name") or "").strip() or None,
            "city": (addr.get("addressLocality") or "").strip() or None,
            "address": (addr.get("streetAddress") or "").strip() or None,
            "tags": tags, "genres": sorted(set(genres)), "description": desc, "image": image, "price": price}


def tiketti_upsert_event(conn, rec, ts):
    if not rec or not rec.get("music") or not rec.get("start_ts") or not rec.get("title"):
        return None
    tags_l = [t.lower() for t in (rec.get("tags") or [])]
    if "kausikortti" in tags_l or re.search(r"kausikortti|sarjalippu|lahjakortti", rec["title"], re.I):
        return None
    city = rec.get("city")
    vid = None
    if rec.get("venue_name"):
        vid = "tik:venue:" + hashlib.md5(("%s|%s" % (rec["venue_name"], city or "")).lower().encode()).hexdigest()[:16]
        upsert_venue(conn, vid, rec["venue_name"], city, "FI", rec.get("address"), None, None, "tiketti", rec["num"], ts)
    if "festivaali" in tags_l or re.search(r"festivaali|festival", rec["title"], re.I):
        kind = "festival"
    elif "klubi" in tags_l:
        kind = "club"
    else:
        kind = "concert"
    url = rec["url"]
    ev = {
        "id": "tik:" + rec["num"], "title": rec["title"], "kind": kind,
        "start_ts": int(rec["start_ts"]), "end_ts": rec.get("end_ts"), "all_day": int(rec.get("all_day") or 0),
        "venue_id": vid, "city": city, "country": "FI", "lat": None, "lon": None,
        "image_url": rec.get("image"), "event_url": url, "site_url": None,
        "ticket_url": url, "ticket_vendor": "Tiketti",
        "price_min": rec.get("price"), "price_max": rec.get("price"),
        "currency": "EUR" if rec.get("price") is not None else None,
        "sold_out": 0, "sale_start_ts": None, "description": rec.get("description"), "status": "onsale",
        "genres": json.dumps(rec.get("genres") or []),
        "fingerprint": "%s|%s|%s" % (norm_title(rec["title"]),
                                     datetime.fromtimestamp(rec["start_ts"], tz=timezone.utc).strftime("%Y-%m-%d"),
                                     name_norm(city or "")),
    }
    eid = upsert_event(conn, ev, [], ts)
    source_row(conn, eid, "tiketti", rec["num"], url, ts)
    return eid


def job_gigs_tiketti():
    """Tiketti: sitemap -> event pages (JSON-LD + tags). One page per 1/TIKETTI_RPS seconds; progress
    cursor (per-page lastmod / type / start / fetched-at) lives in gig_source_state.cursor, so the
    first pass over ~1300 pages is spread across runs of GIGS_TIKETTI_BUDGET seconds. Refresh rules:
    lastmod changed -> refetch; music event -> every 2 days (skipped once past); other pages -> 30 days."""
    ts = int(time.time())
    conn = db()
    row = conn.execute("SELECT cursor FROM gig_source_state WHERE source='tiketti'").fetchone()
    conn.close()
    state = {}
    if row and row["cursor"]:
        try:
            state = json.loads(row["cursor"])
        except Exception:
            state = {}
    pages = state.get("pages") or {}
    _st, sm = tiketti_get(TIKETTI_BASE + "/sitemap.xml", timeout=40)
    urls = []
    for blk in re.findall(r"<url>(.*?)</url>", sm, re.S):
        loc = re.search(r"<loc>([^<]+)</loc>", blk)
        lm = re.search(r"<lastmod>([^<]+)</lastmod>", blk)
        if not loc:
            continue
        u = loc.group(1).strip()
        if TIKETTI_EVENT_RE.search(u):
            urls.append((u, lm.group(1).strip() if lm else ""))
    now = int(time.time())
    pending = []
    for u, lm in urls:
        rec = pages.get(u)
        if rec is None or rec.get("lm") != lm:
            pending.append((u, lm))
            continue
        age = now - int(rec.get("at") or 0)
        st_ts = rec.get("start_ts")
        if rec.get("music"):
            if st_ts and st_ts < now - 86400:
                continue  # past music event, nothing to refresh
            if age > 2 * 86400:
                pending.append((u, lm))
        elif age > 30 * 86400:
            pending.append((u, lm))
    if not pending:
        mark_source("tiketti", ok=True, cursor=json.dumps(state), fetched=0)
        return {"next_in": None, "remaining": 0, "pages": 0, "events": 0}
    budget = float(os.environ.get("GIGS_TIKETTI_BUDGET", "150"))
    interval = (1.0 / TIKETTI_RPS) if TIKETTI_RPS > 0 else 2.0
    t0 = time.time()
    n_pg = n_ev = 0
    conn = db()
    for u, lm in pending:
        if time.time() - t0 > budget:
            break
        try:
            _stc, page = tiketti_get(u, timeout=30)
            rec = parse_tiketti_page(u, page) or {"music": False}
            rec["lm"] = lm
            rec["at"] = ts
            pages[u] = rec
            n_pg += 1
            if (rec.get("music") and rec.get("start_ts") and rec["start_ts"] >= ts - 3600
                    and rec["start_ts"] <= ts + FUTURE_DAYS * 86400):
                if tiketti_upsert_event(conn, rec, ts):
                    n_ev += 1
        except Exception as exc:  # noqa: BLE001
            log.warning("tiketti page failed: %s (%s)", u, exc)
        time.sleep(interval)
    prune_past(conn)
    conn.commit()
    conn.close()
    state["pages"] = pages
    mark_source("tiketti", ok=True, cursor=json.dumps(state), fetched=n_ev)
    remaining = len(pending) - n_pg
    log.info("gigs_tiketti: pages=%d events=%d pending=%d remaining=%d", n_pg, n_ev, len(pending), remaining)
    return {"next_in": 45 if remaining > 0 else None, "remaining": remaining, "pages": n_pg, "events": n_ev}


# ------------------------------------------- more sources (Sorsaa.txt, probed 2026-12-20)

GENRE_ALIAS = {
    "drum'n'bass": "drum and bass", "drum n bass": "drum and bass", "dnb": "drum and bass", "d&b": "drum and bass",
    "hiphop": "hip hop", "rnb": "r&b", "tech-house": "tech house", "oldskool": "old school", "psytrance": "trance",
    "psy-trance": "trance", "psy trance": "trance", "hardstyle": "hardstyle", "hardcore": "hardcore",
    "breaks": "breaks", "electro": "electro", "edm": "edm", "dance": "dance", "experimental": "experimental",
}


def http_get_text(url, timeout=30):
    req = urllib.request.Request(url, headers={
        "User-Agent": UA, "Accept": "text/html,application/xhtml+xml,application/xml;q=0.9,*/*;q=0.8",
        "Accept-Language": "fi-FI,fi;q=0.9,en;q=0.8"})
    with urllib.request.urlopen(req, timeout=timeout) as r:
        return r.read().decode("utf-8", "replace")


def _local_ts(s):
    """ISO datetime/date without zone -> Europe/Helsinki timestamp."""
    s = (s or "").strip()
    if not s:
        return None
    try:
        dt = datetime.fromisoformat(s.replace("Z", "+00:00"))
    except Exception:
        return None
    if dt.tzinfo is None:
        dt = dt.replace(tzinfo=TZ)
    return int(dt.timestamp())


def _genres_from_text(txt):
    out = []
    for part in re.split(r"[,/|]+", txt or ""):
        g = part.strip().lower()
        if not g or len(g) > 30:
            continue
        out.append(GENRE_ALIAS.get(g, g))
    return sorted(set(out))


# ---- Klubitus.org (community calendar: raves, club nights, all FI) -----------------------------

KLUBITUS_BASE = "https://klubitus.org"


def _klub_ts(d):
    d = (d or "").strip()
    if not d:
        return None
    try:
        dt = datetime.fromisoformat(d)
    except Exception:
        return None
    if dt.tzinfo is None:
        dt = dt.replace(tzinfo=TZ)
    return int(dt.timestamp())


def _kl_lineup_block(text):
    out = []
    for nm in re.split(r"<br\s*/?>", text or ""):
        nm = html_unescape(re.sub(r"<[^>]+>", "", nm)).strip()
        if nm and len(nm) < 80 and "http" not in nm and "@" not in nm:
            out.append(nm)
    return out


def parse_klubitus_event_page(page):
    """Klubitus event page -> dict. Structured markup: <h1>, <time datetime=...> x3 (date, start, end),
    <strong><a href="/venue/ID-slug">Venue</a></strong>, City, <em>genres</em>, <article><b>lineup<br/>.
    """
    t = re.search(r"<h1>(.*?)</h1>", page, re.S)
    title = html_unescape(re.sub(r"<[^>]+>", "", t.group(1))).strip() if t else ""
    dts = re.findall(r'<time[^>]*datetime="([^"]+)"', page)
    stamps, date_only = [], []
    for d in dts:
        v = _klub_ts(d)
        if v is None:
            continue
        if "T" in d:
            stamps.append(v)
        else:
            date_only.append(v)
    start_ts = stamps[0] if stamps else (date_only[0] if date_only else None)
    end_ts = stamps[1] if len(stamps) > 1 else None
    vm = re.search(r'href="/venue/(\d+)-[^"]*">([^<]+)</a></strong>\s*,\s*([^<]*)', page)
    gm = re.search(r'fa-music[^>]*></i>\s*<em>([^<]+)</em>', page)
    tm = re.search(r"Tickets\s*<strong>([^<]+)</strong>", page)
    am = re.search(r"<article>(.*?)</article>", page, re.S)
    lineup = []
    if am:
        b = re.search(r"<b>(.*?)</b>", am.group(1), re.S)
        if b:
            lineup = _kl_lineup_block(b.group(1))
    price = None
    if tm:
        pm = re.search(r"(\d+(?:[.,]\d+)?)", tm.group(1))
        if pm:
            price = float(pm.group(1).replace(",", "."))
    im = re.search(r'<img src="(//images\.klubitus\.org/[^"]+)"', page)
    dm = re.search(r'<meta name="description" content="([^"]*)"', page)
    return {"title": title, "start_ts": start_ts, "end_ts": end_ts,
            "venue_id": vm.group(1) if vm else None,
            "venue_name": html_unescape(vm.group(2)).strip() if vm else None,
            "city": html_unescape(vm.group(3)).strip() if vm and vm.group(3) else None,
            "lineup": lineup, "genres": _genres_from_text(gm.group(1)) if gm else [],
            "price": price, "image": ("https:" + im.group(1)) if im else None,
            "description": html_unescape(dm.group(1)).strip()[:2000] if dm else None}


def parse_klubitus_week(page, year, week):
    """One /events/YYYY/week/NN page -> list of event dicts. Days: <header class="sticky"><h3>Sat 26 Dec</h3>,
    events: <article id="event-N" class="media event panel media city-vaasa"> (title, venue, djs, genres)."""
    wdmap = {"mon": 1, "tue": 2, "wed": 3, "thu": 4, "fri": 5, "sat": 6, "sun": 7}
    out = []
    for sec in re.findall(r'<section class="events">(.*?)</section>', page, re.S):
        parts = re.split(r'<header class="sticky">\s*<h3>([^<]+)</h3>', sec)
        for i in range(1, len(parts) - 1, 2):
            hdr, body = parts[i], parts[i + 1]
            try:
                day = date.fromisocalendar(year, week, wdmap.get(hdr.strip()[:3].lower(), 1))
            except Exception:
                continue
            for m in re.finditer(r'<article id="event-(\d+)"[^>]*>(.*?)</article>', body, re.S):
                num, art = m.group(1), m.group(2)
                hm = re.search(r'<h4><a href="(/event/[^"]+)">([^<]+)</a></h4>', art)
                vm = re.search(r'<sup class="text-muted"><a href="/venue/(\d+)-[^"]*">([^<]+)</a>,\s*([^<]*)</sup>', art)
                lm = re.search(r'<div class="djs">(.*?)</div>', art, re.S)
                gm = re.search(r'<footer class="text-muted">\s*<small>([^<]*)</small>', art)
                lineup = []
                if lm:
                    b = re.search(r"<b>(.*?)</b>", lm.group(1), re.S)
                    if b:
                        lineup = _kl_lineup_block(b.group(1))
                out.append({"num": num, "href": hm.group(1) if hm else "",
                            "title": html_unescape(hm.group(2)).strip() if hm else "",
                            "venue_id": vm.group(1) if vm else None,
                            "venue_name": html_unescape(vm.group(2)).strip() if vm else None,
                            "city": html_unescape(vm.group(3)).strip() if vm and vm.group(3) else None,
                            "lineup": lineup, "genres": _genres_from_text(gm.group(1)) if gm else [],
                            "date": day.isoformat()})
    return out


def klubitus_upsert_event(conn, rec, ts):
    if not rec or not rec.get("start_ts") or not rec.get("title"):
        return None
    city = rec.get("city")
    vid = None
    if rec.get("venue_id"):
        vid = "klub:venue:" + rec["venue_id"]
        upsert_venue(conn, vid, rec.get("venue_name") or "", city, "FI", None, None, None, "klubitus",
                     rec["venue_id"], ts)
    title = rec["title"]
    genres = rec.get("genres") or []
    kind = "festival" if (re.search(r"festivaali|festival", title, re.I) or "festivaali" in genres) else "club"
    url = KLUBITUS_BASE + (rec.get("href") or "")
    ev = {
        "id": "klub:" + rec["num"], "title": title, "kind": kind,
        "start_ts": int(rec["start_ts"]), "end_ts": rec.get("end_ts"), "all_day": 0,
        "venue_id": vid, "city": city, "country": "FI", "lat": None, "lon": None,
        "image_url": rec.get("image"), "event_url": url, "site_url": None,
        "ticket_url": url, "ticket_vendor": None,
        "price_min": rec.get("price"), "price_max": rec.get("price"),
        "currency": "EUR" if rec.get("price") is not None else None,
        "sold_out": 0, "sale_start_ts": None, "description": rec.get("description"), "status": "onsale",
        "genres": json.dumps(genres),
        "fingerprint": "%s|%s|%s" % (norm_title(title),
                                     datetime.fromtimestamp(rec["start_ts"], tz=timezone.utc).strftime("%Y-%m-%d"),
                                     name_norm(city or "")),
    }
    eid = upsert_event(conn, ev, [(nm, None) for nm in (rec.get("lineup") or [])], ts)
    source_row(conn, eid, "klubitus", rec["num"], url, ts)
    return eid


def job_gigs_klubitus():
    """Klubitus: weekly event pages (next ~26 weeks) -> event pages for exact times/lineup/prices.
    Page state per event in the cursor (fetched at most every 3 days), 0.5 rps."""
    ts = int(time.time())
    conn = db()
    row = conn.execute("SELECT cursor FROM gig_source_state WHERE source='klubitus'").fetchone()
    conn.close()
    state = {}
    if row and row["cursor"]:
        try:
            state = json.loads(row["cursor"])
        except Exception:
            state = {}
    seen = state.get("seen") or {}
    interval = (1.0 / TIKETTI_RPS) if TIKETTI_RPS > 0 else 2.0
    today = datetime.now(TZ).date()
    weeks = FUTURE_DAYS // 7 + 2
    found = {}
    for k in range(weeks):
        d = today + timedelta(days=7 * k)
        iy, iw, _ = d.isocalendar()
        page = http_get_text("%s/events/%d/week/%d" % (KLUBITUS_BASE, iy, iw), timeout=30)
        for rec in parse_klubitus_week(page, iy, iw):
            found[rec["num"]] = rec
        time.sleep(interval)
    conn = db()
    n_ev = n_pg = 0
    for num, rec in found.items():
        s = seen.get(num)
        if s and s.get("start_ts") and ts - int(s.get("at") or 0) < 3 * 86400:
            if int(s["start_ts"]) < ts - 86400:
                continue  # past event, already ingested
            cur = s
        else:
            if not rec.get("href"):
                continue
            try:
                info = parse_klubitus_event_page(http_get_text(KLUBITUS_BASE + rec["href"], timeout=30))
            except Exception as exc:  # noqa: BLE001
                log.warning("klubitus event failed: %s (%s)", rec["href"], exc)
                continue
            cur = dict(rec)
            cur.update({k: v for k, v in info.items() if v not in (None, "", [])})
            cur["at"] = ts
            seen[num] = cur
            n_pg += 1
            time.sleep(interval)
        if klubitus_upsert_event(conn, cur, ts):
            n_ev += 1
    prune_past(conn)
    conn.commit()
    conn.close()
    state["seen"] = seen
    mark_source("klubitus", ok=True, cursor=json.dumps(state), fetched=n_ev)
    log.info("gigs_klubitus: weeks=%d listed=%d pages=%d events=%d", weeks, len(found), n_pg, n_ev)
    return {"events": n_ev, "listed": len(found)}


# ---- Kide.app (student/electronic parties: API api.kide.app) ------------------------------------

KIDE_API = "https://api.kide.app"
# mediaFilename values live on the Azure blob (probed 2026-12-20: kide.app/images/... 404s, the blob works)
KIDE_MEDIA_BASE = "https://portalvhdsp62n0yt356llm.blob.core.windows.net/bailataan-mediaitems/"
# GET /api/categories (2026-12-20): the music-relevant category ids
KIDE_CATEGORIES = (
    ("327ac8c3-ae01-45b5-85c7-80db118749f6", "gigs"),       # Keikat ja konsertit / Gigs and concerts
    ("20063bae-67f8-4f7c-bba4-eecd59dfdc0c", "festival"),   # Festarit / Festivals
    ("9bcef12a-08a8-4aa4-8a56-f8c15396ee4b", "club"),       # Yöelämä / Nightlife
)
KIDE_NOISE = re.compile(r"stand[- ]?up|speksi|spekstarit|komedia|comedy|teatteri|teater|musikaali|musical|"
                        r"\bsitsit\b|\bsitz\b|worship|peace talks|parkour|watchparty|kausikortti|jäsenyys|"
                        r"lahjakortti|kurssi|yoga|jooga|sitsilaulu|excursi|seminaari|darts|bingo|karaoke|"
                        r"trivia|visailu|poker|turnaus|peli-ilta|näyttely", re.I)


def _kide_name(p):
    nm = p.get("name") or ""
    if nm.startswith("{"):
        try:
            d = json.loads(nm)
            nm = d.get("fi") or d.get("en") or next(iter(d.values()), "")
        except Exception:
            pass
    return (nm or "").strip()


def fetch_kide():
    ts = int(time.time())
    today = datetime.now(TZ)
    frm = today.strftime("%Y-%m-%d")
    until = (today + timedelta(days=FUTURE_DAYS)).strftime("%Y-%m-%d")
    cities = http_get_json(KIDE_API + "/api/location/activeCities?country=FI", timeout=20).get("model") or []
    conn = db()
    seen, n_ev = set(), 0
    for city in cities:
        for cat_id, cat_kind in KIDE_CATEGORIES:
            url = "%s/api/products?%s" % (KIDE_API, urllib.parse.urlencode({
                "country": "FI", "city": city, "categoryId": cat_id,
                "dateActualFrom": frm, "dateActualUntil": until}))
            try:
                prods = http_get_json(url, timeout=25).get("model") or []
            except Exception as exc:  # noqa: BLE001
                log.warning("kide %s/%s: %s", city, cat_kind, exc)
                continue
            for p in prods:
                pid = p.get("id")
                if p.get("productType") != 1 or not pid or pid in seen:
                    continue
                name = _kide_name(p)
                if not name or KIDE_NOISE.search(name):
                    continue
                st = _iso_ts(p.get("dateActualFrom"))
                if not st or st < ts - 3600 or st > ts + FUTURE_DAYS * 86400:
                    continue
                seen.add(pid)
                place = (p.get("place") or "").strip() or None
                vid = None
                if place:
                    vid = "kide:venue:" + hashlib.md5(("%s|%s" % (place, city)).lower().encode()).hexdigest()[:16]
                    upsert_venue(conn, vid, place, city, "FI", None, None, None, "kide", pid, ts)
                kind = ("festival" if cat_kind == "festival" or re.search(r"festari|festival", name, re.I)
                        else ("club" if cat_kind == "club" else "concert"))
                mn = (p.get("minPrice") or {}).get("eur")
                mx = (p.get("maxPrice") or {}).get("eur")
                url_ev = "https://kide.app/events/" + pid
                ev = {
                    "id": "kide:" + pid, "title": name, "kind": kind,
                    "start_ts": int(st), "end_ts": _iso_ts(p.get("dateActualUntil")), "all_day": 0,
                    "venue_id": vid, "city": city, "country": "FI", "lat": None, "lon": None,
                    "image_url": (KIDE_MEDIA_BASE + p["mediaFilename"]) if p.get("mediaFilename") else None,
                    "event_url": url_ev, "site_url": None, "ticket_url": url_ev, "ticket_vendor": "Kide",
                    "price_min": (mn / 100.0) if mn is not None else None,
                    "price_max": (mx / 100.0) if mx is not None else None,
                    "currency": "EUR" if mn is not None else None,
                    "sold_out": 1 if p.get("salesEnded") else 0,
                    "sale_start_ts": _iso_ts(p.get("dateSalesFrom")),
                    "description": None, "status": "onsale", "genres": "[]",
                    "fingerprint": "%s|%s|%s" % (norm_title(name),
                                                 datetime.fromtimestamp(st, tz=timezone.utc).strftime("%Y-%m-%d"),
                                                 name_norm(city or "")),
                }
                eid = upsert_event(conn, ev, [], ts)
                source_row(conn, eid, "kide", pid, url_ev, ts)
                n_ev += 1
        time.sleep(0.15)
    prune_past(conn)
    conn.commit()
    conn.close()
    mark_source("kide", ok=True, fetched=n_ev)
    return {"events": n_ev}


# ---- Ticketmaster.fi (HTML __NEXT_DATA__: eventsJsonLD with performers + geo) ------------------

TM_URL = "https://www.ticketmaster.fi/musiikki/dance-elektroninen/201/events"


def fetch_ticketmaster():
    ts = int(time.time())
    page = http_get_text(TM_URL, timeout=40)
    m = re.search(r'<script id="__NEXT_DATA__"[^>]*>(.*?)</script>', page, re.S)
    if not m:
        raise RuntimeError("ticketmaster: no __NEXT_DATA__ in the category page")
    nd = json.loads(m.group(1))
    groups = ((nd.get("props") or {}).get("pageProps") or {}).get("eventsJsonLD") or []
    evs = []
    for g in groups:
        evs.extend(g if isinstance(g, list) else [g])
    conn = db()
    n_ev = 0
    for e in evs:
        if not isinstance(e, dict):
            continue
        url = e.get("url") or ""
        mm = re.search(r"/(\d+)/?$", url)
        if not mm:
            continue
        name = (e.get("name") or "").strip()
        st = _local_ts(e.get("startDate"))
        if not name or not st or st < ts - 3600 or st > ts + FUTURE_DAYS * 86400:
            continue
        if re.search(r"pyörätuoli|wheelchair|rullstol|liikuntaeste", name, re.I):
            continue  # accessibility-seat listing of the same gig
        loc = e.get("location") or {}
        addr = loc.get("address") or {}
        geo = loc.get("geo") or {}
        vname = (loc.get("name") or "").strip() or None
        city = (addr.get("addressLocality") or "").strip() or None
        lat = geo.get("latitude")
        lon = geo.get("longitude")
        vid = None
        if vname:
            vid = "tm:venue:" + hashlib.md5(("%s|%s" % (vname, city or "")).lower().encode()).hexdigest()[:16]
            upsert_venue(conn, vid, vname, city, addr.get("addressCountry") or "FI",
                         addr.get("streetAddress"), lat, lon, "ticketmaster", mm.group(1), ts)
        performers = []
        for p in (e.get("performer") or []):
            nm = (p.get("name") or "").strip() if isinstance(p, dict) else str(p).strip()
            if nm:
                performers.append(nm)
        offers = e.get("offers") or {}
        if isinstance(offers, list):
            offers = offers[0] if offers else {}
        kind = "festival" if re.search(r"festivaali|festival|qstock", name, re.I) else "concert"
        end_ts = None
        ed = _local_ts(e.get("endDate"))
        if ed and ed > st and "T" in str(e.get("endDate") or ""):
            end_ts = ed
        ev = {
            "id": "tm:" + mm.group(1), "title": name, "kind": kind,
            "start_ts": int(st), "end_ts": end_ts, "all_day": 0,
            "venue_id": vid, "city": city, "country": "FI", "lat": lat, "lon": lon,
            "image_url": None, "event_url": url, "site_url": None,
            "ticket_url": offers.get("url") or url, "ticket_vendor": "Ticketmaster",
            "price_min": None, "price_max": None, "currency": None, "sold_out": 0,
            "sale_start_ts": _local_ts(offers.get("availabilityStarts")),
            "description": (e.get("description") or "")[:2000] or None, "status": "onsale",
            "genres": "[]",
            "fingerprint": "%s|%s|%s" % (norm_title(name),
                                         datetime.fromtimestamp(st, tz=timezone.utc).strftime("%Y-%m-%d"),
                                         name_norm(city or "")),
        }
        eid = upsert_event(conn, ev, [(nm, None) for nm in performers], ts)
        source_row(conn, eid, "ticketmaster", mm.group(1), url, ts)
        n_ev += 1
    prune_past(conn)
    conn.commit()
    conn.close()
    mark_source("ticketmaster", ok=True, fetched=n_ev)
    return {"events": n_ev, "candidates": len(evs)}


# ---- GoFestivals (electronic festivals FI: JSON-LD MusicEvent items) ----------------------------

GF_URL = "https://gofestivals.eu/en/countries/finland"


def _walk_jsonld(x):
    if isinstance(x, list):
        for y in x:
            yield from _walk_jsonld(y)
    elif isinstance(x, dict):
        yield x
        for v in x.values():
            if isinstance(v, (list, dict)):
                yield from _walk_jsonld(v)


def fetch_gofestivals():
    ts = int(time.time())
    page = http_get_text(GF_URL, timeout=40)
    objs = []
    for blk in re.findall(r'<script[^>]*type="application/ld\+json"[^>]*>(.*?)</script>', page, re.S):
        try:
            objs.extend(_walk_jsonld(json.loads(blk)))
        except Exception:
            continue
    conn = db()
    n_ev = 0
    for e in objs:
        if e.get("@type") not in ("MusicEvent", "Festival"):
            continue
        name = (e.get("name") or "").strip()
        url = e.get("url") or ""
        st = _local_ts(e.get("startDate"))
        # festivals are announced a year ahead: 400-day window (the /gigs/events API still filters by its own `to`)
        if not name or not st or st < ts - 3600 or st > ts + 400 * 86400:
            continue
        mid = re.search(r"/festival/(\d+)/", url)
        fid = mid.group(1) if mid else hashlib.md5(name.lower().encode()).hexdigest()[:10]
        start_s = str(e.get("startDate") or "")
        all_day = 1 if len(start_s) <= 10 else 0
        end_ts = _local_ts(e.get("endDate"))
        if end_ts and end_ts > st and all_day:
            end_ts += 86400
        loc = e.get("location") or {}
        addr = loc.get("address") or {}
        geo = loc.get("geo") or {}
        vname = (loc.get("name") or "").strip() or None
        city = (addr.get("addressLocality") or "").strip() or None
        lat = geo.get("latitude")
        lon = geo.get("longitude")
        vid = None
        if vname:
            vid = "gf:venue:" + hashlib.md5(("%s|%s" % (vname, city or "")).lower().encode()).hexdigest()[:16]
            upsert_venue(conn, vid, vname, city, addr.get("addressCountry") or "FI", None, lat, lon,
                         "gofestivals", fid, ts)
        perfs = []
        for p in (e.get("performer") or []):
            nm = (p.get("name") or "").strip() if isinstance(p, dict) else str(p).strip()
            if nm:
                perfs.append(nm)
        genres = e.get("genre") or []
        if isinstance(genres, str):
            genres = [genres]
        genres = sorted({GENRE_ALIAS.get(str(g).strip().lower(), str(g).strip().lower()) for g in genres if g})
        img = e.get("image")
        if isinstance(img, list):
            img = img[0] if img else None
        ev = {
            "id": "gf:" + fid, "title": name, "kind": "festival",
            "start_ts": int(st), "end_ts": end_ts, "all_day": all_day,
            "venue_id": vid, "city": city, "country": "FI", "lat": lat, "lon": lon,
            "image_url": img, "event_url": url or None, "site_url": url or None,
            "ticket_url": None, "ticket_vendor": None,
            "price_min": None, "price_max": None, "currency": None, "sold_out": 0,
            "sale_start_ts": None,
            "description": (e.get("description") or "")[:2000] or None, "status": "onsale",
            "genres": json.dumps(genres),
            "fingerprint": "%s|%s|%s" % (norm_title(name),
                                         datetime.fromtimestamp(st, tz=timezone.utc).strftime("%Y-%m-%d"),
                                         name_norm(city or "")),
        }
        eid = upsert_event(conn, ev, [(nm, None) for nm in perfs], ts)
        source_row(conn, eid, "gofestivals", fid, url or None, ts)
        n_ev += 1
    prune_past(conn)
    conn.commit()
    conn.close()
    mark_source("gofestivals", ok=True, fetched=n_ev)
    return {"events": n_ev}


# ---- Biletti.fi (biletti.fi / extra.biletti.fi API: open JSON, Nuxt SSR) -------------------------

BILETTI_URL = "https://extra.biletti.fi/api/front/get-events"
BILETTI_MEDIA = "https://biletti.fra1.digitaloceanspaces.com/"
# GET /api/front/genres (2026-12-20): the music categories. 2 Klubi, 5 Festivaali, 8 Live, 10 Konsertti.
BILETTI_GENRES = {2: "club", 5: "festival", 8: "concert", 10: "concert"}


def fetch_biletti():
    """Biletti.fi: /api/front/get-events?amount=200&skip=N (334 events total, 2026-12-20) — filter to the four
    music genres; banner_filename → digitaloceanspaces; start_time/end_time are UTC ISO; info.{fi} = html."""
    ts = int(time.time())
    conn = db()
    seen, n_ev, cand = set(), 0, 0
    for skip in (0, 200, 400):
        url = "%s?%s" % (BILETTI_URL, urllib.parse.urlencode({"amount": 200, "skip": skip}))
        data = http_get_json(url, timeout=45).get("data") or []
        cand += len(data)
        if not data:
            break
        for p in data:
            pid, g = p.get("id"), p.get("genre")
            if not pid or g not in BILETTI_GENRES or pid in seen:
                continue
            nm = p.get("name") or {}
            name = ((nm.get("fi") or nm.get("en") or "") if isinstance(nm, dict) else str(nm)).strip()
            if not name:
                continue
            st = _iso_ts(p.get("start_time"))
            if not st or st < ts - 3600 or st > ts + FUTURE_DAYS * 86400:
                continue
            seen.add(pid)
            city = (p.get("venue_city") or "").strip() or None
            vname = (p.get("venue_name") or "").strip() or None
            vid = None
            if vname:
                vid = "blt:venue:" + hashlib.md5(("%s|%s" % (vname, city or "")).lower().encode()).hexdigest()[:16]
                upsert_venue(conn, vid, vname, city, "FI", p.get("venue_address"), None, None, "biletti", str(pid), ts)
            img = (BILETTI_MEDIA + str(p["banner_filename"]).lstrip("/")) if p.get("banner_filename") else None
            info = p.get("info")
            raw = (info.get("fi") or info.get("en") or "") if isinstance(info, dict) else (info or "")
            desc = re.sub(r"\s+", " ", html_unescape(re.sub(r"<[^>]+>", " ", raw))).strip()[:2000] or None
            ev_url = "https://biletti.fi" + (p.get("url") or "")
            kind = BILETTI_GENRES[g]
            if re.search(r"festivaali|festival", name, re.I):
                kind = "festival"
            ev = {
                "id": "blt:%d" % pid, "title": name, "kind": kind,
                "start_ts": int(st), "end_ts": _iso_ts(p.get("end_time")), "all_day": 0,
                "venue_id": vid, "city": city, "country": "FI", "lat": None, "lon": None,
                "image_url": img, "event_url": ev_url, "site_url": None,
                "ticket_url": ev_url, "ticket_vendor": "Biletti",
                "price_min": None, "price_max": None, "currency": None,
                "sold_out": 1 if p.get("soldOut") else 0,
                "sale_start_ts": _iso_ts(p.get("sale_starts")),
                "description": desc, "status": "onsale", "genres": "[]",
                "fingerprint": "%s|%s|%s" % (norm_title(name),
                                             datetime.fromtimestamp(st, tz=timezone.utc).strftime("%Y-%m-%d"),
                                             name_norm(city or "")),
            }
            eid = upsert_event(conn, ev, [], ts)
            source_row(conn, eid, "biletti", str(pid), ev_url, ts)
            n_ev += 1
        if len(data) < 200:
            break
    prune_past(conn)
    conn.commit()
    conn.close()
    mark_source("biletti", ok=True, fetched=n_ev)
    return {"events": n_ev, "candidates": cand}


def job_gigs_small():
    """Kide + Ticketmaster + GoFestivals + Biletti: few requests each, one job every 8 h."""
    out = {}
    for name, fn in (("kide", fetch_kide), ("ticketmaster", fetch_ticketmaster), ("gofestivals", fetch_gofestivals),
                     ("biletti", fetch_biletti)):
        t0 = time.time()
        try:
            out[name] = fn()
            log.info("%s done in %.1fs: %s", name, time.time() - t0, out[name])
        except Exception as exc:  # noqa: BLE001
            msg = "%s: %s" % (type(exc).__name__, exc)
            log.warning("%s failed: %s", name, msg)
            mark_source(name, err=msg)
            out[name] = {"error": msg}
    return out


JOB_DEFS = {
    "gigs_lib": (6 * 3600, 5, job_gigs_lib),
    "gigs_open": (12 * 3600, 20, fetch_linkedevents),
    "gigs_ra": (6 * 3600, 35, job_gigs_ra),
    "gigs_tiketti": (24 * 3600, 50, job_gigs_tiketti),
    "gigs_klubitus": (24 * 3600, 55, job_gigs_klubitus),
    "gigs_small": (8 * 3600, 62, job_gigs_small),
}

WORKER_ALIVE = {"last": 0}


def worker_loop():
    conn = db()
    now = int(time.time())
    for kind, (_iv, delay, _fn) in JOB_DEFS.items():
        conn.execute("INSERT OR IGNORE INTO gig_job(kind,next_due) VALUES(?,?)", (kind, now + delay))
    conn.commit()
    conn.close()
    while True:
        try:
            now = int(time.time())
            conn = db()
            due = conn.execute("SELECT kind FROM gig_job WHERE next_due<=? ORDER BY next_due", (now,)).fetchall()
            conn.close()
            for r in due:
                kind = r["kind"]
                interval, _d, fn = JOB_DEFS[kind]
                t0 = time.time()
                err = None
                res = None
                try:
                    res = fn()
                except Exception as exc:  # noqa: BLE001
                    err = "%s: %s" % (type(exc).__name__, exc)
                    log.warning("job %s failed: %s", kind, err)
                conn = db()
                now2 = int(time.time())
                nxt = now2 + interval
                if isinstance(res, dict) and res.get("next_in"):
                    # a job that has more work queued asks to come back sooner (e.g. sitemap pass)
                    nxt = now2 + max(20, int(res["next_in"]))
                conn.execute("UPDATE gig_job SET last_run=?, last_ok=?, last_err=?, next_due=? WHERE kind=?",
                             (now2, None if err else now2, err, nxt, kind))
                conn.commit()
                conn.close()
                log.info("job %s done in %.1fs err=%s", kind, time.time() - t0, err)
            WORKER_ALIVE["last"] = now
        except Exception as exc:  # noqa: BLE001
            log.exception("worker loop error: %s", exc)
        time.sleep(15)


# ------------------------------------------------------------------------ query plane

CACHE = {}
CACHE_LOCK = threading.Lock()


def home_obj():
    return {"lat": HOME_LAT, "lon": HOME_LON, "label": HOME_LABEL, "source": "config"}


def locations_payload():
    """Saved search locations + the configured home. The client picks one to search from."""
    conn = db()
    rows = [dict(r) for r in conn.execute(
        "SELECT id, label, lat, lon, created_at FROM gig_location ORDER BY label COLLATE NOCASE")]
    conn.close()
    return {"home": home_obj(), "locations": rows}


def location_add(body):
    label = str((body or {}).get("label") or "").strip()
    try:
        lat = float(body.get("lat"))
        lon = float(body.get("lon"))
    except Exception:
        return None, "lat and lon are required numbers"
    if not label:
        return None, "label is required"
    if not (-90 <= lat <= 90 and -180 <= lon <= 180):
        return None, "lat/lon out of range"
    conn = db()
    cur = conn.execute(
        "INSERT INTO gig_location (label, lat, lon, created_at) VALUES (?,?,?,?)",
        (label, lat, lon, int(time.time())))
    conn.commit()
    rid = cur.lastrowid
    conn.close()
    return {"id": rid, "label": label, "lat": lat, "lon": lon}, None


def location_delete(loc_id):
    try:
        lid = int(loc_id)
    except Exception:
        return 0
    conn = db()
    cur = conn.execute("DELETE FROM gig_location WHERE id=?", (lid,))
    conn.commit()
    conn.close()
    return cur.rowcount


def origin_from_query(query):
    """Distance origin for this request: ?lat=&lon=[&label=], or ?loc=<saved id>, or None = home."""
    loc = (query.get("loc") or "").strip()
    if loc:
        conn = db()
        row = conn.execute("SELECT id, label, lat, lon FROM gig_location WHERE id=?", (loc,)).fetchone()
        conn.close()
        if row:
            return {"id": row["id"], "lat": row["lat"], "lon": row["lon"], "label": row["label"],
                    "source": "saved"}
    try:
        lat = float(query.get("lat"))
        lon = float(query.get("lon"))
    except (TypeError, ValueError):
        return None
    if not (-90 <= lat <= 90 and -180 <= lon <= 180):
        return None
    label = (query.get("label") or "").strip() or "%.2f, %.2f" % (lat, lon)
    return {"lat": lat, "lon": lon, "label": label, "source": "query"}


def iso(ts):
    if ts is None:
        return None
    return datetime.fromtimestamp(int(ts), tz=TZ).isoformat()


def load_snapshot():
    return snapshot_map()


def genres_set():
    return genre_counts()


def event_objects(conn, rows, snap, gcounts, origin=None):
    out = []
    ids = [r["id"] for r in rows]
    lineup_by = {}
    if ids:
        q = "SELECT event_id, position, artist_name, artist_mbid FROM gig_lineup WHERE event_id IN (%s) ORDER BY event_id, position" % ",".join("?" * len(ids))
        for lr in conn.execute(q, ids):
            lineup_by.setdefault(lr["event_id"], []).append(lr)
    venue_by = {}
    q = "SELECT * FROM gig_venue"
    for vr in conn.execute(q):
        venue_by[vr["id"]] = vr
    src_by = {}
    if ids:
        q = "SELECT * FROM gig_event_source WHERE event_id IN (%s)" % ",".join("?" * len(ids))
        for sr in conn.execute(q, ids):
            src_by.setdefault(sr["event_id"], []).append(sr)
    for r in rows:
        v = venue_by.get(r["venue_id"]) if r["venue_id"] else None
        lat = r["lat"] if r["lat"] is not None else (v["lat"] if v else None)
        lon = r["lon"] if r["lon"] is not None else (v["lon"] if v else None)
        if lat is None or lon is None:
            cent = city_centroid(r["city"] or (v["city"] if v else None))
            if cent:
                lat, lon = cent
        olat = origin["lat"] if origin else HOME_LAT
        olon = origin["lon"] if origin else HOME_LON
        dist = haversine(olat, olon, lat, lon)
        lineup = []
        owned_list, adj_list = [], []
        for lr in lineup_by.get(r["id"], []):
            nn = name_norm(lr["artist_name"])
            s = snap.get(nn) or {}
            owned = bool(s.get("owned"))
            adjacent = bool(s.get("adjacent")) and not owned
            if owned:
                owned_list.append(lr["artist_name"])
            elif adjacent:
                adj_list.append(lr["artist_name"])
            lineup.append({"name": lr["artist_name"], "mbid": lr["artist_mbid"] or s.get("mbid"),
                           "owned": owned, "adjacent": adjacent, "artistId": None})
        ev_genres = []
        try:
            ev_genres = json.loads(r["genres"] or "[]")
        except Exception:
            ev_genres = []
        gl = [g for g in ev_genres if gcounts.get(name_norm(g), 0) > 0]
        base = 3.0 * min(len(owned_list), 3) + 1.5 * min(len(adj_list), 3) + (0.5 if gl else 0.0)
        score = base
        if dist is not None:
            # distance is a tiebreaker, not a veto: at 0.02/km one owned artist 230 km away scored negative
            # and match=1 hid everything outside ~150 km (fixed 2026-12-20, 0.002/km = max 1.0 at 500 km)
            score -= 0.002 * min(dist, 500)
        tickets = []
        if r["ticket_url"]:
            tickets.append({"vendor": r["ticket_vendor"] or "", "url": r["ticket_url"],
                            "priceMin": r["price_min"], "priceMax": r["price_max"],
                            "currency": r["currency"] or "EUR", "soldOut": bool(r["sold_out"])})
        out.append({
            "id": r["id"], "title": r["title"], "kind": r["kind"],
            "start": iso(r["start_ts"]), "end": iso(r["end_ts"]), "allDay": bool(r["all_day"]),
            "venue": {"name": (v["name"] if v else None), "city": r["city"], "country": r["country"],
                      "lat": lat, "lon": lon, "address": (v["address"] if v else None),
                      "slug": (v["slug"] if v else None)},
            "distanceKm": round(dist, 1) if dist is not None else None,
            "lineup": lineup, "lineupCount": len(lineup),
            "match": {"score": round(score, 2), "owned": owned_list, "adjacent": adj_list, "genres": gl},
            "links": {"tickets": tickets, "event": r["event_url"], "site": r["site_url"]},
            "image": r["image_url"],
            "sources": [{"source": s["source"], "url": s["source_url"], "fetchedAt": iso(s["fetched_at"])}
                        for s in src_by.get(r["id"], [])],
            "_start_ts": r["start_ts"], "_score": score, "_dist": dist, "_base": base,
        })
    return out


# ---- festival lookup: dates for named festivals (Upcoming festivals column) -------------------

TM_DISCOVERY = "https://app.ticketmaster.com/discovery/v2/events.json"
_TM_LOOKUP_CACHE: dict = {}
_TM_LOOKUP_LOCK = threading.Lock()
_TM_LOOKUP_TTL = 24 * 3600

GF_COUNTRIES = [x.strip() for x in os.environ.get(
    "GIGS_FESTIVAL_COUNTRIES", "netherlands,belgium,united-kingdom,spain,france,finland"
).split(",") if x.strip()]
GF_INDEX_URL = "https://gofestivals.eu/en/countries/%s"
_GF_INDEX: dict = {"at": 0.0, "rows": []}
_GF_INDEX_LOCK = threading.Lock()
_GF_INDEX_REFRESH_LOCK = threading.Lock()
_GF_INDEX_TTL = 24 * 3600


def _gf_country_events(country):
    """MusicEvent/Festival JSON-LD entries on one gofestivals.eu country page."""
    page = http_get_text(GF_INDEX_URL % country, timeout=40)
    objs = []
    for blk in re.findall(r'<script[^>]*type="application/ld\+json"[^>]*>(.*?)</script>', page, re.S):
        try:
            objs.extend(_walk_jsonld(json.loads(blk)))
        except Exception:
            continue
    out = []
    for e in objs:
        if e.get("@type") not in ("MusicEvent", "Festival"):
            continue
        name = str(e.get("name") or "").strip()
        start_s = str(e.get("startDate") or "").strip()
        if not name or not start_s:
            continue
        loc = e.get("location") or {}
        addr = loc.get("address") or {}
        out.append({"title": name, "start": start_s[:10], "venue": str(loc.get("name") or ""),
                    "city": str(addr.get("addressLocality") or ""), "country": country,
                    "url": str(e.get("url") or "")})
    return out


def _gf_index():
    """All fetched festival rows, cached 24 h (one page per configured country)."""
    now = time.time()
    with _GF_INDEX_LOCK:
        if _GF_INDEX["rows"] and now - float(_GF_INDEX["at"]) < _GF_INDEX_TTL:
            return _GF_INDEX["rows"]
    with _GF_INDEX_REFRESH_LOCK:  # single flight: one thread refreshes, others wait then read
        with _GF_INDEX_LOCK:
            if _GF_INDEX["rows"] and time.time() - float(_GF_INDEX["at"]) < _GF_INDEX_TTL:
                return _GF_INDEX["rows"]
        rows = []
        for c in GF_COUNTRIES:
            try:
                rows.extend(_gf_country_events(c))
            except Exception as exc:  # noqa: BLE001 - one country failing must not kill the rest
                log.warning("gofestivals country %s failed: %s", c, exc)
        if rows:
            with _GF_INDEX_LOCK:
                _GF_INDEX["at"] = now
                _GF_INDEX["rows"] = rows
        return rows


def _tm_festival(name, key, today):
    params = {"apikey": key, "classificationName": "music", "keyword": name, "locale": "*",
              "size": "10", "sort": "date,asc"}
    url = TM_DISCOVERY + "?" + urllib.parse.urlencode(params)
    try:
        req = urllib.request.Request(url, headers={"User-Agent": UA})
        with urllib.request.urlopen(req, timeout=20) as resp:
            data = json.loads(resp.read().decode("utf-8", "replace") or "{}")
    except Exception as exc:  # noqa: BLE001
        log.warning("tm festival lookup %r failed: %s", name, exc)
        return None
    low = name.lower()
    for e in ((data.get("_embedded") or {}).get("events") or []):
        if not isinstance(e, dict):
            continue
        title = str(e.get("name") or "")
        if low not in title.lower():
            continue
        st = (e.get("dates") or {}).get("start") or {}
        start = str(st.get("localDate") or (st.get("dateTime") or "")[:10] or "")
        if not start or start < today:
            continue
        venues = ((e.get("_embedded") or {}).get("venues") or [{}])
        v = venues[0] if isinstance(venues[0], dict) else {}
        return {"start": start, "title": title, "venue": str(v.get("name") or ""),
                "city": str(((v.get("city") or {}).get("name")) or ""),
                "country": str((v.get("country") or {}).get("countryCode") or ""),
                "url": str(e.get("url") or "")}
    return None


# ---- hand-kept festival dates (what the keyless sources do not carry) -----------------------

FESTIVAL_MANUAL_SEED = [
    # name, start, title, venue, city, country, url, source
    ("EDC", "2027-05-14", "EDC Las Vegas 2027 (May 14-16 & 21-23)", "Las Vegas Motor Speedway",
     "Las Vegas", "US", "https://lasvegas.edc.com/", "lasvegas.edc.com 2026-12-20"),
    ("Ultra Miami", "2027-03-26", "Ultra Miami 2027 (Mar 26-28)", "Bayfront Park", "Miami", "US",
     "https://ultramusicfestival.com/", "ultramusicfestival.com 2026-12-20"),
    ("Dreamstate", "2027-11-19", "Dreamstate SoCal 2027 (Nov 19+20)", "", "", "US",
     "https://socal.dreamstateusa.com/", "socal.dreamstateusa.com 2026-12-20"),
]

_FESTIVAL_MANUAL_COLS = ("name", "start", "title", "venue", "city", "country", "url", "source")


def festival_manual_seed():
    """INSERT OR IGNORE the seed rows (a row edited by POST keeps its edit)."""
    conn = db()
    for row in FESTIVAL_MANUAL_SEED:
        conn.execute(
            "INSERT OR IGNORE INTO festival_manual (name, start, title, venue, city, country, url, source)"
            " VALUES (?,?,?,?,?,?,?,?)", row)
    conn.commit()
    conn.close()


def festival_manual_rows():
    try:
        conn = db()
        rows = [dict(zip(_FESTIVAL_MANUAL_COLS, r)) for r in
                conn.execute("SELECT name, start, title, venue, city, country, url, source"
                             " FROM festival_manual ORDER BY start")]
        conn.close()
        return rows
    except Exception as exc:  # noqa: BLE001 - lookup must still work without the table
        log.warning("festival_manual read failed: %s", exc)
        return []


def festival_manual_upsert(body):
    name = str(body.get("name") or "").strip()
    start = str(body.get("start") or "").strip()[:10]
    if not name or not re.match(r"^\d{4}-\d{2}-\d{2}$", start):
        return None, "name and start (YYYY-MM-DD) required"
    vals = [name, start] + [str(body.get(k) or "").strip() for k in _FESTIVAL_MANUAL_COLS[2:]]
    conn = db()
    conn.execute(
        "INSERT INTO festival_manual (name, start, title, venue, city, country, url, source)"
        " VALUES (?,?,?,?,?,?,?,?) ON CONFLICT(name) DO UPDATE SET start=excluded.start,"
        " title=COALESCE(NULLIF(excluded.title,''), festival_manual.title),"
        " venue=COALESCE(NULLIF(excluded.venue,''), festival_manual.venue),"
        " city=COALESCE(NULLIF(excluded.city,''), festival_manual.city),"
        " country=COALESCE(NULLIF(excluded.country,''), festival_manual.country),"
        " url=COALESCE(NULLIF(excluded.url,''), festival_manual.url),"
        " source=COALESCE(NULLIF(excluded.source,''), festival_manual.source)", vals)
    conn.commit()
    conn.close()
    return dict(zip(_FESTIVAL_MANUAL_COLS, vals)), None


def festival_lookup(query):
    """GET /gigs/festival-lookup?names=Defqon.1,Qlimax — dates for named festivals.

    Source order: the gofestivals.eu JSON-LD index across GIGS_FESTIVAL_COUNTRIES (keyless,
    cached 24 h) then Ticketmaster Discovery when TICKETMASTER_API_KEY is set. The local event
    sources carry Finnish events only, so without this the DJ Sets page's festival column had
    no dates. Answers {matches: {name: {start, title, venue, city, country, url}}, missing}."""
    raw = query.get("names") or ""
    sep = "|" if "|" in raw else ","
    names = [n.strip() for n in raw.split(sep) if n.strip()][:25]
    if not names:
        return {"matches": {}, "missing": [], "error": "no names"}
    today = datetime.now(TZ).strftime("%Y-%m-%d")
    out: dict = {}
    # 1) the hand-kept table (EDC, Ultra Miami, Dreamstate) — exact/substring on the name
    manual = festival_manual_rows()
    for name in names:
        low = name.lower()
        for m in manual:
            mn = (m.get("name") or "").lower()
            if (mn == low or low in mn or mn in low) and (m.get("start") or "") >= today:
                out[name] = {"start": m["start"], "title": m.get("title") or m["name"],
                             "venue": m.get("venue") or "", "city": m.get("city") or "",
                             "country": m.get("country") or "", "url": m.get("url") or ""}
                break
    # 2) gofestivals (keyless index), 3) Ticketmaster when a key is set
    idx = _gf_index()
    for name in names:
        if name in out:
            continue
        low = name.lower()
        cands = [r for r in idx if low in r["title"].lower() and r["start"] >= today]
        if cands:
            # an exact title match first (Tomorrowland over Tomorrowland Winter), then the soonest
            cands.sort(key=lambda r: (0 if r["title"].lower() == low else 1, r["start"]))
            out[name] = cands[0]
    missing = [n for n in names if n not in out]
    key = (os.environ.get("TICKETMASTER_API_KEY") or "").strip()
    if missing and key:
        now = time.time()
        for name in missing:
            with _TM_LOOKUP_LOCK:
                hit = _TM_LOOKUP_CACHE.get(name.lower())
            if hit and now - hit[0] < _TM_LOOKUP_TTL:
                m = hit[1]
            else:
                m = _tm_festival(name, key, today)
                with _TM_LOOKUP_LOCK:
                    _TM_LOOKUP_CACHE[name.lower()] = (now, m)
            if m:
                out[name] = m
    return {"matches": out, "missing": [n for n in names if n not in out]}


def events_payload(query):
    now = int(time.time())
    q_from = query.get("from") or ""
    q_to = query.get("to") or ""
    try:
        from_ts = int(datetime.fromisoformat(q_from).replace(tzinfo=TZ).timestamp()) if q_from else now
    except Exception:
        from_ts = now
    try:
        to_ts = int(datetime.fromisoformat(q_to).replace(tzinfo=TZ).timestamp()) if q_to else now + 90 * 86400
    except Exception:
        to_ts = now + 90 * 86400
    sort = (query.get("sort") or "date").lower()
    try:
        radius = float(query.get("radiusKm")) if query.get("radiusKm") else None
    except Exception:
        radius = None
    countries = [c.strip().upper() for c in (query.get("country") or "").split(",") if c.strip()]
    if countries == ["NORDICS"]:
        countries = ["FI", "SE", "NO", "DK", "EE"]
    kinds = [k.strip().lower() for k in (query.get("kind") or "").split(",") if k.strip()]
    only_match = (query.get("match") or "") in ("1", "true", "yes")
    q = (query.get("q") or "").strip().lower()
    try:
        limit = min(200, max(1, int(query.get("limit") or 60)))
    except Exception:
        limit = 60
    try:
        offset = max(0, int(query.get("offset") or 0))
    except Exception:
        offset = 0
    refresh = (query.get("refresh") or "") in ("1", "true", "yes")
    origin = origin_from_query(query)

    key = json.dumps({k: query.get(k) for k in ("from", "to", "sort", "radiusKm", "country", "kind", "match", "q",
                                                "limit", "offset", "lat", "lon", "label", "loc")}, sort_keys=True)
    with CACHE_LOCK:
        hit = CACHE.get(key)
        if hit and not refresh and time.time() - hit[0] < CACHE_TTL:
            out = dict(hit[1])
            out["cached"] = True
            return out

    conn = db()
    total_events = conn.execute("SELECT COUNT(*) c FROM gig_event WHERE status<>'past'").fetchone()["c"]
    snap = snapshot_map()
    gcounts = genre_counts()
    rows = conn.execute(
        "SELECT * FROM gig_event WHERE status NOT IN ('cancelled') AND start_ts>=? AND start_ts<=? ORDER BY start_ts",
        (from_ts, to_ts)).fetchall()
    evs = event_objects(conn, rows, snap, gcounts, origin)
    conn.close()

    def keep(e):
        if countries and (e["venue"]["country"] or "").upper() not in countries:
            return False
        if kinds and (e["kind"] or "").lower() not in kinds:
            return False
        if radius is not None and (e["distanceKm"] is None or e["distanceKm"] > radius):
            return False
        if only_match and e.get("_base", 0) <= 0:
            return False
        if q:
            hay = " ".join([e["title"] or "", (e["venue"]["name"] or ""), (e["venue"]["city"] or ""),
                            " ".join(x["name"] for x in e["lineup"])]).lower()
            if q not in hay:
                return False
        return True

    evf = [e for e in evs if keep(e)]
    if sort == "distance":
        evf.sort(key=lambda e: (e["distanceKm"] is None, e["distanceKm"] if e["distanceKm"] is not None else 0, e["_start_ts"]))
    elif sort == "match":
        evf.sort(key=lambda e: (-e["_score"], e["_start_ts"]))
    else:
        evf.sort(key=lambda e: e["_start_ts"])
    total = len(evf)
    upcoming = sorted(evs, key=lambda e: e["_start_ts"])
    soon = [e["id"] for e in upcoming[:3]]
    fests = [e["id"] for e in sorted(evs, key=lambda e: e["_start_ts"]) if e["kind"] == "festival"][:12]
    page = [{k: v for k, v in e.items() if not k.startswith("_")} for e in evf[offset:offset + limit]]
    payload = {"generatedAt": now, "cached": False, "pending": total_events == 0,
               "home": origin or home_obj(), "count": len(page), "total": total, "events": page,
               "sections": {"soon": soon, "festivals": fests}}
    with CACHE_LOCK:
        CACHE[key] = (time.time(), payload)
    return payload


def event_detail(eid):
    conn = db()
    row = conn.execute("SELECT * FROM gig_event WHERE id=?", (eid,)).fetchone()
    if row is None:
        conn.close()
        return None
    evs = event_objects(conn, [row], snapshot_map(), genre_counts())
    conn.close()
    e = evs[0]
    for k in ("_start_ts", "_score", "_dist"):
        e.pop(k, None)
    e["description"] = row["description"]
    return e


def ics_for(eid):
    e = event_detail(eid)
    if not e or not e.get("start"):
        return None

    def fmt(s):
        dt = datetime.fromisoformat(s).astimezone(timezone.utc)
        return dt.strftime("%Y%m%dT%H%M%SZ")

    name = re.sub(r"[^a-z0-9]+", "-", (e["title"] or "event").lower()).strip("-")[:50] or "event"
    loc = ", ".join(x for x in [e["venue"]["name"], e["venue"]["city"]] if x)
    desc = "Lineup: " + ", ".join(x["name"] for x in e["lineup"]) if e["lineup"] else ""
    body = "\r\n".join([
        "BEGIN:VCALENDAR", "VERSION:2.0", "PRODID:-//ndlb-gigs//EN", "CALSCALE:GREGORIAN",
        "BEGIN:VEVENT", "UID:%s@gigs" % eid, "DTSTAMP:%s" % fmt(e["start"]),
        "DTSTART:%s" % fmt(e["start"]),
        "DTEND:%s" % fmt(e["end"]) if e.get("end") else "DTEND:%s" % fmt(e["start"]),
        "SUMMARY:%s" % (e["title"] or "").replace("\n", " "),
        "LOCATION:%s" % loc, "URL:%s" % (e["links"]["event"] or ""),
        "DESCRIPTION:%s" % (desc + " " + (e["links"]["tickets"][0]["url"] if e["links"]["tickets"] else "")).strip(),
        "END:VEVENT", "END:VCALENDAR", ""])
    return body, name


def status_payload():
    conn = db()
    srcs = [dict(r) for r in conn.execute("SELECT * FROM gig_source_state ORDER BY source")]
    jobs = [dict(r) for r in conn.execute("SELECT * FROM gig_job ORDER BY kind")]
    counts = {t: conn.execute("SELECT COUNT(*) c FROM %s" % t).fetchone()["c"]
              for t in ("gig_event", "gig_venue", "gig_lineup", "gig_event_source", "gig_lib_artist")}
    snap = conn.execute("SELECT MAX(synced_at) m, SUM(owned) o, SUM(adjacent) a FROM gig_lib_artist").fetchone()
    conn.close()
    return {"sources": srcs, "jobs": jobs, "counts": counts,
            "snapshot": {"ageDays": round((time.time() - (snap["m"] or 0)) / 86400, 1),
                         "owned": snap["o"] or 0, "adjacent": snap["a"] or 0},
            "home": home_obj(), "updatedAt": int(time.time()), "version": SERVICE_VERSION}


def health_payload():
    conn = db()
    counts = {t: conn.execute("SELECT COUNT(*) c FROM %s" % t).fetchone()["c"]
              for t in ("gig_event", "gig_venue", "gig_lineup", "gig_lib_artist")}
    conn.close()
    return {"ok": True, "service": "gigs", "version": SERVICE_VERSION, "db": DB_PATH, "counts": counts,
            "worker": "running" if time.time() - WORKER_ALIVE["last"] < 120 else "stalled"}


# ---------------------------------------------------------------------- HTTP handler

class Handler(BaseHTTPRequestHandler):
    server_version = "gigs/" + SERVICE_VERSION

    def log_message(self, fmt, *args):
        log.info("%s %s", self.address_string(), fmt % args)

    def _send(self, code, body, ctype="application/json; charset=utf-8"):
        data = body.encode("utf-8") if isinstance(body, str) else body
        self.send_response(code)
        self.send_header("Content-Type", ctype)
        self.send_header("Content-Length", str(len(data)))
        self.send_header("Access-Control-Allow-Origin", "*")
        self.end_headers()
        self.wfile.write(data)

    def _json(self, obj, code=200):
        self._send(code, json.dumps(obj, ensure_ascii=False))

    def do_OPTIONS(self):
        self.send_response(204)
        self.send_header("Access-Control-Allow-Origin", "*")
        self.send_header("Access-Control-Allow-Headers", "*")
        self.send_header("Access-Control-Allow-Methods", "GET, POST, DELETE, OPTIONS")
        self.end_headers()

    def do_GET(self):
        u = urllib.parse.urlparse(self.path)
        path = u.path.rstrip("/") or "/"
        q = {k: v[0] for k, v in urllib.parse.parse_qs(u.query).items()}
        try:
            if path == "/health":
                return self._json(health_payload())
            if path == "/stats":
                return self._json(status_payload())
            if path in ("/gigs/events", "/events"):
                return self._json(events_payload(q))
            if path in ("/gigs/event", "/event"):
                eid = q.get("id") or ""
                e = event_detail(eid) if eid else None
                if e is None:
                    return self._json({"error": "event ended"}, 404)
                return self._json(e)
            if path in ("/gigs/ics", "/ics"):
                eid = q.get("id") or ""
                r = ics_for(eid) if eid else None
                if r is None:
                    return self._json({"error": "event ended"}, 404)
                body, name = r
                self.send_response(200)
                self.send_header("Content-Type", "text/calendar; charset=utf-8")
                self.send_header("Content-Disposition", 'attachment; filename="%s.ics"' % name)
                self.send_header("Content-Length", str(len(body.encode("utf-8"))))
                self.end_headers()
                self.wfile.write(body.encode("utf-8"))
                return
            if path in ("/gigs/status", "/status"):
                return self._json(status_payload())
            if path in ("/gigs/locations", "/locations"):
                return self._json(locations_payload())
            if path in ("/gigs/festival-lookup", "/festival-lookup"):
                return self._json(festival_lookup(q))
            return self._json({"error": "not found", "path": path}, 404)
        except Exception as exc:  # noqa: BLE001
            log.exception("unexpected failure serving %s", path)
            return self._json({"error": "%s: %s" % (type(exc).__name__, exc)}, 502)

    def do_DELETE(self):
        u = urllib.parse.urlparse(self.path)
        path = u.path.rstrip("/") or "/"
        q = {k: v[0] for k, v in urllib.parse.parse_qs(u.query).items()}
        try:
            if path in ("/gigs/locations", "/locations"):
                n = location_delete(q.get("id") or "")
                return self._json({"deleted": n, **locations_payload()})
            return self._json({"error": "not found", "path": path}, 404)
        except Exception as exc:  # noqa: BLE001
            log.exception("unexpected failure in DELETE %s", path)
            return self._json({"error": "%s: %s" % (type(exc).__name__, exc)}, 502)

    def do_POST(self):
        u = urllib.parse.urlparse(self.path)
        path = u.path.rstrip("/") or "/"
        try:
            n = int(self.headers.get("Content-Length") or 0)
            raw = self.rfile.read(n) if n else b""
            body = json.loads(raw.decode("utf-8", "replace") or "{}")
            if path in ("/gigs/locations", "/locations"):
                rec, err = location_add(body)
                if err:
                    return self._json({"error": err}, 400)
                return self._json({"added": rec, **locations_payload()})
            if path in ("/gigs/festival-manual", "/festival-manual"):
                rec, err = festival_manual_upsert(body if isinstance(body, dict) else {})
                if err:
                    return self._json({"error": err}, 400)
                return self._json({"festival": rec})
            return self._json({"error": "not found", "path": path}, 404)
        except Exception as exc:  # noqa: BLE001
            log.exception("unexpected failure in POST %s", path)
            return self._json({"error": "%s: %s" % (type(exc).__name__, exc)}, 502)


def main():
    ensure_schema()
    conn = db()
    conn.close()
    try:
        festival_manual_seed()
    except Exception as exc:  # noqa: BLE001 - seeding must not keep the service down
        log.warning("festival_manual seed failed: %s", exc)
    threading.Thread(target=worker_loop, name="gigs-worker", daemon=True).start()
    log.info("gigs serving on :%d db=%s version=%s", PORT, DB_PATH, SERVICE_VERSION)
    ThreadingHTTPServer(("0.0.0.0", PORT), Handler).serve_forever()


if __name__ == "__main__":
    main()
