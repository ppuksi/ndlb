"""Navidrome -> Lidarr bridge.

Exposes the artists a user starred in Navidrome as a Lidarr "Custom List"
feed. Lidarr's CustomImport expects a JSON array of objects carrying a single
MusicBrainz artist id:

    [{"MusicBrainzId": "24e1b53c-3085-4581-8472-0b0088d2508c"}, ...]

Navidrome libraries frequently carry no MusicBrainz tags at all, so artist
names are resolved to ids through Lidarr's own /artist/lookup endpoint, which
already speaks to the metadata server Lidarr will use when adding the artist.

A name several artists share is settled by the library itself: unrelated bands
sharing a name do not share a back catalogue, so the candidate whose discography
contains the albums already owned is the right one. Only a name that nothing
distinguishes is reported on /status for a human to pin in overrides.json.
"""

from __future__ import annotations

import hashlib
import html
import html.parser
import hmac
import http.client
import json
import logging
import os
import re
import secrets
import sqlite3
import tempfile
import threading
import time
import urllib.error
import urllib.parse
import urllib.request
import unicodedata
import uuid
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer

log = logging.getLogger("bridge")

NAVIDROME_URL = os.environ.get("NAVIDROME_URL", "http://host.docker.internal:4533").rstrip("/")
NAVIDROME_USER = os.environ.get("NAVIDROME_USER", "")
NAVIDROME_PASS = os.environ.get("NAVIDROME_PASS", "")
LIDARR_URL = os.environ.get("LIDARR_URL", "http://lidarr:8686").rstrip("/")
LIDARR_API_KEY = os.environ.get("LIDARR_API_KEY", "")
# Which import list to refresh when the published set changes. Left empty the
# bridge discovers it, which only works while exactly one CustomImport exists.
LIDARR_IMPORTLIST_ID = os.environ.get("LIDARR_IMPORTLIST_ID", "").strip()
# How long to wait for Lidarr to list an album after its artist is imported.
IMPORT_WAIT_SECONDS = int(os.environ.get("IMPORT_WAIT_SECONDS", "45"))
# MusicBrainz asks for no more than one request a second, and identifies
# callers by User-Agent. Only used to break a tie between same-named artists.
MB_USER_AGENT = os.environ.get(
    "MB_USER_AGENT",
    "navidrome-lidarr-bridge/1.0 (+https://github.com/danielbanariba/navidrome-lidarr-bridge)")
# Discogs carries releases MusicBrainz has never heard of, so it is the better
# source for "what did this band actually put out". Read access needs no OAuth:
# key and secret go straight in a header, and doing so lifts the rate limit from
# 25 requests a minute to 60. Both empty still works, just slower.
DISCOGS_KEY = os.environ.get("DISCOGS_KEY", "").strip()
DISCOGS_SECRET = os.environ.get("DISCOGS_SECRET", "").strip()
# Personal API token (DISCOGS_TOKEN) is the form a single user has, from
# discogs.com/settings/developers; it authenticates the same calls as key/secret.
DISCOGS_TOKEN = os.environ.get("DISCOGS_TOKEN", "").strip()
DISCOGS_MIN_INTERVAL = float(os.environ.get(
    "DISCOGS_MIN_INTERVAL",
    "1.1" if (DISCOGS_KEY and DISCOGS_SECRET) or DISCOGS_TOKEN else "2.5"))
REFRESH_SECONDS = int(os.environ.get("REFRESH_SECONDS", "900"))
# How long a download may sit without a single byte arriving before it is given
# up on. Indexers report the seeder count they saw when they indexed, not the
# one that exists when Lidarr grabs — so a release can pass a seeder threshold
# and still land in a swarm nobody is left in. Five of six queued downloads here
# sat at zero bytes for up to twenty-five hours, holding a slot and blocking the
# album behind them. Zero disables this entirely.
STALLED_HOURS = float(os.environ.get("STALLED_HOURS", "6"))
LISTEN_PORT = int(os.environ.get("LISTEN_PORT", "8687"))

# --- estate patch 2026-12-18 (Cassandra audit item c) -------------------------------
# The bridge has no authentication and the audit measured that a cross-origin preflight
# is approved for any page on the LAN, so a random web page could POST /request and
# start downloads.  POSTs now need an Origin on the allowlist, or a loopback caller
# with no Origin at all (curl from inside the container/host).  GET endpoints and the
# /userscript.js, /panel.user.js routes stay as they were.
ALLOWED_ORIGINS = {o.strip().rstrip("/") for o in os.environ.get("ALLOWED_ORIGINS", "").split(",") if o.strip()}

# Shared secret for non-browser clients (the Feishin build sends it as X-NDLB-Token). When set,
# a POST carrying the token is accepted regardless of Origin; the Origin allowlist still works.
BRIDGE_TOKEN = os.environ.get("BRIDGE_TOKEN", "").strip()
STATE_DIR = os.environ.get("STATE_DIR", "/state")

# --- persistent Discover store (SQLite), 2026-12-19 ---
# The owner's ask: "There should probably be a db which grows slowly according the
# information we pull on and update on background!"  JSON caches have short TTLs and
# forget an entry the moment it expires; this store keeps successful upstream answers
# for days and refreshes the hot ones in the background. Never a partial/empty/error
# answer, never a lock held across a network call.
DB_PATH = os.path.join(STATE_DIR, "discover.db")
DB_ENABLED = os.environ.get("DB_ENABLED", "1").strip().lower() not in ("0", "false", "no")
DB_RETENTION_DAYS = float(os.environ.get("DB_RETENTION_DAYS", "120"))
DB_MAX_ROWS = int(os.environ.get("DB_MAX_ROWS", "20000"))
DB_REFRESH_ENABLED = os.environ.get("DB_REFRESH_ENABLED", "1").strip().lower() not in ("0", "false", "no")
DB_REFRESH_INTERVAL = int(os.environ.get("DB_REFRESH_INTERVAL", "1800"))
DB_REFRESH_BATCH = int(os.environ.get("DB_REFRESH_BATCH", "3"))
DB_HOT_DAYS = float(os.environ.get("DB_HOT_DAYS", "14"))
DB_REFRESH_PACE = float(os.environ.get("DB_REFRESH_PACE", "2.0"))
DB_QUEUE_MAX = int(os.environ.get("DB_QUEUE_MAX", "64"))

# Stale-fallback retention windows (seconds; env-tunable in days). The background
# loop uses the shorter, per-kind normal TTL from the module's own constants.
DB_RETENTION = {
    "artist": float(os.environ.get("DB_RETENTION_ARTIST", "30")) * 86400,
    "artist_resolve": float(os.environ.get("DB_RETENTION_ARTIST_RESOLVE", "30")) * 86400,
    "top_songs": float(os.environ.get("DB_RETENTION_TOP_SONGS", "14")) * 86400,
    "remixes": float(os.environ.get("DB_RETENTION_REMIXES", "14")) * 86400,
    "genre": float(os.environ.get("DB_RETENTION_GENRE", "14")) * 86400,
    "mixes": float(os.environ.get("DB_RETENTION_MIXES", "3")) * 86400,
    "lib_mixes": float(os.environ.get("DB_RETENTION_LIB_MIXES", "1")) * 86400,
    "search_tracks": float(os.environ.get("DB_RETENTION_SEARCH_TRACKS", "1")) * 86400,
    "bio": float(os.environ.get("DB_RETENTION_BIO", "30")) * 86400,
}
_DB_LOCK = threading.Lock()
_DB_CONN = [None]
DB_CONN_FAIL_TTL = float(os.environ.get("DB_CONN_FAIL_TTL", "60"))
_DB_CONN_FAIL_AT = [0.0]
_DB_QUEUE_LOCK = threading.Lock()
_DB_QUEUE = []
_DB_QUEUED = set()


def _db_conn():
    """One connection guarded by _DB_LOCK; schema created on first use (WAL + busy_timeout)."""
    if not DB_ENABLED:
        return None
    with _DB_LOCK:
        if _DB_CONN[0] is not None:
            return _DB_CONN[0]
        # one connect + CREATE TABLE attempt per cooldown on a corrupt/locked DB (v10 audit F5)
        if time.time() - _DB_CONN_FAIL_AT[0] < DB_CONN_FAIL_TTL:
            return None
        try:
            os.makedirs(STATE_DIR, exist_ok=True)
            conn = sqlite3.connect(DB_PATH, check_same_thread=False, timeout=10)
            conn.execute("PRAGMA journal_mode=WAL")
            conn.execute("PRAGMA busy_timeout=10000")
            conn.execute("""CREATE TABLE IF NOT EXISTS entities (
              kind TEXT NOT NULL,
              key TEXT NOT NULL,
              label TEXT,
              payload TEXT NOT NULL,
              created_at REAL NOT NULL,
              fetched_at REAL NOT NULL,
              hit_count INTEGER NOT NULL DEFAULT 0,
              last_hit_at REAL,
              PRIMARY KEY (kind, key)
            )""")
            conn.execute("""CREATE TABLE IF NOT EXISTS refresh_log (
              at REAL, kind TEXT, key TEXT, ok INTEGER, detail TEXT
            )""")
            conn.commit()
            _DB_CONN[0] = conn
        except Exception as exc:  # noqa: BLE001 - a missing DB must not break a route
            _DB_CONN_FAIL_AT[0] = time.time()
            log.warning("discover db unavailable: %s", exc)
            return None
        _DB_CONN_FAIL_AT[0] = 0.0
        return _DB_CONN[0]


def _db_label(**args) -> str:
    """`label` holds the original call arguments as JSON so the background loop can
    refresh an entity through the SAME upstream function after a process restart."""
    return json.dumps(args, sort_keys=True, ensure_ascii=False)


def _db_limited_key(base, limit) -> str:
    """The stored payload IS the post-slice answer, so sliced kinds are keyed by (base, limit):
    a limit=20 request must never be answered with a limit=5 row (v10 audit F1). Old rows
    keyed without the limit simply stop matching; nothing is deleted."""
    return f"{base}|lim={int(limit)}"


def _db_key_base(key) -> str:
    """Strip the |lim=N suffix before reconstructing upstream call args from a DB key."""
    return re.split(r"\|lim=\d+$", str(key), maxsplit=1)[0]


def _db_store(kind: str, key, label, payload) -> None:
    """Upsert one successful upstream payload; preserves created_at/hit_count."""
    conn = _db_conn()
    if conn is None or not isinstance(payload, (dict, list)):
        return
    try:
        text = json.dumps(payload, ensure_ascii=False)
    except (TypeError, ValueError):
        return
    now = time.time()
    with _DB_LOCK:
        try:
            cur = conn.execute("UPDATE entities SET label=?, payload=?, fetched_at=? "
                               "WHERE kind=? AND key=?",
                               (label, text, now, kind, str(key)))
            if cur.rowcount == 0:
                conn.execute("INSERT INTO entities "
                             "(kind,key,label,payload,created_at,fetched_at,hit_count,last_hit_at) "
                             "VALUES (?,?,?,?,?,?,0,NULL)",
                             (kind, str(key), label, text, now, now))
            conn.commit()
        except Exception as exc:  # noqa: BLE001
            log.warning("discover db store failed (%s/%s): %s", kind, key, exc)


def _db_hit(kind: str, key) -> None:
    """Bump hit_count/last_hit_at at most once per row per minute."""
    conn = _db_conn()
    if conn is None:
        return
    now = time.time()
    with _DB_LOCK:
        try:
            row = conn.execute("SELECT last_hit_at FROM entities WHERE kind=? AND key=?",
                               (kind, str(key))).fetchone()
            if row is not None and (not row[0] or now - float(row[0]) >= 60):
                conn.execute("UPDATE entities SET hit_count=hit_count+1, last_hit_at=? "
                             "WHERE kind=? AND key=?", (now, kind, str(key)))
                conn.commit()
        except Exception as exc:  # noqa: BLE001
            log.warning("discover db hit bump failed: %s", exc)


def _db_load(kind: str, key):
    """-> (payload, fetched_at) or None; bumps hit_count at most once per row per minute."""
    conn = _db_conn()
    if conn is None:
        return None
    with _DB_LOCK:
        try:
            row = conn.execute("SELECT payload, fetched_at FROM entities WHERE kind=? AND key=?",
                               (kind, str(key))).fetchone()
        except Exception as exc:  # noqa: BLE001
            log.warning("discover db load failed: %s", exc)
            return None
    if row is None:
        return None
    _db_hit(kind, key)
    try:
        return (json.loads(row[0]), float(row[1]))
    except (TypeError, ValueError) as exc:
        log.warning("discover db bad payload (%s/%s): %s", kind, key, exc)
        return None


def _db_retention(kind: str) -> float:
    return DB_RETENTION.get(kind, 86400.0)


def _db_normal_ttl(kind: str) -> float:
    """Normal per-kind TTL; evaluated at call time (the constants live further down)."""
    return {
        "artist": ARTIST_TTL,
        "artist_resolve": ARTIST_RESOLVE_TTL,
        "top_songs": TOP_SONGS_TTL,
        "remixes": _REMIX_TTL,
        "genre": GENRE_TTL,
        "mixes": _MIXCLOUD_TTL,
        "lib_mixes": _LIBMIX_TTL,
        "search_tracks": 3600.0,
        "bio": 86400.0,
    }.get(kind, 86400.0)


def _db_queue_refresh(kind: str, key, label="") -> bool:
    """Bounded queue, single-flight per (kind,key); the worker runs one at a time, paced."""
    with _DB_QUEUE_LOCK:
        ident = (kind, str(key))
        if ident in _DB_QUEUED or len(_DB_QUEUE) >= DB_QUEUE_MAX:
            return False
        _DB_QUEUED.add(ident)
        _DB_QUEUE.append((kind, str(key), label or ""))
        return True


def _db_stale(kind: str, key, label: str = ""):
    """A usable DB row inside its retention window -> payload + `stale`, plus one
    queued async refresh. None when there is no usable row."""
    hit = _db_load(kind, key)
    if hit is None:
        return None
    payload, fetched_at = hit
    if not isinstance(payload, dict):
        return None
    age = time.time() - fetched_at
    if age > _db_retention(kind):
        return None
    if age <= _db_normal_ttl(kind):
        # young enough to be a normal cache hit: not stale, and no upstream refresh is queued
        # (without this the DB-first path of a kind without a local TTL cache -- search_tracks,
        # mixes -- answered stale:true and re-fetched upstream on every single call).
        out = dict(payload)
        out["stale"] = False
        if "cached" in out:
            out["cached"] = True
        return out
    _db_queue_refresh(kind, key, label)
    out = dict(payload)
    out["stale"] = True
    if "cached" in out:
        out["cached"] = True
    return out


def _db_log_refresh(kind: str, key, ok: bool, detail: str) -> None:
    conn = _db_conn()
    if conn is None:
        return
    with _DB_LOCK:
        try:
            conn.execute("INSERT INTO refresh_log (at,kind,key,ok,detail) VALUES (?,?,?,?,?)",
                         (time.time(), kind, str(key), 1 if ok else 0, str(detail or "")[:200]))
            conn.commit()
        except Exception as exc:  # noqa: BLE001
            log.warning("discover db refresh log failed: %s", exc)


def _db_refresh_entity(kind: str, key, label: str) -> tuple[bool, str]:
    """Refresh through the SAME upstream function (force). A failure leaves the row."""
    if not DB_ENABLED:
        return False, "db disabled"
    # ok=1 means "data refreshed", not "no exception": compare fetched_at (v10 audit F4)
    before = _db_load(kind, key)
    before_at = float(before[1]) if before else 0.0
    try:
        args = json.loads(label or "{}")
        if not isinstance(args, dict):
            args = {}
    except ValueError:
        args = {}
    try:
        if kind == "artist":
            artist_info(key, refresh=True)
        elif kind == "artist_resolve":
            artist_by_library_id(key, refresh=True)
        elif kind == "top_songs":
            top_songs(args.get("mbid") or "", args.get("name") or "",
                      limit=args.get("limit") or 20, refresh=True)
        elif kind == "remixes":
            remixes(args.get("title") or "", args.get("artist") or "",
                    limit=args.get("limit") or 25, force=True)
        elif kind == "mixes":
            src, _, qkey = _db_key_base(key).partition("|")
            q = args.get("q") or qkey.replace("_", " ")
            mixes(q, limit=args.get("limit") or 12, source=src or "youtube", force=True)
        elif kind == "lib_mixes":
            library_mixes(args.get("artist") or _db_key_base(key), limit=args.get("limit") or 10,
                          force=True)
        elif kind == "search_tracks":
            track_search(args.get("q") or _db_key_base(key), limit=args.get("limit") or 20, force=True)
        elif kind == "genre":
            genre(args.get("tag") or _db_key_base(key), limit=args.get("limit") or 30, refresh=True)
        elif kind == "bio":
            lang, _, title = str(key).partition("|")
            _kiwix_summary(lang, title, force=True)
        else:
            return False, "unknown kind"
        after = _db_load(kind, key)
        after_at = float(after[1]) if after else 0.0
        if after_at > before_at:
            return True, "forced upstream"
        return False, "forced upstream; fetched_at unchanged (upstream produced no new row)"
    except Exception as exc:  # noqa: BLE001
        return False, (f"{type(exc).__name__}: {exc}")[:200]


def _db_queue_loop() -> None:
    """Single worker: one refresh at a time, paced, never holding the DB lock while waiting."""
    while True:
        time.sleep(1.0)
        try:
            with _DB_QUEUE_LOCK:
                if not _DB_QUEUE:
                    continue
                kind, key, label = _DB_QUEUE.pop(0)
            try:
                ok, detail = _db_refresh_entity(kind, key, label)
                _db_log_refresh(kind, key, ok, detail)
            finally:
                with _DB_QUEUE_LOCK:
                    _DB_QUEUED.discard((kind, key))
            time.sleep(DB_REFRESH_PACE)
        except Exception:  # noqa: BLE001
            log.warning("discover db queue loop error", exc_info=True)
            time.sleep(5)


def _db_hot_candidates() -> list[tuple[str, str, str]]:
    """Hot (last_hit_at within DB_HOT_DAYS) entities past their normal TTL, ordered by last
    ATTEMPT (never-attempted first, oldest fetched_at as tiebreak): a permanently failing
    upstream cannot monopolise the batch (v10 audit F2)."""
    conn = _db_conn()
    if conn is None:
        return []
    with _DB_LOCK:
        try:
            rows = conn.execute(
                "SELECT e.kind, e.key, e.label, e.fetched_at FROM entities e "
                "LEFT JOIN (SELECT kind, key, MAX(at) AS last_at FROM refresh_log "
                "GROUP BY kind, key) r ON r.kind = e.kind AND r.key = e.key "
                "WHERE e.last_hit_at IS NOT NULL AND e.last_hit_at >= ? "
                "ORDER BY COALESCE(r.last_at, 0) ASC, e.fetched_at ASC",
                (time.time() - DB_HOT_DAYS * 86400,)).fetchall()
        except Exception as exc:  # noqa: BLE001
            log.warning("discover db hot candidates failed: %s", exc)
            return []
    out = []
    now = time.time()
    for kind, key, label, fetched_at in rows:
        if now - float(fetched_at or 0) > _db_normal_ttl(kind):
            out.append((kind, key, label or ""))
            if len(out) >= DB_REFRESH_BATCH:
                break
    return out


def _db_prune() -> None:
    """Growth control: drop old rows, cap the table, keep the refresh log bounded."""
    conn = _db_conn()
    if conn is None:
        return
    with _DB_LOCK:
        try:
            conn.execute("DELETE FROM entities WHERE COALESCE(last_hit_at, fetched_at) < ?",
                         (time.time() - DB_RETENTION_DAYS * 86400,))
            total = conn.execute("SELECT COUNT(*) FROM entities").fetchone()[0]
            if total > DB_MAX_ROWS:
                conn.execute("DELETE FROM entities WHERE (kind, key) IN ("
                             "SELECT kind, key FROM entities "
                             "ORDER BY COALESCE(last_hit_at, fetched_at) ASC LIMIT ?)",
                             (total - DB_MAX_ROWS,))
            conn.execute("DELETE FROM refresh_log WHERE at < ?", (time.time() - 30 * 86400,))
            conn.commit()
        except Exception as exc:  # noqa: BLE001
            log.warning("discover db prune failed: %s", exc)


def _db_refresh_once() -> None:
    for kind, key, label in _db_hot_candidates():
        ok, detail = _db_refresh_entity(kind, key, label)
        _db_log_refresh(kind, key, ok, detail)
        time.sleep(DB_REFRESH_PACE)  # existing MB/Deezer pacing is inside the callers
    _db_prune()


def _db_refresh_loop() -> None:
    """Daemon from main(): every DB_REFRESH_INTERVAL s, refresh the hot stale rows."""
    while True:
        time.sleep(max(1, DB_REFRESH_INTERVAL))
        try:
            _db_refresh_once()
        except Exception:  # noqa: BLE001
            log.warning("discover db refresh loop error", exc_info=True)


def db_status() -> dict:
    """GET /db-status payload (open GET, read-only)."""
    conn = _db_conn()
    counts, last, oldest, newest = {}, [], None, None
    if conn is not None:
        with _DB_LOCK:
            try:
                counts = {str(k): int(n) for k, n in
                          conn.execute("SELECT kind, COUNT(*) FROM entities GROUP BY kind")}
                last = conn.execute("SELECT at, kind, key, ok, detail FROM refresh_log "
                                    "ORDER BY at DESC LIMIT 10").fetchall()
                oldest, newest = conn.execute(
                    "SELECT MIN(fetched_at), MAX(fetched_at) FROM entities").fetchone()
            except Exception as exc:  # noqa: BLE001
                log.warning("discover db status failed: %s", exc)
    try:
        size = os.path.getsize(DB_PATH)
    except OSError:
        size = 0
    return {"path": DB_PATH, "sizeBytes": size, "counts": counts,
            "total": sum(counts.values()),
            "lastRefreshes": [{"at": r[0], "kind": r[1], "key": r[2],
                               "ok": bool(r[3]), "detail": r[4]} for r in last],
            "refreshEnabled": bool(DB_REFRESH_ENABLED), "intervalSec": DB_REFRESH_INTERVAL,
            "oldest": oldest, "newest": newest}

# api.lidarr.audio is rate limited: pause between lookups, and back a failing
# name off exponentially instead of re-asking for it every single sync.
LOOKUP_DELAY_SECONDS = float(os.environ.get("LOOKUP_DELAY_SECONDS", "0.5"))
MAX_BACKOFF_SECONDS = int(os.environ.get("MAX_BACKOFF_SECONDS", str(6 * 3600)))

CACHE_PATH = os.path.join(STATE_DIR, "resolved.json")
OVERRIDES_PATH = os.path.join(STATE_DIR, "overrides.json")
# The set Lidarr was last told about. Persisted so a restart does not look like
# a change and refresh the list for nothing.
PUBLISHED_PATH = os.path.join(STATE_DIR, "published.json")
# Albums somebody actually asked for. Lidarr's monitored flag was standing in
# for this, and it cannot: Lidarr monitors an album the moment it enters the
# catalogue, whether or not a human ever wanted it. On this library that made
# eighty-six records the panel reported as "Requested" that nobody had ever
# requested — and it made the phantoms indistinguishable from real requests, so
# neither could be cleaned up without losing the other.
REQUESTED_PATH = os.path.join(STATE_DIR, "requested.json")
# How much was left to fetch last time each download was looked at, and when it
# was first seen at that figure. Progress is what decides a stall, not age: a
# twenty-gigabyte discography crawling along is working, and a two-megabyte
# single that has not moved since yesterday is not.
STALLED_PATH = os.path.join(STATE_DIR, "stalled.json")
# The userscript that draws the panel inside Navidrome, served from /panel.user.js.
PANEL_PATH = os.environ.get("PANEL_PATH", "/app/panel.user.js")

# Where /userscript.js mirrors the panel from, and for how long a copy is kept.
# Serving it here rather than sending the browser to GitHub keeps the download
# on the same origin, which a blocklist or a shield cannot quietly break, and
# lets Tampermonkey update itself from a URL that is always reachable.
USERSCRIPT_SOURCE = os.environ.get(
    "USERSCRIPT_SOURCE",
    "https://raw.githubusercontent.com/danielbanariba/"
    "navidrome-missing-albums-userscript/main/navidrome-missing-albums.user.js")
USERSCRIPT_TTL = int(os.environ.get("USERSCRIPT_TTL", "600"))
# The URL the browser reaches /userscript.js at. Tampermonkey re-checks whatever
# @updateURL says, so this has to be the address the browser can actually use —
# not the one the container sees. Left empty it is derived from the request,
# which is right when the bridge is reached directly and wrong behind a proxy
# that strips a path prefix.
PUBLIC_SCRIPT_URL = os.environ.get("PUBLIC_SCRIPT_URL", "").strip()

# Only one sync may run at a time: the background loop and every GET /sync
# request (ThreadingHTTPServer serves each connection on its own thread) would
# otherwise interleave their writes to resolved.json.
SYNC_LOCK = threading.Lock()
# requested.json is read-modify-written by both /request and /request-discography (and
# the request thread pool is threaded), so its writers take a lock of their own. SYNC_LOCK
# is the sync loop's and can be held for a whole sync, so not that one.
REQUESTED_LOCK = threading.Lock()

# --- /missing result cache (estate patch) ---------------------------------------------
# /missing is expensive when cold: Discogs lookups + Lidarr calls, 5-30 s for an artist with
# a big catalogue. Feishin and the Navidrome panel both fetch it on every artist page visit.
# Cache the answer per Navidrome artist id for TTL seconds; ?refresh=1 bypasses; a request
# that changes state clears the cache.
MISSING_CACHE_TTL = float(os.environ.get("MISSING_CACHE_TTL", "600"))
MISSING_CACHE_LOCK = threading.Lock()
_MISSING_CACHE: dict[str, tuple[float, dict]] = {}
MISSING_CACHE_PATH = os.path.join(STATE_DIR, "missing_cache.json")
_MISSING_CACHE_LOADED = [False]
# Auto-escalation (item 3): N unsatisfied individual requests for one artist -> discography grab.
ESCALATE_MIN_REQUESTED = int(os.environ.get("ESCALATE_MIN_REQUESTED", "3"))
ESCALATE_AFTER = float(os.environ.get("ESCALATE_AFTER", "3600"))
ESCALATE_COOLDOWN = float(os.environ.get("ESCALATE_COOLDOWN", "21600"))
ESCALATED_PATH = os.path.join(STATE_DIR, "escalated.json")
# --- Discover (item 4) -------------------------------------------------------------------
# Similar artists come from ListenBrainz Labs (keyless, 1 req/s, algorithm string = dataset
# version). Results are cached persistently for DISCOVER_TTL seconds with stale-while-revalidate
# and single-flight; provider errors are never cached (short DISCOVER_ERROR_COOLDOWN instead).
DISCOVER_CACHE_PATH = os.path.join(STATE_DIR, "discover_cache.json")
DISCOVER_TTL = float(os.environ.get("DISCOVER_TTL", str(7 * 86400)))
DISCOVER_ALGORITHM = os.environ.get(
    "DISCOVER_ALGORITHM",
    "session_based_days_7500_session_300_contribution_5_threshold_10_limit_100_filter_True_skip_30")
DISCOVER_LIMIT = int(os.environ.get("DISCOVER_LIMIT", "25"))
DISCOVER_MIN_INTERVAL = float(os.environ.get("DISCOVER_MIN_INTERVAL", "1.0"))
DISCOVER_WAIT = float(os.environ.get("DISCOVER_WAIT", "3.0"))
DISCOVER_ERROR_COOLDOWN = float(os.environ.get("DISCOVER_ERROR_COOLDOWN", "60"))
DISCOVER_ENABLED = os.environ.get("DISCOVER_ENABLED", "1").strip().lower() not in ("0", "false", "no")
DISCOVER_UA = "navidrome-lidarr-bridge/1.0 (+homelab)"
OWNED_CACHE_TTL = float(os.environ.get("OWNED_CACHE_TTL", "600"))
DISCOVER_ALBUM_WAIT = float(os.environ.get("DISCOVER_ALBUM_WAIT", "20"))
# --- Discover artist detail cache (item 4 follow-up) ----------------------------------
ARTIST_CACHE_PATH = os.path.join(STATE_DIR, "artist_cache.json")
ARTIST_TTL = float(os.environ.get("ARTIST_TTL", str(7 * 86400)))
ARTIST_IMAGE_TTL = float(os.environ.get("ARTIST_IMAGE_TTL", str(30 * 86400)))
# A Deezer-sourced discography is a stopgap: retry MusicBrainz after 5 min.
ARTIST_FALLBACK_TTL = float(os.environ.get("ARTIST_FALLBACK_TTL", "300"))
MB_UA = "navidrome-lidarr-bridge/1.0 (+homelab)"
MB_API = os.environ.get("MB_API", "https://musicbrainz.org/ws/2").rstrip("/")
MB_MIN_INTERVAL = float(os.environ.get("MB_MIN_INTERVAL", "1.2"))
_ARTIST_LOCK = threading.Lock()
_ARTIST_CACHE: dict[str, dict] = {}
_ARTIST_IMAGES: dict[str, dict] = {}
_ARTIST_LOADED = [False]
_ARTIST_LAST_MB_CALL = [0.0]
_DISCOVER_LOCK = threading.Lock()
_DISCOVER_CACHE: dict[str, dict] = {}
_DISCOVER_LOADED = [False]
_DISCOVER_INFLIGHT: dict[str, threading.Event] = {}
_DISCOVER_LAST_CALL = [0.0]
_DISCOVER_LAST_ERROR: dict[str, tuple[float, str]] = {}
_OWNED_LOCK = threading.Lock()
_OWNED_CACHE: dict[str, dict] = {}

# name -> {attempts, retry_at, reason, candidates}. In memory only, guarded by
# SYNC_LOCK; a restart simply retries everything once.
_BACKOFF: dict[str, dict] = {}


class BridgeError(RuntimeError):
    pass


# Errors that mean "this HTTP call did not produce usable JSON". urlopen only
# wraps *connection* failures in URLError; timeouts, resets and truncated or
# non-JSON bodies surface while the body is being read.
FETCH_ERRORS = (OSError, ValueError, http.client.HTTPException, BridgeError)


def _is_mbid(value: object) -> bool:
    """True for a canonical MusicBrainz id (a dashed UUID, any case)."""
    if not isinstance(value, str):
        return False
    try:
        return str(uuid.UUID(value)) == value.strip().lower()
    except (ValueError, AttributeError, TypeError):
        return False


def _get_json(url: str, headers: dict | None = None) -> object:
    req = urllib.request.Request(url, headers=headers or {})
    with urllib.request.urlopen(req, timeout=30) as resp:
        return json.load(resp)


def subsonic(endpoint: str, **params) -> dict:
    """Call a Subsonic endpoint using salted-token auth."""
    if not (NAVIDROME_USER and NAVIDROME_PASS):
        raise BridgeError("NAVIDROME_USER / NAVIDROME_PASS are not set")
    salt = secrets.token_hex(8)
    digest = hashlib.md5((NAVIDROME_PASS + salt).encode(), usedforsecurity=False)
    query = urllib.parse.urlencode({
        "u": NAVIDROME_USER, "t": digest.hexdigest(), "s": salt,
        "v": "1.16.1", "c": "navidrome-lidarr-bridge", "f": "json",
        **params,
    })
    payload = _get_json(f"{NAVIDROME_URL}/rest/{endpoint}?{query}")
    if not isinstance(payload, dict):
        raise BridgeError(f"{endpoint}: unexpected response body")
    # Navidrome answers auth failures with HTTP 200 and status "failed", so the
    # envelope is the only place a bad password shows up.
    body = payload.get("subsonic-response", {})
    if body.get("status") != "ok":
        raise BridgeError(f"{endpoint}: {body.get('error', {}).get('message', 'unknown error')}")
    return body


def starred_artists() -> dict[str, dict]:
    """Starred artist names -> {"id": Navidrome id, "mbid": tagged id or None}.

    The Navidrome id is carried along because disambiguating a shared name needs
    to know which albums the library actually holds for it.
    """
    body = subsonic("getStarred2")
    out: dict[str, dict] = {}
    for artist in body.get("starred2", {}).get("artist", []) or []:
        name = (artist.get("name") or "").strip()
        if not name:
            continue
        tagged = artist.get("musicBrainzId")
        entry = out.setdefault(name, {"id": artist.get("id"), "mbid": None})
        # A duplicate name must not erase an id seen on an earlier entry.
        if _is_mbid(tagged):
            entry["mbid"] = tagged.strip().lower()
    return out


def owned_titles(nd_artist_id: str) -> set[str]:
    """Normalised album titles the library holds for a Navidrome artist."""
    artist = subsonic("getArtist", id=nd_artist_id).get("artist", {})
    return {norm_title(a["name"]) for a in artist.get("album", []) if a.get("name")}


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


_DISCOGS_LAST = [0.0]


def discogs_get(path: str) -> dict:
    """Call Discogs, throttled, identifying ourselves as it requires."""
    wait = DISCOGS_MIN_INTERVAL - (time.monotonic() - _DISCOGS_LAST[0])
    if wait > 0:
        time.sleep(wait)
    _DISCOGS_LAST[0] = time.monotonic()
    headers = {"User-Agent": MB_USER_AGENT}
    if DISCOGS_KEY and DISCOGS_SECRET:
        headers["Authorization"] = f"Discogs key={DISCOGS_KEY}, secret={DISCOGS_SECRET}"
    elif DISCOGS_TOKEN:
        headers["Authorization"] = f"Discogs token={DISCOGS_TOKEN}"
    req = urllib.request.Request("https://api.discogs.com" + path, headers=headers)
    with urllib.request.urlopen(req, timeout=30) as resp:
        return json.load(resp)


def discogs_artist_id(name: str, owned: set[str]) -> int | None:
    """Find the Discogs artist by searching for a record it is known to have.

    Discogs lists 326 artists called "Delirium", so asking it by name is
    hopeless. Asking for one of their records is not: a release title that
    returns a single hit has identified the artist, because no other band by
    that name released a record by that title.

    Titles are tried until one is that specific. A title shared with other
    bands simply returns several hits and is skipped.
    """
    for title in sorted(owned):
        if not title:
            continue
        query = urllib.parse.urlencode({
            "type": "release", "artist": name, "release_title": title, "per_page": 5,
        })
        try:
            found = discogs_get(f"/database/search?{query}").get("results") or []
        except FETCH_ERRORS as exc:
            log.warning("discogs search failed for %r / %r: %s", name, title, exc)
            continue
        if len(found) != 1:
            continue
        try:
            release = discogs_get(f"/releases/{found[0]['id']}")
        except FETCH_ERRORS as exc:
            log.warning("discogs release %s unreadable: %s", found[0]["id"], exc)
            continue
        artists = release.get("artists") or []
        if artists:
            log.info("discogs: %r identified as %r via %r",
                     name, artists[0].get("name"), title)
            return int(artists[0]["id"])
    return None


def discogs_discography(artist_id: int) -> list[dict]:
    """Albums Discogs credits to this artist, newest title kept once.

    Only main-artist entries count: an appearance on somebody else's record is
    not part of a discography. Compilations are dropped for the same reason a
    "Greatest Hits" is not a missing album.
    """
    data = discogs_get(f"/artists/{artist_id}/releases?per_page=100&sort=year")
    out: dict[str, dict] = {}
    for rel in data.get("releases", []):
        if rel.get("role") != "Main":
            continue
        fmt = str(rel.get("format") or "")
        if "Comp" in fmt or "Single" in fmt:
            continue
        title = (rel.get("title") or "").strip()
        if not title:
            continue
        key = norm_title(title)
        year = str(rel.get("year") or "")
        # The same album appears as a master and again per pressing; keep the
        # earliest year, which is the one a discography should show.
        prev = out.get(key)
        if prev is None or (year and (not prev["year"] or year < prev["year"])):
            # The listing already carries a thumbnail per release, so cover art
            # costs nothing beyond this one request.
            out[key] = {"title": title, "year": year, "cover": rel.get("thumb") or ""}
    return sorted(out.values(), key=lambda a: a["year"] or "9999")


def owns_title(owned: set[str], title: str) -> bool:
    """Whether the library already holds this catalogue title.

    An owned copy often carries an edition suffix the catalogue title does not
    — "Raping Uranus: The Lost Tracks Of Alien Fucker" against plain "Raping
    Uranus" — and those suffixes are not always parenthesised, so a prefix
    match catches them. Only in that direction: an owned plain title must not
    satisfy a distinct catalogue entry that extends it, such as a live
    recording named after the studio album.

    Both the missing list and identity checking ask this question, and they
    have to answer it the same way. When they disagreed, an artist whose only
    shared record carried such a suffix looked like a different band entirely.
    """
    return owned_match(owned, title) is not None


# A split is credited to two acts, and no two catalogues write it the same way:
# the library calls one here "Mizar vs Spasm" where MusicBrainz has
# "Spasm / Mizar". Same record, same two bands, reversed — and compared as
# strings it read as an album nobody owns.
_SPLIT = re.compile(r"\s+vs\s+")


def split_parts(key: str) -> frozenset[str] | None:
    """The acts named by a split title, or None when it is not one.

    Only titles that name more than one act qualify, so an ordinary album is
    never compared this way — matching by unordered parts is looser than
    matching by string, and it is only safe where the order genuinely carries
    no meaning.
    """
    parts = {p.strip() for p in _SPLIT.split(key) if p.strip()}
    return frozenset(parts) if len(parts) > 1 else None


def owned_match(owned, title: str) -> str | None:
    """The owned title that satisfies this catalogue title, or None.

    Same rule as owns_title, which is written in terms of this one so the two
    can never drift. Callers that need to know *which* copy matched — to name
    its Navidrome id, say — ask here instead of matching titles a second time.
    """
    key = norm_title(title)
    for have in owned:
        if have == key or have.startswith(key + " "):
            return have
    parts = split_parts(key)
    if parts is not None:
        for have in owned:
            if split_parts(have) == parts:
                return have
    return None


def catalogue_overlap(mbid: str, owned: set[str]) -> tuple[set[str], int]:
    """What an artist's catalogue shares with the library, and its size.

    A catalogue that could not be read, or that lists nothing at all, reports
    zero for both. That distinction matters: absence of evidence is not
    evidence of a mismatch, and only a real discography that shares nothing
    with a real library says anything about identity.
    """
    try:
        albums = musicbrainz_albums(mbid)
    except FETCH_ERRORS as exc:
        log.warning("discography lookup failed for %s: %s", mbid, exc)
        return set(), 0
    return {t for t in albums if owns_title(owned, t)}, len(albums)


def disambiguate(candidates: list[dict], owned: set[str]) -> tuple[dict | None, list[dict]]:
    """Pick the artist whose discography contains the albums already owned.

    Several unrelated bands share a name, but they do not share a back
    catalogue. Holding "Abismo" and "Los signos del Fauno" identifies exactly
    one of the ten artists called Delirium, and no human has to be asked.

    Returns the winner and, either way, every candidate with its overlap so an
    unresolved name can show its working.
    """
    scored = []
    for cand in candidates:
        overlap, total = catalogue_overlap(cand["foreignArtistId"], owned)
        scored.append({"candidate": cand, "overlap": overlap, "total": total})
    scored.sort(key=lambda s: len(s["overlap"]), reverse=True)

    report = [
        {"mbid": s["candidate"]["foreignArtistId"],
         "disambiguation": s["candidate"].get("disambiguation") or "",
         "albums_in_common": sorted(s["overlap"])}
        for s in scored
    ]
    best = scored[0] if scored else None
    if not best or not best["overlap"]:
        return None, report
    # A tie is not an answer: two catalogues matching equally well means the
    # library cannot tell them apart either.
    runner_up = scored[1]["overlap"] if len(scored) > 1 else set()
    if len(best["overlap"]) == len(runner_up):
        return None, report
    return best["candidate"], report


def lidarr_lookup(name: str) -> list[dict]:
    if not LIDARR_API_KEY:
        raise BridgeError("LIDARR_API_KEY is not set")
    url = f"{LIDARR_URL}/api/v1/artist/lookup?" + urllib.parse.urlencode({"term": name})
    results = _get_json(url, {"X-Api-Key": LIDARR_API_KEY})
    if not isinstance(results, list):
        raise BridgeError("artist/lookup did not return a list")
    return results


def _send_json(url: str, body: object, method: str, headers: dict | None = None) -> object:
    payload = json.dumps(body).encode()
    req = urllib.request.Request(url, data=payload, method=method,
                                 headers={"Content-Type": "application/json", **(headers or {})})
    with urllib.request.urlopen(req, timeout=30) as resp:
        raw = resp.read()
        return json.loads(raw) if raw else None


def _post_json(url: str, body: object, headers: dict | None = None) -> object:
    return _send_json(url, body, "POST", headers)


def _put_json(url: str, body: object, headers: dict | None = None) -> object:
    return _send_json(url, body, "PUT", headers)


def _delete(url: str, headers: dict | None = None) -> None:
    """A DELETE whose reply is not worth reading.

    Lidarr answers an empty body here, and json.load on nothing raises — which
    would report a removal that worked as a failure.
    """
    req = urllib.request.Request(url, headers=headers or {}, method="DELETE")
    with urllib.request.urlopen(req, timeout=60) as resp:
        resp.read()


# Resolved once per process: the id only changes if the list is recreated.
_IMPORTLIST_ID: int | None = None


def importlist_id() -> int | None:
    """The Lidarr import list to refresh, from config or by discovery."""
    global _IMPORTLIST_ID
    if LIDARR_IMPORTLIST_ID.isdigit():
        return int(LIDARR_IMPORTLIST_ID)
    if _IMPORTLIST_ID is not None:
        return _IMPORTLIST_ID

    lists = _get_json(f"{LIDARR_URL}/api/v1/importlist", {"X-Api-Key": LIDARR_API_KEY})
    if not isinstance(lists, list):
        raise BridgeError("importlist did not return a list")
    custom = [item for item in lists
              if isinstance(item, dict) and item.get("implementation") == "CustomImport"]
    if len(custom) != 1:
        # Guessing between several would refresh somebody else's list.
        raise BridgeError(
            f"found {len(custom)} CustomImport lists; set LIDARR_IMPORTLIST_ID to pick one")
    _IMPORTLIST_ID = int(custom[0]["id"])
    log.info("lidarr import list discovered: id=%d", _IMPORTLIST_ID)
    return _IMPORTLIST_ID


def notify_lidarr() -> str:
    """Ask Lidarr to re-read the list now.

    A plain ImportListSync respects the list's MinRefreshInterval (6h for
    CustomImport) and would silently do nothing; passing definitionId takes the
    single-list path, which fetches immediately.
    """
    list_id = importlist_id()
    if list_id is None:
        return "no import list to refresh"
    _post_json(f"{LIDARR_URL}/api/v1/command",
               {"name": "ImportListSync", "definitionId": list_id},
               {"X-Api-Key": LIDARR_API_KEY})
    return f"refreshed import list {list_id}"


def lidarr_get(path: str) -> object:
    if not LIDARR_API_KEY:
        raise BridgeError("LIDARR_API_KEY is not set")
    return _get_json(f"{LIDARR_URL}{path}", {"X-Api-Key": LIDARR_API_KEY})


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


# Secondary types that describe a record rather than add one to a discography.
_NOT_A_GAP = {
    "compilation", "live", "remix", "soundtrack", "dj-mix", "mixtape/street",
    "demo", "interview", "audiobook", "audio drama", "spokenword",
}


def is_studio(album: dict) -> bool:
    """Whether a Lidarr album counts as a gap when the library lacks it.

    Lidarr's metadata profile is deliberately wide, so that every record the
    library already holds — demos, EPs, live sets — is catalogued and can carry
    a quality badge. That same width would otherwise fill the missing list with
    singles nobody considers absent.
    """
    if (album.get("albumType") or "") != "Album":
        return False
    return not any((s or "").lower() in _NOT_A_GAP
                   for s in (album.get("secondaryTypes") or []))


def enumerating_pressings(added: int, catalogue: int) -> bool:
    """Whether a second catalogue is naming records or listing pressings.

    Discogs earns its place by covering what MusicBrainz missed: for a band
    nobody catalogued properly it found three records that were genuinely
    absent, one of them already on the shelf.

    For a band everybody catalogued it does something else entirely. It lists
    every pressing, so AC/DC — whose seventeen albums MusicBrainz has in full —
    came back with sixty-one more singles, promos and radio specials, burying
    the thirteen records that could actually be requested.

    Adding more than the catalogue holds is the signal. A source filling gaps
    adds a few; one enumerating pressings adds more than exist. An empty
    catalogue proves nothing either way and is left alone, because that is the
    case where the second source is all there is.
    """
    return catalogue > 0 and added > catalogue


def _missing_albums_uncached(nd_artist_id: str) -> dict:
    """Albums Lidarr knows for this artist that Navidrome does not have.

    Lidarr's own "missing" count is useless here: it only sees its own root
    folder, so every album already in the wider library reads as missing.
    Navidrome is the authority on what is actually owned.
    """
    artist = subsonic("getArtist", id=nd_artist_id).get("artist", {})
    name = (artist.get("name") or "").strip()
    if not name:
        raise BridgeError(f"no Navidrome artist with id {nd_artist_id!r}")
    # Titles are how the catalogues are compared, but they are a poor way to
    # pair a browser tile with its entry afterwards: MusicBrainz files the 1999
    # demo as "Ultra Vomit" while the library calls the folder "Demo", and no
    # amount of normalising makes those two strings meet. The Navidrome id does
    # meet, exactly, so it travels with the answer.
    owned_ids: dict[str, str] = {}
    for album in artist.get("album", []):
        if album.get("name") and album.get("id"):
            owned_ids.setdefault(norm_title(album["name"]), album["id"])
    owned = set(owned_ids)

    def is_owned(title: str) -> bool:
        return owns_title(owned, title)

    overrides, _ = _read_overrides()
    mbid = overrides.get(name) or _load(CACHE_PATH, {}).get(name)

    catalogue = lidarr_get("/api/v1/artist")
    match = next((a for a in catalogue if a.get("foreignArtistId") == mbid), None) if mbid else None
    if match is None:
        # An artist can be in Lidarr without ever having been starred: pressing
        # Request on one imports it on the spot. Looking only in the starred
        # cache then answered "not monitored yet" about an artist Lidarr was
        # already holding and searching for — and hid, from the one page that
        # should show it, the fact that those albums had been asked for.
        match = next((a for a in catalogue
                      if norm_title(a.get("artistName", "")) == norm_title(name)), None)

    if match is None:
        return {"artist": name, "monitored": False, "owned": len(owned), "missing": [],
                "hint": ("starred, but Lidarr has not imported it yet" if mbid
                         else "not monitored yet — star this artist in Navidrome")}

    # Lidarr's catalogue is what can actually be requested, because everything
    # it does is keyed on MusicBrainz ids.
    asked = _load(REQUESTED_PATH, {})
    entries = []
    for album in lidarr_get(f"/api/v1/album?artistId={match['id']}"):
        entries.append((album, {
            "id": album["id"], "title": album["title"],
            "year": (album.get("releaseDate") or "")[:4],
            "type": album.get("albumType", ""), "requestable": True,
            # The release-group id, so a caller can fetch cover art for an
            # album nobody owns a copy of.
            "mbid": album.get("foreignAlbumId"),
            # A request this service was actually asked to make, kept in the
            # state volume: it survives a cleared browser and reads the same on
            # every device, which a note in one browser's storage does not.
            #
            # Lidarr's monitored flag is still honoured for anything predating
            # that record, so a request already in flight is never forgotten —
            # but it is no longer the whole answer, because Lidarr monitors
            # albums nobody asked for and the panel then called them requested.
            "requested": str(album["id"]) in asked or bool(album.get("monitored")),
        }))

    # Pair each catalogue album with the copy on the shelf, exact titles first.
    # The prefix rule exists for edition suffixes, and it is greedy: "Ultra
    # Vomit" — MusicBrainz's name for the 1999 demo — is a prefix of "Ultra
    # Vomit et le pouvoir de la puissance", so on a single pass the demo claimed
    # the 2024 album and the button on that tile would have gone looking for the
    # wrong record. Letting exact matches take their copy first, and letting no
    # copy be claimed twice, keeps the pairing honest.
    claimed: dict[str, dict] = {}
    for _, entry in entries:
        key = norm_title(entry["title"])
        if key in owned_ids and key not in claimed:
            claimed[key] = entry
    for _, entry in entries:
        if entry.get("ndId"):
            continue
        matched = owned_match(owned, entry["title"])
        if matched is not None and claimed.get(matched) in (None, entry):
            claimed[matched] = entry
            entry["ndId"] = owned_ids[matched]
    for key, entry in claimed.items():
        entry["ndId"] = owned_ids[key]

    requestable, held = {}, []
    for album, entry in entries:
        if entry.get("ndId"):
            # Owned is not the same as finished. A record held only as MP3 can
            # still be asked for, and the panel cannot ask without an id — so
            # the ones already on the shelf are named too, and whoever draws
            # them decides which are worth offering to improve. Every type
            # belongs here: a demo held as a 160 kbps rip is still worth
            # offering to replace, even though nobody would call it a gap.
            held.append(entry)
        elif is_studio(album):
            # A gap in a collection is a studio album. Singles, live records
            # and demos are catalogued so the ones already owned can carry a
            # badge, but listing them as missing would bury the four records
            # that actually are under forty that never were.
            requestable[norm_title(entry["title"])] = entry
    missing = dict(requestable)

    # Discogs lists records MusicBrainz has never heard of — this band's 2017
    # album among them — so it decides what the discography really is. What it
    # adds cannot be requested, since Lidarr has no id for it, but a record you
    # did not know existed is worth naming even when nothing can fetch it.
    try:
        discogs_id = discogs_artist_id(name, owned)
        extra = discogs_discography(discogs_id) if discogs_id else []
    except FETCH_ERRORS as exc:
        log.warning("discogs lookup failed for %r: %s", name, exc)
        extra = []
    # Discogs is here to cover what MusicBrainz missed, and for a band nobody
    # catalogued properly that is exactly what it does: seven albums against
    # ten, including the 2017 record already on the shelf.
    #
    # For a band everybody catalogued it does something else. Discogs lists
    # every pressing, so AC/DC — whose seventeen albums MusicBrainz has in full
    # — came back with sixty-one more: singles, promos, radio specials, box
    # sets. Thirteen records that could actually be requested were buried under
    # sixty-one that never could be.
    #
    # Adding more than the catalogue holds is the signal. A source filling gaps
    # adds a few; one enumerating pressings adds more than exist.
    unseen = [a for a in extra
              if not is_owned(a["title"]) and norm_title(a["title"]) not in missing]
    pressings = 0
    if enumerating_pressings(len(unseen), len(entries)):
        pressings = len(unseen)
        log.info("discogs added %d entries to a catalogue of %d for %r: "
                 "pressings rather than records, dropped",
                 len(unseen), len(entries), name)
        extra = [a for a in extra if norm_title(a["title"]) in missing]

    for album in extra:
        key = norm_title(album["title"])
        if is_owned(album["title"]):
            continue
        if key in missing:
            # Cover Art Archive only has what somebody uploaded, and for an
            # obscure pressing that is often nothing. Discogs came with a
            # thumbnail already, so keep it as the fallback.
            missing[key].setdefault("cover", album.get("cover") or "")
            continue
        missing[key] = {"id": None, "title": album["title"], "year": album["year"],
                        "type": "Album", "requestable": False, "source": "discogs",
                        "cover": album.get("cover") or ""}

    missing = sorted(missing.values(), key=lambda a: a["year"] or "9999")
    return {"artist": name, "monitored": True, "owned": len(owned),
            "artistMbid": mbid, "lidarrArtistId": match["id"],
            # Named rather than silently dropped: a caller that hides something
            # should be able to say how much, and a count nobody can see is
            # indistinguishable from a bug.
            "discogsPressingsHidden": pressings,
            "missing": missing, "held": held}


def _missing_cache_persist() -> None:
    try:
        with MISSING_CACHE_LOCK:
            # Snapshot AND write under the lock: a concurrent invalidate could otherwise write
            # the empty file first and this stale snapshot on top of it.
            snapshot = {k: [ts, v] for k, (ts, v) in _MISSING_CACHE.items()}
            _save(MISSING_CACHE_PATH, snapshot)
    except OSError as exc:
        log.warning("could not persist the missing-albums cache: %s", exc)


def missing_albums(nd_artist_id: str, refresh: bool = False) -> dict:
    """Cached view of _missing_albums_uncached (TTL MISSING_CACHE_TTL seconds, persisted).

    The cache is loaded from MISSING_CACHE_PATH on first use and written there on every
    refresh, so a container restart does not force a fresh Discogs round for every artist.
    Wall-clock time is used so persisted entries still expire correctly.
    """
    with MISSING_CACHE_LOCK:
        if not _MISSING_CACHE_LOADED[0]:
            _MISSING_CACHE_LOADED[0] = True
            raw = _load(MISSING_CACHE_PATH, {})
            for k, v in raw.items():
                if isinstance(v, list) and len(v) == 2 and isinstance(v[1], dict):
                    try:
                        _MISSING_CACHE[str(k)] = (float(v[0]), v[1])
                    except (TypeError, ValueError):
                        continue
        hit = _MISSING_CACHE.get(nd_artist_id)
    if not refresh and hit is not None and time.time() - hit[0] < MISSING_CACHE_TTL:
        return hit[1]
    data = _missing_albums_uncached(nd_artist_id)
    with MISSING_CACHE_LOCK:
        _MISSING_CACHE[nd_artist_id] = (time.time(), data)
    _missing_cache_persist()
    return data


def invalidate_missing_cache() -> None:
    with MISSING_CACHE_LOCK:
        _MISSING_CACHE.clear()
    _missing_cache_persist()


def importlist_defaults() -> dict:
    """Quality profile, metadata profile and root folder for a newly added artist.

    Taken from the import list rather than from configuration of our own: an
    artist arriving through a request should land exactly where a starred one
    would, and there is no reason to have two places that can disagree.
    """
    list_id = importlist_id()
    for item in lidarr_get("/api/v1/importlist"):
        if item.get("id") != list_id:
            continue
        # Named rather than subscripted. A raw KeyError here is not a fetch
        # error, so it escapes the request handler entirely and drops the
        # connection — the panel sees a dead socket for a list that is merely
        # configured oddly, which is the least informative failure available.
        missing = [k for k in ("qualityProfileId", "metadataProfileId", "rootFolderPath")
                   if item.get(k) is None]
        if missing:
            raise BridgeError(
                f"import list {list_id} has no {', '.join(missing)}; "
                f"set them on the list in Lidarr")
        return {k: item[k] for k in
                ("qualityProfileId", "metadataProfileId", "rootFolderPath")}
    raise BridgeError(f"import list {list_id} disappeared")


def catalogue_album_or_none(mbid: str) -> dict | None:
    """What Lidarr's metadata server holds for a MusicBrainz release-group id.

    Lidarr resolves an album's MusicBrainz id to its artist even for artists it
    has never imported, which is what makes requesting an unknown band possible
    at all. It is also the only honest way to ask beforehand whether a request
    can succeed: MusicBrainz lists bands this metadata server has never carried,
    and for the obscure ones the panel's search is written for, the two
    catalogues disagree often.

    Shared by the import and by /importable so they cannot drift into
    disagreeing about what "Lidarr has this" means.

    An empty answer is returned as None rather than raised, because for one of
    those two callers it is the answer rather than a failure. /importable exists
    to distinguish "Lidarr does not have this" from "Lidarr could not be asked",
    and a BridgeError is a member of FETCH_ERRORS: raised here, the one
    definitive no was caught by the clause meant for transport failures and
    answered as importable/unknown, so the ?mbid= branch could never say no at
    all. Only a genuinely failed call raises out of this now.
    """
    found = lidarr_get("/api/v1/album/lookup?" + urllib.parse.urlencode({"term": f"lidarr:{mbid}"}))
    if not isinstance(found, list) or not found:
        return None
    return found[0] or {}


def catalogue_album(mbid: str) -> dict:
    """catalogue_album_or_none for the callers that cannot proceed without one."""
    found = catalogue_album_or_none(mbid)
    # Read by the panel's requestFailureText, which turns it into "Not in
    # Lidarr" on the button itself — reword it there too, or it degrades to a
    # bare "Failed" with this sentence hidden in a tooltip.
    if found is None:
        raise BridgeError(f"no album in Lidarr's catalogue for {mbid}")
    return found


def import_artist_for(mbid: str) -> int:
    """Add the artist owning this album to Lidarr, and return the album's id.

    Lidarr resolves an album's MusicBrainz id to its artist even for artists it
    has never imported, so a request for an unmonitored artist does not have to
    bounce back to the user asking them to add it first.

    The artist is added with monitor "none": the caller monitors the one album
    that was actually requested. Adding with the usual "all" would queue the
    entire discography off a single click.
    """
    artist = catalogue_album(mbid).get("artist") or {}
    # Also read by the panel's requestFailureText.
    if not artist.get("foreignArtistId"):
        raise BridgeError(f"Lidarr's catalogue has no artist for album {mbid}")

    # The artist may already be there while this particular release is not:
    # Lidarr's metadata profile decides which release types it lists, and a
    # single, a bootleg or a live set is often left out of an artist it fully
    # holds. Adding the artist again answers "This artist has already been
    # added" with a 400, which reached the panel as a bare "Failed".
    held = next((a for a in lidarr_get("/api/v1/artist")
                 if a.get("foreignArtistId") == artist["foreignArtistId"]), None)
    if held is not None:
        log.info("artist %r already in Lidarr; refreshing for album %s",
                 held.get("artistName"), mbid)
        try:
            _post_json(f"{LIDARR_URL}/api/v1/command",
                       {"name": "RefreshArtist", "artistId": held["id"]},
                       {"X-Api-Key": LIDARR_API_KEY})
        except FETCH_ERRORS as exc:
            log.warning("could not refresh %s: %s", held.get("artistName"), exc)
        deadline = time.monotonic() + IMPORT_WAIT_SECONDS
        while time.monotonic() < deadline:
            album_id = album_id_for_mbid(mbid)
            if album_id is not None:
                return album_id
            time.sleep(1)
        # Read by the panel's requestFailureText ("does not list this release").
        raise BridgeError(
            f"Lidarr holds {held.get('artistName')!r} but does not list this "
            f"release — its metadata profile leaves out singles, bootlegs and "
            f"live sets, and nothing here can add one it will not carry")

    payload = dict(artist)
    payload.update(monitored=True, **importlist_defaults())
    payload["addOptions"] = {"monitor": "none", "searchForMissingAlbums": False}
    _post_json(f"{LIDARR_URL}/api/v1/artist", payload, {"X-Api-Key": LIDARR_API_KEY})
    log.info("imported artist %r for album %s", artist.get("artistName"), mbid)

    # The discography is fetched asynchronously, so the album is not there the
    # instant the artist is.
    deadline = time.monotonic() + IMPORT_WAIT_SECONDS
    while time.monotonic() < deadline:
        album_id = album_id_for_mbid(mbid)
        if album_id is not None:
            return album_id
        time.sleep(1)
    # Read by the panel's requestFailureText ("has not listed the album yet"),
    # which shows it as "Still importing…" rather than as a failure. The artist
    # *is* imported by now, but retrying takes the already-held branch above and
    # costs another full IMPORT_WAIT_SECONDS, so nothing here retries on its own.
    raise BridgeError(
        f"added {artist.get('artistName')!r}, but Lidarr has not listed the album yet")


def album_id_for_mbid(mbid: str) -> int | None:
    """The Lidarr album for a MusicBrainz release-group id, if it knows one.

    Lidarr's foreignAlbumId is the release-group id, which is also what the
    Navidrome panel carries, so no title matching is needed here. Lidarr only
    holds albums of artists it has imported, so an unknown id means the artist
    is not monitored rather than that the album does not exist.
    """
    if not _is_mbid(mbid):
        raise BridgeError(f"{mbid!r} is not a MusicBrainz id")
    found = lidarr_get("/api/v1/album?" + urllib.parse.urlencode({"foreignAlbumId": mbid}))
    return int(found[0]["id"]) if found else None


def ensure_monitored(kind: str, item_id: int, tries: int = 6) -> bool:
    """Set monitored on an artist or album, and confirm it actually stuck.

    Lidarr answers 202 to a write it has merely accepted. Right after an artist
    is imported it is also refreshing that artist, and a refresh landing after
    the write clears the flag again — so the write has to be read back rather
    than trusted. Backing off between attempts lets the refresh finish.
    """
    path = f"/api/v1/{kind}/{item_id}"
    for attempt in range(tries):
        item = lidarr_get(path)
        if item.get("monitored"):
            return True
        item["monitored"] = True
        _put_json(f"{LIDARR_URL}{path}", item, {"X-Api-Key": LIDARR_API_KEY})
        time.sleep(1 + attempt)
    return bool(lidarr_get(path).get("monitored"))


def request_album(album_id: int) -> dict:
    """Ask Lidarr to monitor an album and go look for it now."""
    album = lidarr_get(f"/api/v1/album/{album_id}")

    # The tile that sent this request may have been drawn from a cached /missing. If Lidarr
    # already holds the files there is nothing to monitor or search: a stale click must not
    # start a duplicate grab.
    stats = album.get("statistics") or {}
    if album.get("hasFile") or (stats.get("percentOfTracks") or 0) >= 100:
        return {"requested": album.get("title"), "albumId": album_id, "alreadyOwned": True}

    # An album will not stay monitored while its artist is not: Lidarr accepts
    # the write and drops the flag. An artist imported on demand arrives
    # unmonitored — that is what keeps its whole discography out of the queue —
    # so the artist has to be lifted before the one requested album can be.
    # Both "could not keep ... monitored" strings are read by the panel's
    # requestFailureText, which shows them as "Lidarr is busy".
    artist_id = album.get("artistId") or (album.get("artist") or {}).get("id")
    if artist_id and not ensure_monitored("artist", artist_id):
        raise BridgeError(f"could not keep artist {artist_id} monitored")

    # Searching an unmonitored album finds releases and grabs none of them, so
    # a request that could not monitor it has failed, however healthy it looks.
    if not ensure_monitored("album", album_id):
        raise BridgeError(f"could not keep album {album_id} monitored")
    try:
        _post_json(f"{LIDARR_URL}/api/v1/command",
                   {"name": "AlbumSearch", "albumIds": [album_id]},
                   {"X-Api-Key": LIDARR_API_KEY})
    except FETCH_ERRORS:
        # The search never went out: undo the monitoring so the album does not read as
        # "requested" (via the monitored flag) without anything having been searched.
        unmonitor_album(album_id)
        raise
    remember_request(album_id, album.get("foreignAlbumId"), album.get("title"),
                     artist_id=artist_id)
    invalidate_missing_cache()
    return {"requested": album.get("title"), "albumId": album_id}


def remember_request(album_id: int, mbid: str | None, title: str | None,
                     artist_id: int | None = None, nd_artist_id: str | None = None,
                     source: str | None = None) -> None:
    """Write down that a person asked for this one.

    Only what came through here counts. Everything else Lidarr monitors, it
    monitors on its own account, and a tool that cannot tell those apart can
    neither trust the flag nor clear it.

    A failure to record is logged and swallowed: the album is already monitored
    and already being searched for, and losing the note is a smaller harm than
    reporting a request that did happen as if it had failed.
    """
    try:
        with REQUESTED_LOCK:
            seen = _load(REQUESTED_PATH, {})
            entry = {"mbid": mbid, "title": title, "at": int(time.time())}
            if artist_id is not None:
                entry["lidarrArtistId"] = int(artist_id)
            if nd_artist_id:
                entry["ndArtistId"] = nd_artist_id
            if source:
                entry["source"] = source
            seen[str(album_id)] = entry
            _save(REQUESTED_PATH, seen)
    except OSError as exc:
        log.warning("could not record the request for album %s: %s", album_id, exc)


def unmonitor_album(album_id: int) -> None:
    """Best-effort undo: put an album back to unmonitored after a grab could not be finished.

    Nothing here raises: the caller is already on a failure path, and the point is to leave the
    album requestable again (Lidarr's monitored flag makes /missing call it "requested", so a
    monitored-but-unsearched album would otherwise be skipped by every later grab).
    """
    try:
        album = lidarr_get(f"/api/v1/album/{album_id}")
        if album.get("monitored"):
            album["monitored"] = False
            _put_json(f"{LIDARR_URL}/api/v1/album/{album_id}", album, {"X-Api-Key": LIDARR_API_KEY})
    except FETCH_ERRORS as exc:
        log.warning("could not unmonitor album %s after a failed grab: %s", album_id, exc)


def request_discography(nd_artist_id: str, include_requested: bool = False) -> dict:
    """Ask Lidarr for every studio album this artist has that the library lacks.

    The same calls request_album makes for one album (artist monitored, album
    monitored, remembered, searched) done in bulk: one artist check, one
    AlbumSearch command carrying every id. Albums already requested (or held
    by the library) are skipped and named so the caller can say so; albums
    only Discogs knows cannot be requested because Lidarr has no id for them.
    """
    # Refresh on purpose: a grab must act on the library as it is now, not on a cached
    # /missing answer (stale data could re-request an album that was imported meanwhile).
    data = missing_albums(nd_artist_id, refresh=True)
    lidarr_artist_id = data.get("lidarrArtistId")
    if not lidarr_artist_id:
        raise BridgeError("Lidarr does not hold this artist yet")
    if not ensure_monitored("artist", lidarr_artist_id):
        raise BridgeError(f"could not keep artist {lidarr_artist_id} monitored")

    requested, skipped, failed, album_ids, to_remember = [], [], [], [], []
    for entry in data.get("missing", []):
        title = entry.get("title") or ""
        album_id = entry.get("id")
        if album_id is None or entry.get("requestable") is False:
            skipped.append(title)
            continue
        if entry.get("requested") and not include_requested:
            skipped.append(title)
            continue
        try:
            if not ensure_monitored("album", int(album_id)):
                failed.append({"title": title, "error": "could not keep it monitored"})
                continue
            album_ids.append(int(album_id))
            to_remember.append((int(album_id), entry.get("mbid"), title))
            requested.append(title)
        except FETCH_ERRORS as exc:
            # ensure_monitored may have raised after its PUT had already stuck: undo it so the
            # album stays requestable instead of reading as "requested" via the monitored flag.
            # Unless a concurrent /request has recorded it meanwhile: that request is the user's
            # and must keep its monitoring.
            if str(album_id) not in _load(REQUESTED_PATH, {}):
                unmonitor_album(int(album_id))
            failed.append({"title": title, "error": f"{type(exc).__name__}: {exc}"})

    if album_ids:
        try:
            _post_json(f"{LIDARR_URL}/api/v1/command",
                       {"name": "AlbumSearch", "albumIds": album_ids},
                       {"X-Api-Key": LIDARR_API_KEY})
        except FETCH_ERRORS:
            # The command never went out: roll back the monitoring this grab just did, or the
            # albums would read "requested" (monitored) while nothing was ever searched and a
            # later grab would skip them. Albums a concurrent /request recorded meanwhile are
            # left alone (its search must find them still monitored).
            asked_now = _load(REQUESTED_PATH, {})
            for album_id, _mbid, _title in to_remember:
                if str(album_id) not in asked_now:
                    unmonitor_album(album_id)
            raise
        # Only once the search is actually queued: remembering first meant a failed command
        # left every album recorded as requested (and therefore skipped by every later grab)
        # without any search ever having run. request_album has the same order.
        for album_id, mbid, title in to_remember:
            remember_request(album_id, mbid, title, artist_id=lidarr_artist_id,
                             nd_artist_id=nd_artist_id, source="discography")
        invalidate_missing_cache()
    return {"artist": data.get("artist"), "requested": requested,
            "skipped": skipped, "failed": failed, "count": len(requested)}


def resolve(name: str, nd_artist_id: str | None = None) -> tuple[str | None, str, list[dict]]:
    """Map an artist name to a MusicBrainz id.

    Returns (mbid, reason, candidates). The library decides, not the name: a
    candidate is right when its catalogue contains albums already owned. When
    several artists share a name, that picks the one; when only one artist
    carries the name, it still has to pass, because being the only match is not
    the same as being the right band. Only a name that nothing distinguishes,
    or that everything contradicts, is left for a human.

    The check is a veto, never a requirement. A catalogue that cannot be read,
    or that lists nothing, proves nothing and lets the match stand.

    A failed lookup must never abort the caller's whole sync, so every network
    and decoding error is turned into an unresolved result.
    """
    try:
        results = lidarr_lookup(name)
    except FETCH_ERRORS as exc:
        return None, f"lookup failed: {type(exc).__name__}: {exc}", []

    exact = [
        a for a in results
        if isinstance(a, dict)
        and a.get("artistName", "").strip().lower() == name.lower()
        and _is_mbid(a.get("foreignArtistId"))
    ]
    if not exact:
        return None, "not found in MusicBrainz", []

    if not nd_artist_id:
        if len(exact) == 1:
            return exact[0]["foreignArtistId"], "ok", []
        return None, f"ambiguous: {len(exact)} artists share this name", [
            {"mbid": a["foreignArtistId"], "disambiguation": a.get("disambiguation") or ""}
            for a in exact
        ]

    try:
        owned = owned_titles(nd_artist_id)
    except FETCH_ERRORS as exc:
        if len(exact) == 1:
            # Nothing to check it against, and nothing else it could be.
            return exact[0]["foreignArtistId"], "ok", []
        return None, f"ambiguous, and the library could not be read: {exc}", []

    if len(exact) == 1:
        only = exact[0]
        mbid = only["foreignArtistId"]
        overlap, catalogue = catalogue_overlap(mbid, owned)
        if overlap or not catalogue:
            return mbid, "ok", []
        return None, (
            f"the only MusicBrainz artist by this name lists {catalogue} albums "
            f"and shares none of the {len(owned)} the library holds"
        ), [{"mbid": mbid,
             "disambiguation": only.get("disambiguation") or "",
             "albums_in_common": []}]

    winner, report = disambiguate(exact, owned)
    if winner is None:
        return None, (f"ambiguous: {len(exact)} artists share this name, and none "
                      f"of their catalogues is a better match for what is owned"), report
    log.info("%r disambiguated by discography -> %s (%s)",
             name, winner["foreignArtistId"], winner.get("disambiguation") or "no note")
    return winner["foreignArtistId"], "ok", []


def _load(path: str, default):
    try:
        with open(path) as fh:
            loaded = json.load(fh)
    except (OSError, ValueError):
        return default
    return loaded if isinstance(loaded, type(default)) else default


def _save(path: str, data) -> None:
    """Atomically replace `path`, safely even with concurrent writers."""
    directory = os.path.dirname(path) or "."
    os.makedirs(directory, exist_ok=True)
    # A per-writer temp name: a shared "<path>.tmp" lets a second writer
    # truncate the file the first one is still streaming into.
    fd, tmp = tempfile.mkstemp(dir=directory, prefix=f"{os.path.basename(path)}.", suffix=".tmp")
    try:
        with os.fdopen(fd, "w") as fh:
            json.dump(data, fh, indent=2, sort_keys=True)
            fh.flush()
            os.fsync(fh.fileno())
        os.replace(tmp, path)
    except BaseException:
        try:
            os.unlink(tmp)
        except OSError:
            pass
        raise


class State:
    """Shared, lock-guarded view of the last successful sync."""

    def __init__(self):
        self.lock = threading.Lock()
        self.mbids: list[str] = []
        self.unresolved: dict[str, dict] = {}
        self.last_sync: str | None = None
        self.last_error: str | None = None
        self.last_push: str | None = None
        self.last_reap: str | None = None

    def snapshot(self) -> dict:
        with self.lock:
            return {
                "artists": len(self.mbids),
                "unresolved": self.unresolved,
                "last_sync": self.last_sync,
                "last_error": self.last_error,
                "last_push": self.last_push,
                "last_reap": self.last_reap,
                # A failed push is not unhealthy: Lidarr still refreshes on its own.
                "healthy": self.last_sync is not None and self.last_error is None,
            }


STATE = State()


def _read_overrides() -> tuple[dict[str, str], dict[str, object]]:
    """Hand-pinned name -> mbid, split into usable and malformed entries."""
    raw = _load(OVERRIDES_PATH, {})
    good: dict[str, str] = {}
    bad: dict[str, object] = {}
    for name, mbid in raw.items():
        key = str(name).strip()
        if not key:
            continue
        if _is_mbid(mbid):
            good[key] = mbid.strip().lower()
        else:
            bad[key] = mbid
    return good, bad


def sync() -> None:
    with SYNC_LOCK:
        _sync_locked()


def _sync_locked() -> None:
    """Refresh the resolved-id cache from Navidrome's starred artists."""
    cache = _load(CACHE_PATH, {})          # name -> mbid, resolved once and kept
    overrides, bad_overrides = _read_overrides()
    unresolved: dict[str, dict] = {}

    starred = starred_artists()
    names = sorted(starred)
    log.info("navidrome: %d starred artists", len(names))

    now = time.monotonic()
    for name in names:
        # Overrides are merged at publish time, never written into the cache:
        # persisting them would keep a pin alive after it is deleted by hand.
        if name in overrides:
            continue
        if name in bad_overrides:
            unresolved[name] = {
                "reason": f"overrides.json: {bad_overrides[name]!r} is not a MusicBrainz id",
                "candidates": [],
            }
            continue
        tagged = starred[name].get("mbid")
        if tagged:
            cache[name] = tagged  # Navidrome is tagged: a free, exact answer
            continue
        if name in cache:
            continue

        pending = _BACKOFF.get(name)
        if pending and now < pending["retry_at"]:
            unresolved[name] = {
                "reason": pending["reason"],
                "candidates": pending["candidates"],
                "retry_in_seconds": int(pending["retry_at"] - now),
            }
            continue

        mbid, reason, candidates = resolve(name, starred[name].get("id"))
        if mbid:
            cache[name] = mbid
            _BACKOFF.pop(name, None)
            log.info("resolved %r -> %s", name, mbid)
        else:
            attempts = (pending["attempts"] + 1) if pending else 1
            delay = min(REFRESH_SECONDS * (2 ** (attempts - 1)), MAX_BACKOFF_SECONDS)
            _BACKOFF[name] = {
                "attempts": attempts,
                "retry_at": time.monotonic() + delay,
                "reason": reason,
                "candidates": candidates,
            }
            unresolved[name] = {
                "reason": reason,
                "candidates": candidates,
                "retry_in_seconds": int(delay),
            }
            log.warning("unresolved %r: %s (retrying in %ds)", name, reason, delay)
        if LOOKUP_DELAY_SECONDS > 0:
            time.sleep(LOOKUP_DELAY_SECONDS)

    # Drop artists that are no longer starred so unstarring actually removes them.
    cache = {k: v for k, v in cache.items() if k in starred}
    for name in list(_BACKOFF):
        if name not in starred:
            _BACKOFF.pop(name, None)

    try:
        _save(CACHE_PATH, cache)
    except OSError as exc:
        # A cache we could not persist only costs re-resolution after a restart;
        # it must not throw away the artists this pass just resolved.
        log.error("could not persist %s: %s", CACHE_PATH, exc)

    published = dict(cache)
    published.update({n: overrides[n] for n in names if n in overrides})
    mbids = sorted(set(published.values()))
    changed = mbids != _load(PUBLISHED_PATH, [])

    # Publish before telling Lidarr, so the refresh it runs reads the new list.
    with STATE.lock:
        STATE.mbids = mbids
        STATE.unresolved = unresolved
        STATE.last_sync = time.strftime("%Y-%m-%dT%H:%M:%S%z")
        STATE.last_error = None

    if not changed:
        return
    try:
        _save(PUBLISHED_PATH, mbids)
    except OSError as exc:
        # Only costs one redundant refresh after a restart.
        log.error("could not persist %s: %s", PUBLISHED_PATH, exc)
    try:
        outcome = notify_lidarr()
        log.info("list changed (%d artists): %s", len(mbids), outcome)
    except FETCH_ERRORS as exc:
        # Lidarr still picks the change up on its own 6h refresh.
        outcome = f"{type(exc).__name__}: {exc}"
        log.warning("could not refresh lidarr: %s", outcome)
    with STATE.lock:
        STATE.last_push = f"{time.strftime('%Y-%m-%dT%H:%M:%S%z')} {outcome}"


def reap_stalled() -> dict:
    """Give up on downloads that have stopped moving, and let Lidarr try again.

    Age alone is a bad test — a large release legitimately takes hours — so what
    is measured is progress. A download whose remaining bytes have not changed
    for STALLED_HOURS is not slow, it is stuck: nobody in the swarm has the
    data, and no amount of waiting produces it.

    Removed with the release blocklisted, so Lidarr does not immediately grab
    the same dead copy again, and with a fresh search asked for, so the album
    stays wanted rather than quietly disappearing.

    Anything already fully downloaded is left alone. A finished download that
    will not import is a different failure with a different cause, and guessing
    at it here would delete files somebody may still want.
    """
    if STALLED_HOURS <= 0:
        return {"reaped": [], "watching": 0, "disabled": True}

    queue = lidarr_get("/api/v1/queue?pageSize=500&includeAlbum=true")
    seen = _load(STALLED_PATH, {})
    now = time.time()
    fresh: dict[str, dict] = {}
    reaped: list[dict] = []

    for item in queue.get("records", []):
        key = str(item.get("downloadId") or item.get("id"))
        size = item.get("size") or 0
        left = item.get("sizeleft") or 0
        if size > 0 and left <= 0:
            # Finished. Whatever is wrong with it, it is not a stall.
            continue
        # Both figures, because a torrent still waiting on its metadata reports
        # zero for each — and testing the remaining bytes alone read that as a
        # completed download and skipped it forever. Those are precisely the
        # ones worth dropping: five sat at zero for up to twenty-five hours,
        # never having learned what they were supposed to be fetching.
        before = seen.get(key)
        if before and before.get("size") == size and before.get("left") == left:
            since = before.get("since", now)
        else:
            since = now
        fresh[key] = {"size": size, "left": left, "since": since}

        if now - since < STALLED_HOURS * 3600:
            continue
        title = (item.get("album") or {}).get("title") or item.get("title") or "?"
        try:
            _delete(f"{LIDARR_URL}/api/v1/queue/{item['id']}"
                    "?removeFromClient=true&blocklist=true&skipRedownload=false",
                    {"X-Api-Key": LIDARR_API_KEY})
        except FETCH_ERRORS as exc:
            log.warning("could not drop stalled download %s: %s", title, exc)
            continue
        fresh.pop(key, None)
        hours = (now - since) / 3600
        reaped.append({"album": title, "stalled_hours": round(hours, 1)})
        log.info("dropped %r after %.1f h without a byte", title, hours)

    # Anything no longer in the queue is no longer this function's business.
    _save(STALLED_PATH, fresh)
    return {"reaped": reaped, "watching": len(fresh), "disabled": False}


def _discover_load() -> None:
    """Lazy-load the persisted discover cache (caller holds _DISCOVER_LOCK)."""
    if _DISCOVER_LOADED[0]:
        return
    _DISCOVER_LOADED[0] = True
    raw = _load(DISCOVER_CACHE_PATH, {})
    if isinstance(raw, dict):
        for key, entry in raw.items():
            if isinstance(entry, dict) and isinstance(entry.get("rows"), list):
                try:
                    _DISCOVER_CACHE[str(key)] = {"at": float(entry.get("at") or 0),
                                                 "rows": entry["rows"]}
                except (TypeError, ValueError):
                    continue


def _discover_save() -> None:
    try:
        with _DISCOVER_LOCK:
            snapshot = {k: {"at": v["at"], "rows": v["rows"]} for k, v in _DISCOVER_CACHE.items()}
            _save(DISCOVER_CACHE_PATH, snapshot)
    except OSError as exc:
        log.warning("could not persist the discover cache: %s", exc)


def _discover_key(mbid: str) -> str:
    return f"{DISCOVER_ALGORITHM}|{mbid}"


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


def _discover_get(mbid: str) -> dict:
    """Cache with stale-while-revalidate and single-flight.

    fresh   -> cached rows
    stale   -> stale rows now, refresh in a background thread (one per key)
    missing -> fetch in a background thread, wait up to DISCOVER_WAIT s; a concurrent caller
               waits on the same event; not ready in time -> pending with empty rows (the fetch
               keeps running, the next request finds it cached). Provider errors are not cached:
               they leave a short DISCOVER_ERROR_COOLDOWN marker instead.
    """
    key = _discover_key(mbid)
    now = time.time()
    with _DISCOVER_LOCK:
        _discover_load()
        entry = _DISCOVER_CACHE.get(key)
    if entry is not None and now - entry["at"] < DISCOVER_TTL:
        return {"rows": entry["rows"], "stale": False, "pending": False,
                "generatedAt": int(entry["at"])}
    err = _DISCOVER_LAST_ERROR.get(key)
    if err is not None and now - err[0] < DISCOVER_ERROR_COOLDOWN:
        return {"rows": entry["rows"] if entry else [], "stale": entry is not None,
                "pending": False, "error": err[1],
                "generatedAt": int(entry["at"]) if entry else None}

    def _refresh() -> None:
        try:
            rows = _listenbrainz_similar(mbid)
        except Exception as exc:  # noqa: BLE001 - a provider failure is a cache miss, not a crash
            with _DISCOVER_LOCK:
                _DISCOVER_LAST_ERROR[key] = (time.time(), f"{type(exc).__name__}: {exc}")
                event_done = _DISCOVER_INFLIGHT.pop(key, None)
            log.warning("discover: ListenBrainz lookup failed for %s: %s", mbid, exc)
            if event_done is not None:
                event_done.set()
            return
        with _DISCOVER_LOCK:
            _discover_load()
            _DISCOVER_CACHE[key] = {"at": time.time(), "rows": rows}
            _DISCOVER_LAST_ERROR.pop(key, None)
            event_done = _DISCOVER_INFLIGHT.pop(key, None)
        _discover_save()
        if event_done is not None:
            event_done.set()

    with _DISCOVER_LOCK:
        event = _DISCOVER_INFLIGHT.get(key)
        starter = event is None
        if starter:
            event = threading.Event()
            _DISCOVER_INFLIGHT[key] = event
    if starter:
        threading.Thread(target=_refresh, name=f"discover-{mbid[:8]}", daemon=True).start()
    if entry is not None:
        return {"rows": entry["rows"], "stale": True, "pending": False,
                "generatedAt": int(entry["at"])}
    event.wait(DISCOVER_WAIT)
    with _DISCOVER_LOCK:
        _discover_load()
        entry = _DISCOVER_CACHE.get(key)
    if entry is not None:
        return {"rows": entry["rows"], "stale": False, "pending": False,
                "generatedAt": int(entry["at"])}
    err = _DISCOVER_LAST_ERROR.get(key)
    if err is not None:
        return {"rows": [], "stale": False, "pending": False, "error": err[1]}
    return {"rows": [], "stale": False, "pending": True}


def _owned_artist_index() -> dict:
    """Owned Navidrome artists indexed by MBID and by lowercase name (OWNED_CACHE_TTL)."""
    now = time.time()
    with _OWNED_LOCK:
        cached = _OWNED_CACHE.get("idx")
    if cached is not None and now - cached["at"] < OWNED_CACHE_TTL:
        return cached
    body = subsonic("getArtists")
    by_mbid: dict[str, dict] = {}
    by_name: dict[str, dict] = {}
    for index in (body.get("artists") or {}).get("index") or []:
        for a in index.get("artist") or []:
            entry = {"id": a.get("id"), "name": a.get("name"),
                     "albumCount": int(a.get("albumCount") or 0)}
            mbid = (a.get("musicBrainzId") or "").strip().lower()
            if _is_mbid(mbid):
                by_mbid[mbid] = entry
            nm = (entry["name"] or "").strip().lower()
            if nm and (nm not in by_name or entry["albumCount"] > by_name[nm]["albumCount"]):
                by_name[nm] = entry
    idx = {"at": now, "byMbid": by_mbid, "byName": by_name}
    with _OWNED_LOCK:
        _OWNED_CACHE["idx"] = idx
    return idx


def discover_for_artist(nd_artist_id: str | None = None, refresh: bool = False) -> dict:
    """GET /discover?artist=<nd id> — similar artists (ListenBrainz) mapped onto the library.

    Without an artist id a random owned artist that has a MusicBrainz id is the seed.
    """
    if not DISCOVER_ENABLED:
        raise BridgeError("discover is disabled (DISCOVER_ENABLED=0)")
    if nd_artist_id:
        artist = subsonic("getArtist", id=nd_artist_id).get("artist") or {}
    else:
        import random
        owned_seed = [(m, a) for m, a in _owned_artist_index()["byMbid"].items()
                      if a.get("albumCount")]
        if not owned_seed:
            raise BridgeError("no owned artists with MusicBrainz ids to seed Discover")
        pick_mbid, pick = random.choice(owned_seed)
        artist = {"id": pick["id"], "name": pick["name"], "musicBrainzId": pick_mbid}
    mbid = (artist.get("musicBrainzId") or "").strip().lower()
    if not mbid and artist.get("id"):
        lookup = next((m for m, a in _owned_artist_index()["byMbid"].items()
                       if a.get("id") == artist.get("id")), "")
        mbid = (lookup or "").lower()
    out: dict = {"artist": {"id": artist.get("id"), "name": artist.get("name"),
                            "mbid": mbid if _is_mbid(mbid) else None},
                 "source": "listenbrainz", "algorithm": DISCOVER_ALGORITHM, "similar": []}
    if not _is_mbid(mbid):
        out["error"] = "this artist has no MusicBrainz id in Navidrome"
        return out
    if refresh:
        with _DISCOVER_LOCK:
            _discover_load()
            _DISCOVER_CACHE.pop(_discover_key(mbid), None)
            # a forced refresh also clears the provider-error cooldown, or refresh=1 would just
            # re-answer the recorded error for up to DISCOVER_ERROR_COOLDOWN seconds
            _DISCOVER_LAST_ERROR.pop(_discover_key(mbid), None)
    result = _discover_get(mbid)
    owned = _owned_artist_index()
    rows = []
    for row in result["rows"]:
        by_mbid = owned["byMbid"].get(row["mbid"])
        match = by_mbid or owned["byName"].get((row["name"] or "").strip().lower())
        matched_by = "mbid" if by_mbid else ("name" if match else None)
        rows.append({**row, "owned": bool(match), "artistId": match["id"] if match else None,
                     "albumCount": match["albumCount"] if match else 0, "matchedBy": matched_by})
    out["similar"] = rows
    out["stale"] = bool(result.get("stale"))
    out["pending"] = bool(result.get("pending"))
    out["generatedAt"] = result.get("generatedAt")
    if result.get("error"):
        out["error"] = result["error"]
    return out


def _navidrome_owned_albums(artist_name: str, artist_mbid: str) -> tuple[dict[str, str], dict[str, str]]:
    """What Navidrome already holds for this artist, as Navidrome album ids:
    normalised album title -> album id, and release-group id -> album id."""
    idx = _owned_artist_index()
    entry = idx["byMbid"].get(artist_mbid) or idx["byName"].get((artist_name or "").strip().lower())
    if not entry:
        return {}, {}
    try:
        body = subsonic("getArtist", id=entry["id"])
    except FETCH_ERRORS as exc:
        log.warning("discover: could not list Navidrome albums for %r: %s", artist_name, exc)
        return {}, {}
    titles: dict[str, str] = {}
    mbids: dict[str, str] = {}
    for album in (body.get("artist") or {}).get("album") or []:
        album_id = str(album.get("id") or "")
        if not album_id:
            continue
        title = norm_title(album.get("name") or "")
        if title:
            titles.setdefault(title, album_id)
        album_mbid = (album.get("musicBrainzId") or "").strip().lower()
        if album_mbid:
            mbids.setdefault(album_mbid, album_id)
    return titles, mbids


def request_artist_by_mbid(mbid: str) -> dict:
    """Grab a Discover artist Lidarr does not hold yet: add it, then monitor + search its studio
    albums. Mirrors request_discography but sources albums from Lidarr (no Navidrome /missing)."""
    if not _is_mbid(mbid):
        raise BridgeError(f"{mbid!r} is not a MusicBrainz id")
    held = next((a for a in lidarr_get("/api/v1/artist")
                 if a.get("foreignArtistId") == mbid), None)
    if held is None:
        found = lidarr_get("/api/v1/artist/lookup?" + urllib.parse.urlencode({"term": f"lidarr:{mbid}"}))
        if not isinstance(found, list) or not found:
            raise BridgeError("Lidarr's metadata server does not know this artist")
        artist = found[0] or {}
        payload = dict(artist)
        payload.update(monitored=True, **importlist_defaults())
        payload["addOptions"] = {"monitor": "none", "searchForMissingAlbums": False}
        _post_json(f"{LIDARR_URL}/api/v1/artist", payload, {"X-Api-Key": LIDARR_API_KEY})
        log.info("discover: imported artist %r (%s)", artist.get("artistName"), mbid)
        deadline = time.monotonic() + IMPORT_WAIT_SECONDS
        while time.monotonic() < deadline:
            held = next((a for a in lidarr_get("/api/v1/artist")
                         if a.get("foreignArtistId") == mbid), None)
            if held is not None:
                break
            time.sleep(1)
        if held is None:
            raise BridgeError("Lidarr accepted the artist but has not listed it yet")
    artist_id = int(held["id"])
    # A freshly added artist has no album list until Lidarr has parsed its metadata server
    # release (the same asynchronous fetch import_artist_for waits out).
    albums = lidarr_get(f"/api/v1/album?artistId={artist_id}") or []
    deadline = time.monotonic() + DISCOVER_ALBUM_WAIT
    while not albums and time.monotonic() < deadline:
        time.sleep(1)
        albums = lidarr_get(f"/api/v1/album?artistId={artist_id}") or []
    # Navidrome is the ownership authority (same principle as _missing_albums_uncached): an artist
    # the library holds untagged or under a variant name is a Discover row the MBID index missed,
    # and sourcing albums from Lidarr alone would re-download what the library already has.
    owned_titles, owned_mbids = _navidrome_owned_albums(held.get("artistName") or "", mbid)
    requested, skipped, failed, album_ids, to_remember = [], [], [], [], []
    for album in albums:
        if not is_studio(album):
            continue
        stats = album.get("statistics") or {}
        if album.get("hasFile") or (stats.get("percentOfTracks") or 0) >= 100:
            continue
        title = album.get("title") or ""
        aid = album.get("id")
        if aid is None:
            continue
        album_mbid = (album.get("foreignAlbumId") or "").strip().lower()
        if album_mbid in owned_mbids or (owned_titles and norm_title(title) in owned_titles):
            skipped.append(title)
            continue
        try:
            if not ensure_monitored("album", int(aid)):
                failed.append({"title": title, "error": "could not keep it monitored"})
                continue
        except FETCH_ERRORS as exc:
            failed.append({"title": title, "error": f"{type(exc).__name__}: {exc}"})
            continue
        album_ids.append(int(aid))
        to_remember.append((int(aid), album.get("foreignAlbumId"), title))
        requested.append(title)
    if album_ids:
        # Monitor the artist only now: an artist with nothing to grab (singles-only, all owned)
        # must not be left monitored in Lidarr as a silent future-release subscription.
        if not ensure_monitored("artist", artist_id):
            raise BridgeError(f"could not keep artist {artist_id} monitored")
        try:
            _post_json(f"{LIDARR_URL}/api/v1/command",
                       {"name": "AlbumSearch", "albumIds": album_ids},
                       {"X-Api-Key": LIDARR_API_KEY})
        except FETCH_ERRORS:
            asked_now = _load(REQUESTED_PATH, {})
            for aid, _mbid, _title in to_remember:
                if str(aid) not in asked_now:
                    unmonitor_album(aid)
            raise
        for aid, album_mbid, title in to_remember:
            remember_request(aid, album_mbid, title, artist_id=artist_id, source="discover")
        with _OWNED_LOCK:
            _OWNED_CACHE.pop("idx", None)
        invalidate_missing_cache()
    return {"artist": held.get("artistName"), "lidarrArtistId": artist_id,
            "requested": requested, "skipped": skipped, "failed": failed,
            "count": len(requested)}


def _artist_cache_load() -> None:
    """Lazy-load the persisted artist cache (caller holds _ARTIST_LOCK)."""
    if _ARTIST_LOADED[0]:
        return
    _ARTIST_LOADED[0] = True
    raw = _load(ARTIST_CACHE_PATH, {})
    if isinstance(raw, dict):
        arts = raw.get("artists")
        imgs = raw.get("images")
        if isinstance(arts, dict):
            for key, entry in arts.items():
                if isinstance(entry, dict) and isinstance(entry.get("data"), dict):
                    # A failed/empty discography from an older build must never be served
                    # as a fresh answer; make the next /artist call retry upstream.
                    if entry.get("partial") and not ((entry["data"].get("discography") or [])
                                                     or (entry["data"].get("singles") or [])):
                        continue
                    if entry.get("partial"):
                        entry = {**entry, "fallback": True}
                    _ARTIST_CACHE[str(key)] = entry
        if isinstance(imgs, dict):
            for key, entry in imgs.items():
                if isinstance(entry, dict):
                    _ARTIST_IMAGES[str(key)] = entry


def _artist_cache_save() -> None:
    try:
        with _ARTIST_LOCK:
            snapshot = {"artists": dict(_ARTIST_CACHE), "images": dict(_ARTIST_IMAGES)}
            _save(ARTIST_CACHE_PATH, snapshot)
    except OSError as exc:
        log.warning("could not persist the artist cache: %s", exc)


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


def _deezer_artist_image(name: str) -> str | None:
    """Deezer is keyless and returns an artist picture; exact-name match preferred."""
    if not name:
        return None
    try:
        q = urllib.parse.urlencode({"q": name, "limit": 3})
        req = urllib.request.Request(f"https://api.deezer.com/search/artist?{q}",
                                     headers={"User-Agent": DISCOVER_UA})
        with urllib.request.urlopen(req, timeout=15) as resp:
            payload = json.loads(resp.read().decode() or "{}")
    except Exception as exc:  # noqa: BLE001 - a missing picture is not an error
        log.warning("deezer artist image lookup failed for %r: %s", name, exc)
        return None
    best = None
    for cand in (payload.get("data") or []):
        if not isinstance(cand, dict):
            continue
        if (cand.get("name") or "").strip().lower() == name.strip().lower():
            best = cand
            break
        if best is None:
            best = cand
    if not best:
        return None
    url = best.get("picture_xl") or best.get("picture_big") or best.get("picture_medium")
    return url if isinstance(url, str) and url.startswith("http") else None


# --- artist bio from the LOCAL Wikipedia (the Kiwix sidecar) + Wikidata sitelink -----------
KIWIX_URL = os.environ.get("KIWIX_URL", "").rstrip("/")
KIWIX_ENABLED = os.environ.get("KIWIX_ENABLED", "1").strip().lower() not in ("0", "false", "no")
KIWIX_TTL = float(os.environ.get("KIWIX_TTL", "86400"))
_KIWIX_BOOKS_LOCK = threading.Lock()
_KIWIX_BOOKS: dict[str, str] = {}
_KIWIX_BOOKS_AT = [0.0]
_KIWIX_SUMMARY_LOCK = threading.Lock()
_KIWIX_SUMMARY: dict[str, tuple[float, str | None]] = {}
KIWIX_FAIL_TTL = float(os.environ.get("KIWIX_FAIL_TTL", "300"))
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


def _deezer_artist_albums(name: str, mbid: str | None) -> list[dict]:
    """Album/single/EP rows from Deezer when MusicBrainz is not answering.

    Exact-name artist identity only (never a fuzzy first hit), same row shape as the
    MusicBrainz discography so the app's Request/owned code keeps working. Deezer albums
    carry no release-group mbid, so ownership falls back to title matching. " - Single" /
    " - EP" suffixes and ASOT-style podcast titles are stripped before dedupe.
    """
    deezer_id, _matched = _deezer_artist_identity(name, mbid)
    if not deezer_id:
        return []
    payload = _deezer_get(f"/artist/{deezer_id}/albums?limit=100")
    out: list[dict] = []
    seen: set[str] = set()
    for alb in payload.get("data") or []:
        if not isinstance(alb, dict):
            continue
        title = str(alb.get("title") or "").strip()
        suffix = _DEEZER_SUFFIX.search(title)
        if suffix:
            title = title[:suffix.start()].strip()
        if not title or _ASOT_TITLE.search(title):
            continue
        key = norm_title(title)
        if key in seen:
            continue
        seen.add(key)
        date = str(alb.get("release_date") or "")
        out.append({"mbid": "", "title": title,
                    "year": date[:4] if date[:4].isdigit() else "",
                    "cover": str(alb.get("cover_medium") or alb.get("cover") or ""),
                    "type": _row_type(alb), "source": "deezer"})
    out.sort(key=lambda a: a.get("year") or "0000", reverse=True)
    return out


# --- /artist discography v2: singles/EPs, per-row type+source, ASOT filter -------------------
_ASOT_TITLE = re.compile(
    r"(?i)(\bASOT\s*\d+\b|A State of Trance Episode|A State of Trance Top \d+|Future Favorites Top \d+)")
_DEEZER_SUFFIX = re.compile(r"(?i)\s+-\s+(Single|EP)\s*$")


def _row_type(rg: dict, default: str = "album") -> str:
    """Lower-case primary type from a MusicBrainz release-group / Deezer record_type."""
    raw = str(rg.get("primary-type") or rg.get("record_type") or default).strip().lower()
    return raw if raw in ("album", "single", "ep") else default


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


def _fetch_artist_info(mbid: str) -> dict:
    """Fetch one artist from MusicBrainz (+ Wikipedia bio, Deezer picture); returns cache entry."""
    artist = _mb_get(f"artist/{mbid}", {"inc": "url-rels+tags+genres+aliases"})
    name = artist.get("name")
    if not name:
        raise BridgeError(f"MusicBrainz has no artist {mbid}")
    links: list[dict] = []
    seen_types: set[str] = set()
    for rel in artist.get("relations") or []:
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
    wiki_url = next((l["url"] for l in links if "wikipedia" in l["type"].lower()), None)
    tags = []
    for tag in sorted(artist.get("tags") or [], key=lambda x: int(x.get("count") or 0), reverse=True):
        if isinstance(tag, dict) and tag.get("name"):
            tags.append(str(tag["name"]))
        if len(tags) >= 6:
            break
    genres = [str(g.get("name")) for g in (artist.get("genres") or [])
              if isinstance(g, dict) and g.get("name")][:4]
    life = artist.get("life-span") if isinstance(artist.get("life-span"), dict) else {}
    area = artist.get("area") if isinstance(artist.get("area"), dict) else {}
    begin_area = artist.get("begin-area") if isinstance(artist.get("begin-area"), dict) else None

    now = time.time()
    with _ARTIST_LOCK:
        _artist_cache_load()
        img_entry = _ARTIST_IMAGES.get(mbid)
    image = None
    if isinstance(img_entry, dict) and now - float(img_entry.get("at") or 0) < ARTIST_IMAGE_TTL:
        image = img_entry.get("url")
    if not image:
        image = _deezer_artist_image(str(name))
        if image:
            with _ARTIST_LOCK:
                _ARTIST_IMAGES[mbid] = {"at": now, "url": image}
            _artist_cache_save()

    skips = {"live", "compilation", "demo", "soundtrack", "remix", "dj-mix", "mixtape/street",
             "spokenword", "interview", "audiobook"}
    albums: list[dict] = []
    singles: list[dict] = []
    partial = False
    try:
        # Album stays 5 pages; singles/EPs are browsed too and live in their own array
        # (the mobile client and the UI treat `discography` as the studio-album list).
        # 4 x 100 singles is the 400-row cap, EPs are one page. All behind ARTIST_TTL.
        groups = _mb_browse_release_groups(mbid, "album", 5, skips)
        groups += _mb_browse_release_groups(mbid, "single", 4, set())
        groups += _mb_browse_release_groups(mbid, "ep", 1, set())
        albums, singles = _mb_rows(groups, skips)
    except Exception as exc:  # noqa: BLE001 - the discography is optional, the artist card is not
        log.warning("release-group lookup failed for %s: %s", mbid, exc)
        partial = True
    source = "musicbrainz"
    if partial or not (albums or singles):
        # MusicBrainz 502/503/504 (or an empty answer): get a usable discography elsewhere
        # instead of freezing an empty list. Mark where the list came from.
        try:
            dz = _deezer_artist_albums(str(name), mbid)
        except Exception as exc:  # noqa: BLE001 - the artist card survives a Deezer outage
            log.warning("deezer album fallback failed for %s: %s", mbid, exc)
            dz = []
        if dz:
            albums, singles = _split_dz(dz)
            source, partial = "deezer", False
        else:
            source = "none"

    data = {
        "mbid": mbid,
        "name": str(name),
        "sortName": artist.get("sort-name") or "",
        "disambiguation": artist.get("disambiguation") or "",
        "type": artist.get("type") or "",
        "gender": artist.get("gender") or "",
        "country": artist.get("country") or "",
        "area": area.get("name") or "",
        "begin": life.get("begin") or "",
        "end": life.get("end") or "",
        "ended": bool(life.get("ended")),
        "tags": tags,
        "genres": genres,
        "links": links,
        "image": image,
        # Exact article title from the MB wikipedia url-rel or the Wikidata
        # sitelinks; local Kiwix first, online Wikipedia as fallback.
        "bio": _artist_bio(mbid, links, name, str(artist.get("country") or ""),
                           str(area.get("name") or "")),
        "discography": albums,
        "singles": singles,
        "discographySource": source,
    }
    return {"at": now, "data": data, "partial": partial, "fallback": source == "deezer"}


def _artist_payload(mbid: str, entry: dict | None, fresh: bool) -> dict:
    """Build the /artist response (same keys as before) with fresh ownership flags."""
    data = dict((entry or {}).get("data") or {})
    owned_idx = _owned_artist_index()
    by_mbid = owned_idx["byMbid"].get(mbid)
    match = by_mbid or owned_idx["byName"].get((data.get("name") or "").strip().lower())
    matched_by = "mbid" if by_mbid else ("name" if match else None)
    owned_titles: dict[str, str] = {}
    owned_mbids: dict[str, str] = {}
    if match:
        owned_titles, owned_mbids = _navidrome_owned_albums(data.get("name") or "", mbid)

    def _rows(rows: list) -> list[dict]:
        out = []
        for album in rows or []:
            if not isinstance(album, dict):
                continue
            title = str(album.get("title") or "")
            album_mbid = str(album.get("mbid") or "").lower()
            album_id = owned_mbids.get(album_mbid) or owned_titles.get(norm_title(title))
            out.append({**album, "owned": bool(album_id), "albumId": album_id})
        return out

    discography = _rows(data.get("discography") or [])
    singles = _rows(data.get("singles") or [])
    counts = {"album": 0, "single": 0, "ep": 0}
    for row in discography + singles:
        t = str(row.get("type") or "").lower()
        if t in counts:
            counts[t] += 1
    partial = bool((entry or {}).get("partial"))
    return {"artist": data, "discography": discography, "owned": bool(match),
            "discographyError": partial and not discography,
            "discographySource": data.get("discographySource") or "none",
            "partial": partial,
            "artistId": match["id"] if match else None,
            "albumCount": match["albumCount"] if match else 0,
            "matchedBy": matched_by, "cached": fresh,
            "singles": singles, "discographyCounts": counts,
            "generatedAt": int((entry or {}).get("at") or 0)}


def artist_info(mbid: str, refresh: bool = False) -> dict:
    """GET /artist?mbid= — cached MB/Wikipedia/Deezer detail + fresh ownership flags.

    A failed/empty discography is NEVER cached: the phone's retry must reach MusicBrainz
    (and the Deezer fallback) again instead of re-reading a 5-minute-old failure.
    """
    mbid = (mbid or "").strip().lower()
    if not _is_mbid(mbid):
        raise BridgeError(f"{mbid!r} is not a MusicBrainz id")
    now = time.time()
    with _ARTIST_LOCK:
        _artist_cache_load()
        entry = _ARTIST_CACHE.get(mbid)
    ttl = ARTIST_FALLBACK_TTL if isinstance(entry, dict) and entry.get("fallback") else ARTIST_TTL
    fresh = isinstance(entry, dict) and not refresh and now - float(entry.get("at") or 0) < ttl
    if fresh:
        _db_hit("artist", mbid)
    if not fresh:
        if not refresh:
            stale = _db_stale("artist", mbid, _db_label(mbid=mbid))
            if stale is not None:
                return stale
        previous = entry if isinstance(entry, dict) else None
        try:
            new = _fetch_artist_info(mbid)
        except Exception as exc:  # noqa: BLE001 - MB's artist lookup itself 502'd
            log.warning("artist fetch failed for %s: %s (last-good card + Deezer)", mbid, exc)
            new = None
        if new is None:
            prev_data = dict((previous or {}).get("data") or {})
            name = str(prev_data.get("name") or "")
            dz: list[dict] = []
            if name:
                try:
                    dz = _deezer_artist_albums(name, mbid)
                except Exception as exc:  # noqa: BLE001
                    log.warning("deezer album fallback failed for %s: %s", mbid, exc)
            if dz:
                dz_albums, dz_singles = _split_dz(dz)
                new = {"at": now, "data": {**prev_data, "discography": dz_albums,
                                            "singles": dz_singles,
                                            "discographySource": "deezer"},
                       "partial": False, "fallback": True}
        if isinstance(new, dict):
            if new.get("partial"):
                # 502/503/504 or a 0-row answer: serve the last-good list (or [] + partial)
                # without writing ANY cache entry, so the next request retries upstream.
                log.warning("not caching a failed discography for %s", mbid)
                prev_data = dict((previous or {}).get("data") or {})
                entry = {"at": float((previous or {}).get("at") or now),
                         "data": {**prev_data,
                                  "discography": prev_data.get("discography") or [],
                                  "singles": prev_data.get("singles") or [],
                                  "discographySource": prev_data.get("discographySource") or "none"},
                         "partial": True, "fallback": True}
            else:
                with _ARTIST_LOCK:
                    _ARTIST_CACHE[mbid] = new
                _artist_cache_save()
                entry = new
        if entry is None:
            entry = {"at": now, "data": {"mbid": mbid, "discography": [],
                                          "discographySource": "none"},
                     "partial": True, "fallback": True}
        fresh = False
    answer = _artist_payload(mbid, entry if isinstance(entry, dict) else None, fresh)
    # Write-through: only a successful, non-empty upstream answer (never partial/empty/error).
    if not answer.get("discographyError") and (answer.get("discography") or answer.get("singles")):
        _db_store("artist", mbid, _db_label(mbid=mbid), answer)
    return answer


# --- GET /artist?id=<Navidrome artist id> ----------------------------------------------------
# The library's artist page only has a Navidrome id, while /artist?mbid= is keyed on a
# MusicBrainz id the library does not carry (and Navidrome's musicBrainzId tag cannot be
# trusted). Resolve once, remember it, then serve exactly the /artist?mbid= payload.
ARTIST_RESOLVE_PATH = os.path.join(STATE_DIR, "artist_resolve_cache.json")
ARTIST_RESOLVE_TTL = float(os.environ.get("ARTIST_RESOLVE_TTL", str(6 * 3600)))
# An unresolved answer is a question for the human, not a fact: never pin one for 6 h.
ARTIST_RESOLVE_UNRESOLVED_TTL = float(os.environ.get("ARTIST_RESOLVE_UNRESOLVED_TTL", "300"))
VARIOUS_ARTISTS_MBID = "89ad4ac3-54be-368b-8c30-5dc2e22cd6cc"
_ARTIST_RESOLVE_LOCK = threading.Lock()
_ARTIST_RESOLVE_CACHE: dict[str, dict] = {}
_ARTIST_RESOLVE_LOADED = [False]


def _artist_resolve_load() -> None:
    """Lazy-load the persisted (nd id) -> (mbid | unresolved, at) map; caller holds the lock."""
    if _ARTIST_RESOLVE_LOADED[0]:
        return
    _ARTIST_RESOLVE_LOADED[0] = True
    for key, entry in _load(ARTIST_RESOLVE_PATH, {}).items():
        if isinstance(entry, dict):
            _ARTIST_RESOLVE_CACHE[str(key)] = entry


def _artist_resolve_save() -> None:
    try:
        with _ARTIST_RESOLVE_LOCK:
            _save(ARTIST_RESOLVE_PATH, dict(_ARTIST_RESOLVE_CACHE))
    except OSError as exc:
        log.warning("could not persist the artist resolution cache: %s", exc)


def _library_artist(nd_artist_id: str) -> tuple[str, str, set[str], dict[str, str]]:
    """(name, tagged mbid, normalised owned titles, raw album name -> Navidrome album id).

    One getArtist call: the same call /missing makes, with the same no-such-id wording.
    """
    try:
        artist = subsonic("getArtist", id=nd_artist_id).get("artist", {})
    except FETCH_ERRORS as exc:
        if "Artist not found" in str(exc):
            raise BridgeError(f"no Navidrome artist with id {nd_artist_id!r}") from exc
        raise
    name = (artist.get("name") or "").strip()
    if not name:
        raise BridgeError(f"no Navidrome artist with id {nd_artist_id!r}")
    raw: dict[str, str] = {}
    for album in artist.get("album", []) or []:
        if isinstance(album, dict) and album.get("name"):
            raw.setdefault(str(album["name"]), str(album.get("id") or ""))
    return name, str(artist.get("musicBrainzId") or ""), {norm_title(t) for t in raw}, raw


def _mb_name_candidates(name: str) -> list[dict]:
    """MusicBrainz artist search by name; exact normalised-name matches only. The same
    call artist_search() makes, with its result rows kept in the same shape."""
    escaped = name.replace('"', " ")
    want_case = name.strip()
    want = norm_title(name)
    out: list[dict] = []
    seen: set[str] = set()
    # `artist:"FISHER"` ranks the famous Fishers (India Fisher, Eddie Fisher ...) above the exact
    # all-caps artist, so the exact name never reached the old top-5 page (which is how a library
    # credit "FISHER" answered "no MusicBrainz match"). Scan 25 rows and, when still no case-exact
    # hit, the plain word query too (the same records, ranked differently).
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
    return out


def _library_candidates(name: str, tagged: str, owned: set[str],
                        strict: bool = False) -> list[dict]:
    """Ordered candidate list scored by owned-album overlap, at most 5 paced MB lookups.

    strict=True lets a MusicBrainz fetch error propagate instead of becoming "no match": a 503
    must fail the resolve job (which retries) and never be stored as a permanent `none`."""
    budget = [5]

    def overlap(mbid: str) -> int:
        if budget[0] <= 0:
            return 0
        budget[0] -= 1
        hits, _total = catalogue_overlap(mbid, owned)
        return len(hits)

    scored: list[dict] = []
    seen: set[str] = set()
    tag = (tagged or "").strip().lower()
    by_tag = False
    if _is_mbid(tag) and tag != VARIOUS_ARTISTS_MBID and owned:
        common = overlap(tag)
        if common:
            by_tag = True
            scored.append({"mbid": tag, "name": name, "disambiguation": "",
                           "type": "", "country": "", "score": 100,
                           "albumsInCommon": common, "resolvedBy": "library-tag"})
            seen.add(tag)
    if not by_tag:
        try:
            cands = _mb_name_candidates(name)
        except FETCH_ERRORS as exc:
            if strict:
                raise
            log.warning("artist name search failed for %r: %s", name, exc)
            cands = []
        # Exact SPELLING is the last tie-breaker the overlap count cannot give: a library credit
        # "FISHER" is the artist FISHER, not "Fisher" (singer), "Fisher" (duo), ... — when exactly
        # one candidate carries the same spelling, the overlap tie at 0 must not throw it away.
        if len(cands) > 1:
            exact_case = [c for c in cands if str(c.get("name") or "").strip() == name.strip()]
            if len(exact_case) == 1:
                cands = exact_case
        for cand in cands:
            if cand["mbid"] in seen:
                continue
            seen.add(cand["mbid"])
            cand["albumsInCommon"] = overlap(cand["mbid"])
            cand["resolvedBy"] = "library-name"
            scored.append(cand)
    return scored


def _library_pick(scored: list[dict]) -> dict | None:
    """Most overlapping wins; ties (including a tie at zero) are not an answer."""
    if not scored:
        return None
    ranked = sorted(scored, key=lambda c: (c["albumsInCommon"], c["score"]), reverse=True)
    if len(ranked) > 1 and ranked[0]["albumsInCommon"] == ranked[1]["albumsInCommon"]:
        return None
    return ranked[0]


def _library_deezer_albums(name: str, raw_titles: dict[str, str]) -> set[str]:
    """A second, MEASURED identity signal for the all-zero tie: the owned title is often
    a single (Ares' "Pimeä onni"), so ask Deezer for its exact artist and use that
    artist's album titles. Bounded to two searches, one artist-album list."""
    for title in list(raw_titles)[:2]:
        try:
            q = urllib.parse.quote(f'track:"{title}" artist:"{name}"')
            payload = _deezer_get(f"/search?q={q}")
        except Exception as exc:  # noqa: BLE001 - evidence is optional
            log.warning("deezer evidence search failed for %r: %s", title, exc)
            continue
        for row in payload.get("data") or []:
            if not isinstance(row, dict):
                continue
            art = row.get("artist") if isinstance(row.get("artist"), dict) else {}
            if str(row.get("title") or "").strip().lower() != title.strip().lower():
                continue
            if str(art.get("name") or "").strip().lower() != name.strip().lower():
                continue
            did = art.get("id")
            if not did:
                continue
            try:
                albums = _deezer_get(f"/artist/{did}/albums?limit=100")
            except Exception as exc:  # noqa: BLE001
                log.warning("deezer evidence albums failed for %s: %s", did, exc)
                continue
            return {norm_title(str(a.get("title") or "")) for a in (albums.get("data") or [])
                    if isinstance(a, dict) and a.get("title")}
    return set()


def _library_evidence_pick(scored: list[dict], name: str, raw_titles: dict[str, str]) -> dict | None:
    """Only for an all-zero tie: separate the candidates with Deezer evidence, never a guess."""
    evidence = _library_deezer_albums(name, raw_titles)
    if not evidence:
        return None
    hits_by_mbid: dict[str, int] = {}
    for cand in scored[:5]:
        try:
            # _mb_get has the pace + retry/backoff the raw musicbrainz_albums() lacks.
            rgs = _mb_get("release-group", {"artist": cand["mbid"], "type": "album", "limit": "100"})
        except FETCH_ERRORS as exc:
            log.warning("evidence discography lookup failed for %s: %s", cand["mbid"], exc)
            continue
        albums = {norm_title(str(g.get("title") or "")) for g in (rgs.get("release-groups") or [])
                  if isinstance(g, dict) and g.get("primary-type") == "Album" and g.get("title")}
        hits_by_mbid[cand["mbid"]] = len({a for a in albums if owns_title(evidence, a)})
    if not hits_by_mbid:
        return None
    ranked = sorted(hits_by_mbid.items(), key=lambda kv: kv[1], reverse=True)
    if not ranked[0][1] or (len(ranked) > 1 and ranked[0][1] == ranked[1][1]):
        return None
    return next(c for c in scored if c["mbid"] == ranked[0][0])


def _library_payload(nd_artist_id: str, entry: dict, refresh: bool) -> dict:
    """The /artist?mbid= payload with authoritative library-id keys, or the unresolved shape."""
    name = str(entry.get("libraryName") or "")
    mbid = str(entry.get("mbid") or "")
    base = {"resolved": bool(mbid), "libraryName": name, "libraryId": nd_artist_id}
    if not mbid:
        return {"artist": {"name": name, "mbid": ""}, "discography": [],
                "discographyError": False, "discographySource": "none",
                "singles": [], "discographyCounts": {"album": 0, "single": 0, "ep": 0},
                "candidates": list(entry.get("candidates") or []), **base}
    payload = artist_info(mbid, refresh=refresh)
    # _artist_payload matches ownership through the owned-artist index by mbid/name;
    # for a library id the albums we already read are authoritative. One in-memory pass,
    # no extra Navidrome calls.
    raw = entry.get("owned") or {}
    if isinstance(raw, dict) and raw:
        owned_titles = {norm_title(k): v for k, v in raw.items()}
        for row in payload.get("discography") or []:
            if not isinstance(row, dict):
                continue
            hit = owned_match(set(owned_titles), str(row.get("title") or ""))
            album_id = owned_titles.get(hit) if hit else None
            row["owned"] = bool(album_id)
            row["albumId"] = album_id
    payload.update({**base, "artistId": nd_artist_id})
    payload["resolvedBy"] = str(entry.get("resolvedBy") or "library-name")
    return payload


def artist_by_library_id(nd_artist_id: str, refresh: bool = False) -> dict:
    """GET /artist?id=<Navidrome artist id>[&refresh=1] — resolve, then /artist?mbid=."""
    nd_artist_id = (nd_artist_id or "").strip()
    if not nd_artist_id:
        raise BridgeError("missing 'id' (Navidrome artist id)")
    now = time.time()
    with _ARTIST_RESOLVE_LOCK:
        _artist_resolve_load()
        cached = _ARTIST_RESOLVE_CACHE.get(nd_artist_id)
    if isinstance(cached, dict) and not refresh:
        ttl = ARTIST_RESOLVE_TTL if cached.get("mbid") else ARTIST_RESOLVE_UNRESOLVED_TTL
        if now - float(cached.get("at") or 0) < ttl:
            _db_hit("artist_resolve", nd_artist_id)
            return _library_payload(nd_artist_id, cached, refresh=False)
    if not refresh:
        hit = _db_load("artist_resolve", nd_artist_id)
        if (hit and isinstance(hit[0], dict) and hit[0].get("mbid")
                and now - hit[1] < _db_retention("artist_resolve")):
            mapping = dict(hit[0])
            mapping["at"] = hit[1]
            age = now - hit[1]
            if age > _db_normal_ttl("artist_resolve"):
                _db_queue_refresh("artist_resolve", nd_artist_id, _db_label(id=nd_artist_id))
                answer = _library_payload(nd_artist_id, mapping, refresh=False)
                answer["stale"] = True
                if "cached" in answer:
                    answer["cached"] = True
                return answer
            # young row: same TTL guard as _db_stale -> stale:false, no queue (v10 audit F6)
            answer = _library_payload(nd_artist_id, mapping, refresh=False)
            answer["stale"] = False
            if "cached" in answer:
                answer["cached"] = True
            return answer
    name, tagged, owned, raw = _library_artist(nd_artist_id)
    scored = _library_candidates(name, tagged, owned)
    winner = _library_pick(scored)
    if winner is None and scored and all(c["albumsInCommon"] == 0 for c in scored):
        # The strict all-zero tie is "do not guess"; measured evidence is not a guess.
        winner = _library_evidence_pick(scored, name, raw)
    entry = {"at": now, "libraryName": name, "owned": raw, "mbid": ""}
    if winner is not None:
        entry["mbid"] = str(winner["mbid"])
        entry["resolvedBy"] = str(winner.get("resolvedBy") or "library-name")
    else:
        fields = ("mbid", "name", "disambiguation", "type", "country", "score", "albumsInCommon")
        entry["candidates"] = [{k: c[k] for k in fields} for c in scored]
    with _ARTIST_RESOLVE_LOCK:
        _ARTIST_RESOLVE_CACHE[nd_artist_id] = entry
    _artist_resolve_save()
    if entry.get("mbid"):  # resolved mapping only; never pin an unresolved guess
        _db_store("artist_resolve", nd_artist_id, _db_label(id=nd_artist_id), entry)
    return _library_payload(nd_artist_id, entry, refresh=refresh)


def artist_image_url(mbid: str, name: str | None = None) -> str | None:
    """Cached Deezer artist picture for an mbid (the name is passed by the card that drew the img)."""
    mbid = (mbid or "").strip().lower()
    if not _is_mbid(mbid):
        return None
    now = time.time()
    with _ARTIST_LOCK:
        _artist_cache_load()
        entry = _ARTIST_IMAGES.get(mbid)
    if isinstance(entry, dict) and entry.get("url") and now - float(entry.get("at") or 0) < ARTIST_IMAGE_TTL:
        return str(entry["url"])
    nm = (name or "").strip()
    if not nm:
        with _ARTIST_LOCK:
            art = _ARTIST_CACHE.get(mbid)
        if isinstance(art, dict):
            nm = str(((art.get("data") or {}).get("name")) or "").strip()
    if not nm:
        try:
            nm = str((_mb_get(f"artist/{mbid}", {}) or {}).get("name") or "").strip()
        except Exception as exc:  # noqa: BLE001
            log.warning("artist-image: name lookup failed for %s: %s", mbid, exc)
            return None
    url = _deezer_artist_image(nm)
    if url:
        with _ARTIST_LOCK:
            _ARTIST_IMAGES[mbid] = {"at": now, "url": url}
        _artist_cache_save()
    return url


# --- Discover v4: album detail (release-group) + top songs -----------------------------------
ALBUM_CACHE_PATH = os.path.join(STATE_DIR, "album_cache.json")
TOP_CACHE_PATH = os.path.join(STATE_DIR, "top_songs_cache.json")
ALBUM_TTL = float(os.environ.get("ALBUM_TTL", str(7 * 86400)))
TOP_SONGS_TTL = float(os.environ.get("TOP_SONGS_TTL", str(7 * 86400)))
ALBUM_PARTIAL_TTL = 300.0
_ALBUM_LOCK = threading.Lock()
_ALBUM_CACHE: dict[str, dict] = {}
_ALBUM_LOADED = [False]
_TOP_LOCK = threading.Lock()
_TOP_CACHE: dict[str, dict] = {}
_TOP_LOADED = [False]
_LIBTRACK_LOCK = threading.Lock()
_LIBTRACK_CACHE: dict[str, tuple[float, dict[str, str]]] = {}
_LIBRAW: dict[str, tuple[float, list[str]]] = {}   # raw (bracket-preserving) library titles
LIBTRACK_TTL = 600.0
DEEZER_API = "https://api.deezer.com"


def _album_cache_load() -> None:
    if _ALBUM_LOADED[0]:
        return
    _ALBUM_LOADED[0] = True
    raw = _load(ALBUM_CACHE_PATH, {})
    if isinstance(raw, dict):
        for key, entry in raw.items():
            if isinstance(entry, dict) and isinstance(entry.get("data"), dict):
                _ALBUM_CACHE[str(key)] = entry


def _album_cache_save() -> None:
    try:
        with _ALBUM_LOCK:
            _save(ALBUM_CACHE_PATH, dict(_ALBUM_CACHE))
    except OSError as exc:
        log.warning("could not persist the album cache: %s", exc)


def _top_cache_load() -> None:
    if _TOP_LOADED[0]:
        return
    _TOP_LOADED[0] = True
    raw = _load(TOP_CACHE_PATH, {})
    if isinstance(raw, dict):
        for key, entry in raw.items():
            if isinstance(entry, dict) and isinstance(entry.get("tracks"), list):
                _TOP_CACHE[str(key)] = entry


def _top_cache_save() -> None:
    try:
        with _TOP_LOCK:
            _save(TOP_CACHE_PATH, dict(_TOP_CACHE))
    except OSError as exc:
        log.warning("could not persist the top-songs cache: %s", exc)


def _deezer_get(path: str, timeout: float = 20.0) -> dict:
    req = urllib.request.Request(f"{DEEZER_API}{path}",
                                 headers={"User-Agent": DISCOVER_UA, "Accept": "application/json"})
    with urllib.request.urlopen(req, timeout=timeout) as resp:
        payload = json.loads(resp.read().decode() or "{}")
    if not isinstance(payload, dict):
        raise BridgeError(f"deezer {path}: unexpected response")
    return payload


def _owned_artist_id(artist_name: str, artist_mbid: str | None) -> str | None:
    try:
        idx = _owned_artist_index()
    except FETCH_ERRORS:
        return None
    ent = None
    if artist_mbid:
        ent = idx["byMbid"].get((artist_mbid or "").lower())
    if not ent:
        ent = idx["byName"].get((artist_name or "").strip().lower())
    return str(ent["id"]) if ent else None


def _navidrome_artist_track_titles(artist_name: str, artist_mbid: str | None = None) -> dict[str, str]:
    """Normalised track titles the library holds for THIS artist (10 min cache).
    search3 matches any field, so hits are filtered: the song's artistId when the artist is
    owned, otherwise the song's artist name must equal the artist name."""
    name_key = (artist_name or "").strip().lower()
    if not name_key:
        return {}
    artist_id = _owned_artist_id(artist_name, artist_mbid)
    key = f"id:{artist_id}" if artist_id else f"name:{name_key}"
    now = time.time()
    with _LIBTRACK_LOCK:
        hit = _LIBTRACK_CACHE.get(key)
    if hit and now - hit[0] < LIBTRACK_TTL:
        return dict(hit[1])
    try:
        body = subsonic("search3", query=artist_name, songCount=500, songOffset=0,
                        artistCount=0, albumCount=0)
    except FETCH_ERRORS as exc:
        log.warning("top-songs: Navidrome search3 failed for %r: %s", artist_name, exc)
        return {}
    songs = ((body.get("searchResult3") or {}).get("song")) or []
    want_name = norm_title(artist_name)
    titles: dict[str, str] = {}
    raws: list[str] = []
    for s in songs:
        if not isinstance(s, dict):
            continue
        if artist_id:
            if str(s.get("artistId") or "") != artist_id:
                continue
        elif norm_title(str(s.get("artist") or "")) != want_name:
            continue
        title = norm_title(str(s.get("title") or ""))
        if title and title not in titles:
            titles[title] = str(s.get("id") or "")
        raw = str(s.get("title") or "")
        if raw:
            raws.append(raw)
    with _LIBTRACK_LOCK:
        _LIBTRACK_CACHE[key] = (now, titles)
        _LIBRAW[key] = (now, raws)
    return titles


def _deezer_artist_candidates(name: str) -> list[dict]:
    q = urllib.parse.urlencode({"q": name, "limit": 5})
    payload = _deezer_get(f"/search/artist?{q}")
    return [c for c in (payload.get("data") or [])
            if isinstance(c, dict) and c.get("id") and (c.get("name") or "").strip().lower() == name.strip().lower()]


def _mb_album_titles(mbid: str) -> set[str]:
    """Normalised album titles for an MB artist (cache first, one paced browse otherwise)."""
    titles: set[str] = set()
    if mbid:
        with _ARTIST_LOCK:
            _artist_cache_load()
            art = _ARTIST_CACHE.get((mbid or "").lower())
        for row in (((art or {}).get("data") or {}).get("discography") or []):
            if isinstance(row, dict) and row.get("title"):
                titles.add(norm_title(str(row["title"])))
    if titles or not mbid:
        return titles
    try:
        rgs = _mb_get("release-group", {"artist": mbid, "type": "album", "limit": "100"})
        for g in rgs.get("release-groups") or []:
            if isinstance(g, dict) and g.get("title"):
                titles.add(norm_title(str(g["title"])))
    except Exception as exc:  # noqa: BLE001 - evidence is optional
        log.warning("MB discography lookup failed for %s: %s", mbid, exc)
    return titles


def _deezer_albums_for(cand_id: str) -> list[dict]:
    try:
        return list(_deezer_get(f"/artist/{cand_id}/albums?limit=100").get("data") or [])
    except Exception as exc:  # noqa: BLE001
        log.warning("deezer albums lookup failed for %s: %s", cand_id, exc)
        return []


def _deezer_artist_identity(name: str, mbid: str | None) -> tuple[str | None, str]:
    """Pick the Deezer artist for a MusicBrainz artist: an MB url-relation is authoritative.

    Without a link, exact-name candidates only (never the first fuzzy hit). A same-name tie
    is not settled by taking the first; that mis-matches artists. Returns (id, matchedBy).
    """
    if mbid:
        try:
            artist = _mb_get(f"artist/{mbid}", {"inc": "url-rels"})
            for rel in artist.get("relations") or []:
                if not isinstance(rel, dict):
                    continue
                url_obj = rel.get("url") if isinstance(rel.get("url"), dict) else {}
                url = url_obj.get("resource")
                if isinstance(url, str) and "deezer.com/artist/" in url:
                    found = re.search(r"deezer\.com/artist/(\d+)", url)
                    if found:
                        return found.group(1), "mbid-link"
        except Exception as exc:  # noqa: BLE001 - the name-based path still works
            log.warning("MB url-rels lookup failed for %s: %s", mbid, exc)
    try:
        cands = _deezer_artist_candidates(name)
    except Exception as exc:  # noqa: BLE001
        log.warning("deezer artist search failed for %r: %s", name, exc)
        return None, "none"
    if not cands:
        return None, "none"
    if len(cands) == 1 and not mbid:
        return str(cands[0]["id"]), "name-exact"
    mb_titles = _mb_album_titles(mbid or "")
    if not mb_titles:
        # MusicBrainz browse unavailable: a unique exact-name Deezer artist is still the
        # only honest fallback; a same-name tie is not.
        return (str(cands[0]["id"]), "name-exact") if len(cands) == 1 else (None, "ambiguous")
    scored: list[tuple[str, int]] = []
    for cand in cands[:3]:
        hits = sum(1 for alb in _deezer_albums_for(str(cand["id"]))
                   if isinstance(alb, dict) and norm_title(str(alb.get("title") or "")) in mb_titles)
        scored.append((str(cand["id"]), hits))
    scored.sort(key=lambda kv: kv[1], reverse=True)
    if len(scored) > 1 and scored[0][1] == scored[1][1]:
        return None, "ambiguous"
    if scored[0][1] > 0:
        return scored[0][0], "mbid-discography"
    return None, "ambiguous"


def _top_songs_tracks(name: str, mbid: str | None = None,
                      force: bool = False) -> tuple[list[dict], bool, str | None, str]:
    """Top tracks from Deezer for an artist; cached under the mbid (name key only without one).
    force=True refetches but never discards a cached list on failure.
    Returns (tracks, cached, deezerArtistId, matchedBy). No identity -> ([], False, None, matchedBy).
    """
    key = "v4:" + ((mbid or "").strip().lower() or f"name:{(name or '').strip().lower()}")
    if not (name or "").strip():
        raise BridgeError("missing artist name")
    now = time.time()
    with _TOP_LOCK:
        _top_cache_load()
        entry = _TOP_CACHE.get(key)
    fresh = isinstance(entry, dict) and now - float(entry.get("at") or 0) < TOP_SONGS_TTL
    if fresh and not force:
        return (list(entry.get("tracks") or []), True, entry.get("deezerArtistId"),
                str(entry.get("matchedBy") or ""))
    try:
        deezer_id, matched = _deezer_artist_identity(name, mbid)
        if not deezer_id:
            return [], False, None, matched
        payload = _deezer_get(f"/artist/{deezer_id}/top?limit=50")
    except Exception:
        if isinstance(entry, dict) and entry.get("tracks"):
            return (list(entry.get("tracks") or []), True, entry.get("deezerArtistId"),
                    str(entry.get("matchedBy") or ""))
        raise
    tracks = []
    seen: set[str] = set()
    for item in payload.get("data") or []:
        if not isinstance(item, dict):
            continue
        title = str(item.get("title") or "").strip()
        if not title or norm_title(title) in seen:
            continue
        seen.add(norm_title(title))
        album = item.get("album") if isinstance(item.get("album"), dict) else {}
        artist_obj = item.get("artist") if isinstance(item.get("artist"), dict) else {}
        tracks.append({
            "title": title,
            "artist": str(artist_obj.get("name") or ""),
            "preview": str(item.get("preview") or ""),
            "deezerId": str(item.get("id") or ""),
            "album": str(album.get("title") or ""),
            "cover": str(album.get("cover_medium") or ""),
            "durationMs": int(item.get("duration") or 0) * 1000,
        })
    if not tracks:
        raise BridgeError(f"Deezer returned no top tracks for {name!r}")
    with _TOP_LOCK:
        _TOP_CACHE[key] = {"at": now, "tracks": tracks, "deezerArtistId": deezer_id,
                           "matchedBy": matched}
    _top_cache_save()
    return tracks, False, deezer_id, matched


def _navidrome_album_track_titles(album_id: str) -> set[str]:
    try:
        body = subsonic("getAlbum", id=album_id)
    except FETCH_ERRORS as exc:
        log.warning("album detail: getAlbum %s failed: %s", album_id, exc)
        return set()
    songs = (body.get("album") or {}).get("song") or []
    titles = {norm_title(str(s.get("title") or "")) for s in songs if isinstance(s, dict)}
    titles.discard("")
    return titles


def top_songs(mbid: str, name: str, limit: int = 20, refresh: bool = False) -> dict:
    """GET /top-songs — Deezer top tracks with fresh ownership flags (cache keyed by mbid)."""
    name = (name or "").strip()
    mbid = (mbid or "").strip().lower()
    if not name:
        raise BridgeError("missing 'name' (artist name)")
    limit = max(1, min(int(limit or 20), 50))
    dbkey = _db_limited_key("v4:" + (mbid or f"name:{name.lower()}"), limit)
    label = _db_label(mbid=mbid, name=name, limit=limit)
    if not refresh:
        stale = _db_stale("top_songs", dbkey, label)
        if stale is not None:
            return stale
    _db_hit("top_songs", dbkey)
    tracks, cached, deezer_id, matched = _top_songs_tracks(name, mbid or None, force=refresh)
    if deezer_id is None:
        # No trustworthy identity: an empty answer with a reason beats another artist's songs.
        return {"artist": {"name": name, "mbid": mbid, "deezerArtistId": "",
                           "matchedBy": matched or "ambiguous"},
                "source": "deezer", "songs": [], "count": 0, "cached": cached,
                "generatedAt": 0,
                "message": ("No trustworthy Deezer identity for this MusicBrainz artist "
                            "(same-name candidates or no Deezer link); showing no songs.")}
    owned_titles = _navidrome_artist_track_titles(name, mbid or None)
    songs = []
    for track in tracks[:limit]:
        nt = norm_title(str(track.get("title") or ""))
        entry = {**track, "owned": nt in owned_titles}
        sid = owned_titles.get(nt) if isinstance(owned_titles, dict) else None
        if entry["owned"] and sid:
            entry["songId"] = sid
        songs.append(entry)
    key = "v4:" + (mbid or f"name:{name.lower()}")
    with _TOP_LOCK:
        entry = _TOP_CACHE.get(key) or {}
        at = int(entry.get("at") or 0)
        matched = str(entry.get("matchedBy") or "")
    answer = {"artist": {"name": name, "mbid": mbid, "deezerArtistId": deezer_id or "",
                        "matchedBy": matched}, "source": "deezer", "songs": songs,
             "count": len(songs), "cached": cached, "generatedAt": at}
    if songs:
        _db_store("top_songs", dbkey, label, answer)
    return answer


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


def release_group_info(rg_mbid: str, refresh: bool = False) -> dict:
    """GET /release-group — MusicBrainz album detail with tracklist and fresh ownership."""
    rg_mbid = (rg_mbid or "").strip().lower()
    if not _is_mbid(rg_mbid):
        raise BridgeError(f"{rg_mbid!r} is not a MusicBrainz id")
    now = time.time()
    with _ALBUM_LOCK:
        _album_cache_load()
        entry = _ALBUM_CACHE.get(rg_mbid)
    fresh = isinstance(entry, dict) and not refresh and now - float(entry.get("at") or 0) < ALBUM_TTL
    if not fresh:
        previous = entry if isinstance(entry, dict) else None
        entry = _fetch_release_group(rg_mbid)
        if entry.get("partial"):
            old_tracks = ((previous or {}).get("data") or {}).get("tracks") or []
            old_data = (previous or {}).get("data") or {}
            if old_tracks and len(old_tracks) > len((entry.get("data") or {}).get("tracks") or []):
                entry["data"]["tracks"] = old_tracks
                entry["data"]["trackCount"] = len(old_tracks)
                entry["data"]["lengthMs"] = old_data.get("lengthMs", entry["data"].get("lengthMs"))
                entry["data"]["label"] = old_data.get("label") or entry["data"].get("label")
                entry["data"]["releaseTitle"] = old_data.get("releaseTitle") or entry["data"].get("releaseTitle")
            entry["at"] = now - ALBUM_TTL + ALBUM_PARTIAL_TTL
        with _ALBUM_LOCK:
            _ALBUM_CACHE[rg_mbid] = entry
        _album_cache_save()
    data = dict((entry or {}).get("data") or {})
    artist_name = str(data.get("artistName") or "")
    artist_mbid = str(data.get("artistMbid") or "").lower()
    owned_titles: dict[str, str] = {}
    owned_mbids: dict[str, str] = {}
    if artist_name or artist_mbid:
        try:
            owned_titles, owned_mbids = _navidrome_owned_albums(artist_name, artist_mbid)
        except FETCH_ERRORS as exc:
            log.warning("release-group: ownership lookup failed for %r: %s", artist_name, exc)
    album_id = owned_mbids.get(rg_mbid) or owned_titles.get(norm_title(str(data.get("title") or "")))
    if album_id:
        known_tracks = _navidrome_album_track_titles(album_id)
    else:
        known_tracks = _navidrome_artist_track_titles(artist_name, artist_mbid or None)
    tracks = []
    for tr in data.get("tracks") or []:
        if not isinstance(tr, dict):
            continue
        tracks.append({**tr,
                       "owned": norm_title(str(tr.get("title") or "")) in known_tracks})
    data["tracks"] = tracks
    data["owned"] = bool(album_id)
    data["albumId"] = album_id
    return {"album": data, "artist": {"name": artist_name, "mbid": artist_mbid},
            "owned": bool(album_id), "albumId": album_id,
            "partial": bool((entry or {}).get("partial")),
            "cached": fresh, "generatedAt": int((entry or {}).get("at") or 0)}


_SEARCH_LOCK = threading.Lock()
_SEARCH_CACHE: dict[str, tuple[float, list[dict]]] = {}
SEARCH_TTL = 3600.0


# --- Genre dive: GET /genre?tag=<tag> (also /tag) ---------------------------------------------
_GENRE_LOCK = threading.Lock()
_GENRE_CACHE: dict[tuple[str, int], tuple[float, dict]] = {}
GENRE_TTL = float(os.environ.get("GENRE_TTL", "3600"))


def genre(tag: str, limit: int = 30, refresh: bool = False) -> dict:
    """MusicBrainz artist tag search — the keyless arbitrary-tag source (Q3)."""
    tag = (tag or "").strip()
    if not tag:
        raise BridgeError("missing 'tag'")
    limit = max(1, min(int(limit or 30), 100))
    key = (tag.lower(), limit)
    now = time.time()
    with _GENRE_LOCK:
        hit = _GENRE_CACHE.get(key)
    dbkey = _db_limited_key(norm_title(tag), limit)
    label = _db_label(tag=tag, limit=limit)
    if not refresh and hit and now - hit[0] < GENRE_TTL:
        _db_hit("genre", dbkey)
        return {**hit[1], "cached": True}
    if not refresh:
        stale = _db_stale("genre", dbkey, label)
        if stale is not None:
            return stale
    escaped = tag.replace('"', " ")
    payload = _mb_get("artist", {"query": f'tag:"{escaped}"', "limit": str(limit)})
    try:
        idx = _owned_artist_index()
    except Exception as exc:  # noqa: BLE001 - ownership is best effort
        log.warning("genre: owned artist index failed: %s", exc)
        idx = {"byMbid": {}, "byName": {}}
    artists = []
    for a in payload.get("artists") or []:
        if not isinstance(a, dict) or not a.get("id"):
            continue
        mbid = str(a["id"]).lower()
        area = a.get("area") if isinstance(a.get("area"), dict) else {}
        nm = str(a.get("name") or "").strip().lower()
        match = idx["byMbid"].get(mbid) or idx["byName"].get(nm)
        artists.append({
            "name": str(a.get("name") or ""), "mbid": mbid,
            "disambiguation": str(a.get("disambiguation") or ""),
            "type": str(a.get("type") or ""),
            "country": str(a.get("country") or ""),
            "area": str(area.get("name") or ""),
            "score": int(a.get("score") or 0),
            "owned": bool(match),
            "albumCount": int(match.get("albumCount") or 0) if match else 0,
        })
    result = {"tag": tag, "source": "musicbrainz-tag", "count": len(artists),
              "artists": artists, "cached": False}
    if artists:  # never cache an empty/failed payload
        with _GENRE_LOCK:
            _GENRE_CACHE[key] = (now, result)
            if len(_GENRE_CACHE) > 120:
                for k, _ in sorted(_GENRE_CACHE.items(), key=lambda kv: kv[1][0])[:len(_GENRE_CACHE) - 120]:
                    _GENRE_CACHE.pop(k, None)
        _db_store("genre", dbkey, label, result)
        _db_hit("genre", dbkey)
    return result


def track_search(q: str, limit: int = 20, force: bool = False) -> dict:
    """GET /search-tracks?q=<title or artist + title>[&limit=20] — Deezer track search, with
    ownership flags computed against the library (same rule as the charts)."""
    q = (q or "").strip()
    if not q:
        raise BridgeError("missing 'q'")
    try:
        limit = max(1, min(int(limit or 20), 50))
    except (TypeError, ValueError):
        limit = 20
    dbkey = _db_limited_key(norm_title(q), limit)
    label = _db_label(q=q, limit=limit)
    if not force:
        stale = _db_stale("search_tracks", dbkey, label)
        if stale is not None:
            return stale
    _db_hit("search_tracks", dbkey)
    payload = _deezer_get("/search/track?q=" + urllib.parse.quote(q) + f"&limit={max(limit * 2, 25)}")
    out: list[dict] = []
    seen: set[str] = set()
    for item in payload.get("data") or []:
        row = _deezer_chart_track(item)
        if not row or not row.get("title"):
            continue
        key = f"{norm_title(row['title'])}|{norm_title(row.get('artist') or '')}"
        if key in seen:
            continue
        seen.add(key)
        try:
            # bracket-exact: a remix/variant row is NOT owned just because the plain title is in the
            # library (norm_title strips brackets) - see /remixes
            _owned_titles_for_artist(row.get("artist") or "")
            row["owned"] = _remix_plain(row["title"]) in _owned_plain_set(row.get("artist") or "")
        except Exception:  # noqa: BLE001 - ownership is a nicety, never a reason to fail
            row["owned"] = False
        out.append(row)
        if len(out) >= limit:
            break
    answer = {"query": q, "items": out, "count": len(out)}
    if out:
        _db_store("search_tracks", dbkey, label, answer)
    return answer


def artist_search(q: str, limit: int = 5) -> dict:
    """GET /search?q= — MusicBrainz artist search (name -> mbid candidates)."""
    q = (q or "").strip()
    if not q:
        raise BridgeError("missing 'q' (artist name)")
    limit = max(1, min(int(limit or 5), 10))
    key = q.lower()
    now = time.time()
    with _SEARCH_LOCK:
        hit = _SEARCH_CACHE.get(key)
    if hit and now - hit[0] < SEARCH_TTL:
        return {"query": q, "artists": hit[1][:limit], "cached": True}
    escaped = q.replace('"', " ")
    want_case = q.strip()
    want = norm_title(q)
    artists: list[dict] = []
    seen: set[str] = set()
    # Same ranking trap as _mb_name_candidates: the quoted query puts famous partial matches
    # ("India Fisher") above the exact all-caps artist, so scan a deeper page and fall back to
    # the plain word query when the exact spelling is still missing.
    for query in (f'artist:"{escaped}"', escaped):
        payload = _mb_get("artist", {"query": query, "limit": "25"})
        for a in payload.get("artists") or []:
            if not isinstance(a, dict) or not a.get("id"):
                continue
            mbid = str(a["id"]).lower()
            if mbid in seen:
                continue
            seen.add(mbid)
            area = a.get("area") if isinstance(a.get("area"), dict) else {}
            artists.append({
                "name": str(a.get("name") or ""),
                "mbid": mbid,
                "disambiguation": str(a.get("disambiguation") or ""),
                "type": str(a.get("type") or ""),
                "country": str(a.get("country") or ""),
                "area": str(area.get("name") or ""),
                "score": int(a.get("score") or 0),
            })
        if any(str(r.get("name") or "").strip() == want_case for r in artists):
            break
    artists.sort(key=lambda r: (str(r.get("name") or "").strip() == want_case,
                                norm_title(str(r.get("name") or "")) == want,
                                int(r.get("score") or 0)), reverse=True)
    with _SEARCH_LOCK:
        _SEARCH_CACHE[key] = (now, artists)
    return {"query": q, "artists": artists[:limit], "cached": False}


# --- Discover v5: charts, remixes, mixes, previews -------------------------------------------
CHARTS_CACHE_PATH = os.path.join(STATE_DIR, "charts_cache.json")
CHARTS_TTL = float(os.environ.get("CHARTS_TTL", str(6 * 3600)))
CHARTS_PLAYLIST_TTL = float(os.environ.get("CHARTS_PLAYLIST_TTL", str(7 * 86400)))
MIXLANE_URL = os.environ.get("MIXLANE_URL", "").rstrip("/")
MIXLANE_TOKEN = os.environ.get("MIXLANE_TOKEN", "").strip()
BROWSERFETCH_URL = os.environ.get("BROWSERFETCH_URL", "").rstrip("/")
BROWSERFETCH_TOKEN = os.environ.get("BROWSERFETCH_TOKEN", "").strip()
_CHARTS_LOCK = threading.Lock()
_CHARTS_CACHE: dict[str, dict] = {}
_CHARTS_LOADED = [False]

CHART_GENRES: dict[str, dict] = {
    "all": {"label": "Global Top", "kind": "chart", "id": 0},
    "pop": {"label": "Pop", "kind": "chart", "id": 132},
    "rap": {"label": "Rap / Hip-Hop", "kind": "chart", "id": 116},
    "rock": {"label": "Rock", "kind": "chart", "id": 152},
    "dance": {"label": "Dance", "kind": "chart", "id": 113},
    "electro": {"label": "Electro", "kind": "chart", "id": 106},
    "rnb": {"label": "R&B", "kind": "chart", "id": 165},
    "alternative": {"label": "Alternative", "kind": "chart", "id": 85},
    "jazz": {"label": "Jazz", "kind": "chart", "id": 129},
    "metal": {"label": "Metal", "kind": "chart", "id": 464},
    "soul": {"label": "Soul & Funk", "kind": "chart", "id": 169},
    "blues": {"label": "Blues", "kind": "chart", "id": 153},
    "folk": {"label": "Folk", "kind": "chart", "id": 466},
    "reggae": {"label": "Reggae", "kind": "chart", "id": 144},
    "classical": {"label": "Classical", "kind": "chart", "id": 98},
    "latin": {"label": "Latin", "kind": "chart", "id": 197},
    "hardstyle": {"label": "Hardstyle", "kind": "playlist", "query": "hardstyle top 100"},
    "trance": {"label": "Trance", "kind": "playlist", "query": "trance top 100"},
    "techno": {"label": "Techno", "kind": "playlist", "query": "techno top 100"},
    "tech-house": {"label": "Tech House", "kind": "playlist", "query": "tech house top 100"},
    "house": {"label": "House", "kind": "playlist", "query": "house top 100"},
    "drum-and-bass": {"label": "Drum & Bass", "kind": "playlist", "query": "drum and bass top 100"},
    "dubstep": {"label": "Dubstep", "kind": "playlist", "query": "dubstep top 100"},
    "hardcore": {"label": "Hardcore", "kind": "playlist", "query": "hardcore top 100"},
    "spotify-global": {"label": "Spotify Global", "kind": "kworb",
                       "url": "https://kworb.net/spotify/country/global_daily.html"},
    "spotify-global-weekly": {"label": "Spotify Global Weekly", "kind": "kworb",
                              "url": "https://kworb.net/spotify/country/global_weekly.html"},
    "spotify-finland": {"label": "Spotify Finland", "kind": "kworb",
                        "url": "https://kworb.net/spotify/country/fi_daily.html"},
    "spotify-finland-weekly": {"label": "Spotify Finland Weekly", "kind": "kworb",
                               "url": "https://kworb.net/spotify/country/fi_weekly.html"},
    "traxsource-top": {"label": "Traxsource Top 100", "kind": "traxsource",
                       "url": "https://www.traxsource.com/top/tracks"},
    "traxsource-preorders": {"label": "Traxsource Pre-orders", "kind": "traxsource",
                             "url": "https://www.traxsource.com/top/preorder-tracks"},
    "beatport-top": {"label": "Beatport Top 100", "kind": "beatport",
                     "url": "https://www.beatport.com/top-100"},
    "beatport-releases-top": {"label": "Beatport Top 100 Releases", "kind": "beatport-releases",
                              "url": "https://www.beatport.com/top-100-releases"},
    "beatport-hype": {"label": "Beatport Hype Top 100", "kind": "beatport",
                      "url": "https://www.beatport.com/hype-100"},
    "beatport-hard-dance": {"label": "Beatport Hard Dance / Hardcore", "kind": "beatport",
                            "url": "https://www.beatport.com/genre/hard-dance-hardcore-neo-rave/8/top-100"},
    "beatport-hard-techno": {"label": "Beatport Hard Techno", "kind": "beatport",
                             "url": "https://www.beatport.com/genre/hard-techno/2/top-100"},
    "beatport-trance": {"label": "Beatport Trance", "kind": "beatport",
                        "url": "https://www.beatport.com/genre/trance-main-floor/7/top-100"},
    "beatport-techno": {"label": "Beatport Techno", "kind": "beatport",
                        "url": "https://www.beatport.com/genre/techno-peak-time-driving/6/top-100"},
    "beatport-tech-house": {"label": "Beatport Tech House", "kind": "beatport",
                            "url": "https://www.beatport.com/genre/tech-house/11/top-100"},
    "beatport-house": {"label": "Beatport House", "kind": "beatport",
                       "url": "https://www.beatport.com/genre/house/5/top-100"},
    "beatport-drum-bass": {"label": "Beatport Drum & Bass", "kind": "beatport",
                           "url": "https://www.beatport.com/genre/drum-bass/1/top-100"},
    "beatport-dubstep": {"label": "Beatport Dubstep", "kind": "beatport",
                         "url": "https://www.beatport.com/genre/dubstep/18/top-100"},
    "beatport-psy-trance": {"label": "Beatport Psy-Trance", "kind": "beatport",
                            "url": "https://www.beatport.com/genre/psy-trance/13/top-100"},
    "beatport-melodic": {"label": "Beatport Melodic House & Techno", "kind": "beatport",
                         "url": "https://www.beatport.com/genre/melodic-house-techno/90/top-100"},
}
_KW_DEEZER_PACE = threading.Lock()
_KW_DEEZER_LAST = [0.0]

_REMIX_WORDS = re.compile(
    r"\b(remix|rmx|re-?mix|extended|edit|vip|bootleg|rework|dub|club|flip|refix|mashup)\b", re.I)


def _charts_cache_load() -> None:
    if _CHARTS_LOADED[0]:
        return
    _CHARTS_LOADED[0] = True
    raw = _load(CHARTS_CACHE_PATH, {})
    if isinstance(raw, dict):
        for key, entry in raw.items():
            if isinstance(entry, dict):
                _CHARTS_CACHE[str(key)] = entry


def _charts_cache_save() -> None:
    try:
        with _CHARTS_LOCK:
            _save(CHARTS_CACHE_PATH, dict(_CHARTS_CACHE))
    except OSError as exc:
        log.warning("could not persist the charts cache: %s", exc)


def _deezer_chart_track(item: dict) -> dict | None:
    if not isinstance(item, dict):
        return None
    title = str(item.get("title") or item.get("title_short") or "").strip()
    if not title:
        return None
    artist = item.get("artist") if isinstance(item.get("artist"), dict) else {}
    album = item.get("album") if isinstance(item.get("album"), dict) else {}
    return {
        "title": title,
        "artist": str(artist.get("name") or ""),
        "album": str(album.get("title") or ""),
        "cover": str(album.get("cover_medium") or ""),
        "preview": str(item.get("preview") or ""),
        "durationMs": int(item.get("duration") or 0) * 1000,
        "deezerId": str(item.get("id") or ""),
    }


def _chart_playlist_for(genre: str, spec: dict, force: bool = False) -> dict:
    """Find (and cache) the best Deezer playlist for '<genre> top 100'."""
    key = f"playlist:{genre}"
    now = time.time()
    with _CHARTS_LOCK:
        _charts_cache_load()
        hit = _CHARTS_CACHE.get(key)
    if not force and isinstance(hit, dict) and now - float(hit.get("at") or 0) < CHARTS_PLAYLIST_TTL and hit.get("id"):
        return hit
    query = str(spec.get("query") or f"{genre} top 100")
    payload = _deezer_get("/search/playlist?q=" + urllib.parse.quote(query) + "&limit=10")
    words = [w for w in norm_title(query).split() if w not in ("top", "100")]
    best = None
    best_score = -1
    for pl in payload.get("data") or []:
        if not isinstance(pl, dict) or not pl.get("id"):
            continue
        title_n = norm_title(str(pl.get("title") or ""))
        if not all(w in title_n for w in words):
            continue
        nb = int(pl.get("nb_tracks") or 0)
        if nb < 40:
            continue
        score = (100 - abs(nb - 100)) + (20 if "top" in title_n and "100" in title_n else 0)
        if score <= best_score:
            continue
        try:
            probe = _deezer_get(f"/playlist/{pl['id']}/tracks?limit=3")
        except Exception:  # noqa: BLE001
            continue
        if not any(str(x.get("preview") or "").strip() for x in (probe.get("data") or [])
                   if isinstance(x, dict)):
            continue  # a playlist without preview URLs is useless for the preview feature
        best_score = score
        best = {"at": now, "id": str(pl["id"]), "title": str(pl.get("title") or "").replace("\n", " "),
                "nbTracks": nb}
    if not best:
        raise BridgeError(f"no Deezer Top-100 playlist found for {genre!r}")
    with _CHARTS_LOCK:
        _CHARTS_CACHE[key] = best
    _charts_cache_save()
    return best


def _owned_titles_for_artist(artist: str) -> dict[str, str]:
    if not artist:
        return {}
    try:
        return _navidrome_artist_track_titles(artist, None)
    except Exception:  # noqa: BLE001 - ownership is best-effort on charts
        return {}


def _deezer_paced(path: str) -> dict:
    """Deezer GET paced across threads (0.14 s spacing = 35.7 req / 5 s, under the 50/5 s quota)."""
    with _KW_DEEZER_PACE:
        wait = max(0.0, _KW_DEEZER_LAST[0] + 0.14 - time.time())
        _KW_DEEZER_LAST[0] = time.time() + wait
    if wait > 0:
        time.sleep(wait)
    return _deezer_get(path)


def _enrich_previews(rows: list[dict], max_calls: int = 60) -> bool:
    """Fill missing preview URLs via /track/<id> (bounded, concurrent, paced). Returns True if any filled."""
    missing = [r for r in rows if not r.get("preview") and r.get("deezerId")][:max_calls]
    if not missing:
        return False
    from concurrent.futures import ThreadPoolExecutor
    filled = [0]

    def _one(row: dict) -> None:
        try:
            det = _deezer_paced(f"/track/{row['deezerId']}")
            pv = str(det.get("preview") or "")
            if pv:
                row["preview"] = pv
                filled[0] += 1
        except Exception:  # noqa: BLE001 - a track without preview stays previewless
            pass

    with ThreadPoolExecutor(max_workers=6) as ex:
        list(ex.map(_one, missing))
    return filled[0] > 0


def _owned_titles_many(artists: list[str]) -> dict[str, dict[str, str]]:
    """Per-artist owned track titles, fetched concurrently (Navidrome search3, 10 min cache)."""
    from concurrent.futures import ThreadPoolExecutor
    unique = sorted({a for a in artists if a})
    out: dict[str, set[str]] = {}
    if not unique:
        return out
    with ThreadPoolExecutor(max_workers=8) as ex:
        for artist, titles in zip(unique, ex.map(_owned_titles_for_artist, unique)):
            out[artist] = titles
    return out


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


def _kw_deezer_lookup(artist: str, title: str) -> dict | None:
    """One paced Deezer search for a kworb row -> album/cover/deezerId/preview."""
    try:
        q = urllib.parse.urlencode({"q": f"{artist} {title}", "limit": 1})
        payload = _deezer_paced(f"/search/track?{q}")
        data = payload.get("data") or []
        if not data:
            return None
        row = _deezer_chart_track(data[0])
        if not row:
            return None
        # Loose bidirectional containment is deliberate: chart titles carry mix/version suffixes
        # ("(Extended Mix)") Deezer titles lack. kworb rows drop on no-match (Spotify has 100s of
        # candidates and the preview is the point); Traxsource/Beatport rows are kept even
        # unmatched (the chart itself is the value; they still show label/date/sourceUrl).
        nt = norm_title(row["title"])
        want = norm_title(title)
        if want not in nt and nt not in want:
            return None
        return row
    except Exception:  # noqa: BLE001
        return None


_PREVIEW_LOCK = threading.Lock()
_PREVIEW_CALLS: list[float] = []


def library_preview_url(song_id: str, base_url: str | None = None) -> dict:
    """GET /libpreview?id= — Navidrome stream URL (mp3, 64 kbps) for a 30 s own-library preview.
    base_url lets the caller advertise the LAN address the client used (NAVIDROME_URL is
    127.0.0.1 inside the bridge container, which a remote player cannot reach)."""
    song_id = (song_id or "").strip()
    if not re.fullmatch(r"[A-Za-z0-9_-]{4,64}", song_id):
        raise BridgeError(f"{song_id!r} is not a song id")
    if not (NAVIDROME_USER and NAVIDROME_PASS):
        raise BridgeError("NAVIDROME_USER / NAVIDROME_PASS are not set")
    salt = secrets.token_hex(8)
    digest = hashlib.md5((NAVIDROME_PASS + salt).encode(), usedforsecurity=False)
    query = urllib.parse.urlencode({
        "u": NAVIDROME_USER, "t": digest.hexdigest(), "s": salt, "v": "1.16.1",
        "c": "navidrome-lidarr-bridge", "f": "json", "id": song_id,
        "format": "mp3", "maxBitRate": "64",
    })
    return {"id": song_id, "url": f"{(base_url or NAVIDROME_URL).rstrip('/')}/rest/stream?{query}"}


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
        raise BridgeError(f"browserfetch unreachable ({BROWSERFETCH_URL}): {exc}")
    html = str(payload.get("html") or "")
    if not html:
        raise BridgeError(f"browserfetch: {payload.get('error') or 'empty page'}")
    return html


def _strip_tags(s: str) -> str:
    return html.unescape(re.sub(r"\s+", " ", re.sub(r"<[^>]+>", " ", s or "")).strip())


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


def _beatport_tracks(html_text: str, limit: int) -> list[dict]:
    """Parse Beatport Top-100 rendered DOM (track anchors + artist/label anchors per row)."""
    matches = list(_BP_TRACK_RE.finditer(html_text))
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
            "trackId": tid,
            "sourceUrl": f"https://www.beatport.com/track/{slug}/{tid}",
        })
        if len(out) >= limit:
            break
    return out


_HISTORY_FILE = os.path.join(STATE_DIR, "chart_history.json")
_HISTORY_DAYS = 30
_HISTORY_LOCK = threading.Lock()
SNAPSHOT_GENRES = ["beatport-top", "beatport-hype", "beatport-hard-dance", "beatport-house",
                   "beatport-techno", "beatport-trance", "beatport-tech-house",
                   "beatport-drum-bass", "beatport-releases-top", "traxsource-top",
                   "traxsource-preorders", "spotify-global", "spotify-finland"]
SNAPSHOT_HOUR, SNAPSHOT_MINUTE = 5, 30


_HISTORY_MEM: list = [None, {"snapshots": {}}]  # [mtime, data]


def _history_load() -> dict:
    try:
        mtime = os.path.getmtime(_HISTORY_FILE)
    except OSError:
        return {"snapshots": {}}
    if _HISTORY_MEM[0] != mtime:
        try:
            with open(_HISTORY_FILE, encoding="utf-8") as fh:
                _HISTORY_MEM[1] = json.load(fh)
            _HISTORY_MEM[0] = mtime
        except Exception:  # noqa: BLE001
            return {"snapshots": {}}
    return _HISTORY_MEM[1]


def _history_save(data: dict) -> None:
    tmp = _HISTORY_FILE + ".tmp"
    with open(tmp, "w", encoding="utf-8") as fh:
        json.dump(data, fh, separators=(",", ":"))
    os.replace(tmp, _HISTORY_FILE)
    try:
        _HISTORY_MEM[0] = os.path.getmtime(_HISTORY_FILE)
        _HISTORY_MEM[1] = data
    except OSError:
        pass


def _record_snapshot(genre: str, source: str, items: list[dict]) -> None:
    """Store today's rank list for a genre (once per day; later refreshes update the same day)."""
    if not items:
        return
    day = time.strftime("%Y-%m-%d", time.localtime())
    rows = [{"rank": int(it.get("rank") or i + 1), "title": str(it.get("title") or ""),
             "artist": str(it.get("artist") or ""), "label": str(it.get("album") or it.get("label") or ""),
             "deezerId": str(it.get("deezerId") or ""), "songId": str(it.get("songId") or ""),
             "owned": bool(it.get("owned")), "cover": str(it.get("cover") or "")}
            for i, it in enumerate(items)]
    with _HISTORY_LOCK:
        try:
            data = _history_load()
            snaps = data.setdefault("snapshots", {})
            existing = ((snaps.get(day) or {}).get(genre) or {}).get("rows")
            if existing == rows:
                return  # identical to what is stored: no rewrite (cached visits are free)
            if existing and len(existing) > len(rows):
                # a 50-row UI fetch must never shrink the nightly 100-row record (phantom "new")
                rows = [r for r in existing]
                # keep the newer rows' rank updates where the keys overlap? no: existing rows win
                return
            snaps.setdefault(day, {})[genre] = {"at": int(time.time()), "source": source,
                                                "rows": rows}
            cutoff = time.strftime("%Y-%m-%d", time.localtime(time.time() - _HISTORY_DAYS * 86400))
            for d in sorted(snaps):
                if d < cutoff:
                    snaps.pop(d, None)
            _history_save(data)
        except Exception:  # noqa: BLE001 - snapshotting must never break a charts response
            log.warning("snapshot write failed for %s", genre, exc_info=True)


def _movers(genre: str, against: str | None = None) -> dict:
    spec = CHART_GENRES.get(genre)
    if not spec:
        raise BridgeError(f"unknown genre {genre!r}")
    data = _history_load().get("snapshots") or {}
    dates = sorted(d for d in data if isinstance(data.get(d), dict) and genre in data[d])
    if len(dates) < 2 and not against:
        return {"genre": genre, "label": spec["label"], "trackedDays": len(dates), "dates": dates,
                "enough": False, "message": "Tracking started " + (dates[-1] if dates else "now")
                + ": movers appear once there is a previous day to compare."}
    cur_day = dates[-1] if dates else None
    if against:
        prev_day = against if against in dates and against != cur_day else next(
            (d for d in reversed(dates) if d < (cur_day or "")), None)
    else:
        prev_day = dates[-2] if len(dates) >= 2 else None
    if not cur_day or not prev_day:
        raise BridgeError("no earlier snapshot to compare against")
    cur = data[cur_day][genre].get("rows") or []
    prev = data[prev_day][genre].get("rows") or []

    def k(r: dict) -> str:
        return f"{norm_title(str(r.get('artist') or ''))}|{norm_title(str(r.get('title') or ''))}"

    prev_rank = {k(r): int(r.get("rank") or 0) for r in prev}
    cur_keys = set()
    items = []
    for r in cur:
        key = k(r)
        cur_keys.add(key)
        now_rank = int(r.get("rank") or 0)
        old_rank = prev_rank.get(key)
        if old_rank is None:
            change = "new"
        else:
            change = old_rank - now_rank
        if change == "new" or change != 0:
            items.append({"rank": now_rank, "prevRank": old_rank, "change": change,
                          "title": r.get("title") or "", "artist": r.get("artist") or "",
                          "label": r.get("label") or "", "cover": r.get("cover") or "",
                          "deezerId": r.get("deezerId") or "", "songId": r.get("songId") or "",
                          "owned": bool(r.get("owned"))})
    items.sort(key=lambda x: (0 if x["change"] == "new" else 1,
                               -(x["change"] if isinstance(x["change"], int) else 0), x["rank"]))
    gone = sum(1 for key in prev_rank if key not in cur_keys)
    return {"genre": genre, "label": spec["label"], "date": cur_day, "against": prev_day,
            "enough": True, "trackedDays": len(dates), "new": sum(1 for x in items if x["change"] == "new"),
            "up": sum(1 for x in items if isinstance(x["change"], int) and x["change"] > 0),
            "down": sum(1 for x in items if isinstance(x["change"], int) and x["change"] < 0),
            "gone": gone, "count": len(items), "items": items}


def _history(genre: str, limit: int = 14) -> dict:
    spec = CHART_GENRES.get(genre)
    if not spec:
        raise BridgeError(f"unknown genre {genre!r}")
    data = _history_load().get("snapshots") or {}
    out = []
    for day in sorted(d for d in data if genre in data[d]):
        entry = data[day][genre]
        rows = entry.get("rows") or []
        out.append({"date": day, "count": len(rows), "at": entry.get("at"),
                    "top": [{"rank": r.get("rank"), "title": r.get("title"),
                             "artist": r.get("artist")} for r in rows[:3]]})
    return {"genre": genre, "label": spec["label"], "days": len(out), "items": out[-limit:]}


def _snapshot_loop() -> None:
    """Nightly refresh of the tracked charts so the snapshot history fills without a browser."""
    while True:
        try:
            lt = time.localtime()
            nxt = time.mktime((lt.tm_year, lt.tm_mon, lt.tm_mday, SNAPSHOT_HOUR,
                               SNAPSHOT_MINUTE, 0, 0, 0, -1))
            if nxt <= time.time():
                nxt += 86400
            time.sleep(max(60.0, nxt - time.time()))
            log.info("chart snapshot run: %d genres", len(SNAPSHOT_GENRES))
            for g in SNAPSHOT_GENRES:
                try:
                    charts(g, limit=100, refresh=True)
                except Exception as exc:  # noqa: BLE001
                    log.warning("snapshot: %s failed: %s", g, exc)
                time.sleep(3)
        except Exception:  # noqa: BLE001
            log.warning("snapshot loop error", exc_info=True)
            time.sleep(300)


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
                    "sourceUrl": f"https://www.beatport.com/release/{slug}/{rid}"})
        if len(out) >= limit:
            break
    return out


def charts(genre: str, limit: int = 50, refresh: bool = False) -> dict:
    genre = (genre or "all").strip().lower()
    if genre not in CHART_GENRES:
        raise BridgeError(f"unknown genre {genre!r} (known: {', '.join(sorted(CHART_GENRES))})")
    spec = CHART_GENRES[genre]
    limit = max(1, min(int(limit or 50), 100))
    now = time.time()
    key = f"tracks:{genre}:{limit}"
    with _CHARTS_LOCK:
        _charts_cache_load()
        hit = _CHARTS_CACHE.get(key)
    fresh = isinstance(hit, dict) and not refresh and now - float(hit.get("at") or 0) < CHARTS_TTL
    playlist = None
    if fresh:
        raw_items = list(hit.get("raw") or [])
        source = hit.get("source")
        if any(not r.get("preview") for r in raw_items) and _enrich_previews(raw_items, max_calls=10):
            with _CHARTS_LOCK:
                if key in _CHARTS_CACHE:
                    _CHARTS_CACHE[key]["raw"] = list(raw_items)
            _charts_cache_save()
    else:
        if spec["kind"] == "beatport-releases":
            html_text = _bf_fetch(str(spec["url"]))
            rels = _beatport_releases(html_text, limit)
            if not rels:
                raise BridgeError(f"Beatport returned no releases for {genre!r}")
            raw_items = rels
            source = "beatport-releases"
            with _CHARTS_LOCK:
                _CHARTS_CACHE[key] = {"at": now, "raw": raw_items, "source": source,
                                      "playlist": None}
            _charts_cache_save()
        elif spec["kind"] == "beatport":
            html_text = _bf_fetch(str(spec["url"]))
            bp_rows = _beatport_tracks(html_text, limit)
            if not bp_rows:
                raise BridgeError(f"Beatport returned no rows for {genre!r}")
            from concurrent.futures import ThreadPoolExecutor
            with ThreadPoolExecutor(max_workers=4) as ex:
                lookups = list(ex.map(lambda r: _kw_deezer_lookup(r["artist"], r["title"]), bp_rows))
            enriched = []
            for bp, dz in zip(bp_rows, lookups):
                row = {**bp}
                if dz:
                    row.update({"cover": dz.get("cover"), "deezerId": dz.get("deezerId"),
                                "preview": dz.get("preview")})
                enriched.append(row)
            raw_items = enriched
            source = "beatport"
            with _CHARTS_LOCK:
                _CHARTS_CACHE[key] = {"at": now, "raw": raw_items, "source": source,
                                      "playlist": None}
            _charts_cache_save()
        elif spec["kind"] == "traxsource":
            html_text = _bf_fetch(str(spec["url"]))
            tx_rows = _traxsource_tracks(html_text, limit)
            if not tx_rows:
                raise BridgeError(f"Traxsource returned no rows for {genre!r}")
            from concurrent.futures import ThreadPoolExecutor
            with ThreadPoolExecutor(max_workers=4) as ex:
                lookups = list(ex.map(lambda r: _kw_deezer_lookup(r["artist"], r["title"]), tx_rows))
            enriched = []
            for tx, dz in zip(tx_rows, lookups):
                row = {**tx}
                if dz:
                    row.update({"cover": dz.get("cover") or row.get("cover"),
                                "deezerId": dz.get("deezerId"),
                                "preview": dz.get("preview"),
                                "album": row.get("album") or dz.get("album")})
                enriched.append(row)
            raw_items = enriched
            source = "traxsource"
            with _CHARTS_LOCK:
                _CHARTS_CACHE[key] = {"at": now, "raw": raw_items, "source": source,
                                      "playlist": None}
            _charts_cache_save()
        elif spec["kind"] == "kworb":
            kw_rows = _kworb_tracks(str(spec["url"]), limit)
            if not kw_rows:
                raise BridgeError(f"kworb returned no rows for {genre!r}")
            from concurrent.futures import ThreadPoolExecutor
            enriched = []
            with ThreadPoolExecutor(max_workers=4) as ex:
                lookups = list(ex.map(lambda r: _kw_deezer_lookup(r["artist"], r["title"]), kw_rows))
            for kw, dz in zip(kw_rows, lookups):
                if not dz:
                    continue  # no Deezer match -> no preview, skip the row (keeps the list useful)
                enriched.append({**dz, "rank": kw.get("rank") or len(enriched) + 1,
                                 "streams": kw.get("streams", 0)})
            raw_items = enriched
            if not raw_items:
                raise BridgeError(f"kworb rows for {genre!r} matched nothing on Deezer")
            source = "kworb-spotify"
            with _CHARTS_LOCK:
                _CHARTS_CACHE[key] = {"at": now, "raw": raw_items, "source": source,
                                      "playlist": None}
            _charts_cache_save()
        elif spec["kind"] == "chart":
            payload = _deezer_get(f"/chart/{spec['id']}/tracks?limit={limit}")
            source = "deezer-chart"
        else:
            payload = {}
            last_exc: Exception | None = None
            for attempt in (0, 1):
                try:
                    playlist = _chart_playlist_for(genre, spec, force=(attempt == 1))
                    payload = _deezer_get(f"/playlist/{playlist['id']}/tracks?limit={limit}")
                    if payload.get("data"):
                        break
                    raise BridgeError("playlist has no tracks")
                except Exception as exc:  # noqa: BLE001
                    last_exc = exc
                    # a dead/rotated cached playlist must not brick the genre for 7 days
                    log.warning("charts: playlist for %s failed (%s) - picking another", genre, exc)
                    with _CHARTS_LOCK:
                        _CHARTS_CACHE.pop(f"playlist:{genre}", None)
            else:
                raise BridgeError(f"no usable Deezer playlist for {genre!r}: {last_exc}")
            source = "deezer-playlist"
        if spec["kind"] not in ("kworb", "traxsource", "beatport", "beatport-releases"):
            raw_items = [x for x in (_deezer_chart_track(it) for it in payload.get("data") or []) if x]
            if not raw_items:
                raise BridgeError(f"Deezer returned no tracks for {genre!r}")
            _enrich_previews(raw_items)
            with _CHARTS_LOCK:
                _CHARTS_CACHE[key] = {"at": now, "raw": raw_items, "source": source,
                                      "playlist": playlist}
            _charts_cache_save()
    owned_map = _owned_titles_many([str(r.get("artist") or "") for r in raw_items[:limit]])
    items = []
    for idx, row in enumerate(raw_items[:limit], 1):
        owned_titles = owned_map.get(str(row.get("artist") or ""), {})
        nt = norm_title(str(row.get("title") or ""))
        plain_set = _owned_plain_set(str(row.get("artist") or ""), owned_titles)
        owned_exact = _remix_plain(str(row.get("title") or "")) in plain_set
        item = {**row, "rank": row.get("rank") or idx, "owned": owned_exact}
        if owned_exact and nt in owned_titles and owned_titles.get(nt):
            item["songId"] = owned_titles[nt]
        items.append(item)
    with _CHARTS_LOCK:
        entry = _CHARTS_CACHE.get(key) or {}
        at = int(entry.get("at") or 0)
        pl = entry.get("playlist")
    # snapshot budget is fixed at 100 rows regardless of the caller's limit (the nightly loop
    # records 100; a 50-row UI fetch must not shrink the day and create phantom "new" entries)
    snap_src = raw_items[:100]
    owned_all = owned_map if len(snap_src) <= limit else _owned_titles_many(
        [str(r.get("artist") or "") for r in snap_src])
    snap_rows = []
    for idx, row in enumerate(snap_src, 1):
        nt = norm_title(str(row.get("title") or ""))
        ot = owned_all.get(str(row.get("artist") or ""), {})
        owned_exact_s = _remix_plain(str(row.get("title") or "")) in _owned_plain_set(
            str(row.get("artist") or ""), ot)
        entry = {**row, "rank": row.get("rank") or idx, "owned": owned_exact_s}
        if owned_exact_s and nt in ot and ot.get(nt):
            entry["songId"] = ot[nt]
        snap_rows.append(entry)
    _record_snapshot(genre, source, snap_rows)
    return {"genre": genre, "label": spec["label"], "source": source, "playlist": pl,
            "items": items, "count": len(items), "cached": fresh, "generatedAt": at}


# --- /remixes v2: MusicBrainz recording search + artist aliases ---------------------------
ARTIST_ALIAS_PATH = os.path.join(STATE_DIR, "artist_alias_cache.json")
ARTIST_ALIAS_TTL = float(os.environ.get("ARTIST_ALIAS_TTL", str(7 * 86400)))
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


def _itunes_remixes(title: str, artist: str, limit: int,
                    aliases: set[str] | None = None) -> list[dict]:
    aliases = aliases or {norm_title(artist)}
    term = f"{title} {artist} remix".strip()
    url = "https://itunes.apple.com/search?" + urllib.parse.urlencode(
        {"term": term, "entity": "song", "limit": str(min(max(limit * 4, 25), 50))})
    req = urllib.request.Request(url, headers={"User-Agent": DISCOVER_UA})
    with urllib.request.urlopen(req, timeout=25) as resp:
        payload = json.loads(resp.read().decode() or "{}")
    base = norm_title(title)
    out = []
    for it in payload.get("results") or []:
        if not isinstance(it, dict):
            continue
        name = str(it.get("trackName") or "").strip()
        art = str(it.get("artistName") or "").strip()
        norm_n = norm_title(name)
        plain_n = _remix_plain(name)
        if not name or plain_n == _remix_plain(title):
            continue
        if base not in plain_n and not (len(base) > 8 and base[: max(8, len(base) // 2)] in plain_n):
            continue
        if not _REMIX_WORDS.search(name):
            continue
        if artist and not _alias_accept(art, aliases, name):
            continue
        out.append({"title": name, "artist": art, "album": str(it.get("collectionName") or ""),
                    "cover": str(it.get("artworkUrl100") or "").replace("100x100bb", "300x300bb"),
                    "preview": str(it.get("previewUrl") or ""),
                    "durationMs": int(it.get("trackTimeMillis") or 0), "deezerId": "",
                    "source": "itunes"})
    return out


def _owned_plain_set(artist: str, owned_map: dict | None = None) -> set[str]:
    """Bracket-preserving owned keys for an artist (chart / search rows).

    `owned_map` is the norm_title -> id map already computed for a batch; when it is given we still
    read the raw titles from the cache that populating it filled in, so the caller pays nothing.
    """
    if not artist:
        return set()
    try:
        _owned_remix_plain(artist)   # warms _LIBRAW via _navidrome_artist_track_titles
    except Exception:  # noqa: BLE001
        pass
    artist_id = _owned_artist_id(artist, None)
    key = f"id:{artist_id}" if artist_id else f"name:{(artist or '').strip().lower()}"
    with _LIBTRACK_LOCK:
        hit = _LIBRAW.get(key)
    if not hit:
        return set()
    return {_remix_plain(t) for t in hit[1]}


# A bracketed YouTube variant note, or a remix word right after the requested song.
_MIXLANE_BRACKET = re.compile(r"[(\[].*?[)\]]")
_MIXLANE_VARIANT_WORD = re.compile(
    r"\b(remix|rmx|re-?mix|extended|edit|vip|bootleg|rework|dub|club|flip|"
    r"refix|mashup|mix(?:es)?|version|non-?stop|hour|loop|vocal|instrumental|radio|original|long)\b", re.I)
_MIXLANE_JUNK = re.compile(
    r"\b(how to|tutorial|lesson|reaction|review|making of|behind the scenes)\b", re.I)


def _mixlane_remixes(title: str, artist: str, limit: int,
                     aliases: set[str] | None = None) -> list[dict]:
    """Third remix source: yt-dlp search through the host mixlane service.

    mixlane's /search only returns long-form videos (its 600 s floor), so this is a
    best-effort source for extended/one-hour/loop variants of the exact song; every hit
    is checked against the same strict title/artist rules as iTunes and Deezer.
    """
    queries = []
    if artist:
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
            payload = _mixlane_call("/search", {"q": q, "limit": 25, "minSec": 30})
        except Exception as exc:  # noqa: BLE001 - a dead mixlane must not fail /remixes
            log.warning("mixlane remix search failed for %r: %s", q, exc)
            continue
        for it in payload.get("items") or []:
            if not isinstance(it, dict):
                continue
            raw = str(it.get("title") or "").strip()
            if not raw or _MIXLANE_JUNK.search(raw):
                continue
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
                        "source": "mixlane"})
            if len(out) >= limit:
                return out
    return out


def _owned_remix_plain(artist: str) -> set[str]:
    """Library titles for this artist, bracket-preserving (`_remix_plain`), for /remixes ownership.

    norm_title() strips "(PvD's E-Werk Club Mix)" so every remix of an owned song looked owned.
    """
    if not artist:
        return set()
    try:
        _navidrome_artist_track_titles(artist, None)   # populates the raw cache as a side effect
    except Exception:  # noqa: BLE001
        pass
    artist_id = _owned_artist_id(artist, None)
    key = f"id:{artist_id}" if artist_id else f"name:{(artist or '').strip().lower()}"
    with _LIBTRACK_LOCK:
        hit = _LIBRAW.get(key)
    if not hit:
        return set()
    return {_remix_plain(t) for t in hit[1]}


_REMIX_CACHE: dict[tuple[str, str, int], tuple[float, dict]] = {}
_REMIX_TTL = float(os.environ.get("REMIX_TTL", "3600"))


def remixes(title: str, artist: str = "", limit: int = 25, force: bool = False) -> dict:
    """Remix variants from four sources: iTunes, Deezer, MusicBrainz recordings, mixlane.

    Every row keeps `source`; the response carries a per-source count map. Ranking: owned
    first, then rows with a playable preview (iTunes/Deezer), then musicbrainz, then mixlane.
    A dead source is skipped with a zero in the map, never a failed route.
    """
    title = (title or "").strip()
    artist = (artist or "").strip()
    if not title:
        raise BridgeError("missing 'title'")
    limit = max(1, min(int(limit or 25), 25))
    key = (title.lower(), artist.lower(), limit)
    now = time.time()
    hit = _REMIX_CACHE.get(key)
    dbkey = _db_limited_key(f"{norm_title(title)}|{norm_title(artist)}", limit)
    label = _db_label(title=title, artist=artist, limit=limit)
    if hit and not force and now - hit[0] < _REMIX_TTL:
        _db_hit("remixes", dbkey)
        return {**hit[1], "cached": True}
    if not force:
        stale = _db_stale("remixes", dbkey, label)
        if stale is not None:
            return stale
    aliases = _artist_aliases(artist)
    sources = {"musicbrainz": 0, "itunes": 0, "deezer": 0, "mixlane": 0}
    buckets: dict[str, list[dict]] = {k: [] for k in sources}

    def _collect(name: str, fn) -> None:
        try:
            buckets[name] = list(fn())
        except Exception as exc:  # noqa: BLE001 - one dead source never fails the route
            log.warning("%s remix source failed for %r: %s", name, title, exc)

    _collect("itunes", lambda: _itunes_remixes(title, artist, limit, aliases))

    def _deezer_rows() -> list[dict]:
        rows: list[dict] = []
        queries = []
        if artist:
            queries.append(f"{title} {artist} remix")
        queries.append(f"{title} remix")
        base = norm_title(title)
        for q in queries:
            try:
                payload = _deezer_get("/search/track?q=" + urllib.parse.quote(q)
                                      + f"&limit={max(limit * 3, 25)}")
            except Exception:  # noqa: BLE001 - the second query may still answer
                continue
            for item in payload.get("data") or []:
                row = _deezer_chart_track(item)
                if not row:
                    continue
                plain_t = _remix_plain(row["title"])
                if plain_t == _remix_plain(title):
                    continue
                if base not in plain_t and not (len(base) > 8 and base[: max(8, len(base) // 2)] in plain_t):
                    continue
                if not _REMIX_WORDS.search(row["title"]):
                    continue
                if artist and not _alias_accept(row.get("artist") or "", aliases, row["title"]):
                    continue
                rows.append({**row, "source": "deezer"})
        return rows

    _collect("deezer", _deezer_rows)
    _collect("musicbrainz", lambda: _mb_recording_remixes(title, artist, limit, aliases)
             if artist else [])
    _collect("mixlane", lambda: _mixlane_remixes(title, artist, limit, aliases))

    priority = {"itunes": 0, "deezer": 0, "musicbrainz": 1, "mixlane": 2}
    ranked: list[dict] = []
    for name in ("itunes", "deezer", "musicbrainz", "mixlane"):
        ranked.extend(row for row in buckets[name] if isinstance(row, dict))
    # Ownership for a REMIX compares the full recording name (norm_title strips the bracket).
    for row in ranked:
        row["owned"] = _remix_plain(row.get("title") or "") in _owned_remix_plain(row.get("artist") or "")
    ranked.sort(key=lambda r: (0 if r.get("owned") else 1,
                               0 if r.get("preview") else 1,
                               priority.get(str(r.get("source") or ""), 3)))
    seen: set[str] = set()
    out: list[dict] = []
    for row in ranked:
        if len(out) >= limit:
            break
        src = str(row.get("source") or "")
        dkey = (f"{_remix_plain(row.get('title') or '')}|"
                f"{_remix_artist_key(row.get('artist') or '', aliases, artist)}")
        if dkey in seen:
            continue
        seen.add(dkey)
        out.append(row)
        if src in sources:
            sources[src] += 1
    result = {"title": title, "artist": artist, "items": out, "count": len(out),
              "sources": sources, "cached": False}
    if out:
        _REMIX_CACHE[key] = (now, result)
        if len(_REMIX_CACHE) > 120:
            for k, _ in sorted(_REMIX_CACHE.items(), key=lambda kv: kv[1][0])[:len(_REMIX_CACHE) - 120]:
                _REMIX_CACHE.pop(k, None)
        _db_store("remixes", dbkey, label, result)
        _db_hit("remixes", dbkey)
    return result


_MIXCLOUD_CACHE: dict[tuple[str, int], tuple[float, dict]] = {}
_MIXCLOUD_TTL = 600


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
        raise BridgeError(f"mixes lane unreachable ({MIXLANE_URL}): {exc}")
    if not isinstance(payload, dict):
        raise BridgeError("mixes lane: unexpected response")
    return payload


def mix_meta(video_id: str) -> dict:
    """GET /mix-meta?id= — one mix's real metadata (the search payload has no upload date)."""
    video_id = (video_id or "").strip()
    if not video_id:
        raise BridgeError("missing 'id'")
    return _mixlane_call("/meta", {"id": video_id})


def mix_fetch(video_id: str) -> dict:
    """POST /mix-fetch — download one mix's audio into the Navidrome mixes folder."""
    video_id = (video_id or "").strip()
    if not video_id:
        raise BridgeError("missing 'id'")
    return _mixlane_call("/fetch", {"id": video_id}, method="POST")


def mix_job(video_id: str) -> dict:
    """GET /mix-job?id= — state of a mix download."""
    video_id = (video_id or "").strip()
    if not video_id:
        raise BridgeError("missing 'id'")
    return _mixlane_call("/job", {"id": video_id})


_LIBMIX_CACHE: dict[str, tuple[float, list[dict]]] = {}
_LIBMIX_TTL = 600
MIX_GENRE_HINTS = ("dj mix", "dj-mix", "mix", "set", "radio show", "podcast")


# --- /lib-mixes scoop: find DJ sets we already own (2026-12-19) -----------------------
_LIBMIX_NAME_RULES = re.compile(
    r"(?i)(year\s?mix|episode|dj\s?set|live\s+(?:at|from)|essential\s+mix|"
    r"radio\s+show|podcast|\bmix\b|b2b|\bset\b)")
_LIBMIX_EXCLUDE = re.compile(r"(?i)unmixed")
# "(Original Mix)", "(Extended Mix)", "(Club Mix)" ... are SINGLE track variants, not DJ sets:
# deadmau5 "Polaris (Original Mix)" landed in the artist's DJ sets because \bmix\b matched it.
_DJMIX_WORDS = re.compile(
    r"(?i)\b(?:dj\s?mix|year\s?mix|essential\s?mix|continuous\s?mix|live\s+(?:at|from)|"
    r"b2b|radio\s+show|podcast|episode)\b")


def _strip_variant_parens(name: str) -> str:
    """Drop bracketed track-variant notes ("(Original Mix)", "(Extended Mix)") but keep a DJ
    mix note ("(Yearmix 2005)", "(Essential Mix)") so the name rules still see it."""

    def repl(m: re.Match) -> str:
        body = m.group(1)
        if _DJMIX_WORDS.search(body):
            return m.group(0)
        if re.search(r"(?i)\b(?:mix|edit|remix|version|rework|bootleg|vip)\b", body):
            return " "
        return m.group(0)

    return re.sub(r"\(([^()]*)\)", repl, name)


def _libmix_why(al: dict, full: dict, genres: str) -> str | None:
    """Rule 1 genre hint, rule 2 name pattern, rule 3 continuous-mix shape, else None."""
    if any(h in genres for h in MIX_GENRE_HINTS):
        return "genre"
    nm = str(al.get("name") or "")
    if _LIBMIX_EXCLUDE.search(nm):
        return None
    if _LIBMIX_NAME_RULES.search(_strip_variant_parens(nm)):
        return "name"
    try:
        sc = int(al.get("songCount") or 0)
        dur = int(full.get("duration") or al.get("duration") or 0)
    except (TypeError, ValueError):
        return None
    if sc <= 3 and dur >= 1800:
        return "shape"
    return None


def library_mixes(artist: str, limit: int = 10, force: bool = False) -> dict:
    """DJ sets already owned: genre hint, name pattern or continuous-mix shape."""
    artist = (artist or "").strip()
    if not artist:
        raise BridgeError("missing 'artist'")
    try:
        limit = max(1, min(int(limit or 10), 25))
    except (TypeError, ValueError):
        limit = 10
    key = artist.lower()
    now = time.time()
    with _LIBTRACK_LOCK:
        hit = _LIBMIX_CACHE.get(key)
    dbkey = _db_limited_key(norm_title(artist), limit)
    label = _db_label(artist=artist, limit=limit)
    if hit and not force and now - hit[0] < _LIBMIX_TTL:
        _db_hit("lib_mixes", dbkey)
        return {"artist": artist, "items": hit[1][:limit], "count": min(limit, len(hit[1]))}
    if not force:
        stale = _db_stale("lib_mixes", dbkey, label)
        if stale is not None:
            return stale
    try:
        body = subsonic("search3", query=artist, artistCount=5, albumCount=0, songCount=0)
    except FETCH_ERRORS as exc:
        raise BridgeError(f"Navidrome search3 failed: {exc}")
    artists = ((body.get("searchResult3") or {}).get("artist")) or []
    want = norm_title(artist)
    artist_id = next((str(a.get("id")) for a in artists if norm_title(str(a.get("name") or "")) == want), "")
    if not artist_id:
        return {"artist": artist, "items": [], "count": 0}
    try:
        ab = subsonic("getArtist", id=artist_id)
    except FETCH_ERRORS as exc:
        raise BridgeError(f"Navidrome getArtist failed: {exc}")
    albums = ((ab.get("artist") or {}).get("album")) or []
    items: list[dict] = []
    for al in albums:
        try:
            full = subsonic("getAlbum", id=str(al.get("id"))).get("album") or {}
        except Exception:  # noqa: BLE001 - one album read failing must not kill the list
            continue
        genres = " ".join(str(g.get("name") or "").lower() for g in (full.get("genres") or []))
        why = _libmix_why(al, full, genres)
        if not why:
            continue
        items.append({
            "albumId": str(al.get("id") or ""),
            "name": str(al.get("name") or ""),
            "year": al.get("year"),
            "songCount": al.get("songCount"),
            "durationSec": al.get("duration"),
            "cover": al.get("coverArt"),
            "why": why,
        })
    with _LIBTRACK_LOCK:
        _LIBMIX_CACHE[key] = (now, items)
    answer = {"artist": artist, "items": items[:limit], "count": min(limit, len(items))}
    if items:
        _db_store("lib_mixes", dbkey, label, answer)
    return answer


def mixes(q: str, limit: int = 12, source: str = "youtube", force: bool = False) -> dict:
    """Proxy to the host mixlane service (yt-dlp ytsearch, full-length videos only)
    or keyless Mixcloud search when source=mixcloud."""
    q = (q or "").strip()
    if not q:
        raise BridgeError("missing 'q'")
    limit = max(1, min(int(limit or 12), 25))
    src = (source or "youtube").strip().lower()
    if src == "mixcloud":
        return _mixcloud_mixes(q, limit, force=force)
    dbkey = _db_limited_key(src + "|" + norm_title(q), limit)
    label = _db_label(q=q, limit=limit, source=src)
    if not force:
        stale = _db_stale("mixes", dbkey, label)
        if stale is not None:
            return stale
    _db_hit("mixes", dbkey)
    url = f"{MIXLANE_URL}/search?" + urllib.parse.urlencode({"q": q, "limit": limit})
    try:
        headers = {"User-Agent": DISCOVER_UA}
        if MIXLANE_TOKEN:
            headers["X-Mix-Token"] = MIXLANE_TOKEN
        req = urllib.request.Request(url, headers=headers)
        with urllib.request.urlopen(req, timeout=75) as resp:
            payload = json.loads(resp.read().decode() or "{}")
    except Exception as exc:  # noqa: BLE001
        raise BridgeError(f"mixes lane unreachable ({MIXLANE_URL}): {exc}")
    if not isinstance(payload, dict):
        raise BridgeError("mixes lane: unexpected response")
    payload.setdefault("query", q)
    if payload.get("items"):
        _db_store("mixes", dbkey, label, payload)
    return payload


def fresh_preview(deezer_id: str) -> dict:
    """GET /preview?deezerId= — mint a fresh signed Deezer 30 s preview URL (they expire ~15 min)."""
    deezer_id = (deezer_id or "").strip()
    if not deezer_id.isdigit():
        raise BridgeError(f"{deezer_id!r} is not a Deezer track id")
    det = _deezer_get(f"/track/{deezer_id}")
    return {"deezerId": deezer_id, "preview": str(det.get("preview") or "")}


def _queue_album_ids() -> set[int]:
    """Lidarr album ids that currently have a download in the queue (any state)."""
    try:
        q = lidarr_get("/api/v1/queue?pageSize=1000&includeAlbum=true")
    except FETCH_ERRORS:
        return set()
    recs = q.get("records") if isinstance(q, dict) else None
    out: set[int] = set()
    for r in recs or []:
        if not isinstance(r, dict):
            continue
        aid = r.get("albumId") or (r.get("album") or {}).get("id")
        if aid is not None:
            try:
                out.add(int(aid))
            except (TypeError, ValueError):
                continue
    return out


def _navidrome_artist_id_for_name(name: str) -> str | None:
    body = subsonic("search3", query=name, artistCount=10, songCount=0, albumCount=0)
    for a in (body.get("searchResult3") or {}).get("artist") or []:
        if (a.get("name") or "").strip().lower() == name.strip().lower():
            return a.get("id")
    return None


def escalate_requests() -> list[dict]:
    """Auto-escalation: individual requests Lidarr could not satisfy -> grab the discography.

    When ESCALATE_MIN_REQUESTED (default 3) or more requested albums of one artist are still
    unsatisfied ESCALATE_AFTER seconds (default 3600) after they were requested -- Lidarr holds
    no files for them and nothing for them is in its download queue -- the individual request
    entries are dropped and request_discography(nd, include_requested=True) is run: every
    missing studio album is monitored and searched in one AlbumSearch. Those albums are then
    re-recorded with source "discography". ESCALATE_COOLDOWN (default 21600 s) per artist keeps
    an artist whose discography has no usable releases from being re-searched on every pass.
    """
    asked = _load(REQUESTED_PATH, {})
    if not asked:
        return []
    cooldown = _load(ESCALATED_PATH, {})
    now = time.time()
    groups: dict[int, list[str]] = {}
    filled: dict[str, int] = {}
    for aid, meta in asked.items():
        if not isinstance(meta, dict):
            continue
        if (meta.get("source") or "") == "discography":
            # Already produced by an escalation: not a user request any more. This is what
            # gives an unsatisfiable discography a terminal state instead of re-grabbing it
            # every ESCALATE_COOLDOWN forever.
            continue
        art = meta.get("lidarrArtistId")
        if art is None:
            # Entries recorded before the metadata existed: ask Lidarr which artist holds the
            # album, and remember the answer so the lookup happens once.
            try:
                album = lidarr_get(f"/api/v1/album/{aid}")
            except FETCH_ERRORS:
                continue
            art = album.get("artistId") or (album.get("artist") or {}).get("id")
            if art is None:
                continue
            try:
                filled[str(aid)] = int(art)
            except (TypeError, ValueError):
                continue
        try:
            groups.setdefault(int(art), []).append(str(aid))
        except (TypeError, ValueError):
            continue
    if filled:
        with REQUESTED_LOCK:
            cur = _load(REQUESTED_PATH, {})
            for aid, art in filled.items():
                if isinstance(cur.get(aid), dict):
                    cur[aid]["lidarrArtistId"] = art
            _save(REQUESTED_PATH, cur)
    if not groups:
        return []
    queued = _queue_album_ids()
    escalated: list[dict] = []
    for art_id, album_ids in groups.items():
        last = cooldown.get(str(art_id))
        try:
            if last is not None and now - float(last) < ESCALATE_COOLDOWN:
                continue
        except (TypeError, ValueError):
            pass
        unsatisfied: list[str] = []
        for aid in album_ids:
            meta = asked.get(aid, {})
            try:
                if now - float(meta.get("at") or 0) < ESCALATE_AFTER:
                    continue
            except (TypeError, ValueError):
                continue
            try:
                album = lidarr_get(f"/api/v1/album/{aid}")
            except FETCH_ERRORS:
                continue
            stats = album.get("statistics") or {}
            if album.get("hasFile") or (stats.get("percentOfTracks") or 0) >= 100:
                continue
            try:
                if int(aid) in queued:
                    continue
            except (TypeError, ValueError):
                continue
            unsatisfied.append(aid)
        if len(unsatisfied) < ESCALATE_MIN_REQUESTED:
            continue
        try:
            artist = lidarr_get(f"/api/v1/artist/{art_id}")
            name = (artist.get("artistName") or "").strip()
            # MBID first: a name match can land on a different artist that shares the name, and
            # request_discography would then grab the wrong discography. Name search stays only as
            # a fallback for artists whose Navidrome entry carries no MusicBrainz id.
            artist_mbid = (artist.get("foreignArtistId") or "").strip().lower()
            match = (_owned_artist_index()["byMbid"].get(artist_mbid)
                     if _is_mbid(artist_mbid) else None)
            nd_id = match["id"] if match else (_navidrome_artist_id_for_name(name) if name else None)
        except FETCH_ERRORS as exc:
            log.warning("escalation: could not resolve artist %s: %s", art_id, exc)
            continue
        if not nd_id:
            log.warning("escalation: no Navidrome artist for %r (lidarr %s)", name, art_id)
            continue
        # No pre-drop: request_discography(include_requested=True) sees every missing album
        # anyway, and its remember_request overwrites these entries with source "discography"
        # on success (which is the drop). If it fails, the user's request entries are still
        # there and the next pass retries; nothing is erased.
        try:
            result = request_discography(nd_id, include_requested=True)
        except FETCH_ERRORS as exc:
            log.warning("escalation: discography grab failed for %r: %s", name, exc)
            continue
        cooldown = _load(ESCALATED_PATH, {})
        cooldown[str(art_id)] = now
        _save(ESCALATED_PATH, cooldown)
        entry = {"artist": name, "lidarrArtistId": art_id, "ndArtistId": nd_id,
                 "dropped": unsatisfied, "requested": result.get("count", 0),
                 "at": int(now)}
        log.info("escalated %r: %d unsatisfied requests dropped, discography grab %d albums",
                 name, len(unsatisfied), result.get("count", 0))
        escalated.append(entry)
    return escalated


def sync_loop() -> None:
    while True:
        try:
            sync()
        except Exception as exc:  # keep serving the last good list
            log.error("sync failed: %s", exc)
            with STATE.lock:
                STATE.last_error = str(exc)
        try:
            outcome = reap_stalled()
            if outcome["reaped"]:
                with STATE.lock:
                    STATE.last_reap = (f"{time.strftime('%Y-%m-%dT%H:%M:%S%z')} "
                                       f"dropped {len(outcome['reaped'])}")
        except Exception as exc:
            # A queue that cannot be read is not a reason to stop publishing the
            # artist list, which is this service's actual job.
            log.warning("could not check for stalled downloads: %s", exc)
        try:
            escalated = escalate_requests()
            if escalated:
                log.info("escalation check: %d artist(s) escalated", len(escalated))
        except Exception as exc:
            log.warning("escalation check failed: %s", exc)
        time.sleep(REFRESH_SECONDS)


# --- TRACKLANE ROUTE (single songs, additive 2026-12-18) ------------------------------
# The ss lane lives on its own service (tracklane, default :8688). These few lines
# forward POST /track and GET /track/<job> to it so the Feishin fork and the Navidrome
# panel can request one song with the same base URL they already use for albums.
# Env: TRACKLANE_URL (e.g. http://tracklane:8688), TRACKLANE_TOKEN (tracklane's
# TRACK_TOKEN). No Lidarr involvement: a track request never becomes an album.
TRACKLANE_URL = os.environ.get("TRACKLANE_URL", "").rstrip("/")
TRACKLANE_TOKEN = os.environ.get("TRACKLANE_TOKEN", "").strip()
# ONLY the fields the form renders. Nothing else: `candidates`/`responses`/`format` were in the
# first allowlist and dropped - a candidates list is exactly where a peer username would live if
# tracklane ever returned one (the audit: "prove the values, or narrow the list").
TRACK_JOB_FIELDS = frozenset({"id", "artist", "title", "status", "error", "already", "path"})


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
        return 502, {"error": f"tracklane unreachable: {type(exc).__name__}: {exc}"}


class Handler(BaseHTTPRequestHandler):
    protocol_version = "HTTP/1.1"
    # Without this an idle keep-alive connection pins a thread forever.
    timeout = 30

    def _send(self, body: bytes, content_type: str, status: int = 200) -> None:
        self.send_response(status)
        self.send_header("Content-Type", content_type)
        self.send_header("Content-Length", str(len(body)))
        # The panel runs on Navidrome's origin and calls this service on another
        # port, so every answer it reads is a cross-origin one.
        self.send_header("Access-Control-Allow-Origin", "*")
        self.send_header("Access-Control-Allow-Headers", "Content-Type, X-NDLB-Token")
        self.send_header("Access-Control-Allow-Methods", "GET, POST, OPTIONS")
        self.end_headers()
        if self.command != "HEAD":
            self.wfile.write(body)

    def _respond(self, payload: object, status: int = 200) -> None:
        self._send(json.dumps(payload, indent=2).encode(), "application/json", status)

    def _missing(self, query: dict) -> None:
        artist_id = (query.get("id") or [""])[0]
        if not artist_id:
            self._respond({"error": "missing 'id' (Navidrome artist id)"}, 400)
            return
        refresh = (query.get("refresh") or [""])[0].lower() in ("1", "true", "yes")
        try:
            self._respond(missing_albums(artist_id, refresh=refresh))
        except FETCH_ERRORS as exc:
            self._respond({"error": f"{type(exc).__name__}: {exc}"}, 502)

    def _importable(self, query: dict) -> None:
        """Whether Lidarr's metadata server carries this artist, or this album.

        Asked by the panel's search before it lights up a Request button. Every
        artist that search reaches is one Lidarr has never imported, and
        MusicBrainz's catalogue is the wider of the two — so without this the
        only way to learn the answer is to click and wait out the whole import
        before being told no.

        ?artist=<artist mbid> is the cheap question and the one the panel asks:
        one lookup answers for a whole discography. ?mbid=<release-group id>
        asks about a single record, which is what a request actually needs.
        """
        artist_mbid = (query.get("artist") or [""])[0]
        album_mbid = (query.get("mbid") or [""])[0]
        if not _is_mbid(artist_mbid or album_mbid):
            self._respond(
                {"error": "expected ?artist=<artist id> or ?mbid=<release-group id>"}, 400)
            return
        try:
            if artist_mbid:
                found = lidarr_lookup(f"lidarr:{artist_mbid}")
                match = next((a for a in found if isinstance(a, dict)
                              and a.get("foreignArtistId") == artist_mbid), None)
            else:
                # The non-raising form on purpose: an empty lookup is this
                # branch's whole reason for existing and has to reach the
                # answer below as a plain no, not be caught underneath as a
                # failure to ask.
                match = (catalogue_album_or_none(album_mbid) or {}).get("artist") or None
                if match and not match.get("foreignArtistId"):
                    match = None
        except FETCH_ERRORS as exc:
            # Not knowing is not the same as "no". This answer greys a row out,
            # and a lookup that could not run must never grey out a record the
            # user could in fact have asked for — so it says yes, and says why.
            self._respond({"importable": True, "unknown": True,
                           "error": f"{type(exc).__name__}: {exc}"})
            return
        self._respond({"importable": match is not None,
                       "artist": (match or {}).get("artistName")})

    def _request(self) -> None:
        try:
            length = int(self.headers.get("Content-Length") or 0)
            body = json.loads(self.rfile.read(length) or b"{}")
        except ValueError:
            self._respond({"error": "body is not JSON"}, 400)
            return
        # Only the shape of the request is judged here, and nothing that talks
        # to Lidarr. This clause catches ValueError, which FETCH_ERRORS also
        # contains and which json.JSONDecodeError is a kind of — so with the
        # Lidarr calls still inside it, a truncated reply from Lidarr or a raw
        # KeyError out of importlist_defaults answered 400 "expected a JSON body
        # with albumId or mbid", blaming the browser for the upstream's failure.
        # The panel's search sends nothing but mbids, which made that misleading
        # message its default one.
        if not isinstance(body, dict):
            self._respond({"error": "expected a JSON object with albumId or mbid"}, 400)
            return
        album_id = None
        mbid = None
        try:
            if body.get("albumId") is not None:
                album_id = int(body["albumId"])
            elif body.get("mbid"):
                mbid = str(body["mbid"])
                # A 502 would send someone to look at Lidarr for a problem that
                # never left the browser. The panel's search is the first thing
                # here to hand /request ids a person can influence.
                if not _is_mbid(mbid):
                    self._respond({"error": f"{mbid!r} is not a MusicBrainz id"}, 400)
                    return
            else:
                raise KeyError("albumId")
        except (ValueError, KeyError, TypeError, AttributeError):
            self._respond({"error": "expected a JSON body with albumId or mbid"}, 400)
            return
        try:
            if album_id is None:
                album_id = album_id_for_mbid(mbid)
                if album_id is None:
                    # Lidarr only holds albums of artists it imported, and being
                    # sent away to add the artist first is a poor answer to
                    # "fetch me this album". Import it and carry on.
                    album_id = import_artist_for(mbid)
            self._respond(request_album(album_id))
        except FETCH_ERRORS as exc:
            self._respond({"error": f"{type(exc).__name__}: {exc}"}, 502)
        except Exception as exc:  # noqa: BLE001 - see below
            # Narrowing the clause above moved KeyError and friends out of it,
            # which is right — they were answering 400 and blaming the browser
            # for Lidarr's failures. But nothing else catches them either, and
            # an exception leaving a handler drops the connection without a
            # reply, which reaches the panel as a bare network error. Anything
            # unforeseen still gets to say something.
            log.exception("unexpected failure serving /request")
            self._respond({"error": f"{type(exc).__name__}: {exc}"}, 502)

    def _request_discography(self) -> None:
        """POST /request-discography {"id": "<Navidrome artist id>"} — grab everything missing."""
        try:
            length = int(self.headers.get("Content-Length") or 0)
            body = json.loads(self.rfile.read(length) or b"{}")
        except ValueError:
            self._respond({"error": "body is not JSON"}, 400)
            return
        if not isinstance(body, dict):
            self._respond({"error": "expected a JSON object with id (Navidrome artist id)"}, 400)
            return
        artist_id = body.get("id") or body.get("artistId")
        if not artist_id or not isinstance(artist_id, str):
            self._respond({"error": "expected a JSON body with id (Navidrome artist id)"}, 400)
            return
        try:
            self._respond(request_discography(artist_id))
        except FETCH_ERRORS as exc:
            self._respond({"error": f"{type(exc).__name__}: {exc}"}, 502)
        except Exception as exc:  # noqa: BLE001 - answer instead of dropping the connection
            log.exception("unexpected failure serving /request-discography")
            self._respond({"error": f"{type(exc).__name__}: {exc}"}, 502)

    def _discover(self, query: dict) -> None:
        """GET /discover?artist=<nd artist id>[&refresh=1] — similar artists (ListenBrainz)."""
        artist_id = (query.get("artist") or [""])[0].strip()
        refresh = (query.get("refresh") or [""])[0].lower() in ("1", "true", "yes")
        try:
            self._respond(discover_for_artist(artist_id or None, refresh=refresh))
        except FETCH_ERRORS as exc:
            self._respond({"error": f"{type(exc).__name__}: {exc}"}, 502)
        except Exception as exc:  # noqa: BLE001 - answer instead of dropping the connection
            log.exception("unexpected failure serving /discover")
            self._respond({"error": f"{type(exc).__name__}: {exc}"}, 502)

    def _request_artist(self) -> None:
        """POST /request-artist {"mbid": "<artist mbid>"} — grab an artist Lidarr lacks."""
        try:
            length = int(self.headers.get("Content-Length") or 0)
            body = json.loads(self.rfile.read(length) or b"{}")
        except ValueError:
            self._respond({"error": "body is not JSON"}, 400)
            return
        if not isinstance(body, dict):
            self._respond({"error": "expected a JSON object with mbid (artist MusicBrainz id)"}, 400)
            return
        mbid = str(body.get("mbid") or "").strip().lower()
        if not _is_mbid(mbid):
            self._respond({"error": f"{mbid!r} is not a MusicBrainz id"}, 400)
            return
        try:
            self._respond(request_artist_by_mbid(mbid))
        except FETCH_ERRORS as exc:
            self._respond({"error": f"{type(exc).__name__}: {exc}"}, 502)
        except Exception as exc:  # noqa: BLE001 - answer instead of dropping the connection
            log.exception("unexpected failure serving /request-artist")
            self._respond({"error": f"{type(exc).__name__}: {exc}"}, 502)

    def _artist(self, query: dict) -> None:
        """GET /artist?mbid=<mbid> | /artist?id=<Navidrome artist id> [&refresh=1]."""
        mbid = (query.get("mbid") or [""])[0].strip()
        artist_id = (query.get("id") or [""])[0].strip()
        refresh = (query.get("refresh") or [""])[0].lower() in ("1", "true", "yes")
        if not mbid and artist_id:
            try:
                self._respond(artist_by_library_id(artist_id, refresh=refresh))
            except BridgeError as exc:
                # Same wording /missing uses for an unknown id; this route says 404.
                self._respond({"error": str(exc)},
                              404 if "no Navidrome artist" in str(exc) else 502)
            except FETCH_ERRORS as exc:
                self._respond({"error": f"{type(exc).__name__}: {exc}"}, 502)
            except Exception as exc:  # noqa: BLE001 - answer instead of dropping the connection
                log.exception("unexpected failure serving /artist?id=")
                self._respond({"error": f"{type(exc).__name__}: {exc}"}, 502)
            return
        if not mbid:
            self._respond({"error": "missing 'mbid' (MusicBrainz id) or 'id' (Navidrome artist id)"},
                          400)
            return
        try:
            self._respond(artist_info(mbid, refresh=refresh))
        except FETCH_ERRORS as exc:
            self._respond({"error": f"{type(exc).__name__}: {exc}"}, 502)
        except Exception as exc:  # noqa: BLE001 - answer instead of dropping the connection
            log.exception("unexpected failure serving /artist")
            self._respond({"error": f"{type(exc).__name__}: {exc}"}, 502)

    def _artist_image(self, query: dict) -> None:
        """GET /artist-image?mbid=…[&name=…] — 302 to the cached artist picture, 404 when none."""
        mbid = (query.get("mbid") or [""])[0].strip()
        name = (query.get("name") or [""])[0].strip()
        url = None
        try:
            url = artist_image_url(mbid, name or None)
        except Exception as exc:  # noqa: BLE001
            log.warning("artist-image failed for %s: %s", mbid, exc)
        if not url:
            self._respond({"error": "no image"}, 404)
            return
        self.send_response(302)
        self.send_header("Location", url)
        self.send_header("Access-Control-Allow-Origin", "*")
        self.send_header("Content-Length", "0")
        self.end_headers()

    def _release_group(self, query: dict) -> None:
        """GET /release-group?mbid=<release-group mbid>[&refresh=1] — album detail + tracklist."""
        rg_mbid = (query.get("mbid") or [""])[0].strip()
        if not rg_mbid:
            self._respond({"error": "missing 'mbid' (release-group MusicBrainz id)"}, 400)
            return
        refresh = (query.get("refresh") or [""])[0].lower() in ("1", "true", "yes")
        try:
            self._respond(release_group_info(rg_mbid, refresh=refresh))
        except FETCH_ERRORS as exc:
            self._respond({"error": f"{type(exc).__name__}: {exc}"}, 502)
        except Exception as exc:  # noqa: BLE001 - answer instead of dropping the connection
            log.exception("unexpected failure serving /release-group")
            self._respond({"error": f"{type(exc).__name__}: {exc}"}, 502)

    def _top_songs(self, query: dict) -> None:
        """GET /top-songs?mbid=&name=[&limit=20][&refresh=1] — Deezer top tracks + owned flags."""
        name = (query.get("name") or [""])[0].strip()
        mbid = (query.get("mbid") or [""])[0].strip()
        if not name:
            self._respond({"error": "missing 'name' (artist name)"}, 400)
            return
        refresh = (query.get("refresh") or [""])[0].lower() in ("1", "true", "yes")
        try:
            limit = int((query.get("limit") or ["20"])[0])
        except ValueError:
            limit = 20
        try:
            self._respond(top_songs(mbid, name, limit=limit, refresh=refresh))
        except FETCH_ERRORS as exc:
            self._respond({"error": f"{type(exc).__name__}: {exc}"}, 502)
        except Exception as exc:  # noqa: BLE001
            log.exception("unexpected failure serving /top-songs")
            self._respond({"error": f"{type(exc).__name__}: {exc}"}, 502)

    def _search_tracks(self, query: dict) -> None:
        """GET /search-tracks?q=&limit=20 — Deezer track search (title search on the phone)."""
        q = (query.get("q") or [""])[0].strip()
        if not q:
            self._respond({"error": "missing 'q'"}, 400)
            return
        try:
            limit = int((query.get("limit") or ["20"])[0])
        except ValueError:
            limit = 20
        try:
            self._respond(track_search(q, limit=limit))
        except BridgeError as exc:
            self._respond({"error": str(exc)}, 400 if "missing 'q'" in str(exc) else 502)
        except FETCH_ERRORS as exc:
            self._respond({"error": f"{type(exc).__name__}: {exc}"}, 502)
        except Exception as exc:  # noqa: BLE001
            log.exception("unexpected failure serving /search-tracks")
            self._respond({"error": f"{type(exc).__name__}: {exc}"}, 502)

    def _search(self, query: dict) -> None:
        """GET /search?q=<artist name>[&limit=5] — MusicBrainz artist search (name -> mbid)."""
        q = (query.get("q") or [""])[0].strip()
        if not q:
            self._respond({"error": "missing 'q' (artist name)"}, 400)
            return
        try:
            limit = int((query.get("limit") or ["5"])[0])
        except ValueError:
            limit = 5
        try:
            self._respond(artist_search(q, limit=limit))
        except FETCH_ERRORS as exc:
            self._respond({"error": f"{type(exc).__name__}: {exc}"}, 502)
        except Exception as exc:  # noqa: BLE001
            log.exception("unexpected failure serving /search")
            self._respond({"error": f"{type(exc).__name__}: {exc}"}, 502)

    def _genre(self, query: dict) -> None:
        """GET /genre?tag=<tag>[&limit=30][&refresh=1] (also /tag) — MB artist tag dive."""
        tag = (query.get("tag") or [""])[0].strip()
        if not tag:
            self._respond({"error": "missing 'tag'"}, 400)
            return
        try:
            limit = int((query.get("limit") or ["30"])[0])
        except ValueError:
            limit = 30
        refresh = (query.get("refresh") or [""])[0].lower() in ("1", "true", "yes")
        try:
            self._respond(genre(tag, limit=limit, refresh=refresh))
        except FETCH_ERRORS as exc:
            self._respond({"error": f"{type(exc).__name__}: {exc}"}, 502)
        except Exception as exc:  # noqa: BLE001
            log.exception("unexpected failure serving /genre")
            self._respond({"error": f"{type(exc).__name__}: {exc}"}, 502)

    def _charts(self, query: dict) -> None:
        """GET /charts?genre=<key>[&limit=50][&refresh=1] — genre chart / Top-100 playlist."""
        genre = (query.get("genre") or ["all"])[0].strip()
        refresh = (query.get("refresh") or [""])[0].lower() in ("1", "true", "yes")
        try:
            limit = int((query.get("limit") or ["50"])[0])
        except ValueError:
            limit = 50
        try:
            self._respond(charts(genre, limit=limit, refresh=refresh))
        except BridgeError as exc:
            self._respond({"error": str(exc)}, 400 if "unknown genre" in str(exc) else 502)
        except FETCH_ERRORS as exc:
            self._respond({"error": f"{type(exc).__name__}: {exc}"}, 502)
        except Exception as exc:  # noqa: BLE001
            log.exception("unexpected failure serving /charts")
            self._respond({"error": f"{type(exc).__name__}: {exc}"}, 502)

    def _remixes(self, query: dict) -> None:
        """GET /remixes?title=&artist=&limit=25 — iTunes/Deezer/MB-recording/mixlane variants."""
        title = (query.get("title") or [""])[0].strip()
        artist = (query.get("artist") or [""])[0].strip()
        if not title:
            self._respond({"error": "missing 'title'"}, 400)
            return
        try:
            limit = int((query.get("limit") or ["25"])[0])
        except ValueError:
            limit = 25
        try:
            self._respond(remixes(title, artist, limit=limit))
        except FETCH_ERRORS as exc:
            self._respond({"error": f"{type(exc).__name__}: {exc}"}, 502)
        except Exception as exc:  # noqa: BLE001
            log.exception("unexpected failure serving /remixes")
            self._respond({"error": f"{type(exc).__name__}: {exc}"}, 502)

    def _mix_meta(self, query: dict) -> None:
        """GET /mix-meta?id=&lt;vid&gt; — a mix's real date/views/channel/description."""
        self._mix_serve(lambda: mix_meta((query.get("id") or [""])[0]), "/mix-meta")

    def _mix_fetch(self, query: dict) -> None:
        """POST /mix-fetch {"id":"<vid>"} — download that mix into the library. POST auth is
        already enforced globally in do_POST (X-NDLB-Token / origin / loopback)."""
        vid = ""
        try:
            length = int(self.headers.get("Content-Length") or 0)
        except ValueError:
            length = 0
        if 0 < length <= 64 * 1024:
            try:
                body = json.loads(self.rfile.read(length) or b"{}")
                if isinstance(body, dict):
                    vid = str(body.get("id") or "")
            except ValueError:
                pass
        if not vid:
            vid = (query.get("id") or [""])[0]
        self._mix_serve(lambda: mix_fetch(vid), "/mix-fetch")

    def _mix_job(self, query: dict) -> None:
        """GET /mix-job?id=&lt;vid&gt; — download state."""
        self._mix_serve(lambda: mix_job((query.get("id") or [""])[0]), "/mix-job")

    def _mix_serve(self, fn, label: str) -> None:
        try:
            self._respond(fn())
        except BridgeError as exc:
            msg = str(exc)
            self._respond({"error": msg}, 400 if msg.startswith("missing") else 502)
        except Exception as exc:  # noqa: BLE001
            log.exception("unexpected failure serving %s", label)
            self._respond({"error": f"{type(exc).__name__}: {exc}"}, 502)

    def _lib_mixes(self, query: dict) -> None:
        """GET /lib-mixes?artist=&limit=10 - DJ sets already in the library for this artist."""
        artist = (query.get("artist") or [""])[0].strip()
        if not artist:
            self._respond({"error": "missing 'artist'"}, 400)
            return
        try:
            limit = int((query.get("limit") or ["10"])[0])
        except ValueError:
            limit = 10
        try:
            self._respond(library_mixes(artist, limit=limit))
        except BridgeError as exc:
            self._respond({"error": str(exc)}, 502)
        except Exception as exc:  # noqa: BLE001
            log.exception("unexpected failure serving /lib-mixes")
            self._respond({"error": f"{type(exc).__name__}: {exc}"}, 502)

    def _mixes(self, query: dict) -> None:
        """GET /mixes?q=&limit=12 — full mixes from the host mixlane (yt-dlp search)."""
        q = (query.get("q") or [""])[0].strip()
        source = (query.get("source") or ["youtube"])[0]
        if not q:
            self._respond({"error": "missing 'q'"}, 400)
            return
        try:
            limit = int((query.get("limit") or ["12"])[0])
        except ValueError:
            limit = 12
        try:
            self._respond(mixes(q, limit=limit, source=source))
        except BridgeError as exc:
            self._respond({"error": str(exc)}, 502)
        except Exception as exc:  # noqa: BLE001
            log.exception("unexpected failure serving /mixes")
            self._respond({"error": f"{type(exc).__name__}: {exc}"}, 502)

    def _preview(self, query: dict) -> None:
        """GET /preview?deezerId=<id> — fresh 30 s preview URL (signed URLs expire in ~15 min)."""
        deezer_id = (query.get("deezerId") or [""])[0].strip()
        if not deezer_id:
            self._respond({"error": "missing 'deezerId'"}, 400)
            return
        try:
            self._respond(fresh_preview(deezer_id))
        except BridgeError as exc:
            self._respond({"error": str(exc)}, 400 if "not a Deezer track id" in str(exc) else 502)
        except FETCH_ERRORS as exc:
            self._respond({"error": f"{type(exc).__name__}: {exc}"}, 502)
        except Exception as exc:  # noqa: BLE001
            log.exception("unexpected failure serving /preview")
            self._respond({"error": f"{type(exc).__name__}: {exc}"}, 502)

    def _preview_auth_ok(self) -> bool:
        """Same guard as the POSTs: /libpreview returns a Navidrome credential URL, so it must
        not be readable by arbitrary LAN web pages (GET routes are otherwise open)."""
        if not (ALLOWED_ORIGINS or BRIDGE_TOKEN):
            return True
        origin = (self.headers.get("Origin") or "").strip().rstrip("/")
        client = self.client_address[0] if self.client_address else ""
        token = (self.headers.get("X-NDLB-Token") or "").strip()
        origin_ok = bool(ALLOWED_ORIGINS) and origin in ALLOWED_ORIGINS
        token_ok = bool(BRIDGE_TOKEN) and hmac.compare_digest(token.encode(), BRIDGE_TOKEN.encode())
        loopback_ok = not origin and client in ("127.0.0.1", "::1")
        if origin_ok or token_ok or loopback_ok:
            return True
        log.warning("GET /libpreview refused: origin %r token_present=%s from %s",
                    origin, bool(token), client)
        return False

    def _libpreview(self, query: dict) -> None:
        """GET /libpreview?id=<songId> — Navidrome mp3 64 kbps stream URL for a 30 s preview."""
        if not self._preview_auth_ok():
            self._respond({"error": "origin not allowed"}, 403)
            return
        with _PREVIEW_LOCK:
            now = time.time()
            recent = [x for x in _PREVIEW_CALLS if now - x < 60.0]
            if len(recent) >= 120:
                _PREVIEW_CALLS[:] = recent
                self._respond({"error": "rate limited (120/min)"}, 429)
                return
            recent.append(now)
            _PREVIEW_CALLS[:] = recent
        song_id = (query.get("id") or [""])[0].strip()
        if not song_id:
            self._respond({"error": "missing 'id'"}, 400)
            return
        host_hdr = (self.headers.get("Host") or "").split(":")[0].strip()
        nav_parsed = urllib.parse.urlparse(NAVIDROME_URL)
        base = NAVIDROME_URL
        if host_hdr and host_hdr not in ("127.0.0.1", "localhost"):
            base = f"http://{host_hdr}:{nav_parsed.port or 4533}"
        try:
            self._respond(library_preview_url(song_id, base_url=base))
        except BridgeError as exc:
            self._respond({"error": str(exc)}, 400 if "not a song id" in str(exc) else 502)
        except Exception as exc:  # noqa: BLE001
            log.exception("unexpected failure serving /libpreview")
            self._respond({"error": f"{type(exc).__name__}: {exc}"}, 502)

    def _movers(self, query: dict) -> None:
        """GET /movers?genre=<key>&against=<YYYY-MM-DD> — rank changes between the last snapshots."""
        genre = (query.get("genre") or ["beatport-top"])[0].strip()
        against = (query.get("against") or [""])[0].strip() or None
        try:
            self._respond(_movers(genre, against))
        except BridgeError as exc:
            self._respond({"error": str(exc)}, 400)
        except Exception as exc:  # noqa: BLE001
            log.exception("unexpected failure serving /movers")
            self._respond({"error": f"{type(exc).__name__}: {exc}"}, 502)

    def _history(self, query: dict) -> None:
        """GET /history?genre=<key>&limit=14 — daily rank snapshots."""
        genre = (query.get("genre") or ["beatport-top"])[0].strip()
        try:
            limit = max(1, min(int((query.get("limit") or ["14"])[0]), 60))
        except ValueError:
            limit = 14
        try:
            self._respond(_history(genre, limit))
        except BridgeError as exc:
            self._respond({"error": str(exc)}, 400)
        except Exception as exc:  # noqa: BLE001
            log.exception("unexpected failure serving /history")
            self._respond({"error": f"{type(exc).__name__}: {exc}"}, 502)

    def _escalate(self) -> None:
        """Run the auto-escalation check now (also runs in the sync loop)."""
        try:
            self._respond({"escalated": escalate_requests()})
        except Exception as exc:  # noqa: BLE001 - answer instead of dropping the connection
            log.exception("escalation check failed")
            self._respond({"error": f"{type(exc).__name__}: {exc}"}, 502)

    def _userscript(self) -> None:
        # Tampermonkey follows @updateURL exactly, so it must be the address the
        # browser used to get here, not the one the container knows itself by.
        if PUBLIC_SCRIPT_URL:
            public = PUBLIC_SCRIPT_URL
        else:
            scheme = self.headers.get("X-Forwarded-Proto") or "http"
            host = self.headers.get("X-Forwarded-Host") or self.headers.get("Host") or "localhost"
            public = f"{scheme}://{host}{self.path}"
        try:
            body = userscript(public).encode()
        except FETCH_ERRORS as exc:
            self._respond({"error": f"could not mirror the userscript: {exc}"}, 502)
            return
        self._send(body, "application/javascript; charset=utf-8")

    def _panel(self) -> None:
        try:
            with open(PANEL_PATH, "rb") as fh:
                body = fh.read()
        except OSError as exc:
            self._respond({"error": f"panel unavailable: {exc}"}, 404)
            return
        self._send(body, "application/javascript; charset=utf-8")

    def _artists(self) -> None:
        with STATE.lock:
            synced, error, mbids = STATE.last_sync, STATE.last_error, list(STATE.mbids)
        if synced is None:
            # An empty 200 would tell Lidarr "nothing is starred" when the truth
            # is "Navidrome was never reached". Fail loudly instead.
            self._respond({"error": "no successful sync yet", "detail": error}, 503)
            return
        self._respond([{"MusicBrainzId": m} for m in mbids])

    def _status(self) -> None:
        snapshot = STATE.snapshot()
        # Drives the container HEALTHCHECK: a service whose syncs all fail is
        # not healthy, however long it has been answering requests.
        self._respond(snapshot, 200 if snapshot["healthy"] else 503)

    def _db_status(self) -> None:
        """GET /db-status - open, read-only view of the persistent Discover store."""
        self._respond(db_status())

    def _reap(self) -> None:
        """Check for stalled downloads now, rather than waiting for the loop."""
        try:
            self._respond(reap_stalled())
        except FETCH_ERRORS as exc:
            self._respond({"error": f"could not read Lidarr's queue: {exc}"}, 502)

    def _sync(self) -> None:
        try:
            sync()
        except Exception as exc:
            with STATE.lock:
                STATE.last_error = str(exc)
            self._respond({"error": str(exc)}, 500)
            return
        self._respond(STATE.snapshot())

    # --- TRACKLANE ROUTE (single songs) -------------------------------------------
    def _track(self) -> None:
        """POST /track {artist,title[,wait]} -> tracklane. Response passed through:
        200 done/already-have, 202 accepted + job id, 404 not found, 502 lane down."""
        try:
            length = int(self.headers.get("Content-Length") or 0)
        except ValueError:
            self._respond({"error": "bad Content-Length"}, 400)
            return
        if length < 0:  # rfile.read(negative) reads to EOF and pins the thread
            self._respond({"error": "bad Content-Length"}, 400)
            return
        if length > 64 * 1024:
            self._respond({"error": "body too large"}, 413)
            return
        try:
            body = json.loads(self.rfile.read(length) or b"{}")
        except ValueError:
            self._respond({"error": "body is not JSON"}, 400)
            return
        if not isinstance(body, dict):
            self._respond({"error": "expected a JSON object with artist and title"}, 400)
            return
        artist = str(body.get("artist") or "").strip()
        title = str(body.get("title") or "").strip()
        if not artist or not title:
            self._respond({"error": "artist and title are required"}, 400)
            return
        try:
            wait = float(body.get("wait") or 0)
        except (TypeError, ValueError):
            wait = 0.0
        # `wait` blocks tracklane (and so this request) for that long: the client timeout must
        # outlast it, or a long wait turns into a 502 while the job is actually running.
        wait = min(max(wait, 0.0), 300.0)
        body_out = {"artist": artist, "title": title, "wait": wait}
        try:
            want_dur = float(body.get("duration") or 0)
        except (TypeError, ValueError):
            want_dur = 0.0
        if want_dur > 0:
            # tracklane drops peer files whose own length is far off the requested one, so a
            # "Communication (David Gravell Remix)" cannot land as the old 3-minute original.
            body_out["duration"] = want_dur
        status, payload = tracklane_call("POST", "/track", body_out, timeout=15.0 + wait)
        if isinstance(payload, dict):
            # same allowlist as GET /track/<id>: a candidates list is where a peer username lives
            payload = {k: v for k, v in payload.items() if k in TRACK_JOB_FIELDS}
        self._respond(payload, status)

    def _track_get(self, path: str) -> None:
        """GET /track/<job id> -> tracklane job state."""
        job_id = path[len("/track/"):]
        if not re.fullmatch(r"[A-Za-z0-9_-]{1,64}", job_id):
            self._respond({"error": "bad job id"}, 400)
            return
        status, payload = tracklane_call("GET", f"/track/{job_id}")
        if isinstance(payload, dict):
            # GET routes are not behind the POST origin/token guard: forward only the job
            # fields on the ALLOWLIST (a denylist would leak any field tracklane renames or
            # adds later, e.g. the peer username under another key).
            payload = {k: v for k, v in payload.items() if k in TRACK_JOB_FIELDS}
        self._respond(payload, status)

    def do_GET(self):  # noqa: N802 - required by BaseHTTPRequestHandler
        parsed = urllib.parse.urlparse(self.path)
        path = parsed.path
        if path in ("/", "/artists.json"):
            self._artists()
        elif path == "/status":
            self._status()
        elif path == "/db-status":
            self._db_status()
        elif path in ("/sync", "/reap"):
            # side effects are POST-only and origin/token guarded there; a GET (image tag, no-cors
            # fetch from any LAN page) must not be able to trigger a sync or a reap
            self._respond({"error": "use POST"}, 405)
        elif path == "/missing":
            self._missing(urllib.parse.parse_qs(parsed.query))
        elif path == "/importable":
            self._importable(urllib.parse.parse_qs(parsed.query))
        elif path == "/discover":
            self._discover(urllib.parse.parse_qs(parsed.query))
        elif path == "/artist":
            self._artist(urllib.parse.parse_qs(parsed.query))
        elif path == "/release-group":
            self._release_group(urllib.parse.parse_qs(parsed.query))
        elif path == "/top-songs":
            self._top_songs(urllib.parse.parse_qs(parsed.query))
        elif path == "/search":
            self._search(urllib.parse.parse_qs(parsed.query))
        elif path in ("/genre", "/tag"):
            self._genre(urllib.parse.parse_qs(parsed.query))
        elif path == "/search-tracks":
            self._search_tracks(urllib.parse.parse_qs(parsed.query))
        elif path == "/charts":
            self._charts(urllib.parse.parse_qs(parsed.query))
        elif path == "/remixes":
            self._remixes(urllib.parse.parse_qs(parsed.query))
        elif path == "/mixes":
            self._mixes(urllib.parse.parse_qs(parsed.query))
        elif path == "/lib-mixes":
            self._lib_mixes(urllib.parse.parse_qs(parsed.query))
        elif path == "/mix-meta":
            self._mix_meta(urllib.parse.parse_qs(parsed.query))
        elif path == "/mix-job":
            self._mix_job(urllib.parse.parse_qs(parsed.query))
        elif path == "/preview":
            self._preview(urllib.parse.parse_qs(parsed.query))
        elif path == "/movers":
            self._movers(urllib.parse.parse_qs(parsed.query))
        elif path == "/history":
            self._history(urllib.parse.parse_qs(parsed.query))
        elif path == "/libpreview":
            self._libpreview(urllib.parse.parse_qs(parsed.query))
        elif path == "/artist-image":
            self._artist_image(urllib.parse.parse_qs(parsed.query))
        elif path == "/panel.user.js":
            self._panel()
        elif path in ("/userscript.js", "/navidrome-missing-albums.user.js"):
            self._userscript()
        elif path.startswith("/track/"):
            self._track_get(path)
        else:
            self._respond({"error": "not found"}, 404)

    def _drain_body(self) -> None:
        """Consume a request body we are not going to parse.

        Without this the unread body stays in the socket. On a keep-alive connection
        (tailscale serve pools one, browsers reuse one) the next request on that
        connection starts with our leftover JSON and BaseHTTPRequestHandler answers an
        HTML 400 "Bad request syntax". Found 2026-12-18 on a wrong-token POST followed
        by a right-token POST through the tailnet proxy.
        """
        try:
            n = int(self.headers.get("Content-Length") or 0)
        except (TypeError, ValueError):
            return
        if 0 < n <= 1_048_576:
            try:
                self.rfile.read(n)
            except OSError:
                pass

    def do_POST(self):  # noqa: N802 - required by BaseHTTPRequestHandler
        if ALLOWED_ORIGINS or BRIDGE_TOKEN:
            origin = (self.headers.get("Origin") or "").strip().rstrip("/")
            client = self.client_address[0] if self.client_address else ""
            token = (self.headers.get("X-NDLB-Token") or "").strip()
            origin_ok = bool(ALLOWED_ORIGINS) and origin in ALLOWED_ORIGINS
            token_ok = bool(BRIDGE_TOKEN) and hmac.compare_digest(token.encode(), BRIDGE_TOKEN.encode())
            loopback_ok = not origin and client in ("127.0.0.1", "::1")
            if not (origin_ok or token_ok or loopback_ok):
                log.warning("POST %s refused: origin %r token_present=%s from %s",
                            self.path, origin, bool(token), client)
                self._drain_body()
                self._respond({"error": "origin not allowed"}, 403)
                return
        path = urllib.parse.urlparse(self.path).path
        if path == "/sync":
            self._sync()
        elif path == "/reap":
            self._reap()
        elif path == "/request":
            self._request()
        elif path == "/request-discography":
            self._request_discography()
        elif path == "/escalate":
            self._escalate()
        elif path == "/mix-fetch":
            self._mix_fetch(urllib.parse.parse_qs(urllib.parse.urlparse(self.path).query))
        elif path == "/track":
            self._track()
        elif path == "/request-artist":
            self._request_artist()
        else:
            self._drain_body()
            self._respond({"error": "not found"}, 404)

    def do_OPTIONS(self):  # noqa: N802 - CORS preflight for POST /request
        self._send(b"", "text/plain", 204)

    def log_message(self, fmt, *args):
        log.debug("%s - %s", self.address_string(), fmt % args)


def main() -> None:
    logging.basicConfig(level=os.environ.get("LOG_LEVEL", "INFO"),
                        format="%(asctime)s %(levelname)s %(name)s: %(message)s")
    threading.Thread(target=sync_loop, daemon=True).start()
    if DB_ENABLED:
        threading.Thread(target=_db_queue_loop, daemon=True).start()
    if DB_REFRESH_ENABLED and DB_ENABLED:
        threading.Thread(target=_db_refresh_loop, daemon=True).start()
        log.info("discover db refresh loop started (interval %ds, batch %d)",
                 DB_REFRESH_INTERVAL, DB_REFRESH_BATCH)
    if os.environ.get("SNAPSHOT_ENABLED", "1") != "0":
        threading.Thread(target=_snapshot_loop, daemon=True).start()
        log.info("chart snapshot loop started (daily %02d:%02d)", SNAPSHOT_HOUR, SNAPSHOT_MINUTE)
    log.info("serving on :%d", LISTEN_PORT)
    ThreadingHTTPServer(("0.0.0.0", LISTEN_PORT), Handler).serve_forever()


if __name__ == "__main__":
    main()
