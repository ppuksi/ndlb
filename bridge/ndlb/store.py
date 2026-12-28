"""ndlb store.py — moved verbatim from bridge.py at S2 (plan 1 v2)."""

from __future__ import annotations

import json
import os
import re
import sqlite3
import threading
import time

from ndlb.config import ARTIST_RESOLVE_TTL, ARTIST_TTL, DB_CONN_FAIL_TTL, DB_ENABLED, DB_HOT_DAYS, DB_MAX_ROWS, DB_PATH, DB_QUEUE_MAX, DB_REFRESH_BATCH, DB_REFRESH_ENABLED, DB_REFRESH_INTERVAL, DB_RETENTION, DB_RETENTION_DAYS, DJ_SETS_TTL, GENRE_TTL, STATE_DIR, TOP_SONGS_TTL, TRACKLIST_TTL, _MIXCLOUD_TTL, log


DB_KEEP_FOREVER = ("remixes", "tracklist", "tracklist1001", "tl_line", "discogs_artist",
                   "discogs_disc", "mb_name")   # cheap static facts: never pruned or capped

_DB_LOCK = threading.Lock()

_DB_CONN = [None]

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
        "remixes": 100 * 365 * 86400.0,   # kept forever: a stored remix answer is never "stale"
        "genre": GENRE_TTL,
        "mixes": _MIXCLOUD_TTL,
        "lib_mixes": _LIBMIX_TTL,
        "search_tracks": 3600.0,
        "bio": 86400.0,
        # The missing-albums list is a stored fact, not a 10 min cache: 7 days fresh, 14 days
        # stale-while-revalidate, dropped explicitly when something lands or is requested.
        "missing": 7 * 86400.0,
        # a stored tracklist is a static fact over the set: year-long, negative answers retry sooner
        "tracklist": TRACKLIST_TTL,
        "dj_sets": DJ_SETS_TTL,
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
    """Growth control: prune each kind on its OWN window, cap the table, bound the refresh log.

    Per-kind (owner 2026-12-22): a kind with a DB_RETENTION window is pruned on that window.
    Before this the whole table died at DB_RETENTION_DAYS (120 d) whatever its kind, so
    tracklist's 365 d never held and 1-day kinds lingered 120 d. DB_KEEP_FOREVER kinds are cheap
    static facts: never pruned, and the DB_MAX_ROWS cap never eats them.
    """
    conn = _db_conn()
    if conn is None:
        return
    with _DB_LOCK:
        try:
            now = time.time()
            for (kind,) in conn.execute("SELECT DISTINCT kind FROM entities").fetchall():
                if kind in DB_KEEP_FOREVER:
                    continue
                cut = now - DB_RETENTION.get(kind, DB_RETENTION_DAYS * 86400)
                conn.execute("DELETE FROM entities WHERE kind=? "
                             "AND COALESCE(last_hit_at, fetched_at) < ?", (kind, cut))
            total = conn.execute("SELECT COUNT(*) FROM entities").fetchone()[0]
            if total > DB_MAX_ROWS:
                marks = ",".join("?" * len(DB_KEEP_FOREVER))
                conn.execute("DELETE FROM entities WHERE (kind, key) IN ("
                             "SELECT kind, key FROM entities WHERE kind NOT IN (" + marks + ") "
                             "ORDER BY COALESCE(last_hit_at, fetched_at) ASC LIMIT ?)",
                             (*DB_KEEP_FOREVER, total - DB_MAX_ROWS))
            conn.execute("DELETE FROM refresh_log WHERE at < ?", (now - 30 * 86400,))
            conn.commit()
        except Exception as exc:  # noqa: BLE001
            log.warning("discover db prune failed: %s", exc)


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
    return {"sizeBytes": size, "counts": counts,
            "total": sum(counts.values()),
            "lastRefreshes": [{"at": r[0], "kind": r[1], "key": r[2],
                               "ok": bool(r[3])} for r in last],
            "refreshEnabled": bool(DB_REFRESH_ENABLED), "intervalSec": DB_REFRESH_INTERVAL,
            "oldest": oldest, "newest": newest}


def _db_clear_kind(kind: str) -> None:
    """Drop every stored row of one kind (explicit invalidation, e.g. a request/import landed)."""
    conn = _db_conn()
    if conn is None:
        return
    with _DB_LOCK:
        try:
            conn.execute("DELETE FROM entities WHERE kind=?", (kind,))
            conn.commit()
        except Exception as exc:  # noqa: BLE001
            log.warning("discover db clear failed (%s): %s", kind, exc)


_LIBMIX_TTL = 600
