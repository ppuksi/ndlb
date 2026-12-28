"""ndlb cache.py — moved verbatim from bridge.py at S1 (plan 1 v2)."""

from __future__ import annotations

import json
import os
import tempfile
import threading

from ndlb.config import STATE_DIR, log


CACHE_PATH = os.path.join(STATE_DIR, "resolved.json")

# name -> {attempts, retry_at, reason, candidates}. In memory only, guarded by
# SYNC_LOCK; a restart simply retries everything once.
_BACKOFF: dict[str, dict] = {}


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


_REFRESH_INFLIGHT: set[tuple] = set()

_REFRESH_LOCK = threading.Lock()


def _kick_async(key: tuple, fn, *args) -> None:
    """Run `fn(*args)` on a daemon thread, single-flight per key.

    The request path must never wait on MusicBrainz: a cold /artist fetch measured 120 s+ and a
    cold /release-group fetch 13-79 s while MB was slow (2026-12-21). The route answers `pending`
    (or the cached copy) at once and this fills the cache in the background; the client polls.
    """
    with _REFRESH_LOCK:
        if key in _REFRESH_INFLIGHT:
            return
        _REFRESH_INFLIGHT.add(key)

    def _run() -> None:
        try:
            fn(*args)
        except Exception as exc:  # noqa: BLE001 - a background fill must never crash the worker
            log.warning("background refresh %s failed: %s", key, exc)
        finally:
            with _REFRESH_LOCK:
                _REFRESH_INFLIGHT.discard(key)

    threading.Thread(
        target=_run,
        name="refresh-" + "-".join(str(k)[:12] for k in key),
        daemon=True,
    ).start()
