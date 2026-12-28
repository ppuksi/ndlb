"""ndlb app: main() and the background loops it starts (threads, boot refusal, bind)."""

from __future__ import annotations

from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
import logging
import threading
import time

from ndlb.config import ALLOWED_ORIGINS, BOOT_REFUSAL, BRIDGE_TOKEN, CHARTS_WARM_ENABLED, CHART_WARM_AGE, CHART_WARM_SCAN, DB_ENABLED, DB_REFRESH_BATCH, DB_REFRESH_ENABLED, DB_REFRESH_INTERVAL, LISTEN_HOST, LISTEN_PORT, LOG_LEVEL, REFRESH_SECONDS, SNAPSHOT_ENABLED, log
from ndlb.domain.charts import SNAPSHOT_HOUR, SNAPSHOT_MINUTE, _charts_warm_loop, _charts_worker_loop, _snapshot_loop
from ndlb.domain.discover import _db_queue_loop, _db_refresh_loop
from ndlb.domain.requests import STATE, escalate_requests, reap_stalled, sync
from ndlb.routes import Handler
from ndlb.upstream.musicdb import _musicdb_feed_lidarr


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
        try:
            _musicdb_feed_lidarr()
        except Exception as exc:  # noqa: BLE001
            log.debug("musicdb lidarr feed failed: %s", exc)
        time.sleep(REFRESH_SECONDS)


def main() -> None:
    logging.basicConfig(level=LOG_LEVEL,
                        format="%(asctime)s %(levelname)s %(name)s: %(message)s")
    if BOOT_REFUSAL:
        log.error("%s", BOOT_REFUSAL)
        raise SystemExit(2)
    threading.Thread(target=sync_loop, daemon=True).start()
    if DB_ENABLED:
        threading.Thread(target=_db_queue_loop, daemon=True).start()
    if DB_REFRESH_ENABLED and DB_ENABLED:
        threading.Thread(target=_db_refresh_loop, daemon=True).start()
        log.info("discover db refresh loop started (interval %ds, batch %d)",
                 DB_REFRESH_INTERVAL, DB_REFRESH_BATCH)
    if SNAPSHOT_ENABLED:
        threading.Thread(target=_snapshot_loop, daemon=True).start()
        log.info("chart snapshot loop started (daily %02d:%02d)", SNAPSHOT_HOUR, SNAPSHOT_MINUTE)
    if CHARTS_WARM_ENABLED:
        threading.Thread(target=_charts_worker_loop, name="charts-worker", daemon=True).start()
        threading.Thread(target=_charts_warm_loop, name="charts-warm", daemon=True).start()
        log.info("charts warm loop started (age %.1fh, scan %.0fs)",
                 CHART_WARM_AGE / 3600.0, CHART_WARM_SCAN)
    log.info("serving on %s:%d (token set: %s, allowed origins: %d)",
             LISTEN_HOST, LISTEN_PORT, "yes" if BRIDGE_TOKEN else "no", len(ALLOWED_ORIGINS))
    ThreadingHTTPServer((LISTEN_HOST, LISTEN_PORT), Handler).serve_forever()
