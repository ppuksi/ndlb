"""Module system: the passthrough proxy for every registry row and the /modules envelope
(plan 1A M1; made row-driven at the 2026-12-27 registry pass).

Rules from the contract:
  - passthrough: the bridge stores nothing, forwards the query verbatim, never parses a body;
  - /modules answers liveness only (configured / available / contract / prefix / capabilities /
    last_probe_ms / probe_age_s); the upstream's own health payload is never forwarded;
  - errors use the contract shape {"error": code, "module": id, "detail": "..."} with 502
    (refused) and 504 (timeout), and 404 module_unconfigured when the base URL is empty.
"""

from __future__ import annotations

import threading
import time

from ndlb.registry import API_VERSION, CAPABILITIES, MODULES
from ndlb.upstream import proxy as upstream_proxy
from ndlb import settings
import ndlb.config as config


_PROBE_LOCK = threading.Lock()

_PROBE_CACHE: dict[str, dict] = {}


class ProxyError(Exception):
    """A bridge-level failure for a proxied module; carries the HTTP status and contract code."""

    def __init__(self, status: int, code: str, detail: str = "") -> None:
        super().__init__(code)
        self.status = status
        self.code = code
        self.detail = detail


def _upstream_base(row: dict) -> str:
    # the row names the config constant; read it at call time so a test can retarget the module
    # and the admin page's saved value (ndlb.settings, state/modules.json) wins over the env
    return (settings.setting(row["upstream"], "") or "").rstrip("/")


def _timeout(row: dict) -> float:
    val = settings.setting_float(row["timeout"], row["timeout_default"])
    return val if val > 0 else float(row["timeout_default"])


def configured(row: dict) -> bool:
    return bool(_upstream_base(row))


def probe(row: dict) -> tuple[bool, int, str]:
    """Cached GET <upstream><health.path> (contract section 6). Never raises."""
    rid = row["id"]
    health = row["health"]
    now = time.time()
    with _PROBE_LOCK:
        hit = _PROBE_CACHE.get(rid)
        if hit and now - hit["at"] < health["cache_s"]:
            return hit["ok"], hit["ms"], hit["detail"]
    base = _upstream_base(row)
    if not base:
        res = {"ok": False, "at": now, "ms": 0, "detail": "not configured"}
    else:
        started = time.perf_counter()
        try:
            status, _ct, _body = upstream_proxy.forward(
                base, "GET", health["path"], "", None, None, health["budget_ms"] / 1000.0)
            ok = 200 <= status < 300
            res = {"ok": ok, "at": now, "ms": int((time.perf_counter() - started) * 1000),
                   "detail": "" if ok else f"http_{status}"}
        except upstream_proxy.ProxyTimeout:
            res = {"ok": False, "at": now, "ms": health["budget_ms"], "detail": "timeout"}
        except upstream_proxy.ProxyUnavailable:
            res = {"ok": False, "at": now, "ms": int((time.perf_counter() - started) * 1000),
                   "detail": "refused"}
    with _PROBE_LOCK:
        _PROBE_CACHE[rid] = res
    return res["ok"], res["ms"], res["detail"]


def modules_envelope() -> dict:
    """GET /modules v1 (contract section 5). Liveness only; no upstream payload, ever."""
    now = time.time()
    mods = {}
    for rid, row in MODULES.items():
        conf = configured(row)
        ok, ms, detail = probe(row) if conf else (False, 0, "")
        with _PROBE_LOCK:
            hit = _PROBE_CACHE.get(rid)
        entry = {
            "configured": conf,
            "available": bool(ok),
            "contract": row["contract"],
            "prefix": row["prefix"],
            "capabilities": list(row["capabilities"]),
            "last_probe_ms": ms,
            "probe_age_s": int(now - hit["at"]) if (conf and hit) else 0,
        }
        if detail:
            entry["detail"] = detail
        mods[rid] = entry
    return {"api_version": API_VERSION, "capabilities": list(CAPABILITIES), "modules": mods}


def proxy(row: dict, method: str, path: str, query: str, body: bytes | None,
          content_type: str | None):
    """Forward one request to the row's upstream. Returns (status, content_type, body bytes)."""
    base = _upstream_base(row)
    if not base:
        raise ProxyError(404, "module_unconfigured", f"{row['id']} upstream is not configured")
    try:
        return upstream_proxy.forward(base, method, path, query, body, content_type, _timeout(row))
    except upstream_proxy.ProxyTimeout as exc:
        raise ProxyError(504, "upstream_timeout", f"{row['id']} upstream timeout") from exc
    except upstream_proxy.ProxyUnavailable as exc:
        raise ProxyError(502, "upstream_unavailable", f"{row['id']} upstream unavailable") from exc
