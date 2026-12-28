"""Passthrough upstream client: raw byte pass-through (plan 1A M1 -> generic at the
registry pass, 2026-12-27).

One function: forward a request to an upstream and hand back (status, content_type, body bytes).
No rewrite, no cache, no JSON parsing: the query string goes over verbatim and a non-JSON body
(the ICS feed) comes back untouched. The two exception types are the bridge's 502 / 504 split.
"""

from __future__ import annotations

import socket
import urllib.error
import urllib.request


class ProxyUnavailable(Exception):
    """The upstream did not answer at all (refused, reset, DNS)."""


class ProxyTimeout(Exception):
    """The upstream did not answer inside the bridge timeout."""


def forward(base: str, method: str, path: str, query: str, body: bytes | None,
            content_type: str | None, timeout: float):
    """One HTTP call to the gigs lane; returns (status, content_type, body bytes)."""
    url = base.rstrip("/") + path + (("?" + query) if query else "")
    headers = {}
    if content_type:
        headers["Content-Type"] = content_type
    data = body if method in ("POST", "PUT", "PATCH") else None
    req = urllib.request.Request(url, data=data, method=method, headers=headers)
    try:
        with urllib.request.urlopen(req, timeout=timeout) as resp:
            return resp.status, resp.headers.get("Content-Type"), resp.read()
    except urllib.error.HTTPError as exc:
        ctype = exc.headers.get("Content-Type") if exc.headers else None
        return exc.code, ctype, exc.read()
    except (TimeoutError, socket.timeout) as exc:
        raise ProxyTimeout(str(exc)) from exc
    except urllib.error.URLError as exc:
        if isinstance(getattr(exc, "reason", None), (TimeoutError, socket.timeout)):
            raise ProxyTimeout(str(exc.reason)) from exc
        raise ProxyUnavailable(str(exc.reason)) from exc
    except OSError as exc:
        raise ProxyUnavailable(str(exc)) from exc
