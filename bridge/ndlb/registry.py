"""ndlb module registry: one row per proxied lane (plan 1A M1; contract v1).

The registry row is the only place a module is declared. The router (routes/*), the proxy
(domain/gigs.py) and the /modules envelope all read it here, so adding the next lane is a row plus
an upstream client, not a new branch in the chain.

Pure data: this module imports nothing (theme constants are looked up by NAME on ndlb.config in
domain/gigs.py), which keeps it at layer 1 next to config and cache.
"""

from __future__ import annotations



API_VERSION = 1

# Bridge-level capabilities: the surfaces a client may feature-detect from GET /modules without
# probing a route. A new bridge surface adds its name here (one line), and the /modules envelope
# carries the list next to the module rows. Module rows keep their own per-module `capabilities`.
CAPABILITIES: tuple[str, ...] = (
    "modules:v1",
    "chart-catalog",
    "mix-engines",
    "genre-hub",
    "views",
)

MODULES: dict[str, dict] = {
    "gigs": {
        "id": "gigs",
        "prefix": "/gigs/",
        "upstream": "GIGS_URL",             # config constant holding the base URL
        "timeout": "GIGS_TIMEOUT",          # config constant holding the timeout in seconds
        "timeout_default": 8.0,
        "auth": {"GET": "open", "POST": "token", "DELETE": "token"},
        "cache": "passthrough",             # v1: the bridge stores nothing
        "health": {"path": "/health", "budget_ms": 2000, "cache_s": 30},
        "capabilities": ["events:read", "locations:write"],
        "contract": 1,
    },
}


def row_for(path: str):
    """The registry row whose prefix matches `path` (bare `/gigs` included), or None."""
    for row in MODULES.values():
        prefix = row["prefix"]
        if path == prefix.rstrip("/") or path.startswith(prefix):
            return row
    return None
