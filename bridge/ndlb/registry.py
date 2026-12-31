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

# The module catalog: every module the ndlb project ships as a folder under `modules/`, wired or
# not. One entry per folder — the admin page lists the whole catalog, so a module that exists in
# the repo but has no registry row yet still shows up (grey, "available, not wired") instead of
# being invisible. `service: True` = backend service the bridge calls itself; False = a lane the
# bridge proxies under a prefix. `folder` is where its code lives in the repo, `port` its default.
MODULE_CATALOG: list[dict] = [
    {
        "id": "musicdb",
        "name": "musicdb",
        "group": "library",
        "service": True,
        "folder": "modules/musicdb",
        "port": 8691,
        "description": ("Cache for artists, discography, charts, mixes and remixes with a background "
                        "refresh, so discovery reads are instant and do not hammer MusicBrainz, "
                        "Deezer or the charts every time. The bridge falls back to live lookups "
                        "when it is off."),
    },
    {
        "id": "gigs",
        "name": "Gigs & Festivals",
        "group": "music",
        "service": False,
        "folder": "modules/gigs",
        "port": 8692,
        "description": ("Concerts, club nights and festivals around a location the listener picks: "
                        "a list and a calendar view, ticket prices, the library match (owned / "
                        "adjacent artists) and one tap to the ticket page. Runs as its own service "
                        "behind the bridge at /gigs/*."),
    },
]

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
        "settings": [
            {"env": "GIGS_URL", "label": "Service URL", "kind": "url", "required": True,
             "placeholder": "http://gigs:8692",
             "help": "Base URL of the gigs service. Empty = the module is off and /gigs/* answers 404."},
            {"env": "GIGS_TIMEOUT", "label": "Timeout (seconds)", "kind": "number", "default": "8",
             "help": "How long the bridge waits for one answer from the gigs service."},
        ],
    },
}

# Backend modules: services the bridge calls itself instead of proxying a prefix. They are listed
# next to the proxied lanes on the admin page (same settings shape) but have no /prefix route.
SERVICES: dict[str, dict] = {
    "musicdb": {
        "id": "musicdb",
        "prefix": "",
        "upstream": "MUSICDB_URL",
        "timeout": "MUSICDB_TIMEOUT",
        "timeout_default": 1.5,
        "health": {"path": "/health", "budget_ms": 2000, "cache_s": 30},
        "settings": [
            {"env": "MUSICDB_URL", "label": "Service URL", "kind": "url", "required": True,
             "placeholder": "http://musicdb:8691",
             "help": "Base URL of the musicdb cache. Empty = the cache is off."},
            {"env": "MUSICDB_ENABLED", "label": "Enabled", "kind": "bool", "default": "1",
             "help": "Kill switch: 0 turns every route back to live lookups."},
            {"env": "MUSICDB_TIMEOUT", "label": "Timeout (seconds)", "kind": "number", "default": "1.5",
             "help": "How long one cache lookup may take before the route falls back to live."},
            {"env": "MUSICDB_TOKEN", "label": "Token", "kind": "secret", "help":
             "Shared token for the cache's write routes (empty when the cache runs open on a LAN)."},
            {"env": "MUSICDB_FEED_EVERY", "label": "Feed every (seconds)", "kind": "number",
             "default": "86400", "help": "How often the bridge pushes a library feed to the cache."},
        ],
    },
}


def _catalog_meta(module_id: str) -> dict:
    for c in MODULE_CATALOG:
        if c["id"] == module_id:
            return c
    return {}


def catalog() -> list[dict]:
    """Every module the project ships, wired first.

    Proxied lanes, then backend services (both `wired: True`, with their registry row merged over
    the catalog metadata: name, group, description, folder, port), then catalog entries this bridge
    build does not wire (`wired: False`, no prefix, no settings — the admin page shows them grey
    as "available, not wired").
    """
    out: list[dict] = []
    seen: set[str] = set()
    for row in list(MODULES.values()) + list(SERVICES.values()):
        meta = _catalog_meta(row["id"])
        out.append({
            "id": row["id"],
            "name": row.get("name") or meta.get("name") or row["id"],
            "group": row.get("group") or meta.get("group") or "",
            "description": row.get("description") or meta.get("description") or "",
            "folder": meta.get("folder") or "",
            "port": meta.get("port"),
            "proxied": row["id"] in MODULES,
            "wired": True,
            **{k: v for k, v in row.items() if k not in ("name", "group", "description")},
        })
        seen.add(row["id"])
    for meta in MODULE_CATALOG:
        if meta["id"] in seen:
            continue
        out.append({
            "id": meta["id"],
            "name": meta.get("name") or meta["id"],
            "group": meta.get("group") or "",
            "description": meta.get("description") or "",
            "folder": meta.get("folder") or "",
            "port": meta.get("port"),
            "proxied": not meta.get("service", False),
            "wired": False,
            "prefix": "",
            "capabilities": [],
            "settings": [],
        })
    return out


def module_row(module_id: str):
    """One catalog row by id (proxied lane or backend service), or None."""
    return MODULES.get(module_id) or SERVICES.get(module_id)


def row_for(path: str):
    """The registry row whose prefix matches `path` (bare `/gigs` included), or None."""
    for row in MODULES.values():
        prefix = row["prefix"]
        if path == prefix.rstrip("/") or path.startswith(prefix):
            return row
    return None
