# Modules — putting a new lane behind the bridge

A **module** is another service the bridge fronts under one path prefix, or calls as a backend
service. Two exist today: `gigs` (proxied lane, `/gigs/*` → the gigs service) and `musicdb`
(backend service, called by the bridge's own routes). The bridge treats a proxied module as a
black box: it stores nothing, rewrites nothing, parses no body — it forwards the request verbatim
and copies the answer back. That is what makes a new lane cheap.

## The whole change: one row + two config constants

1. **`bridge/ndlb/registry.py`** — add a row to `MODULES`. This is the only declaration; the
   router (`routes/read.py`, `routes/write.py`), the passthrough proxy (`domain/modules.py`), the
   `/modules` envelope and the CORS `Allow-Methods` header all read the row.

   ```python
   "podcasts": {
       "id": "podcasts",
       "prefix": "/podcasts/",              # path prefix, trailing slash; bare /podcasts matches too
       "upstream": "PODCASTS_URL",          # ndlb.config constant holding the base URL
       "timeout": "PODCASTS_TIMEOUT",       # ndlb.config constant holding the timeout, seconds
       "timeout_default": 8.0,              # used while the constant is unset/0
       "auth": {"GET": "open", "POST": "token", "DELETE": "token"},
       "cache": "passthrough",              # v1: the bridge stores nothing
       "health": {"path": "/health", "budget_ms": 2000, "cache_s": 30},
       "capabilities": ["feeds:read", "subscriptions:write"],
       "contract": 1,
   },
   ```

   | field | meaning |
   |---|---|
   | `id` | key in the `/modules` envelope and in every module error body |
   | `prefix` | the prefix the router matches (`path == prefix.rstrip("/")` or `startswith(prefix)`) |
   | `upstream` | **name** of an `ndlb.config` constant (read at call time, so tests can retarget it) |
   | `timeout` / `timeout_default` | per-request timeout in seconds |
   | `auth` | per-verb `open` / `token`; drives the `Access-Control-Allow-Methods` header for the prefix (the write gate itself is the bridge's global one, see below) |
   | `cache` | `passthrough` — the only mode in v1 |
   | `health` | `{path, budget_ms, cache_s}`: the GET the `/modules` probe makes on the upstream and how long its answer is reused |
   | `capabilities` | strings a client feature-detects to decide whether to show its surface |
   | `contract` | contract version, currently `1` |

2. **`bridge/ndlb/config.py`** — the two constants the row names, read from the environment:

   ```python
   PODCASTS_URL = os.environ.get("PODCASTS_URL", "").rstrip("/")
   PODCASTS_TIMEOUT = float(os.environ.get("PODCASTS_TIMEOUT", "8") or "8")
   ```

   Empty URL = the module is reported `configured: false` in `/modules` and answers 404
   `module_unconfigured`. Nothing else in the bridge changes.

3. **Docs + env** — add the two env names to the README env table and `.env.example`. The
   publish gate (`scripts/publish_ndlb.py`, G3) reads the staged tree and fails if a route or env
   name is not named in the repo docs.

4. **Deploy** — the code is inside the container image, so rebuild:
   `cd /srv/navidrome/compose && docker compose up -d --build navidrome-lidarr-bridge`
   (an `.env`-only change needs just `up -d`).

## What you get without writing any proxy code

- **Any path under the prefix, any query**: `/podcasts/episodes/42?sort=new` goes to
  `<PODCASTS_URL>/podcasts/episodes/42?sort=new` — the upstream sees the **full prefixed path**,
  so it must serve the prefix itself (the gigs service serves `/gigs/events`, `/gigs/ics`, ...).
- **Any answer**: the upstream's status, `Content-Type` and raw bytes come back untouched — JSON,
  `text/calendar` (the gigs ICS feed), HTML, binary. Upstream 4xx/5xx pass through as-is.
- **Verbs**: `GET` (open), `POST` and `DELETE` (behind the bridge's write gate: `X-NDLB-Token`,
  an allowed `Origin`, or loopback — `routes/write.py::_write_allowed`). `PUT`/`PATCH` are not
  routed. The request body is read only for POST/PUT/PATCH, capped at `MAX_BODY_BYTES` (64 KiB;
  over → 413 `{"error": "body too large", "module": "<id>"}`), and its `Content-Type` is passed on.
- **Bridge-level failures** use one shape: `{"error": code, "module": "<id>", "detail": "..."}` —
  404 `module_unconfigured`, 502 `upstream_unavailable` (refused / DNS), 504 `upstream_timeout`.
- **`GET /modules`** gains a row: `configured`, `available`, `contract`, `prefix`, `capabilities`,
  `last_probe_ms`, `probe_age_s`, and `detail` on a failed probe. The probe is a cached
  `GET <upstream><health.path>` (budget `budget_ms`, cached `cache_s`); the upstream's own health
  payload is never forwarded.
- **CORS**: an allowed origin gets `Access-Control-Allow-Methods` from the row's `auth` verbs.
- **Views and widgets**: a `/views/<name>` spec names blocks and widgets from a closed
  vocabulary; the bridge validator (`ndlb.domain.views.validate`) checks block kinds, endpoints,
  row kinds, formatters, `when` conditions, `urlParams` and that every referenced widget is in
  `WIDGETS`. The per-widget PROP list is the client's (`kit/specRegistry.tsx` `SPEC_WIDGETS`), so
  a prop added to a bridge spec that the client's widget does not declare is refused by the
  client, not here — keep the two lists in step when adding a prop.
- **Conformance tests**: `tests/test_modules_conformance.py` ships in this repo and spins a fake
  upstream and checks the
  envelope shape, probe caching, unconfigured module, verbatim forwarding, the POST/DELETE token
  gate, raw non-JSON bytes, 502 refused, 504 slow, `refresh=1` no-cache, and that no upstream
  payload leaks through `/modules`. Copy it for the new lane:
  `python3 -m unittest discover -s tests -v`.

## What is NOT in the box (v1)

- No per-module auth: the row's `auth` map only shapes CORS and documents intent; every write
  goes through the one bridge gate.
- No path rewriting or header injection; no caching; no body parsing/validation — all of that
  belongs to the upstream service.
- One health path per module; the probe budget/interval live in the row, not in the env.
- A client still has to be taught the capability: Feishin (`src/renderer/features/ndlb/bridge.ts`)
  and Tempus (`NdlbApi`/`NdlbModules`) gate a surface on the `/modules` answer, so a bridge that
  does not serve the module hides the surface instead of erroring.

## Worked example

The `gigs` row in `bridge/ndlb/registry.py` is the reference implementation: same six fields, the
proxy is `/gigs/*` → `GIGS_URL` (see `modules/gigs/README.md` for the upstream's own HTTP API), and the
`/modules` answer on a live bridge looks like:

```json
{"api_version": 1,
 "capabilities": ["modules:v1", "chart-catalog", "mix-engines", "genre-hub", "views"],
 "modules": {"gigs": {"configured": true, "available": true, "contract": 1, "prefix": "/gigs/",
                       "capabilities": ["events:read", "locations:write"],
                       "last_probe_ms": 3, "probe_age_s": 4}}}
```

## The module page (`GET /admin`)

Every registry row (and every backend service in `SERVICES`, next to it in `registry.py`) carries
three display fields the admin page renders: `name`, a one-paragraph `description`, and a
`settings` list of the env names the module reads (`env`, `label`, `kind` = url | number | bool |
secret, `help`, optional `placeholder` / `default` / `required`). The page itself is one static
file (`bridge/ndlb/ui/admin.html`) — no build step, no dependencies.

- `GET /admin` — the page: installed modules in white, not-installed ones in grey, the selected
  module's description, live status (the same probe `/modules` uses) and a settings form.
- `GET /admin/state` — the JSON behind it (`modules[]` with `installed`, `available`, `probeMs`,
  `description`, `settings[]`; secret values are masked, never echoed in full). Both GETs are
  open reads like the rest of the GETs (LAN-only by the bind default); only the POST needs the
  bridge token.
- `POST /admin/settings` `{module, values}` (token guarded, the same write gate as every other
  POST) — saves into `STATE_DIR/modules.json`. A saved value wins over the env constant, an empty
  value clears the override. Only the names the module's `settings` list declares are accepted.

Clearing a module's URL (or the "Remove module" button) turns it off: the proxy answers 404
`module_unconfigured` and `/modules` reports `configured: false`. Setting it again ("Install
module") turns it back on — no restart, the bridge reads the effective value at call time.

## The module catalog (`MODULE_CATALOG`)

`MODULE_CATALOG` in `bridge/ndlb/registry.py` is the list of modules the project **ships** as
folders under `modules/` — one entry per folder with `id`, `name`, `group`, `description`,
`folder` and default `port`, plus `service: true` for a backend service (and `false` for a module
the bridge proxies under a prefix). It is the descriptive side; `MODULES`/`SERVICES` are the
wiring (prefix, upstream constant, settings, capabilities).

`catalog()` merges them and marks each row `wired`: a module with a registry row is wired and
installable from the admin page; a catalog entry with **no** registry row still appears there —
grey, badge `available`, "available · not wired" — with its description, folder and port, and a
note saying what to add to enable it. Nothing is invisible just because it is not wired yet.

To wire a catalog module: add the `MODULES` (proxied) or `SERVICES` (backend) row with its
settings list — the name/description/group come from the catalog entry, so the row stays short.
