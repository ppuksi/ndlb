# Architecture

## Components

| service | port | role | state |
|---|---|---|---|
| `bridge` | 8687 | HTTP API the clients call. Talks to Navidrome, Lidarr, musicdb and (optionally) the fetch lanes. | `state/` directory (caches, `discover.db`) |
| `musicdb` | 8691 | canonical artist store + discovery cache. Background workers refresh artists, top songs, remixes, charts, mixes. The bridge asks musicdb first and falls back to live lookups on any error. | SQLite WAL (`music.db`) |
| `gigs` | 8692 | gig and festival calendar. Optional. | SQLite (`gigs.db`) |

Inside the repo the three are separate directories with their own `Dockerfile`; the compose
file builds them and wires them together.

## Request flow

```
client --(X-NDLB-Token on POST)--> bridge --(loopback / token)--> musicdb
                                      |
                                      +--> Navidrome (GET /rest/*): what is owned
                                      +--> Lidarr (API v1): missing albums, request queue
                                      +--> MusicBrainz / Deezer / iTunes / Discogs / ListenBrainz
                                      +--> optional fetch lanes (see fetchers-optional.md)
```

Reads that depend only on the library (`/missing`, `/latest`, `/recent`) are answered from
Navidrome + Lidarr. Reads that need catalogue data (`/artist`, `/top-songs`, `/charts`,
`/remixes`, `/dj-sets`, `/mixes`, `/discover`) go through musicdb's cache when it is up. The
bridge treats musicdb as an optional accelerator, not a dependency.

## Environment reference

The bridge reads a lot of TTL and pacing knobs; the ones that matter for a new install:

| variable | default | meaning |
|---|---|---|
| `NAVIDROME_URL` `NAVIDROME_USER` `NAVIDROME_PASS` | (required) | Subsonic/Navidrome API + user |
| `NAVIDROME_PUBLIC_URL` | empty (= `NAVIDROME_URL`) | the Navidrome base the `/libpreview` stream link points at, when clients reach Navidrome on a different address than the bridge does |
| `LIDARR_URL` `LIDARR_API_KEY` | (required) | Lidarr base URL and key |
| `MB_API` | (required by etiquette) | contact string for the MusicBrainz User-Agent |
| `BRIDGE_TOKEN` | empty (and then `ALLOWED_ORIGINS` must be set) | every POST and `/libpreview` must carry `X-NDLB-Token`; the bridge refuses to start when this and `ALLOWED_ORIGINS` are both empty; loopback POSTs with no Origin are allowed |
| `ALLOWED_ORIGINS` | empty | comma-separated browser origins allowed to READ answers (CORS, echoed exactly, never `*`) and to POST without a token |
| `LISTEN_HOST` | `127.0.0.1` | bind address of the bridge process (compose sets `0.0.0.0` inside the container; the host exposure is `BIND_ADDR`) |
| `BIND_ADDR` | `127.0.0.1` | compose-only: host address the ports are published on |
| `LISTEN_PORT` | 8687 | bridge port |
| `STATE_DIR` | `/state` | caches and the discovery DB |
| `DISCOGS_TOKEN` (or `DISCOGS_KEY` + `DISCOGS_SECRET`) | empty | optional Discogs lookups; a key pair raises the rate limit |
| `MUSICDB_ENABLED` `MUSICDB_URL` `MUSICDB_TOKEN` | `true` / `http://musicdb:8691` | the cache |
| `DB_ENABLED` | `true` | when false, every read is a live lookup (slow but works) |
| `KIWIX_ENABLED` `KIWIX_URL` | `false` | local Kiwix Wikipedia mirror for biographies |
| `SEARXNG_URL` | empty | SearXNG JSON endpoint for the artist lookup fallback |
| `BROWSERFETCH_URL` `BROWSERFETCH_TOKEN` | empty | optional, your own fetcher (see fetchers-optional.md) |
| `TRACKLANE_URL` `TRACKLANE_TOKEN` | empty | optional, single-track fetcher |
| `MIXLANE_URL` `MIXLANE_TOKEN` | empty | optional, DJ-set fetcher |
| `MIX_PER_SOURCE` | 4 | mixed-bag default: rows asked per engine (client can override with `perSource`) |
| `PODCAST_MIX_TTL` | 21600 | seconds a parsed RSS feed is held in memory |
| `ITUNES_MIX_TTL` | 21600 | seconds an iTunes Search answer is cached (calls are paced 3.2 s apart) |
| `PHONEFETCH_URL` `PHONEFETCH_TOKEN` | empty | optional, a second page fetcher (Android Chrome over adb) |
| `OPENANY_API_KEY` `OPENANY_BASE` | empty | optional paid gateway for 1001Tracklists tracklists when phonefetch is not set |
| `DISCOVER_ENABLED` `DISCOVER_LIMIT` `DISCOVER_TTL` | true | discovery fan-out limits |
| `MB_MIN_INTERVAL` | 1.2 | seconds between MusicBrainz calls (shared limiter) |
| `LOOKUP_DELAY_SECONDS` `MAX_BACKOFF_SECONDS` | 0.5 / 21600 | Lidarr lookup pacing and name backoff |

musicdb uses the `MUSICDB_*` namespace (`MUSICDB_HOME`, `MUSICDB_DB`, `MUSICDB_PORT`,
`MUSICDB_TOKEN_FILE`, TTL and interval knobs, plus Navidrome credentials and the optional
KIWIX / MIXLANE URLs). Its own README documents each.

gigs uses `GIGS_*` (`GIGS_HOME`, `GIGS_DB`, `GIGS_PORT`, `GIGS_HOME_LAT` / `GIGS_HOME_LON`,
`GIGS_FUTURE_DAYS`, `GIGS_RA_AREAS`, `TICKETMASTER_API_KEY`, `BANDSINTOWN_APP_ID`).

## Service auth

Every service-to-service call carries a header token:

| caller → callee | header |
|---|---|
| client → bridge | `X-NDLB-Token` |
| bridge → musicdb | `X-MusicDB-Token` |
| bridge → tracklane | `X-Track-Token` |
| bridge → mixlane | `X-Mix-Token` |
| bridge → browserfetch | `X-BF-Token` |
| bridge → phonefetch | `X-PF-Token` |

A callee with no configured token accepts loopback unauthenticated. The bridge itself does
not: it refuses to start with no token and no origin allowlist. A loopback peer with no
Origin is accepted on the bridge as well, so do not put a reverse proxy in front of it: a
proxy on the same host makes every internet caller look like loopback. Never expose these
ports to the internet; put a VPN in front if remote access is needed.

Request rules on the bridge: POST bodies must be `Content-Type: application/json`, at most
64 KB, and a JSON object; a wrong content type is 415, a bad size 400/413. A POST-only path
requested with GET is 405. Client-visible errors are a fixed line; the detail goes to the log.

## API surface

GET reads (all idempotent):

- library: `/missing` `/importable` `/latest` `/recent` `/search` `/search-tracks` `/genre` `/movers` `/history`
- discovery: `/discover` `/similar` `/similar-albums` `/genre-hub` `/adjacent-artists`
- artist: `/artist` `/release-group` `/top-songs` `/similar-songs` `/artist-image` `/cover`
- listening: `/charts` `/remixes` `/dj-sets` `/mixes` `/lib-mixes` `/shows` `/tracklist`
  `/mix-meta` `/mix-job` `/preview` `/libpreview`
- mix engines: `/mix-engines` (engines + perSource + feeds), `/mix-feeds` (the podcast engine's
  feeds, defaults flagged), `/follow` (the weekly-show follow list)
- ops: `/status` `/db-status`

POST actions (token guarded): `/sync` `/reap` `/request` `/request-discography`
`/request-artist` `/escalate` `/mix-fetch` `/track` `/follow` `/mix-feeds`.

gigs service: `GET /gigs/events` (`lat`/`lon`/`label` or `loc=<saved id>` as the distance
origin), `GET/POST/DELETE /gigs/locations` (saved origins), `GET /gigs/festival-lookup?names=a|b`
(festival dates), `POST /gigs/festival-manual` (add or edit one), `GET /gigs/event`,
`GET /gigs/ics`, `GET /gigs/status`.

`GET /shows` items carry `latestDate` (newest upload) beside `latest`, so shows without an episode
number (ASOT Yearmix, Essential Mix) still have a date.

Field-level shapes, including optional keys, are in `DISCOVER-CONTRACT.md` (written from the
clients' side: it is the contract both `feishin-ndlb` and `tempus-ndlb` are coded against).

## Pacing and caching

Upstream services are shared, rate-limited public APIs. The bridge paces MusicBrainz
(`MB_MIN_INTERVAL`), holds a per-request backoff, and caches every discovery read in
`discover.db` with per-kind retention (`DB_RETENTION_*`). The mix engines keep their own
small caches: RSS feeds `PODCAST_MIX_TTL`, iTunes Search `ITUNES_MIX_TTL` with the API calls
serialised at one per 3.2 s (about the 20/min the Search API allows). Chart warming is on by
default (`CHARTS_WARM_ENABLED=1`); a background worker refreshes every chart lane twice a day,
so a cold chart answers `pending: true` first and the list follows. Set `CHARTS_WARM_ENABLED=0`
if you do not want the bridge running warm; the 15 fetcher-backed lanes then stay empty.

Chart rows that carry no preview of their own are filled from Deezer (a paced track search, then an
album search for release rows) and, when Deezer has no match, from iTunes. The iTunes leg shares
the same 3.2 s pacing and runs in the background after the chart is already served (a cold refresh
takes the Deezer pass inline and the iTunes pass lands a minute later). Two knobs: the number of
iTunes lookups one chart pass may spend (`CHART_ITUNES_FILL_MAX`, default 40) and how long a
lookup that found nothing is remembered before it is retried (`CHART_PREVIEW_MISS_TTL` seconds,
default 21600 — a pre-order is released and then matches). A provider error is never cached.

## Package layout

`bridge/bridge.py` is a thin entrypoint (~33 lines): it puts its own directory on `sys.path`, then
re-exports `Handler` and `main` so that `python bridge.py` and loading the file by path
(`tests/test_bridge_auth.py` uses `spec_from_file_location`) both work. Everything else lives in the
`ndlb` package beside it:

| package | what | layer |
|---|---|---|
| `ndlb/config.py` | every `os.environ` read, constants, `BridgeError` | 0 |
| `ndlb/cache.py` | JSON file caches, TTL helpers | 1 |
| `ndlb/store.py` | `discover.db` schema, hit/stale/queue/refresh workers, retention | 1 |
| `ndlb/parsers/` | pure HTML -> rows parsers (charts, tracklist, misc) | 1 |
| `ndlb/upstream/` | one HTTP client per service (navidrome, lidarr, musicdb, deezer, musicbrainz, itunes, discogs, wiki, lanes, covers) | 2 |
| `ndlb/domain/` | feature logic: missing, discover, artist, charts, remixes, mixes, requests, shows, preview | 3 |
| `ndlb/http.py` | `HttpBase`: transport, CORS/auth helpers, `do_OPTIONS`, the two shared routers | 4 |
| `ndlb/routes/` | `ReadRoutes` (`do_GET` + its methods), `WriteRoutes` (`do_POST`), and `Handler` = their composition | 4 |
| `ndlb/app.py` | `main()`, `sync_loop`, boot refusal, thread start, server bind | 5 |

Dependency rule: a module may import only from a layer `<=` its own; `config.py` is the only file
that reads `os.environ`; `http.py` imports `config` only. `ndlb/domain/*` modules have a few cyclic
edges between each other; those imports sit at the bottom of the file (a comment marks them) so a
module-level import cannot deadlock the cycle.

Deployment is still one process (`python bridge.py`), the same env names, the same `state/`
directory. The Dockerfile copies the entrypoint, `ndlb/` and `panel.user.js`.
