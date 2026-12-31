# ndlb

Integration of Navidrome, Lidarr, Tempus and Feishin. Players can check charts, DJ sets, remixes,
gigs, missing albums and one-tap fetch the missing items.

Bridge and services for a Navidrome + Lidarr library. Clients:
[feishin-ndlb](https://github.com/ppuksi/feishin-ndlb) (desktop) and
[tempus-ndlb](https://github.com/ppuksi/tempus-ndlb) (Android), each in its own repo.

![Discover page: similar artists, artist cards, top songs, similar songs](docs/demo/discover.gif)

## Layout: one bridge, modules beside it

The bridge is the only thing you have to run: it is the single access point the clients talk to
(one URL, one token). Everything else is a **module** under `modules/`, optional and separate
processes the bridge fronts or calls:

| piece | port | what it does |
|---|---|---|
| `bridge/` | 8687 | the core: HTTP API the clients call, module registry, settings, caches |
| `modules/musicdb/` | 8691 | module · cache for artists, discography, charts, mixes, remixes; background refresh |
| `modules/gigs/` | 8692 | module · gig and festival calendar (proxied at `/gigs/*`) |

Modules are opt-in: an empty URL for a module means it is off and the bridge keeps working
without it. Adding the next module is one row in `bridge/ndlb/registry.py` plus two config
constants (`docs/MODULES.md`), and it shows up on the bridge's own module page.

## The module page

`GET /admin` (also `/admin/`) on the bridge is a small self-contained page that shows the whole module map:
installed modules in white, not-installed ones in grey, and for the selected module its
description, live status and its settings (save with the bridge token). `GET /admin/state` is
the same data as JSON, `POST /admin/settings` saves one module's settings into
`STATE_DIR/modules.json` (a saved value wins over the env constant; an empty value clears the
override and the env applies again).

How each service starts, what to configure and how to reset its state: `docs/SERVICES.md`.

## Features

![Artist page: request a missing album, 30s preview, remixes](docs/demo/artist.gif)

![Top Lists: four charts, download, preview, remixes](docs/demo/charts.gif)

![DJ Sets: tracklist, mixed-bag search](docs/demo/djsets.gif)

![Gigs & Festivals: filters, list, calendar](docs/demo/gigs.gif)

![Settings: the ndlb pane](docs/demo/settings.gif)

- **Discover**: similar artists and albums, genre hub, artist page (discography, missing albums),
  catalogue search
- **Top Lists**: charts with owned / missing flags. 30 of the 45 chart lanes work out of the
  box (Deezer genre charts and playlists, Spotify via kworb, Hardstyle.com); the Beatport and
  Traxsource lanes need a page fetcher you run yourself (see `docs/FETCHERS-OPTIONAL.md`)
- **DJ Sets**: DJ set search (YouTube, Mixcloud, SoundCloud, podcast/RSS feeds, hearthis.at,
  NTS Radio, house-mixes), weekly shows (follow them, hide the built-in ones), collections,
  mixed bag
- **Remixes**: a track's remix and extended versions from seven sources (iTunes, Deezer,
  SoundCloud, MusicBrainz, mixlane; Beatport and Discogs fill gaps when those are configured),
  owned rows flagged, one-tap Fetch per row, reload with `refresh=1`
- **Cover art**: release-group covers fetched once and cached by the bridge (`/cover`: Cover
  Art Archive, then Deezer, then iTunes)
- **Gigs & Festivals**: gigs and festivals around a chosen location (optional service: starts
  with the `gigs` compose profile, see Install)
- **Requests**: album, discography, or a single track
- **Missing albums**: artist page, MusicBrainz discography against the library

## Install

Needs a Navidrome with a user, a Lidarr with an API key, Docker with Compose (v2, the
`docker compose` plugin).

1. `git clone https://github.com/ppuksi/ndlb && cd ndlb`, then `cp .env.example .env`
2. Fill in `NAVIDROME_URL`, `NAVIDROME_USER`, `NAVIDROME_PASS`, `LIDARR_URL`, `LIDARR_API_KEY`,
   `BRIDGE_TOKEN` (`openssl rand -hex 32`), `MB_API` (MusicBrainz contact string, e.g.
   `ndlb/0.2 (you@example.com)`).
   Set `BIND_ADDR=0.0.0.0` if the clients run on other machines (phone, desktop); it defaults
   to `127.0.0.1`, which only this machine can reach.
3. `docker compose up -d --build`
4. `curl -s localhost:8687/status` (a JSON status; `"healthy": true` once the first Navidrome
   sync has run). Open `http://host:8687/admin` in a browser for the module page: what is
   installed, what answers, and the settings of each module (saved with the bridge token).
5. Client: install one of the two clients, then Settings -> ndlb -> Bridge URL
   (`http://host:8687`) and the same `BRIDGE_TOKEN`.
   - [tempus-ndlb](https://github.com/ppuksi/tempus-ndlb) (Android): an APK is attached to
     each release.
   - [feishin-ndlb](https://github.com/ppuksi/feishin-ndlb) (desktop): build from source
     (see its README; on a flatpak install the built `out/` replaces the app's `app.asar`).
6. Optional Gigs service: `docker compose --profile gigs up -d --build`. It starts with the
   Finnish event sources (LinkedEvents, Tiketti, Klubitus, GoFestivals) and the European
   festival index; add `GIGS_RA_AREAS` (Resident Advisor area ids) for RA coverage and set
   `GIGS_HOME_LAT` / `GIGS_HOME_LON` / `GIGS_HOME_LABEL` for the distance sort (default
   Helsinki). Setup, the RA id lookup and state/reset: `docs/SERVICES.md`.

## Exposure and auth

The compose file publishes the ports on `127.0.0.1` unless `BIND_ADDR` is set. Docker's
published ports bypass the host firewall (ufw/iptables), so `BIND_ADDR=0.0.0.0` means every
interface on that host, and on a VPS that is the internet. Do not do that without a firewall
or a VPN in front.

- **POST** routes (`/sync` `/reap` `/request` `/request-discography` `/request-artist`
  `/escalate` `/mix-fetch` `/track` `/follow` `/mix-feeds`) need `X-NDLB-Token` or an
  `Origin` on `ALLOWED_ORIGINS`. A loopback caller with no `Origin` is accepted too, so
  `curl` from the host works; do not put a reverse proxy in front of the bridge, because
  then every caller looks like loopback.
- **GET** reads are open on the LAN (the clients read without a token), except `/libpreview`,
  which returns a Navidrome credential URL and needs the same guard as the POSTs. Open reads
  include library contents (`/missing`, `/history`, `/recent`, `/artist`). The bind default
  and the CORS rule below are what keep them private.
- **CORS**: an answer carries `Access-Control-Allow-Origin` only for an `Origin` listed in
  `ALLOWED_ORIGINS`; there is no wildcard, and a preflight from any other origin is refused.
  Set `ALLOWED_ORIGINS` to your Navidrome origin if you use the browser panel.
- **Startup**: the bridge refuses to start when `BRIDGE_TOKEN` and `ALLOWED_ORIGINS` are both
  empty, and logs its bind address and auth mode on boot.

## Configuration

Necessary:

| variable | what |
|---|---|
| `NAVIDROME_URL` / `NAVIDROME_USER` / `NAVIDROME_PASS` | library |
| `NAVIDROME_PREVIEW_USER` / `NAVIDROME_PREVIEW_PASS` | optional: a separate (non-admin) Navidrome account for `/libpreview` stream links, so a leaked preview URL is not the bridge's own user; set both or neither (a half-set pair is refused: the client sees a 502 `upstream lookup failed` and the reason is in the bridge log), both empty = use `NAVIDROME_USER`/`NAVIDROME_PASS` |
| `NAVIDROME_PUBLIC_URL` | optional: the Navidrome URL clients use for the `/libpreview` stream link (set it when the bridge talks to Navidrome on loopback but clients reach it on the LAN; defaults to `NAVIDROME_URL`) |
| `LIDARR_URL` / `LIDARR_API_KEY` | missing albums, request queue |
| `BRIDGE_TOKEN` | shared secret on client POSTs and `/libpreview` (`X-NDLB-Token`) |
| `ALLOWED_ORIGINS` | browser origins allowed to read answers and POST without the token (the panel) |
| `MB_API` | MusicBrainz user-agent contact string |
| `BIND_ADDR` | host address the compose ports are published on (default `127.0.0.1`) |
| `LISTEN_HOST` | bind address inside the process (default `127.0.0.1`, compose sets `0.0.0.0`) |

Everything else: `docs/ARCHITECTURE.md` (pacing, TTLs, optional services), and
`docs/FETCHERS.md` if you want to add a source of your own to musicdb or gigs.

Common extras:

- `MUSICDB_ENABLED=false`: no cache, every read is a live lookup. Slower.
- `KIWIX_URL`: local Kiwix Wikipedia mirror for artist bios; without it the public Wikipedia API
  is used.
- `GIGS_*`: gigs service config, see `docs/SERVICES.md` and `modules/gigs/README.md`. The bridge proxy
  needs `GIGS_URL` (base URL of the gigs service; empty = the module is not configured) and
  `GIGS_TIMEOUT` (seconds, default 8); it then forwards `/gigs/*` verbatim and lists the module in
  `/modules`.
- `musicdb`: runs with the bridge in the compose file; env and API in `modules/musicdb/README.md`,
  compose notes in `docs/SERVICES.md`.
- `DISCOGS_TOKEN` (or `DISCOGS_KEY` + `DISCOGS_SECRET`): Discogs lookups for missing albums
  and remix rows; without it those keys are skipped (or slower).
- `OPENANY_API_KEY`: paid fallback gateway for 1001Tracklists tracklists when no phonefetch
  fetcher is configured (1 credit per tracklist). See `docs/FETCHERS-OPTIONAL.md`.

## API

GET: `/status` `/db-status` `/missing` `/importable` `/discover` `/similar` `/similar-albums`
`/genre-hub` `/artist` `/release-group` `/top-songs` `/similar-songs` `/latest` `/dj-sets`
`/recent` `/shows` `/adjacent-artists` `/tracklist` `/search` `/genre` `/search-tracks`
`/charts` `/remixes` `/mixes` `/lib-mixes` `/mix-meta` `/mix-job` `/preview` `/movers`
`/history` `/libpreview` `/artist-image` `/cover` `/mix-engines` `/mix-feeds` `/follow`
`/chart-catalog` `/views` `/views/<name>` `/track/<job id>` `/modules` `/admin` `/admin/state`.

`/modules` reports the module registry: for each proxied lane (today: `gigs`) whether it is
configured and reachable, its prefix, contract version and capabilities, plus the bridge-level
`capabilities` list (`modules:v1`, `chart-catalog`, `mix-engines`, `genre-hub`, `views`) a client
can feature-detect from. It answers liveness only, never an upstream payload.
Backend services (musicdb) are not proxied lanes and do not appear in `/modules`; they are
listed — with their settings — on the module page (`/admin`, `/admin/state`).

Adding a lane is one row in `bridge/ndlb/registry.py` plus its two `ndlb.config` constants — the
router, the passthrough proxy, `/modules` and the CORS methods all read the row. The fields, what
the bridge does for you (any path under the prefix, any query, raw bytes back, status pass-through)
and the v1 limits are in `docs/MODULES.md`.

`/views` is the index of the per-page JSON specs the desktop client renders, and `/views/<name>`
one spec (`charts`, `album`, `artist`, `discover`, `discover-tag`): a page described as data —
endpoint refs, blocks, slots, formatters and widgets from a closed vocabulary — so the client
draws it without a hand-written body. A spec may also declare `urlParams` (the Discover page's
`tab`), page params the client mirrors into the URL query so Back lands on the tab you left.
`views` is the newest capability in `/modules`. A page whose hand-written twin has been retired
(`charts`, `album`, `artist`, `discover`) cannot fall back: a client whose bridge does not serve a
valid spec for it shows a note naming the spec it needs instead of the page (the spec is asked for
again after 30 s, so a bridge update is picked up without restarting the client).

`/chart-catalog` is the bridge's own chart list: every chart in `CHART_GENRES` with its label
and kind, the default chart key, and the `tag_aliases` map `/genre-hub` resolves a tag with. It
is pure data (no upstream call), so clients read the chart list and the tag lane from here
instead of carrying their own copy. A registered prefix (`/gigs/*`) is forwarded to its `GIGS_URL` verbatim
(GET open, POST and DELETE token guarded) and is listed under the same module name.

POST (token guarded): `/sync` `/reap` `/request` `/request-discography` `/request-artist`
`/escalate` `/mix-fetch` `/track` `/follow` `/mix-feeds` `/admin/settings`.

gigs service: `GET /gigs/events` (`lat`/`lon`/`label` or `loc=<saved id>` as the origin),
`GET/POST/DELETE /gigs/locations`, `GET /gigs/festival-lookup?names=a|b`, `POST
/gigs/festival-manual`, `GET /gigs/event`, `GET /gigs/ics`, `GET /gigs/status`.

Field reference: `docs/DISCOVER-CONTRACT.md`.

## Tests

Source layout (thin `bridge.py` entrypoint + the `ndlb/` package and its dependency
layers): `docs/ARCHITECTURE.md`, section "Package layout".

```bash
python3 -m unittest discover -s tests -v
```

`tests/test_bridge_auth.py` starts the bridge handler in-process (no Navidrome or Lidarr
needed) and checks the access rules: boot refusal with no token and no origins, `/libpreview`
403 without a token, a disallowed `Origin` POST 403, preflight refused for an unknown origin,
no wildcard `Access-Control-Allow-Origin`, and a non-JSON `Content-Type` refused with 415.

`tests/test_services.py` starts the gigs service and the musicdb cache on a scratch directory
and a free port, then checks a handful of routes over HTTP: status and event sections, a
hand-kept festival date round trip, saved locations, an empty-library read, and the token
guard on POST. No network and no Navidrome/Lidarr needed.

The rest of the suite: `test_modules_conformance.py` (module contract against a fake upstream),
`test_catalog.py` (the module catalog: described, wired, unwired), `test_chart_catalog.py`
(every chart lane has a label and kind), `test_views.py` / `test_views_tag.py` (page
specs and tag resolution) and `test_preview_creds.py` (`/libpreview` credential
handling). Everything is stdlib only and offline.

## Mix sources

`GET /mixes?q=&source=`:

| source | searches |
|---|---|
| `youtube` | YouTube |
| `mixcloud` | Mixcloud (public search API, no key) |
| `soundcloud` | SoundCloud |
| `podcast` | podcast RSS feeds (`/mix-feeds`, RA Podcast feed built in) |
| `itunes` | Apple Podcasts (iTunes Search API) |
| `hearthis` | hearthis.at |
| `nts` | NTS Radio |
| `house-mixes` | house-mixes.com |
| `mixed` | top N from each enabled engine, reciprocal rank fusion; `sources=a,b,c&perSource=4` |

## Chart parsers

Parsers are included and fetchers are not (`docs/FETCHERS-OPTIONAL.md`). Lanes that work
without a fetcher: the 16 Deezer genre charts (`kind=chart`), the 8 Deezer playlist lanes
(`kind=playlist`), the 4 Spotify charts read from kworb.net and the 2 Hardstyle.com top-100
pages (plain HTTP GET inside the bridge). The 15 lanes that need a fetcher (browserfetch):
12 Beatport top-100s, Beatport top-100 releases and 2 Traxsource lists. Without a fetcher
those 15 stay empty and the rest works.

## Docs

| doc | what it covers |
|---|---|
| `docs/ARCHITECTURE.md` | source layout, pacing, TTLs, optional services |
| `docs/DISCOVER-CONTRACT.md` | the field reference for the discover / artist / chart answers |
| `docs/MODULES.md` | writing a module: registry row, settings, the module page, the catalog |
| `docs/FETCHERS.md` | writing a data source inside musicdb or gigs (common contract + skeletons) |
| `docs/FETCHERS-OPTIONAL.md` | the external page fetchers (browserfetch, phonefetch, tracklane, mixlane) |
| `docs/MIX-SOURCES.md` | the DJ-set and mix sources |
| `docs/SERVICES.md` | start/stop, configuration, state and reset for each service |
| `docs/API-PRACTICES.md` | the API rules the bridge is audited against |

## Contributing

Issues and pull requests are welcome: `CONTRIBUTING.md` says how a change is reviewed, what a
contributed module has to bring, and what deliberately stays out of the repo. Bug, feature
and module-proposal templates are in `.github/ISSUE_TEMPLATE/`.

## Licence and credits

MIT, see `LICENSE`. Clients are GPL-3.0 forks of their upstream projects.

API rules the bridge is audited against: `docs/API-PRACTICES.md`.

Metadata: MusicBrainz, Deezer, iTunes, Discogs, ListenBrainz, Wikipedia / Wikidata, Cover Art
Archive. Keep the default pacing.
