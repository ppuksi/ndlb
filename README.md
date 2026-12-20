# ndlb

Integration of Navidrome, Lidarr, Tempus and Feishin. Players can check charts, DJ sets, remixes,
gigs, missing albums and one-tap fetch the missing items.

Bridge and services for a Navidrome + Lidarr library. Clients: `feishin-ndlb` (desktop) and
`tempus-ndlb` (Android), each in its own repo.

![Discover page: similar artists, artist cards, top songs, similar songs](docs/demo/discover.gif)

## Services

| directory | port | what it does | required |
|---|---|---|---|
| `bridge/` | 8687 | HTTP API the clients call | yes |
| `musicdb/` | 8691 | cache for artists, discography, charts, mixes, remixes; background refresh | recommended |
| `gigs/` | 8692 | gig and festival calendar | optional |

## Features

![Artist page: request a missing album, 30s preview, remixes](docs/demo/artist.gif)

![Top Lists: four charts, download, preview, remixes](docs/demo/charts.gif)

![DJ Sets: tracklist, mixed-bag search](docs/demo/djsets.gif)

![Gigs & Festivals: filters, list, calendar](docs/demo/gigs.gif)

![Settings: the ndlb pane](docs/demo/settings.gif)

- **Discover**: similar artists and albums, genre hub, artist page (discography, missing albums),
  catalogue search
- **Top Lists**: charts with owned / missing flags
- **DJ Sets**: DJ set and remix search, weekly shows, collections, mixed bag
- **Gigs & Festivals**: gigs and festivals around a chosen location
- **Requests**: album, discography, or a single track
- **Missing albums**: artist page, MusicBrainz discography against the library

## Install

Needs a Navidrome with a user, a Lidarr with an API key, Docker with Compose.

1. `cp .env.example .env`
2. Fill in `NAVIDROME_URL`, `NAVIDROME_USER`, `NAVIDROME_PASS`, `LIDARR_URL`, `LIDARR_API_KEY`,
   `BRIDGE_TOKEN`, `MB_API` (MusicBrainz contact string).
3. `docker compose up -d --build`
4. `curl -s localhost:8687/status`
5. Client: Settings -> ndlb -> Bridge URL (`http://host:8687`) and the same `BRIDGE_TOKEN`.

Ports 8687, 8691, 8692 are LAN only. Do not expose them to the internet.

## Configuration

Necessary:

| variable | what |
|---|---|
| `NAVIDROME_URL` / `NAVIDROME_USER` / `NAVIDROME_PASS` | library |
| `LIDARR_URL` / `LIDARR_API_KEY` | missing albums, request queue |
| `BRIDGE_TOKEN` | required on client POSTs (`X-NDLB-Token`) |
| `MB_API` | MusicBrainz user-agent contact string |

Everything else: `docs/ARCHITECTURE.md` (pacing, TTLs, optional services).

Common extras:

- `MUSICDB_ENABLED=false`: no cache, every read is a live lookup. Slower.
- `KIWIX_URL`: local Kiwix Wikipedia mirror for artist bios; without it the public Wikipedia API
  is used.
- `GIGS_*`: gigs service config, see `gigs/README.md`.

## API

GET: `/status` `/db-status` `/missing` `/importable` `/discover` `/similar` `/similar-albums`
`/genre-hub` `/artist` `/release-group` `/top-songs` `/similar-songs` `/latest` `/dj-sets`
`/recent` `/shows` `/adjacent-artists` `/tracklist` `/search` `/genre` `/search-tracks`
`/charts` `/remixes` `/mixes` `/lib-mixes` `/mix-meta` `/mix-job` `/preview` `/movers`
`/history` `/libpreview` `/artist-image` `/mix-engines` `/mix-feeds` `/follow`.

POST (token guarded): `/sync` `/reap` `/request` `/request-discography` `/request-artist`
`/escalate` `/mix-fetch` `/track` `/follow` `/mix-feeds`.

gigs service: `GET /gigs/events` (`lat`/`lon`/`label` or `loc=<saved id>` as the origin),
`GET/POST/DELETE /gigs/locations`, `GET /gigs/festival-lookup?names=a|b`, `POST
/gigs/festival-manual`, `GET /gigs/event`, `GET /gigs/ics`, `GET /gigs/status`.

Field reference: `docs/DISCOVER-CONTRACT.md`.

## Tests

```bash
python3 -m unittest discover -s tests -v
```

`tests/test_services.py` starts the gigs service and the musicdb cache on a scratch directory
and a free port, then checks a handful of routes over HTTP: status and event sections, a
hand-kept festival date round trip, saved locations, an empty-library read, and the token
guard on POST. No network and no Navidrome/Lidarr needed; the bridge itself is not started
here (its routes need a library).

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

Parsers included. Fetchers not included (`docs/OPTIONAL-FETCHERS.md`). Without a fetcher the
chart rows stay empty, the rest works.

## Licence and credits

MIT, see `LICENSE`. Clients are GPL-3.0 forks of their upstream projects.

Metadata: MusicBrainz, Deezer, iTunes, Discogs, ListenBrainz, Wikipedia / Wikidata, Cover Art
Archive. Keep the default pacing.
