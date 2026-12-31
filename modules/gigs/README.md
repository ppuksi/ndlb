# gigs

Gig and festival calendar for the ndlb bridge. A SQLite-backed HTTP server that collects events
from public event calendars and venue sites into one row per event: date, venue, city, line-up,
distance from a chosen origin, and which line-up artists are in the library. The sources are set
by env (`GIGS_RA_AREAS` for Resident Advisor area ids, `GIGS_FESTIVAL_COUNTRIES` for the festival
date index).

Pure Python standard library, one HTTP server, one worker thread that refreshes the sources.

## Docker (compose)

In the ndlb compose file it sits behind the `gigs` profile:
`docker compose --profile gigs up -d --build`. State is the `gigs-state` volume; how to
reset it and the full setting list for a compose install are in `docs/SERVICES.md`. The
compose file also points it at the bridge and musicdb (`GIGS_LIB_BRIDGE`, `GIGS_LIB_MUSICDB`)
so line-up artists carry the owned/adjacent flag.

By default the built-in sources run: LinkedEvents (hel.fi), Tiketti, Klubitus, Kide, Ticketmaster,
GoFestivals and Biletti, plus the festival date index (`GIGS_FESTIVAL_COUNTRIES`, Europe). `GIGS_RA_AREAS` adds Resident
Advisor; the area ids are integers and can be looked up with the public RA GraphQL endpoint:

    curl -s -X POST https://ra.co/graphql -H 'Content-Type: application/json' \
      -d '{"query":"{areas(searchTerm:\"Helsinki\"){id name}}"}'
    # -> {"data":{"areas":[{"id":"407","name":"Helsinki"}]}}

Bare run (no Docker):

    GIGS_HOME=/srv/gigs GIGS_PORT=8692 python3 gigs_server.py

State is `$GIGS_HOME/gigs.db` (`GIGS_DB` overrides the file). `schema.sql` is applied on boot. The
first sync takes a minute or two; `GET /gigs/status` shows per-source health and counts.

## Environment

| variable | default | meaning |
|---|---|---|
| `GIGS_HOME` / `GIGS_DB` / `GIGS_PORT` | `/srv/gigs`, `$GIGS_HOME/gigs.db`, `8692` | state, file, port |
| `GIGS_HOME_LAT` / `GIGS_HOME_LON` / `GIGS_HOME_LABEL` | Helsinki (60.1699, 24.9384) | default distance origin |
| `GIGS_LIB_BRIDGE` / `GIGS_LIB_MUSICDB` | empty (compose sets `http://bridge:8687`, `http://musicdb:8691`) | bridge/musicdb URLs, to mark line-up artists you own |
| `GIGS_RA_AREAS` | empty | Resident Advisor area ids (comma separated integers; see the lookup above) |
| `GIGS_FESTIVAL_COUNTRIES` | Europe list | countries for the festival date index |
| `GIGS_FUTURE_DAYS` | 120 | how far ahead events are kept |
| `TICKETMASTER_API_KEY` / `BANDSINTOWN_APP_ID` | empty | optional; used by the festival date lookup |

Unset source settings leave that source idle.

## Adding your own source

A fetcher here is four small pieces: an env-driven source declaration, a pure parse function, a job
function that stores through the shared upsert helpers and marks source health, and one row in
`JOB_DEFS`. The common contract (both modules follow it) is in `docs/FETCHERS.md`.

## HTTP API (GET unless noted)

- `GET /gigs/events`: filters `from`, `to`, `kind` (`concert,club,festival`), `country` (`FI` or
  `NORDICS`), `q`, `radiusKm`, `match=1` (library matches only), `sort`
  (`date|distance|match`), `limit` (1..200), `offset`; origin `lat`/`lon`/`label` or
  `loc=<saved id>`. Also returns `sections`: `soon`, `festivals` (event ids).
- `GET /gigs/event?id=<id>`: one event with line-up, sources and links.
- `GET /gigs/ics`: the list as a calendar feed.
- `GET /gigs/status`: per-source health, counts, last error.
- `GET/POST/DELETE /gigs/locations`: saved distance origins (`{label, lat, lon}`).
- `GET /gigs/festival-lookup?names=a|b`: dates for named festivals.
- `POST /gigs/festival-manual`: add or edit a festival date (`{name, start, ...}`).

## Data model

`gig_event` (one row per event), `gig_venue`, `gig_lineup` (artist names, optional MusicBrainz
ids, owned/adjacent flags), `gig_event_source`, `gig_source_state` (per-source health),
`gig_geo_cache`, `gig_lib_artist`, `gig_location`, `festival_manual`.

## Licence

MIT, see the repository `LICENSE`.
