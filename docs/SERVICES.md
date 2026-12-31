# Services

The compose file in the repo root runs three services. Only the bridge is required.

| service | port | required | state (volume → path) | how it starts |
|---|---|---|---|---|
| `bridge` | 8687 | yes | `bridge-state` → `/state` (caches, `discover.db`) | `docker compose up -d --build` |
| `musicdb` | 8691 | recommended | `musicdb-state` → `/srv/musicdb/music.db` | same command (compose starts it) |
| `gigs` | 8692 | optional | `gigs-state` → `/srv/gigs/gigs.db` | `docker compose --profile gigs up -d --build` |

The bridge reads the services it is configured for: `MUSICDB_URL=http://musicdb:8691` is set in
the compose file, and the clients get the gigs base URL from the app settings.

## musicdb

Artist/discography/charts/mixes/remixes cache with a background refresh worker, so the bridge
does not call MusicBrainz, Deezer and the other sources on every page view.

- Start/stop: `docker compose up -d` starts it with the bridge; `docker compose stop musicdb`
  stops it; `docker compose start musicdb` brings it back.
- Nothing to configure beyond `.env` (it uses the same `NAVIDROME_*` credentials; the optional
  `DISCOGS_TOKEN` raises the Discogs rate limit). `MUSICDB_ENABLED=false` in `.env` makes the
  bridge skip it entirely and do live lookups instead (slower, but works).
- Health: `curl -s localhost:8691/health` → `{"ok": true, ...}` with row counts.
- State/reset: the database lives in the `musicdb-state` volume. `docker compose down -v`
  removes the volumes too (all three services), so the caches start empty on the next up.
  To reset only this one: `docker volume ls | grep musicdb`, `docker volume rm <name>`,
  then `docker compose up -d musicdb`.
- Its own README (`modules/musicdb/README.md`) has the HTTP API and every `MUSICDB_*` knob.

## gigs

Gig and festival calendar: events from Resident Advisor, the LinkedEvents (hel.fi) API, the
festival date index and venue pages, with distance from a location and which line-up artists
you own (marked against the bridge/library).

- Start/stop: it sits behind a compose profile, so the default `docker compose up` does not
  start it. `docker compose --profile gigs up -d --build` does; later
  `docker compose --profile gigs up -d` (or `docker compose start gigs`) is enough.
- Configure in `.env` (all optional, but the tab stays empty without a location and a source):
  - `GIGS_HOME_LAT` / `GIGS_HOME_LON` / `GIGS_HOME_LABEL`: your home location (the default is
    Helsinki). The clients can also pass their own origin.
  - `GIGS_RA_AREAS`: comma-separated Resident Advisor area ids (integers). Find an id with the
    public RA GraphQL endpoint:
    `curl -s -X POST https://ra.co/graphql -H 'Content-Type: application/json' -d '{"query":"{areas(searchTerm:\"Helsinki\"){id name}}"}'`
    → `{"data":{"areas":[{"id":"407","name":"Helsinki"}]}}`.
  - `GIGS_FESTIVAL_COUNTRIES`: countries for the festival date index (default: Europe).
  - `TICKETMASTER_API_KEY` / `BANDSINTOWN_APP_ID`: optional, festival date lookup.
- The compose file points the service at the bridge and musicdb (`GIGS_LIB_BRIDGE`,
  `GIGS_LIB_MUSICDB`) so line-up artists carry the owned/adjacent flag.
- Health: `curl -s localhost:8692/gigs/status` → per-source counts and last error. A source with
  no settings stays idle and says so there.
- State/reset: the database lives in the `gigs-state` volume; the same `docker compose down -v`
  or a single-volume `docker volume rm` as above resets it.
- Its own README (`modules/gigs/README.md`) has the HTTP API and every `GIGS_*` knob.
