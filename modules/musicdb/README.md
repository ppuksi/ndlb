# musicdb

Artist data store and cache behind the ndlb bridge: artist details, discography, similar artists,
charts, mixes and remixes, with background refresh, so the bridge does not call MusicBrainz,
Deezer and the other sources on every page view.

Pure Python standard library, SQLite on disk, one HTTP server, one worker thread.

## Docker (compose)

The ndlb compose file starts it together with the bridge (`docker compose up -d`); the bridge
talks to it at `http://musicdb:8691` (`MUSICDB_URL` is set in the compose file). Its state is
the `musicdb-state` volume (`/srv/musicdb/music.db`); `docker compose down -v` removes the
volumes too. `MUSICDB_ENABLED=false` in `.env` makes the bridge skip it and do live lookups.
Start/stop/reset details: `docs/SERVICES.md`.

Bare run (no Docker):

    MUSICDB_HOME=/srv/musicdb MUSICDB_PORT=8691 python3 musicdb_server.py

State lives at `$MUSICDB_HOME/music.db` (override with `MUSICDB_DB`). The schema in `schema.sql`
is created on boot.

## How it works

- **Reads** are answered from SQLite cache tables; a missing or stale row schedules a fetch in the
  background worker (TTL per kind, see the `MUSICDB_*_TTL` variables).
- **Writes** are enqueued with `POST /enqueue` and drained by the worker in small batches
  (`MUSICDB_BATCH`), so a burst of page views never fans out into a burst of upstream calls.
- **Sources**: MusicBrainz, Deezer, Discogs (optional `DISCOGS_TOKEN`) and the local library
  snapshot the bridge publishes; `bridge_lib.py` is a vendored copy of the bridge's rule helpers.

## Adding your own source

A chart or feed source is three small pieces: an entry in `CHART_SOURCES` / `FEED_SOURCES`, a pure
parse function, and the parser picker pointing at it — the worker then schedules it by itself. An
artist-side source is a job kind plus a queue item plus a cache table. The common contract (the
same in gigs) is in `docs/FETCHERS.md`.

## HTTP API (GET unless noted)

`/health` · `/stats` · `/artist` · `/artist-image` · `/artists` · `/album` · `/release-group` ·
`/similar` · `/similar-albums` · `/similar-stats` · `/genre` · `/genres` · `/genre-hub` ·
`/charts` · `/chart` · `/chart-history` · `/latest` · `/feed` · `/mixes` · `/remixes` ·
`/resolve` · `/tag` · `POST /enqueue`.

The bridge consumes this service over `MUSICDB_URL` (point it at `http://musicdb:8691` in the
compose file); every field the bridge reads is listed in the box values that reference it.

## Environment

| variable | default | meaning |
|---|---|---|
| `MUSICDB_HOME` | `/srv/musicdb` | state directory |
| `MUSICDB_DB` | `$MUSICDB_HOME/music.db` | sqlite file |
| `MUSICDB_PORT` | `8691` | listen port |
| `MUSICDB_BATCH` | `3` | upstream jobs per worker tick |
| `MUSICDB_*_TTL` | per kind (30 d artist/album, 14 d remixes, 7 d mixes, ...) | cache lifetimes |
| `MUSICDB_*_INTERVAL` | 12-24 h | refresh cadence per job kind |
| `DISCOGS_TOKEN` | empty | enables the Discogs fallback for pressings/covers |

## Licence

MIT, see `LICENSE`.
