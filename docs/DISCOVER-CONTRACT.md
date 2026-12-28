# Discover contract — the bridge endpoints the clients are built against

Field-level contract for the Discover half of the bridge: similar artists, artist detail, album
detail, top songs, artist image, artist-granularity request and the single-track fetch proxy. It is
the document both `feishin-ndlb` and `tempus-ndlb` are coded against.

All of it is GET (no auth) except `POST /request-artist` and `POST /track`, which need
`X-NDLB-Token` exactly like `POST /request` (no `Origin` header from a native client).

## `GET /discover[?artist=<navidrome artist id>][&refresh=1]`

Similar artists for an owned artist (ListenBrainz), or a random owned seed when `artist` is absent.
Example response (`?artist=4ptAxe9aMeVNxNG8Aft81L`, Above & Beyond):

```json
{"artist": {"id": "4ptAxe9aMeVNxNG8Aft81L", "name": "Above & Beyond",
            "mbid": "370bd5a3-4abf-4356-8576-3a8fc0c11d65"},
 "source": "listenbrainz",
 "algorithm": "session_based_days_7500_session_300_contribution_5_threshold_10_limit_100_filter_True_skip_30",
 "similar": [
   {"mbid": "6aa077a2-...", "name": "Richard Bedford", "score": 960, "comment": "",
    "owned": false, "artistId": null, "albumCount": 0, "matchedBy": null},
   {"mbid": "4a00ec9d-...", "name": "deadmau5", "score": 767, "comment": "",
    "owned": true, "artistId": "6L8jcyvXTYyeHiHKwoz1FW", "albumCount": 6, "matchedBy": "mbid"}
 ],
 "generatedAt": 1797629000, "pending": false, "stale": false}
```

- `owned` + `artistId` (Navidrome id when owned) lets the UI say "In library" and open the normal
  artist page instead of a Discover page.
- 25 rows came back for that seed.

## `GET /artist?mbid=<artist MusicBrainz id>[&refresh=1]`

MusicBrainz + Wikipedia + Deezer detail plus the discography with fresh ownership flags. Shape (from
`artist_info()`):

```json
{"artist": { ...MB/Wikipedia/Deezer detail... },
 "discography": [ { "...release-group fields...", "owned": false, "albumId": null }, ... ],
 "owned": true, "discographyError": false, "artistId": 795, "albumCount": 15,
 "matchedBy": "mbid", "cached": true, "generatedAt": 1797629000}
```

When MusicBrainz itself is down the endpoint answers 502 with an `error` string. A client should
treat 502 + `error` as a retryable state with a message, not as "no albums".

## `GET /top-songs?mbid=<artist mbid>&name=<artist name>[&limit=20][&refresh=1]`

Deezer top tracks with ownership flags. Example response (Cosmic Gate, limit 10):

```json
{"artist": {"name": "Cosmic Gate", "mbid": "5f3b32e5-efb5-4096-9260-587c155e50b7",
            "deezerArtistId": "3712", "matchedBy": "name-exact"},
 "source": "deezer",
 "songs": [
   {"title": "Exploration Of Space (Mixed)", "album": "Live at Tomorrowland Brasil 2024 (Highlights)",
    "cover": "https://cdn-images.dzcdn.net/images/cover/....jpg", "durationMs": 98000, "owned": false}
 ],
 "count": 10, "cached": false, "generatedAt": 1797629000}
```

`owned: true` means the single is already on the shelf → no Fetch button.

## `GET /artist-image?mbid=…[&name=…]`

302 to the cached artist picture, 404 `{"error": "no image"}` when none. Load it as a plain image
URL; do not parse the body.

## `GET /release-group?mbid=<release-group id>[&refresh=1]`

Album detail and tracklist (`release_group_info()`), for a Discover album page.

## `POST /request-artist` — the "Grab all" of Discover

Body `{"mbid": "<artist MusicBrainz id>"}`. Imports the artist into Lidarr if it is not held, then
monitors + searches every **studio** album not already owned (Navidrome is the ownership authority).
Same auth/failure shape as `/request`.

Example response (Cosmic Gate, `5f3b32e5-efb5-4096-9260-587c155e50b7`):

```json
{"artist": "Cosmic Gate", "lidarrArtistId": 795,
 "requested": ["Rhythm & Drums", "Earth Mover", "Sign of the Times", "No More Sleep", "Wake Your Mind",
               "Different Concept, Part 1", "Materia Chapter.One", "Start to Feel", "Materia Chapter.Two",
               "Materia Chapter One & Two", "Mosaiik Chapter One", "MOSAIIK Chapter Two",
               "20 Years (Forward Ever Backward Never) (The Extended Mixes)",
               "MOSAIIK Chapter One & Two", "Perspectives"],
 "skipped": [], "failed": [], "count": 15}
```

An artist that is not in Lidarr answers `/missing` with the `hint` shape ("not monitored yet — star
this artist in Navidrome"). `POST /request-artist` is the Discover-side fix: it adds the artist and
grabs the studio albums in one call.

## `POST /track` and `GET /track/<job id>` — single-song fetch (tracklane)

- Request: `{"artist": "...", "title": "...", "wait": 0..300}`; response passed through from the
  tracklane: `200` done / already-have, `202` accepted + job id, `404` not found, `502` service down.
- Poll: `GET /track/<id>` → the job state (fields allowlisted; statuses include `queued`,
  `searching`, `downloading`, `done`, `failed`, and a 200 can itself read `lane_unhealthy`).
- This is what makes the second Discover column useful: a top song that is not owned is one Fetch
  away from `Singles/<Artist>/`, which Navidrome imports in ~2 s.
- Check the tracklane's health before showing a Fetch button; it depends on an ss login, so
  `lane_unhealthy` is a real state.

## The two-column system, as the desktop Discover does it

Feishin's Discover (`discover-artist-page.tsx`) is: header (artist image, bio, "Grab all" =
`POST /request-artist`) → **two columns**: discography (albums, Request per album via
`POST /request`) | **Top 20 songs** (Deezer, owned ones marked "In library", the rest one Fetch
button each, polled to a terminal state) → album page (`/release-group`) with its tracklist.

## Name search (the Android entry point)

`GET /search?q=<artist name>[&limit=5]` answers MusicBrainz artist hits (`mbid`, name, score,
comment) so the phone can start from a typed name; `GET /search-tracks?q=&limit=` searches
track titles for the single-track lane. Both are open GETs like the rest of the reads.

## Newer endpoints

The bridge has grown a lot since this contract was written; the full endpoint list is in the
README's API section and the mix-engine details in `MIX-SOURCES.md`. Every endpoint follows the
same shape described above (plain JSON, `X-NDLB-Token` on writes, `error` on failure). The ones
a client needs beyond the pages above, in short:

- `GET /search?q=` (artist name -> MusicBrainz id), `GET /search-tracks?q=`
- `GET /discover?artist=<id>|mbid=&mode=` — similar artists + albums; `pending: true` while
  musicdb fills the graph
- `GET /charts?genre=[&limit=][&refresh=1]` — charts with owned flags; `pending` on a cold lane
- `GET /chart-catalog` — every chart the bridge serves (`{charts: [{key, label, kind}], default,
  tag_aliases}`), pure data: the chart list and the `/genre-hub` tag lane come from here
- `GET /remixes?title=&artist=[&limit=10][&refresh=1]` — seven-source remix rows with per-source
  counts; `refresh=1` forces a fresh fan-out
- `GET /similar-songs?artist=<navidrome id>[&limit=20][&refresh=1]` — fresh tracks from the
  seed's neighbours (each row carries `similarTo`)
- `GET /mixes?q=&source=&limit=` and `GET /mix-engines` (engines, perSource, feeds), `GET
  /mix-meta`, `GET /mix-job`, `GET /lib-mixes`
- `GET /shows[&refresh=1]`, `POST /follow` (add or remove a weekly show; `{"remove": "<key|label>"}`
  hides a built-in), `GET /follow`
- `GET /dj-sets[&limit=][&refresh=1]`, `GET /latest[&limit=]`, `GET /recent[&limit=]`
- `GET /missing?id=<navidrome artist id>[&refresh=1]`, `GET /importable?artist=|mbid=`
- `GET /top-songs?mbid=&name=[&limit=20][&refresh=1]`, `GET /similar-albums`, `GET
  /adjacent-artists`, `GET /genre-hub`, `GET /genre|/tag[?tag=][&limit=]`
- `GET /artist-image?mbid=&name=` (302), `GET /cover?rg=&size=&artist=&title=` (image, cached)
- `GET /preview?deezerId=|<id>` (Deezer 30 s), `GET /libpreview?id=<songId>` (own library,
  64 kbps mp3, guarded like a POST), `GET /movers?genre=`, `GET /history?genre=`
- `GET /tracklist?albumId=|videoId=`, `GET /db-status`, `GET /status`
- `GET /track/<job id>` — poll the single-track fetch (POST `/track` to start)
