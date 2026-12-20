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

## What is missing on the bridge side for Android

**There is no name → MusicBrainz-id search endpoint.** The desktop entry point is the similar-artist
grid seeded from an owned artist (or a random one). So an Android Discover either starts from an
artist the library owns ("More like this" → Discover page) or the bridge grows a `GET /search?q=`
route. Name search is the obvious next bridge addition; nothing in the app can do it without one
(the app could call MusicBrainz directly, but then it duplicates the bridge's MB handling and loses
its cache).


## Newer endpoints

The bridge has grown a lot since this contract was written; the full endpoint list is in the
README's API section and the mix-engine details in `MIX-SOURCES.md`. Every endpoint follows the
same shape described above (plain JSON, `X-NDLB-Token` on writes, an `error` string on failure).
