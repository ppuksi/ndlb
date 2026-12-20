# Chart parsers and fetchers

The bridge reads chart and tracklist pages from third-party sites. Parsing and fetching are
separate.

- Parsers are in `bridge.py`: HTML in, rows out, no network. One per chart source.
- Fetchers are not included in this repo. They are two optional HTTP services, set by env.

Without a fetcher the bridge runs; the chart rows stay empty and the rest works.

## Fetcher API

Two optional env pairs:

```
BROWSERFETCH_URL=   BROWSERFETCH_TOKEN=      # header X-BF-Token
PHONEFETCH_URL=     PHONEFETCH_TOKEN=        # header X-PF-Token
```

A fetcher is an HTTP service with one endpoint:

```
GET {URL}/fetch?url=<percent-encoded target URL>
```

Answers JSON:

- browserfetch: `{"html": "<page source>"}` (bridge timeout 100 s)
- phonefetch: `{"ok": true, "html": "<page source>"}` or `{"ok": false, "error": "..."}`
  (bridge timeout 180 s)
- error: a non-200 with `{"error": "..."}`. The bridge logs the string and returns an empty result.

Example:

```sh
curl 'http://your-fetcher:8690/fetch?url=https%3A%2F%2Fexample.org%2Fchart' \
  -H 'X-BF-Token: your-token'
# -> {"html": "<!doctype html>...page source..."}
```

A plain HTTP GET works for pages that allow it. Anything that answers this contract works; the
bridge does not care how the HTML is produced.

## Other optional services

| service | env | what it does |
|---|---|---|
| browserfetch | `BROWSERFETCH_URL` / `BROWSERFETCH_TOKEN` | fetches a page with a headless browser |
| phonefetch | `PHONEFETCH_URL` / `PHONEFETCH_TOKEN` | fetches a page via an Android Chrome over adb |
| tracklane | `TRACKLANE_URL` / `TRACKLANE_TOKEN` | single-track search and download (ss + yt-dlp), verified and moved into the library |
| mixlane | `MIXLANE_URL` / `MIXLANE_TOKEN` | DJ set search, metadata and download (yt-dlp) |

tracklane and mixlane are ordinary HTTP services: the bridge's POST `/track` and `/mix-fetch`
call them and return their job state.

## Adding a chart source

Add a parser (HTML to rows) in `bridge.py` and a chart spec with its URL; the parser needs a
fetcher that can load that page. For a chart with a public API or a static data file, use that:
no fetcher needed and it does not break when the page is restyled.

## Pacing

Keep the default pacing (`MB_MIN_INTERVAL`, `LOOKUP_DELAY_SECONDS`, per-source constants) and the
caches; the upstream services are shared and rate-limited.
