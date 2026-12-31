# Chart parsers and fetchers

The bridge reads chart and tracklist pages from third-party sites. Parsing and fetching are
separate.

- Parsers are in `bridge/ndlb/parsers/charts.py`: HTML in, rows out, no network. One per chart source.
  The chart specs and their URLs are in `bridge/ndlb/domain/charts.py`.
- Fetchers are not included in this repo. They are optional HTTP services, set by env.

Without a fetcher the bridge runs: 30 of the 45 chart lanes work without one (the 16 Deezer
genre charts and 8 Deezer playlists, the 4 Spotify charts read from kworb.net, the 2
Hardstyle.com pages). The 15 lanes that need a fetcher are Beatport (12 genre top-100s plus
the top-100 releases) and Traxsource (2); those stay empty without a browserfetch service.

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

## A minimal fetcher (runs as-is)

Python standard library only, about 40 lines: it answers the contract above, checks the token,
and reports failures as `{"error": "..."}`. For a phonefetch-shaped endpoint return
`{"ok": true, "html": html}` instead (and read `X-PF-Token`).

```python
#!/usr/bin/env python3
"""A minimal page fetcher for the ndlb bridge (docs/FETCHERS-OPTIONAL.md).

    FETCH_TOKEN=your-token FETCH_PORT=8690 python3 fetcher.py
    # then in the bridge .env:  BROWSERFETCH_URL=http://host:8690  BROWSERFETCH_TOKEN=your-token

    GET /fetch?url=<percent-encoded page URL>  ->  {"html": "<page source>"}
"""
import json
import os
import urllib.parse
import urllib.request
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer

TOKEN = os.environ.get("FETCH_TOKEN", "")
PORT = int(os.environ.get("FETCH_PORT", "8690"))
UA = ("Mozilla/5.0 (X11; Linux x86_64) AppleWebKit/537.36 (KHTML, like Gecko) "
      "Chrome/131 Safari/537.36")


class Handler(BaseHTTPRequestHandler):
    def log_message(self, fmt, *args):
        pass

    def do_GET(self):
        u = urllib.parse.urlparse(self.path)
        if u.path.rstrip("/") != "/fetch":
            return self._json({"error": "not found"}, 404)
        if TOKEN and self.headers.get("X-BF-Token") != TOKEN:
            return self._json({"error": "bad token"}, 403)
        url = (urllib.parse.parse_qs(u.query).get("url") or [""])[0]
        if not url.startswith(("http://", "https://")):
            return self._json({"error": "bad url"}, 400)
        try:
            req = urllib.request.Request(url, headers={"User-Agent": UA, "Accept-Language": "en"})
            with urllib.request.urlopen(req, timeout=90) as r:
                html = r.read().decode("utf-8", "replace")
        except Exception as exc:                 # the bridge logs the string and skips the page
            return self._json({"error": "%s: %s" % (type(exc).__name__, exc)}, 502)
        return self._json({"html": html})

    def _json(self, obj, status=200):
        body = json.dumps(obj).encode("utf-8")
        self.send_response(status)
        self.send_header("Content-Type", "application/json")
        self.send_header("Content-Length", str(len(body)))
        self.end_headers()
        self.wfile.write(body)


if __name__ == "__main__":
    ThreadingHTTPServer(("127.0.0.1", PORT), Handler).serve_forever()
```

A page that needs JavaScript (or blocks a plain GET) is where the fetcher earns its name: run a
headless browser inside `do_GET` instead of `urlopen` and return the rendered HTML — the bridge
only reads `{"html": ...}`, so how the page is produced is your choice. Keep the request timeout
under the bridge's (100 s for browserfetch, 180 s for phonefetch) and never let the fetcher hang:
a timeout costs the bridge a wait before it gives up on the lane.

## Other optional services

| service | env | what it does |
|---|---|---|
| browserfetch | `BROWSERFETCH_URL` / `BROWSERFETCH_TOKEN` | fetches a page with a headless browser |
| phonefetch | `PHONEFETCH_URL` / `PHONEFETCH_TOKEN` | fetches a page via an Android Chrome over adb (1001Tracklists tracklists) |
| tracklane | `TRACKLANE_URL` / `TRACKLANE_TOKEN` | single-track search and download (ss + yt-dlp), verified and moved into the library |
| mixlane | `MIXLANE_URL` / `MIXLANE_TOKEN` | DJ set search, metadata and download (yt-dlp), plus the SoundCloud remix source |
| openany (paid) | `OPENANY_API_KEY` / `OPENANY_BASE` | 1001Tracklists tracklists without a phonefetch: one gateway call per tracklist, billed per credit by the provider (1 credit per call). Off when the key is empty |

tracklane and mixlane are ordinary HTTP services: the bridge's POST `/track` and `/mix-fetch`
call them and return their job state.

For tracklists (`/tracklist?albumId=` / `?videoId=`) a multi-track album you own answers from
the library itself (no fetcher needed); a continuous mix tries phonefetch first, then the
OpenAny gateway, then the video description. With neither fetcher configured the 1001Tracklists
columns stay empty.

Optional metadata keys (not services): `DISCOGS_TOKEN`, or `DISCOGS_KEY` + `DISCOGS_SECRET`,
for Discogs missing-album and remix lookups; `KIWIX_URL` for a local Wikipedia mirror;
`SEARXNG_URL` for the artist-name lookup fallback.

## Adding a chart source

Add a parser (HTML to rows) in `bridge/ndlb/parsers/charts.py` and a chart spec with its URL in
`bridge/ndlb/domain/charts.py` (`CHART_GENRES`); the parser needs a fetcher that can load that
page. For a chart with a public API or a static data file, use that: no fetcher needed and it
does not break when the page is restyled.

## Pacing

Keep the default pacing (`MB_MIN_INTERVAL`, `LOOKUP_DELAY_SECONDS`, per-source constants) and the
caches; the upstream services are shared and rate-limited.
