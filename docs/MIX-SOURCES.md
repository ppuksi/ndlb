# Mix sources

Engines behind `GET /mixes?q=&source=`:

| source | what it does |
|---|---|
| `youtube` | YouTube search (yt-dlp) |
| `mixcloud` | Mixcloud public search API (no key) |
| `soundcloud` | SoundCloud search (yt-dlp) |
| `podcast` | RSS feeds from `/mix-feeds` plus the RA Podcast feed built in |
| `itunes` | Apple Podcasts: iTunes Search API gives `feedUrl`, then the RSS reader |
| `hearthis` | hearthis.at search |
| `nts` | NTS Radio search |
| `house-mixes` | house-mixes.com search |
| `mixed` | asks every enabled engine, merges the results |

## Mixed bag

- Engine config: `enabled`, `weight`, `max` rows, timeout, rate limit.
- Merge: reciprocal rank fusion, `score = sum(weight / (60 + rank))`.
- Dedupe: canonical id first (`ra:1069`, `nts:<alias>`, `hearthis:<artist>/<slug>`, feed guid,
  infohash), then normalised title plus duration. Merged rows keep `sources[]`.
- Per-engine status in the response: `ok` / `timeout` / `rate_limited` / `degraded` / `disabled`;
  circuit breaker after repeated failures.
- Cache per `(engine, query, n)`; audio URLs get a shorter TTL.
- Routing: `RA.xxx` / `EX.xxx` numbers and `ra.co` / `nts.live` links go to the podcast engine;
  other queries fan out.
- `limit` 1..25, `perSource` 1..25 (default 4). Engines are asked for
  `max(perSource, ceil(limit / engines))` rows; `total` is the whole fused count.
- Client settings: checkbox per engine, top N per engine, mixed bag master switch.

## Engine notes

- `itunes`: 20 requests/min (paced 3.2 s), 6 h cache per query. Episode titles matched on whole
  query words, accents folded.
- `podcast` / `itunes`: match on the episode title only, not the channel name.
- `hearthis`: the search API needs a client key; anonymous calls answer
  `{"success":false,"message":"limit reached"}`.
- `nts`: the search API needs credentials; without them it returns empty results.
- `house-mixes`: the RSS feeds return 404; href probe pending.
- RA Podcast feed (`https://ra.co/xml/podcast.xml`): works, has enclosures and `itunes:duration`,
  includes `RA.xxx` and `EX.xxx` episodes.
- `ss` (slskd): a single-track service already runs as tracklane; an engine would call it.
- beatport: no public API (partner programme only). Not implemented.

## Adding an engine

- `MIX_ENGINES` in `bridge/ndlb/domain/mixes.py`: engine ids (used by `/mix-engines` and `sources=`).
- `_mixes_raw_single`: branch per engine to `_<id>_mixes()`.
- Row shape: `{"items": [...], "query", "source", "count"}`; item: `id`, `title`, `channel`,
  `url`, `durationSec`, `uploadDate`, `thumbnail`, `inLibrary`, `source`, optional `audioUrl`,
  optional `sources`.
- Client: `MIX_SOURCES` / `MIX_ENGINES` in `mixed-bag.ts`, source union in `bridge.ts`.
