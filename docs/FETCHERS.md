# Writing a fetcher for musicdb or gigs

Both modules pull from the outside world on a schedule: **musicdb** for charts, feeds and the
discography around an artist, **gigs** for events, festivals and venues. The two are separate
services but a fetcher in either has the same five parts and the same rules, so once you have read
one you know the shape of the other. Nothing here is site-specific — the site lives in the parse
function.

## The shape of a fetcher

1. **A source declaration** — the name plus where it lives, and the settings it needs, kept with
   the other sources of that module.
   - gigs: constants at the top of `gigs_server.py` (area ids, country lists, keys read from env);
     a source whose env is empty stays idle.
   - musicdb: the `CHART_SOURCES` and `FEED_SOURCES` maps — source name to its chart URLs or its
     feed URL.
2. **A parser — a pure function.** Page or JSON text in, a list of plain dict rows out. No
   network, no database, no clock: that is what makes it testable against a saved sample, and what
   lets you swap a site's layout without touching anything else.
   - gigs: `parse_tiketti_page`, `parse_klubitus_event_page`, `parse_klubitus_week`, …
   - musicdb: `parse_hs_chart`, `parse_hdrr_chart`, `_parse_atom_feed`; the picker
     `_chart_parser_for(source, url)` maps a source to its parser.
3. **A job — fetch, parse, store through the shared helpers, report health.** The job is a plain
   function the worker calls; it does the looping, pacing and error handling around the parser.
   - gigs: the `job_gigs_*` functions; they store with the shared helpers only (below).
   - musicdb: `job_chart(conn, source)` and `job_feed(conn, source)` — a source in
     `CHART_SOURCES`/`FEED_SOURCES` gets a job automatically, nothing else to register.
4. **A schedule entry — where the worker finds the job.**
   - gigs: one row in `JOB_DEFS`: (interval in seconds, first delay, function). The worker drives
     it from the `gig_job` table.
   - musicdb: the job kind is mapped to its function in the worker's kind table, and the worker
     enqueues one item per source every `CHART_INTERVAL` / `FEED_INTERVAL`.
5. **Health — per-source state the status route shows.** A source must be able to say "last ok at,
   last error, how many it fetched, where its cursor is".
   - gigs: `mark_source(name, ok=…, err=…, fetched=…, cursor=…)` writes `gig_source_state`, and
     `GET /gigs/status` lists every source in that table — a new one shows up without any other
     change.
   - musicdb: the worker log (`wlog`) plus `GET /stats`; a job that raises is logged and retried
     on the next pass.

## What a row looks like

- **gigs** — a dict of `gig_event` columns: id, title, kind, start timestamp (and optional end /
  all-day), venue id, city, country, lat/lon, image, event/site/ticket URLs, ticket vendor, price
  range + currency, sold-out flag, sale start, description, status, genres, **fingerprint**, plus
  the line-up as `(name, mbid)` pairs. Missing fields are fine — `upsert_event` fills them with
  COALESCE, so a source that has no price never erases one another source had.
- **musicdb charts** — rank, track id, title, mix, artist, label, duration, last-week rank, peak,
  weeks on chart, url, cover. The same row goes into the live chart table and the daily history
  snapshot, which is where rank movement comes from.
- **musicdb feeds** — link, title, artist, genre, published date.

## Rules that keep a new fetcher safe for the rest of the system

- **Never in the request path.** No fetcher runs while a client waits. gigs has the `gig_job`
  table and a worker thread; musicdb has a queue (`enqueue(kind, key)`) drained by its worker. A
  read that misses a row asks the queue and answers empty/stale immediately. If you add a source,
  add a job, not a call inside a read route.
- **One upsert path.** Every source writes through the same helpers — that is where
  deduplication lives (by source id and by a content fingerprint across sources), where blanks
  are filled instead of overwritten, and where old events are pruned. Never INSERT into
  `gig_event`, `chart_row` or `feed_item` from a fetcher.
- **Idempotent and polite.** Stable ids/keys so a re-run cannot duplicate. Sleep between requests,
  keep to a time budget, and persist a cursor when a pass cannot finish — the next run picks up
  where the last stopped (the Tiketti sitemap pass spreads a thousand-odd pages over several
  runs this way).
- **Fail loud, fail isolated.** A source that throws marks its own health row and stops; it never
  takes the module down. A parser that returns zero rows is an error — the page probably changed
  layout — not an empty result to store.
- **Env for configuration.** Keys, area ids, country lists and budgets come from env; no secrets
  in the repo, no hardcoded personal paths.
- **Schedule, not urgency.** Choose an interval that matches how fast the source changes (a chart
  once or twice a day, a sitemap pass spread across a day), and let `next_in` ask for an early
  return only while there is still work queued.

## Adding one — the short version

**A chart source in musicdb**

1. Put the source and its chart URLs in `CHART_SOURCES` (or a feed URL in `FEED_SOURCES`).
2. Write the parser: text in, rows out — the shape above.
3. Teach `_chart_parser_for` which parser goes with the new source.
4. Restart the service: the worker enqueues it on the next interval, `GET /charts` and
   `GET /chart` list the source's charts, and the daily history starts building.

If the app should also show it as a lane in the client, add it to the bridge's own chart catalog
(`bridge/ndlb/domain/charts.py`) — the bridge decides what the app lists; musicdb only stores
what it fetched.

**An event source in gigs**

1. Read its settings from env at the top of the file (empty means idle).
2. Write the parser: page/JSON in, event dicts + line-up out.
3. Write the job: fetch with pacing, call the parser, store through `upsert_event` /
   `upsert_venue` / `source_row`, then `mark_source(name, ok=True, fetched=…)`; on failure
   `mark_source(name, err=…)`.
4. Add the row to `JOB_DEFS`.
5. Restart: `GET /gigs/status` shows the new source, `GET /gigs/events` serves its events, and
   the line-up goes through the same library match as everything else.

**A new artist-side source in musicdb** (discography, images, similar artists) follows the same
pattern: a job kind, a queue item, a cache table keyed by the artist id or MusicBrainz id, and a
read route that answers from the cache and enqueues on a miss.

## Where to read the code

- gigs: `modules/gigs/gigs_server.py` — the `parse_*` functions, the `job_gigs_*` jobs, `JOB_DEFS`,
  `worker_loop`, the store helpers `upsert_event` / `upsert_venue` / `source_row` /
  `find_by_fingerprint` / `mark_source`; tables in `modules/gigs/schema.sql`.
- musicdb: `modules/musicdb/musicdb_server.py` — `CHART_SOURCES` / `FEED_SOURCES`, the
  `parse_*` functions, `job_chart` / `job_feed`, `enqueue` / `pick_due` / `run_item`,
  `worker_loop`; tables in `modules/musicdb/schema.sql`.
- The bridge's optional external fetchers (browserfetch, phonefetch, tracklane, mixlane) are a
  different thing: those are HTTP services the bridge calls. See `docs/OPTIONAL-FETCHERS.md`.
