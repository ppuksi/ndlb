-- musicdb — local artist data store (default :8691)
-- Schema version 2 (see meta.schema_version): release_group PK is (artist_mbid, mbid);
-- artist.popularity carries the Deezer nb_fan. Substantive tables are the brief's
-- §2 contract; additive columns (genres, gender, ended, popularity) + kv_cache/worker_log are
-- documented in README.md.

CREATE TABLE IF NOT EXISTS meta (
  key TEXT PRIMARY KEY,
  value TEXT
);

-- canonical artists, keyed by MusicBrainz artist id
CREATE TABLE IF NOT EXISTS artist (
  mbid TEXT PRIMARY KEY,
  name TEXT NOT NULL,
  sort_name TEXT,
  disambiguation TEXT,
  type TEXT,                      -- Person|Group|...
  gender TEXT,
  country TEXT,
  area TEXT,
  begin_date TEXT,
  end_date TEXT,
  ended INTEGER DEFAULT 0,
  tags TEXT,                      -- JSON [{"tag": "...", "count": n}]
  genres TEXT,                    -- JSON ["trance", ...]
  bio TEXT,
  bio_lang TEXT,
  bio_source TEXT,                -- 'wikipedia'|'wikidata-kiwix'|'online'|NULL
  image_url TEXT,
  links TEXT,                     -- JSON [{"type": "...", "url": "..."}]
  mb_score INTEGER,
  popularity INTEGER,
  enriched_at REAL,               -- last successful full enrichment
  last_attempt_at REAL,
  attempt_error TEXT
);

CREATE TABLE IF NOT EXISTS artist_alias (
  mbid TEXT NOT NULL,
  alias TEXT NOT NULL,
  locale TEXT,
  PRIMARY KEY (mbid, alias)
);

CREATE TABLE IF NOT EXISTS artist_tag (
  mbid TEXT NOT NULL,
  tag TEXT NOT NULL,
  count INTEGER,
  PRIMARY KEY (mbid, tag)
);

-- discography: one row per (artist, release-group); type is the whole point (singles vs albums).
-- PK is COMPOSITE on purpose: a collaboration release group is credited to both artists, so a
-- single-column PK let a later co-artist's enrich job steal the row (measured: W&W lost 6 rows).
CREATE TABLE IF NOT EXISTS release_group (
  mbid TEXT NOT NULL,             -- MB release-group id, or 'dz:<norm title>' for fallback rows
  artist_mbid TEXT NOT NULL,
  title TEXT NOT NULL,
  type TEXT,                      -- 'album'|'single'|'ep'|'other'
  secondary_types TEXT,           -- JSON, e.g. ["Live"], ["Compilation"], ["DJ-mix"]
  first_release TEXT,             -- ISO date or year
  cover_url TEXT,
  deezer_id TEXT,
  itunes_id TEXT,
  source TEXT,                    -- 'musicbrainz'|'deezer'
  native_id TEXT,
  PRIMARY KEY (artist_mbid, mbid)
);
CREATE INDEX IF NOT EXISTS rg_artist ON release_group(artist_mbid, type, first_release);

-- remixes: the merged, de-duplicated view (one row per real remix / featured version)
CREATE TABLE IF NOT EXISTS remix (
  id TEXT PRIMARY KEY,            -- '<source>:<native id or title>'
  base_title_norm TEXT NOT NULL,  -- normalised base title (query key)
  artist_mbid TEXT,
  title TEXT,
  artist_credit TEXT,
  source TEXT,                    -- 'musicbrainz'|'itunes'|'deezer'|'mixlane'
  deezer_id TEXT,
  native_url TEXT,
  duration INTEGER,
  first_seen REAL
);
CREATE INDEX IF NOT EXISTS remix_title ON remix(base_title_norm);

-- mixes (DJ sets) already known: from mixlane search and from the library scoop
CREATE TABLE IF NOT EXISTS mix (
  id TEXT PRIMARY KEY,            -- youtube videoId / 'lib:<navidrome album id>'
  artist_mbid TEXT,
  source TEXT,                    -- 'library'|'mixlane'
  title TEXT,
  channel TEXT,
  duration INTEGER,
  thumb_url TEXT,
  url TEXT,
  why TEXT,                       -- 'genre'|'name'|'shape'|'search'
  owned INTEGER DEFAULT 0,
  library_album_id TEXT,
  first_seen REAL
);

-- library snapshot (what WE own): refreshed from Navidrome by the sync job
CREATE TABLE IF NOT EXISTS owned_artist (
  navidrome_id TEXT PRIMARY KEY,
  name TEXT,
  mbid TEXT,
  album_count INTEGER
);

CREATE TABLE IF NOT EXISTS owned_album (
  navidrome_album_id TEXT PRIMARY KEY,
  navidrome_artist_id TEXT,
  artist_name TEXT,
  title TEXT,
  title_norm TEXT,
  year INTEGER,
  song_count INTEGER,
  duration INTEGER,
  mbid TEXT
);
CREATE INDEX IF NOT EXISTS owned_album_artist ON owned_album(navidrome_artist_id);

-- mapping: Navidrome artist id -> MusicBrainz artist id (identity resolution)
CREATE TABLE IF NOT EXISTS artist_resolve (
  navidrome_id TEXT PRIMARY KEY,
  mbid TEXT,
  method TEXT,                    -- 'library-tag'|'library-name'|'evidence'|''
  confidence TEXT,
  candidates TEXT,
  decided_at REAL
);

-- work queue: what still needs fetching, and why it is stuck
CREATE TABLE IF NOT EXISTS fetch_queue (
  kind TEXT NOT NULL,             -- artist|resolve|top_songs|remixes|tag|search|mixes|album|warm
  key TEXT NOT NULL,
  priority INTEGER DEFAULT 0,
  attempts INTEGER DEFAULT 0,
  queued_at REAL,
  last_attempt_at REAL,
  next_attempt_at REAL,
  last_error TEXT,
  PRIMARY KEY (kind, key)
);
CREATE INDEX IF NOT EXISTS fq_due ON fetch_queue(next_attempt_at, priority);

-- full upstream payloads keyed by query (the "store full lists, slice at read" layer)
CREATE TABLE IF NOT EXISTS kv_cache (
  kind TEXT NOT NULL,
  key TEXT NOT NULL,
  payload TEXT NOT NULL,
  cached_at REAL NOT NULL,
  PRIMARY KEY (kind, key)
);

CREATE TABLE IF NOT EXISTS worker_log (
  id INTEGER PRIMARY KEY AUTOINCREMENT,
  at REAL,
  kind TEXT,
  key TEXT,
  ok INTEGER,
  detail TEXT
);

-- external charts (hardstyle.com: hardstyle + hardcore top 100), refreshed by the `chart` job
CREATE TABLE IF NOT EXISTS chart_row (
  source TEXT NOT NULL,           -- 'hardstyle.com'
  chart TEXT NOT NULL,            -- 'hardstyle' | 'hardcore'
  rank INTEGER NOT NULL,
  track_id TEXT,
  title TEXT,
  mix TEXT,
  artist TEXT,
  label TEXT,
  duration TEXT,
  last_week TEXT,
  peak TEXT,
  weeks INTEGER,
  url TEXT,
  cover_url TEXT,
  fetched_at REAL,
  PRIMARY KEY (source, chart, rank)
);


-- Schema version 3 (discovery engine, 2026-12-19): the similarity graph + precomputed rows.
-- Additive only; init_db() also runs _ensure_v3() so a live v2 DB migrates in place.
CREATE TABLE IF NOT EXISTS artist_edge (
  a_mbid TEXT, b_mbid TEXT, b_name TEXT, b_nb_fan INTEGER,
  kind TEXT,                          -- 'deezer_related' | 'listenbrainz' | 'tag_neighbour'
  rank INTEGER, weight REAL, meta TEXT, fetched_at REAL,
  PRIMARY KEY (a_mbid, kind, b_mbid)
);
CREATE INDEX IF NOT EXISTS edge_b ON artist_edge(b_mbid, kind);

CREATE TABLE IF NOT EXISTS similar (  -- precomputed top-N per seed (rebuilt when edges/tags change)
  seed_mbid TEXT, other_mbid TEXT, score REAL, tier TEXT, components TEXT, computed_at REAL,
  PRIMARY KEY (seed_mbid, other_mbid)
);

CREATE TABLE IF NOT EXISTS artist_stat (  -- daily snapshot for 'rising' / 'hot' later
  day TEXT, mbid TEXT, nb_fan INTEGER, releases INTEGER, plays INTEGER,
  PRIMARY KEY (day, mbid)
);

CREATE TABLE IF NOT EXISTS release_label (  -- optional this round; no labels are fetched yet
  rg_mbid TEXT, label TEXT, release_mbid TEXT,
  PRIMARY KEY (rg_mbid, label)
);

-- Schema version 4 (Vera improvements, 2026-12-19 evening). Additive only; init_db() also runs
-- _ensure_v4() so a live v3 DB migrates in place (ALTER TABLE artist ADD deezer_id, bio_fetched_at).
-- artist.deezer_id TEXT      -- Deezer artist id (parsed from MB url-rels; related graph without a name search)
-- artist.bio_fetched_at REAL -- when the bio was first stored (a stored bio is never re-fetched)
CREATE TABLE IF NOT EXISTS chart_history (  -- daily chart snapshot: deltas/tenure (chart_row is overwritten)
  source TEXT NOT NULL, chart TEXT NOT NULL, day TEXT NOT NULL, rank INTEGER NOT NULL,
  track_id TEXT, title TEXT, mix TEXT, artist TEXT, label TEXT, duration TEXT,
  last_week TEXT, peak TEXT, weeks INTEGER, url TEXT, cover_url TEXT, fetched_at REAL,
  PRIMARY KEY (source, chart, day, rank)
);
CREATE INDEX IF NOT EXISTS chart_history_day ON chart_history(source, chart, day);

CREATE TABLE IF NOT EXISTS feed_item (  -- new-release feeds (hdrr.info Atom)
  source TEXT NOT NULL, link TEXT NOT NULL, title TEXT, artist TEXT, genre TEXT,
  published_at TEXT, fetched_at REAL,
  PRIMARY KEY (source, link)
);
