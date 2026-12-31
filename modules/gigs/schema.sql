-- gigs schema v1 — the gigs service's tables (gigs_server.py applies this on boot)
PRAGMA foreign_keys = ON;

CREATE TABLE IF NOT EXISTS gig_venue (
    id          TEXT PRIMARY KEY,
    name        TEXT NOT NULL,
    city        TEXT,
    region      TEXT,
    country     TEXT,
    address     TEXT,
    lat         REAL,
    lon         REAL,
    slug        TEXT,
    home_url    TEXT,
    source      TEXT NOT NULL,
    source_id   TEXT,
    updated_at  INTEGER NOT NULL
);

CREATE TABLE IF NOT EXISTS gig_event (
    id            TEXT PRIMARY KEY,
    title         TEXT NOT NULL,
    kind          TEXT NOT NULL DEFAULT 'other',
    start_ts      INTEGER NOT NULL,
    end_ts        INTEGER,
    all_day       INTEGER NOT NULL DEFAULT 0,
    venue_id      TEXT REFERENCES gig_venue(id),
    city          TEXT,
    country       TEXT,
    lat           REAL,
    lon           REAL,
    image_url     TEXT,
    event_url     TEXT,
    site_url      TEXT,
    ticket_url    TEXT,
    ticket_vendor TEXT,
    price_min     REAL,
    price_max     REAL,
    currency      TEXT,
    sold_out      INTEGER NOT NULL DEFAULT 0,
    sale_start_ts INTEGER,
    description   TEXT,
    status        TEXT NOT NULL DEFAULT 'onsale',
    genres        TEXT,
    first_seen_at INTEGER NOT NULL,
    last_seen_at  INTEGER NOT NULL,
    fetched_at    INTEGER NOT NULL,
    fingerprint   TEXT NOT NULL
);
CREATE INDEX IF NOT EXISTS gig_event_start   ON gig_event(start_ts);
CREATE INDEX IF NOT EXISTS gig_event_country ON gig_event(country, start_ts);
CREATE INDEX IF NOT EXISTS gig_event_fp      ON gig_event(fingerprint);

CREATE TABLE IF NOT EXISTS gig_lineup (
    event_id    TEXT NOT NULL REFERENCES gig_event(id) ON DELETE CASCADE,
    position    INTEGER NOT NULL DEFAULT 0,
    artist_name TEXT NOT NULL,
    artist_mbid TEXT,
    billing     TEXT,
    PRIMARY KEY (event_id, artist_name)
);
CREATE INDEX IF NOT EXISTS gig_lineup_name ON gig_lineup(artist_name COLLATE NOCASE);

CREATE TABLE IF NOT EXISTS gig_event_source (
    event_id   TEXT NOT NULL REFERENCES gig_event(id) ON DELETE CASCADE,
    source     TEXT NOT NULL,
    source_id  TEXT NOT NULL,
    source_url TEXT,
    fetched_at INTEGER NOT NULL,
    PRIMARY KEY (source, source_id)
);
CREATE INDEX IF NOT EXISTS gig_event_source_ev ON gig_event_source(event_id);

CREATE TABLE IF NOT EXISTS gig_source_state (
    source        TEXT PRIMARY KEY,
    last_ok_at    INTEGER,
    last_err_text TEXT,
    error_count   INTEGER NOT NULL DEFAULT 0,
    cursor        TEXT,
    fetched       INTEGER NOT NULL DEFAULT 0
);

CREATE TABLE IF NOT EXISTS gig_geo_cache (
    query      TEXT PRIMARY KEY,
    lat        REAL,
    lon        REAL,
    label      TEXT,
    fetched_at INTEGER NOT NULL
);

CREATE TABLE IF NOT EXISTS gig_lib_artist (
    name_norm     TEXT PRIMARY KEY,
    name          TEXT NOT NULL,
    mbid          TEXT,
    owned         INTEGER NOT NULL DEFAULT 0,
    adjacent      INTEGER NOT NULL DEFAULT 0,
    adjacent_from TEXT,
    synced_at     INTEGER NOT NULL
);
CREATE INDEX IF NOT EXISTS gig_lib_artist_mbid ON gig_lib_artist(mbid);

CREATE TABLE IF NOT EXISTS gig_job (
    kind       TEXT PRIMARY KEY,
    next_due   INTEGER NOT NULL,
    last_run   INTEGER,
    last_ok    INTEGER,
    last_err   TEXT
);

-- Saved search locations for /events?loc=<id> (or ?lat=&lon=&label= per request)
CREATE TABLE IF NOT EXISTS gig_location (
    id         INTEGER PRIMARY KEY AUTOINCREMENT,
    label      TEXT NOT NULL,
    lat        REAL NOT NULL,
    lon        REAL NOT NULL,
    created_at INTEGER NOT NULL
);

-- Hand-kept festival dates (seed in gigs_server.py; POST /gigs/festival-manual to edit).
-- festival_lookup prefers these over gofestivals/Ticketmaster for the same name.
CREATE TABLE IF NOT EXISTS festival_manual (
    name       TEXT PRIMARY KEY,
    start      TEXT NOT NULL,
    title      TEXT,
    venue      TEXT,
    city       TEXT,
    country    TEXT,
    url        TEXT,
    source     TEXT
);
