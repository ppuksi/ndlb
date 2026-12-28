"""ndlb config.py — moved verbatim from bridge.py at S1 (plan 1 v2)."""

from __future__ import annotations

import http.client
import logging
import os


log = logging.getLogger("bridge")

NAVIDROME_URL = os.environ.get("NAVIDROME_URL", "http://host.docker.internal:4533").rstrip("/")

# The URL a CLIENT should use to reach Navidrome (the preview URL /libpreview hands out).
# Leave empty when NAVIDROME_URL is already reachable from the clients; set it when the bridge
# talks to Navidrome on loopback but the phone/desktop reach it on the LAN.
NAVIDROME_PUBLIC_URL = os.environ.get("NAVIDROME_PUBLIC_URL", "").strip().rstrip("/")

NAVIDROME_USER = os.environ.get("NAVIDROME_USER", "")

NAVIDROME_PASS = os.environ.get("NAVIDROME_PASS", "")

# plan 1A D2 follow-up: a separate Navidrome account for /libpreview stream URLs. The URL carries
# u/t/s (an account salt token), so a preview link leaked to a client should not be the bridge's
# own user. Empty = fall back to NAVIDROME_USER / NAVIDROME_PASS.
NAVIDROME_PREVIEW_USER = os.environ.get("NAVIDROME_PREVIEW_USER", "")

NAVIDROME_PREVIEW_PASS = os.environ.get("NAVIDROME_PREVIEW_PASS", "")

LIDARR_URL = os.environ.get("LIDARR_URL", "http://lidarr:8686").rstrip("/")

LIDARR_API_KEY = os.environ.get("LIDARR_API_KEY", "")

# Which import list to refresh when the published set changes. Left empty the
# bridge discovers it, which only works while exactly one CustomImport exists.
LIDARR_IMPORTLIST_ID = os.environ.get("LIDARR_IMPORTLIST_ID", "").strip()

# How long to wait for Lidarr to list an album after its artist is imported.
IMPORT_WAIT_SECONDS = int(os.environ.get("IMPORT_WAIT_SECONDS", "45"))

# MusicBrainz asks for no more than one request a second, and identifies
# callers by User-Agent. Only used to break a tie between same-named artists.
MB_USER_AGENT = os.environ.get(
    "MB_USER_AGENT",
    "navidrome-lidarr-bridge/1.0 (+https://github.com/danielbanariba/navidrome-lidarr-bridge)")

# Discogs carries releases MusicBrainz has never heard of, so it is the better
# source for "what did this band actually put out". Read access needs no OAuth:
# key and secret go straight in a header, and doing so lifts the rate limit from
# 25 requests a minute to 60. Both empty still works, just slower.
DISCOGS_KEY = os.environ.get("DISCOGS_KEY", "").strip()

DISCOGS_SECRET = os.environ.get("DISCOGS_SECRET", "").strip()

# Personal API token (DISCOGS_TOKEN) is the form a single user has, from
# discogs.com/settings/developers; it authenticates the same calls as key/secret.
DISCOGS_TOKEN = os.environ.get("DISCOGS_TOKEN", "").strip()

DISCOGS_MIN_INTERVAL = float(os.environ.get(
    "DISCOGS_MIN_INTERVAL",
    "1.1" if (DISCOGS_KEY and DISCOGS_SECRET) or DISCOGS_TOKEN else "2.5"))

REFRESH_SECONDS = int(os.environ.get("REFRESH_SECONDS", "900"))

# How long a download may sit without a single byte arriving before it is given
# up on. Indexers report the seeder count they saw when they indexed, not the
# one that exists when Lidarr grabs — so a release can pass a seeder threshold
# and still land in a swarm nobody is left in. Five of six queued downloads here
# sat at zero bytes for up to twenty-five hours, holding a slot and blocking the
# album behind them. Zero disables this entirely.
STALLED_HOURS = float(os.environ.get("STALLED_HOURS", "6"))

LISTEN_PORT = int(os.environ.get("LISTEN_PORT", "8687"))

# Loopback by default: the compose file publishes the port on 127.0.0.1 unless BIND_ADDR is
# set, so a fresh install is not reachable from the LAN or the internet until asked for.
LISTEN_HOST = os.environ.get("LISTEN_HOST", "127.0.0.1").strip() or "127.0.0.1"

# --- access control ------------------------------------------------------------------
# POSTs need one of: an Origin on ALLOWED_ORIGINS, a caller carrying X-NDLB-Token, or a
# loopback caller with no Origin at all (curl from inside the container/host).  Browsers may
# only READ an answer whose Origin is on the allowlist: the bridge never sends a wildcard
# Access-Control-Allow-Origin.  Native clients send no Origin, so the allowlist is only
# needed for the browser panel (which runs on Navidrome's origin).  GET reads are open on the
# LAN by design; the README lists them, and the default bind keeps them off other machines.
ALLOWED_ORIGINS = {o.strip().rstrip("/") for o in os.environ.get("ALLOWED_ORIGINS", "").split(",") if o.strip()}

# Shared secret for non-browser clients (the clients send it as X-NDLB-Token). When set,
# a POST carrying the token is accepted regardless of Origin; the Origin allowlist still works.
BRIDGE_TOKEN = os.environ.get("BRIDGE_TOKEN", "").strip()

# Fail closed: with no token and no origin allowlist there would be no guard at all (a page
# on the LAN could POST /request and start downloads), so main() refuses to start.
BOOT_REFUSAL = "" if (BRIDGE_TOKEN or ALLOWED_ORIGINS) else (
    "refusing to start: set BRIDGE_TOKEN (the X-NDLB-Token shared secret) and/or "
    "ALLOWED_ORIGINS; with both empty every POST and the /libpreview credential URL would "
    "be open. Generate a token with: openssl rand -hex 32")

STATE_DIR = os.environ.get("STATE_DIR", "/state")

# --- persistent Discover store (SQLite), 2026-12-19 ---
# The owner's ask: "There should probably be a db which grows slowly according the
# information we pull on and update on background!"  JSON caches have short TTLs and
# forget an entry the moment it expires; this store keeps successful upstream answers
# for days and refreshes the hot ones in the background. Never a partial/empty/error
# answer, never a lock held across a network call.
DB_PATH = os.path.join(STATE_DIR, "discover.db")

DB_ENABLED = os.environ.get("DB_ENABLED", "1").strip().lower() not in ("0", "false", "no")

DB_RETENTION_DAYS = float(os.environ.get("DB_RETENTION_DAYS", "120"))

DB_MAX_ROWS = int(os.environ.get("DB_MAX_ROWS", "20000"))

DB_REFRESH_ENABLED = os.environ.get("DB_REFRESH_ENABLED", "1").strip().lower() not in ("0", "false", "no")

DB_REFRESH_INTERVAL = int(os.environ.get("DB_REFRESH_INTERVAL", "1800"))

DB_REFRESH_BATCH = int(os.environ.get("DB_REFRESH_BATCH", "3"))

DB_HOT_DAYS = float(os.environ.get("DB_HOT_DAYS", "14"))

DB_REFRESH_PACE = float(os.environ.get("DB_REFRESH_PACE", "2.0"))

DB_QUEUE_MAX = int(os.environ.get("DB_QUEUE_MAX", "64"))

DB_CONN_FAIL_TTL = float(os.environ.get("DB_CONN_FAIL_TTL", "60"))

TRACKLIST_WARM_BATCH = int(os.environ.get("TRACKLIST_WARM_BATCH", "2"))

# api.lidarr.audio is rate limited: pause between lookups, and back a failing
# name off exponentially instead of re-asking for it every single sync.
LOOKUP_DELAY_SECONDS = float(os.environ.get("LOOKUP_DELAY_SECONDS", "0.5"))

MAX_BACKOFF_SECONDS = int(os.environ.get("MAX_BACKOFF_SECONDS", str(6 * 3600)))

# The userscript that draws the panel inside Navidrome, served from /panel.user.js.
PANEL_PATH = os.environ.get("PANEL_PATH", "/app/panel.user.js")

# Where /userscript.js mirrors the panel from, and for how long a copy is kept.
# Serving it here rather than sending the browser to GitHub keeps the download
# on the same origin, which a blocklist or a shield cannot quietly break, and
# lets Tampermonkey update itself from a URL that is always reachable.
USERSCRIPT_SOURCE = os.environ.get(
    "USERSCRIPT_SOURCE",
    "https://raw.githubusercontent.com/danielbanariba/"
    "navidrome-missing-albums-userscript/main/navidrome-missing-albums.user.js")

USERSCRIPT_TTL = int(os.environ.get("USERSCRIPT_TTL", "600"))

# The URL the browser reaches /userscript.js at. Tampermonkey re-checks whatever
# @updateURL says, so this has to be the address the browser can actually use —
# not the one the container sees. Left empty it is derived from the request,
# which is right when the bridge is reached directly and wrong behind a proxy
# that strips a path prefix.
PUBLIC_SCRIPT_URL = os.environ.get("PUBLIC_SCRIPT_URL", "").strip()

# --- /missing result cache (estate patch) ---------------------------------------------
# /missing is expensive when cold: Discogs lookups + Lidarr calls, 5-30 s for an artist with
# a big catalogue. Feishin and the Navidrome panel both fetch it on every artist page visit.
# Cache the answer per Navidrome artist id for TTL seconds; ?refresh=1 bypasses; a request
# that changes state clears the cache.
MISSING_CACHE_TTL = float(os.environ.get("MISSING_CACHE_TTL", "600"))

# Auto-escalation (item 3): N unsatisfied individual requests for one artist -> discography grab.
ESCALATE_MIN_REQUESTED = int(os.environ.get("ESCALATE_MIN_REQUESTED", "3"))

ESCALATE_AFTER = float(os.environ.get("ESCALATE_AFTER", "3600"))

ESCALATE_COOLDOWN = float(os.environ.get("ESCALATE_COOLDOWN", "21600"))

DISCOVER_TTL = float(os.environ.get("DISCOVER_TTL", str(7 * 86400)))

DISCOVER_ALGORITHM = os.environ.get(
    "DISCOVER_ALGORITHM",
    "session_based_days_7500_session_300_contribution_5_threshold_10_limit_100_filter_True_skip_30")

DISCOVER_LIMIT = int(os.environ.get("DISCOVER_LIMIT", "25"))

DISCOVER_MIN_INTERVAL = float(os.environ.get("DISCOVER_MIN_INTERVAL", "1.0"))

DISCOVER_WAIT = float(os.environ.get("DISCOVER_WAIT", "3.0"))

DISCOVER_ERROR_COOLDOWN = float(os.environ.get("DISCOVER_ERROR_COOLDOWN", "60"))

DISCOVER_ENABLED = os.environ.get("DISCOVER_ENABLED", "1").strip().lower() not in ("0", "false", "no")

DISCOVER_UA = "navidrome-lidarr-bridge/1.0 (+homelab)"

OWNED_CACHE_TTL = float(os.environ.get("OWNED_CACHE_TTL", "600"))

DISCOVER_ALBUM_WAIT = float(os.environ.get("DISCOVER_ALBUM_WAIT", "20"))

ARTIST_TTL = float(os.environ.get("ARTIST_TTL", str(7 * 86400)))

ARTIST_IMAGE_TTL = float(os.environ.get("ARTIST_IMAGE_TTL", str(30 * 86400)))

# A Deezer-sourced discography is a stopgap: retry MusicBrainz after 5 min.
ARTIST_FALLBACK_TTL = float(os.environ.get("ARTIST_FALLBACK_TTL", "300"))

MB_API = os.environ.get("MB_API", "https://musicbrainz.org/ws/2").rstrip("/")

MB_MIN_INTERVAL = float(os.environ.get("MB_MIN_INTERVAL", "1.2"))


class BridgeError(RuntimeError):
    pass


# Errors that mean "this HTTP call did not produce usable JSON". urlopen only
# wraps *connection* failures in URLError; timeouts, resets and truncated or
# non-JSON bodies surface while the body is being read.
FETCH_ERRORS = (OSError, ValueError, http.client.HTTPException, BridgeError)

COVER_TIMEOUT = float(os.environ.get("COVER_TIMEOUT", "6"))

COVER_FALLBACK_TIMEOUT = float(os.environ.get("COVER_FALLBACK_TIMEOUT", "6"))

COVER_MISS_TTL = float(os.environ.get("COVER_MISS_TTL", str(6 * 3600)))

# --- artist bio from the LOCAL Wikipedia (local Kiwix) + Wikidata sitelink -----------
KIWIX_URL = os.environ.get("KIWIX_URL", "").rstrip("/")

KIWIX_ENABLED = os.environ.get("KIWIX_ENABLED", "1").strip().lower() not in ("0", "false", "no")

KIWIX_TTL = float(os.environ.get("KIWIX_TTL", "86400"))

KIWIX_FAIL_TTL = float(os.environ.get("KIWIX_FAIL_TTL", "300"))

# --- musicdb integration (added 2026-12-19) -------------------------------------------------
# Primary source for the Discover reads: the musicdb artist store (:8691).
# Any error, timeout or pending (cold-miss) answer falls through to the existing live
# code path below, which stays untouched. Kill switch: MUSICDB_ENABLED=0 (or a dead
# MUSICDB_URL) turns every route back into the old code.
MUSICDB_URL = os.environ.get("MUSICDB_URL", "").rstrip("/")

MUSICDB_ENABLED = os.environ.get("MUSICDB_ENABLED", "1").strip().lower() not in ("0", "false", "no")

MUSICDB_TIMEOUT = float(os.environ.get("MUSICDB_TIMEOUT", "1.5"))

MUSICDB_TOKEN = os.environ.get("MUSICDB_TOKEN", "").strip()

MUSICDB_FEED_EVERY = float(os.environ.get("MUSICDB_FEED_EVERY", str(24 * 3600)))

ARTIST_RESOLVE_TTL = float(os.environ.get("ARTIST_RESOLVE_TTL", str(6 * 3600)))

# An unresolved answer is a question for the human, not a fact: never pin one for 6 h.
ARTIST_RESOLVE_UNRESOLVED_TTL = float(os.environ.get("ARTIST_RESOLVE_UNRESOLVED_TTL", "300"))

ALBUM_TTL = float(os.environ.get("ALBUM_TTL", str(7 * 86400)))

TOP_SONGS_TTL = float(os.environ.get("TOP_SONGS_TTL", str(7 * 86400)))

SIMILAR_SONGS_TTL = float(os.environ.get("SIMILAR_SONGS_TTL", str(24 * 3600)))

LATEST_TTL = float(os.environ.get("LATEST_TTL", "1800"))

GENRE_TTL = float(os.environ.get("GENRE_TTL", "3600"))

CHARTS_TTL = float(os.environ.get("CHARTS_TTL", str(6 * 3600)))

CHARTS_PLAYLIST_TTL = float(os.environ.get("CHARTS_PLAYLIST_TTL", str(7 * 86400)))

MIXLANE_URL = os.environ.get("MIXLANE_URL", "").rstrip("/")

MIXLANE_TOKEN = os.environ.get("MIXLANE_TOKEN", "").strip()

BROWSERFETCH_URL = os.environ.get("BROWSERFETCH_URL", "").rstrip("/")

BROWSERFETCH_TOKEN = os.environ.get("BROWSERFETCH_TOKEN", "").strip()

CHART_GENRES: dict[str, dict] = {
    "all": {"label": "Global Top", "kind": "chart", "id": 0},
    "pop": {"label": "Pop", "kind": "chart", "id": 132},
    "rap": {"label": "Rap / Hip-Hop", "kind": "chart", "id": 116},
    "rock": {"label": "Rock", "kind": "chart", "id": 152},
    "dance": {"label": "Dance", "kind": "chart", "id": 113},
    "electro": {"label": "Electro", "kind": "chart", "id": 106},
    "rnb": {"label": "R&B", "kind": "chart", "id": 165},
    "alternative": {"label": "Alternative", "kind": "chart", "id": 85},
    "jazz": {"label": "Jazz", "kind": "chart", "id": 129},
    "metal": {"label": "Metal", "kind": "chart", "id": 464},
    "soul": {"label": "Soul & Funk", "kind": "chart", "id": 169},
    "blues": {"label": "Blues", "kind": "chart", "id": 153},
    "folk": {"label": "Folk", "kind": "chart", "id": 466},
    "reggae": {"label": "Reggae", "kind": "chart", "id": 144},
    "classical": {"label": "Classical", "kind": "chart", "id": 98},
    "latin": {"label": "Latin", "kind": "chart", "id": 197},
    "hardstyle": {"label": "Hardstyle", "kind": "playlist", "query": "hardstyle top 100"},
    "trance": {"label": "Trance", "kind": "playlist", "query": "trance top 100"},
    "techno": {"label": "Techno", "kind": "playlist", "query": "techno top 100"},
    "tech-house": {"label": "Tech House", "kind": "playlist", "query": "tech house top 100"},
    "house": {"label": "House", "kind": "playlist", "query": "house top 100"},
    "drum-and-bass": {"label": "Drum & Bass", "kind": "playlist", "query": "drum and bass top 100"},
    "dubstep": {"label": "Dubstep", "kind": "playlist", "query": "dubstep top 100"},
    "hardcore": {"label": "Hardcore", "kind": "playlist", "query": "hardcore top 100"},
    "spotify-global": {"label": "Spotify Global", "kind": "kworb",
                       "url": "https://kworb.net/spotify/country/global_daily.html"},
    "spotify-global-weekly": {"label": "Spotify Global Weekly", "kind": "kworb",
                              "url": "https://kworb.net/spotify/country/global_weekly.html"},
    "spotify-finland": {"label": "Spotify Finland", "kind": "kworb",
                        "url": "https://kworb.net/spotify/country/fi_daily.html"},
    "spotify-finland-weekly": {"label": "Spotify Finland Weekly", "kind": "kworb",
                               "url": "https://kworb.net/spotify/country/fi_weekly.html"},
    "traxsource-top": {"label": "Traxsource Top 100", "kind": "traxsource",
                       "url": "https://www.traxsource.com/top/tracks"},
    "traxsource-preorders": {"label": "Traxsource Pre-orders", "kind": "traxsource",
                             "url": "https://www.traxsource.com/top/preorder-tracks"},
    "beatport-top": {"label": "Beatport Top 100", "kind": "beatport",
                     "url": "https://www.beatport.com/top-100"},
    "beatport-releases-top": {"label": "Beatport Top 100 Releases", "kind": "beatport-releases",
                              "url": "https://www.beatport.com/top-100-releases"},
    "beatport-hype": {"label": "Beatport Hype Top 100", "kind": "beatport",
                      "url": "https://www.beatport.com/hype-100"},
    "beatport-hard-dance": {"label": "Beatport Hard Dance / Hardcore", "kind": "beatport",
                            "url": "https://www.beatport.com/genre/hard-dance-hardcore-neo-rave/8/top-100"},
    "beatport-hard-techno": {"label": "Beatport Hard Techno", "kind": "beatport",
                             "url": "https://www.beatport.com/genre/hard-techno/2/top-100"},
    "beatport-trance": {"label": "Beatport Trance", "kind": "beatport",
                        "url": "https://www.beatport.com/genre/trance-main-floor/7/top-100"},
    "beatport-techno": {"label": "Beatport Techno", "kind": "beatport",
                        "url": "https://www.beatport.com/genre/techno-peak-time-driving/6/top-100"},
    "beatport-tech-house": {"label": "Beatport Tech House", "kind": "beatport",
                            "url": "https://www.beatport.com/genre/tech-house/11/top-100"},
    "beatport-house": {"label": "Beatport House", "kind": "beatport",
                       "url": "https://www.beatport.com/genre/house/5/top-100"},
    "beatport-drum-bass": {"label": "Beatport Drum & Bass", "kind": "beatport",
                           "url": "https://www.beatport.com/genre/drum-bass/1/top-100"},
    "beatport-dubstep": {"label": "Beatport Dubstep", "kind": "beatport",
                         "url": "https://www.beatport.com/genre/dubstep/18/top-100"},
    "beatport-psy-trance": {"label": "Beatport Psy-Trance", "kind": "beatport",
                            "url": "https://www.beatport.com/genre/psy-trance/13/top-100"},
    "beatport-melodic": {"label": "Beatport Melodic House & Techno", "kind": "beatport",
                         "url": "https://www.beatport.com/genre/melodic-house-techno/90/top-100"},
    # hardstyle.com publishes its own Hardstyle / Hardcore Top 100 (plain HTML, own previews).
    "hardstyle-com": {"label": "Hardstyle.com Top 100", "kind": "hardstyle-com",
                      "url": "https://hardstyle.com/en/charts?genre=hardstyle"},
    "hardcore-com": {"label": "Hardstyle.com Hardcore Top 100", "kind": "hardstyle-com",
                     "url": "https://hardstyle.com/en/charts?genre=hardcore"},
}

# --- chart storage: DB row per genre, refreshed in the background -------------------------
# The owner's rule: a chart is pulled by the bridge in the background and kept in the DB, so a
# client click never triggers an upstream render (beatport via browserfetch is ~17 s each and
# used to be the reason clicking a chart "downloaded everything" or popped a browser up).
CHART_WARM_AGE = float(os.environ.get("CHART_WARM_AGE", str(12 * 3600)))   # refresh older than (2x/day)

CHART_WARM_SCAN = float(os.environ.get("CHART_WARM_SCAN", str(6 * 3600)))  # scan every

CHART_WORK_PACE = float(os.environ.get("CHART_WORK_PACE", "5"))            # between refreshes

ARTIST_ALIAS_TTL = float(os.environ.get("ARTIST_ALIAS_TTL", str(7 * 86400)))

_REMIX_TTL = float(os.environ.get("REMIX_TTL", "3600"))

_REMIX_PREVIEW_TTL = 30 * 86400

DJ_SETS_TTL = float(os.environ.get("DJ_SETS_TTL", str(12 * 3600)))

SHOWS_TTL = float(os.environ.get("SHOWS_TTL", str(6 * 3600)))

ADJACENT_TTL = float(os.environ.get("ADJACENT_TTL", str(24 * 3600)))

TRACKLIST_TTL = float(os.environ.get("TRACKLIST_TTL", str(180 * 86400)))

# a miss (no tracklist found) is retried after 3 days, not kept for the full 180
TRACKLIST_NEG_TTL = float(os.environ.get("TRACKLIST_NEG_TTL", str(3 * 86400)))

# 1001Tracklists tracklists: the page is behind a Cloudflare Turnstile forwarder interstitial that
# plain curl, headless Chrome and the Android-UA browserfetch path all bounce off. Two ways in:
#  1. phonefetch (a real Android Chrome over adb/CDP, PHONEFETCH_TOKEN) - free, and
#     the HTML is parsed here (`_tl1001_lines_from_html`). Preferred when the token is set.
#  2. OpenAny gateway (paid, 1 API.SH credit per tracklist, OPENANY_API_KEY) - the fallback.
# The tracklist URL is resolved through SearXNG either way. Neither configured -> feature off.
OPENANY_API_KEY = os.environ.get("OPENANY_API_KEY", "").strip()

OPENANY_BASE = os.environ.get("OPENANY_BASE", "https://api.openany.si/v1/agent-apis/apish").rstrip("/")

PHONEFETCH_URL = os.environ.get("PHONEFETCH_URL", "").rstrip("/")

PHONEFETCH_TOKEN = os.environ.get("PHONEFETCH_TOKEN", "").strip()

SEARXNG_URL = os.environ.get("SEARXNG_URL", "").rstrip("/")

TL1001_TTL = float(os.environ.get("TL1001_TTL", str(180 * 86400)))

TL1001_NEG_TTL = float(os.environ.get("TL1001_NEG_TTL", str(7 * 86400)))

# tracklist line enrichment (Deezer preview/cover + library ownership): cached per line
TL_LINE_TTL = float(os.environ.get("TL_LINE_TTL", str(30 * 86400)))

TL_LINE_MISS_TTL = float(os.environ.get("TL_LINE_MISS_TTL", str(14 * 86400)))

MIX_PER_SOURCE = int(os.environ.get("MIX_PER_SOURCE", "4"))

_PODCAST_TTL = float(os.environ.get("PODCAST_MIX_TTL", str(6 * 3600)))

_ITUNES_TTL = float(os.environ.get("ITUNES_MIX_TTL", str(6 * 3600)))

_MIXENG_TTL = float(os.environ.get("MIXENGINE_TTL", str(6 * 3600)))

_MIXENG_MIN_SEC = int(os.environ.get("MIXENGINE_MIN_SEC", "600"))

PREVIEW_CACHE_TTL = float(os.environ.get("PREVIEW_CACHE_TTL", "600"))

# --- TRACKLANE ROUTE (single songs, additive 2026-12-18) ------------------------------
# The Soulseek lane lives on its own service (tracklane :8688). These few lines
# forward POST /track and GET /track/<job> to it so the Feishin fork and the Navidrome
# panel can request one song with the same base URL they already use for albums.
# Env: TRACKLANE_URL (e.g. http://tracklane:8688), TRACKLANE_TOKEN (tracklane's
# TRACK_TOKEN). No Lidarr involvement: a track request never becomes an album.
TRACKLANE_URL = os.environ.get("TRACKLANE_URL", "").rstrip("/")

TRACKLANE_TOKEN = os.environ.get("TRACKLANE_TOKEN", "").strip()

# Stale-fallback retention windows (seconds; env-tunable in days). The background
# loop uses the shorter, per-kind normal TTL from the module's own constants.
DB_RETENTION = {
    "artist": float(os.environ.get("DB_RETENTION_ARTIST", "365")) * 86400,
    "artist_resolve": float(os.environ.get("DB_RETENTION_ARTIST_RESOLVE", "365")) * 86400,
    "top_songs": float(os.environ.get("DB_RETENTION_TOP_SONGS", "14")) * 86400,
    # remix rows are cheap static facts: kept indefinitely (owner 2026-12-22); 100 years
    # stands in for forever without depending on float("inf") anywhere in the SQL math.
    "remixes": float(os.environ.get("DB_RETENTION_REMIXES", str(100 * 365))) * 86400,
    "genre": float(os.environ.get("DB_RETENTION_GENRE", "14")) * 86400,
    "mixes": float(os.environ.get("DB_RETENTION_MIXES", "90")) * 86400,
    "lib_mixes": float(os.environ.get("DB_RETENTION_LIB_MIXES", "30")) * 86400,
    "search_tracks": float(os.environ.get("DB_RETENTION_SEARCH_TRACKS", "1")) * 86400,
    "bio": float(os.environ.get("DB_RETENTION_BIO", "365")) * 86400,
    "missing": float(os.environ.get("DB_RETENTION_MISSING", "14")) * 86400,
    # chart rows are refreshed in the background every few hours; keep them long enough that a
    # quiet night never turns a click into a live render
    "chart": float(os.environ.get("DB_RETENTION_CHART", "30")) * 86400,
    "similar_songs": float(os.environ.get("DB_RETENTION_SIMILAR_SONGS", "90")) * 86400,
    # identity facts (MBID <-> Discogs id, MB name lookups): kept forever (owner 2026-12-22)
    "discogs_artist": float(os.environ.get("DB_RETENTION_DISCOGS", str(100 * 365))) * 86400,
    "discogs_disc": float(os.environ.get("DB_RETENTION_DISCOGS", str(100 * 365))) * 86400,
    "mb_name": float(os.environ.get("DB_RETENTION_MB_NAME", str(100 * 365))) * 86400,
    "latest": float(os.environ.get("DB_RETENTION_LATEST", "3")) * 86400,
    "dj_sets": float(os.environ.get("DB_RETENTION_DJ_SETS", "30")) * 86400,
    "recent": float(os.environ.get("DB_RETENTION_RECENT", "1")) * 86400,
    "shows": float(os.environ.get("DB_RETENTION_SHOWS", "7")) * 86400,
    "adjacent": float(os.environ.get("DB_RETENTION_ADJACENT", "7")) * 86400,
    # a fetched tracklist is a stored fact over static music: kept forever (owner 2026-12-22);
    # 100 years ~= forever. The expensive scrape is never redone because the row aged out.
    "tracklist": float(os.environ.get("DB_RETENTION_TRACKLIST", str(100 * 365))) * 86400,
    "tracklist1001": float(os.environ.get("DB_RETENTION_TRACKLIST1001", str(100 * 365))) * 86400,
    "tl_line": float(os.environ.get("DB_RETENTION_TL_LINE", str(100 * 365))) * 86400,
}

_MIXCLOUD_TTL = 600

# S6: the three env reads that used to live inside main() (gate 5: os.environ only here)
LOG_LEVEL = os.environ.get("LOG_LEVEL", "INFO")

SNAPSHOT_ENABLED = os.environ.get("SNAPSHOT_ENABLED", "1") != "0"

CHARTS_WARM_ENABLED = os.environ.get("CHARTS_WARM_ENABLED", "1") != "0"

# plan 1A: the gigs lane behind the bridge (row in ndlb/registry.py). Empty = module not configured.
GIGS_URL = os.environ.get("GIGS_URL", "").rstrip("/")

GIGS_TIMEOUT = float(os.environ.get("GIGS_TIMEOUT", "8") or "8")
