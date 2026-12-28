"""Per-view JSON specs: `GET /views/<name>` (v69 spec renderer).

The client renders a view by walking one of these documents with a closed registry of block
kinds. The bridge owns *which sections exist, which endpoint feeds them, which facets and rows
they have*; the client owns rendering, state and the player.

Two fences, both enforced here:

1. **The vocabulary is closed and lives in this file** (`BLOCK_KINDS`, `ROW_KINDS`, `VERBS`,
   `FORMATTERS`, `ENDPOINTS`). `validate()` rejects an unknown name, and the tests assert every
   shipped spec survives it — a typo must fail at the bridge, not render a hole on a desktop.
2. **A spec never names a client route or a client component's internals.** An endpoint here is a
   *bridge route* (`ENDPOINT_PATHS` maps the name the client knows to the path this server
   serves); an action is a verb the client resolves; anything state-bearing is a named widget the
   client declares it knows (`WIDGETS`), not something this file describes.

Pure data + pure functions: no upstream call, no I/O. `view_spec()` is a dict lookup, so the route
answers in microseconds and is stable across calls (the client caches it for the session).
"""

from __future__ import annotations

VIEW_VERSION = 1

# What a spec may name. The client mirrors these in kit/spec.ts; a name missing on either side is
# a fallback-to-legacy, never a half-rendered page.
BLOCK_KINDS = ("title", "chips", "section", "note", "component", "detailHeader", "tracklist", "cardGrid", "group", "header")
ROW_KINDS = ("track", "mover", "release")
VERBS = (
    "navigate",
    "openArtistByName",
    "openAlbum",
    "openDiscoverAlbum",
    "openTag",
    "openGigs",
    "openRemix",
    "play",
    "preview",
    "setParam",
    "openModal",
    "component",
)
FORMATTERS = (
    "chartLimit",
    "mixQuery",
    "moversMeta",
    "moversNote",
    # the tag page's wording, kept on the client side of the lane: the bridge serves the lane
    # (genre, curated label, borrowed-from tag), the client writes the sentence
    "laneHeading",
    "laneTitle",
    "artistsIn",
    "newIn",
    "noLaneTag",
)
# The client registers one hook per endpoint; the bridge must serve the path it maps to.
ENDPOINT_PATHS = {
    "charts": "/charts",
    "movers": "/movers",
    "album": "/release-group",
    "similar-albums": "/similar-albums",
    "artist": "/artist",
    "top-songs": "/top-songs",
    # v80: the tag page's two reads. `tag-charts` is /charts again, named apart because the client
    # renders it with the tag lane's wording and the tag page's own query key (it is not the Top
    # Lists chart: no picker, 15 rows, no background poll).
    "genre-hub": "/genre-hub",
    "tag-charts": "/charts",
}
ENDPOINTS = tuple(ENDPOINT_PATHS)
# State-bearing client surfaces a spec may reference (the escape hatch, by name only).
WIDGETS = (
    "mixes",
    "albumActions",
    "albumNav",
    "albumPartial",
    "artistActions",
    "artistLinks",
    "artistGigs",
    "artistSingles",
    "artistUnresolved",
    "djSets",
    # v84: the Discover landing's state-bearing surfaces. The page is almost all state (seed,
    # mode, requests, search, three tabs, two song rails with their own refresh), so the spec
    # carries its structure (tab strip, the when-conditions, the order) and the state stays in
    # these widgets, as the rule says: a spec references state-bearing components, never
    # restates them.
    "discoverTabs",
    "freshDiscoveries",
    "recentAdded",
    "discoverBoard",
    "discoverSongs",
)
REF_SCHEMES = ("param", "url", "data", "row", "pref")
WHEN_KEYS = ("param", "from", "equals", "in", "notEquals")
# The headerless layout containers a `group` block may name (the page's own two-column wrappers).
GROUP_LAYOUTS = ("columns", "duo")
# The text treatments a `note` block may name (`bio` is the artist page's paragraph).
NOTE_VARIANTS = ("bio",)
# Where a chip row's options come from: the chart catalog's grouped picker, or an endpoint def's
# own list (the tag page's artist / similar-genre strips). `read` chips name a `data` block.
CHIPS_SOURCES = ("chart-catalog", "read")


# --------------------------------------------------------------------------------------------------
# The views. One entry per page that has been migrated; a view absent here is served as 404 and the
# client renders its hand-written twin (which is also the rollback: delete an entry, done).
# --------------------------------------------------------------------------------------------------

CHARTS = {
    "version": VIEW_VERSION,
    "view": "charts",
    "blocks": [
        {"kind": "title", "text": "Top Lists"},
        {
            "kind": "chips",
            "param": "genre",
            # the chosen chart's label, so the section title and the mixes search use the picker's
            # own wording (the client writes it as a second param on every selection)
            "labelParam": "genreLabel",
            "source": "chart-catalog",
            "default": "all",
            # the label of the default chart, declared so a title never waits for the catalog
            # (CHART_GENRES["all"].label in domain/charts.py — a test keeps them equal)
            "defaultLabel": "Global Top",
        },
        {
            "kind": "section",
            "when": {"param": "genre", "equals": "__movers__"},
            "title": "New & Rising · Beatport Top 100",
            "action": {"fmt": "moversMeta", "of": {"from": "data:movers"}},
            "data": {"endpoint": "movers"},
            "row": "mover",
            "empty": "No rank changes since the last snapshot.",
            "errorPrefix": "Movers lookup failed: ",
            "notice": {
                "when": "notEnough",
                "text": {"fmt": "moversNote", "of": {"from": "data:movers"}},
            },
        },
        {
            "kind": "section",
            "when": {"param": "genre", "notEquals": "__movers__"},
            "title": {"from": "param:genreLabel"},
            "data": {
                "endpoint": "charts",
                "params": {
                    "genre": {"from": "param:genre"},
                    # the long curated lanes ask for 100 rows, the editorial charts for 50
                    "limit": {"fmt": "chartLimit", "of": {"from": "param:genre"}},
                },
            },
            "row": "track",
            # the golden R: the client's own lane rule decides which charts get it
            "remixes": True,
            "empty": "No tracks for this genre.",
            "errorPrefix": "Charts lookup failed: ",
            "notice": {
                "when": "pending",
                "text": "The bridge is fetching this chart in the background. It appears on its own in a few seconds.",
            },
        },
        {
            "kind": "component",
            "name": "mixes",
            "when": {"param": "genre", "notEquals": "__movers__"},
            "props": {
                "query": {"fmt": "mixQuery", "of": {"from": "param:genreLabel"}},
                "title": "New",
            },
        },
    ],
}

# --------------------------------------------------------------------------------------------------
# The album page (/discover/album/:rgMbid). Three kinds carry it:
#
#   detailHeader — the cover / title / facts / tags / nav / actions header. Used by this page only
#                  today, because it is the only *detail* surface on the spec renderer: the artist
#                  catalogue and the discover landing are card grids, and the gigs page's detail is
#                  a modal. It is a kind rather than a `component` widget because the header is
#                  data-shaped (cover, facts, tags from the album read) and holds no state; the
#                  state-bearing parts of it (the request button, the prev/next nav, the partial
#                  notice) are the three widgets below.
#   tracklist    — an ordered album tracklist whose rows own their fetch state (the row component
#                  is `AlbumTrackRow`: index, title, per-row fetch/preview/play). A `section` row
#                  cannot express it: its rows are chart rows (rank/badge/preview) and the album
#                  row reads the shared fetch registry per track. One view today; the artist
#                  catalogue's album tracklists are the second caller the plan names.
#   cardGrid     — a grid of album cards over an album list (`similar-albums` here). One view
#                  today; the discover landing and the artist catalogue reuse it next (plan).
#
# The `album` read is a page-level read: it feeds the header and the tracklist, so both blocks
# name it and share the legacy query key (one request, the same cache the twin used).
# --------------------------------------------------------------------------------------------------

ALBUM = {
    "version": VIEW_VERSION,
    "view": "album",
    "blocks": [
        {
            "kind": "detailHeader",
            # `refreshTick` is the retry counter: the partial-tracklist notice's Retry button bumps
            # it, which is the legacy page's `refreshTick` query key (one forced bridge refresh).
            "data": {
                "endpoint": "album",
                "params": {
                    "rgMbid": {"from": "param:rgMbid"},
                    "refreshTick": {"from": "param:albumRefresh"},
                },
            },
            # the header's state-bearing slots: named widgets, the same allowlist as `component`
            "nav": {
                "name": "albumNav",
                "props": {
                    "data": {"from": "data:album"},
                    "rgMbid": {"from": "param:rgMbid"},
                },
            },
            "actions": {
                "name": "albumActions",
                "props": {
                    "data": {"from": "data:album"},
                    "rgMbid": {"from": "param:rgMbid"},
                },
            },
            "extra": {
                "name": "albumPartial",
                "props": {"data": {"from": "data:album"}},
            },
            # the three lookup states' wording (the artist page says its own)
            "errorPrefix": "Album lookup failed: ",
            "empty": "No data for this album.",
            "pending": "Loading the album…",
            "retryParam": "albumRefresh",
        },
        {
            "kind": "tracklist",
            "title": "Tracklist",
            "data": {
                "endpoint": "album",
                "params": {
                    "rgMbid": {"from": "param:rgMbid"},
                    "refreshTick": {"from": "param:albumRefresh"},
                },
            },
            "empty": "MusicBrainz lists no tracks for this release.",
        },
        {
            "kind": "cardGrid",
            "title": "Similar albums",
            "action": "same ballpark · era, tags, related artists",
            "data": {
                "endpoint": "similar-albums",
                "params": {"rgMbid": {"from": "param:rgMbid"}, "limit": 8},
            },
        },
    ],
}

# --------------------------------------------------------------------------------------------------
# The artist catalogue (/discover/artist/:mbid, /discover/artist-name, and the library artist page's
# Discography tab). Two entry points, one page: the Discover route carries a MusicBrainz id, the
# library tab a Navidrome id, so the page `read` passes both and the client picks (the legacy page
# did the same with `artistId ? fetchArtistById : fetchArtistDetail`).
#
# The view adds ONE block kind, `group`:
#
#   group        — a headerless container that lays its children out in the page's own two-column
#                  wrappers (`.detailColumns`, `.duoColumns`). `section` cannot stand in for it: a
#                  section always emits its own `<section>` + title row, so nesting two sections
#                  would add two nodes and a class the legacy page never drew. The wrappers are part
#                  of this page's DOM, so they have to be expressible; a container with a closed
#                  pair of layouts is the smallest way to say it. (Any page with columns reuses it.)
#
# Everything else is a reuse of v74's archetypes:
#
#   detailHeader — the artist header (picture, name, disambiguation, facts, tag chips, links, the
#                  Open in library / Request studio albums row). v74 built it for the album page
#                  with the data-shaped part read from the block's endpoint and the state-bearing
#                  slots named as widgets; this view is the second caller the plan promised.
#   cardGrid     — the owned strip and the "albums not in library" grid. The endpoint def supplies
#                  the cards (`subset` param picks owned / missing) and the per-card action slot;
#                  the per-card fetch state lives in the renderer, never in the spec.
#   section      — the top 20 songs (`row: track`); the endpoint def maps a Deezer row to the shared
#                  track row and resolves the album's MusicBrainz id from the page's discography.
#   note         — the bio paragraph (`variant: bio`) and the MusicBrainz-partial notice with its
#                  Retry (`retryParam` bumps the read's tick, exactly the album page's refreshTick).
#   component    — the state-bearing surfaces: the bulk request row, the link chips, the gigs strip
#                  (its own read, like the mixes strip), the Singles & EPs list (per-row request
#                  state + Show all), the DJ sets column (its own two reads) and the unresolved
#                  library credit, which is a whole alternative page shape.
#
# The unresolved branch is why a block's `when` may name a data reference: a library credit
# MusicBrainz cannot name renders a different page (library name, Deezer catalogue, candidates),
# and that decision is the bridge's answer, not a route param. `when` stays a show/hide over one
# resolved value — no expression, no loop.
# --------------------------------------------------------------------------------------------------

# the artist page's one read, named by the page and by each block that draws from it (one query key,
# so the blocks share the page's answer instead of asking twice)
_ARTIST_PARAMS = {
    "id": {"from": "param:artistId"},
    "mbid": {"from": "param:mbid"},
    "refreshTick": {"from": "param:artistRefresh"},
}

# "the bridge answered for this artist" — every resolved-artist block carries it
_ARTIST_RESOLVED = {"from": "data:artist.resolved", "notEquals": "false"}

ARTIST = {
    "version": VIEW_VERSION,
    "view": "artist",
    "read": {"endpoint": "artist", "params": dict(_ARTIST_PARAMS)},
    "blocks": [
        {
            "kind": "component",
            "name": "artistUnresolved",
            "when": {"from": "data:artist.resolved", "equals": "false"},
            "props": {"data": {"from": "data:artist"}},
        },
        {
            "kind": "detailHeader",
            "when": _ARTIST_RESOLVED,
            "data": {"endpoint": "artist", "params": dict(_ARTIST_PARAMS)},
            "actions": {
                "name": "artistActions",
                "props": {"data": {"from": "data:artist"}},
            },
            "extra": {
                "name": "artistLinks",
                "props": {"data": {"from": "data:artist"}},
            },
            "errorPrefix": "Artist lookup failed: ",
            "empty": "No data for this artist.",
            "pending": "Loading the discography…",
        },
        {
            "kind": "note",
            "variant": "bio",
            "when": _ARTIST_RESOLVED,
            "text": {"from": "data:artist.artist.bio"},
        },
        {
            "kind": "component",
            "name": "artistGigs",
            "when": _ARTIST_RESOLVED,
            "props": {"artist": {"from": "data:artist.artist.name"}},
        },
        {
            "kind": "note",
            "when": {"from": "data:artist.discographyError", "equals": "true"},
            "text": "MusicBrainz did not answer for the album list.",
            "retryParam": "artistRefresh",
        },
        {
            "kind": "cardGrid",
            "when": _ARTIST_RESOLVED,
            "title": "In your library",
            "data": {"endpoint": "artist", "params": {**_ARTIST_PARAMS, "subset": "owned"}},
        },
        {
            "kind": "group",
            "layout": "columns",
            "when": _ARTIST_RESOLVED,
            "blocks": [
                {
                    "kind": "cardGrid",
                    "title": "Missing albums",
                    "data": {"endpoint": "artist", "params": {**_ARTIST_PARAMS, "subset": "missing"}},
                },
                {
                    "kind": "section",
                    "title": "Top songs",
                    "row": "track",
                    # one `.songList` column, as the page always drew them
                    "columns": False,
                    # every top-songs row carries the golden R (the page passed onRemix on all
                    # of them, not a lane rule: remixEligible still hides it on a long mix)
                    "remixes": True,
                    # the single-song lane is asked for the catalogue's artist spelling, not the
                    # Deezer row's (the legacy page passed fetchArtist={artistName})
                    "fetchArtist": {"from": "data:artist.artist.name"},
                    "data": {
                        "endpoint": "top-songs",
                        "params": {
                            "artist": {"from": "data:artist.artist.name"},
                            "limit": 20,
                            "mbid": {"from": "data:artist.artist.mbid"},
                        },
                    },
                    "empty": "No top songs for this artist.",
                    "errorPrefix": "Top songs lookup failed: ",
                },
            ],
        },
        {
            "kind": "group",
            "layout": "duo",
            "when": _ARTIST_RESOLVED,
            "blocks": [
                {
                    "kind": "component",
                    "name": "artistSingles",
                    "props": {"data": {"from": "data:artist"}},
                },
                {
                    "kind": "component",
                    "name": "djSets",
                    "props": {"artist": {"from": "data:artist.artist.name"}},
                },
            ],
        },
    ],
}

# --------------------------------------------------------------------------------------------------
# The genre dive (/discover/tag?tag=...). One read carries the page: `GET /genre-hub` answers the
# tagged artists, the similar genres, the new releases and the hot movers for one tag, and now
# also the tag's chart *lane* (`lane`) and whether the tag has anything at all (`empty`).
#
# The lane is why this page could not be a spec before v80. Every region depends on it - the
# heading's second line, the Top tracks section's existence, its title ("Top tracks · House") and
# its read's genre (`house`, which is not the tag for "deep house") - and resolving it (exact
# alias -> whole-word rule -> one hop through the similar genres) is a computation. It runs in
# the bridge, next to TAG_LANES, so the spec only substitutes: `data:genre-hub.lane.genre` is the
# section's read and its show/hide, `lane.title`/`lane.heading` are the two lines of wording.
#
# Two additions carry it on the client side:
#
#   header  - `.header` > `.heading` > `.title` + `.source`: a page heading with a sub-line, which
#             `title` cannot draw (a bare `.title` div) and `detailHeader` cannot either (that is
#             a detail surface: picture box, facts, tag chips, nav).
#   release - the New-in-this-tag row: an empty cover box, a title and an artist in one meta
#             column, and the owned play / "In library" mark. It is not a `track` row: `TrackRow`
#             always emits its two `.trackSlot` spans and the `.trackAction` wrapper, and this row
#             is a `songCols` block instead. It carries no per-row state, so it is a row kind and
#             not a widget.
#
# The chips strips are `chips` blocks with `source: read`: the endpoint def maps the read's
# artists / similar genres to chip options (label, per-chip title, the verb a click resolves),
# and the renderer draws one plain `.chipRow` - the catalog picker's two grouped rows are the
# other source.
#
# The `tagRefresh` param is the note's Retry: it is part of the hub read's query key, so a Retry
# is one new key (the page's old Retry refetched the tag probe, which is now the bridge's job).
# --------------------------------------------------------------------------------------------------

def _tag_read(pick: str) -> dict:
    """One strip's read: the hub for this tag, plus which strip of the answer it draws."""
    return {
        "endpoint": "genre-hub",
        "params": {
            "tag": {"from": "url:tag"},
            "limit": 12,
            "pick": pick,
            "refreshTick": {"from": "param:tagRefresh"},
        },
    }


DISCOVER_TAG = {
    "version": VIEW_VERSION,
    "view": "discover-tag",
    "read": {
        "endpoint": "genre-hub",
        "params": {
            "tag": {"from": "url:tag"},
            "limit": 12,
            "refreshTick": {"from": "param:tagRefresh"},
        },
    },
    "blocks": [
        {
            "kind": "header",
            "title": {"from": "url:tag"},
            # "genre dive · Top tracks from the House chart" / plain "genre dive" with no lane
            "sub": {"fmt": "laneHeading", "of": {"from": "data:genre-hub.lane"}},
        },
        {
            "kind": "section",
            # no lane, no Top tracks section (the legacy page's `lane ? <Section/> : null`)
            "when": {"from": "data:genre-hub.lane.genre", "notEquals": ""},
            "title": {"fmt": "laneTitle", "of": {"from": "data:genre-hub.lane"}},
            "data": {
                "endpoint": "tag-charts",
                "params": {
                    # the resolved lane's genre, never the tag: /charts does not resolve tags
                    "genre": {"from": "data:genre-hub.lane.genre"},
                    "limit": 15,
                    # the action line's wording when the lane was borrowed from a similar genre
                    "laneVia": {"from": "data:genre-hub.lane.via"},
                },
            },
            "row": "track",
            # one `.songList` column, as the page always drew the tag's chart
            "columns": False,
            # the golden R on every row here: the legacy page passed onRemix unconditionally, and
            # every lane TAG_LANES can produce is in the client's remix-eligible set
            "remixes": True,
            "empty": "No tracks for this chart.",
            "errorPrefix": "Chart lookup failed: ",
        },
        {
            "kind": "section",
            "when": {"from": "data:genre-hub.has.artists", "equals": "true"},
            "title": {"fmt": "artistsIn", "of": {"from": "url:tag"}},
            "action": "tagged with this genre",
            "blocks": [
                {"kind": "chips", "source": "read", "data": _tag_read("artists")},
            ],
        },
        {
            "kind": "section",
            "when": {"from": "data:genre-hub.has.similar", "equals": "true"},
            "title": "Similar genres",
            "action": "tag co-occurrence",
            "blocks": [
                {"kind": "chips", "source": "read", "data": _tag_read("similar-genres")},
            ],
        },
        {
            "kind": "section",
            "when": {"from": "data:genre-hub.has.new", "equals": "true"},
            "title": {"fmt": "newIn", "of": {"from": "url:tag"}},
            "action": "releases in the last 180 days",
            "data": _tag_read("new"),
            "row": "release",
            "columns": False,
        },
        {
            "kind": "section",
            "when": {"from": "data:genre-hub.has.movers", "equals": "true"},
            "title": "Hot",
            "action": "chart movers",
            "data": _tag_read("movers"),
            "row": "track",
            "columns": False,
            "remixes": True,
        },
        {
            "kind": "note",
            # the bridge's own answer: no lane and nothing tagged with it is known
            "when": {"from": "data:genre-hub.empty", "equals": "true"},
            "text": {"fmt": "noLaneTag", "of": {"from": "url:tag"}},
            "retryParam": "tagRefresh",
        },
    ],
}

# --------------------------------------------------------------------------------------------------
# The Discover landing (/discover). Two other tabs (New & Fresh, Latest) live in the same page and
# are switched by the `tab` param, which is mirrored into the URL (`urlParams`) so that opening an
# album from a tab and pressing Back lands on the tab you left - the behaviour the hand-written
# page had.
#
# The body is state all the way down: the seed (an explicit artist, the playing song, or the
# bridge's random pick), the similarity mode, a "Reshuffle" roll, the artist lookup, per-row
# request state, the similar-songs rail's own refresh. Per the spec rule that state is a named
# widget, so this spec carries the structure and the when-conditions; the widgets carry the state.
# --------------------------------------------------------------------------------------------------

DISCOVER = {
    "version": VIEW_VERSION,
    "view": "discover",
    "urlParams": ["tab"],
    "blocks": [
        {"kind": "component", "name": "discoverTabs"},
        {
            "kind": "component",
            "name": "freshDiscoveries",
            "when": {"param": "tab", "equals": "fresh"},
        },
        {
            "kind": "component",
            "name": "recentAdded",
            "when": {"param": "tab", "equals": "latest"},
        },
        {
            "kind": "component",
            "name": "discoverBoard",
            "when": {"param": "tab", "in": ["", "discover"]},
        },
        {
            "kind": "component",
            "name": "discoverSongs",
            "when": {"param": "tab", "in": ["", "discover"]},
        },
    ],
}

VIEWS: dict[str, dict] = {
    "charts": CHARTS,
    "album": ALBUM,
    "artist": ARTIST,
    "discover-tag": DISCOVER_TAG,
    "discover": DISCOVER,
}



def view_spec(name: str):
    """The spec for `name`, or None (the route answers 404 and the client uses its legacy page)."""
    spec = VIEWS.get(name)
    return spec


def views_index() -> dict:
    """`GET /views` — the views this bridge serves, plus the vocabulary version the client needs."""
    return {
        "version": VIEW_VERSION,
        "vocabulary": {
            "blocks": list(BLOCK_KINDS),
            "endpoints": list(ENDPOINTS),
            "formatters": list(FORMATTERS),
            "rows": list(ROW_KINDS),
            "verbs": list(VERBS),
            "widgets": list(WIDGETS),
        },
        "views": sorted(VIEWS),
    }


# --------------------------------------------------------------------------------------------------
# Validation
# --------------------------------------------------------------------------------------------------


def _slot_problems(slot, at: str) -> list[str]:
    """A slot is a literal, a `from` reference, or `{fmt, of}` over one of those."""
    if slot is None or isinstance(slot, (bool, int, float, str)):
        return []
    if not isinstance(slot, dict):
        return [f"{at}: slot is not a literal/reference object"]
    if "from" in slot:
        ref = slot["from"]
        if not isinstance(ref, str) or ":" not in ref:
            return [f"{at}: bad reference {ref!r}"]
        scheme = ref.split(":", 1)[0]
        if scheme not in REF_SCHEMES:
            return [f"{at}: unknown reference scheme {scheme!r}"]
        return []
    if "fmt" in slot:
        out = [] if slot["fmt"] in FORMATTERS else [f"{at}: unknown formatter {slot['fmt']!r}"]
        if "of" not in slot:
            out.append(f"{at}: formatter without an operand")
        else:
            out.extend(_slot_problems(slot["of"], at))
        return out
    return [f"{at}: slot has neither from nor fmt"]


def _data_problems(data, at: str) -> list[str]:
    out: list[str] = []
    if not isinstance(data, dict):
        return [f"{at}: data is not an object"]
    endpoint = data.get("endpoint")
    if endpoint not in ENDPOINTS:
        out.append(f"{at}: unknown endpoint {endpoint!r}")
    params = data.get("params") or {}
    if not isinstance(params, dict):
        out.append(f"{at}: params is not an object")
    else:
        for key, slot in params.items():
            out.extend(_slot_problems(slot, f"{at}.params.{key}"))
    return out


def _when_problems(when, at: str) -> list[str]:
    if not isinstance(when, dict):
        return [f"{at}: when is not an object"]
    out = [f"{at}: unknown when key {k!r}" for k in when if k not in WHEN_KEYS]
    has_param = "param" in when
    has_from = "from" in when
    if has_param == has_from:
        out.append(f"{at}: when needs exactly one of param / from")
    if has_param and not isinstance(when.get("param"), str):
        out.append(f"{at}: when without a param")
    if has_from:
        out.extend(_slot_problems({"from": when["from"]}, f"{at}.when"))
    if "in" in when and not isinstance(when["in"], list):
        out.append(f"{at}: when.in is not a list")
    for key in ("equals", "notEquals"):
        if key in when and not isinstance(when[key], str):
            out.append(f"{at}: when.{key} is not a string")
    return out


def validate(spec: dict) -> list[str]:
    """Every reason this bridge would refuse to serve `spec`. Empty list = shippable."""
    problems: list[str] = []
    if not isinstance(spec, dict):
        return ["spec is not an object"]
    if spec.get("version") != VIEW_VERSION:
        problems.append(f"version {spec.get('version')!r} != {VIEW_VERSION}")
    if not isinstance(spec.get("view"), str) or not spec.get("view"):
        problems.append("missing view name")
    blocks = spec.get("blocks")
    if not isinstance(blocks, list) or not blocks:
        return problems + ["missing blocks"]
    if "read" in spec:
        # the page's own read: one endpoint + params, the source of `data:` conditions
        problems.extend(_data_problems(spec["read"], "read"))
    if "urlParams" in spec:
        # page params the client mirrors into the URL query (the Discover tabs' `tab`): names only,
        # the page state itself still lives in the client
        url_params = spec["urlParams"]
        if not isinstance(url_params, list) or not all(
                isinstance(name, str) and name for name in url_params):
            problems.append("urlParams must be a list of non-empty strings")

    def walk(items: list, path: str) -> None:
        for i, block in enumerate(items):
            at = f"{path}[{i}]"
            if not isinstance(block, dict):
                problems.append(f"{at}: block is not an object")
                continue
            kind = block.get("kind")
            if kind not in BLOCK_KINDS:
                problems.append(f"{at}: unknown block kind {kind!r}")
                continue
            at = f"{at}:{kind}"
            if "when" in block:
                problems.extend(_when_problems(block["when"], at))
            if kind in ("title", "note"):
                problems.extend(_slot_problems(block.get("text"), f"{at}.text"))
                if kind == "note":
                    if "variant" in block and block["variant"] not in NOTE_VARIANTS:
                        problems.append(f"{at}: unknown note variant {block['variant']!r}")
                    if "retryParam" in block and not isinstance(block["retryParam"], str):
                        problems.append(f"{at}: note.retryParam is not a string")
            elif kind == "group":
                if block.get("layout") not in GROUP_LAYOUTS:
                    problems.append(f"{at}: unknown group layout {block.get('layout')!r}")
                if not isinstance(block.get("blocks"), list) or not block["blocks"]:
                    problems.append(f"{at}: group without blocks")
                else:
                    walk(block["blocks"], f"{at}.blocks")
            elif kind == "chips":
                source = block.get("source")
                if source not in CHIPS_SOURCES:
                    problems.append(f"{at}: unknown chips source {source!r}")
                elif source == "read":
                    if "data" not in block:
                        problems.append(f"{at}: chips without data")
                    else:
                        problems.extend(_data_problems(block["data"], f"{at}.data"))
                elif not block.get("param"):
                    problems.append(f"{at}: chips without a param")
                for key in ("default", "defaultLabel", "labelParam"):
                    if key in block and not isinstance(block[key], str):
                        problems.append(f"{at}: chips.{key} is not a string")
            elif kind == "header":
                # a page heading with a sub-line: the title is the route's data, the sub-line is
                # usually a formatter over the page read (the tag page's lane)
                if "title" not in block:
                    problems.append(f"{at}: header without a title")
                else:
                    problems.extend(_slot_problems(block["title"], f"{at}.title"))
                if "sub" in block:
                    problems.extend(_slot_problems(block["sub"], f"{at}.sub"))
            elif kind == "component":
                if block.get("name") not in WIDGETS:
                    problems.append(f"{at}: unknown widget {block.get('name')!r}")
                for key, slot in (block.get("props") or {}).items():
                    problems.extend(_slot_problems(slot, f"{at}.props.{key}"))
            elif kind in ("detailHeader", "tracklist", "cardGrid"):
                # the data-shaped archetypes: one bridge read each, plus the header's widget slots
                if "data" not in block:
                    problems.append(f"{at}: {kind} without data")
                else:
                    problems.extend(_data_problems(block["data"], f"{at}.data"))
                for key in ("title", "action", "empty"):
                    if key in block:
                        problems.extend(_slot_problems(block[key], f"{at}.{key}"))
                if kind == "detailHeader":
                    for key in ("errorPrefix", "pending", "retryParam"):
                        if key in block and not isinstance(block[key], str):
                            problems.append(f"{at}: {key} is not a string")
                for key in ("nav", "actions", "extra"):
                    ref = block.get(key)
                    if ref is None:
                        continue
                    if not isinstance(ref, dict) or ref.get("name") not in WIDGETS:
                        problems.append(f"{at}: {key} is not a known widget")
                        continue
                    if not isinstance(ref.get("props") or {}, dict):
                        problems.append(f"{at}: {key}.props is not an object")
                        continue
                    for prop, slot in (ref.get("props") or {}).items():
                        problems.extend(_slot_problems(slot, f"{at}.{key}.props.{prop}"))
            elif kind == "section":
                if "data" in block:
                    problems.extend(_data_problems(block["data"], f"{at}.data"))
                if "row" in block and block["row"] not in ROW_KINDS:
                    problems.append(f"{at}: unknown row {block['row']!r}")
                for key in ("title", "action", "empty"):
                    if key in block:
                        problems.extend(_slot_problems(block[key], f"{at}.{key}"))
                if "fetchArtist" in block:
                    problems.extend(_slot_problems(block["fetchArtist"], f"{at}.fetchArtist"))
                notice = block.get("notice")
                if notice is not None:
                    if not isinstance(notice, dict) or notice.get("when") not in ("pending", "notEnough"):
                        problems.append(f"{at}: bad notice")
                    else:
                        problems.extend(_slot_problems(notice.get("text"), f"{at}.notice.text"))
                if "blocks" in block:
                    walk(block["blocks"], f"{at}.blocks")
                # a row needs data to render, and data without a row renders nothing useful
                # (a blocks-only section is legal: it is the page's own wrapper around child
                # blocks - the tag page's chip strips; v76 named this rule too strict)
                if "data" in block and "row" not in block:
                    problems.append(f"{at}: a section with data needs a row")
                if "row" in block and "data" not in block:
                    problems.append(f"{at}: a section row needs data")

    walk(blocks, "blocks")
    return problems


def action_problems(spec: dict) -> list[str]:
    """Every `action` verb a spec names must be in the closed verb vocabulary."""
    out: list[str] = []

    def walk(slot, at: str) -> None:
        if isinstance(slot, dict):
            if "verb" in slot and slot["verb"] not in VERBS:
                out.append(f"{at}: unknown verb {slot['verb']!r}")
            for key, value in slot.items():
                walk(value, f"{at}.{key}")
        elif isinstance(slot, list):
            for i, item in enumerate(slot):
                walk(item, f"{at}[{i}]")

    walk(spec, "spec")
    return out
