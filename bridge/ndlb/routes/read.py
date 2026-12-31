"""ndlb routes/read: ReadRoutes — do_GET dispatch (moved verbatim at S5) and its route methods."""

from __future__ import annotations

import os
import re
import time
import urllib.error
import urllib.parse
import urllib.request

from ndlb.config import ALLOWED_ORIGINS, BridgeError, FETCH_ERRORS, NAVIDROME_PUBLIC_URL, NAVIDROME_URL, PANEL_PATH, PUBLIC_SCRIPT_URL, log
from ndlb.domain.admin import admin_state
from ndlb.domain.artist import artist_by_library_id, artist_image_url, artist_info, artist_search, genre, release_group_info, top_songs
from ndlb.domain.charts import _chart_genre_for_tag, _history, _movers, chart_catalog, charts, resolve_tag_lane
from ndlb.domain.discover import _discover_from_musicdb, discover_for_artist, latest_discoveries, similar_songs
from ndlb.domain.missing import missing_albums
from ndlb.domain.mixes import adjacent_artists, all_dj_sets, library_mixes, mix_engines_payload, mix_feeds_payload, mixes, recent_additions, tracklist
from ndlb.domain.modules import ProxyError, modules_envelope, proxy as module_proxy
from ndlb.domain.preview import _PREVIEW_CALLS, _PREVIEW_LOCK, fresh_preview, library_preview_url
from ndlb.domain.remixes import remixes, track_search
from ndlb.domain.requests import STATE
from ndlb.domain.views import view_spec, views_index
from ndlb.domain.shows import hidden_show_labels, show_follow, user_shows_payload
from ndlb.parsers.misc import _is_mbid, norm_title
from ndlb.registry import row_for as registry_row_for
from ndlb.store import db_status
from ndlb.upstream.covers import cover_art
from ndlb.upstream.lanes import TRACK_JOB_FIELDS, mix_job, mix_meta, tracklane_call, userscript
from ndlb.upstream.lidarr import catalogue_album_or_none, lidarr_lookup
from ndlb.upstream.musicdb import _musicdb_discovery_get, _musicdb_similar_items
from ndlb.upstream.navidrome import _navidrome_owned_albums, _stamp_landed_song_id


class ReadRoutes:
    def _adjacent_artists(self, query: dict) -> None:
        """GET /adjacent-artists[?refresh=1] — artists next to the ones you own sets from."""
        refresh = (query.get("refresh") or [""])[0].lower() in ("1", "true", "yes")
        try:
            self._respond(adjacent_artists(force=refresh))
        except BridgeError as exc:
            self._bridge_error(exc, 502)
        except FETCH_ERRORS as exc:
            self._fail_upstream("upstream lookup failed", exc)
        except Exception as exc:  # noqa: BLE001
            log.exception("unexpected failure serving /adjacent-artists")
            self._fail_upstream("upstream lookup failed", exc)

    def _artist(self, query: dict) -> None:
        """GET /artist?mbid=<mbid> | /artist?id=<Navidrome artist id> [&refresh=1]."""
        mbid = (query.get("mbid") or [""])[0].strip()
        artist_id = (query.get("id") or [""])[0].strip()
        refresh = (query.get("refresh") or [""])[0].lower() in ("1", "true", "yes")
        if not mbid and artist_id:
            try:
                self._respond(artist_by_library_id(artist_id, refresh=refresh))
            except BridgeError as exc:
                # Same wording /missing uses for an unknown id; this route says 404.
                self._bridge_error(exc, 404 if "no Navidrome artist" in str(exc) else 502)
            except FETCH_ERRORS as exc:
                self._fail_upstream("upstream lookup failed", exc)
            except Exception as exc:  # noqa: BLE001 - answer instead of dropping the connection
                log.exception("unexpected failure serving /artist?id=")
                self._fail_upstream("upstream lookup failed", exc)
            return
        if not mbid:
            self._respond({"error": "missing 'mbid' (MusicBrainz id) or 'id' (Navidrome artist id)"},
                          400)
            return
        try:
            self._respond(artist_info(mbid, refresh=refresh))
        except FETCH_ERRORS as exc:
            self._fail_upstream("upstream lookup failed", exc)
        except Exception as exc:  # noqa: BLE001 - answer instead of dropping the connection
            log.exception("unexpected failure serving /artist")
            self._fail_upstream("upstream lookup failed", exc)

    def _artist_image(self, query: dict) -> None:
        """GET /artist-image?mbid=…[&name=…] — 302 to the cached artist picture, 404 when none."""
        mbid = (query.get("mbid") or [""])[0].strip()
        name = (query.get("name") or [""])[0].strip()
        url = None
        try:
            url = artist_image_url(mbid, name or None)
        except Exception as exc:  # noqa: BLE001
            log.warning("artist-image failed for %s: %s", mbid, exc)
        if not url:
            self._respond({"error": "no image"}, 404)
            return
        self.send_response(302)
        self.send_header("Location", url)
        origin = (self.headers.get("Origin") or "").strip().rstrip("/")
        if origin and origin in ALLOWED_ORIGINS:
            self.send_header("Access-Control-Allow-Origin", origin)
            self.send_header("Vary", "Origin")
        self.send_header("Content-Length", "0")
        self.end_headers()

    def _artists(self) -> None:
        with STATE.lock:
            synced, error, mbids = STATE.last_sync, STATE.last_error, list(STATE.mbids)
        if synced is None:
            # An empty 200 would tell Lidarr "nothing is starred" when the truth
            # is "Navidrome was never reached". Fail loudly instead.
            self._respond({"error": "no successful sync yet", "detail": error}, 503)
            return
        self._respond([{"MusicBrainzId": m} for m in mbids])

    def _charts(self, query: dict) -> None:
        """GET /charts?genre=<key>[&limit=50][&refresh=1] — genre chart / Top-100 playlist."""
        genre = (query.get("genre") or ["all"])[0].strip()
        refresh = (query.get("refresh") or [""])[0].lower() in ("1", "true", "yes")
        try:
            limit = int((query.get("limit") or ["50"])[0])
        except ValueError:
            limit = 50
        try:
            self._respond(charts(genre, limit=limit, refresh=refresh))
        except BridgeError as exc:
            self._bridge_error(exc, 400 if "unknown genre" in str(exc) else 502)
        except FETCH_ERRORS as exc:
            self._fail_upstream("upstream lookup failed", exc)
        except Exception as exc:  # noqa: BLE001
            log.exception("unexpected failure serving /charts")
            self._fail_upstream("upstream lookup failed", exc)

    def _chart_catalog(self, query: dict) -> None:
        """GET /chart-catalog — every chart the bridge serves (key, label, kind) + tag aliases."""
        try:
            self._respond(chart_catalog())
        except Exception as exc:  # noqa: BLE001 - answer instead of dropping the connection
            log.exception("unexpected failure serving /chart-catalog")
            self._fail_upstream("chart catalog failed", exc)

    def _cover(self, query: dict) -> None:
        """GET /cover?rg=<release-group mbid>&size=250&artist=&title=[&refresh=1] — cached image."""
        rg_mbid = (query.get("rg") or query.get("mbid") or [""])[0].strip().lower()
        try:
            size = int((query.get("size") or ["250"])[0])
        except ValueError:
            size = 250
        artist = (query.get("artist") or [""])[0].strip()
        title = (query.get("title") or [""])[0].strip()
        refresh = (query.get("refresh") or [""])[0].lower() in ("1", "true", "yes")
        try:
            body, ctype = cover_art(rg_mbid, size, artist, title, refresh)
        except Exception as exc:  # noqa: BLE001 - a missing cover is a plain 404
            log.info("cover not available for %s / %s: %s", rg_mbid, title, exc)
            self._send(b"", "image/jpeg", 404)
            return
        self._send(body, ctype, 200, cache_control="public, max-age=2592000")

    def _db_status(self) -> None:
        """GET /db-status - open, read-only view of the persistent Discover store."""
        self._respond(db_status())

    def _discover(self, query: dict) -> None:
        """GET /discover?artist=<nd id>[&mode=][&nonce=][&refresh=1] — musicdb-first, LB fallback."""
        artist_id = (query.get("artist") or [""])[0].strip()
        refresh = (query.get("refresh") or [""])[0].lower() in ("1", "true", "yes")
        mode = (query.get("mode") or ["balanced"])[0]
        try:
            nonce = int((query.get("nonce") or ["0"])[0])
        except ValueError:
            nonce = 0
        try:
            md = _discover_from_musicdb(artist_id or None, refresh, mode, nonce)
            if md is not None:
                self._respond(md)
                return
            out = discover_for_artist(artist_id or None, refresh=refresh)
            if not (out.get("similar") or []) and out.get("error"):
                # the store knows this artist (resolved mbid) but the graph is still being
                # fetched: say so instead of "no MusicBrainz id in Navidrome"
                pend = _discover_from_musicdb(artist_id or None, refresh, mode, nonce,
                                              allow_pending=True)
                if pend is not None:
                    self._respond(pend)
                    return
            self._respond(out)
        except FETCH_ERRORS as exc:
            self._fail_upstream("upstream lookup failed", exc)
        except Exception as exc:  # noqa: BLE001 - answer instead of dropping the connection
            log.exception("unexpected failure serving /discover")
            self._fail_upstream("upstream lookup failed", exc)

    def _dj_sets(self, query: dict) -> None:
        """GET /dj-sets[?limit=200][&refresh=1] — every DJ set the library holds."""
        refresh = (query.get("refresh") or [""])[0].lower() in ("1", "true", "yes")
        try:
            limit = int((query.get("limit") or ["200"])[0])
        except ValueError:
            limit = 200
        try:
            self._respond(all_dj_sets(limit=limit, force=refresh))
        except BridgeError as exc:
            self._bridge_error(exc, 502)
        except FETCH_ERRORS as exc:
            self._fail_upstream("upstream lookup failed", exc)
        except Exception as exc:  # noqa: BLE001
            log.exception("unexpected failure serving /dj-sets")
            self._fail_upstream("upstream lookup failed", exc)

    def _genre(self, query: dict) -> None:
        """GET /genre?tag=<tag>[&limit=30][&refresh=1] (also /tag) — MB artist tag dive."""
        tag = (query.get("tag") or [""])[0].strip()
        if not tag:
            self._respond({"error": "missing 'tag'"}, 400)
            return
        try:
            limit = int((query.get("limit") or ["30"])[0])
        except ValueError:
            limit = 30
        refresh = (query.get("refresh") or [""])[0].lower() in ("1", "true", "yes")
        try:
            self._respond(genre(tag, limit=limit, refresh=refresh))
        except FETCH_ERRORS as exc:
            self._fail_upstream("upstream lookup failed", exc)
        except Exception as exc:  # noqa: BLE001
            log.exception("unexpected failure serving /genre")
            self._fail_upstream("upstream lookup failed", exc)

    def _genre_hub(self, query: dict) -> None:
        """GET /genre-hub?tag=&limit= — proxy musicdb + fill hot.movers from /movers buckets.

        The answer also carries the tag's chart *lane* (`lane`: the genre, its curated label and
        the similar genre it was borrowed from, if any) and `empty` ("no lane and nothing tagged
        with it is known"). Both used to be computed by the tag page; the page is a spec now
        (v80), and a spec substitutes - it cannot resolve a lane - so the resolution sits next
        to TAG_LANES. The two fields are additive: every other consumer ignores them.
        """
        tag = (query.get("tag") or [""])[0].strip()
        if not tag:
            self._respond({"error": "missing 'tag'"}, 400)
            return
        q = urllib.parse.urlencode({"tag": tag, "limit": (query.get("limit") or ["12"])[0]})
        try:
            md = _musicdb_discovery_get("/genre-hub?" + q)
            if md is None:
                self._respond({"error": "musicdb /genre-hub unavailable"}, 502)
                return
            g = _chart_genre_for_tag(tag)
            if g:
                try:
                    mv = _movers(g)
                    if mv.get("enough") and mv.get("items"):
                        md.setdefault("hot", {})["movers"] = mv["items"][:12]
                        md["hot"]["note"] = f"chart movers for {mv.get('label') or g} on {mv.get('date')}"
                    elif mv.get("message"):
                        md.setdefault("hot", {})["note"] = mv["message"]
                except FETCH_ERRORS as exc:
                    log.debug("genre-hub movers for %s: %s", g, exc)
            # the artists strip's fallback: musicdb's graph may know the tag and no artists yet,
            # in which case the MusicBrainz tag probe is the answer (the page asked both itself
            # before v80; the same read, one hop closer to the data)
            if not md.get("artists"):
                try:
                    md["artists"] = genre(tag, limit=5).get("artists") or []
                except FETCH_ERRORS as exc:
                    log.debug("genre-hub tag probe for %s: %s", tag, exc)
            # Every strip is answered, present or empty, so a spec's show/hide can name one value:
            # `has` says which strips have rows, `empty` says "no lane and nothing at all".
            # (A spec's `when` compares one resolved value to a literal; `artists.length` would be
            # undefined before the answer lands, and "undefined != 0" would draw empty strips.)
            md["artists"] = md.get("artists") or []
            md["similar_genres"] = md.get("similar_genres") or []
            md["new"] = md.get("new") or []
            hot = md.setdefault("hot", {})
            hot["movers"] = hot.get("movers") or []
            lane = resolve_tag_lane(tag, md.get("similar_genres"))
            if lane:
                md["lane"] = lane
            md["has"] = {
                "artists": bool(md["artists"]),
                "similar": bool(md["similar_genres"]),
                "new": bool(md["new"]),
                "movers": bool(hot["movers"]),
            }
            md["empty"] = not (lane or any(md["has"].values()))
            md["cached"] = True
            self._respond(md)
        except FETCH_ERRORS as exc:
            self._fail_upstream("upstream lookup failed", exc)
        except Exception as exc:  # noqa: BLE001
            log.exception("unexpected failure serving /genre-hub")
            self._fail_upstream("upstream lookup failed", exc)

    def _history(self, query: dict) -> None:
        """GET /history?genre=<key>&limit=14 — daily rank snapshots."""
        genre = (query.get("genre") or ["beatport-top"])[0].strip()
        try:
            limit = max(1, min(int((query.get("limit") or ["14"])[0]), 60))
        except ValueError:
            limit = 14
        try:
            self._respond(_history(genre, limit))
        except BridgeError as exc:
            self._bridge_error(exc, 400)
        except Exception as exc:  # noqa: BLE001
            log.exception("unexpected failure serving /history")
            self._fail_upstream("upstream lookup failed", exc)

    def _importable(self, query: dict) -> None:
        """Whether Lidarr's metadata server carries this artist, or this album.

        Asked by the panel's search before it lights up a Request button. Every
        artist that search reaches is one Lidarr has never imported, and
        MusicBrainz's catalogue is the wider of the two — so without this the
        only way to learn the answer is to click and wait out the whole import
        before being told no.

        ?artist=<artist mbid> is the cheap question and the one the panel asks:
        one lookup answers for a whole discography. ?mbid=<release-group id>
        asks about a single record, which is what a request actually needs.
        """
        artist_mbid = (query.get("artist") or [""])[0]
        album_mbid = (query.get("mbid") or [""])[0]
        if not _is_mbid(artist_mbid or album_mbid):
            self._respond(
                {"error": "expected ?artist=<artist id> or ?mbid=<release-group id>"}, 400)
            return
        try:
            if artist_mbid:
                found = lidarr_lookup(f"lidarr:{artist_mbid}")
                match = next((a for a in found if isinstance(a, dict)
                              and a.get("foreignArtistId") == artist_mbid), None)
            else:
                # The non-raising form on purpose: an empty lookup is this
                # branch's whole reason for existing and has to reach the
                # answer below as a plain no, not be caught underneath as a
                # failure to ask.
                match = (catalogue_album_or_none(album_mbid) or {}).get("artist") or None
                if match and not match.get("foreignArtistId"):
                    match = None
        except FETCH_ERRORS as exc:
            # Not knowing is not the same as "no". This answer greys a row out,
            # and a lookup that could not run must never grey out a record the
            # user could in fact have asked for — so it says yes, and says why.
            log.warning("importable lookup failed: %s: %s", type(exc).__name__, exc)
            self._respond({"importable": True, "unknown": True,
                           "error": "lookup failed"})
            return
        self._respond({"importable": match is not None,
                       "artist": (match or {}).get("artistName")})

    def _latest(self, query: dict) -> None:
        """GET /latest[?limit=12] — new artists, new albums and feed tracks (Discover bottom strip)."""
        try:
            limit = int((query.get("limit") or ["12"])[0])
        except ValueError:
            limit = 12
        try:
            self._respond(latest_discoveries(limit=limit))
        except BridgeError as exc:
            self._bridge_error(exc, 502)
        except FETCH_ERRORS as exc:
            self._fail_upstream("upstream lookup failed", exc)
        except Exception as exc:  # noqa: BLE001
            log.exception("unexpected failure serving /latest")
            self._fail_upstream("upstream lookup failed", exc)

    def _lib_mixes(self, query: dict) -> None:
        """GET /lib-mixes?artist=&limit=10 - DJ sets already in the library for this artist."""
        artist = (query.get("artist") or [""])[0].strip()
        if not artist:
            self._respond({"error": "missing 'artist'"}, 400)
            return
        try:
            limit = int((query.get("limit") or ["10"])[0])
        except ValueError:
            limit = 10
        try:
            self._respond(library_mixes(artist, limit=limit))
        except BridgeError as exc:
            self._bridge_error(exc, 502)
        except Exception as exc:  # noqa: BLE001
            log.exception("unexpected failure serving /lib-mixes")
            self._fail_upstream("upstream lookup failed", exc)

    def _libpreview(self, query: dict) -> None:
        """GET /libpreview?id=<songId> — Navidrome mp3 64 kbps stream URL for a 30 s preview."""
        if not self._preview_auth_ok():
            self._respond({"error": "origin not allowed"}, 403)
            return
        with _PREVIEW_LOCK:
            now = time.time()
            recent = [x for x in _PREVIEW_CALLS if now - x < 60.0]
            if len(recent) >= 120:
                _PREVIEW_CALLS[:] = recent
                self._respond({"error": "rate limited (120/min)"}, 429)
                return
            recent.append(now)
            _PREVIEW_CALLS[:] = recent
        song_id = (query.get("id") or [""])[0].strip()
        if not song_id:
            self._respond({"error": "missing 'id'"}, 400)
            return
        try:
            self._respond(library_preview_url(song_id, base_url=NAVIDROME_PUBLIC_URL or NAVIDROME_URL))
        except BridgeError as exc:
            self._bridge_error(exc, 400 if "not a song id" in str(exc) else 502)
        except Exception as exc:  # noqa: BLE001
            log.exception("unexpected failure serving /libpreview")
            self._fail_upstream("upstream lookup failed", exc)

    def _missing(self, query: dict) -> None:
        artist_id = (query.get("id") or [""])[0]
        if not artist_id:
            self._respond({"error": "missing 'id' (Navidrome artist id)"}, 400)
            return
        refresh = (query.get("refresh") or [""])[0].lower() in ("1", "true", "yes")
        try:
            self._respond(missing_albums(artist_id, refresh=refresh))
        except FETCH_ERRORS as exc:
            self._fail_upstream("upstream lookup failed", exc)

    def _mix_job(self, query: dict) -> None:
        """GET /mix-job?id=&lt;vid&gt; — download state."""
        self._mix_serve(lambda: mix_job((query.get("id") or [""])[0]), "/mix-job")

    def _mix_meta(self, query: dict) -> None:
        """GET /mix-meta?id=&lt;vid&gt; — a mix's real date/views/channel/description."""
        self._mix_serve(lambda: mix_meta((query.get("id") or [""])[0]), "/mix-meta")

    def _mixes(self, query: dict) -> None:
        """GET /mixes?q=&limit=12 — full mixes from the host mixlane (yt-dlp search)."""
        q = (query.get("q") or [""])[0].strip()
        source = (query.get("source") or ["youtube"])[0]
        if not q:
            self._respond({"error": "missing 'q'"}, 400)
            return
        try:
            limit = int((query.get("limit") or ["12"])[0])
        except ValueError:
            limit = 12
        sources_param = (query.get("sources") or [""])[0]
        try:
            per_source = int((query.get("perSource") or ["0"])[0])
        except ValueError:
            per_source = 0
        try:
            self._respond(mixes(q, limit=limit, source=source,
                                sources=sources_param, per_source=per_source))
        except BridgeError as exc:
            self._bridge_error(exc, 502)
        except Exception as exc:  # noqa: BLE001
            log.exception("unexpected failure serving /mixes")
            self._fail_upstream("upstream lookup failed", exc)

    def _movers(self, query: dict) -> None:
        """GET /movers?genre=<key>&against=<YYYY-MM-DD> — rank changes between the last snapshots."""
        genre = (query.get("genre") or ["beatport-top"])[0].strip()
        against = (query.get("against") or [""])[0].strip() or None
        try:
            self._respond(_movers(genre, against))
        except BridgeError as exc:
            self._bridge_error(exc, 400)
        except Exception as exc:  # noqa: BLE001
            log.exception("unexpected failure serving /movers")
            self._fail_upstream("upstream lookup failed", exc)

    def _admin_page(self) -> None:
        """GET /admin — the module manager page (one self-contained HTML file, no build step)."""
        path = os.path.join(os.path.dirname(os.path.dirname(os.path.abspath(__file__))), "ui", "admin.html")
        try:
            with open(path, "rb") as fh:
                body = fh.read()
        except OSError as exc:
            self._respond({"error": f"admin page unavailable: {exc}"}, 404)
            return
        self._send(body, "text/html; charset=utf-8")

    def _admin_state(self) -> None:
        """GET /admin/state — every module with its live status and its settings (secrets masked)."""
        try:
            self._respond(admin_state())
        except Exception:  # noqa: BLE001
            log.exception("unexpected failure serving /admin/state")
            self._respond({"error": "admin state failed"}, 500)

    def _panel(self) -> None:
        try:
            with open(PANEL_PATH, "rb") as fh:
                body = fh.read()
        except OSError as exc:
            self._respond({"error": f"panel unavailable: {exc}"}, 404)
            return
        self._send(body, "application/javascript; charset=utf-8")

    def _preview(self, query: dict) -> None:
        """GET /preview?deezerId=<id> — fresh 30 s preview URL (signed URLs expire in ~15 min)."""
        deezer_id = (query.get("deezerId") or [""])[0].strip()
        if not deezer_id:
            self._respond({"error": "missing 'deezerId'"}, 400)
            return
        try:
            self._respond(fresh_preview(deezer_id))
        except BridgeError as exc:
            self._bridge_error(exc, 400 if "not a Deezer track id" in str(exc) else 502)
        except FETCH_ERRORS as exc:
            self._fail_upstream("upstream lookup failed", exc)
        except Exception as exc:  # noqa: BLE001
            log.exception("unexpected failure serving /preview")
            self._fail_upstream("upstream lookup failed", exc)

    def _recent(self, query: dict) -> None:
        """GET /recent[?limit=12][&refresh=1] — newest library albums and their tracks."""
        refresh = (query.get("refresh") or [""])[0].lower() in ("1", "true", "yes")
        try:
            limit = int((query.get("limit") or ["12"])[0])
        except ValueError:
            limit = 12
        try:
            self._respond(recent_additions(limit=limit, refresh=refresh))
        except BridgeError as exc:
            self._bridge_error(exc, 502)
        except FETCH_ERRORS as exc:
            self._fail_upstream("upstream lookup failed", exc)
        except Exception as exc:  # noqa: BLE001
            log.exception("unexpected failure serving /recent")
            self._fail_upstream("upstream lookup failed", exc)

    def _release_group(self, query: dict) -> None:
        """GET /release-group?mbid=<release-group mbid>[&refresh=1] — album detail + tracklist."""
        rg_mbid = (query.get("mbid") or [""])[0].strip()
        if not rg_mbid:
            self._respond({"error": "missing 'mbid' (release-group MusicBrainz id)"}, 400)
            return
        refresh = (query.get("refresh") or [""])[0].lower() in ("1", "true", "yes")
        try:
            self._respond(release_group_info(rg_mbid, refresh=refresh))
        except FETCH_ERRORS as exc:
            self._fail_upstream("upstream lookup failed", exc)
        except Exception as exc:  # noqa: BLE001 - answer instead of dropping the connection
            log.exception("unexpected failure serving /release-group")
            self._fail_upstream("upstream lookup failed", exc)

    def _remixes(self, query: dict) -> None:
        """GET /remixes?title=&artist=&limit=25 — iTunes/Deezer/SoundCloud/MB/mixlane/Beatport/Discogs."""
        title = (query.get("title") or [""])[0].strip()
        artist = (query.get("artist") or [""])[0].strip()
        if not title:
            self._respond({"error": "missing 'title'"}, 400)
            return
        try:
            limit = int((query.get("limit") or ["25"])[0])
        except ValueError:
            limit = 25
        # refresh=1: the app's reload button asks for a fresh fan-out instead of the stored answer
        refresh = (query.get("refresh") or ["0"])[0].strip().lower() in ("1", "true", "yes")
        try:
            self._respond(remixes(title, artist, limit=limit, force=refresh))
        except FETCH_ERRORS as exc:
            self._fail_upstream("upstream lookup failed", exc)
        except Exception as exc:  # noqa: BLE001
            log.exception("unexpected failure serving /remixes")
            self._fail_upstream("upstream lookup failed", exc)

    def _search(self, query: dict) -> None:
        """GET /search?q=<artist name>[&limit=5] — MusicBrainz artist search (name -> mbid)."""
        q = (query.get("q") or [""])[0].strip()
        if not q:
            self._respond({"error": "missing 'q' (artist name)"}, 400)
            return
        try:
            limit = int((query.get("limit") or ["5"])[0])
        except ValueError:
            limit = 5
        try:
            refresh = (query.get("refresh") or [""])[0].lower() in ("1", "true", "yes")
            self._respond(artist_search(q, limit=limit, refresh=refresh))
        except FETCH_ERRORS as exc:
            self._fail_upstream("upstream lookup failed", exc)
        except Exception as exc:  # noqa: BLE001
            log.exception("unexpected failure serving /search")
            self._fail_upstream("upstream lookup failed", exc)

    def _search_tracks(self, query: dict) -> None:
        """GET /search-tracks?q=&limit=20 — Deezer track search (title search on the phone)."""
        q = (query.get("q") or [""])[0].strip()
        if not q:
            self._respond({"error": "missing 'q'"}, 400)
            return
        try:
            limit = int((query.get("limit") or ["20"])[0])
        except ValueError:
            limit = 20
        try:
            self._respond(track_search(q, limit=limit))
        except BridgeError as exc:
            self._bridge_error(exc, 400 if "missing 'q'" in str(exc) else 502)
        except FETCH_ERRORS as exc:
            self._fail_upstream("upstream lookup failed", exc)
        except Exception as exc:  # noqa: BLE001
            log.exception("unexpected failure serving /search-tracks")
            self._fail_upstream("upstream lookup failed", exc)

    def _shows(self, query: dict) -> None:
        """GET /shows[?refresh=1] — weekly shows: latest episode online vs the newest you own.

        Also carries `hidden`: the labels of built-in shows the owner dropped (POST /follow
        {"remove": ...}), so the client can offer them back.
        """
        refresh = (query.get("refresh") or [""])[0].lower() in ("1", "true", "yes")
        try:
            out = show_follow(force=refresh)
            if isinstance(out, dict):
                out["hidden"] = hidden_show_labels()
            self._respond(out)
        except BridgeError as exc:
            self._bridge_error(exc, 502)
        except FETCH_ERRORS as exc:
            self._fail_upstream("upstream lookup failed", exc)
        except Exception as exc:  # noqa: BLE001
            log.exception("unexpected failure serving /shows")
            self._fail_upstream("upstream lookup failed", exc)

    def _similar(self, query: dict) -> None:
        """GET /similar?mbid=&limit=&mode=&nonce= — musicdb discovery + live ownership."""
        mbid = (query.get("mbid") or [""])[0].strip().lower()
        if not mbid:
            self._respond({"error": "missing 'mbid' (MusicBrainz id)"}, 400)
            return
        q = urllib.parse.urlencode({
            "mbid": mbid, "limit": (query.get("limit") or ["12"])[0],
            "mode": (query.get("mode") or ["balanced"])[0],
            "nonce": (query.get("nonce") or ["0"])[0],
            "exclude_owned": (query.get("exclude_owned") or ["0"])[0]})
        try:
            md = _musicdb_discovery_get("/similar?" + q)
            if md is None:
                self._respond({"error": "musicdb /similar unavailable"}, 502)
                return
            md["items"] = _musicdb_similar_items(md)
            md["cached"] = True
            self._respond(md)
        except FETCH_ERRORS as exc:
            self._fail_upstream("upstream lookup failed", exc)
        except Exception as exc:  # noqa: BLE001
            log.exception("unexpected failure serving /similar")
            self._fail_upstream("upstream lookup failed", exc)

    def _similar_albums(self, query: dict) -> None:
        """GET /similar-albums?rg=&limit=&mode=&nonce= — pending answers 200, never a live MB scan."""
        rg = (query.get("rg") or [""])[0].strip().lower()
        if not rg:
            self._respond({"error": "missing 'rg' (release-group MusicBrainz id)"}, 400)
            return
        q = urllib.parse.urlencode({
            "rg": rg, "limit": (query.get("limit") or ["10"])[0],
            "mode": (query.get("mode") or ["balanced"])[0],
            "nonce": (query.get("nonce") or ["0"])[0]})
        try:
            md = _musicdb_discovery_get("/similar-albums?" + q)
            if md is None:
                self._respond({"error": "musicdb /similar-albums unavailable"}, 502)
                return
            seed = md.get("seed") or {}
            out = {"seed": seed, "items": [], "pending": bool(md.get("pending")), "cached": True}
            if not out["pending"]:
                cache = {}
                for it in md.get("items") or []:
                    if not isinstance(it, dict):
                        continue
                    row = dict(it)
                    aname, ambid = str(row.get("artist") or ""), str(row.get("artistMbid") or "")
                    key = (aname.lower(), ambid)
                    if key not in cache:
                        try:
                            cache[key] = _navidrome_owned_albums(aname, ambid)
                        except FETCH_ERRORS:
                            cache[key] = ({}, {})
                    titles, mbids = cache[key]
                    aid = mbids.get(str(row.get("rgMbid") or "").lower()) or titles.get(
                        norm_title(str(row.get("title") or "")))
                    row["owned"] = bool(aid)
                    row["albumId"] = aid
                    out["items"].append(row)
            self._respond(out)
        except FETCH_ERRORS as exc:
            self._fail_upstream("upstream lookup failed", exc)
        except Exception as exc:  # noqa: BLE001
            log.exception("unexpected failure serving /similar-albums")
            self._fail_upstream("upstream lookup failed", exc)

    def _similar_songs(self, query: dict) -> None:
        """GET /similar-songs?artist=<nd id>[&limit=20][&refresh=1] — fresh neighbour tracks."""
        artist = (query.get("artist") or [""])[0].strip()
        if not artist:
            self._respond({"error": "missing 'artist' (Navidrome artist id)"}, 400)
            return
        refresh = (query.get("refresh") or [""])[0].lower() in ("1", "true", "yes")
        try:
            limit = int((query.get("limit") or ["20"])[0])
        except ValueError:
            limit = 20
        try:
            self._respond(similar_songs(artist, limit=limit, refresh=refresh))
        except BridgeError as exc:
            self._bridge_error(exc, 400)
        except FETCH_ERRORS as exc:
            self._fail_upstream("upstream lookup failed", exc)
        except Exception as exc:  # noqa: BLE001
            log.exception("unexpected failure serving /similar-songs")
            self._fail_upstream("upstream lookup failed", exc)

    def _status(self) -> None:
        snapshot = STATE.snapshot()
        # Drives the container HEALTHCHECK: a service whose syncs all fail is
        # not healthy, however long it has been answering requests.
        self._respond(snapshot, 200 if snapshot["healthy"] else 503)

    def _top_songs(self, query: dict) -> None:
        """GET /top-songs?mbid=&name=[&limit=20][&refresh=1] — Deezer top tracks + owned flags."""
        name = (query.get("name") or [""])[0].strip()
        mbid = (query.get("mbid") or [""])[0].strip()
        if not name:
            self._respond({"error": "missing 'name' (artist name)"}, 400)
            return
        refresh = (query.get("refresh") or [""])[0].lower() in ("1", "true", "yes")
        try:
            limit = int((query.get("limit") or ["20"])[0])
        except ValueError:
            limit = 20
        try:
            self._respond(top_songs(mbid, name, limit=limit, refresh=refresh))
        except FETCH_ERRORS as exc:
            self._fail_upstream("upstream lookup failed", exc)
        except Exception as exc:  # noqa: BLE001
            log.exception("unexpected failure serving /top-songs")
            self._fail_upstream("upstream lookup failed", exc)

    def _track_get(self, path: str) -> None:
        """GET /track/<job id> -> tracklane job state."""
        job_id = path[len("/track/"):]
        if not re.fullmatch(r"[A-Za-z0-9_-]{1,64}", job_id):
            self._respond({"error": "bad job id"}, 400)
            return
        status, payload = tracklane_call("GET", f"/track/{job_id}")
        if isinstance(payload, dict):
            # GET routes are not behind the POST origin/token guard: forward only the job
            # fields on the ALLOWLIST (a denylist would leak any field tracklane renames or
            # adds later, e.g. the peer username under another key).
            payload = {k: v for k, v in payload.items() if k in TRACK_JOB_FIELDS}
            payload = _stamp_landed_song_id(payload)
        self._respond(payload, status)

    def _tracklist(self, query: dict) -> None:
        """GET /tracklist?albumId=<id> | ?videoId=<yt id> — the tracklist of a set."""
        refresh = (query.get("refresh") or [""])[0].lower() in ("1", "true", "yes")
        album_id = (query.get("albumId") or [""])[0]
        video_id = (query.get("videoId") or [""])[0]
        title = (query.get("title") or [""])[0]
        artist = (query.get("artist") or [""])[0]
        try:
            duration_sec = int((query.get("durationSec") or ["0"])[0])
        except ValueError:
            duration_sec = 0
        try:
            self._respond(tracklist(album_id=album_id, video_id=video_id, title=title, artist=artist,
                                     duration_sec=duration_sec, refresh=refresh))
        except BridgeError as exc:
            self._bridge_error(exc, 400)
        except FETCH_ERRORS as exc:
            self._fail_upstream("upstream lookup failed", exc)
        except Exception as exc:  # noqa: BLE001
            log.exception("unexpected failure serving /tracklist")
            self._fail_upstream("upstream lookup failed", exc)

    def _userscript(self) -> None:
        # Tampermonkey follows @updateURL exactly, so it must be the address the
        # browser used to get here, not the one the container knows itself by.
        if PUBLIC_SCRIPT_URL:
            public = PUBLIC_SCRIPT_URL
        else:
            scheme = self.headers.get("X-Forwarded-Proto") or "http"
            host = self.headers.get("X-Forwarded-Host") or self.headers.get("Host") or "localhost"
            public = f"{scheme}://{host}{self.path}"
        try:
            body = userscript(public).encode()
        except FETCH_ERRORS as exc:
            self._respond({"error": f"could not mirror the userscript: {exc}"}, 502)
            return
        self._send(body, "application/javascript; charset=utf-8")

    def _modules(self) -> None:
        """GET /modules (plan 1A M1, contract section 5): the registry + cached liveness."""
        self._respond(modules_envelope())

    def _view(self, path: str) -> None:
        """GET /views/<name> (v69): the per-view JSON spec the client renders, or 404.

        A 404 is a real answer here, not a failure: the client treats an unknown/absent view as
        "render my hand-written page", which is also how a view is rolled back (delete the entry).
        Pure data, so it is stable and needs no cache header.
        """
        name = path[len("/views/"):].strip("/")
        if not name or "/" in name:
            self._respond({"error": "unknown_view", "view": name}, 404)
            return
        spec = view_spec(name)
        if spec is None:
            self._respond({"error": "unknown_view", "view": name}, 404)
            return
        self._respond(spec)

    def _module_proxy(self, method: str, path: str) -> None:
        """Forward a registered prefix to its upstream verbatim (plan 1A M1; row-driven).

        No path rewrite, no cache: the query string goes over as-is, the request body only for
        POST/PUT/PATCH (bounded by MAX_BODY_BYTES), and the response is copied with its own
        status, Content-Type and raw bytes (the ICS feed is text/calendar).

        Every caller checks `registry_row_for(path)` first (do_GET / do_POST / do_DELETE), so an
        unregistered path never arrives here; the old `unknown_module` 404 branch was unreachable
        and is gone (cassandra L1, 2026-12-28). A None row would now fail on the first attribute
        access (a raw TypeError, not a BridgeError) instead of pretending to be a module error.
        """
        row = registry_row_for(path)
        parsed = urllib.parse.urlparse(self.path)
        body = None
        ctype = self.headers.get("Content-Type")
        if method in ("POST", "PUT", "PATCH"):
            try:
                length = int(self.headers.get("Content-Length") or 0)
            except (TypeError, ValueError):
                length = 0
            if length > self.MAX_BODY_BYTES:
                self.close_connection = True
                self._respond({"error": "body too large", "module": row["id"]}, 413)
                return
            if length > 0:
                body = self.rfile.read(length)
        try:
            status, rctype, raw = module_proxy(row, method, path, parsed.query, body, ctype)
        except ProxyError as exc:
            log.warning("%s %s -> %s %s", method, path, exc.status, exc.code)
            self._respond({"error": exc.code, "module": row["id"], "detail": exc.detail}, exc.status)
            return
        self._send(raw, rctype or "application/json", status)

    def do_GET(self):  # noqa: N802 - required by BaseHTTPRequestHandler
        parsed = urllib.parse.urlparse(self.path)
        path = parsed.path
        if path in ("/", "/artists.json"):
            self._artists()
        elif path == "/status":
            self._status()
        elif path == "/db-status":
            self._db_status()
        elif path in ("/sync", "/reap", "/request", "/request-discography", "/request-artist",
                      "/escalate", "/mix-fetch", "/track"):
            # side effects are POST-only and token guarded there; a GET (image tag, no-cors
            # fetch from any LAN page) must not be able to trigger one
            self._respond({"error": "use POST"}, 405)
        elif path == "/missing":
            self._missing(urllib.parse.parse_qs(parsed.query))
        elif path == "/importable":
            self._importable(urllib.parse.parse_qs(parsed.query))
        elif path == "/discover":
            self._discover(urllib.parse.parse_qs(parsed.query))
        elif path == "/similar":
            self._similar(urllib.parse.parse_qs(parsed.query))
        elif path == "/similar-albums":
            self._similar_albums(urllib.parse.parse_qs(parsed.query))
        elif path == "/genre-hub":
            self._genre_hub(urllib.parse.parse_qs(parsed.query))
        elif path == "/artist":
            self._artist(urllib.parse.parse_qs(parsed.query))
        elif path == "/release-group":
            self._release_group(urllib.parse.parse_qs(parsed.query))
        elif path == "/cover":
            self._cover(urllib.parse.parse_qs(parsed.query))
        elif path == "/top-songs":
            self._top_songs(urllib.parse.parse_qs(parsed.query))
        elif path == "/similar-songs":
            self._similar_songs(urllib.parse.parse_qs(parsed.query))
        elif path == "/latest":
            self._latest(urllib.parse.parse_qs(parsed.query))
        elif path == "/dj-sets":
            self._dj_sets(urllib.parse.parse_qs(parsed.query))
        elif path == "/recent":
            self._recent(urllib.parse.parse_qs(parsed.query))
        elif path == "/shows":
            self._shows(urllib.parse.parse_qs(parsed.query))
        elif path == "/follow":
            self._respond(user_shows_payload())
        elif path == "/adjacent-artists":
            self._adjacent_artists(urllib.parse.parse_qs(parsed.query))
        elif path == "/tracklist":
            self._tracklist(urllib.parse.parse_qs(parsed.query))
        elif path == "/search":
            self._search(urllib.parse.parse_qs(parsed.query))
        elif path in ("/genre", "/tag"):
            self._genre(urllib.parse.parse_qs(parsed.query))
        elif path == "/search-tracks":
            self._search_tracks(urllib.parse.parse_qs(parsed.query))
        elif path == "/charts":
            self._charts(urllib.parse.parse_qs(parsed.query))
        elif path == "/chart-catalog":
            self._chart_catalog(urllib.parse.parse_qs(parsed.query))
        elif path == "/remixes":
            self._remixes(urllib.parse.parse_qs(parsed.query))
        elif path == "/mixes":
            self._mixes(urllib.parse.parse_qs(parsed.query))
        elif path == "/mix-engines":
            self._respond(mix_engines_payload())
        elif path == "/mix-feeds":
            self._respond(mix_feeds_payload())
        elif path == "/lib-mixes":
            self._lib_mixes(urllib.parse.parse_qs(parsed.query))
        elif path == "/mix-meta":
            self._mix_meta(urllib.parse.parse_qs(parsed.query))
        elif path == "/mix-job":
            self._mix_job(urllib.parse.parse_qs(parsed.query))
        elif path == "/preview":
            self._preview(urllib.parse.parse_qs(parsed.query))
        elif path == "/movers":
            self._movers(urllib.parse.parse_qs(parsed.query))
        elif path == "/history":
            self._history(urllib.parse.parse_qs(parsed.query))
        elif path == "/libpreview":
            self._libpreview(urllib.parse.parse_qs(parsed.query))
        elif path == "/artist-image":
            self._artist_image(urllib.parse.parse_qs(parsed.query))
        elif path == "/panel.user.js":
            self._panel()
        elif path in ("/userscript.js", "/navidrome-missing-albums.user.js"):
            self._userscript()
        elif path.startswith("/track/"):
            self._track_get(path)
        elif path in ("/admin", "/admin/"):
            self._admin_page()
        elif path == "/admin/state":
            self._admin_state()
        elif path == "/modules":
            self._modules()
        elif path == "/views":
            self._respond(views_index())
        elif path.startswith("/views/"):
            self._view(path)
        elif registry_row_for(path):
            self._module_proxy("GET", path)
        else:
            self._respond({"error": "not found"}, 404)
