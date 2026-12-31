"""ndlb routes/write: WriteRoutes — do_POST dispatch (moved verbatim at S5) and its route methods."""

from __future__ import annotations

import hmac
import json
import urllib.error
import urllib.parse
import urllib.request

from ndlb.config import ALLOWED_ORIGINS, BRIDGE_TOKEN, FETCH_ERRORS, log
from ndlb.domain.mixes import user_mix_feeds_update
from ndlb.domain.admin import save_module_settings
from ndlb.domain.requests import STATE, escalate_requests, import_artist_for, reap_stalled, request_album, request_artist_by_mbid, request_discography, sync
from ndlb.domain.shows import user_shows_update
from ndlb.parsers.misc import _is_mbid
from ndlb.registry import row_for as registry_row_for
from ndlb.upstream.lanes import TRACK_JOB_FIELDS, mix_fetch, tracklane_call
from ndlb.upstream.lidarr import album_id_for_mbid
from ndlb.upstream.navidrome import _stamp_landed_song_id


class WriteRoutes:
    def _escalate(self) -> None:
        """Run the auto-escalation check now (also runs in the sync loop)."""
        try:
            self._respond({"escalated": escalate_requests()})
        except Exception as exc:  # noqa: BLE001 - answer instead of dropping the connection
            log.exception("escalation check failed")
            self._fail_upstream("upstream lookup failed", exc)

    def _follow(self) -> None:
        """POST /follow {label[,query,pattern]} adds a weekly show; {remove: "label|key"} drops it.
        The shows cache is keyed by the list, so the next GET /shows builds a fresh one."""
        body = self._json_body()
        if body is None:
            return
        if not isinstance(body, dict):
            self._respond({"error": "expected a JSON object"}, 400)
            return
        try:
            out = user_shows_update(body)
            if out.get("error"):
                self._respond(out, 400)
            else:
                self._respond(out)
        except Exception as exc:  # noqa: BLE001
            log.exception("unexpected failure serving /follow")
            self._fail_upstream("upstream lookup failed", exc)

    def _mix_feeds(self) -> None:
        """POST /mix-feeds {add:{label,url}} | {remove:"<id or url>"} — the podcast engine's feeds."""
        body = self._json_body()
        if body is None:
            return
        if not isinstance(body, dict):
            self._respond({"error": "expected a JSON object"}, 400)
            return
        try:
            out = user_mix_feeds_update(body)
            self._respond(out, 400 if out.get("error") else 200)
        except Exception as exc:  # noqa: BLE001
            log.exception("unexpected failure serving /mix-feeds")
            self._fail_upstream("upstream lookup failed", exc)

    def _mix_fetch(self, query: dict) -> None:
        """POST /mix-fetch {"id":"<vid>","artist":"<dj>"} — download that mix into the library.
        POST auth is already enforced globally in do_POST (X-NDLB-Token / origin / loopback)."""
        vid = ""
        artist = ""
        url = ""
        title = ""
        if (self.headers.get("Content-Length") or "0").strip() not in ("", "0"):
            body = self._json_body()
            if body is None:
                return
        else:
            body = {}
        vid = str(body.get("id") or "")
        artist = str(body.get("artist") or "")
        url = str(body.get("url") or "")
        title = str(body.get("title") or "")
        if not vid:
            vid = (query.get("id") or [""])[0]
        if not artist:
            artist = (query.get("artist") or [""])[0]
        if not url:
            url = (query.get("url") or [""])[0]
        if not title:
            title = (query.get("title") or [""])[0]
        self._mix_serve(lambda: mix_fetch(vid, artist, url, title), "/mix-fetch")

    def _reap(self) -> None:
        """Check for stalled downloads now, rather than waiting for the loop."""
        try:
            self._respond(reap_stalled())
        except FETCH_ERRORS as exc:
            self._fail_upstream("could not read the request queue", exc)

    def _request(self) -> None:
        body = self._json_body()
        if body is None:
            return
        # Only the shape of the request is judged here, and nothing that talks
        # to Lidarr. This clause catches ValueError, which FETCH_ERRORS also
        # contains and which json.JSONDecodeError is a kind of — so with the
        # Lidarr calls still inside it, a truncated reply from Lidarr or a raw
        # KeyError out of importlist_defaults answered 400 "expected a JSON body
        # with albumId or mbid", blaming the browser for the upstream's failure.
        # The panel's search sends nothing but mbids, which made that misleading
        # message its default one.
        if not isinstance(body, dict):
            self._respond({"error": "expected a JSON object with albumId or mbid"}, 400)
            return
        album_id = None
        mbid = None
        try:
            if body.get("albumId") is not None:
                album_id = int(body["albumId"])
            elif body.get("mbid"):
                mbid = str(body["mbid"])
                # A 502 would send someone to look at Lidarr for a problem that
                # never left the browser. The panel's search is the first thing
                # here to hand /request ids a person can influence.
                if not _is_mbid(mbid):
                    self._respond({"error": f"{mbid!r} is not a MusicBrainz id"}, 400)
                    return
            else:
                raise KeyError("albumId")
        except (ValueError, KeyError, TypeError, AttributeError):
            self._respond({"error": "expected a JSON body with albumId or mbid"}, 400)
            return
        try:
            if album_id is None:
                album_id = album_id_for_mbid(mbid)
                if album_id is None:
                    # Lidarr only holds albums of artists it imported, and being
                    # sent away to add the artist first is a poor answer to
                    # "fetch me this album". Import it and carry on.
                    album_id = import_artist_for(mbid)
            self._respond(request_album(album_id))
        except FETCH_ERRORS as exc:
            self._fail_upstream("upstream lookup failed", exc)
        except Exception as exc:  # noqa: BLE001 - see below
            # Narrowing the clause above moved KeyError and friends out of it,
            # which is right — they were answering 400 and blaming the browser
            # for Lidarr's failures. But nothing else catches them either, and
            # an exception leaving a handler drops the connection without a
            # reply, which reaches the panel as a bare network error. Anything
            # unforeseen still gets to say something.
            log.exception("unexpected failure serving /request")
            self._fail_upstream("upstream lookup failed", exc)

    def _request_artist(self) -> None:
        """POST /request-artist {"mbid": "<artist mbid>"} — grab an artist Lidarr lacks."""
        body = self._json_body()
        if body is None:
            return
        if not isinstance(body, dict):
            self._respond({"error": "expected a JSON object with mbid (artist MusicBrainz id)"}, 400)
            return
        mbid = str(body.get("mbid") or "").strip().lower()
        if not _is_mbid(mbid):
            self._respond({"error": f"{mbid!r} is not a MusicBrainz id"}, 400)
            return
        try:
            self._respond(request_artist_by_mbid(mbid))
        except FETCH_ERRORS as exc:
            self._fail_upstream("upstream lookup failed", exc)
        except Exception as exc:  # noqa: BLE001 - answer instead of dropping the connection
            log.exception("unexpected failure serving /request-artist")
            self._fail_upstream("upstream lookup failed", exc)

    def _request_discography(self) -> None:
        """POST /request-discography {"id": "<Navidrome artist id>"} — grab everything missing."""
        body = self._json_body()
        if body is None:
            return
        if not isinstance(body, dict):
            self._respond({"error": "expected a JSON object with id (Navidrome artist id)"}, 400)
            return
        artist_id = body.get("id") or body.get("artistId")
        if not artist_id or not isinstance(artist_id, str):
            self._respond({"error": "expected a JSON body with id (Navidrome artist id)"}, 400)
            return
        try:
            self._respond(request_discography(artist_id))
        except FETCH_ERRORS as exc:
            self._fail_upstream("upstream lookup failed", exc)
        except Exception as exc:  # noqa: BLE001 - answer instead of dropping the connection
            log.exception("unexpected failure serving /request-discography")
            self._fail_upstream("upstream lookup failed", exc)

    def _sync(self) -> None:
        try:
            sync()
        except Exception as exc:
            with STATE.lock:
                STATE.last_error = str(exc)
            log.warning("sync failed: %s: %s", type(exc).__name__, exc)
            self._respond({"error": "sync failed"}, 500)
            return
        self._respond(STATE.snapshot())

    # --- TRACKLANE ROUTE (single songs) -------------------------------------------
    def _track(self) -> None:
        """POST /track {artist,title[,wait]} -> tracklane. Response passed through:
        200 done/already-have, 202 accepted + job id, 404 not found, 502 lane down."""
        body = self._json_body("expected a JSON object with artist and title")
        if body is None:
            return
        artist = str(body.get("artist") or "").strip()
        title = str(body.get("title") or "").strip()
        if not artist or not title:
            self._respond({"error": "artist and title are required"}, 400)
            return
        try:
            wait = float(body.get("wait") or 0)
        except (TypeError, ValueError):
            wait = 0.0
        # `wait` blocks tracklane (and so this request) for that long: the client timeout must
        # outlast it, or a long wait turns into a 502 while the job is actually running.
        wait = min(max(wait, 0.0), 300.0)
        body_out = {"artist": artist, "title": title, "wait": wait}
        try:
            want_dur = float(body.get("duration") or 0)
        except (TypeError, ValueError):
            want_dur = 0.0
        if want_dur > 0:
            # tracklane drops peer files whose own length is far off the requested one, so a
            # "Communication (David Gravell Remix)" cannot land as the old 3-minute original.
            body_out["duration"] = want_dur
        status, payload = tracklane_call("POST", "/track", body_out, timeout=15.0 + wait)
        if isinstance(payload, dict):
            # same allowlist as GET /track/<id>: a candidates list is where a peer username lives
            payload = {k: v for k, v in payload.items() if k in TRACK_JOB_FIELDS}
            payload = _stamp_landed_song_id(payload)
        self._respond(payload, status)

    def _admin_settings(self) -> None:
        """POST /admin/settings {module, values} — save one module's settings (token guarded).

        Only the env names the module's registry row declares are accepted; an empty value clears
        the override and the env constant applies again. The answer is the module's fresh state.
        """
        length = int(self.headers.get("Content-Length") or 0)
        raw = self.rfile.read(min(length, 65536)) if length else b"{}"
        try:
            body = json.loads(raw.decode("utf-8", "replace") or "{}")
        except Exception:  # noqa: BLE001
            self._respond({"error": "bad json"}, 400)
            return
        module_id = str(body.get("module") or "").strip()
        values = body.get("values") or {}
        if not module_id or not isinstance(values, dict):
            self._respond({"error": "missing module or values"}, 400)
            return
        try:
            out = save_module_settings(module_id, {str(k): (None if v is None else str(v))
                                                   for k, v in values.items()})
        except KeyError:
            self._respond({"error": "unknown module", "module": module_id}, 404)
            return
        except ValueError as exc:
            self._respond({"error": "invalid settings", "detail": str(exc)}, 400)
            return
        self._respond(out)

    def _write_allowed(self, verb: str) -> bool:
        """The one write gate for every state-changing verb (plan 1A: shared by POST and DELETE).

        An allowlisted Origin, the bridge token, or a loopback caller with no Origin. Logs a refusal.
        """
        origin = (self.headers.get("Origin") or "").strip().rstrip("/")
        client = self.client_address[0] if self.client_address else ""
        token = (self.headers.get("X-NDLB-Token") or "").strip()
        origin_ok = bool(ALLOWED_ORIGINS) and origin in ALLOWED_ORIGINS
        token_ok = bool(BRIDGE_TOKEN) and hmac.compare_digest(token.encode(), BRIDGE_TOKEN.encode())
        loopback_ok = not origin and client in ("127.0.0.1", "::1")
        if not (origin_ok or token_ok or loopback_ok):
            log.warning("%s %s refused: origin %r token_present=%s from %s",
                        verb, self.path, origin, bool(token), client)
            return False
        return True

    def do_POST(self):  # noqa: N802 - required by BaseHTTPRequestHandler
        if not self._write_allowed("POST"):
            self._drain_body()
            self._respond({"error": "origin not allowed"}, 403)
            return
        path = urllib.parse.urlparse(self.path).path
        if path == "/sync":
            self._sync()
        elif path == "/reap":
            self._reap()
        elif path == "/request":
            self._request()
        elif path == "/request-discography":
            self._request_discography()
        elif path == "/escalate":
            self._escalate()
        elif path == "/mix-fetch":
            self._mix_fetch(urllib.parse.parse_qs(urllib.parse.urlparse(self.path).query))
        elif path == "/track":
            self._track()
        elif path == "/request-artist":
            self._request_artist()
        elif path == "/follow":
            self._follow()
        elif path == "/mix-feeds":
            self._mix_feeds()
        elif path == "/admin/settings":
            self._admin_settings()
        elif registry_row_for(path):
            self._module_proxy("POST", path)
        else:
            self._drain_body()
            self._respond({"error": "not found"}, 404)

    def do_DELETE(self):  # noqa: N802 - plan 1A M1: registry write modules accept DELETE
        """DELETE /<module>/... — the same gate as POST (contract section 3.4)."""
        if not self._write_allowed("DELETE"):
            self._drain_body()
            self._respond({"error": "unauthorized"}, 403)
            return
        path = urllib.parse.urlparse(self.path).path
        if registry_row_for(path):
            self._module_proxy("DELETE", path)
        else:
            self._drain_body()
            self._respond({"error": "not found"}, 404)
