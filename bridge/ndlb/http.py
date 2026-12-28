"""ndlb http: HttpBase — transport, CORS/auth helpers, do_OPTIONS, shared routers. Split out of Handler at S5 (plan 1 v2); bodies are verbatim."""

from __future__ import annotations

from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
import hmac
import json
import urllib.parse

from ndlb.config import ALLOWED_ORIGINS, BRIDGE_TOKEN, BridgeError, log
from ndlb.registry import row_for as registry_row_for


class HttpBase(BaseHTTPRequestHandler):
    protocol_version = "HTTP/1.1"

    # Without this an idle keep-alive connection pins a thread forever.
    timeout = 30

    MAX_BODY_BYTES = 64 * 1024

    def _cors_methods(self) -> str:
        """The methods this path actually accepts: a registry row's auth map when the path matches
        one (registry pass, 2026-12-27), else the bridge's own GET/POST. Advertised per request
        instead of claiming DELETE on every path."""
        row = registry_row_for(urllib.parse.urlparse(self.path).path)
        if row:
            verbs = {verb for verb, mode in row["auth"].items() if mode in ("open", "token")}
            return ", ".join(sorted(verbs | {"OPTIONS"}))
        return "GET, POST, OPTIONS"

    def _send(self, body: bytes, content_type: str, status: int = 200,
              cache_control: str | None = None) -> None:
        self.send_response(status)
        self.send_header("Content-Type", content_type)
        self.send_header("Content-Length", str(len(body)))
        if cache_control:
            self.send_header("Cache-Control", cache_control)
        # The panel runs on Navidrome's origin and calls this service on another port, so
        # THAT origin may read the answer.  Any other origin gets no allow-origin header: a
        # wildcard here let any page the user visited read the open GETs of the library.
        origin = (self.headers.get("Origin") or "").strip().rstrip("/")
        if origin and origin in ALLOWED_ORIGINS:
            self.send_header("Access-Control-Allow-Origin", origin)
            self.send_header("Vary", "Origin")
            self.send_header("Access-Control-Allow-Headers", "Content-Type, X-NDLB-Token")
            self.send_header("Access-Control-Allow-Methods", self._cors_methods())
        self.end_headers()
        if self.command != "HEAD":
            self.wfile.write(body)

    def _respond(self, payload: object, status: int = 200) -> None:
        self._send(json.dumps(payload, indent=2).encode(), "application/json", status)

    def _fail_upstream(self, what: str, exc: BaseException) -> None:
        """Answer a 502 with a fixed line; the detail stays in the server log."""
        log.warning("%s failed: %s: %s", what, type(exc).__name__, exc)
        self._respond({"error": what}, 502)

    def _bridge_error(self, exc: BaseException, status: int = 502) -> None:
        """A BridgeError that reached a client. A 4xx is the caller's mistake and keeps its
        message; a 5xx means an upstream or a lookup failed and gets a fixed line."""
        if status < 500:
            # 4xx: the caller's mistake, keep the message. (This branch used to call
            # self._bridge_error(...) again -> RecursionError and a dropped connection for every
            # 400/404 raised as BridgeError; found by the GET sweep after the S6 deploy.)
            self._respond({"error": str(exc)}, status)
        else:
            self._fail_upstream("upstream lookup failed", exc)

    def _json_body(self, not_object: str = "expected a JSON object") -> dict | None:
        """Read and parse a JSON object body. Answers 415/400/413 and returns None on failure.

        Bounds first: a negative Content-Length makes rfile.read run to EOF and pin the
        thread, and an unbounded read lets one client hold the whole bridge's memory.  The
        Content-Type check is what stops a "simple" cross-origin form POST, which a browser
        sends with no preflight at all.
        """
        ctype = (self.headers.get("Content-Type") or "").split(";")[0].strip().lower()
        if ctype != "application/json":
            self.close_connection = True
            self._respond({"error": "Content-Type must be application/json"}, 415)
            return None
        try:
            length = int(self.headers.get("Content-Length") or 0)
        except (TypeError, ValueError):
            self.close_connection = True
            self._respond({"error": "bad Content-Length"}, 400)
            return None
        if length < 0:
            self.close_connection = True
            self._respond({"error": "bad Content-Length"}, 400)
            return None
        if length > self.MAX_BODY_BYTES:
            self.close_connection = True
            self._respond({"error": "body too large"}, 413)
            return None
        try:
            body = json.loads(self.rfile.read(length) or b"{}")
        except ValueError:
            self._respond({"error": "body is not JSON"}, 400)
            return None
        if not isinstance(body, dict):
            self._respond({"error": not_object}, 400)
            return None
        return body

    def _drain_body(self) -> None:
        """Consume a request body we are not going to parse.

        Without this the unread body stays in the socket. On a keep-alive connection
        (tailscale serve pools one, browsers reuse one) the next request on that
        connection starts with our leftover JSON and BaseHTTPRequestHandler answers an
        HTML 400 "Bad request syntax". Found 2026-12-18 on a wrong-token POST followed
        by a right-token POST through the tailnet proxy.
        """
        try:
            n = int(self.headers.get("Content-Length") or 0)
        except (TypeError, ValueError):
            return
        if 0 < n <= 1_048_576:
            try:
                self.rfile.read(n)
            except OSError:
                pass

    def do_OPTIONS(self):  # noqa: N802 - CORS preflight for POST /request
        origin = (self.headers.get("Origin") or "").strip().rstrip("/")
        if origin and origin in ALLOWED_ORIGINS:
            self._send(b"", "text/plain", 204)
            return
        self.close_connection = True
        self._respond({"error": "origin not allowed"}, 403)

    def log_message(self, fmt, *args):
        log.debug("%s - %s", self.address_string(), fmt % args)

    def _mix_serve(self, fn, label: str) -> None:
        try:
            self._respond(fn())
        except BridgeError as exc:
            msg = str(exc)
            self._respond({"error": msg}, 400 if msg.startswith("missing") else 502)
        except Exception as exc:  # noqa: BLE001
            log.exception("unexpected failure serving %s", label)
            self._fail_upstream("upstream lookup failed", exc)

    def _preview_auth_ok(self) -> bool:
        """Same guard as the POSTs: /libpreview returns a Navidrome credential URL, so it must
        not be readable by arbitrary LAN web pages (GET routes are otherwise open)."""
        origin = (self.headers.get("Origin") or "").strip().rstrip("/")
        client = self.client_address[0] if self.client_address else ""
        token = (self.headers.get("X-NDLB-Token") or "").strip()
        origin_ok = bool(ALLOWED_ORIGINS) and origin in ALLOWED_ORIGINS
        token_ok = bool(BRIDGE_TOKEN) and hmac.compare_digest(token.encode(), BRIDGE_TOKEN.encode())
        loopback_ok = not origin and client in ("127.0.0.1", "::1")
        if origin_ok or token_ok or loopback_ok:
            return True
        log.warning("GET /libpreview refused: origin %r token_present=%s from %s",
                    origin, bool(token), client)
        return False
