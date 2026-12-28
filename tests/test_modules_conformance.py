#!/usr/bin/env python3
"""Plan 1A M1 conformance tests: the module registry, the /gigs/* pass-through proxy, /modules.

    python3 -m unittest discover -s tests -v

A fake gigs lane runs on a free loopback port and reports hits; the bridge handler runs in-process
pointing GIGS_URL at it. The checks are the contract's conformance list (plan_bridge_module_contract
_20261227 section 7): /modules shape, probe caching, an unconfigured module, verbatim forwarding,
the token gate on POST and DELETE, raw non-JSON bytes, 502 on a refused upstream, 504 on a slow one,
no cache on refresh=1, and no upstream payload or path leaking through /modules.
"""
import importlib.util
import json
import os
import shutil
import socket
import sys
import tempfile
import threading
import time
import unittest
import urllib.error
import urllib.parse
import urllib.request
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
BRIDGE = ROOT / "bridge" / "bridge.py"
if str(ROOT / "bridge") not in sys.path:
    sys.path.insert(0, str(ROOT / "bridge"))

TOKEN = "test-token"
ORIGIN_OK = "http://panel.test"
ORIGIN_BAD = "http://evil.test"

ICS = b"BEGIN:VCALENDAR\r\nVERSION:2.0\r\nEND:VCALENDAR\r\n"


def free_port() -> int:
    s = socket.socket()
    s.bind(("127.0.0.1", 0))
    port = s.getsockname()[1]
    s.close()
    return port


class FakeGigs(BaseHTTPRequestHandler):
    hits: list = []

    def log_message(self, *args):
        pass

    def _send(self, status, ctype, body):
        self.send_response(status)
        self.send_header("Content-Type", ctype)
        self.send_header("Content-Length", str(len(body)))
        self.end_headers()
        self.wfile.write(body)

    def _reply(self, method):
        FakeGigs.hits.append((method, self.path))
        path = urllib.parse.urlparse(self.path).path
        if path == "/health":
            self._send(200, "application/json", json.dumps({
                "ok": True, "service": "gigs", "version": "1.0.0", "db": "/srv/gigs/gigs.db",
                "counts": {"events": 12}, "worker": "running"}).encode())
        elif path == "/gigs/calendar.ics":
            self._send(200, "text/calendar; charset=utf-8", ICS)
        elif path == "/gigs/slow":
            time.sleep(2.5)
            self._send(200, "application/json", b"{}")
        elif path == "/gigs/locations" and method == "DELETE":
            self._send(200, "application/json", b'{"deleted": 1}')
        else:
            self._send(200, "application/json", json.dumps(
                {"ok": True, "method": method, "path": self.path}).encode())

    def do_GET(self):
        self._reply("GET")

    def do_POST(self):
        self._reply("POST")

    def do_DELETE(self):
        self._reply("DELETE")


def load_bridge(state_dir: str):
    os.environ.update({
        "STATE_DIR": state_dir, "BRIDGE_TOKEN": TOKEN, "ALLOWED_ORIGINS": ORIGIN_OK,
        "NAVIDROME_URL": "http://127.0.0.1:9/", "NAVIDROME_USER": "u", "NAVIDROME_PASS": "p",
        "LIDARR_URL": "http://127.0.0.1:9", "LIDARR_API_KEY": "k", "MB_API": "test@example.invalid",
        "DB_ENABLED": "0", "MUSICDB_ENABLED": "0", "KIWIX_ENABLED": "0",
        "CHARTS_WARM_ENABLED": "0", "SNAPSHOT_ENABLED": "0",
    })
    spec = importlib.util.spec_from_file_location("ndlb_bridge_modconformance", str(BRIDGE))
    mod = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(mod)
    return mod


class ModuleConformanceTests(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.state_dir = tempfile.mkdtemp(prefix="ndlb-modconformance-")
        cls.mod = load_bridge(cls.state_dir)
        cls.httpd = ThreadingHTTPServer(("127.0.0.1", 0), cls.mod.Handler)
        cls.port = cls.httpd.server_address[1]
        threading.Thread(target=cls.httpd.serve_forever, daemon=True).start()
        cls.upstream = ThreadingHTTPServer(("127.0.0.1", 0), FakeGigs)
        cls.up_port = cls.upstream.server_address[1]
        threading.Thread(target=cls.upstream.serve_forever, daemon=True).start()

    @classmethod
    def tearDownClass(cls):
        cls.httpd.shutdown()
        cls.upstream.shutdown()
        shutil.rmtree(cls.state_dir, ignore_errors=True)

    def setUp(self):
        FakeGigs.hits.clear()
        import ndlb.config as config
        import ndlb.domain.modules as modstate
        modstate._PROBE_CACHE.clear()
        config.GIGS_URL = f"http://127.0.0.1:{self.up_port}"
        config.GIGS_TIMEOUT = 8.0

    def call(self, path, method="GET", body=None, headers=None):
        req = urllib.request.Request(f"http://127.0.0.1:{self.port}{path}", data=body,
                                     method=method, headers=headers or {})
        try:
            with urllib.request.urlopen(req, timeout=10) as r:
                return r.status, dict(r.headers), r.read()
        except urllib.error.HTTPError as e:
            return e.code, dict(e.headers), e.read()

    # 1 — envelope shape
    def test_modules_envelope_v1(self):
        status, _, raw = self.call("/modules")
        self.assertEqual(status, 200)
        doc = json.loads(raw)
        self.assertEqual(doc["api_version"], 1)
        entry = doc["modules"]["gigs"]
        self.assertEqual(entry["prefix"], "/gigs/")
        self.assertEqual(entry["contract"], 1)
        self.assertTrue(entry["configured"])
        self.assertTrue(entry["available"])
        self.assertIn("events:read", entry["capabilities"])
        self.assertIsInstance(entry["last_probe_ms"], int)
        self.assertIsInstance(entry["probe_age_s"], int)

    # 2 — no upstream payload or path in /modules
    def test_modules_leaks_no_upstream_detail(self):
        _, _, raw = self.call("/modules")
        text = raw.decode()
        self.assertNotIn("/srv/gigs", text)          # db path from the fake /health
        self.assertNotIn("gigs.db", text)
        self.assertNotIn(str(self.up_port), text)    # upstream base URL
        self.assertNotIn("BEGIN:VCALENDAR", text)

    # 3 — health probe cached (30 s)
    def test_probe_is_cached(self):
        self.call("/modules")
        self.call("/modules")
        health_hits = [h for h in FakeGigs.hits if h[1] == "/health"]
        self.assertEqual(len(health_hits), 1)

    # 4 — unconfigured module
    def test_unconfigured_module(self):
        import ndlb.config as config
        import ndlb.domain.modules as modstate
        config.GIGS_URL = ""
        modstate._PROBE_CACHE.clear()
        _, _, raw = self.call("/modules")
        entry = json.loads(raw)["modules"]["gigs"]
        self.assertFalse(entry["configured"])
        self.assertFalse(entry["available"])
        status, _, body = self.call("/gigs/events")
        self.assertEqual(status, 404)
        self.assertEqual(json.loads(body)["error"], "module_unconfigured")
        self.assertEqual(json.loads(body)["module"], "gigs")

    # 5 — GET forwarded verbatim (path + query)
    def test_get_is_forwarded_verbatim(self):
        status, headers, raw = self.call("/gigs/events?from=2026-01-01&to=2026-02-01&limit=5")
        self.assertEqual(status, 200)
        doc = json.loads(raw)
        self.assertEqual(doc["path"], "/gigs/events?from=2026-01-01&to=2026-02-01&limit=5")
        self.assertEqual(doc["method"], "GET")
        self.assertIn("application/json", headers.get("Content-Type", ""))

    # 6 — POST needs the token (or an allowlisted origin)
    def test_post_gate_and_forward(self):
        payload = json.dumps({"name": "Kallio", "city": "Helsinki"}).encode()
        status, _, _ = self.call("/gigs/locations", "POST", payload,
                                 {"Content-Type": "application/json", "Origin": ORIGIN_BAD})
        self.assertEqual(status, 403)
        self.assertEqual(FakeGigs.hits, [])
        status, _, raw = self.call("/gigs/locations", "POST", payload,
                                   {"Content-Type": "application/json",
                                    "X-NDLB-Token": TOKEN})
        self.assertEqual(status, 200)
        self.assertEqual(json.loads(raw)["method"], "POST")
        self.assertEqual(len(FakeGigs.hits), 1)

    # 7 — DELETE gate + forward with the query intact
    def test_delete_gate_and_forward(self):
        status, _, _ = self.call("/gigs/locations?id=7", "DELETE",
                                 headers={"Origin": ORIGIN_BAD})
        self.assertEqual(status, 403)
        self.assertEqual(FakeGigs.hits, [])
        status, _, raw = self.call("/gigs/locations?id=7", "DELETE",
                                   headers={"X-NDLB-Token": TOKEN})
        self.assertEqual(status, 200)
        self.assertEqual(json.loads(raw), {"deleted": 1})
        self.assertEqual(FakeGigs.hits, [("DELETE", "/gigs/locations?id=7")])

    # 8 — non-JSON body comes back byte-identical
    def test_non_json_body_is_verbatim(self):
        status, headers, raw = self.call("/gigs/calendar.ics")
        self.assertEqual(status, 200)
        self.assertEqual(raw, ICS)
        self.assertIn("text/calendar", headers.get("Content-Type", ""))

    # 9 — refused upstream -> 502 in the contract shape
    def test_refused_upstream_is_502(self):
        import ndlb.config as config
        config.GIGS_URL = f"http://127.0.0.1:{free_port()}"
        status, _, raw = self.call("/gigs/events")
        self.assertEqual(status, 502)
        doc = json.loads(raw)
        self.assertEqual(doc["error"], "upstream_unavailable")
        self.assertEqual(doc["module"], "gigs")

    # 10 — slow upstream -> 504 within the timeout
    def test_slow_upstream_is_504(self):
        import ndlb.config as config
        config.GIGS_TIMEOUT = 1.0
        started = time.monotonic()
        status, _, raw = self.call("/gigs/slow")
        self.assertEqual(status, 504)
        self.assertLess(time.monotonic() - started, 2.4)
        self.assertEqual(json.loads(raw)["error"], "upstream_timeout")

    # 12 — a second module row is a row and nothing else (no domain/router edit)
    def test_a_second_module_row_needs_no_code_change(self):
        from ndlb import registry
        import ndlb.config as config
        import ndlb.domain.modules as modstate
        registry.MODULES["fake"] = {
            "id": "fake", "prefix": "/fake/", "upstream": "FAKE_URL", "timeout": "FAKE_TIMEOUT",
            "timeout_default": 2.0, "auth": {"GET": "open"}, "cache": "passthrough",
            "health": {"path": "/health", "budget_ms": 500, "cache_s": 5},
            "capabilities": ["x:read"], "contract": 1,
        }
        config.FAKE_URL = f"http://127.0.0.1:{self.up_port}"
        try:
            status, _, raw = self.call("/fake/thing?x=1")
            self.assertEqual(status, 200)
            self.assertEqual(json.loads(raw)["path"], "/fake/thing?x=1")
            _, _, mraw = self.call("/modules")
            self.assertIn("fake", json.loads(mraw)["modules"])
            self.assertTrue(json.loads(mraw)["modules"]["fake"]["available"])
        finally:
            registry.MODULES.pop("fake", None)
            delattr(config, "FAKE_URL")
            modstate._PROBE_CACHE.pop("fake", None)

    # 11 — pass-through caches nothing (refresh=1 twice = two upstream hits)
    def test_passthrough_does_not_cache(self):
        self.call("/gigs/events?refresh=1")
        self.call("/gigs/events?refresh=1")
        self.assertEqual([h for h in FakeGigs.hits if h[1].startswith("/gigs/events")],
                         [("GET", "/gigs/events?refresh=1"), ("GET", "/gigs/events?refresh=1")])


if __name__ == "__main__":
    unittest.main()
