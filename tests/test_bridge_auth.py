#!/usr/bin/env python3
"""Access-rule tests for the bridge handler.

    python3 -m unittest discover -s tests -v

Starts the bridge's Handler in-process on a free loopback port with a throwaway STATE_DIR and
a fake Navidrome URL (no request in these tests is allowed to reach an upstream), and checks
the rules the README states: no wildcard CORS, an unlisted Origin gets no read access, POSTs
need the token or an allowlisted Origin, a JSON body must say it is JSON, and the process
refuses to boot with no token and no origin allowlist.
"""
import importlib.util
import json
import os
import shutil
import socket
import subprocess
import sys
import tempfile
import threading
import unittest
import urllib.error
import urllib.request
from http.server import ThreadingHTTPServer
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
BRIDGE = ROOT / "bridge" / "bridge.py"

TOKEN = "test-token"
ORIGIN_OK = "http://panel.test"
ORIGIN_BAD = "http://evil.test"


def free_port() -> int:
    s = socket.socket()
    s.bind(("127.0.0.1", 0))
    port = s.getsockname()[1]
    s.close()
    return port


def load_bridge(state_dir: str):
    env = {
        "STATE_DIR": state_dir,
        "BRIDGE_TOKEN": TOKEN,
        "ALLOWED_ORIGINS": ORIGIN_OK,
        "NAVIDROME_URL": "http://127.0.0.1:9/",
        "NAVIDROME_USER": "u",
        "NAVIDROME_PASS": "p",
        "LIDARR_URL": "http://127.0.0.1:9",
        "LIDARR_API_KEY": "k",
        "MB_API": "test@example.invalid",
        "DB_ENABLED": "0",
        "MUSICDB_ENABLED": "0",
        "KIWIX_ENABLED": "0",
        "CHARTS_WARM_ENABLED": "0",
        "SNAPSHOT_ENABLED": "0",
    }
    os.environ.update(env)
    spec = importlib.util.spec_from_file_location("ndlb_bridge_under_test", str(BRIDGE))
    mod = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(mod)
    return mod


class BridgeAuthTests(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.state_dir = tempfile.mkdtemp(prefix="ndlb-bridge-auth-")
        cls.mod = load_bridge(cls.state_dir)
        cls.port = free_port()
        cls.server = ThreadingHTTPServer(("127.0.0.1", cls.port), cls.mod.Handler)
        cls.thread = threading.Thread(target=cls.server.serve_forever, daemon=True)
        cls.thread.start()
        cls.base = f"http://127.0.0.1:{cls.port}"

    @classmethod
    def tearDownClass(cls):
        cls.server.shutdown()
        cls.server.server_close()
        shutil.rmtree(cls.state_dir, ignore_errors=True)

    # --- helpers -------------------------------------------------------------------------
    def call(self, path, method="GET", headers=None, body=None):
        data = body if isinstance(body, (bytes, type(None))) else json.dumps(body).encode()
        req = urllib.request.Request(self.base + path, data=data, method=method,
                                     headers=headers or {})
        try:
            with urllib.request.urlopen(req, timeout=10) as resp:
                return resp.status, dict(resp.headers), resp.read()
        except urllib.error.HTTPError as exc:
            return exc.code, dict(exc.headers), exc.read()

    def test_boot_refuses_without_token_and_origins(self):
        env = {"PATH": os.environ.get("PATH", "/usr/bin:/bin"),
               "STATE_DIR": self.state_dir, "HOME": self.state_dir}
        proc = subprocess.run([sys.executable, str(BRIDGE)], env=env, capture_output=True,
                              text=True, timeout=30)
        self.assertEqual(proc.returncode, 2, proc.stderr)
        self.assertIn("refusing to start", (proc.stderr or proc.stdout))

    def test_get_reads_answer_json_without_wildcard_cors(self):
        status, headers, raw = self.call("/db-status", headers={"Origin": ORIGIN_BAD})
        self.assertEqual(status, 200)
        self.assertEqual(headers.get("Content-Type"), "application/json")
        self.assertNotIn("Access-Control-Allow-Origin", headers)
        self.assertTrue(json.loads(raw).get("counts") is not None)
        # /status answers 200 or 503 depending on sync health, but always as JSON
        status, headers, _ = self.call("/status", headers={"Origin": ORIGIN_BAD})
        self.assertIn(status, (200, 503))
        self.assertEqual(headers.get("Content-Type"), "application/json")

    def test_allowlisted_origin_is_echoed(self):
        status, headers, _ = self.call("/db-status", headers={"Origin": ORIGIN_OK})
        self.assertEqual(status, 200)
        self.assertEqual(headers.get("Access-Control-Allow-Origin"), ORIGIN_OK)

    def test_preflight_only_for_allowlisted_origin(self):
        status, headers, _ = self.call("/request", method="OPTIONS",
                                       headers={"Origin": ORIGIN_OK,
                                                "Access-Control-Request-Method": "POST"})
        self.assertEqual(status, 204)
        self.assertEqual(headers.get("Access-Control-Allow-Origin"), ORIGIN_OK)
        status, headers, _ = self.call("/request", method="OPTIONS",
                                       headers={"Origin": ORIGIN_BAD,
                                                "Access-Control-Request-Method": "POST"})
        self.assertEqual(status, 403)
        self.assertNotIn("Access-Control-Allow-Origin", headers)

    def test_libpreview_refuses_an_unlisted_origin(self):
        status, _, _ = self.call("/libpreview?id=abc", headers={"Origin": ORIGIN_BAD})
        self.assertEqual(status, 403)

    def test_bridge_error_4xx_answers_json_instead_of_dropping_the_connection(self):
        """A 400 raised as BridgeError used to recurse in _bridge_error (RecursionError) and kill
        the connection. /tracklist with no id is the shortest such path."""
        status, headers, raw = self.call("/tracklist")
        self.assertEqual(status, 400)
        self.assertEqual(headers.get("Content-Type"), "application/json")
        self.assertIn("albumId", json.loads(raw).get("error", ""))

    def test_post_needs_token_or_origin(self):
        status, _, _ = self.call(
            "/request", method="POST",
            headers={"Origin": ORIGIN_BAD, "Content-Type": "application/json"},
            body={"mbid": "00000000-0000-0000-0000-000000000000"})
        self.assertEqual(status, 403)

    def test_post_body_must_be_json_content_type(self):
        status, _, raw = self.call(
            "/request", method="POST",
            headers={"X-NDLB-Token": TOKEN, "Content-Type": "text/plain"},
            body=b'{"mbid": "x"}')
        self.assertEqual(status, 415, raw)

    def test_get_on_post_only_path_is_405(self):
        status, _, _ = self.call("/request")
        self.assertEqual(status, 405)
        status, _, _ = self.call("/track")
        self.assertEqual(status, 405)

    def test_unknown_path_is_404_json(self):
        status, headers, raw = self.call("/nope", headers={"Origin": ORIGIN_OK})
        self.assertEqual(status, 404)
        self.assertEqual(headers.get("Content-Type"), "application/json")
        self.assertEqual(json.loads(raw).get("error"), "not found")


if __name__ == "__main__":
    unittest.main(verbosity=2)
