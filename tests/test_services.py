#!/usr/bin/env python3
"""Contract tests for the two local services: gigs and musicdb.

    python3 -m unittest discover -s tests -v

Stdlib only. Each test class starts one service on a scratch state directory and a free port,
waits for its health route, then exercises a few routes over HTTP. No network: the festival
index is switched off for the gigs run. The bridge needs a Navidrome and a Lidarr, so it is
not started here; its routes are documented in docs/DISCOVER-CONTRACT.md; its access rules are tested in test_bridge_auth.py.
"""
import json
import os
import shutil
import socket
import subprocess
import sys
import tempfile
import time
import unittest
import urllib.error
import urllib.parse
import urllib.request
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]


def free_port() -> int:
    s = socket.socket()
    s.bind(("127.0.0.1", 0))
    port = s.getsockname()[1]
    s.close()
    return port


def http(url: str, method: str = "GET", body=None, timeout: float = 10, token=None):
    data = json.dumps(body).encode("utf-8") if body is not None else None
    headers = {"Content-Type": "application/json"} if data is not None else {}
    if token is not None:
        headers["X-MusicDB-Token"] = token
    req = urllib.request.Request(url, data=data, headers=headers, method=method)
    try:
        with urllib.request.urlopen(req, timeout=timeout) as res:
            raw = res.read()
            return res.status, (json.loads(raw) if raw else None)
    except urllib.error.HTTPError as exc:
        raw = exc.read()
        exc.close()
        try:
            return exc.code, (json.loads(raw) if raw else None)
        except ValueError:
            return exc.code, None


class ServiceCase(unittest.TestCase):
    """Start the script, wait for its ready route, stop it after the class."""

    script = ""
    ready = "/"

    @staticmethod
    def env(tmp: str, port: int) -> dict:
        return {}

    @classmethod
    def setUpClass(cls):
        cls.tmp = tempfile.mkdtemp(prefix="ndlb-test-")
        cls.port = free_port()
        cls.base = f"http://127.0.0.1:{cls.port}"
        env = dict(os.environ, PYTHONUNBUFFERED="1")
        env.update(cls.env(cls.tmp, cls.port))
        cls.proc = subprocess.Popen(
            [sys.executable, str(ROOT / cls.script)],
            cwd=str(ROOT),
            env=env,
            stdout=subprocess.DEVNULL,
            stderr=subprocess.DEVNULL,
        )
        deadline = time.time() + 25
        while time.time() < deadline:
            try:
                status, _ = http(cls.base + cls.ready, timeout=2)
                if status == 200:
                    return
            except Exception:  # noqa: BLE001 - not listening yet
                time.sleep(0.2)
        cls.proc.terminate()
        raise RuntimeError(f"{cls.script} did not answer {cls.ready} on :{cls.port}")

    @classmethod
    def tearDownClass(cls):
        cls.proc.terminate()
        try:
            cls.proc.wait(timeout=5)
        except subprocess.TimeoutExpired:
            cls.proc.kill()
        shutil.rmtree(cls.tmp, ignore_errors=True)


class GigsServiceTest(ServiceCase):
    script = "modules/gigs/gigs_server.py"
    ready = "/gigs/status"

    @staticmethod
    def env(tmp, port):
        return {
            "GIGS_HOME": tmp,
            "GIGS_PORT": str(port),
            "GIGS_FESTIVAL_COUNTRIES": "",
            "TICKETMASTER_API_KEY": "",
            "BANDSINTOWN_APP_ID": "",
        }

    def test_status_reports_jobs_and_counts(self):
        deadline = time.time() + 8
        payload = {}
        while time.time() < deadline:
            status, payload = http(self.base + "/gigs/status")
            self.assertEqual(status, 200)
            if payload.get("jobs"):
                break
            time.sleep(0.3)
        self.assertIn("version", payload)
        for key in ("counts", "jobs", "snapshot", "home"):
            self.assertIn(key, payload)
        kinds = {job["kind"] for job in payload["jobs"]}
        self.assertIn("gigs_lib", kinds)
        # The Instagram lane is not part of this repo.
        self.assertFalse([k for k in kinds if k.startswith("gigs_ig") or "_ig" in k])

    def test_events_have_sections_soon_and_festivals(self):
        status, payload = http(self.base + "/gigs/events?when=3m")
        self.assertEqual(status, 200)
        self.assertIn("events", payload)
        self.assertEqual(set(payload["sections"]), {"soon", "festivals"})
        self.assertIsInstance(payload["events"], list)

    def test_festival_manual_roundtrip(self):
        status, payload = http(
            self.base + "/gigs/festival-manual",
            "POST",
            {"name": "NDLB Test Fest", "start": "2027-07-03", "city": "Testville"},
        )
        self.assertEqual(status, 200, payload)
        self.assertEqual(payload["festival"]["start"], "2027-07-03")
        status, lookup = http(
            self.base + "/gigs/festival-lookup?names=" + urllib.parse.quote("NDLB Test Fest")
        )
        self.assertEqual(status, 200)
        self.assertEqual(lookup["matches"]["NDLB Test Fest"]["start"], "2027-07-03")
        self.assertEqual(lookup["missing"], [])

    def test_saved_location_add_and_delete(self):
        status, payload = http(
            self.base + "/gigs/locations",
            "POST",
            {"label": "Test place", "lat": 60.17, "lon": 24.94},
        )
        self.assertEqual(status, 200, payload)
        mine = [loc for loc in payload["locations"] if loc["label"] == "Test place"]
        self.assertEqual(len(mine), 1)
        status, payload = http(self.base + "/gigs/locations?id=" + str(mine[0]["id"]), "DELETE")
        self.assertEqual(status, 200)
        self.assertEqual(payload["deleted"], 1)
        self.assertEqual([loc for loc in payload["locations"] if loc["label"] == "Test place"], [])

    def test_no_instagram_routes(self):
        for path in ("/gigs/ig/posts", "/gigs/ig/stories", "/gigs/ig"):
            status, _ = http(self.base + path)
            self.assertEqual(status, 404, path)


class MusicdbServiceTest(ServiceCase):
    script = "modules/musicdb/musicdb_server.py"
    ready = "/health"

    @staticmethod
    def env(tmp, port):
        token_file = os.path.join(tmp, "token")
        with open(token_file, "w", encoding="utf-8") as fh:
            fh.write("test-token")
        return {
            "MUSICDB_HOME": tmp,
            "MUSICDB_PORT": str(port),
            "MUSICDB_TOKEN_FILE": token_file,
            "MUSICDB_ENABLED": "true",
        }

    def test_health(self):
        status, payload = http(self.base + "/health")
        self.assertEqual(status, 200)
        self.assertTrue(payload["ok"])
        self.assertIn("counts", payload)

    def test_empty_library_reads(self):
        status, payload = http(self.base + "/genres")
        self.assertEqual(status, 200)
        self.assertEqual(payload["genres"], [])
        status, _ = http(self.base + "/stats")
        self.assertEqual(status, 200)
        status, _ = http(self.base + "/latest")
        self.assertEqual(status, 200)

    def test_post_needs_the_token(self):
        status, _ = http(self.base + "/enqueue", "POST", {"kind": "artist", "key": "test"})
        self.assertEqual(status, 403)
        status, payload = http(
            self.base + "/enqueue", "POST", {"kind": "artist", "key": "test"}, token="test-token"
        )
        self.assertEqual(status, 202, payload)


if __name__ == "__main__":
    unittest.main(verbosity=2)
