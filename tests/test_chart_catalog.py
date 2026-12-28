#!/usr/bin/env python3
"""Trim #9 (bridge side): GET /chart-catalog and the /modules capability list.

The clients used to keep their own copy of the chart list (Tempus' TL_KEYS / TL_LABELS, the
Feishin chip groups) and their own tag → chart guesses for the genre lane. `chart_catalog()` is
the bridge's answer to both: every chart in CHART_GENRES with its label and kind, the default
chart key, and the TAG_CHART_ALIASES map /genre-hub itself resolves a tag with. `modules_envelope`
now also carries the bridge-level capability list so a client can feature-detect.

    python3 -m unittest discover -s tests -v
"""
import importlib.util
import json
import os
import shutil
import sys
import tempfile
import threading
import unittest
import urllib.request
from http.server import ThreadingHTTPServer
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
BRIDGE = ROOT / "bridge" / "bridge.py"
if str(ROOT / "bridge") not in sys.path:
    sys.path.insert(0, str(ROOT / "bridge"))


def load_bridge(state_dir: str):
    os.environ.update({
        "STATE_DIR": state_dir, "BRIDGE_TOKEN": "test-token",
        "ALLOWED_ORIGINS": "http://panel.test",
        "NAVIDROME_URL": "http://127.0.0.1:9/", "NAVIDROME_USER": "u", "NAVIDROME_PASS": "p",
        "LIDARR_URL": "http://127.0.0.1:9", "LIDARR_API_KEY": "k", "MB_API": "test@example.invalid",
        "DB_ENABLED": "0", "MUSICDB_ENABLED": "0", "KIWIX_ENABLED": "0",
        "CHARTS_WARM_ENABLED": "0", "SNAPSHOT_ENABLED": "0",
    })
    spec = importlib.util.spec_from_file_location("ndlb_bridge_chartcatalog", str(BRIDGE))
    mod = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(mod)
    return mod


class ChartCatalogTests(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.state_dir = tempfile.mkdtemp(prefix="ndlb-chartcatalog-")
        cls.mod = load_bridge(cls.state_dir)
        cls.httpd = ThreadingHTTPServer(("127.0.0.1", 0), cls.mod.Handler)
        cls.port = cls.httpd.server_address[1]
        threading.Thread(target=cls.httpd.serve_forever, daemon=True).start()

    @classmethod
    def tearDownClass(cls):
        cls.httpd.shutdown()
        shutil.rmtree(cls.state_dir, ignore_errors=True)

    def get(self, path: str):
        with urllib.request.urlopen(f"http://127.0.0.1:{self.port}{path}", timeout=10) as r:
            return r.status, json.loads(r.read().decode("utf-8"))

    def test_catalog_lists_every_chart_with_label_and_kind(self):
        from ndlb.config import CHART_GENRES
        from ndlb.domain.charts import TAG_CHART_ALIASES, chart_catalog

        cat = chart_catalog()
        keys = [c["key"] for c in cat["charts"]]
        self.assertEqual(set(keys), set(CHART_GENRES))
        self.assertEqual(len(keys), len(set(keys)))
        self.assertIn(cat["default"], keys)
        for entry in cat["charts"]:
            self.assertTrue(entry["label"])
            self.assertTrue(entry["kind"])
        # the genre lane's tag map is published as-is and only points at served charts
        self.assertEqual(cat["tag_aliases"], dict(TAG_CHART_ALIASES))
        for tag, key in cat["tag_aliases"].items():
            self.assertIn(key, keys, f"alias {tag!r} points at an unknown chart {key!r}")

    def test_groups_cover_the_chart_list_once(self):
        from ndlb.config import CHART_GENRES
        from ndlb.domain.charts import chart_catalog

        groups = chart_catalog()["groups"]
        self.assertTrue(groups)
        seen = []
        for g in groups:
            self.assertTrue(g["key"])
            self.assertTrue(g["label"])
            self.assertTrue(g["items"])
            for it in g["items"]:
                self.assertTrue(it["key"])
                self.assertTrue(it["label"])
                seen.append(it["key"])
        self.assertEqual(len(seen), len(set(seen)))
        # every group entry names a served chart; the only extra key is the movers pseudo-chart
        # of the "New & Rising" group. Charts in CHART_GENRES that no group lists are deliberate:
        # the client appends them as a trailing "Bridge" group.
        self.assertEqual(set(seen) - set(CHART_GENRES), {"__movers__"})

    def test_tag_lanes_point_at_served_charts(self):
        from ndlb.config import CHART_GENRES
        from ndlb.domain.charts import chart_catalog

        lanes = chart_catalog()["tag_lanes"]
        self.assertTrue(lanes)
        for tag, lane in lanes.items():
            self.assertEqual(set(lane), {"genre", "label"}, tag)
            self.assertIn(lane["genre"], CHART_GENRES, f"tag lane {tag!r} -> {lane['genre']!r}")
            self.assertTrue(lane["label"])

    def test_route_answers_the_catalog(self):
        status, body = self.get("/chart-catalog")
        self.assertEqual(status, 200)
        self.assertIn("charts", body)
        self.assertIn("all", [c["key"] for c in body["charts"]])
        self.assertIn("trance", body["tag_aliases"])
        # pure data: no upstream call, so it is stable across calls
        _s, again = self.get("/chart-catalog")
        self.assertEqual(body, again)

    def test_modules_envelope_advertises_bridge_capabilities(self):
        from ndlb.domain.modules import modules_envelope

        env = modules_envelope()
        self.assertEqual(env["api_version"], 1)
        self.assertIn("capabilities", env)
        self.assertIn("chart-catalog", env["capabilities"])
        self.assertIn("mix-engines", env["capabilities"])
        self.assertIn("genre-hub", env["capabilities"])
        self.assertIn("modules", env)

    def test_http_modules_carries_capabilities(self):
        status, body = self.get("/modules")
        self.assertEqual(status, 200)
        self.assertIn("chart-catalog", body.get("capabilities", []))
        self.assertIn("gigs", body.get("modules", {}))


if __name__ == "__main__":
    unittest.main()
