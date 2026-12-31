#!/usr/bin/env python3
"""v69 spec renderer, bridge side: GET /views/<name> and the vocabulary it is written in.

    python3 -m unittest discover -s tests -v

The assertions the v69 brief named, plus the two that make a typo fail here instead of rendering a
hole on the owner's desktop:

- every view answers
- an unknown view is a 404 (the client's fallback trigger, and the rollback mechanism)
- every `kind` a spec names is a known archetype
- every endpoint a spec names maps to a route this bridge actually serves
- every shipped spec validates (`views.validate`), including unknown formatter / widget / row
- the served JSON is stable and carries the version the client checks
"""
import importlib.util
import json
import os
import re
import shutil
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
READ = ROOT / "bridge" / "ndlb" / "routes" / "read.py"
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
    spec = importlib.util.spec_from_file_location("ndlb_bridge_views", str(BRIDGE))
    mod = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(mod)
    return mod


def served_get_paths() -> set:
    """The GET paths the dispatch chain actually answers (read from read.py, not restated)."""
    text = READ.read_text()
    paths = set(re.findall(r'path == "([^"]+)"', text))
    paths |= set(re.findall(r'path\.startswith\("([^"]+)"\)', text))
    return paths


class ViewSpecTests(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.state_dir = tempfile.mkdtemp(prefix="ndlb-views-")
        cls.mod = load_bridge(cls.state_dir)
        cls.httpd = ThreadingHTTPServer(("127.0.0.1", 0), cls.mod.Handler)
        cls.port = cls.httpd.server_address[1]
        threading.Thread(target=cls.httpd.serve_forever, daemon=True).start()

    @classmethod
    def tearDownClass(cls):
        cls.httpd.shutdown()
        shutil.rmtree(cls.state_dir, ignore_errors=True)

    def get(self, path: str):
        try:
            with urllib.request.urlopen(f"http://127.0.0.1:{self.port}{path}", timeout=10) as r:
                return r.status, json.loads(r.read().decode("utf-8"))
        except urllib.error.HTTPError as exc:
            return exc.code, json.loads(exc.read().decode("utf-8") or "{}")

    # 1 — every view answers
    def test_every_view_answers_over_http(self):
        from ndlb.domain.views import VIEWS

        self.assertTrue(VIEWS, "no views are served")
        for name in VIEWS:
            status, body = self.get(f"/views/{name}")
            self.assertEqual(status, 200, f"/views/{name} -> {status}")
            self.assertEqual(body["view"], name)
            self.assertEqual(body["version"], 1)

    # 2 — an unknown view is a 404 (the client's fallback trigger)
    def test_unknown_view_is_404(self):
        for path in ("/views/nope", "/views/", "/views/charts/extra"):
            status, body = self.get(path)
            self.assertEqual(status, 404, path)
            self.assertEqual(body["error"], "unknown_view")

    # 3 — every kind a spec names is a known archetype
    def test_every_block_kind_is_known(self):
        from ndlb.domain.views import BLOCK_KINDS, VIEWS

        for name, spec in VIEWS.items():
            stack = list(spec["blocks"])
            while stack:
                block = stack.pop()
                self.assertIn(block["kind"], BLOCK_KINDS, f"{name}: {block['kind']}")
                stack.extend(block.get("blocks") or [])

    # 4 — every endpoint a spec names maps to a route this bridge serves
    def test_every_endpoint_exists_in_the_route_table(self):
        from ndlb.domain.views import ENDPOINT_PATHS, VIEWS

        served = served_get_paths()
        self.assertIn("/charts", served)
        for name, spec in VIEWS.items():
            for block in spec["blocks"]:
                endpoint = (block.get("data") or {}).get("endpoint")
                if not endpoint:
                    continue
                path = ENDPOINT_PATHS[endpoint]
                self.assertIn(path, served, f"{name}: endpoint {endpoint} -> {path} not routed")

    # 5 — every shipped spec validates against the closed vocabulary
    def test_every_shipped_spec_validates(self):
        from ndlb.domain.views import VIEWS, validate

        for name, spec in VIEWS.items():
            self.assertEqual(validate(spec), [], f"{name} does not validate")

    # 6 — the validator actually rejects the things it claims to
    def test_validator_rejects_a_bad_spec(self):
        import copy

        from ndlb.domain.views import CHARTS, validate

        def broken(mutate):
            spec = copy.deepcopy(CHARTS)
            mutate(spec)
            return validate(spec)

        self.assertTrue(broken(lambda s: s["blocks"][0].update(kind="fancy")))
        self.assertTrue(broken(lambda s: s.update(version=99)))
        self.assertTrue(broken(lambda s: s["blocks"].append(
            {"kind": "section", "title": "x", "data": {"endpoint": "/not-a-route"}, "row": "track"})))
        self.assertTrue(broken(lambda s: s["blocks"].append(
            {"kind": "component", "name": "notAWidget"})))
        self.assertTrue(broken(lambda s: s["blocks"].append(
            {"kind": "section", "title": {"fmt": "nope", "of": "x"},
             "data": {"endpoint": "charts", "params": {}}, "row": "track"})))
        self.assertTrue(broken(lambda s: s["blocks"].append(
            {"kind": "section", "title": "x", "data": {"endpoint": "charts"}, "row": "bogus"})))
        # a good spec validates
        self.assertEqual(validate(CHARTS), [])

    # 7 — the index advertises the vocabulary and the views
    def test_index_carries_the_vocabulary(self):
        from ndlb.domain.views import BLOCK_KINDS, VIEWS, views_index

        status, body = self.get("/views")
        self.assertEqual(status, 200)
        self.assertEqual(sorted(body["views"]), sorted(VIEWS))
        self.assertEqual(body["vocabulary"]["blocks"], list(BLOCK_KINDS))
        self.assertIn("charts", body["vocabulary"]["endpoints"])

    # 8 — the answer is pure data (stable across calls, no upstream)
    def test_answer_is_stable(self):
        _s, first = self.get("/views/charts")
        _s, again = self.get("/views/charts")
        self.assertEqual(first, again)

    # 9 — /modules advertises the capability
    def test_modules_carries_the_views_capability(self):
        _status, body = self.get("/modules")
        self.assertIn("views", body["capabilities"])

    # 10 — a chips block's declared default label is the catalog's own label
    # (the client puts it in the section title before the catalog arrives; if the catalogue ever
    # renames the default chart, this test fails instead of the title going quietly stale)
    def test_chips_default_label_matches_the_catalog(self):
        from ndlb.domain.charts import chart_catalog
        from ndlb.domain.views import VIEWS

        for name, spec in VIEWS.items():
            for block in spec["blocks"]:
                if block.get("kind") != "chips" or "defaultLabel" not in block:
                    continue
                catalog = chart_catalog()
                labels = {
                    item["key"]: item["label"]
                    for group in catalog["groups"]
                    for item in group["items"]
                }
                self.assertEqual(
                    block["defaultLabel"],
                    labels.get(block["default"]),
                    f"{name}: defaultLabel for {block['default']!r} is not the catalog label",
                )


    # 11 — the album view names the three kinds the album page needs, in order
    def test_album_view_uses_the_detail_archetypes(self):
        from ndlb.domain.views import ALBUM

        self.assertEqual(
            [block["kind"] for block in ALBUM["blocks"]],
            ["detailHeader", "tracklist", "cardGrid"],
        )

    # 12 — every widget the album header hands a slot to is a declared widget
    def test_album_header_slots_are_declared_widgets(self):
        from ndlb.domain.views import ALBUM, WIDGETS

        header = ALBUM["blocks"][0]
        for key in ("nav", "actions", "extra"):
            self.assertIn(key, header, f"the album header lost its {key} slot")
            self.assertIn(header[key]["name"], WIDGETS)

    # 13 — the album view's reads are the two the page always made, keyed by the route param
    def test_album_view_reads_album_and_similar_albums_from_the_route_param(self):
        from ndlb.domain.views import ALBUM, ENDPOINT_PATHS

        by_endpoint: dict[str, list] = {}
        for block in ALBUM["blocks"]:
            by_endpoint.setdefault(block["data"]["endpoint"], []).append(block["data"])
        self.assertEqual(sorted(by_endpoint), ["album", "similar-albums"])
        for data in by_endpoint["album"]:
            self.assertEqual(data["params"]["rgMbid"], {"from": "param:rgMbid"})
        self.assertEqual(by_endpoint["similar-albums"][0]["params"]["limit"], 8)
        self.assertEqual(ENDPOINT_PATHS["album"], "/release-group")
        self.assertEqual(ENDPOINT_PATHS["similar-albums"], "/similar-albums")

    # 14 — the validator rejects an unknown widget in a detailHeader slot and a header without data
    def test_validator_rejects_a_broken_header(self):
        import copy

        from ndlb.domain.views import ALBUM, validate

        spec = copy.deepcopy(ALBUM)
        spec["blocks"][0]["actions"]["name"] = "notAWidget"
        self.assertTrue(validate(spec))

        spec = copy.deepcopy(ALBUM)
        del spec["blocks"][0]["data"]
        self.assertTrue(validate(spec))

        spec = copy.deepcopy(ALBUM)
        spec["blocks"][1]["data"]["endpoint"] = "/not-a-route"
        self.assertTrue(validate(spec))

        self.assertEqual(validate(ALBUM), [])

    # 15 — the artist view: one page read, the group containers, and every state-bearing slot named
    def test_artist_view_uses_the_reused_archetypes(self):
        from ndlb.domain.views import ARTIST, GROUP_LAYOUTS, WIDGETS

        # the page read is the /artist one, keyed by the two route params the page has
        self.assertEqual(ARTIST["read"]["endpoint"], "artist")
        self.assertEqual(ARTIST["read"]["params"]["id"], {"from": "param:artistId"})
        self.assertEqual(ARTIST["read"]["params"]["mbid"], {"from": "param:mbid"})
        self.assertEqual(ARTIST["read"]["params"]["refreshTick"], {"from": "param:artistRefresh"})

        kinds = [block["kind"] for block in ARTIST["blocks"]]
        # no new kind beyond `group`; the header, the grids and the songs are v74's archetypes
        self.assertEqual(kinds, ["component", "detailHeader", "note", "component", "note",
                                 "cardGrid", "group", "group"])

        layouts = [b["layout"] for b in ARTIST["blocks"] if b["kind"] == "group"]
        self.assertEqual(layouts, list(GROUP_LAYOUTS))

        # every widget the page references is on the allowlist
        stack = list(ARTIST["blocks"])
        while stack:
            block = stack.pop()
            stack.extend(block.get("blocks") or [])
            for key in ("actions", "extra", "nav"):
                if key in block:
                    self.assertIn(block[key]["name"], WIDGETS, key)
            if block["kind"] == "component":
                self.assertIn(block["name"], WIDGETS)

        # the two grids are the same /artist read, told apart by the subset param
        grids = [b for b in ARTIST["blocks"] if b["kind"] == "cardGrid"]
        grids += [b for b in ARTIST["blocks"][6]["blocks"] if b["kind"] == "cardGrid"]
        self.assertEqual(sorted(g["data"]["params"]["subset"] for g in grids), ["missing", "owned"])

    # 16 — the artist view's show/hide is one resolved value, never an expression
    def test_artist_view_conditions_are_single_data_references(self):
        from ndlb.domain.views import ARTIST

        whens = [block["when"] for block in ARTIST["blocks"]]
        for when in whens:
            self.assertNotIn("param", when, "the artist page decides on the bridge's answer")
            self.assertTrue(when["from"].startswith("data:"), when)
            self.assertEqual(set(when), {"from", "equals"} if when.get("equals") else
                             {"from", "notEquals"})
        self.assertEqual(whens[0], {"from": "data:artist.resolved", "equals": "false"})

    # 17 — the validator rejects a condition that is both a param and a data read, and a bad group
    def test_validator_rejects_a_broken_artist_spec(self):
        import copy

        from ndlb.domain.views import ARTIST, validate

        spec = copy.deepcopy(ARTIST)
        spec["blocks"][1]["when"] = {"param": "x", "from": "data:artist.resolved",
                                     "equals": "true"}
        self.assertTrue(validate(spec))

        spec = copy.deepcopy(ARTIST)
        spec["blocks"][1]["when"] = {"equals": "true"}
        self.assertTrue(validate(spec))

        spec = copy.deepcopy(ARTIST)
        spec["blocks"][6]["layout"] = "three-up"
        self.assertTrue(validate(spec))

        spec = copy.deepcopy(ARTIST)
        spec["read"]["endpoint"] = "/artist"
        self.assertTrue(validate(spec))

        self.assertEqual(validate(ARTIST), [])

    # 18 — the artist view answers over HTTP with the version the client checks
    def test_artist_view_is_served(self):
        status, body = self.get("/views/artist")
        self.assertEqual(status, 200)
        self.assertEqual(body["view"], "artist")
        self.assertEqual(body["version"], 1)
        self.assertEqual(body["read"]["endpoint"], "artist")

    # 19 — the Discover view (v84): tab strip + when-conditions + urlParams, all widgets declared
    def test_discover_view_is_tabs_and_widgets(self):
        from ndlb.domain.views import DISCOVER, validate, WIDGETS

        names = [block["name"] for block in DISCOVER["blocks"] if block["kind"] == "component"]
        self.assertEqual(names, ["discoverTabs", "freshDiscoveries", "recentAdded",
                                 "discoverBoard", "discoverSongs"])
        for name in names:
            self.assertIn(name, WIDGETS)
        self.assertEqual(DISCOVER["urlParams"], ["tab"])
        fresh, latest, board, songs = DISCOVER["blocks"][1:]
        self.assertEqual(fresh["when"], {"param": "tab", "equals": "fresh"})
        self.assertEqual(latest["when"], {"param": "tab", "equals": "latest"})
        self.assertEqual(board["when"], {"param": "tab", "in": ["", "discover"]})
        self.assertEqual(songs["when"], {"param": "tab", "in": ["", "discover"]})
        self.assertEqual(validate(DISCOVER), [])

    def test_validator_rejects_bad_url_params(self):
        import copy

        from ndlb.domain.views import DISCOVER, validate

        spec = copy.deepcopy(DISCOVER)
        spec["urlParams"] = "tab"
        self.assertTrue(validate(spec))
        spec = copy.deepcopy(DISCOVER)
        spec["urlParams"] = ["tab", ""]
        self.assertTrue(validate(spec))
        spec = copy.deepcopy(DISCOVER)
        del spec["urlParams"]
        self.assertEqual(validate(spec), [])

    def test_discover_view_is_served(self):
        status, body = self.get("/views/discover")
        self.assertEqual(status, 200)
        self.assertEqual(body["view"], "discover")
        self.assertEqual(body["urlParams"], ["tab"])


if __name__ == "__main__":
    unittest.main()
