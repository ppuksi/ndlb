#!/usr/bin/env python3
"""v80, bridge side: the tag page's lane, the `discover-tag` view and the vocabulary it adds.

    /usr/bin/python3 -m pytest tests -q

Three things are asserted here, each one a claim the client now depends on:

- **The lane.** The tag -> chart lane resolution moved out of `discover-tag-page.tsx` into
  `domain/charts.resolve_tag_lane` (a spec substitutes, it does not compute). The table it reads
  (`TAG_LANES`) and the three steps (exact alias, whole word, one hop through the similar genres
  by lift) are asserted against the tags the page was probed on, so a table edit that changes
  which chart a tag opens fails here instead of on the owner's screen.
- **The answer.** `/genre-hub` carries `lane` and `empty`, and fills a missing artist list from
  the MusicBrainz tag probe - the two things the page used to do with a second query.
- **The view.** `GET /views/discover-tag` says what the page drew, and the validator refuses the
  shapes it cannot render (a header without a title, read chips without a read) while accepting
  a blocks-only section (v76's over-strict rule, corrected here).
"""
import importlib.util
import os
import shutil
import sys
import tempfile
import unittest
from pathlib import Path
from unittest import mock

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
    spec = importlib.util.spec_from_file_location("ndlb_bridge_tag", str(BRIDGE))
    mod = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(mod)
    return mod


class TagLaneTests(unittest.TestCase):
    """The three steps, and the tags the page is opened with."""

    def test_exact_alias_wins(self):
        from ndlb.domain.charts import resolve_tag_lane

        self.assertEqual(resolve_tag_lane("house"), {"genre": "house", "label": "House"})
        # the tag is matched trimmed and case-folded, as the client's table lookup was
        self.assertEqual(resolve_tag_lane("  House "), {"genre": "house", "label": "House"})
        self.assertEqual(
            resolve_tag_lane("deep house"),
            {"genre": "beatport-house", "label": "Beatport House"},
        )

    def test_whole_word_rule_is_tokens_not_substrings(self):
        from ndlb.domain.charts import resolve_tag_lane

        self.assertEqual(
            resolve_tag_lane("gabber"),
            {"genre": "hardcore-com", "label": "Hardstyle.com Hardcore Top 100"},
        )
        self.assertEqual(
            resolve_tag_lane("uptempo hardcore"),
            {"genre": "hardcore-com", "label": "Hardstyle.com Hardcore Top 100"},
        )
        # "hard techno" is its own lane: the hardcore family must not catch it
        self.assertEqual(
            resolve_tag_lane("hard techno"),
            {"genre": "beatport-hard-techno", "label": "Beatport Hard Techno"},
        )
        self.assertEqual(
            resolve_tag_lane("rawstyle"),
            {"genre": "hardstyle-com", "label": "Hardstyle.com Top 100"},
        )
        # a word that only *contains* a lane word resolves to nothing
        self.assertIsNone(resolve_tag_lane("hardcoreish"))

    def test_one_hop_through_the_best_lift(self):
        from ndlb.domain.charts import resolve_tag_lane

        similar = [
            {"tag": "tech house", "lift": 2},
            {"tag": "house", "lift": 9},
        ]
        self.assertEqual(
            resolve_tag_lane("hardgroove", similar),
            {"genre": "house", "label": "House", "via": "house"},
        )
        # a similar genre with no lane is skipped, not borrowed
        self.assertEqual(
            resolve_tag_lane("hardgroove", [{"tag": "obscure", "lift": 50}, {"tag": "techno", "lift": 1}]),
            {"genre": "beatport-techno", "label": "Beatport Techno", "via": "techno"},
        )
        # the hop is ONE hop: a similar genre of a similar genre is not consulted
        self.assertIsNone(resolve_tag_lane("hardgroove", [{"tag": "obscure", "lift": 5}]))

    def test_no_lane_is_none(self):
        from ndlb.domain.charts import resolve_tag_lane

        self.assertIsNone(resolve_tag_lane(""))
        self.assertIsNone(resolve_tag_lane("something nobody charts"))


class DiscoverTagViewTests(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.state_dir = tempfile.mkdtemp(prefix="ndlb-tag-")
        cls.mod = load_bridge(cls.state_dir)

    @classmethod
    def tearDownClass(cls):
        shutil.rmtree(cls.state_dir, ignore_errors=True)

    def test_the_view_names_one_read_and_the_page_shape(self):
        from ndlb.domain.views import DISCOVER_TAG

        self.assertEqual(DISCOVER_TAG["view"], "discover-tag")
        self.assertEqual(DISCOVER_TAG["read"]["endpoint"], "genre-hub")
        self.assertEqual(DISCOVER_TAG["read"]["params"]["tag"], {"from": "url:tag"})
        self.assertEqual(
            [block["kind"] for block in DISCOVER_TAG["blocks"]],
            ["header", "section", "section", "section", "section", "section", "note"],
        )
        header = DISCOVER_TAG["blocks"][0]
        self.assertEqual(header["title"], {"from": "url:tag"})
        self.assertEqual(header["sub"]["fmt"], "laneHeading")

    def test_the_top_tracks_section_reads_the_lane_not_the_tag(self):
        from ndlb.domain.views import DISCOVER_TAG

        section = DISCOVER_TAG["blocks"][1]
        self.assertEqual(section["when"], {"from": "data:genre-hub.lane.genre", "notEquals": ""})
        self.assertEqual(section["data"]["endpoint"], "tag-charts")
        self.assertEqual(section["data"]["params"]["genre"], {"from": "data:genre-hub.lane.genre"})
        self.assertEqual(section["data"]["params"]["limit"], 15)
        self.assertEqual(section["row"], "track")
        self.assertTrue(section["remixes"])

    def test_the_strips_are_guarded_on_their_own_length(self):
        from ndlb.domain.views import DISCOVER_TAG

        guards = [block.get("when", {}).get("from") for block in DISCOVER_TAG["blocks"][1:6]]
        self.assertEqual(
            guards,
            [
                "data:genre-hub.lane.genre",
                "data:genre-hub.has.artists",
                "data:genre-hub.has.similar",
                "data:genre-hub.has.new",
                "data:genre-hub.has.movers",
            ],
        )
        # each guard is a true/false the bridge always answers, so a strip cannot be drawn
        # before the hub has answered (a `.length` guard would pass on `undefined`)
        self.assertEqual(
            [block["when"]["equals"] for block in DISCOVER_TAG["blocks"][2:6]],
            ["true", "true", "true", "true"],
        )
        releases = DISCOVER_TAG["blocks"][4]
        self.assertEqual(releases["row"], "release")
        self.assertFalse(releases["columns"])

    def test_the_chip_strips_read_the_hub(self):
        from ndlb.domain.views import DISCOVER_TAG

        artists = DISCOVER_TAG["blocks"][2]["blocks"][0]
        similar = DISCOVER_TAG["blocks"][3]["blocks"][0]
        self.assertEqual(artists["source"], "read")
        self.assertEqual(artists["data"]["params"]["pick"], "artists")
        self.assertEqual(similar["data"]["params"]["pick"], "similar-genres")
        self.assertEqual(artists["data"]["endpoint"], "genre-hub")

    def test_the_retry_bumps_a_param_the_read_keys_on(self):
        from ndlb.domain.views import DISCOVER_TAG

        note = DISCOVER_TAG["blocks"][-1]
        self.assertEqual(note["kind"], "note")
        self.assertEqual(note["retryParam"], "tagRefresh")
        self.assertEqual(note["when"], {"from": "data:genre-hub.empty", "equals": "true"})
        # every hub read the page makes carries the tick, so one bump refetches all of them
        self.assertEqual(
            DISCOVER_TAG["read"]["params"]["refreshTick"], {"from": "param:tagRefresh"}
        )


class ValidatorTests(unittest.TestCase):
    def setUp(self):
        self.state_dir = tempfile.mkdtemp(prefix="ndlb-tag-val-")
        self.mod = load_bridge(self.state_dir)

    def tearDown(self):
        shutil.rmtree(self.state_dir, ignore_errors=True)

    def test_header_needs_a_title(self):
        from ndlb.domain.views import DISCOVER_TAG, validate

        spec = {"version": 1, "view": "x", "blocks": [{"kind": "header", "sub": "x"}]}
        self.assertIn("blocks[0]:header: header without a title", validate(spec))
        self.assertEqual(validate(DISCOVER_TAG), [])

    def test_read_chips_need_a_read(self):
        from ndlb.domain.views import validate

        spec = {
            "version": 1,
            "view": "x",
            "blocks": [{"kind": "chips", "source": "read"}],
        }
        self.assertIn("blocks[0]:chips: chips without data", validate(spec))

    def test_unknown_chips_source_is_refused(self):
        from ndlb.domain.views import validate

        spec = {
            "version": 1,
            "view": "x",
            "blocks": [{"kind": "chips", "source": "genre-hub", "param": "tag"}],
        }
        self.assertTrue(
            any("unknown chips source" in problem for problem in validate(spec)), validate(spec)
        )

    def test_a_blocks_only_section_is_legal(self):
        from ndlb.domain.views import validate

        spec = {
            "version": 1,
            "view": "x",
            "blocks": [
                {
                    "kind": "section",
                    "title": "Artists in house",
                    "blocks": [
                        {
                            "kind": "chips",
                            "source": "read",
                            "data": {"endpoint": "genre-hub", "params": {"tag": "house"}},
                        }
                    ],
                }
            ],
        }
        self.assertEqual(validate(spec), [])

    def test_data_without_a_row_is_still_refused(self):
        from ndlb.domain.views import validate

        spec = {
            "version": 1,
            "view": "x",
            "blocks": [{"kind": "section", "title": "x", "data": {"endpoint": "charts"}}],
        }
        self.assertIn("blocks[0]:section: a section with data needs a row", validate(spec))


class GenreHubAnswerTests(unittest.TestCase):
    """`/genre-hub` now answers the lane, the emptiness and a filled artist list."""

    @classmethod
    def setUpClass(cls):
        cls.state_dir = tempfile.mkdtemp(prefix="ndlb-tag-hub-")
        cls.mod = load_bridge(cls.state_dir)
        import ndlb.routes.read as read_mod

        cls.read_mod = read_mod

    @classmethod
    def tearDownClass(cls):
        shutil.rmtree(cls.state_dir, ignore_errors=True)

    def hub(self, md, tag="hardgroove", similar=None):
        """Run `_genre_hub` against a fake musicdb answer and return what it responded with."""
        answer = dict(md or {})
        if similar is not None:
            answer["similar_genres"] = similar
        captured = {}

        def respond(payload, status=200):
            captured["payload"] = payload
            captured["status"] = status

        with mock.patch.object(self.read_mod, "_musicdb_discovery_get", return_value=answer), \
             mock.patch.object(self.read_mod, "_movers", return_value={"enough": False}), \
             mock.patch.object(self.read_mod, "genre", return_value={"artists": [{"name": "A", "mbid": "m1"}]}):
            handler = type("H", (), {"_respond": staticmethod(respond)})()
            self.read_mod.ReadRoutes._genre_hub(handler, {"tag": [tag]})
        return captured["payload"]

    def test_lane_and_empty_are_answered(self):
        payload = self.hub({"similar_genres": [{"tag": "house", "lift": 4}]})
        self.assertEqual(payload["lane"], {"genre": "house", "label": "House", "via": "house"})
        self.assertFalse(payload["empty"])
        self.assertEqual(
            payload["has"], {"artists": True, "similar": True, "new": False, "movers": False}
        )

    def test_every_strip_is_a_list_and_has_names_it(self):
        payload = self.hub({})
        for key in ("artists", "similar_genres", "new"):
            self.assertIsInstance(payload[key], list, key)
        self.assertIsInstance(payload["hot"]["movers"], list)
        self.assertEqual(
            payload["has"], {"artists": True, "similar": False, "new": False, "movers": False}
        )

    def test_a_tag_with_nothing_is_empty(self):
        payload = self.hub({"similar_genres": []}, tag="nothing charts this")
        self.assertNotIn("lane", payload)
        self.assertFalse(payload["empty"])  # the probe fallback filled an artist
        payload = self.hub({"similar_genres": []}, tag="nothing charts this")
        self.assertEqual(payload["artists"], [{"name": "A", "mbid": "m1"}])

    def test_empty_is_true_when_the_probe_answers_nothing_either(self):
        captured = {}

        def respond(payload, status=200):
            captured["payload"] = payload

        with mock.patch.object(self.read_mod, "_musicdb_discovery_get", return_value={"similar_genres": []}), \
             mock.patch.object(self.read_mod, "_movers", return_value={"enough": False}), \
             mock.patch.object(self.read_mod, "genre", return_value={"artists": []}):
            handler = type("H", (), {"_respond": staticmethod(respond)})()
            self.read_mod.ReadRoutes._genre_hub(handler, {"tag": ["nobody knows this"]})
        self.assertTrue(captured["payload"]["empty"])
        self.assertNotIn("lane", captured["payload"])

    def test_the_hub_answer_prefers_musicdb_artists(self):
        payload = self.hub({"artists": [{"name": "MD", "mbid": "z"}], "similar_genres": []})
        self.assertEqual(payload["artists"], [{"name": "MD", "mbid": "z"}])


if __name__ == "__main__":
    unittest.main()
