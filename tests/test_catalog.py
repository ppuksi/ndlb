#!/usr/bin/env python3
"""The module catalog: every module the project ships is described, wired or not.

Run with the rest:  python3 -m unittest discover -s tests
"""
import sys
import unittest
from pathlib import Path

BRIDGE = Path(__file__).resolve().parents[1] / "bridge"
if str(BRIDGE) not in sys.path:
    sys.path.insert(0, str(BRIDGE))


def _ndlb():
    """Imported lazily: unittest discover imports every test module up front, and pulling
    ndlb.config in at collection time would freeze its env for test_bridge_auth's in-process
    bridge (it loads the bridge with its own STATE_DIR)."""
    from ndlb import registry
    from ndlb.domain.admin import admin_state
    return registry, admin_state


class ModuleCatalogTest(unittest.TestCase):
    def test_every_catalog_entry_is_described(self):
        registry, _ = _ndlb()
        for c in registry.MODULE_CATALOG:
            self.assertTrue(c.get("id"))
            self.assertTrue(c.get("name"))
            self.assertGreater(len(c.get("description") or ""), 20, c.get("id"))
            self.assertTrue((c.get("folder") or "").startswith("modules/"), c.get("id"))

    def test_wired_modules_carry_catalog_metadata(self):
        registry, _ = _ndlb()
        rows = {r["id"]: r for r in registry.catalog()}
        for mod_id in list(registry.MODULES) + list(registry.SERVICES):
            self.assertIn(mod_id, rows)
            row = rows[mod_id]
            self.assertTrue(row["wired"])
            self.assertTrue(row["name"])
            self.assertTrue(row["description"])
            self.assertTrue(row["folder"])
        self.assertIn("gigs", rows)
        self.assertIn("musicdb", rows)

    def test_unwired_catalog_entry_is_listed_but_not_installable(self):
        registry, admin_state = _ndlb()
        fake = {"id": "_probe", "name": "Probe", "group": "lab", "service": True,
                "folder": "modules/probe", "port": 8699,
                "description": "A module that exists in the repo only."}
        registry.MODULE_CATALOG.append(fake)
        try:
            row = {r["id"]: r for r in registry.catalog()}["_probe"]
            self.assertFalse(row["wired"])
            self.assertEqual(row["settings"], [])
            self.assertEqual(row["folder"], "modules/probe")
            st = {m["id"]: m for m in admin_state()["modules"]}["_probe"]
            self.assertFalse(st["wired"])
            self.assertFalse(st["installed"])
            self.assertFalse(st["available"])
        finally:
            registry.MODULE_CATALOG.pop()


if __name__ == "__main__":
    unittest.main()
