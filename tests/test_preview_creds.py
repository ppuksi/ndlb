#!/usr/bin/env python3
"""The /libpreview account: NAVIDROME_PREVIEW_USER/PASS when set, else the bridge's own user.

    python3 -m unittest discover -s tests -v
"""
import sys
import unittest
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
if str(ROOT / "bridge") not in sys.path:
    sys.path.insert(0, str(ROOT / "bridge"))


class PreviewCredsTest(unittest.TestCase):
    def test_preview_creds_override_and_fallback(self):
        import ndlb.domain.preview as preview

        saved = (preview.NAVIDROME_USER, preview.NAVIDROME_PASS,
                 preview.NAVIDROME_PREVIEW_USER, preview.NAVIDROME_PREVIEW_PASS)
        try:
            preview.NAVIDROME_USER, preview.NAVIDROME_PASS = "bridgeuser", "bridgepass"
            preview.NAVIDROME_PREVIEW_USER, preview.NAVIDROME_PREVIEW_PASS = "", ""
            url = preview.library_preview_url("abc12345")["url"]
            self.assertIn("u=bridgeuser", url)
            preview.NAVIDROME_PREVIEW_USER, preview.NAVIDROME_PREVIEW_PASS = "ndlb_preview", "previewpass"
            url = preview.library_preview_url("abc12345")["url"]
            self.assertIn("u=ndlb_preview", url)
            self.assertNotIn("bridgeuser", url)
            # a half-set pair is refused loudly rather than mixed with the other account's
            # password (cassandra L2, 2026-12-28)
            for half in (("ndlb_preview", ""), ("", "previewpass")):
                preview.NAVIDROME_PREVIEW_USER, preview.NAVIDROME_PREVIEW_PASS = half
                with self.assertRaises(preview.BridgeError) as ctx:
                    preview.library_preview_url("abc12345")
                self.assertIn("must be set together", str(ctx.exception))
        finally:
            (preview.NAVIDROME_USER, preview.NAVIDROME_PASS,
             preview.NAVIDROME_PREVIEW_USER, preview.NAVIDROME_PREVIEW_PASS) = saved


if __name__ == "__main__":
    unittest.main()
