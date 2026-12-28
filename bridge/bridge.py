"""Navidrome -> Lidarr bridge.

Exposes the artists a user starred in Navidrome as a Lidarr "Custom List"
feed. Lidarr's CustomImport expects a JSON array of objects carrying a single
MusicBrainz artist id:

    [{"MusicBrainzId": "24e1b53c-3085-4581-8472-0b0088d2508c"}, ...]

Navidrome libraries frequently carry no MusicBrainz tags at all, so artist
names are resolved to ids through Lidarr's own /artist/lookup endpoint, which
already speaks to the metadata server Lidarr will use when adding the artist.

A name several artists share is settled by the library itself: unrelated bands
sharing a name do not share a back catalogue, so the candidate whose discography
contains the albums already owned is the right one. Only a name that nothing
distinguishes is reported on /status for a human to pin in overrides.json.
"""

from __future__ import annotations

import os
import sys

# ndlb package bootstrap: this file is run as a script AND loaded by path
# (tests/test_bridge_auth.py uses spec_from_file_location), so its own directory
# must be on sys.path before the package import below.
sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))

from ndlb.app import Handler, main  # noqa: E402,F401  (Handler re-exported for the by-path load)


if __name__ == "__main__":
    main()
