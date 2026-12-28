"""ndlb routes: Handler = HttpBase + ReadRoutes + WriteRoutes (plan 1 v2)."""

from __future__ import annotations

from ndlb.http import HttpBase
from ndlb.routes.read import ReadRoutes
from ndlb.routes.write import WriteRoutes


class Handler(HttpBase, ReadRoutes, WriteRoutes):
    """Handler = transport (HttpBase) + read routes + write routes.

    Same 59 methods and the same order they had as one class; the split is by which
    direction reaches them (S5, plan 1 v2). Gate 10 proves each name is defined once.

    MRO note (audit A1): HttpBase inherits BaseHTTPRequestHandler, so the stdlib handler sits
    BETWEEN HttpBase and the route mixins in Handler.__mro__. No baseline method is shadowed by
    it (gate 10 proves every name is defined once), but a future method named like a
    BaseHTTPRequestHandler method (do_HEAD, handle, send_error, ...) would be shadowed silently:
    if you add one, put it on HttpBase deliberately and check the MRO.
    """
