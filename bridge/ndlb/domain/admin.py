"""The admin page's data: every module with its live status and its settings.

Read-only view over `ndlb.registry.catalog()` plus the same probe the /modules envelope uses, and
the saved overrides from `ndlb.settings`. The page renders from this and posts edits back to
POST /admin/settings, so adding a module to the registry is all it takes for it to appear here.
"""

from __future__ import annotations

import time

from ndlb import settings
from ndlb.domain import modules as mod
from ndlb.registry import MODULES, catalog


def _setting_rows(row: dict) -> list[dict]:
    """The module's settings with their current value (secrets never echoed in full)."""
    out = []
    saved = settings.stored()
    for spec in row.get("settings") or []:
        env = spec["env"]
        value = settings.setting(env, spec.get("default", ""))
        kind = spec.get("kind", "text")
        out.append({
            "env": env,
            "label": spec.get("label") or env,
            "kind": kind,
            "help": spec.get("help") or "",
            "placeholder": spec.get("placeholder") or "",
            "required": bool(spec.get("required")),
            "default": spec.get("default") or "",
            "stored": env in saved,
            "set": bool(value),
            "value": settings.mask(value) if kind == "secret" else value,
        })
    return out


def admin_state() -> dict:
    """{modules: [...]} — the whole picture the admin page draws."""
    now = time.time()
    out = []
    for row in catalog():
        proxied = row["id"] in MODULES
        wired = bool(row.get("wired", True))
        base = mod._upstream_base(row) if (wired and row.get("upstream")) else ""
        configured = bool(base)
        ok, ms, detail = mod.probe(row) if configured else (False, 0, "")
        out.append({
            "id": row["id"],
            "name": row.get("name") or row["id"],
            "group": row.get("group") or "",
            "proxied": proxied,
            "wired": wired,
            "folder": row.get("folder") or "",
            "port": row.get("port"),
            "prefix": row.get("prefix") or "",
            "contract": row.get("contract"),
            "capabilities": list(row.get("capabilities") or []),
            "description": row.get("description") or "",
            "installed": configured,
            "configured": configured,
            "available": bool(ok),
            "probeMs": ms,
            "detail": detail,
            "settings": _setting_rows(row),
        })
    return {"generatedAt": int(now), "count": len(out),
            "installed": sum(1 for m in out if m["installed"]), "modules": out}


def save_module_settings(module_id: str, values: dict) -> dict:
    """Validate and store one module's settings; returns {saved: [...], module: <state row>}."""
    from ndlb.registry import module_row
    row = module_row(module_id)
    if row is None:
        raise KeyError(module_id)
    allowed = {s["env"] for s in (row.get("settings") or [])}
    unknown = sorted(k for k in values if k not in allowed)
    if unknown:
        raise ValueError("unknown setting(s) for %s: %s" % (module_id, ", ".join(unknown)))
    settings.update(values)
    state = admin_state()
    mine = next((m for m in state["modules"] if m["id"] == module_id), None)
    return {"saved": sorted(k for k, v in values.items() if v not in (None, "")),
            "cleared": sorted(k for k, v in values.items() if v in (None, "")),
            "module": mine}
