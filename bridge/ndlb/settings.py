"""Module settings store: the values the admin page edits (state/modules.json).

The bridge reads its configuration from the environment, which is right for deployment and
awkward for tuning: changing a module's URL or timeout meant editing .env and recreating the
container. This store overlays one small JSON file on top of the config constants: a value saved
here wins, anything absent falls back to the constant, so an untouched install behaves exactly
as before.

Only the names a registry row declares in its `settings` list may be written (a typo cannot
invent a config key), and secret values are never echoed back in full.
"""

from __future__ import annotations

import json
import os
import threading
import time

import ndlb.config as config

SETTINGS_PATH = os.path.join(config.STATE_DIR, "modules.json")

_LOCK = threading.Lock()

_CACHE: dict = {"at": -1.0, "data": {}}


def path() -> str:
    return os.path.join(config.STATE_DIR, "modules.json")


def _load() -> dict:
    p = path()
    try:
        st = os.stat(p)
    except OSError:
        return {}
    with _LOCK:
        if _CACHE["at"] == st.st_mtime and isinstance(_CACHE["data"], dict):
            return _CACHE["data"]
        try:
            with open(p, encoding="utf-8") as fh:
                data = json.load(fh)
        except Exception:  # noqa: BLE001 - a broken store is an empty store, never a crash
            data = {}
        if not isinstance(data, dict):
            data = {}
        _CACHE["at"] = st.st_mtime
        _CACHE["data"] = data
        return data


def stored() -> dict:
    """Every saved override: {env name: value as text}."""
    return dict(_load())


def update(values: dict) -> dict:
    """Merge `values` (env name -> text, or None to clear) into the store and save."""
    data = dict(_load())
    for name, value in values.items():
        if value is None or (isinstance(value, str) and value.strip() == ""):
            data.pop(name, None)
        else:
            data[name] = str(value)
    p = path()
    os.makedirs(os.path.dirname(p), exist_ok=True)
    tmp = p + ".tmp"
    with open(tmp, "w", encoding="utf-8") as fh:
        json.dump(data, fh, indent=1, sort_keys=True)
    os.replace(tmp, p)
    try:
        with _LOCK:
            _CACHE["at"] = os.stat(p).st_mtime
            _CACHE["data"] = data
    except OSError:
        pass
    return data


def setting(name: str, default: str = "") -> str:
    """The effective value of one config name: the store first, else the config constant."""
    data = _load()
    if name in data and data[name] is not None:
        return str(data[name])
    val = getattr(config, name, default)
    if val is None:
        return default
    if isinstance(val, bool):
        return "1" if val else "0"
    return str(val)


def setting_float(name: str, default: float = 0.0) -> float:
    try:
        return float(setting(name, str(default)) or default)
    except (TypeError, ValueError):
        return default


def setting_bool(name: str, default: bool = False) -> bool:
    raw = setting(name, "1" if default else "0").strip().lower()
    return raw not in ("0", "false", "no", "off", "")


def mask(value: str) -> str:
    """A secret shown on the admin page: present but not readable."""
    if not value:
        return ""
    return value[:3] + "…" + value[-2:] if len(value) > 8 else "•••"


def _now() -> float:
    return time.time()
