"""ndlb domain/shows.py — moved verbatim from bridge.py at S3 (plan 1 v2)."""

from __future__ import annotations

import hashlib
import json
import os
import re
import time

from ndlb.config import SHOWS_TTL, STATE_DIR, log
from ndlb.domain.mixes import all_dj_sets, mixes
from ndlb.store import _db_label, _db_load, _db_queue_refresh, _db_store


# Weekly shows worth following: label, mixlane query, episode-number pattern. A four-digit hit in
# the year range is a year, not an episode ("live at A State of Trance 2026" is a festival set),
# so year-like numbers only count when the title says "episode".
SHOW_SPECS = [
    {"key": "asot", "label": "A State of Trance", "query": "A State of Trance episode",
     "pattern": r"(?i)(?:a\s*state\s*of\s*trance|asot)\s*(?:episode\s*|#\s*)?(\d{1,4})"},
    {"key": "group-therapy", "label": "Group Therapy",
     "query": "Group Therapy Above & Beyond radio",
     "pattern": r"(?i)group\s*therapy\s*(?:episode\s*|#\s*)?(\d{1,4})"},
    {"key": "vonyc", "label": "VONYC Sessions", "query": "VONYC Sessions Paul van Dyk",
     "pattern": r"(?i)vonyc(?:\s*sessions)?\s*(?:episode\s*|#\s*)?(\d{1,4})"},
    {"key": "fyh", "label": "Find Your Harmony", "query": "Find Your Harmony Andrew Rayel",
     "pattern": r"(?i)find\s*your\s*harmony\s*(?:episode\s*|#\s*)?(\d{1,4})"},
    # no episode number on these (Yearmix is a year, Essential Mix a date): the pattern never
    # matches, so the row's date comes from `latestDate` (newest upload) instead
    {"key": "asot-yearmix", "label": "ASOT Yearmix", "query": "A State of Trance Yearmix",
     "pattern": r"(?i)(?!)"},
    {"key": "essential-mix", "label": "Essential Mix", "query": "BBC Essential Mix",
     "pattern": r"(?i)(?!)"},
]

# Shows the owner adds from the client (POST /follow), kept beside the state files. The label is
# the search text; the episode pattern is derived from the label unless the client sends one.
USER_SHOWS_PATH = os.path.join(STATE_DIR, "user_shows.json")

# Built-in shows the owner switched off from the client (POST /follow {"remove": "<key|label>"}):
# a list of keys/labels kept beside the user shows. show_specs_all() filters them out, so the
# weekly-shows list (and its worker) stops asking for them; adding the label back unhides it.
HIDDEN_SHOWS_PATH = os.path.join(STATE_DIR, "hidden_shows.json")


def hidden_show_keys() -> list[str]:
    try:
        with open(HIDDEN_SHOWS_PATH, encoding="utf-8") as fh:
            raw = json.load(fh)
    except Exception:  # noqa: BLE001 - missing or corrupt = nothing hidden
        return []
    return [str(x).strip() for x in (raw if isinstance(raw, list) else []) if str(x).strip()]


def _save_hidden_shows(keys: list[str]) -> None:
    seen: list[str] = []
    for k in keys:
        if k and k not in seen:
            seen.append(k)
    tmp = HIDDEN_SHOWS_PATH + ".tmp"
    with open(tmp, "w", encoding="utf-8") as fh:
        json.dump(seen, fh, ensure_ascii=False, indent=1)
    os.replace(tmp, HIDDEN_SHOWS_PATH)


def _builtin_for_show(value: str) -> dict | None:
    """The SHOW_SPECS entry a key or label names, or None."""
    v = (value or "").strip().lower()
    if not v:
        return None
    for s in SHOW_SPECS:
        if s["key"].lower() == v or s["label"].lower() == v:
            return s
    return None


def hidden_show_labels() -> list[str]:
    """The hidden built-in shows as labels (a key becomes its SHOW_SPECS label)."""
    out: list[str] = []
    for h in hidden_show_keys():
        spec = _builtin_for_show(h)
        out.append(spec["label"] if spec else h)
    return out


def default_show_pattern(label: str) -> str:
    """Episode-number pattern for a show we know nothing about: the label, then an optional
    'episode' / 'ep' / '#' and a number."""
    words = [re.escape(w) for w in re.split(r"\s+", label.strip()) if w]
    body = r"\s*".join(words) if words else re.escape(label.strip())
    return r"(?i)%s\s*(?:episode\s*|ep\s*|#\s*)?(\d{1,4})" % body


def _user_show_key(label: str) -> str:
    return "u-" + (re.sub(r"[^a-z0-9]+", "-", label.lower()).strip("-")[:40] or "show")


def user_show_specs() -> list[dict]:
    """The followed shows from disk, ready to merge with SHOW_SPECS."""
    try:
        with open(USER_SHOWS_PATH, encoding="utf-8") as fh:
            raw = json.load(fh)
    except Exception:  # noqa: BLE001 - missing or corrupt file = no user shows
        return []
    out: list[dict] = []
    for row in raw if isinstance(raw, list) else []:
        if not isinstance(row, dict):
            continue
        label = str(row.get("label") or "").strip()
        if not label:
            continue
        out.append({
            "key": str(row.get("key") or "").strip() or _user_show_key(label),
            "label": label,
            "query": str(row.get("query") or "").strip() or label,
            "pattern": str(row.get("pattern") or "").strip() or default_show_pattern(label),
            "user": True,
        })
    return out


def show_specs_all() -> list[dict]:
    hidden = {h.lower() for h in hidden_show_keys()}
    out: list[dict] = []
    seen: set[str] = set()
    for s in list(SHOW_SPECS) + user_show_specs():
        if s["key"].lower() in hidden or s["label"].lower() in hidden:
            continue
        lbl = s["label"].lower()
        if lbl in seen:          # never list the same show twice (built-in + a stray user row)
            continue
        seen.add(lbl)
        out.append(s)
    return out


def user_shows_payload() -> dict:
    return {"shows": [{"key": s["key"], "label": s["label"], "query": s["query"]}
                      for s in user_show_specs()],
            "hidden": hidden_show_keys()}


def user_shows_update(body: dict) -> dict:
    """POST /follow {"label": "..."[, "query", "pattern"]} adds; {"remove": "<label or key>"} removes.

    A remove that names a BUILT-IN show (SHOW_SPECS) hides it (hidden_shows.json); following that
    label again unhides it.
    """
    files = []
    for s in user_show_specs():
        files.append({"key": s["key"], "label": s["label"], "query": s["query"],
                      "pattern": s.get("pattern") or ""})
    hidden = hidden_show_keys()
    label = str((body or {}).get("label") or "").strip()
    remove = str((body or {}).get("remove") or "").strip()
    if remove:
        files = [s for s in files if s["label"].lower() != remove.lower() and s["key"] != remove]
        builtin = _builtin_for_show(remove)
        if builtin and builtin["key"] not in hidden:
            hidden.append(builtin["key"])
    if label:
        builtin = _builtin_for_show(label)
        if builtin:
            # following a built-in show back: unhide it only, no second copy in the user list
            drop = {label.lower(), builtin["key"].lower(), builtin["label"].lower()}
            hidden = [h for h in hidden if h.lower() not in drop]
        elif not any(s["label"].lower() == label.lower() for s in files):
            files.append({"key": _user_show_key(label), "label": label,
                          "query": str(body.get("query") or "").strip() or label,
                          "pattern": str(body.get("pattern") or "").strip()})
    try:
        tmp = USER_SHOWS_PATH + ".tmp"
        with open(tmp, "w", encoding="utf-8") as fh:
            json.dump(files, fh, ensure_ascii=False, indent=1)
        os.replace(tmp, USER_SHOWS_PATH)
        _save_hidden_shows(hidden)
    except Exception as exc:  # noqa: BLE001
        log.warning("follow list write failed: %s", exc)
        return {"error": "could not save the follow list", "shows": files}
    return {"ok": True, "shows": files, "hidden": hidden}


def _episode_of(spec: dict, text: str) -> int | None:
    """Episode number from a title, rejecting year-like numbers unless the title says episode."""
    m = re.search(spec["pattern"], text or "")
    if not m:
        return None
    try:
        num = int(m.group(1))
    except (TypeError, ValueError):
        return None
    if 2003 <= num <= 2035 and "episode" not in (text or "").lower():
        return None
    return num


def show_follow(force: bool = False) -> dict:
    """GET /shows — for each weekly show: the latest episode on the web and the newest you own.

    Answers the owner's ask: "episode 1214 is out, you have up to 1201". The web side is a
    mixlane search per show (latest episode number in the titles), the library side is the owned
    DJ sets' names. DB-cached 6 h; a cold call answers `pending: true` and the worker fills it.
    """
    specs = show_specs_all()
    dbkey = "v2-" + hashlib.sha1(json.dumps([s["label"] for s in specs]).encode()).hexdigest()[:8]
    label = _db_label()
    hit = _db_load("shows", dbkey)
    have = hit is not None and isinstance(hit[0], dict) and isinstance(hit[0].get("items"), list)
    if have and not force:
        age = time.time() - float(hit[1])
        if age > SHOWS_TTL:
            _db_queue_refresh("shows", dbkey, label)
        out = dict(hit[0])
        out["cached"] = True
        if age > SHOWS_TTL:
            out["refreshing"] = True
        return out
    if not have and not force:
        _db_queue_refresh("shows", dbkey, label)
        return {"items": [], "cached": False, "pending": True,
                "note": "checking the weekly shows in the background"}
    try:
        sets = all_dj_sets(limit=400).get("items") or []
    except Exception as exc:  # noqa: BLE001
        log.warning("shows: library sets unavailable: %s", exc)
        sets = []
    items = []
    for spec in specs:
        latest = None
        by_date = None
        try:
            res = mixes(spec["query"], limit=12, source="youtube")
        except Exception as exc:  # noqa: BLE001 - one dead show must not kill the list
            log.warning("shows: mixlane search for %r failed: %s", spec["label"], exc)
            res = {}
        for it in res.get("items") or []:
            when = str(it.get("uploadDate") or "")
            if when and (by_date is None or when > str(by_date.get("uploadDate") or "")):
                by_date = it
            ep = _episode_of(spec, str(it.get("title") or ""))
            if ep is None:
                continue
            if latest is None or ep > latest["episode"]:
                latest = {
                    "episode": ep,
                    "id": it.get("id"),
                    "url": it.get("url"),
                    "title": it.get("title"),
                    "uploadDate": it.get("uploadDate"),
                    "durationSec": it.get("durationSec"),
                    "views": it.get("views"),
                    "channel": it.get("channel"),
                }
        owned = None
        for m in sets:
            ep = _episode_of(spec, str(m.get("name") or ""))
            if ep is not None:
                owned = max(owned or 0, ep)
        items.append({
            "key": spec["key"],
            "label": spec["label"],
            "query": spec["query"],
            "user": bool(spec.get("user")),
            "latest": latest,
            "latestDate": (latest or {}).get("uploadDate") or (by_date or {}).get("uploadDate"),
            "latestTitle": (latest or {}).get("title") or (by_date or {}).get("title"),
            "ownedMax": owned,
            "behind": (latest["episode"] - owned) if latest and owned else None,
        })
    out = {"items": items, "cached": False, "generatedAt": int(time.time())}
    _db_store("shows", dbkey, label, out)
    return out
