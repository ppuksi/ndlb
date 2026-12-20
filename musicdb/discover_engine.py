#!/usr/bin/env python3
"""discover_engine — exploratory artist similarity for musicdb (pure stdlib).

Vera `docs/vera-discovery-engine-20261219.md` §2 + §3 implemented as one pure module:
tag-IDF cosine, rank-normalised graph, era/country context, renormalised combined
score with evidence shrink, popularity cut + novelty/ownership/diversity factors,
Efraimidis-Spirakis day-salted sampling, tiers and reason strings.

Single entry point:
    similar_for(seed_mbid, mode='balanced', limit=12, nonce=0,
                day='YYYY-MM-DD', exclude_owned=False, conn=...)

`conn` is a sqlite3 connection (musicdb's db()) OR an offline fixture dict with
table-shaped lists: {"artist": [...], "artist_alias": [...], "artist_tag": [...],
"artist_edge": [...], "release_group": [...], "owned_artist": [...], ...}.
No HTTP, no MusicBrainz, no imports from musicdb_server: unit-testable offline.
"""
import hashlib
import hmac
import json
import math
import re
import time
from collections import defaultdict
from datetime import datetime, timezone

# --- ALL tunable constants in ONE place ------------------------------------------------------
CONST = {
    "w_tag": 0.30, "w_graph": 0.45, "w_ctx": 0.25,
    "genre_factor": 0.5,
    "dz_denom": 19.0, "lb_denom": 24.0, "lb_factor": 0.75,
    "ctx_era": 0.40, "ctx_country": 0.20, "ctx_type": 0.10,
    "ctx_label": 0.20, "ctx_rel": 0.10, "era_tau": 8.0,
    "deep_cut_min_s": 0.40, "min_share_tags": 1,
    "hmac_salt": "musicdb-discovery-20261219",
}
MODES = {
    # alpha: pop penalty; cut: None | 'seed' | 'half_seed'; u: unowned bonus;
    # tau: sampling temperature; delta: diversity; cluster_max; min_s; two_hop; bottom bonus
    "conservative": {"alpha": 0.20, "cut": None, "u": 1.10, "tau": 2.0, "delta": 0.6,
                     "cluster_max": 3, "min_s": 0.50, "two_hop": False, "bottom": 1.0},
    "balanced": {"alpha": 0.45, "cut": "seed", "u": 1.25, "tau": 1.0, "delta": 0.5,
                 "cluster_max": 2, "min_s": 0.15, "two_hop": False, "bottom": 1.0},
    "adventurous": {"alpha": 0.80, "cut": "half_seed", "u": 1.50, "tau": 0.6, "delta": 0.4,
                    "cluster_max": 1, "min_s": 0.08, "two_hop": True, "bottom": 1.2},
    # internal: full S ranking for the nightly `similar` precompute (no cut, no exploration)
    "precompute": {"alpha": 0.0, "cut": None, "u": 1.0, "tau": 1.0, "delta": 0.0,
                   "cluster_max": 1000, "min_s": 0.0, "two_hop": False, "bottom": 1.0},
}


def norm_name(s):
    return re.sub(r"[^a-z0-9]+", " ", str(s or "").lower()).strip()


def fmt_fans(n):
    try:
        n = int(n or 0)
    except (TypeError, ValueError):
        return ""
    if n >= 1_000_000:
        return f"{n / 1_000_000:.1f}M".replace(".0M", "M")
    if n >= 1000:
        return f"{n / 1000:.1f}k".replace(".0k", "k")
    return str(n)


def _year(s):
    try:
        return int(str(s or "")[:4])
    except (TypeError, ValueError):
        return None


def _json_list(raw):
    try:
        out = json.loads(raw or "[]")
    except (TypeError, ValueError):
        return []
    return out if isinstance(out, list) else []


# --- data loading: sqlite3 connection OR fixture dict ----------------------------------------
def _rows(src, table, sql):
    if isinstance(src, dict):
        return [dict(r) for r in src.get(table) or []]
    try:
        return [dict(r) for r in src.execute(sql)]
    except Exception:  # noqa: BLE001 - optional v3 tables may be absent
        return []


_STORE_CACHE = {}
STORE_TTL = 15.0


def _load(src):
    """sqlite3 connection -> cached in-memory store (15 s); fixture dict -> always fresh."""
    if not isinstance(src, dict):
        hit = _STORE_CACHE.get(id(src))
        if hit and time.time() - hit[0] < STORE_TTL:
            return hit[1]
    store = _build_store(src)
    if not isinstance(src, dict):
        _STORE_CACHE[id(src)] = (time.time(), store)
    return store


def _build_store(src):
    artists, aliases, name_to_mbid = {}, defaultdict(set), {}
    for r in _rows(src, "artist", "SELECT * FROM artist"):
        mbid = str(r.get("mbid") or "").lower()
        if not mbid:
            continue
        tags = {}
        for t in _json_list(r.get("tags")):
            if isinstance(t, dict) and t.get("tag"):
                tags[str(t["tag"]).lower()] = max(1, int(t.get("count") or 1))
            elif isinstance(t, str):
                tags[t.lower()] = 1
        genres = [str(g).lower() for g in _json_list(r.get("genres")) if g]
        artists[mbid] = {"mbid": mbid, "name": r.get("name") or "", "type": r.get("type") or "",
                         "country": r.get("country") or "", "area": r.get("area") or "",
                         "begin": r.get("begin_date") or "", "tags": tags, "genres": genres,
                         "popularity": r.get("popularity")}
        aliases[mbid].add(norm_name(r.get("name")))
        name_to_mbid.setdefault(norm_name(r.get("name")), mbid)
    for r in _rows(src, "artist_alias", "SELECT mbid,alias FROM artist_alias"):
        mbid, nm = str(r.get("mbid") or "").lower(), norm_name(r.get("alias"))
        if mbid and nm:
            aliases[mbid].add(nm)
            name_to_mbid.setdefault(nm, mbid)
    for r in _rows(src, "artist_tag", "SELECT mbid,tag,count FROM artist_tag"):
        mbid = str(r.get("mbid") or "").lower()
        if mbid in artists and r.get("tag"):
            artists[mbid]["tags"].setdefault(str(r["tag"]).lower(), max(1, int(r.get("count") or 1)))

    edges = []
    for r in _rows(src, "artist_edge", "SELECT * FROM artist_edge"):
        edges.append({"a": str(r.get("a_mbid") or "").lower(),
                      "b": str(r.get("b_mbid") or "").lower(),
                      "b_name": r.get("b_name") or "", "b_nb_fan": r.get("b_nb_fan"),
                      "kind": r.get("kind") or "", "rank": int(r.get("rank") or 0),
                      "weight": r.get("weight"), "meta": r.get("meta") or "",
                      "fetched_at": r.get("fetched_at")})

    rgs = defaultdict(list)
    for r in _rows(src, "release_group", "SELECT * FROM release_group"):
        if r.get("artist_mbid"):
            rgs[str(r["artist_mbid"]).lower()].append(r)
    labels = defaultdict(set)
    for r in _rows(src, "release_label", "SELECT rg_mbid,label FROM release_label"):
        if r.get("rg_mbid") and r.get("label"):
            labels[str(r["rg_mbid"]).lower()].add(str(r["label"]).lower())

    owned, owned_names = {}, {}
    for r in _rows(src, "owned_artist", "SELECT * FROM owned_artist"):
        e = {"id": r.get("navidrome_id"), "name": r.get("name") or "",
             "albumCount": int(r.get("album_count") or 0)}
        mbid = str(r.get("mbid") or "").lower()
        if mbid:
            owned[mbid] = e
        nm = norm_name(e["name"])
        if nm and (nm not in owned_names or e["albumCount"] > owned_names[nm]["albumCount"]):
            owned_names[nm] = e
    return {"artists": artists, "aliases": aliases, "name_to_mbid": name_to_mbid,
            "edges": edges, "rgs": rgs, "labels": labels,
            "owned": owned, "owned_names": owned_names}


# --- vectors, context, era ------------------------------------------------------------------
def _artist_terms(a):
    out = {}
    for t, c in a.get("tags", {}).items():
        out[t] = (max(1, int(c)), False)
    for g in a.get("genres", []):
        if g not in out:
            out[g] = (1, True)
    return out


def _tag_idf(store):
    N = sum(1 for a in store["artists"].values() if _artist_terms(a))
    df = defaultdict(int)
    for a in store["artists"].values():
        for t in _artist_terms(a):
            df[t] += 1
    return {t: math.log((N + 1) / (d + 1)) + 1 for t, d in df.items()}, N


def _tag_vec(a, idf):
    vec = {}
    for t, (count, genre) in _artist_terms(a).items():
        w = (1 + math.log(max(1, count))) * idf.get(t, 1.0)
        vec[t] = w * (CONST["genre_factor"] if genre else 1.0)
    return vec


def _cosine(v1, v2):
    if not v1 or not v2:
        return 0.0, []
    shared = set(v1) & set(v2)
    dot = sum(v1[t] * v2[t] for t in shared)
    n1 = math.sqrt(sum(w * w for w in v1.values()))
    n2 = math.sqrt(sum(w * w for w in v2.values()))
    return (dot / (n1 * n2) if n1 and n2 else 0.0), sorted(shared)


def _era(store, mbid):
    rows = store["rgs"].get(mbid) or []
    years = [_year(r.get("first_release")) for r in rows
             if (r.get("type") or "album") == "album" and _year(r.get("first_release"))]
    if years:
        years.sort()
        return float(years[len(years) // 2])
    years = [_year(r.get("first_release")) for r in rows if _year(r.get("first_release"))]
    if years:
        return sum(years) / len(years)
    a = store["artists"].get(mbid) or {}
    return float(_year(a.get("begin")) or 0) or None


def _label_set(store, mbid):
    out = set()
    for r in store["rgs"].get(mbid) or []:
        out |= store["labels"].get(str(r.get("mbid") or "").lower(), set())
    return out


def _ctx(store, seed, c):
    """(score, available) — renormalised over the components that exist (Vera §2.1)."""
    a, b = store["artists"].get(seed), store["artists"].get(c)
    if not (a and b):
        return 0.0, False
    num, den = 0.0, 0.0
    ea, eb = _era(store, seed), _era(store, c)
    if ea and eb:
        num += CONST["ctx_era"] * math.exp(-abs(ea - eb) / CONST["era_tau"])
        den += CONST["ctx_era"]
    if (a.get("country") or "") and (b.get("country") or ""):
        num += CONST["ctx_country"] * (1.0 if a["country"] == b["country"] else 0.0)
        den += CONST["ctx_country"]
    if (a.get("type") or "") and (b.get("type") or ""):
        num += CONST["ctx_type"] * (1.0 if a["type"] == b["type"] else 0.0)
        den += CONST["ctx_type"]
    if store["labels"]:
        la, lb = _label_set(store, seed), _label_set(store, c)
        if la and lb:
            num += CONST["ctx_label"] * len(la & lb) / len(la | lb)
            den += CONST["ctx_label"]
    if den <= 0:
        return 0.0, False
    return num / den, True


# --- candidate pool --------------------------------------------------------------------------
def _key(b_mbid, b_name, store):
    if b_mbid and b_mbid in store["artists"]:
        return b_mbid
    nm = norm_name(b_name)
    return store["name_to_mbid"].get(nm) or ("nm:" + nm if nm else "")


def _fans_of(store, key, edge_fans=None):
    a = store["artists"].get(key) or {}
    return a.get("popularity") or edge_fans or None


def _pool(store, seed, two_hop):
    """Union of Deezer/LB edges (both directions), tag neighbours, optional 2-hop. Never N^2."""
    dz, lb, fans, names, kinds = defaultdict(dict), defaultdict(dict), {}, {}, defaultdict(set)
    self_alias = []
    for e in store["edges"]:
        a, b = e["a"], e["b"]
        if not a:
            continue
        k = _key(b, e["b_name"], store)
        if not k:
            continue
        if k == a:  # a related row that resolves back to the seed (e.g. NWYR is W&W's alias)
            if e["b_name"] and norm_name(e["b_name"]) != norm_name(
                    (store["artists"].get(a) or {}).get("name")):
                self_alias.append(e["b_name"])
            continue
        if e["b_name"]:
            names.setdefault(k, e["b_name"])
        if e["b_nb_fan"]:
            fans.setdefault(k, int(e["b_nb_fan"]))
        if e["kind"] == "deezer_related":
            dz[a][k] = min(e["rank"], dz[a].get(k, 10 ** 6))
            kinds[k].add("deezer_related")
        elif e["kind"] == "listenbrainz":
            lb[a][k] = min(e["rank"], lb[a].get(k, 10 ** 6))
            kinds[k].add("listenbrainz")
        elif e["kind"] == "tag_neighbour":
            kinds[k].add("tag_neighbour")
    seed_a = store["artists"].get(seed) or {}
    seed_terms = set(_artist_terms(seed_a))
    tagc = {}
    if seed_terms:
        for mbid, a in store["artists"].items():
            if mbid == seed:
                continue
            shared = seed_terms & set(_artist_terms(a))
            if shared:
                tagc[mbid] = len(shared)
        for mbid in sorted(tagc, key=lambda m: (-tagc[m], m))[:200]:
            kinds[mbid].add("tag_neighbour")
            names.setdefault(mbid, store["artists"][mbid]["name"])
            fans.setdefault(mbid, store["artists"][mbid].get("popularity"))
    out = set(kinds) | set(dz.get(seed, {})) | set(lb.get(seed, {}))
    # reverse edges (c's circle contains seed) also count as graph adjacency
    for e in store["edges"]:
        if e["a"] and e["a"] != seed and e["kind"] in ("deezer_related", "listenbrainz"):
            if e["b"] == seed or _key(e["b"], e["b_name"], store) == seed:
                k = e["a"]
                out.add(k)
                names.setdefault(k, store["artists"].get(k, {}).get("name") or k)
                kinds[k].add("reverse")
    if two_hop:
        for mid in list(dz.get(seed, {}))[:8]:
            for k, rank in list(dz.get(mid, {}))[:4]:
                if k not in out:
                    out.add(k)
                    names.setdefault(k, store["artists"].get(k, {}).get("name") or k)
                    fans.setdefault(k, None)
                    kinds[k].add("hop2")
    return {"keys": out, "dz": dz, "lb": lb, "fans": fans, "names": names, "kinds": kinds,
            "tagc": tagc, "self_alias": self_alias}


def _graph_score(pool, seed, k):
    sd = max(1 - (pool["dz"].get(seed, {}).get(k, 99) - 1) / CONST["dz_denom"],
             1 - (pool["dz"].get(k, {}).get(seed, 99) - 1) / CONST["dz_denom"], 0.0)
    sl = 1 - (pool["lb"].get(seed, {}).get(k, 99) - 1) / CONST["lb_denom"]
    sl = max(0.0, sl)
    return max(sd, CONST["lb_factor"] * sl), sd


def _p90(vals):
    if not vals:
        return None
    v = sorted(vals)
    pos = 0.9 * (len(v) - 1)
    lo, hi = int(pos), min(int(pos) + 1, len(v) - 1)
    return v[lo] + (v[hi] - v[lo]) * (pos - lo)


def _u(day, seed, nonce, k):
    msg = f"{day}|{seed}|{nonce}|{k}".encode()
    digest = hmac.new(CONST["hmac_salt"].encode(), msg, hashlib.sha256).digest()
    return (int.from_bytes(digest[:8], "big") + 1) / (2 ** 64 + 1)


def _recent_release(store, mbid, now):
    for r in store["rgs"].get(mbid) or []:
        y = _year(r.get("first_release"))
        if y and y >= now.year - 1:
            return True
    return False


def _owned_info(store, key, name):
    return store["owned"].get(key) or store["owned_names"].get(norm_name(name))


def _cluster(kinds, k, shared_tags):
    ks = kinds.get(k, set())
    if "hop2" in ks:
        return "hop2"
    if not (ks & {"deezer_related", "listenbrainz", "reverse"}):
        return "tag:" + (shared_tags[0] if shared_tags else "none")
    return "graph"


# --- the one public function -----------------------------------------------------------------
def similar_for(seed_mbid, mode="balanced", limit=12, nonce=0, day=None,
                exclude_owned=False, conn=None):
    """Return the /similar payload for a seed. `conn`: sqlite3 connection or fixture dict."""
    mode = mode if mode in MODES else "balanced"
    p = MODES[mode]
    limit = max(1, min(int(limit or 12), 50))
    nonce = int(nonce or 0)
    day = day or datetime.now(timezone.utc).strftime("%Y-%m-%d")
    store = _load(conn if conn is not None else {})
    seed = str(seed_mbid or "").lower()
    a = store["artists"].get(seed) or {}
    seed_name = a.get("name") or ""
    idf, _N = _tag_idf(store)
    v1 = _tag_vec(a, idf)
    pool = _pool(store, seed, p["two_hop"])
    now = datetime.now(timezone.utc)
    seed_fans = a.get("popularity") or pool["fans"].get(seed)
    alias_names = store["aliases"].get(seed, set())
    self_alias = list(pool["self_alias"])
    excluded_above = 0
    known_fans = [int(v) for v in pool["fans"].values() if v]
    p90 = _p90(known_fans)

    # hard cut ceiling (Vera §3.3 / §8.3 measured at the seed's own fan count; §3.2's
    # 1.5x and p90(pool) are upper bounds, never a licence to return the obvious top-10)
    cut = None
    if seed_fans and p["cut"]:
        cut = min(1.5 * int(seed_fans), p90 or 1.5 * int(seed_fans))
        if p["cut"] == "seed":
            cut = min(cut, int(seed_fans))
        elif p["cut"] == "half_seed":
            cut = min(cut, 0.5 * int(seed_fans))
    bottom_q = _p90(known_fans)  # placeholder replaced below
    if known_fans:
        v = sorted(known_fans)
        bottom_q = v[int(0.25 * (len(v) - 1))]

    rows = []
    for k in pool["keys"]:
        if not k or k == seed:
            continue
        name = pool["names"].get(k) or (store["artists"].get(k) or {}).get("name") or k
        nm = norm_name(name)
        if nm in alias_names or norm_name(seed_name) == nm:
            self_alias.append(name)
            continue
        cand = store["artists"].get(k) or {}
        v2 = _tag_vec(cand, idf) if cand else {}
        s_tag, shared = _cosine(v1, v2)
        s_graph, s_dz = _graph_score(pool, seed, k)
        s_ctx, ctx_ok = _ctx(store, seed, k)
        a_tag = bool(v1 and v2 and shared)
        a_graph = bool(s_graph > 0 and (pool["dz"].get(seed) or pool["lb"].get(seed)))
        a_ctx = ctx_ok
        den = CONST["w_tag"] * a_tag + CONST["w_graph"] * a_graph + CONST["w_ctx"] * a_ctx
        if den <= 0:
            continue
        s_raw = (CONST["w_tag"] * s_tag * a_tag + CONST["w_graph"] * s_graph * a_graph
                 + CONST["w_ctx"] * s_ctx * a_ctx) / den
        n_ev = int(a_tag) + int(a_graph) + int(a_ctx)
        conf = n_ev / (n_ev + 1) if n_ev else 0.0
        s = s_raw * conf                      # evidence shrink (Vera §2.1)
        if p["min_s"] and s_raw < p["min_s"]:
            continue
        fans = cand.get("popularity") or pool["fans"].get(k)
        if fans is not None:
            fans = int(fans)
        if cut is not None and fans is not None and fans > cut:
            excluded_above += 1
            continue
        owned_row = _owned_info(store, k, name)
        if exclude_owned and owned_row:
            continue
        # F_pop
        if seed_fans and fans:
            ratio = math.log10(1000 + fans) / math.log10(1000 + int(seed_fans))
            f_pop = min(1.6, max(0.25, ratio ** (-p["alpha"])))
        else:
            f_pop = 1.0
        f_novel = 1.15 if _recent_release(store, k, now) else 1.0
        f_own = 1.0 if owned_row else p["u"]
        f_bottom = p["bottom"] if (fans is not None and fans <= bottom_q) else 1.0
        rank_score = s * f_pop * f_novel * f_own * f_bottom
        kinds = pool["kinds"].get(k, set())
        rows.append({
            "key": k, "mbid": "" if k.startswith("nm:") else k, "name": name,
            "score": round(s, 4), "scoreRaw": s_raw, "confidence": round(conf, 4),
            "sTag": round(s_tag, 4), "sGraph": round(s_graph, 4), "sCtx": round(s_ctx, 4),
            "tags": shared, "fans": fans, "owned": bool(owned_row),
            "artistId": (owned_row or {}).get("id"),
            "albumCount": (owned_row or {}).get("albumCount", 0),
            "albumCountInDb": len([r for r in store["rgs"].get(k, [])
                                   if (r.get("type") or "album") == "album"]),
            "newRelease": _recent_release(store, k, now),
            "rankScore": rank_score, "kinds": kinds, "nEv": n_ev,
            "cluster": _cluster(pool["kinds"], k, shared),
            "components": {"tag": round(s_tag, 4), "graph": round(s_graph, 4),
                           "era": round(s_ctx, 4), "tags_shared": shared,
                           "pop": round(f_pop, 4), "novel": f_novel, "own": f_own,
                           "bottom": f_bottom, "evidence": n_ev, "rankScore": round(rank_score, 4),
                           "seed_name": seed_name, "mode": mode},
        })

    # Efraimidis-Spirakis: key = u^(1/w), w = RankScore^(1/tau); day+seed+nonce salted
    for r in rows:
        w = max(1e-6, r["rankScore"]) ** (1.0 / p["tau"])
        r["esKey"] = _u(day, seed, nonce, r["key"]) ** (1.0 / w)
    order = sorted(rows, key=lambda r: -r["esKey"])

    # diversity + cluster cap applied greedily over the stable ES order
    picked, cluster_count = [], defaultdict(int)
    for r in order:
        if len(picked) >= limit:
            break
        div = 1.0
        for q in picked:
            j = 0.0
            t1, t2 = set(r["tags"]), set(q["tags"])
            if t1 or t2:
                j = len(t1 & t2) / len(t1 | t2)
            adj = 1.0 if (r["key"] in (pool["dz"].get(q["key"]) or {}) or
                          q["key"] in (pool["dz"].get(r["key"]) or {})) else 0.0
            div = min(div, 1 - p["delta"] * max(j, adj))
        if picked and div < 0.5:
            continue
        r["fDiv"] = round(div, 4)
        c = r["cluster"]
        if c != "graph" and cluster_count[c] >= p["cluster_max"]:
            continue
        cluster_count[c] += 1
        picked.append(r)
    for r in order:  # fill up if diversity rejected too many (never starve the rail)
        if len(picked) >= limit:
            break
        if r not in picked:
            r.setdefault("fDiv", 1.0)
            picked.append(r)

    # tiers: close (first 3 by S), adjacent (next 3), deep_cut (unowned + bottom fans + S>=thr)
    by_s = sorted(picked, key=lambda r: -r["score"])
    rank_by_s = {r["key"]: i for i, r in enumerate(by_s)}
    sources = []
    if any("deezer_related" in r["kinds"] for r in picked):
        sources.append("deezer_related")
    if any(r["sTag"] > 0 for r in picked):
        sources.append("musicbrainz_tags")
    if any(r["sCtx"] > 0 for r in picked):
        sources.append("release_era")
    if any("listenbrainz" in r["kinds"] for r in picked):
        sources.append("listenbrainz")
    items = []
    for r in picked:
        i = rank_by_s[r["key"]]
        if i < 3:
            tier = "close"
        elif i < 6:
            tier = "adjacent"
        elif (not r["owned"] and r["fans"] is not None and r["fans"] <= bottom_q
              and r["scoreRaw"] >= CONST["deep_cut_min_s"]):
            tier = "deep_cut"
        else:
            tier = "adjacent"
        bits = []
        if r["tags"]:
            bits.append(f"shares {len(r['tags'])} tag{'s' if len(r['tags']) != 1 else ''} · "
                        + ", ".join(r["tags"][:3]))
        if r["sGraph"] > 0:
            bits.append(f"also in {seed_name}'s Deezer circle" if seed_name else "in the graph circle")
        if r["fans"] is not None:
            bits.append(f"{fmt_fans(r['fans'])} listeners")
        bits.append("in your library" if r["owned"] else "not in your library")
        kind = ("tags+graph" if r["tags"] and r["sGraph"] > 0 else
                "tags" if r["tags"] else "graph" if r["sGraph"] > 0 else "context")
        items.append({
            "mbid": r["mbid"] or None, "name": r["name"], "score": r["score"],
            "confidence": r["confidence"], "tier": tier,
            "reason": {"kind": kind, "tags": r["tags"], "text": " · ".join(bits)},
            "owned": r["owned"], "artistId": r["artistId"], "albumCount": r["albumCount"],
            "nbFan": r["fans"], "albumCountInDb": r["albumCountInDb"],
            "newRelease": r["newRelease"],
            "_components": r["components"], "_key": r["key"], "_fDiv": r["fDiv"],
        })
    return {"artist": {"mbid": seed, "name": seed_name}, "mode": mode,
            "generatedAt": int(time.time()), "pending": not bool(items),
            "items": items, "excluded": {"above_seed": excluded_above,
                                         "self_alias": self_alias},
            "sources": sources or ["none"],
            "_seedFans": seed_fans, "_poolSize": len(pool["keys"]),
            "_cut": cut, "_day": day, "_nonce": nonce}
