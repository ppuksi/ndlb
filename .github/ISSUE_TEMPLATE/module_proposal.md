---
name: Module proposal
about: A new module under modules/ (a service the bridge fronts or calls)
labels: module
---

**Module name and id**

**What it does** (one paragraph, the same text the module page will show)

**Why it should be a module** (its own service, its own state, its own cadence)

**Proxied lane or backend service**
- [ ] proxied under a prefix (`/name/*`) — the bridge forwards verbatim
- [ ] backend service the bridge calls itself (like musicdb)

**Checklist** (see CONTRIBUTING.md, "Reviewing a contributed module")
- [ ] `MODULE_CATALOG` entry: id, name, group, description, folder, port, service flag
- [ ] `MODULES` / `SERVICES` row with its `settings` list (env, label, kind, help)
- [ ] `/health` inside the 2 s probe budget; `/modules` carries liveness only
- [ ] runs standalone: own container + compose profile, own state volume, env-only config
- [ ] bridge works untouched when the module's URL is empty
- [ ] `modules/<name>/README.md` (HTTP API, env table, state/reset) + README/SERVICES rows
- [ ] offline test (start it like tests/test_services.py) and the conformance contract for a lane
- [ ] no secrets, no write-gate bypass, nothing that needs credentials the user cannot get
