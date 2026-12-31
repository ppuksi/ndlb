# Contributing

Thanks for wanting to help. This repo holds the bridge and its modules. The clients are separate
repos: [feishin-ndlb](https://github.com/ppuksi/feishin-ndlb) (desktop) and
[tempus-ndlb](https://github.com/ppuksi/tempus-ndlb) (Android) — a client change belongs there.

## Before you write code

- Read the README (Layout, Install) and `docs/ARCHITECTURE.md` (source layout, pacing, caches).
- Adding a module or a data source? `docs/MODULES.md` and `docs/FETCHERS.md` are the contracts;
  `docs/FETCHERS-OPTIONAL.md` is for the external page fetchers.
- Run the tests: `python3 -m unittest discover -s tests`. Standard library only, offline, a few
  seconds. They pass on `main` and they must pass on your branch.

## What a good change looks like

- **Follow the existing shape.** A new read is a route in `bridge/ndlb/routes/read.py` plus a
  payload builder in `ndlb/domain/`; a new module is one `MODULES`/`SERVICES` row plus a
  `MODULE_CATALOG` entry; a new source is a parse function plus a job. If your change needs edits
  in five files to add one view, say so in the PR — that is worth fixing first.
- **Docs and tests must be true.** Every route and every env name you add is named somewhere in
  `docs/` (the README route list or the doc that owns the feature), and the claim must match the
  code (`docs/API-PRACTICES.md`, class G). That is a review gate, not a suggestion.
- **No private data anywhere** — no LAN addresses, hostnames, personal paths, tokens or keys in
  code, comments, docs, tests or commit messages. New env names default to empty.
- **One thing per PR.** Describe the failure you saw, the fix, and the test that proves it.

## Reviewing a contributed module

A module (`modules/<name>/`) is reviewed against the same contract the two shipped modules
follow. A PR that adds one should tick these:

1. **Catalog entry** in `bridge/ndlb/registry.py` — `MODULE_CATALOG`: `id`, `name`, `group`,
   `description`, `folder`, default `port`, and `service: true` if the bridge calls it as a
   backend (like `musicdb`) or `false` if the bridge proxies it under a prefix (like `gigs`).
2. **Wiring row** — `MODULES` (proxied lane: `prefix`, `upstream`, `timeout`, `health`,
   `capabilities`, `contract`) or `SERVICES` (backend service), plus its `settings` list with
   `label`, `kind` (url | number | bool | secret) and `help`. The module page and `/modules` read
   only this row, so nothing else may be needed to configure it.
3. **Health** — a `/health` route that answers inside the 2 s probe budget; `/modules` carries
   liveness only (configured, available, last probe ms), never an upstream payload.
4. **Runs standalone** — its own container in `docker-compose.yml` behind a compose profile, its
   own state volume, configuration from env only, and no import from the bridge's code.
5. **The bridge keeps working without it** — an empty URL means the module is off: no route
   breaks, no worker blocks, no crash on startup.
6. **Docs** — `modules/<name>/README.md` with the HTTP API, the env table and state/reset;
   `docs/SERVICES.md` and the README layout table get a row; a contract change also updates
   `docs/MODULES.md`.
7. **Tests** — an offline test that starts the module (see `tests/test_services.py`) plus, for a
   proxied lane, the shared module contract (`tests/test_modules_conformance.py`).
8. **No secrets, no bypasses** — the bridge's write gate stays the only write gate; nothing
   proxies an anonymous admin surface; no credentials the user cannot obtain.

What is deliberately **not** accepted into the repo: site scrapers that break the target's terms
of service, or fetchers that need a logged-in browser or phone. Those are the operator's own
`docs/FETCHERS-OPTIONAL.md` services — the repo ships the contract and the parsers only.

## Issues and pull requests

Use the templates in `.github/ISSUE_TEMPLATE/` (bug, feature, module proposal). In a bug report
name the component (bridge / musicdb / gigs / one of the clients), the version or commit, what you
ran, what you expected and what the log says. Strip tokens, LAN addresses and hostnames from any
output you paste.

## Licence

Contributions to this repo are MIT, same as `LICENSE`. The clients are GPL-3.0 forks of their
upstream projects — their own rules apply there.
