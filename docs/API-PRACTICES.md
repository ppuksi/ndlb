# Bridge API practices (v2)

42 rules. v2 amends A2 and A7 after an independent audit of the bridge against v1 (the audit
argued the loopback bind default is right and per-route tokens on every read are not), and
adds A9, D8 and D9 from the gaps that audit found.

A checklist for a single-user LAN bridge of ndlb's class: an HTTP service in front of a
library (Navidrome), a request manager (Lidarr), a cache (musicdb) and optional fetchers.
Written for two readers: the people reviewing this repo, and the auditor grading `bridge.py`
against it. Every rule is normative and testable. IDs are stable: cite them in findings.

Subject of the audit: `bridge/bridge.py` at the frozen sha, plus `docker-compose.yml`,
`.env.example`, `README.md`, `docs/ARCHITECTURE.md`.

Classes: **A** auth and exposure, **B** input and errors, **C** responses and caching,
**D** upstream and resilience, **E** side effects, **F** operations, **G** docs and tests.

## A. Authentication and exposure

**A1** MUST fail closed at boot. If `BRIDGE_TOKEN` is empty and no origin allowlist is set,
the process must refuse to start (non-zero exit, one line naming the variable).
Why: a token documented as required but optional in code ships open by default.
Check: trace module load and `main()`; is there any branch that serves with no auth configured?

**A2** MUST authenticate every route that returns credential material (`/libpreview` returns a
Navidrome credential URL). Reads of library contents (`/missing`, `/history`, `/recent`,
`/artist`) MAY stay open without a token when (a) the bind defaults to loopback with an
explicit LAN opt-in (A7) and (b) CORS never answers an unlisted origin (A5); the docs MUST
name which reads are open and why. Check: list the open GETs, name the control that keeps
them private, and verify a caller without a token from a non-loopback address cannot get
credential material.

**A3** Token comparison MUST be constant-time, sent in a header (`X-NDLB-Token`), never in a
query string, and never echoed in a response or a log line.

**A4** MUST NOT treat a loopback peer address as authenticated unless the deployment makes
loopback unreachable from untrusted callers. A reverse proxy on the same host makes every
internet caller look like `127.0.0.1`; Docker's published port makes every LAN caller arrive
from the bridge network's gateway address. If a loopback bypass exists it must be named in
`docs/ARCHITECTURE.md` together with its precondition.
Check: is there a `client in ("127.0.0.1", "::1")` branch, and does the doc warn about a
fronting proxy?

**A5** CORS: MUST NOT send `Access-Control-Allow-Origin: *` from an API that carries private
data. With the wildcard, any page the user visits can read every open GET on this port.
Emit `Access-Control-Allow-Origin` only for an origin on an explicit allowlist, or not at all
on non-browser routes. Never combine a wildcard with the token header name advertised in
`Access-Control-Allow-Headers`.

**A6** A browser POST must be accepted only with an `Origin` on the allowlist; a preflight
(`OPTIONS`) must not approve origins the allowlist does not name. A bare 204 whose headers
carry `*` approves every origin.
Check: read `do_OPTIONS` and the headers `_send()` adds.

**A7** Bindings: the process bind is configurable (`LISTEN_HOST`) and `127.0.0.1` by default;
the compose publish is `127.0.0.1:<port>:<port>` by default (a `BIND_ADDR` variable, loopback
in `.env.example`) with the LAN opt-in stated where people install. Docker's published ports
bypass the host firewall, so "LAN only" is a claim the defaults have to make true.
Check: the host argument of `ThreadingHTTPServer(...)`, compose `ports:` strings, the README
claim, and that the container sets `LISTEN_HOST=0.0.0.0` inside (publishing to container
loopback reaches nothing).

**A8** Secrets MUST never reach a log line, an error string or a URL that gets logged:
`BRIDGE_TOKEN`, `NAVIDROME_PASS`, `LIDARR_API_KEY`, `MB_API`, fetcher/lane tokens, or
`Authorization` headers. Log at most presence (`token_present=True`).

**A9** MUST NOT build a URL it returns, or a redirect target, from the request's `Host` or
`X-Forwarded-Host` header: the caller's header would steer the host the server names. Use
the configured base URL. (An update-check URL for a userscript is the one accepted exception,
and only when no configured public URL exists.)

## B. Input validation and errors

**B1** Every handler validates its required parameters and answers `400` with
`{"error": "..."}` naming the missing parameter before touching any upstream.

**B2** Numeric inputs are clamped to a documented range; a non-numeric value falls back to
the documented default rather than raising.

**B3** Request bodies are size-capped before being read; a negative or non-numeric
`Content-Length` is rejected with `400`/`413` (a negative read blocks the thread).

**B4** POST bodies must be JSON with `Content-Type: application/json`; anything else is
refused with `415`, which is what stops a "simple" cross-origin form POST that never gets a
preflight.

**B5** Every unhandled exception becomes a JSON error with a 5xx status; no dropped connection
and no default HTML error page.

**B6** Client-visible error strings carry no upstream URL with a credential, no stack, no
inner hostname; detail belongs in the server log.

**B7** Unknown path -> `404` JSON; a side-effecting path requested with GET -> `405` JSON.

**B8** Identifiers (MusicBrainz id, job id, chart genre, artist id) are validated by shape or
against an allowlist before use, and a rejection names the allowed set.

## C. Responses, caching and honesty about state

**C1** `Content-Type: application/json` on every JSON answer, errors included.

**C2** A read that may be answered from a queue MUST say so: `pending: true` (an empty list is
then "not ready", never "no results"). A client must be able to tell the two apart.
Check: every place an empty list can be returned while a fill is queued or has failed.

**C3** A refresh that fails serves the cached answer with a note instead of failing the route;
a cold miss answers `pending` rather than `5xx` for the slower background fills.

**C4** Cache keys include every query input that changes the answer; `refresh=1` bypasses the
store on every route that documents it.

**C5** Payloads are additive: existing keys and types stay stable, new keys are allowed, and
the contract doc (`docs/DISCOVER-CONTRACT.md`) marks optional keys optional.

**C6** Time-dependent payloads carry their timestamp (`generatedAt`/`at`) so a client can
judge staleness on its own.

**C7** Outbound upstream objects are filtered through an explicit allowlist, never passed
through wholesale (candidate lists carry peer usernames, tracklane jobs carry paths).

## D. Upstream calls, pacing and resilience

**D1** Every upstream call has a timeout; no request thread waits without a bound.

**D2** No lock is held across a network call; shared state is mutated under short locks only.

**D3** Concurrency is bounded (a small worker pool or a paced single worker); no per-request
unbounded fan-out.

**D4** Pacing defaults are kept for rate-limited upstreams (MusicBrainz, Deezer, iTunes,
Discogs); any queue has a maximum length and a defined drop policy.

**D5** Single-flight: two identical refreshes for the same key do not double-fetch.

**D6** One dead optional service (fetcher, tracklane, mixlane, musicdb) degrades that feature
only; the rest of the API keeps answering.

**D7** Cost rules: a paid upstream (OpenAny, browserfetch) is reached only from an explicit user
action or a bounded background loop, never from a GET a stranger can repeat.

**D8** No request thread may wait on an upstream for minutes. Long jobs answer at once with a
job id (or `pending: true`) and are polled; a blocking `wait` parameter is capped to seconds.

**D9** Expensive unauthenticated reads (chart, search, remix, discovery routes) carry a
per-client rate limit, so a repeat caller cannot spend the shared upstream quota.

## E. Side effects

**E1** Every state-changing action is POST-only and token-guarded; the same path on GET is 405.

**E2** Duplicate submissions are idempotent within a window: the same album requested twice
yields one Lidarr entry (or reports the existing one); the same track fetched twice returns
the live job instead of starting a second download.

**E3** A download/request triggered by POST is attributable: the log line names what was
requested and by which caller class, without secrets.

## F. Operations and observability

**F1** One boot line states the effective security mode: bind host:port, token set yes/no,
origin allowlist size. No secrets.

**F2** `/status` and `/db-status` answer health without leaking secrets, credentials in URLs
or internal hostnames.

**F3** Handler keep-alive has an idle timeout (a pinned thread per idle connection is a cheap
denial of service on a small box).

## G. Docs and tests must be true

**G1** Every README/compose claim about auth, ports and "LAN only" matches the code defaults.

**G2** Tests assert each auth rule: refuse to boot without a token; a tokenless GET that
returns credential material is 403; a disallowed `Origin` POST is 403; the CORS header is not `*`.

**G3** `docs/ARCHITECTURE.md`'s config table matches the constants the code actually reads.
