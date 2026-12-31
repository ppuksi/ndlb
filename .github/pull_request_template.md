**What this changes**

**Why** (the failure you saw, or the surface you are adding)

**Component** bridge / musicdb / gigs / docs

**Checklist**
- [ ] `python3 -m unittest discover -s tests` passes locally
- [ ] every new route and env name is named in `docs/` (API-PRACTICES class G)
- [ ] a test covers the behaviour changed (offline, stdlib only)
- [ ] no private data: no LAN addresses, hostnames, personal paths, tokens or keys
- [ ] one thing per PR
