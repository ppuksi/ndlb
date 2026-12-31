---
name: Bug report
about: Something is broken or does the wrong thing
labels: bug
---

**Component**
bridge / musicdb / gigs / other (which client repo)

**Version or commit**
(the bridge: `git rev-parse --short HEAD`, or what `/status` reports)

**What you ran / what happened**
<!-- the request or the click, the answer you got -->

**What you expected**

**Logs**
<!-- `docker compose logs bridge --tail 50` — strip tokens, LAN addresses and hostnames -->

**Anything else**
<!-- health of the module: `curl -s localhost:8687/admin/state` or localhost:8691/health -->
