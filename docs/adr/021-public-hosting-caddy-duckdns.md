# ADR-021: Public hosting through Caddy on the processing VM, at a free DuckDNS name

- **Status:** Accepted
- **Date:** 2026-12-13

## Context

The product (Pulse, map, journeys, rankings, status, Data Explorer) was private, reached through `make tunnel`. The plan always said "public later, free only" (Day 12 scope change, 2026-11-26). Going public needs four things:

1. a name;
2. HTTPS, so the Explorer's sign-in cookie can be `Secure` and passwords never cross the network in clear;
3. protection of a 2-OCPU VM that also runs the pipeline;
4. a correct client address for the sign-in limit (ADR-019).

The API already answers in milliseconds for warm pages and 0.02-0.5 s for most cold ones (F48).

## Decision

1. **Name:** `railstream-gb.duckdns.org`, a free DuckDNS subdomain (the user's choice). The VM's public IP is fixed for the instance's life, so the record is set once and needs no updater or token on the VM.
2. **Caddy** (`caddy:2.10-alpine`, 128 MB, profile `public`, `make public`) is the only public entry point.
   - It gets and renews Let's Encrypt certificates on its own and redirects HTTP to HTTPS. It adds security headers (HSTS, nosniff, `X-Frame-Options: DENY`, referrer policy) and limits request bodies to 64 KB.
   - Certificates live in volume `caddy-data`, so restarts do not hit Let's Encrypt's rate limits.
   - It keeps no access log: client addresses are personal data and nothing needs them.
3. **The API stays private:** it is published on `127.0.0.1:8090` only. uvicorn takes the client address and scheme from `X-Forwarded-For` and `X-Forwarded-Proto` (`--proxy-headers`). Caddy overwrites any value a client sends in those headers, and only Caddy or an SSH tunnel can reach the API.
4. **Rate limit in the API** (`serve/ratelimit.py`): a token bucket per client address, with a burst of 120 requests, then 2 a second, for `/api/*` except `/api/health`. Over the limit the API answers 429 with `Retry-After`. A page load makes 5-30 calls, so people never notice it, but a script cannot take the CPU from the pipeline.
5. **Network:** ingress TCP 80 and 443 from anywhere in the subnet's security list. Port 80 only serves certificates and the redirect. Everything else stays closed (Kafka 29092 stays private-network only, ADR-012).
6. **Attribution:** the footer names the source of the train movements (Network Rail open data feeds, under the Open Government Licence v3.0) next to "unofficial, not affiliated". It shows no logo or branding.

## Alternatives considered

- **Cloudflare Tunnel.** It needs no open ports, but it needs a domain on Cloudflare (a paid domain, or a DuckDNS name it cannot manage), adds a third party in the path, and makes the client address depend on Cloudflare headers.
- **nginx + certbot.** It does the same job with two tools, a renewal timer and more configuration. Caddy does it in one 20-line file.
- **Rate limiting in Caddy.** That needs a custom Caddy build with a plugin. Ten lines in the API are enough at one instance.
- **Oracle's load balancer** (Always Free, 10 Mbps). It adds another resource and its TLS still needs certificates managed somewhere. It is not needed for one VM.

## Consequences

- The site is reachable at `https://railstream-gb.duckdns.org`. The tunnel still works for the private UIs (Airflow, Spark, Lakekeeper), which stay off the internet.
- The VM now faces the internet on 80 and 443. Caddy and the API are the attack surface. The API is read-only, with a read-only storage key (ADR-017), and the Explorer is behind a password and a locked sandbox (ADR-019).
- A DuckDNS outage takes the name down, not the service. The IP still answers, without a valid certificate.
- This is wrong if real users hit 429s (the limit is too low), or if one client can still load the VM (the limit is too high, or many addresses are used). Both show in the API's 429 count and in the status page's CPU-sensitive timings.
