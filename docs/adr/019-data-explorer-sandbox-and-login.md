# ADR-019: The Data Explorer runs user SQL in a locked DuckDB, behind a password login

- **Status:** Accepted
- **Date:** 2026-12-12

## Context

Task 12c.3 adds a Data Explorer for developers: browse the Iceberg catalog, preview tables and run read-only SQL from the browser, with a row cap, a timeout and CSV export. It lives in the API container, which also serves the product and will face the internet later (public hosting is a later task).

Arbitrary SQL from a browser is the riskiest feature in the product. The storage key is already read-only (ADR-017, `viewer`) and the catalog is attached `READ_ONLY`, but DuckDB SQL can also read local files (`read_csv('/etc/passwd')`, `/proc/self/environ`), fetch URLs, list directories, write files (`COPY`), attach databases, install extensions and change its own settings. One heavy query could also take the memory and CPU the product needs.

Checked in the API container on the VM (DuckDB 1.5.6, 2026-12-12):

- With `enable_external_access = false` and `allowed_directories = ['s3://warehouse/']`, every local path, every outside URL and Lakekeeper's management API are refused with a permission error. Iceberg tables still read normally, because the catalog's own requests are not file access, so even the catalog URL does not need to be allowed.
- After `lock_configuration = true`, `SET`, `RESET` and `LOAD` of another extension all fail. `getenv()` does not exist outside the CLI. `duckdb_secrets()` shows the secret as `redacted`.
- `fetchmany` streams: `SELECT *` over all of silver returned its first 1,001 rows in 3.3 s without reading the table whole. `interrupt()` from a timer stopped a heavy query 3.03 s after a 3 s limit.

## Decision

1. **A second DuckDB database only for the Explorer** (`serve/explorer.py`, `open_sandbox`). It has 256 MB and 2 threads, opens on first use, and runs one query at a time: a second query waits 2 s, then gets 429. One thread was tried first: cold reads took about twice as long, because DuckDB overlaps S3 requests across its threads (measured on the VM: `gold.locations` preview 11.3 s with 1 thread, 7.6 s with 2, under a running gold build). Locking made no measurable difference. After attaching the catalog it is locked: no external access except the warehouse bucket, no extension auto-install or auto-load, configuration locked. The product's DuckDB is untouched, so the Explorer can neither slow it down nor change its settings.
2. **Statement check before execution**, using DuckDB's own parser (`extract_statements`): exactly one statement, of type `SELECT` (which covers `WITH`, `FROM`-first, `DESCRIBE`, `SHOW`, `SUMMARIZE`) or `EXPLAIN`. Anything else (`COPY`, `ATTACH`, `SET`, `INSTALL`, `CALL`, DDL, DML) is refused with its type named.
3. **Limits:** 1,000 rows on the page and 50,000 in a CSV, streamed with `fetchmany`. Timeouts are 30 s (page) and 60 s (CSV) via `interrupt()`, and queries are limited to 20,000 characters. Integers above 2^53 (snapshot ids) are sent as text, so JavaScript keeps every digit.
4. **Catalog browsing through the Iceberg REST API** (Lakekeeper), not through SQL. The API reads table metadata and returns a summary: schema, partitioning, sort order, properties and the newest 25 snapshots. Silver's full metadata is about 3 MB, with 1,846 snapshots. Summaries are cached for 60 s. Only the real layers are listed (`bronze`, `silver`, `gold`, `ref`, `ops`), not leftover integration-test namespaces.
5. **Login: one password from the environment** (`EXPLORER_PASSWORD`, at least 12 characters, else the Explorer is off).
   - Signing in sets a cookie `{expiry}.{HMAC-SHA256}` that lasts 12 hours. It is `HttpOnly`, `SameSite=Strict`, scoped to `/api/explorer`, and `Secure` over HTTPS.
   - The signing key is derived from the password, so changing the password signs everyone out.
   - The password is compared in constant time.
   - Each client gets 5 failed attempts per 15 minutes.
   - Every Explorer route except `session` and `login` needs the cookie, and responses are `no-store`.

## Alternatives rejected

- **Only check the SQL text (regex or keywords).** Easy to get around (comments, `FROM`-first syntax, table functions inside a SELECT), and it cannot see that `read_csv('/etc/passwd')` is a file read. The parser decides the statement type; the database lock decides what a SELECT may touch.
- **Run user SQL on the product's DuckDB.** Locking that database would also lock the product's own setup, and a heavy query would compete with every page.
- **Spark SQL through Spark Connect.** Already on the VM, but it is the pipeline's engine and has no equivalent file lock. Its JVM also costs far more per query.
- **Monaco editor (the original plan).** About 700 KB gzipped plus web workers. CodeMirror 6 with SQL support gives highlighting and completion at a fraction of that, bundled locally and loaded only on the Explorer page (user's choice, 2026-12-12).
- **OIDC login (for example GitHub).** Needs an OAuth app, callback URLs and a public HTTPS address, and the Explorer has one user. To be revisited with public hosting if more people need access.

## Consequences

- The API container limit rises from 1,024 MB to 1,280 MB (512 MB product DuckDB, 256 MB Explorer, Python). The VM had 4.5 GB available.
- Explorer queries are slower than the product's pages: no result cache, and they compete for the VM's 2 OCPUs with the pipeline (CPU pressure was ~90 % during a gold build). Measured on 2026-12-12: catalog 2.8 s cold, then 43 ms; table details 0.7–2.2 s; example queries 0.7–11 s; previews of 14–22 s, the first on a fresh sandbox under a gold build. While a heavy Explorer query ran, cached product pages still answered in about 15 ms.
- Even if every check failed, the storage key can only read the warehouse bucket and the catalog is attached `READ_ONLY`.
- Behind `make tunnel` every client is the same address, so the failed-login limit is in effect global until public hosting adds a proxy that passes the client address.
- The secret's key id (not the secret) is visible to an Explorer user through `duckdb_secrets()`; it is not sensitive on its own.
