"""Data Explorer (task 12c.3): the catalog, table previews and read-only SQL, behind a login.

Three parts, each testable on its own (ADR-019):

- `Login`: one password from the environment (EXPLORER_PASSWORD) signs in to a signed, HttpOnly,
  SameSite=Strict cookie. Failed attempts are rate-limited per client. No password: no Explorer.
- `Catalog`: namespaces, tables, schemas, partitioning and snapshots from the Iceberg REST
  catalog (Lakekeeper), reduced to what the page shows (silver's metadata alone is ~3 MB).
- `Sandbox`: a second DuckDB database only for the Explorer's SQL, separate from the one that
  serves the product. It runs one SELECT/EXPLAIN at a time with a row cap and a timeout, and is
  locked: no local files, no network beyond the warehouse bucket, no extensions to load, no
  settings to change. Beneath that, the storage key can only read and the catalog is attached
  READ_ONLY, so even a query that got past every check could not change data.
"""

from __future__ import annotations

import csv
import hashlib
import hmac
import io
import json
import logging
import math
import threading
import time
import urllib.parse
import urllib.request
from collections import deque
from collections.abc import Callable
from datetime import UTC, date, datetime
from decimal import Decimal

import duckdb
from fastapi import APIRouter, HTTPException, Path, Request, Response
from pydantic import BaseModel, Field

from serve.lake import quote

log = logging.getLogger("railstream.explorer")

NAMESPACES = ("bronze", "silver", "gold", "ref", "ops")  # not the integration tests' leftovers
ROW_CAP = 1_000  # rows shown on the page
CSV_ROW_CAP = 50_000  # rows in a CSV download
PREVIEW_ROWS = 50
QUERY_TIMEOUT_S = 30.0
CSV_TIMEOUT_S = 60.0
BUSY_WAIT_S = 2.0  # one query at a time; a second waits this long, then gets 429
MAX_SQL_CHARS = 20_000
SNAPSHOTS_SHOWN = 25
CATALOG_TTL_S = 60
SESSION_S = 12 * 3600
COOKIE = "rs_explorer"
MIN_PASSWORD_CHARS = 12
FAILED_LOGINS_ALLOWED = 5  # per client, per window
FAILED_LOGIN_WINDOW_S = 15 * 60
ALLOWED_STATEMENTS = {duckdb.StatementType.SELECT, duckdb.StatementType.EXPLAIN}
JS_SAFE_INT = 2**53  # larger integers (snapshot ids) lose digits in JavaScript: sent as text


class QueryError(Exception):
    """A query the Explorer refuses or that fails; the message is shown to the user."""

    status = 400


class QueryTimeout(QueryError):
    status = 408


class Busy(QueryError):
    status = 429


# --- Login -------------------------------------------------------------------------------------


class Login:
    def __init__(self, password: str | None, clock: Callable[[], float] = time.time) -> None:
        password = password or ""
        self.enabled = len(password) >= MIN_PASSWORD_CHARS
        if password and not self.enabled:
            log.warning("EXPLORER_PASSWORD is shorter than %d characters: Explorer disabled",
                        MIN_PASSWORD_CHARS)  # fmt: skip
        self._digest = hashlib.sha256(password.encode()).digest()
        # Derived from the password, so changing the password signs everybody out.
        self._key = hashlib.sha256(b"railstream-explorer-session\0" + password.encode()).digest()
        self._clock = clock
        self._failures: dict[str, deque[float]] = {}
        self._lock = threading.Lock()

    def _recent_failures(self, client: str) -> deque[float]:
        failures = self._failures.setdefault(client, deque())
        while failures and failures[0] < self._clock() - FAILED_LOGIN_WINDOW_S:
            failures.popleft()
        return failures

    def attempt(self, client: str, password: str) -> str | None:
        """A session token if the password is right; None if wrong. Raises Busy when limited."""
        with self._lock:
            if len(self._recent_failures(client)) >= FAILED_LOGINS_ALLOWED:
                raise Busy("Too many failed sign-ins. Try again in 15 minutes.")
            given = hashlib.sha256(password.encode()).digest()
            if not self.enabled or not hmac.compare_digest(given, self._digest):
                self._failures[client].append(self._clock())
                return None
            self._failures.pop(client, None)
            return self.issue()

    def issue(self) -> str:
        expires = str(int(self._clock()) + SESSION_S)
        return f"{expires}.{self._sign(expires)}"

    def valid(self, token: str | None) -> bool:
        if not self.enabled or not token or "." not in token:
            return False
        expires, signature = token.split(".", 1)
        return (
            hmac.compare_digest(signature, self._sign(expires))
            and expires.isdigit()
            and int(expires) > self._clock()
        )

    def _sign(self, payload: str) -> str:
        return hmac.new(self._key, payload.encode(), hashlib.sha256).hexdigest()


# --- Catalog -----------------------------------------------------------------------------------


def http_json(url: str) -> dict:
    with urllib.request.urlopen(url, timeout=10) as response:  # noqa: S310 (internal catalog URL)
        return json.load(response)


def type_name(t) -> str:
    """Iceberg types: primitives are strings; struct/list/map are objects."""
    if isinstance(t, str):
        return t
    kind = t.get("type")
    if kind == "list":
        return f"list<{type_name(t['element'])}>"
    if kind == "map":
        return f"map<{type_name(t['key'])}, {type_name(t['value'])}>"
    if kind == "struct":
        return (
            "struct<" + ", ".join(f"{f['name']}: {type_name(f['type'])}" for f in t["fields"]) + ">"
        )
    return str(kind)


def ms_to_iso(ms: int | None) -> str | None:
    return None if ms is None else datetime.fromtimestamp(ms / 1000, UTC).isoformat()


def number(summary: dict, key: str) -> int | None:
    value = summary.get(key)
    return int(value) if value is not None else None


class Catalog:
    """Read-only views of the Iceberg REST catalog (Lakekeeper)."""

    def __init__(self, uri: str, warehouse: str = "railstream", fetch=http_json) -> None:
        self.base = uri.rstrip("/") + "/v1"
        self.warehouse = warehouse
        self.fetch = fetch
        self._prefix: str | None = None

    def _get(self, path: str) -> dict:
        if self._prefix is None:
            config = self.fetch(
                f"{self.base}/config?warehouse={urllib.parse.quote(self.warehouse)}"
            )
            self._prefix = {**config.get("defaults", {}), **config.get("overrides", {})}["prefix"]
        return self.fetch(f"{self.base}/{self._prefix}{path}")

    def _metadata(self, namespace: str, table: str) -> dict:
        ns, name = urllib.parse.quote(namespace), urllib.parse.quote(table)
        return self._get(f"/namespaces/{ns}/tables/{name}")["metadata"]

    def tables(self) -> list[dict]:
        """Namespaces and their tables with column names (for the SQL editor's completion)."""
        present = {tuple(ns) for ns in self._get("/namespaces")["namespaces"]}
        result = []
        for namespace in NAMESPACES:
            if (namespace,) not in present:
                continue
            identifiers = self._get(f"/namespaces/{namespace}/tables")["identifiers"]
            tables = []
            for name in sorted(i["name"] for i in identifiers):
                schema = current_schema(self._metadata(namespace, name))
                tables.append({"name": name, "columns": [f["name"] for f in schema["fields"]]})
            result.append({"namespace": namespace, "tables": tables})
        return result

    def table(self, namespace: str, table: str) -> dict:
        m = self._metadata(namespace, table)
        schema = current_schema(m)
        fields_by_id = {f["id"]: f["name"] for f in schema["fields"]}
        spec = next(
            (s for s in m.get("partition-specs", []) if s["spec-id"] == m.get("default-spec-id")),
            {"fields": []},
        )
        order = next(
            (
                o
                for o in m.get("sort-orders", [])
                if o["order-id"] == m.get("default-sort-order-id")
            ),
            {"fields": []},
        )
        snapshots = sorted(m.get("snapshots", []), key=lambda s: s["timestamp-ms"], reverse=True)
        current = next(
            (s for s in snapshots if s["snapshot-id"] == m.get("current-snapshot-id")), None
        )
        totals = (current or {}).get("summary", {})
        return {
            "namespace": namespace,
            "table": table,
            "sql_name": f"lake.{namespace}.{table}",
            "location": m.get("location"),
            "format_version": m.get("format-version"),
            "last_updated": ms_to_iso(m.get("last-updated-ms")),
            "current_snapshot_id": text_id(m.get("current-snapshot-id")),
            "records": number(totals, "total-records"),
            "data_files": number(totals, "total-data-files"),
            "delete_files": number(totals, "total-delete-files"),
            "position_deletes": number(totals, "total-position-deletes"),
            "size_bytes": number(totals, "total-files-size"),
            "columns": [
                {
                    "id": f["id"],
                    "name": f["name"],
                    "type": type_name(f["type"]),
                    "required": f.get("required", False),
                    "doc": f.get("doc"),
                }
                for f in schema["fields"]
            ],  # fmt: skip
            "partitioning": [
                {
                    "name": p["name"],
                    "source": fields_by_id.get(p["source-id"]),
                    "transform": p["transform"],
                }
                for p in spec["fields"]
            ],  # fmt: skip
            "sort_order": [
                {
                    "source": fields_by_id.get(o["source-id"]),
                    "direction": o.get("direction"),
                    "transform": o.get("transform"),
                }
                for o in order["fields"]
            ],  # fmt: skip
            "properties": m.get("properties", {}),
            "snapshot_count": len(snapshots),
            "snapshots": [
                {
                    "snapshot_id": text_id(s["snapshot-id"]),
                    "committed_at": ms_to_iso(s["timestamp-ms"]),
                    "operation": s.get("summary", {}).get("operation"),
                    "added_records": number(s.get("summary", {}), "added-records"),
                    "deleted_records": number(s.get("summary", {}), "deleted-records"),
                    "added_files": number(s.get("summary", {}), "added-data-files"),
                    "added_position_deletes": number(
                        s.get("summary", {}), "added-position-deletes"
                    ),
                    "total_records": number(s.get("summary", {}), "total-records"),
                    "total_data_files": number(s.get("summary", {}), "total-data-files"),
                }
                for s in snapshots[:SNAPSHOTS_SHOWN]
            ],
        }


def current_schema(metadata: dict) -> dict:
    return next(
        s for s in metadata["schemas"] if s["schema-id"] == metadata.get("current-schema-id", 0)
    )


def text_id(value: int | None) -> str | None:
    return None if value is None else str(value)


# --- Sandbox -----------------------------------------------------------------------------------


def lock(db: duckdb.DuckDBPyConnection, allowed_prefixes: list[str]) -> None:
    """After this, SQL can reach only the attached catalog and these storage prefixes."""
    if allowed_prefixes:
        db.execute(f"SET allowed_directories = [{', '.join(map(quote, allowed_prefixes))}]")
    db.execute(
        "SET enable_external_access = false; SET autoinstall_known_extensions = false; "
        "SET autoload_known_extensions = false; SET lock_configuration = true"
    )


def check_sql(db: duckdb.DuckDBPyConnection, sql: str):
    """The one statement to run, or QueryError: one SELECT (WITH, FROM, DESCRIBE...) or EXPLAIN."""
    if len(sql) > MAX_SQL_CHARS:
        raise QueryError(f"The query is longer than {MAX_SQL_CHARS:,} characters.")
    try:
        statements = db.extract_statements(sql)
    except duckdb.Error as exc:
        raise QueryError(first_line(exc)) from exc
    if len(statements) != 1:
        raise QueryError("Run one statement at a time." if statements else "The query is empty.")
    if statements[0].type not in ALLOWED_STATEMENTS:
        kind = str(statements[0].type).rsplit(".", 1)[-1]
        raise QueryError(f"Only SELECT and EXPLAIN are allowed here (this is {kind}).")
    return statements[0]


def first_line(exc: Exception) -> str:
    return (str(exc).strip().splitlines() or [type(exc).__name__])[0][:500]


def cell(value):
    """A JSON-safe value that keeps its meaning in JavaScript."""
    if value is None or isinstance(value, bool | str):
        return value
    if isinstance(value, int):
        return value if abs(value) < JS_SAFE_INT else str(value)
    if isinstance(value, float):
        return value if math.isfinite(value) else str(value)
    if isinstance(value, Decimal):
        return float(value)
    if isinstance(value, datetime | date):
        return value.isoformat()
    if isinstance(value, list | tuple):
        return [cell(v) for v in value]
    if isinstance(value, dict):
        return {str(k): cell(v) for k, v in value.items()}
    if isinstance(value, bytes | bytearray):
        return value.hex()
    return str(value)  # time, timedelta, UUID, ...


def csv_cell(value):
    value = cell(value)
    return json.dumps(value) if isinstance(value, list | dict) else value


class Sandbox:
    def __init__(self, db: duckdb.DuckDBPyConnection) -> None:
        self.db = db  # already locked (lock()); built by open_sandbox in production
        self._gate = threading.BoundedSemaphore(1)

    def run(self, sql: str, max_rows: int, timeout_s: float) -> dict:
        statement = check_sql(self.db, sql)
        if not self._gate.acquire(timeout=BUSY_WAIT_S):
            raise Busy("Another query is running. Try again in a moment.")
        started = time.monotonic()
        cursor = self.db.cursor()
        timer = threading.Timer(timeout_s, cursor.interrupt)
        try:
            timer.start()
            result = cursor.execute(statement)
            columns = [{"name": d[0], "type": str(d[1])} for d in result.description]
            rows = result.fetchmany(max_rows + 1)  # streamed: a huge table is not read whole
        except duckdb.InterruptException as exc:
            raise QueryTimeout(
                f"The query ran longer than {timeout_s:.0f} s and was stopped."
            ) from exc
        except duckdb.Error as exc:
            raise QueryError(first_line(exc)) from exc
        finally:
            timer.cancel()
            cursor.close()
            self._gate.release()
        return {
            "columns": columns,
            "rows": rows[:max_rows],
            "truncated": len(rows) > max_rows,
            "elapsed_ms": round((time.monotonic() - started) * 1000),
        }


def open_sandbox(env: dict) -> Sandbox:
    from serve.lake import open_lake

    # 2 threads: DuckDB overlaps S3 reads with them; 1 made cold reads ~2x slower (ADR-019).
    threads = int(env.get("EXPLORER_DUCKDB_THREADS", "2"))
    db = open_lake(env, env.get("EXPLORER_DUCKDB_MEMORY", "256MB"), threads=threads)
    lock(db, [f"s3://{env.get('WAREHOUSE_BUCKET', 'warehouse')}/"])
    return Sandbox(db)


def from_env(env: dict) -> tuple[Login, Catalog, Callable[[], Sandbox]]:
    """Production parts; the sandbox's DuckDB opens on first use, not at API start."""
    from serve.lake import catalog_uri

    opened: list[Sandbox] = []
    guard = threading.Lock()

    def sandbox() -> Sandbox:
        with guard:
            if not opened:
                opened.append(open_sandbox(env))
        return opened[0]

    return Login(env.get("EXPLORER_PASSWORD")), Catalog(catalog_uri(env)), sandbox


# --- Routes ------------------------------------------------------------------------------------


class SignIn(BaseModel):
    password: str = Field(max_length=200)


class Sql(BaseModel):
    sql: str = Field(max_length=MAX_SQL_CHARS)


def router(login: Login, catalog: Catalog, sandbox: Callable[[], Sandbox], cache) -> APIRouter:
    """`sandbox` returns the Sandbox (a factory, so it can open lazily)."""
    api = APIRouter(prefix="/api/explorer", tags=["explorer"])
    no_store = {"Cache-Control": "no-store"}

    def signed_in(request: Request) -> None:
        if not login.enabled:
            raise HTTPException(status_code=503, detail="The Explorer is not enabled.")
        if not login.valid(request.cookies.get(COOKIE)):
            raise HTTPException(status_code=401, detail="Sign in to use the Explorer.")

    def run(sql: str, max_rows: int, timeout_s: float) -> dict:
        try:
            box = sandbox()
        except Exception as exc:
            log.exception("explorer: cannot open the sandbox")
            raise HTTPException(status_code=503, detail="The data store is unavailable.") from exc
        try:
            return box.run(sql, max_rows, timeout_s)
        except QueryError as exc:
            raise HTTPException(status_code=exc.status, detail=str(exc)) from exc

    def from_catalog(key: tuple, load: Callable[[], object]):
        try:
            return cache.get(("explorer", *key), load, CATALOG_TTL_S)
        except Exception as exc:
            log.exception("explorer: catalog request failed")
            raise HTTPException(status_code=503, detail="The catalog is unavailable.") from exc

    def known_table(namespace: str, table: str) -> None:
        tables = from_catalog(("tables",), catalog.tables)
        names = {(n["namespace"], t["name"]) for n in tables for t in n["tables"]}
        if (namespace, table) not in names:
            raise HTTPException(status_code=404, detail="No such table.")

    def json_response(body: dict) -> Response:
        # Rows are lists, not objects; encoded here (FastAPI's encoder is slow on big bodies, F45).
        body = {**body, "rows": [[cell(v) for v in row] for row in body.get("rows", [])]}
        return Response(json.dumps(body), media_type="application/json", headers=no_store)

    def name():  # a new Path per parameter: FastAPI stores the parameter's name on it
        return Path(pattern=r"^[a-z_][a-z0-9_]{0,63}$")

    @api.get("/session", summary="Is the Explorer enabled, and is this browser signed in?")
    def session(request: Request, response: Response) -> dict:
        response.headers.update(no_store)
        return {"enabled": login.enabled, "signed_in": login.valid(request.cookies.get(COOKIE))}

    @api.post("/login", status_code=204, summary="Sign in with the Explorer password")
    def sign_in(body: SignIn, request: Request) -> Response:
        if not login.enabled:
            raise HTTPException(status_code=503, detail="The Explorer is not enabled.")
        client = request.client.host if request.client else "unknown"
        try:
            token = login.attempt(client, body.password)
        except Busy as exc:
            raise HTTPException(status_code=429, detail=str(exc)) from exc
        if token is None:
            log.warning("explorer: failed sign-in from %s", client)
            raise HTTPException(status_code=401, detail="Wrong password.")
        response = Response(status_code=204)
        response.set_cookie(
            COOKIE, token, max_age=SESSION_S, path="/api/explorer", httponly=True,
            samesite="strict", secure=request.url.scheme == "https",
        )  # fmt: skip
        return response

    @api.post("/logout", status_code=204, summary="Sign out")
    def sign_out() -> Response:
        response = Response(status_code=204)
        response.delete_cookie(COOKIE, path="/api/explorer")
        return response

    @api.get("/catalog", summary="Namespaces, tables and their columns")
    def tables(request: Request, response: Response) -> list[dict]:
        signed_in(request)
        response.headers.update(no_store)
        return from_catalog(("tables",), catalog.tables)

    @api.get("/tables/{namespace}/{table}", summary="Schema, partitioning, snapshots")
    def table(
        request: Request, response: Response, namespace: str = name(), table: str = name()
    ) -> dict:
        signed_in(request)
        known_table(namespace, table)
        response.headers.update(no_store)
        return from_catalog(("table", namespace, table), lambda: catalog.table(namespace, table))

    @api.get("/tables/{namespace}/{table}/preview", summary=f"The first {PREVIEW_ROWS} rows")
    def preview(request: Request, namespace: str = name(), table: str = name()) -> Response:
        signed_in(request)
        known_table(namespace, table)  # and the names match name(): safe to put in the SQL
        sql = f'SELECT * FROM lake."{namespace}"."{table}" LIMIT {PREVIEW_ROWS}'
        return json_response({"sql": sql, **run(sql, PREVIEW_ROWS, QUERY_TIMEOUT_S)})

    @api.post("/query", summary=f"Run one read-only query (first {ROW_CAP:,} rows)")
    def query(body: Sql, request: Request) -> Response:
        signed_in(request)
        result = run(body.sql, ROW_CAP, QUERY_TIMEOUT_S)
        log.info("explorer query: %d rows in %d ms", len(result["rows"]), result["elapsed_ms"])
        return json_response({**result, "row_cap": ROW_CAP})

    @api.post("/query.csv", summary=f"The same query as CSV (first {CSV_ROW_CAP:,} rows)")
    def query_csv(body: Sql, request: Request) -> Response:
        signed_in(request)
        result = run(body.sql, CSV_ROW_CAP, CSV_TIMEOUT_S)
        out = io.StringIO()
        writer = csv.writer(out)
        writer.writerow([c["name"] for c in result["columns"]])
        writer.writerows([csv_cell(v) for v in row] for row in result["rows"])
        stamp = datetime.now(UTC).strftime("%Y%m%d-%H%M")
        headers = {
            **no_store,
            "Content-Disposition": f'attachment; filename="railstream-query-{stamp}.csv"',
            "X-Truncated": "1" if result["truncated"] else "0",
        }
        return Response(out.getvalue(), media_type="text/csv", headers=headers)

    return api
