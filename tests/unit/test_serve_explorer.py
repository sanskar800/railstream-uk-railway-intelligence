# ruff: noqa: E501
"""Data Explorer (12c.3): login, catalog summaries and the locked SQL sandbox.

The sandbox tests use a real DuckDB database locked exactly as in production (`lock`), so the
refusals below are DuckDB's own, not a mock's.
"""

import threading
from decimal import Decimal

import duckdb
import pytest
from fastapi.testclient import TestClient

from serve.app import create_app
from serve.explorer import (
    COOKIE,
    FAILED_LOGINS_ALLOWED,
    SESSION_S,
    Busy,
    Catalog,
    Login,
    QueryError,
    QueryTimeout,
    Sandbox,
    cell,
    check_sql,
    lock,
)

PASSWORD = "correct horse battery"
PREFIX = "wh-1"


def sandbox_db() -> duckdb.DuckDBPyConnection:
    db = duckdb.connect(config={"threads": 1})
    db.execute("ATTACH ':memory:' AS lake; CREATE SCHEMA lake.gold; CREATE SCHEMA lake.silver")
    db.execute(
        "CREATE TABLE lake.gold.locations AS "
        "SELECT range AS id, 'place ' || range AS name FROM range(1500)"
    )
    lock(db, [])
    return db


def metadata(fields, spec_fields=(), snapshots=()):
    return {
        "metadata": {
            "format-version": 2,
            "location": "s3://warehouse/railstream/abc",
            "last-updated-ms": 1797095983322,
            "current-schema-id": 1,
            "schemas": [
                {"schema-id": 0, "fields": [{"id": 1, "name": "old", "type": "string"}]},
                {"schema-id": 1, "fields": fields},
            ],
            "default-spec-id": 0,
            "partition-specs": [{"spec-id": 0, "fields": list(spec_fields)}],
            "default-sort-order-id": 0,
            "sort-orders": [{"order-id": 0, "fields": []}],
            "properties": {"write.metadata.previous-versions-max": "100"},
            "current-snapshot-id": snapshots[-1]["snapshot-id"] if snapshots else None,
            "snapshots": list(snapshots),
        }
    }


SNAPSHOTS = [
    {"snapshot-id": 9_007_199_254_740_993 + i, "timestamp-ms": 1797000000000 + i * 60_000,
     "summary": {"operation": op, "added-records": "10", "total-records": str(100 + i),
                 "total-data-files": "3", "total-delete-files": "1",
                 "total-position-deletes": "7"}}
    for i, op in enumerate(["append", "overwrite", "delete"])
]  # fmt: skip

CATALOG = {
    "/config?warehouse=railstream": {"defaults": {"prefix": PREFIX}, "overrides": {}},
    f"/{PREFIX}/namespaces": {"namespaces": [["gold"], ["silver"], ["silver_it_1234"]]},
    f"/{PREFIX}/namespaces/gold/tables": {
        "identifiers": [{"namespace": ["gold"], "name": "locations"}]
    },
    f"/{PREFIX}/namespaces/silver/tables": {
        "identifiers": [{"namespace": ["silver"], "name": "trust_movement"}]
    },
    f"/{PREFIX}/namespaces/gold/tables/locations": metadata(
        [
            {"id": 1, "name": "id", "type": "long", "required": True},
            {"id": 2, "name": "name", "type": "string"},
        ]
    ),  # fmt: skip
    f"/{PREFIX}/namespaces/silver/tables/trust_movement": metadata(
        [
            {"id": 5, "name": "actual_ts", "type": "timestamptz"},
            {
                "id": 6,
                "name": "tags",
                "type": {"type": "list", "element-id": 7, "element": "string"},
            },
        ],
        spec_fields=[
            {"source-id": 5, "field-id": 1000, "name": "actual_ts_day", "transform": "day"}
        ],
        snapshots=SNAPSHOTS,
    ),  # fmt: skip
}


def fake_catalog() -> tuple[Catalog, list[str]]:
    calls = []

    def fetch(url):
        path = url.removeprefix("http://catalog/v1")
        calls.append(path)
        return CATALOG[path]

    return Catalog("http://catalog", fetch=fetch), calls


@pytest.fixture
def client():
    catalog, _ = fake_catalog()
    box = Sandbox(sandbox_db())
    app = create_app(lake=object(), web_dir="/nonexistent", warm=False,
                     explorer=(Login(PASSWORD), catalog, lambda: box))  # fmt: skip
    return TestClient(app)


def signed_in(client):
    assert client.post("/api/explorer/login", json={"password": PASSWORD}).status_code == 204
    return client


# --- Login -------------------------------------------------------------------------------------


def test_no_or_short_password_disables_the_explorer():
    assert not Login(None).enabled
    assert not Login("short").enabled
    assert Login("short").attempt("c", "short") is None  # even the "right" one


def test_session_tokens_are_signed_and_expire():
    now = [1_000_000.0]
    login = Login(PASSWORD, clock=lambda: now[0])
    token = login.attempt("c", PASSWORD)
    assert login.valid(token)
    expires, signature = token.split(".")
    assert not login.valid(f"{int(expires) + 999}.{signature}")  # extended by hand
    assert not login.valid(token[:-1] + ("0" if token[-1] != "0" else "1"))
    assert not Login(PASSWORD + "!").valid(token)  # a new password signs everybody out
    now[0] += SESSION_S + 1
    assert not login.valid(token)


def test_failed_sign_ins_are_limited_per_client():
    now = [0.0]
    login = Login(PASSWORD, clock=lambda: now[0])
    for _ in range(FAILED_LOGINS_ALLOWED):
        assert login.attempt("attacker", "guess") is None
    with pytest.raises(Busy):
        login.attempt("attacker", PASSWORD)  # even the right password, until the window passes
    assert login.attempt("someone else", PASSWORD)
    now[0] += 15 * 60 + 1
    assert login.attempt("attacker", PASSWORD)


def test_routes_need_a_session(client):
    assert client.get("/api/explorer/session").json() == {"enabled": True, "signed_in": False}
    assert client.get("/api/explorer/catalog").status_code == 401
    assert client.post("/api/explorer/query", json={"sql": "SELECT 1"}).status_code == 401
    assert client.post("/api/explorer/login", json={"password": "nope"}).status_code == 401

    response = client.post("/api/explorer/login", json={"password": PASSWORD})
    cookie = response.headers["set-cookie"]
    assert COOKIE in cookie and "HttpOnly" in cookie and "SameSite=strict" in cookie
    assert "Path=/api/explorer" in cookie
    assert client.get("/api/explorer/session").json()["signed_in"] is True
    assert client.get("/api/explorer/catalog").status_code == 200

    client.post("/api/explorer/logout")
    assert client.get("/api/explorer/catalog").status_code == 401


def test_disabled_explorer_answers_503():
    app = create_app(lake=object(), web_dir="/nonexistent", warm=False,
                     explorer=(Login(None), fake_catalog()[0], lambda: None))  # fmt: skip
    client = TestClient(app)
    assert client.get("/api/explorer/session").json() == {"enabled": False, "signed_in": False}
    assert client.post("/api/explorer/login", json={"password": PASSWORD}).status_code == 503
    assert client.get("/api/explorer/catalog").status_code == 503


# --- Catalog -----------------------------------------------------------------------------------


def test_catalog_lists_the_real_layers_with_columns():
    catalog, _ = fake_catalog()
    assert catalog.tables() == [
        {
            "namespace": "silver",
            "tables": [{"name": "trust_movement", "columns": ["actual_ts", "tags"]}],
        },
        {"namespace": "gold", "tables": [{"name": "locations", "columns": ["id", "name"]}]},
    ]  # fmt: skip  (NAMESPACES order; the integration tests' namespace is not listed)


def test_table_summary_from_iceberg_metadata():
    catalog, _ = fake_catalog()
    t = catalog.table("silver", "trust_movement")
    assert t["sql_name"] == "lake.silver.trust_movement"
    assert t["columns"][1]["type"] == "list<string>"
    assert t["partitioning"] == [
        {"name": "actual_ts_day", "source": "actual_ts", "transform": "day"}
    ]
    # Newest first; ids above 2^53 as text, so JavaScript keeps every digit.
    assert [s["operation"] for s in t["snapshots"]] == ["delete", "overwrite", "append"]
    assert t["current_snapshot_id"] == "9007199254740995"
    assert t["snapshots"][0]["snapshot_id"] == "9007199254740995"
    assert (t["records"], t["data_files"], t["position_deletes"]) == (102, 3, 7)
    assert t["snapshot_count"] == 3


def test_catalog_answers_are_cached():
    catalog, calls = fake_catalog()
    box = Sandbox(sandbox_db())
    app = create_app(lake=object(), web_dir="/nonexistent", warm=False,
                     explorer=(Login(PASSWORD), catalog, lambda: box))  # fmt: skip
    c = signed_in(TestClient(app))
    c.get("/api/explorer/catalog")
    n = len(calls)
    c.get("/api/explorer/catalog")
    c.get("/api/explorer/tables/gold/locations")
    assert len(calls) == n + 1  # only the table's own metadata was new


# --- SQL ---------------------------------------------------------------------------------------


@pytest.mark.parametrize(
    "sql",
    [
        "SELECT 1",
        "with a as (select 1 as x) select * from a",
        "FROM lake.gold.locations LIMIT 2",
        "DESCRIBE lake.gold.locations",
        "EXPLAIN SELECT 1",
        "SELECT 1;",
    ],
)
def test_read_only_statements_pass(sql):
    check_sql(duckdb.connect(), sql)


@pytest.mark.parametrize(
    ("sql", "message"),
    [
        ("SELECT 1; SELECT 2", "one statement"),
        ("", "empty"),
        ("CREATE TABLE t AS SELECT 1", "CREATE"),
        ("COPY (SELECT 1) TO 'out.csv'", "COPY"),
        ("ATTACH 'other.db'", "ATTACH"),
        ("SET threads = 8", "SET"),
        ("INSTALL spatial", "LOAD"),
        ("CALL duckdb_settings()", "CALL"),
        ("DELETE FROM lake.gold.locations", "DELETE"),
        ("SELEC 1", "syntax error"),
    ],
)
def test_other_statements_are_refused(sql, message):
    with pytest.raises(QueryError, match=message):
        check_sql(duckdb.connect(), sql)


def test_locked_database_cannot_read_files_or_change_settings(tmp_path):
    secret = tmp_path / "secret.csv"
    secret.write_text("a\n1\n")
    box = Sandbox(sandbox_db())
    with pytest.raises(QueryError, match="disabled"):
        box.run(f"SELECT * FROM read_csv('{secret.as_posix()}')", 10, 5)
    with pytest.raises(duckdb.Error, match="locked"):
        box.db.execute("SET enable_external_access = true")


def test_rows_are_capped_and_marked_truncated():
    result = Sandbox(sandbox_db()).run("SELECT * FROM lake.gold.locations ORDER BY id", 1000, 10)
    assert len(result["rows"]) == 1000 and result["truncated"]
    assert result["columns"] == [
        {"name": "id", "type": "BIGINT"},
        {"name": "name", "type": "VARCHAR"},
    ]
    small = Sandbox(sandbox_db()).run("SELECT 1 AS x", 1000, 10)
    assert small["rows"] == [(1,)] and not small["truncated"]


def test_a_slow_query_is_stopped():
    box = Sandbox(sandbox_db())
    with pytest.raises(QueryTimeout):
        box.run("SELECT sum(a.range * b.range) FROM range(200000) a, range(200000) b", 10, 0.3)
    assert box.run("SELECT 42 AS x", 1, 5)["rows"] == [(42,)]  # still usable afterwards


def test_one_query_at_a_time(monkeypatch):
    monkeypatch.setattr("serve.explorer.BUSY_WAIT_S", 0.05)
    box = Sandbox(sandbox_db())
    box._gate.acquire()
    try:
        with pytest.raises(Busy):
            box.run("SELECT 1", 1, 5)
    finally:
        box._gate.release()


def test_cells_stay_exact_in_javascript():
    assert cell(2**53 + 1) == "9007199254740993"
    assert cell(42) == 42
    assert cell(float("nan")) == "nan"
    assert cell(Decimal("2.50")) == 2.5
    assert cell([1, {"a": b"\x01"}]) == [1, {"a": "01"}]


def test_query_preview_and_csv_routes(client):
    signed_in(client)
    body = client.post(
        "/api/explorer/query", json={"sql": "SELECT id, name FROM lake.gold.locations ORDER BY id"}
    ).json()
    assert body["row_cap"] == 1000 and body["truncated"] and body["rows"][0] == [0, "place 0"]

    bad = client.post("/api/explorer/query", json={"sql": "DROP TABLE lake.gold.locations"})
    assert bad.status_code == 400 and "DROP" in bad.json()["detail"]

    preview = client.get("/api/explorer/tables/gold/locations/preview").json()
    assert len(preview["rows"]) == 50 and preview["sql"].startswith("SELECT * FROM lake.")
    assert client.get("/api/explorer/tables/gold/nope/preview").status_code == 404
    assert client.get("/api/explorer/tables/gold/Bad-Name/preview").status_code == 422

    csv = client.post(
        "/api/explorer/query.csv",
        json={"sql": "SELECT id, name FROM lake.gold.locations WHERE id < 3 ORDER BY id"},
    )
    assert csv.headers["content-type"].startswith("text/csv")
    assert csv.headers["x-truncated"] == "0"
    assert csv.text.splitlines() == ["id,name", "0,place 0", "1,place 1", "2,place 2"]


def test_query_threads_do_not_share_cursors():
    box = Sandbox(sandbox_db())
    results, errors = [], []

    def worker():
        try:
            results.append(box.run("SELECT count(*) AS n FROM lake.gold.locations", 1, 5)["rows"])
        except Busy:
            errors.append("busy")

    threads = [threading.Thread(target=worker) for _ in range(4)]
    for t in threads:
        t.start()
    for t in threads:
        t.join()
    assert results and all(r == [(1500,)] for r in results)
