"""A name stands for a table or a view of the database, or for a dataset that server code registered."""

from __future__ import annotations

import os
import sqlite3
import uuid
from types import SimpleNamespace

import ibis
import pyarrow as pa
import pytest
from fastapi import FastAPI
from fastapi.testclient import TestClient

from pivot_engine import PivotRuntimeService, RuntimeDatasetAuthorizer, create_tanstack_adapter, register_ssrm_api
from pivot_engine.backends.served_tables import serves
from pivot_engine.backends.table_catalog import DatasetNotRegisteredError, IbisTableCatalog
from pivot_engine.runtime import RuntimeMutationAuthorizer
from pivot_engine.runtime.http_transport import register_runtime_http_transport

from .isolation_fixtures import live_endpoints

ROWS = pa.table({"id": [1, 2], "desk": ["A", "B"], "pnl": [1.0, 2.0]})


@pytest.fixture
def prices(tmp_path):
    path = tmp_path / "prices.csv"
    path.write_text("id,desk,pnl\n1,A,10\n2,B,20\n", encoding="utf-8")
    return path.as_posix()


@pytest.fixture
def adapter(prices):
    made = create_tanstack_adapter(f":memory:{uuid.uuid4().hex}")
    made.controller.load_data_from_arrow("trades", ROWS)
    raw = made.controller.con.raw_sql
    for statement in ("CREATE VIEW by_desk AS SELECT * FROM trades", "CREATE SCHEMA archive", "ATTACH ':memory:' AS other",
                      "CREATE TABLE archive.old_trades AS SELECT * FROM trades", 'CREATE TABLE "my.trades" AS SELECT * FROM trades',
                      "CREATE TABLE other.elsewhere AS SELECT 1 AS id", f"CREATE VIEW priced AS SELECT * FROM '{prices}'"):
        raw(statement)
    made.controller.con.create_table("for_now", ROWS, temp=True)
    made.controller.con.read_csv(prices, table_name="read_once")
    yield made
    made.controller.close()


@pytest.mark.parametrize("name", [
    "trades", "TRADES", "main.trades", "by_desk", "archive.old_trades", "my.trades", "other.elsewhere", "other.main.elsewhere",
    "priced", "for_now", "read_once",
])
def test_the_tables_and_views_of_duckdb_are_served(adapter, name):
    assert "id" in adapter.controller.table_schema(name)[1]


@pytest.mark.parametrize("name", [
    "nothing", "nowhere.trades", "duckdb_tables", "sqlite_master", "main.duckdb_tables", "information_schema.tables",
    "pg_catalog.pg_tables", "system.main.duckdb_tables", "__pivot_table_revisions", "main.__PIVOT_table_revisions", 'trades"',
])
def test_what_duckdb_does_not_list_as_a_table_is_registered_first(adapter, name):
    adapter.controller.con.con.execute("CREATE TABLE __pivot_table_revisions (revision BIGINT)")  # a name of the engine
    with pytest.raises(DatasetNotRegisteredError):
        adapter.controller.table_schema(name)


def test_a_file_is_served_under_the_name_it_is_registered_with(adapter, prices, monkeypatch):
    monkeypatch.chdir(os.path.dirname(prices))
    for name in (prices, "prices.csv", f"read_csv('{prices}')"):
        with pytest.raises(DatasetNotRegisteredError):
            adapter.controller.table_schema(name)
    adapter.controller.register_ibis_table("prices", adapter.controller.con.read_csv(prices))
    assert adapter.controller.table_schema("prices")[1] == ["id", "desk", "pnl"]
    # A connection dictionary is written by the developer: its table may be a file.
    assert IbisTableCatalog(ibis.duckdb.connect(), any_name=True).resolve_table(prices).columns == ("id", "desk", "pnl")


def test_sqlite_serves_its_tables_and_views(tmp_path):
    path = tmp_path / "book.db"
    with sqlite3.connect(path) as raw:
        raw.executescript("CREATE TABLE trades (id INTEGER PRIMARY KEY AUTOINCREMENT); CREATE VIEW v AS SELECT * FROM trades;")
    raw.close()
    backend = ibis.sqlite.connect(path)
    catalog = IbisTableCatalog(backend)
    for name in ("trades", "Trades", "main.trades", "v"):
        assert catalog.resolve_table(name).columns == ("id",)
    for name in ("sqlite_master", "main.sqlite_schema", "sqlite_sequence", "pragma_database_list", "nothing"):
        with pytest.raises(DatasetNotRegisteredError):
            catalog.resolve_table(name)
    backend.disconnect()


@pytest.mark.parametrize(("engine", "name", "location"), [
    ("postgres", "pg_tables", {"database": "pg_catalog"}), ("postgres", "tables", {"database": "INFORMATION_SCHEMA"}),
    ("mysql", "user", {"database": "mysql"}), ("mssql", "objects", {"database": ("master", "sys")}),
    ("oracle", "ALL_TABLES", {"schema": "SYS"}), ("snowflake", "query_history", {"database": "snowflake.account_usage"}),
    ("bigquery", "`INFORMATION_SCHEMA`.TABLES", {}), ("databricks", "query", {"database": ("system", "history")}),
    ("postgres", "__pivot_table_revisions", {}), ("postgres", "l_1", {"database": "__pivot_levels_1"}),
])
def test_the_views_of_the_system_are_registered_first(engine, name, location):
    database = SimpleNamespace(name=engine)
    assert not serves(database, name, location)
    assert serves(database, "trades", {}) and serves(database, "trades", {"database": "sales"})


def test_no_request_reads_or_edits_anything_else(adapter, prices):
    """With one rule for every table."""
    editor = SimpleNamespace(id="ann", role="editor", attributes={})
    policy = RuntimeDatasetAuthorizer({"*": {"roles": {"editor"}, "rowSecurity": {"mode": "global"}}})
    edits = RuntimeMutationAuthorizer({"*": {"roles": {"editor"}}})
    service, api = PivotRuntimeService(adapter_getter=lambda: adapter), FastAPI()
    register_runtime_http_transport(api, lambda: service, current_user_dependency=lambda: editor, dataset_authorizer=policy,
                                    mutation_authorizer=edits)
    register_ssrm_api(api, lambda: service, current_user_dependency=lambda: editor, dataset_authorizer=policy)
    client, live = TestClient(api), live_endpoints(adapter, policy, lambda: editor)
    state = {"rowFields": ["desk"], "colFields": [], "valConfigs": [{"field": "pnl", "agg": "sum"}]}
    copy = f"__pivot_{adapter.capture_baseline('trades', label='close').snapshot_id}"
    number = iter(range(1, 99))

    def runtime(kind, table, payload):
        order = next(number)
        answer = client.post("/v1/runtime", json={
            "schemaVersion": 1, "kind": kind, "requestId": str(order), "windowSeq": order, "stateEpoch": order,
            "table": table, "payload": payload, "state": state})
        assert answer.status_code == 200
        return answer.json()["status"]

    window = {"start": 0, "end": 9, "count": 9}
    edit = {"keyFields": ["id"], "refreshMode": "none", "update": [{"id": 1, "pnl": 9.0}]}
    assert (runtime("data", "trades", window), runtime("transaction", "trades", edit)) == ("data", "transaction_applied")
    for table in (copy, prices, "duckdb_tables"):
        assert (runtime("data", table, window), runtime("transaction", table, edit)) == ("error", "error"), table
        assert client.post(f"/v1/ssrm/{table}/rows", json={"startRow": 0, "endRow": 9}).status_code in (404, 422), table
        for send in live.values():
            for action in ("subscribe", "capture_baseline", "explain"):
                assert send(table, action, {}, state)[0] == 422, (table, action)
    kept = adapter.controller.con.con.cursor().execute(f'SELECT * FROM "{copy}" ORDER BY id').to_arrow_table()
    assert kept.equals(ROWS)
