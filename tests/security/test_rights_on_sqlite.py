"""A row right on a database whose driver gets each statement as text: SQLite answers as DuckDB does (REQ-SEC-001)."""

from __future__ import annotations

import sqlite3
import time

import pytest

from pivot_engine.core.authority.scope import UnscopedAccessError
from pivot_engine.tanstack_adapter import create_tanstack_adapter

from .isolation_fixtures import TABLE, Principal, claims_authorizer, leaks, live_endpoints, tenant_table
from .test_tenant_isolation_matrix import (
    BASE_STATE, PROTOCOL_KIND, READ_CASES, _adapter, _http_client, _rows_from, _tenant_options)

STATE = {**BASE_STATE, "valConfigs": [{"field": "amount", "agg": "sum"}, {"field": "region", "agg": "count_distinct"}]}


@pytest.fixture
def path(tmp_path):
    table = tenant_table()
    with sqlite3.connect(tmp_path / "sales.db") as raw:
        kinds = ("INTEGER" if name == "amount" else "TEXT" for name in table.column_names)
        raw.execute(f"CREATE TABLE {TABLE} ({', '.join(map(' '.join, zip(table.column_names, kinds)))})")
        raw.executemany(f"INSERT INTO {TABLE} VALUES ({', '.join('?' * table.num_columns)})",
                        list(zip(*(column.to_pylist() for column in table.columns))))
    raw.close()
    return tmp_path / "sales.db"


@pytest.fixture
def adapter(path):
    made = create_tanstack_adapter(f"sqlite:///{path}")
    made.configure_live(TABLE, refresh_interval=0.2, max_staleness=5)
    yield made
    made.controller.close()


def _answer(adapter, case: str) -> tuple:
    overrides, payload, _ = READ_CASES[case]
    client = _http_client(adapter)
    reply = client.post("/v1/runtime", json={
        "schemaVersion": 1, "kind": PROTOCOL_KIND[case], "requestId": case, "table": TABLE, "stateEpoch": 1,
        "clientInstance": "isolation", "windowSeq": 1, "state": {**BASE_STATE, **overrides}, "payload": payload})
    body = reply.json()
    reference = (body.get("payload") or {}).get("payloadRef")
    if isinstance(reference, dict) and reference.get("url"):
        body = {"status": body["status"], "content": client.get(reference["url"]).content}
    rows = [{name: value for name, value in row.items() if not name.startswith("_row")} for row in _rows_from(body)]
    options = _tenant_options(body) if case == "filter_options" else []
    assert not leaks(body, rows, tenant_values=options)
    return reply.status_code, body.get("status"), rows, options


@pytest.mark.parametrize("case", sorted(READ_CASES))
def test_a_request_answers_the_rows_of_the_viewer(adapter, case):
    assert _answer(adapter, case) == _answer(_adapter(), case)


@pytest.mark.parametrize("host", ["fastapi", "dash"])
def test_a_live_view_has_the_rows_of_its_viewer(adapter, path, host):
    signed_in = {"user": Principal()}
    send = live_endpoints(adapter, claims_authorizer(), lambda: signed_in["user"])[host]
    screens = {}
    for tenant, total in ("A", 3), ("a", 200), ("B", 20_000):
        signed_in["user"] = Principal(id=f"user of {tenant}", attributes={"tenant": tenant})
        status, frame = send(TABLE, "subscribe", {"startRow": 0, "endRow": 20}, STATE)
        assert (status, frame["grandTotal"]["amount_sum"]) == (200, total), frame
        screens[tenant] = signed_in["user"], frame["subscriptionId"]
    with sqlite3.connect(path) as raw:
        raw.execute(f"INSERT INTO {TABLE} VALUES ('a', 'South', 'x', 100, 'a-secret', 'n9', NULL)")
    raw.close()
    adapter.notify_changed(TABLE)
    for tenant, before, total in ("a", 200, 300), ("A", 3, 3), ("B", 20_000, 20_000):
        signed_in["user"], live = screens[tenant]
        shown, deadline = None, time.monotonic() + 60
        while shown != total:  # a busy machine needs more than one poll
            send(TABLE, "poll", {"subscriptionId": live}, STATE)
            frame = send(TABLE, "modify_viewport", {"subscriptionId": live, "startRow": 0, "endRow": 20}, STATE)[1]
            shown = frame["grandTotal"]["amount_sum"]
            assert shown in (before, total) and time.monotonic() < deadline, (tenant, frame)


def test_sql_that_is_written_as_text_stays_refused(adapter):
    assert _answer(adapter, "data")[1] == "data"
    with pytest.raises(UnscopedAccessError):
        adapter.controller.con.raw_sql(f"SELECT * FROM {TABLE}")
    with pytest.raises(UnscopedAccessError):
        adapter.controller.con.table(TABLE)
