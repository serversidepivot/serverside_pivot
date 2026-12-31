"""A request that cannot be answered says so, on every host: never an empty file, an empty menu or a server error."""

from __future__ import annotations

import io
import sqlite3
import uuid
from types import SimpleNamespace

import pyarrow as pa
import pyarrow.csv as csv
import pyarrow.parquet as parquet
import pytest

pytest.importorskip("fastapi")
from fastapi import FastAPI
from fastapi.testclient import TestClient

from pivot_engine import (
    PivotRuntimeService,
    RuntimeDatasetAuthorizer,
    create_tanstack_adapter,
    register_runtime_http_transport,
)
from pivot_engine.complete_rest_api import CompletePivotAPI
from pivot_engine.security import User, get_current_user

USER = User(id="ann", username="ann", role="viewer", attributes={})
SPEC = {"table": "sales", "rows": ["desk"], "measures": [{"field": "pnl", "agg": "sum", "alias": "total"}], "filters": []}
# What a request asks that cannot be answered, and the reason it is given.
REFUSED = {
    "an unknown row": ({"rows": ["nope"]}, "unknown row fields ['nope']"),
    "an unknown value": ({"measures": [{"field": "nope", "agg": "sum", "alias": "total"}]},
                         "measure 'total' references unknown column 'nope'."),
    "an unknown filter": ({"filters": [{"field": "nope", "op": "=", "value": 1}]}, "filter on unknown field 'nope'"),
    "an unknown aggregation": ({"measures": [{"field": "pnl", "agg": "nope", "alias": "total"}]}, "aggregation 'nope'"),
    "an aggregation of texts": ({"measures": [{"field": "desk", "agg": "sum", "alias": "total"}]},
                                "sum does not accept string column 'desk'."),
}


@pytest.fixture(scope="module")
def host():
    adapter = create_tanstack_adapter(f":memory:{uuid.uuid4().hex}")
    adapter.controller.load_data_from_arrow("sales", pa.table({"desk": ["A", "A", "B"], "pnl": [1.0, 2.0, 40.0]}))
    policy = RuntimeDatasetAuthorizer({"*": {"roles": {"viewer"}, "rowSecurity": {"mode": "global"}}})
    api = CompletePivotAPI(adapter.controller, dataset_authorizer=policy)
    api.app.dependency_overrides[get_current_user] = lambda: USER
    service, app = PivotRuntimeService(adapter_getter=lambda: adapter), FastAPI()
    register_runtime_http_transport(app, lambda: service, current_user_dependency=lambda: USER, dataset_authorizer=policy)
    yield SimpleNamespace(adapter=adapter, service=service, policy=policy, rest=TestClient(api.app), runtime=TestClient(app))
    adapter.controller.close()


@pytest.mark.parametrize("case", REFUSED)
@pytest.mark.parametrize("path, form", [("/pivot", None), ("/pivot/export", "csv"), ("/pivot/export", "parquet")])
def test_the_rest_interface_gives_the_reason(host, path, form, case):
    change, reason = REFUSED[case]
    spec = {**SPEC, **change}
    answer = host.rest.post(path, json={"spec": spec, "format": form} if form else spec)
    assert (answer.status_code, answer.json()) == (422, {"detail": {"code": "unsupported_query", "reasons": [reason]}})


def test_an_export_without_rows_still_names_its_columns(host):
    nothing = {**SPEC, "filters": [{"field": "desk", "op": "=", "value": "Z"}]}
    file = host.rest.post("/pivot/export", json={"spec": nothing, "format": "csv"})
    assert (file.status_code, file.text) == (200, '"desk","total"\n')
    file = host.rest.post("/pivot/export", json={"spec": nothing, "format": "parquet"})
    table = parquet.read_table(io.BytesIO(file.content))
    assert (table.column_names, table.num_rows) == (["desk", "total"], 0)


@pytest.mark.parametrize("batch_size", [1, 2, 3, 100])
def test_an_export_names_its_columns_once(host, monkeypatch, batch_size):
    monkeypatch.setattr(host.adapter.controller.export_executor, "batch_size", batch_size)
    file = host.rest.post("/pivot/export", json={"spec": {**SPEC, "rows": ["desk", "pnl"]}, "format": "csv"})
    rows = csv.read_csv(io.BytesIO(file.content)).to_pylist()
    assert [(row["desk"], row["total"]) for row in rows] == [("A", 1.0), ("A", 2.0), ("B", 40.0)]


def _ask(host, kind, payload, table="sales", **state):
    return host.runtime.post("/v1/runtime", json={
        "schemaVersion": 1, "kind": kind, "requestId": uuid.uuid4().hex, "table": table, "payload": payload,
        "state": {"rowFields": ["desk"], "colFields": [], "valConfigs": [{"field": "pnl", "agg": "sum"}], **state}})


@pytest.mark.parametrize("kind, payload", [
    ("data", {"intent": "structural", "start": 0, "end": 50}), ("chart", {"paneId": "p", "requestSignature": "s"}),
    ("export", {"format": "csv"}), ("filter_options", {"columnId": "desk"}),
    ("detail", {"rowPath": "A", "rowFields": ["desk"], "page": 0, "pageSize": 50}),
    ("drill", {"rowPath": "A", "rowFields": ["desk"], "page": 0, "pageSize": 50}),
])
def test_the_runtime_refuses_a_filter_on_an_unknown_column(host, kind, payload):
    answer = _ask(host, kind, payload, filters={"nope": {"type": "eq", "value": 1}})
    assert answer.status_code == 200
    assert (answer.json()["kind"], answer.json()["status"], answer.json()["message"]) == (kind, "error", "unsupported_query")


def test_the_runtime_refuses_an_unknown_value(host):
    answer = _ask(host, "data", {"intent": "structural", "start": 0, "end": 50}, valConfigs=[{"field": "nope", "agg": "sum"}])
    assert (answer.json()["status"], answer.json()["message"]) == ("error", "unsupported_query")


def test_a_filter_menu_of_an_unknown_column_is_refused(host):
    from dash import Dash, html
    from pivot_engine.runtime import register_dash_pivot_transport_callback
    from serverside_pivot import DashTanstackPivot

    from .test_dash_runtime_callbacks import _post_runtime_request

    answer = _ask(host, "filter_options", {"columnId": "nope"}).json()
    assert (answer["status"], answer["message"]) == ("error", "unsupported_query")

    app = Dash(__name__)
    app.layout = html.Div([DashTanstackPivot(id="menu", table="sales")])
    register_dash_pivot_transport_callback(app, lambda: host.service, pivot_id="menu")
    for column, status, options in (("desk", "ok", ["A", "B"]), ("nope", "error", [])):
        answer = _post_runtime_request(app, "menu", {
            "schemaVersion": 1, "kind": "filter_options", "requestId": "1", "table": "sales", "payload": {"columnId": column}})
        assert (answer["status"], answer["payload"]["options"]) == (status, options)
    assert answer["message"] == "unsupported_query"


@pytest.mark.parametrize("change, reason", [
    ({"filters": {"nope": {"type": "eq", "value": 1}}}, "filter on unknown field 'nope'"),
    ({"filters": {"pnl": {"type": "eq", "value": "a lot"}}}, "value 'a lot' is not a number"),
    ({"filters": {"desk": {"type": "eq", "value": {"a": 1}}}}, "cannot be compared with a value of string"),
    ({"rowFields": ["nope"]}, "unknown row fields ['nope']"),
    ({"colFields": ["nope"]}, "unknown column fields ['nope']"),
    ({"valConfigs": [{"field": "nope", "agg": "sum"}]}, "measure 'nope_sum' references unknown column 'nope'"),
    ({"valConfigs": [{"field": "pnl", "agg": "nope"}]}, "aggregation 'nope'"),
    ({"valConfigs": [{"field": "pnl", "agg": "formula", "formula": "pnl / nope"}]}, "references unknown column 'nope'"),
    ({"valConfigs": []}, "at least one measure is required"),
])
def test_a_live_view_that_is_refused_gets_the_reason(host, change, reason):
    from .security.isolation_fixtures import live_endpoints

    state = {"rowFields": ["desk"], "colFields": [], "valConfigs": [{"field": "pnl", "agg": "sum"}], **change}
    for send in live_endpoints(host.adapter, host.policy, lambda: USER).values():
        for action in ("subscribe", "explain"):
            status, answer = send("sales", action, {}, state)
            assert (status, answer["type"], answer["code"]) == (422, "ERROR", "unsupported_query"), answer
            assert reason in answer["message"]


@pytest.mark.parametrize("agg", ["median", "stddev", "string_agg"])
def test_a_measure_that_the_database_cannot_compute_is_refused(tmp_path, agg):
    from .security.isolation_fixtures import live_endpoints

    with sqlite3.connect(tmp_path / "sales.db") as raw:
        raw.execute("CREATE TABLE sales (desk TEXT, pnl REAL)")
        raw.execute("INSERT INTO sales VALUES ('A', 1), ('A', 2), ('B', 40)")
    raw.close()
    adapter = create_tanstack_adapter(f"sqlite:///{tmp_path / 'sales.db'}")
    policy = RuntimeDatasetAuthorizer({"*": {"roles": {"viewer"}, "rowSecurity": {"mode": "global"}}})
    service, app = PivotRuntimeService(adapter_getter=lambda: adapter), FastAPI()
    register_runtime_http_transport(app, lambda: service, current_user_dependency=lambda: USER, dataset_authorizer=policy)
    answers = {}
    for shown in ("sum", agg):
        state = {"rowFields": ["desk"], "colFields": [], "valConfigs": [{"field": "pnl", "agg": shown}]}
        table = _ask(SimpleNamespace(runtime=TestClient(app)), "data", {"intent": "structural", "start": 0, "end": 50}, **state)
        found = [table.json()["message"] if table.json()["status"] == "error" else table.json()["status"]]
        for send in live_endpoints(adapter, policy, lambda: USER).values():
            for action in ("subscribe", "explain"):
                status, answer = send("sales", action, {}, state)
                found.append(answer["code"] if answer.get("type") == "ERROR" else status)
        answers[shown] = found
    adapter.controller.close()
    assert answers == {"sum": ["data", 200, 200, 200, 200], agg: ["unsupported_query"] * 5}


def test_a_table_that_does_not_exist_is_refused(host):
    """And it does not count as a failure of the database, which would stop the requests of everyone."""
    from .security.isolation_fixtures import live_endpoints

    for _ in range(20):
        for kind, payload in (("data", {"intent": "structural", "start": 0, "end": 50}), ("filter_options", {"columnId": "desk"})):
            answer = _ask(host, kind, payload, table="nope").json()
            assert (answer["status"], answer["message"]) == ("error", "unknown_dataset")
    answer = host.rest.post("/pivot", json={**SPEC, "table": "nope"})
    assert (answer.status_code, answer.json()["detail"]["code"]) == (422, "unknown_dataset")
    assert "load_data()" in answer.text  # what to do about it
    state = {"rowFields": ["desk"], "colFields": [], "valConfigs": [{"field": "pnl", "agg": "sum"}]}
    for send in live_endpoints(host.adapter, host.policy, lambda: USER).values():
        status, answer = send("nope", "subscribe", {}, state)
        assert (status, answer["code"]) == (422, "unknown_dataset")
    assert _ask(host, "data", {"intent": "structural", "start": 0, "end": 50}).json()["status"] == "data"
