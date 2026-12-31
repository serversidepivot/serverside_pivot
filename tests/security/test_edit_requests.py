"""A request edits a table only under the grant that the host's edit policy issued for it."""

from __future__ import annotations

import asyncio
import itertools
import uuid
from types import SimpleNamespace

import pyarrow as pa
import pytest
from dash import Dash, html
from serverside_pivot import DashTanstackPivot

from pivot_engine import (
    PivotRequestContext,
    PivotRuntimeService,
    PivotViewState,
    RuntimeDatasetAuthorizer,
    create_tanstack_adapter,
    register_pivot_app,
)
from pivot_engine.runtime.request_factory import RuntimeRequestFactory
from pivot_engine.security import MutationAuthorizationError

from ..edit_support import editing_request

ROWS = [(1, "North", 10.0), (2, "South", 20.0)]
VIEW = {"rowFields": ["region"], "colFields": [], "valConfigs": [{"field": "amount", "agg": "sum"}], "filters": {}}
WINDOW = {"start": 0, "end": 20, "window_seq": 1, "state_epoch": 1, "abort_generation": 0, "session_id": "s",
          "client_instance": "grid", "intent": "viewport"}
SENT = itertools.count(2)  # a grid numbers its requests
EDITS = {
    "an update": {"keyFields": ["id"], "update": [{"id": 1, "amount": 99.0}]},
    "a removal": {"keyFields": ["id"], "remove": [{"id": 2}]},
    "an addition": {"keyFields": ["id"], "add": [{"id": 3, "region": "East", "amount": 5.0}]},
    "an upsert": {"keyFields": ["id"], "upsert": [{"id": 1, "region": "North", "amount": 7.0}]},
    "an undo": {"eventAction": "undo"},
}
STATES = ("rowFields", "colFields", "valConfigs", "filters", "customDimensions", "measureAxis", "sorting", "expanded",
          "immersiveMode", "showRowTotals", "showColTotals", "showSubtotals", "viewMode", "detailMode", "treeConfig",
          "detailConfig", "reportDef", "table", "sortOptions")


@pytest.fixture
def sales():
    adapter = create_tanstack_adapter(f":memory:{uuid.uuid4().hex}")
    adapter.controller.load_data_from_arrow("sales", pa.table({
        "id": [row[0] for row in ROWS], "region": [row[1] for row in ROWS], "amount": [row[2] for row in ROWS]}))
    yield adapter
    adapter.controller.close()


def stored(adapter):
    return adapter.controller.con.con.cursor().execute("SELECT * FROM sales ORDER BY id").fetchall()


def dash_page(adapter, **access):
    """A Dash page with one pivot of ``sales``, and a function that sends that pivot's callback its inputs."""
    app = Dash(__name__)
    app.layout = html.Div([DashTanstackPivot(id="pivot", table="sales")])
    register_pivot_app(app, lambda: adapter, "pivot", **access)
    client = app.server.test_client()

    def send(runtime_request=None, **inputs):
        values = {"runtimeRequest": runtime_request, "cellUpdate": None, "cellUpdates": None, **inputs}
        changed = next(name for name, value in values.items() if value is not None)
        answer = client.post("/_dash-update-component", json={
            "output": "pivot.runtimeResponse",
            "outputs": {"id": "pivot", "property": "runtimeResponse"},
            "inputs": [{"id": "pivot", "property": name, "value": value} for name, value in values.items()],
            "changedPropIds": [f"pivot.{changed}"],
            "state": [{"id": "pivot", "property": name, "value": {**VIEW, "table": "sales"}.get(name)} for name in STATES],
        })
        assert answer.status_code == 200
        return answer.get_json()["response"]["pivot"]["runtimeResponse"]

    return send


def request(kind, payload):
    return {"schemaVersion": 1, "kind": kind, "requestId": uuid.uuid4().hex, "table": "sales", "state": {},
            "payload": {**WINDOW, "window_seq": next(SENT), **payload}}


def signed_in(**operations):
    viewer = SimpleNamespace(id="ann", role="viewer", attributes={})
    policy = RuntimeDatasetAuthorizer({"sales": {"roles": {"viewer"}, "rowSecurity": {"mode": "global"}, **operations}})
    return {"runtime_dataset_authorizer": policy, "runtime_principal_getter": lambda _request: viewer}


ACCESS = {
    "the development choice of the README": lambda: {"dev_unauthenticated": True},
    "a signed-in user who may read": lambda: signed_in(operations={"read"}),
    "a signed-in user of a policy with every operation": signed_in,
}


@pytest.mark.parametrize("access", ACCESS)
@pytest.mark.parametrize("edit", EDITS)
def test_a_dash_page_reads_its_table_and_edits_nothing(sales, monkeypatch, access, edit):
    monkeypatch.delenv("PIVOT_DEV_UNAUTHENTICATED", raising=False)
    send = dash_page(sales, **ACCESS[access]())

    shown = send(request("data", {"intent": "structural", "needs_col_schema": True}))
    assert shown["status"] == "data" and {row.get("region") for row in shown["payload"]["data"]} >= {"North", "South"}

    answer = send(request("transaction", EDITS[edit]))
    assert answer["status"] == "error" and "transaction" not in answer["payload"]
    assert stored(sales) == ROWS


@pytest.mark.parametrize("inputs", [
    {"cellUpdate": {"rowId": "North", "colId": "amount_sum", "value": 99.0}},
    {"cellUpdates": [{"rowId": "North", "colId": "amount_sum", "value": 99.0}]},
    {"runtime_request": request("update", {"rowId": "North", "colId": "amount_sum", "value": 99.0})},
], ids=["cellUpdate", "cellUpdates", "an update request"])
def test_a_cell_value_sent_to_a_dash_page_changes_nothing(sales, monkeypatch, inputs):
    monkeypatch.delenv("PIVOT_DEV_UNAUTHENTICATED", raising=False)
    send = dash_page(sales, dev_unauthenticated=True)

    assert send(**inputs)["status"] == "error"
    assert stored(sales) == ROWS


def edit_of(service, context, **state):
    view = PivotViewState(row_fields=["region"], val_configs=[{"field": "amount", "agg": "sum"}], **state)
    return asyncio.run(service.process_async(view, context))


@pytest.mark.parametrize("trigger, state", [
    ("pivot.runtimeRequest", {"transaction_request": EDITS["an update"]}),
    ("pivot.runtimeRequest", {"transaction_request": EDITS["a removal"]}),
    ("pivot.runtimeRequest", {"transaction_request": EDITS["an undo"]}),
    ("pivot.viewport", {"transaction_request": EDITS["an update"]}),
    ("pivot.cellUpdates", {"cell_updates": [{"rowId": "North", "colId": "amount_sum", "value": 99.0}]}),
], ids=["an update", "a removal", "an undo", "an update beside a read", "cell values"])
def test_the_runtime_service_refuses_an_edit_that_has_no_grant(sales, trigger, state):
    service = PivotRuntimeService(adapter_getter=lambda: sales)
    context = PivotRequestContext.from_frontend(table="sales", trigger_prop=trigger, viewport=dict(WINDOW))

    with pytest.raises(MutationAuthorizationError):
        edit_of(service, context, **state)
    assert stored(sales) == ROWS


def test_the_runtime_service_applies_an_edit_under_its_grant(sales):
    service = PivotRuntimeService(adapter_getter=lambda: sales)
    context = editing_request(table="sales", trigger_prop="pivot.runtimeRequest", viewport=dict(WINDOW))

    answer = edit_of(service, context, transaction_request=EDITS["an update"])

    assert answer.transaction_result["applied"]["update"] == 1
    assert stored(sales) == [(1, "North", 99.0), ROWS[1]]


def test_server_code_edits_through_the_adapter(sales):
    """The adapter is the entry of the application's own code; a request reaches it through the runtime service."""
    view = PivotViewState(row_fields=["region"], val_configs=[{"field": "amount", "agg": "sum"}])
    request = RuntimeRequestFactory.build_request(view, PivotRequestContext(table="sales"))

    answer = asyncio.run(sales.handle_transaction(request, EDITS["an update"]))

    assert answer["applied"]["update"] == 1
    assert stored(sales) == [(1, "North", 99.0), ROWS[1]]
