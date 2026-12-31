"""One answer carries at most the rows that the server allows: ``PIVOT_ANSWER_MAX_ROWS``, on every route that
answers with a window of rows. The answer still tells how many rows there are, so a grid reads on."""

from __future__ import annotations

import io
import uuid

import pyarrow as pa
import pytest
from dash import Dash, html
from fastapi import FastAPI
from fastapi.testclient import TestClient
from serverside_pivot import DashTanstackPivot

import pivot_engine.complete_rest_api as rest_api
import pivot_engine.security as security
from pivot_engine import (
    PivotRuntimeService,
    RuntimeDatasetAuthorizer,
    create_tanstack_adapter,
    register_pivot_app,
    register_runtime_http_transport,
    register_ssrm_api,
)
from pivot_engine.answer_limits import DEFAULT_ANSWER_MAX_ROWS, answer_max_rows
from pivot_engine.complete_rest_api import CompletePivotAPI
from pivot_engine.runtime import PivotRequestContext
from pivot_engine.runtime.subscription_service import build_viewport_window_from_payload
from pivot_engine.security import User

MOST = 50  # the maximum of these tests
GROUPS = 300
EVERY_ROW = 10 ** 9
VIEWER = User(id="ann", username="ann", role="viewer", attributes={})
POLICY = {"orders": {"roles": {"viewer"}, "operations": {"read", "export"}, "rowSecurity": {"mode": "global"}}}
VIEW = {"rowFields": ["k"], "colFields": [], "valConfigs": [{"field": "v", "agg": "sum"}], "filters": {},
        "showColTotals": False}
TREE = {**VIEW, "viewMode": "tree", "expanded": True,
        "treeConfig": {"sourceType": "adjacency", "idField": "k", "parentIdField": "parent", "labelField": "label",
                       "valueFields": ["v"]}}
REPORT = {**VIEW, "viewMode": "report", "reportDef": {"root": {"field": "k"}}}
SPEC = {"table": "orders", "rows": ["k"], "columns": [], "filters": [], "totals": False,
        "measures": [{"field": "v", "agg": "sum", "alias": "v_sum"}]}
GRID = {"rowGroupCols": [{"id": "k", "field": "k"}], "valueCols": [{"id": "v", "field": "v", "aggFunc": "sum"}],
        "pivotCols": [], "pivotMode": False, "groupKeys": [], "filterModel": {}, "sortModel": []}
RECORDS = {**GRID, "rowGroupCols": [], "valueCols": []}


@pytest.fixture(autouse=True)
def a_maximum_of_fifty_rows(monkeypatch):
    monkeypatch.setenv("PIVOT_ANSWER_MAX_ROWS", str(MOST))


@pytest.fixture
def adapter():
    """``orders``: 300 groups ``k`` of one row each. Each row is also a node under the first one."""
    adapter = create_tanstack_adapter(f":memory:{uuid.uuid4().hex}")
    adapter.controller.load_data_from_arrow("orders", pa.table({
        "k": list(range(GROUPS)), "parent": [None] + [0] * (GROUPS - 1),
        "label": [f"node {number}" for number in range(GROUPS)], "v": [1.0] * GROUPS}))
    yield adapter
    adapter.controller.close()


@pytest.fixture
def runtime(adapter):
    """``runtime(kind, payload, view)``: the payload of the answer of ``/v1/runtime``, with its rows."""
    app, service = FastAPI(), PivotRuntimeService(adapter_getter=lambda: adapter)
    policy = RuntimeDatasetAuthorizer(POLICY)
    register_runtime_http_transport(app, lambda: service, current_user_dependency=lambda: VIEWER,
                                    dataset_authorizer=policy)
    register_ssrm_api(app, lambda: service, current_user_dependency=lambda: VIEWER, dataset_authorizer=policy)
    client = TestClient(app)

    def ask(kind, payload, view=VIEW):
        answer = client.post("/v1/runtime", json={
            "schemaVersion": 1, "kind": kind, "requestId": uuid.uuid4().hex, "table": "orders", "state": view,
            "payload": payload})
        assert answer.status_code == 200, answer.text
        body = answer.json()
        assert body["status"] != "error", body
        payload = body["payload"]
        if payload.get("payloadRef") and kind != "export":  # rows that are sent beside the answer
            payload = {**payload, **client.get(payload["payloadRef"]["url"]).json()}
        return payload

    ask.client = client
    return ask


def window(first=0, last=EVERY_ROW, **more):
    return {"start": first, "end": last, "intent": "structural", **more}


def groups(rows, name="k"):
    return [row[name] for row in rows]


# --------------------------------------------------------------------- the runtime API


@pytest.mark.parametrize("first", [0, 120])
def test_a_table_gets_the_first_rows_of_its_window_and_the_number_of_all_rows(runtime, first):
    answer = runtime("data", window(first))
    assert len(answer["data"]) == MOST
    assert (answer["dataOffset"], answer["rowCount"]) == (first, GROUPS)
    assert answer["data"] == runtime("data", window(first, first + MOST - 1))["data"]
    assert len(runtime("data", window(first, first + 19))["data"]) == 20, "a window within the maximum is whole"


def test_a_grid_reads_every_row_window_after_window(runtime):
    seen, windows, total = [], 0, GROUPS
    while len(seen) < total:
        answer = runtime("data", window(len(seen)))
        seen += groups(answer["data"], "_id")
        windows, total = windows + 1, answer["rowCount"]
    assert len(seen) == len(set(seen)) == GROUPS
    assert windows == GROUPS // MOST


def test_a_request_without_a_window_gets_a_first_page_within_the_maximum(runtime):
    assert len(runtime("data", {"intent": "structural"})["data"]) == MOST


def test_a_chart_gets_the_first_rows_of_its_window(runtime):
    answer = runtime("chart", window(intent="chart"))
    assert len(answer["rows"]) == MOST
    assert (answer["rowStart"], answer["rowEnd"], answer["totalRows"]) == (0, MOST - 1, GROUPS)


@pytest.mark.parametrize("payload", [window(), {"intent": "structural"}], ids=["a window", "no window"])
def test_a_tree_gets_the_first_rows_of_its_window(runtime, payload):
    answer = runtime("data", payload, TREE)
    assert (len(answer["data"]), answer["rowCount"]) == (MOST, GROUPS)


@pytest.mark.parametrize("payload", [window(), {"intent": "structural"}], ids=["a window", "no window"])
def test_a_report_gets_the_first_rows_of_its_window(runtime, payload):
    answer = runtime("data", payload, REPORT)
    assert (len(answer["data"]), answer["rowCount"]) == (MOST, GROUPS)


def test_a_page_of_detail_rows_has_at_most_the_rows_of_one_answer(runtime):
    answer = runtime("detail", {"rowPath": "0", "rowFields": [], "page": 0, "pageSize": EVERY_ROW}, TREE)
    assert (len(answer["rows"]), answer["pageSize"]) == (MOST, MOST)
    assert answer["totalRows"] > MOST


def test_a_dash_page_gets_the_first_rows_of_its_window(adapter, monkeypatch):
    monkeypatch.setenv("PIVOT_RUNTIME_PAYLOAD_REFS", "0")
    monkeypatch.setenv("PIVOT_RUNTIME_INITIAL_ROWS", "500")
    app = Dash(__name__)
    app.layout = html.Div([DashTanstackPivot(id="pivot", table="orders")])
    register_pivot_app(app, lambda: adapter, "pivot", dev_unauthenticated=True)
    client = app.server.test_client()

    def ask(runtime_request):
        values = {**VIEW, "table": "orders", "runtimeRequest": runtime_request}
        entry = app.callback_map["pivot.runtimeResponse"]
        answer = client.post("/_dash-update-component", json={
            "output": "pivot.runtimeResponse", "outputs": {"id": "pivot", "property": "runtimeResponse"},
            "changedPropIds": ["pivot.runtimeRequest"] if runtime_request else [],
            "inputs": [{**item, "value": values.get(item["property"])} for item in entry["inputs"]],
            "state": [{**item, "value": values.get(item["property"])} for item in entry["state"]]})
        return answer.get_json()["response"]["pivot"]["runtimeResponse"]["payload"]

    asked = ask({"schemaVersion": 1, "kind": "data", "requestId": "r1", "table": "orders", "state": {},
                 "payload": window(session_id="s", client_instance="grid", window_seq=1, state_epoch=1)})
    first_of_the_page = ask(None)  # the request of a page that opens: PIVOT_RUNTIME_INITIAL_ROWS rows
    for answer in (asked, first_of_the_page):
        rows = [row for row in answer["data"] if "_colorScaleStats" not in row]
        assert (len(rows), answer["rowCount"]) == (MOST, GROUPS)


# --------------------------------------------------------------------- AG Grid, live views, REST


@pytest.mark.parametrize("grid", [GRID, RECORDS], ids=["groups", "records"])
@pytest.mark.parametrize("block", [{"startRow": 0, "endRow": EVERY_ROW}, {"startRow": 120, "endRow": EVERY_ROW}, {}],
                         ids=["a block", "a block further down", "no block"])
def test_ag_grid_gets_the_first_rows_of_its_block(runtime, grid, block):
    answer = runtime.client.post("/v1/ssrm/orders/rows", json={**grid, **block})
    assert answer.status_code == 200, answer.text
    first = block.get("startRow", 0)
    assert len(answer.json()["rowData"]) == MOST and answer.json()["rowCount"] == GROUPS
    within = runtime.client.post("/v1/ssrm/orders/rows", json={**grid, "startRow": first, "endRow": first + MOST})
    assert answer.json()["rowData"] == within.json()["rowData"]


def test_a_live_view_shows_the_first_rows_of_its_window(runtime):
    def live(action, **payload):
        answer = runtime.client.post("/v1/runtime/subscription", json={
            "table": "orders", "action": action, "payload": payload,
            "state": {**VIEW, "valConfigs": [{"field": "v", "agg": "sum", "alias": "v_sum"}]}})
        assert answer.status_code == 200, answer.text
        return answer.json()

    opened = live("subscribe", start=0, end=EVERY_ROW)
    assert (len(opened["rows"]), opened["dataOffset"], opened["rowCount"]) == (MOST, 0, GROUPS)
    moved = live("modify_viewport", subscriptionId=opened["subscriptionId"], start=120, end=EVERY_ROW)
    assert (len(moved["rows"]), moved["dataOffset"], moved["rowCount"]) == (MOST, 120, GROUPS)


def test_the_window_of_a_live_view_has_at_most_the_rows_of_one_answer():
    """One function reads the window of every live route: subscribe, a moved window, and the event stream."""
    def rows(**payload):
        asked = build_viewport_window_from_payload(payload, {})
        return asked.start_row, asked.end_row

    assert rows(start=0, end=EVERY_ROW) == (0, MOST - 1)
    assert rows(startRow=120, endRow=EVERY_ROW) == (120, 120 + MOST - 1)
    assert rows(start=10, end=29) == (10, 29)
    assert rows() == (0, 47)


@pytest.fixture
def rest(adapter):
    api = CompletePivotAPI(adapter.controller, dataset_authorizer=RuntimeDatasetAuthorizer(POLICY))

    async def current_user():
        return VIEWER

    api.app.dependency_overrides[rest_api.get_current_user] = current_user
    api.app.dependency_overrides[security.get_current_user] = current_user
    client = TestClient(api.get_app())

    def post(path, body, status=200, **headers):
        answer = client.post(path, json=body, headers=headers)
        assert answer.status_code == status, answer.text
        return answer

    return post


@pytest.mark.parametrize("path", ["/pivot/hierarchical", "/pivot/progressive-load", "/pivot/pruned-hierarchical",
                                  "/pivot/intelligent-prefetch", "/pivot/batch-load"])
def test_a_rest_hierarchy_is_answered_with_its_first_rows(rest, path):
    data = rest(path, {"spec": SPEC, "expanded_paths": []}).json()["data"]
    assert (len(data["rows"]), data["total_rows"]) == (MOST, GROUPS)


def test_a_rest_window_is_answered_with_its_first_rows(rest):
    body = rest("/pivot/virtual-scroll", {"spec": SPEC, "expanded_paths": [], "start_row": 120,
                                          "end_row": EVERY_ROW}).json()
    assert (len(body["data"]["rows"]), body["data"]["total_rows"]) == (MOST, GROUPS)
    assert body["metadata"] == {"start_row": 120, "end_row": 120 + MOST - 1, "range_size": MOST - 1}
    within = rest("/pivot/virtual-scroll", {"spec": SPEC, "expanded_paths": [], "start_row": 120, "end_row": 139})
    assert within.json()["metadata"] == {"start_row": 120, "end_row": 139, "range_size": 19}
    assert within.json()["data"]["rows"] == body["data"]["rows"][:20]


@pytest.mark.parametrize("path", ["/pivot", "/pivot/streaming-aggregation"])
@pytest.mark.parametrize("limit", [None, 0, EVERY_ROW], ids=["no limit", "zero", "a large limit"])
def test_a_rest_pivot_is_answered_with_at_most_the_rows_of_one_answer(rest, path, limit):
    assert len(rest(path, {**SPEC, "limit": limit}).json()["data"]["rows"]) == MOST
    assert len(rest(path, {**SPEC, "limit": 20}).json()["data"]["rows"]) == 20


def test_a_rest_pivot_as_arrow_has_at_most_the_rows_of_one_answer(rest):
    answer = rest("/pivot", {**SPEC, "limit": None}, Accept="application/vnd.apache.arrow.stream")
    assert pa.ipc.open_stream(io.BytesIO(answer.content)).read_all().num_rows == MOST


@pytest.mark.parametrize("pagination", [
    {"pageSize": EVERY_ROW}, {"pageSize": 0}, {"pageSize": 1e12}, {"pageSize": "all"}, {"pageSize": None}, {}, None,
], ids=["a large page", "zero", "a large number", "a word", "null", "no size", "no page"])
def test_a_rest_tanstack_answer_is_complete_or_refused(rest, pagination):
    """This route has no second page, so it never passes the first rows off as all of them. The grand total is one row
    on top of the maximum."""
    def ask(groups, pagination, status=200):
        return rest("/pivot/tanstack", {
            "operation": "get_data", "table": "orders", "grouping": ["k"], "pagination": pagination,
            "columns": [{"id": "k"}, {"id": "v_sum", "aggregationField": "v", "aggregationFn": "sum"}],
            "filters": {"k": {"type": "lt", "value": groups}}}, status).json()

    for groups in (3, MOST - 1, MOST):
        answer = ask(groups, pagination)["data"]
        assert len(answer["data"]) == answer["total_rows"] == groups + 1
        assert answer["data"][-1]["v_sum"] == groups
    for groups in (MOST + 1, GROUPS):
        refused = ask(groups, pagination, status=422)["detail"]
        assert refused["code"] == "answer_too_long"
        assert "PIVOT_ANSWER_MAX_ROWS" in refused["reasons"][0]
        assert len(ask(groups, {"pageSize": 20})["data"]["data"]) == 20


# --------------------------------------------------------------------- the maximum itself


def test_an_export_has_its_own_limit(runtime):
    assert len(runtime("data", window())["data"]) == MOST
    exported = runtime("export", {"format": "csv", "allRows": True})
    lines = runtime.client.get(exported["payloadRef"]["url"]).text.strip().splitlines()
    assert len(lines) == GROUPS + 1, "a line for every group, under the header"


@pytest.mark.parametrize("setting, most", [
    (None, DEFAULT_ANSWER_MAX_ROWS), ("2500", 2500), ("0", DEFAULT_ANSWER_MAX_ROWS), ("-5", DEFAULT_ANSWER_MAX_ROWS),
    ("many", DEFAULT_ANSWER_MAX_ROWS),
])
def test_the_maximum_is_one_setting_of_the_server(monkeypatch, setting, most):
    monkeypatch.delenv("PIVOT_ANSWER_MAX_ROWS")
    if setting is not None:
        monkeypatch.setenv("PIVOT_ANSWER_MAX_ROWS", setting)

    assert answer_max_rows() == most
    asked = PivotRequestContext.from_frontend(table="orders", trigger_prop="grid.viewport", viewport=window(30))
    assert (asked.start_row, asked.end_row) == (30, 30 + most - 1)


def test_the_default_maximum_is_well_above_the_windows_of_the_grids():
    """The built-in grid asks for at most three blocks of at most 1,024 rows (``cacheBlockSize``), an analysis
    for pages of 256 rows, a chart for the rows of its panel, and AG Grid for blocks of 100 rows."""
    largest_window_of_a_grid = 3 * 1024
    assert DEFAULT_ANSWER_MAX_ROWS >= 3 * largest_window_of_a_grid
