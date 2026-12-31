"""A view's own filter and its user's row right are both conditions on the records: a filter only narrows a right.

The user below may see desks A and B. Each amount is another power of two, so a total names its records.
"""

from __future__ import annotations

import asyncio
import csv
import io
import uuid
from types import SimpleNamespace

import pyarrow as pa
import pytest
from fastapi import FastAPI
from fastapi.testclient import TestClient

from pivot_engine import (
    PivotRuntimeService,
    RuntimeDatasetAuthorizer,
    create_tanstack_adapter,
    register_runtime_http_transport,
)
from pivot_engine.complete_rest_api import CompletePivotAPI
from pivot_engine.runtime import PivotRequestContext, PivotViewState
from pivot_engine.runtime.ssrm_service import register_ssrm_api
from pivot_engine.security import User, apply_rls_to_spec, get_current_user
from pivot_engine.types.pivot_spec import PivotSpec

DESKS = {1: "A", 2: "A", 4: "B", 8: "a", 16: "C", 32: None}  # amount -> desk
USER = User(id="ann", username="ann", role="viewer", attributes={"desks": ["A", "B"]})
STATE = {"rowFields": ["fund", "desk"], "colFields": [], "valConfigs": [{"field": "amount", "agg": "sum"}],
         "expanded": True, "showColTotals": True}


def _every(**condition):
    return {"desk": {"operator": "AND", "conditions": [condition]}}


def _text(**model):
    return {"desk": {"filterType": "text", **model}}


# The view's filter, the same one as AG Grid writes it (None: it has no such filter), and the amounts it leaves.
FILTERS = {
    "no filter": ({}, {}, {1, 2, 4}),
    "a desk of the right": (_every(type="eq", value="A"), _text(type="equals", filter="A"), {1, 2}),
    "a desk outside the right": (_every(type="eq", value="C"), _text(type="equals", filter="C"), set()),
    "another desk than": (_every(type="ne", value="A"), _text(type="notEqual", filter="A"), {4}),
    "no desk": (_every(type="empty"), _text(type="blank"), set()),
    "a desk": (_every(type="is_not_null"), _text(type="notBlank"), {1, 2, 4}),
    "a text": (_every(type="contains", value="a"), _text(type="contains", filter="a"), {1, 2}),
    "a text outside the right": (_every(type="contains", value="c"), _text(type="contains", filter="c"), set()),
    "a list": (_every(type="in", value=["B", "C", None]), {"desk": {"filterType": "set", "values": ["B", "C", None]}}, {4}),
    "a list outside the right": (_every(type="in", value=["C", None]), {"desk": {"filterType": "set", "values": ["C"]}}, set()),
    "one or another": ({"desk": {"operator": "OR", "conditions": [{"type": "eq", "value": "C"}, {"type": "eq", "value": "B"}]}},
                       {"desk": {"filterType": "text", "operator": "OR", "conditions": [
                           {"filterType": "text", "type": "equals", "filter": "C"},
                           {"filterType": "text", "type": "equals", "filter": "B"}]}}, {4}),
    "a typed text": ({"desk": "b"}, None, {4}),
    "the search": ({"global": "b"}, None, {4}),
    "a search outside the right": ({"global": "c"}, None, set()),
}


@pytest.fixture(scope="module")
def app():
    adapter = create_tanstack_adapter(f":memory:{uuid.uuid4().hex}")
    adapter.controller.load_data_from_arrow("trades", pa.table({
        "fund": ["F"] * len(DESKS), "desk": list(DESKS.values()), "amount": list(DESKS)}))
    policy = RuntimeDatasetAuthorizer({"trades": {
        "roles": {"viewer"}, "operations": {"read", "export"}, "rowSecurity": {"mode": "claims", "claims": {"desks": "desk"}}}})
    service = PivotRuntimeService(adapter_getter=lambda: adapter)
    api = FastAPI()
    register_runtime_http_transport(api, lambda: service, current_user_dependency=lambda: USER, dataset_authorizer=policy)
    register_ssrm_api(api, lambda: service, current_user_dependency=lambda: USER, dataset_authorizer=policy)
    rest = CompletePivotAPI(adapter.controller, dataset_authorizer=policy)
    rest.app.dependency_overrides[get_current_user] = lambda: USER
    yield SimpleNamespace(client=TestClient(api), rest=TestClient(rest.app), service=service, policy=policy)
    adapter.controller.close()


def _ask(app, kind, filters, payload):
    answer = app.client.post("/v1/runtime", json={
        "schemaVersion": 1, "kind": kind, "requestId": uuid.uuid4().hex, "table": "trades", "payload": payload,
        "state": {**STATE, "filters": filters}})
    assert answer.status_code == 200, answer.text
    assert answer.json()["status"] not in ("error", "stale"), answer.text
    return answer.json()["payload"]


def _amounts(rows):
    """The amounts behind the leaves of a view."""
    return _in(sum(int(row["amount_sum"]) for row in rows if row.get("desk") and row.get("amount_sum") is not None))


def _in(total):
    return {amount for amount in DESKS if total & amount}


def of_the_table(app, filters):
    rows = _ask(app, "data", filters, {"intent": "structural", "start": 0, "end": 50})["data"]
    totals = [row["amount_sum"] for row in rows if row["_id"] == "Grand Total" and row["amount_sum"] is not None]
    assert totals == ([sum(_amounts(rows))] if _amounts(rows) else []), "the total is the one of the rows"
    return _amounts(rows)


def of_the_table_in_dash(app, filters):
    grant = app.policy.authorize(principal=USER, table="trades", operation="read")
    state = PivotViewState(row_fields=["fund", "desk"], col_fields=[], val_configs=STATE["valConfigs"], filters=filters,
                           expanded=True)
    context = PivotRequestContext(table="trades", trigger_prop="pivot.viewport", start_row=0, end_row=50, viewport_active=True,
                                  needs_col_schema=True, include_grand_total=True, principal=USER, row_scope=grant)
    return _amounts(asyncio.run(app.service.process_async(state, context)).data)


def of_the_live_view(app, filters):
    frame = app.client.post("/v1/runtime/subscription", json={
        "table": "trades", "action": "subscribe", "payload": {}, "state": {**STATE, "expanded": {"F": True}, "filters": filters}})
    assert frame.status_code == 200, frame.text
    return _amounts(frame.json()["rows"])


def of_the_chart(app, filters):
    rows = _ask(app, "chart", filters, {"paneId": "p", "requestSignature": "s"})["rows"]
    return _in(sum(row["amount_sum"] or 0 for row in rows))  # one bar for the fund


def of_the_records(app, filters):
    rows = _ask(app, "detail", filters, {"rowPath": "F", "rowFields": ["fund"], "page": 0, "pageSize": 50})["rows"]
    return {row["amount"] for row in rows}


def of_the_drill_through(app, filters):
    rows = _ask(app, "drill", filters, {"rowPath": "F", "rowFields": ["fund"], "page": 0, "pageSize": 50})["rows"]
    return {row["amount"] for row in rows}


def of_the_export(app, filters):
    file = app.client.get(_ask(app, "export", filters, {"format": "csv"})["payloadRef"]["url"])
    rows = list(csv.DictReader(io.StringIO(file.content.decode("utf-8-sig"))))
    return _in(sum(int(row["amount"] or 0) for row in rows if row["Fund/Desk"] not in ("F", "Grand Total")))


def of_a_filter_menu(app, filters):
    return set(_ask(app, "filter_options", filters, {"columnId": "amount", "limit": 50})["options"] or [])


@pytest.mark.parametrize("name", FILTERS)
@pytest.mark.parametrize("answer", [
    of_the_table, of_the_table_in_dash, of_the_live_view, of_the_chart, of_the_records, of_the_drill_through, of_the_export,
    of_a_filter_menu,
], ids=lambda answer: answer.__name__)
def test_a_record_satisfies_the_filter_and_the_right(app, answer, name):
    filters, _, amounts = FILTERS[name]
    if answer is of_a_filter_menu and "global" in filters:
        pytest.skip("a menu lists the values under the filters of the columns, not under the search")
    assert answer(app, filters) == amounts


@pytest.mark.parametrize("name", [name for name, (_, model, _) in FILTERS.items() if model is not None])
def test_ag_grid_gives_the_same_answer(app, name):
    _, model, amounts = FILTERS[name]
    request = {"startRow": 0, "endRow": 50, "rowGroupCols": [{"id": "desk", "field": "desk"}], "groupKeys": [],
               "valueCols": [{"id": "amount", "field": "amount", "aggFunc": "sum"}], "pivotCols": [], "pivotMode": False,
               "sortModel": [], "filterModel": model}
    groups = app.client.post("/v1/ssrm/trades/rows", json=request)
    assert groups.status_code == 200, groups.text
    assert sum(row["amount"] for row in groups.json()["rowData"]) == sum(amounts)
    records = app.client.post("/v1/ssrm/trades/rows", json={**request, "rowGroupCols": []}).json()
    assert {row["amount"] for row in records["rowData"]} == amounts
    menu = app.client.post("/v1/ssrm/trades/filter-values", json={"field": "amount", "filterModel": model}).json()
    assert set(menu["values"]) == amounts


def test_the_menu_of_the_column_offers_the_values_of_the_right(app):
    """Whatever the column's own filter is: it is the choice that the menu changes."""
    for filters, model, _ in FILTERS.values():
        if "global" not in filters:
            assert _ask(app, "filter_options", filters, {"columnId": "desk", "limit": 50})["options"] == ["A", "B"]
        if model is not None:
            menu = app.client.post("/v1/ssrm/trades/filter-values", json={"field": "desk", "filterModel": model}).json()
            assert menu["values"] == ["A", "B"]


@pytest.mark.parametrize("op, value, amounts", [("=", "A", {1, 2}), ("=", "C", set()), ("!=", "A", {4}), ("in", ["B", "C"], {4}),
                                                ("is_null", None, set()), ("contains", "a", {1, 2})])
def test_the_rest_interface_gives_the_same_answer(app, op, value, amounts):
    answer = app.rest.post("/pivot", json={
        "table": "trades", "rows": ["desk"], "measures": [{"field": "amount", "agg": "sum", "alias": "amount_sum"}],
        "filters": [{"field": "desk", "op": op, "value": value}]})
    assert answer.status_code == 200, answer.text
    table = answer.json()["data"]
    assert _amounts([dict(zip(table["columns"], row, strict=True)) for row in table["rows"]]) == amounts


def test_flight_keeps_the_filters_of_the_view_beside_the_right(app):
    from pivot_engine.flight_server import PivotFlightServer

    grant = app.policy.authorize(principal=USER, table="trades", operation="read")
    own = {"field": "desk", "op": "=", "value": "A"}
    table, spec = PivotFlightServer._scope_pivot_spec(SimpleNamespace(_require_auth=True), {"table": "trades", "filters": [own]}, grant)
    assert table == "trades"
    assert spec["filters"] == [own, {"field": "desk", "op": "in", "value": ["A", "B"], "caseSensitive": True}]


def test_a_right_is_added_once(app):
    grant = app.policy.authorize(principal=USER, table="trades", operation="read")
    for filters, _, _ in FILTERS.values():
        once = grant.apply_to_filters(filters)
        assert grant.apply_to_filters(once) == once


@pytest.mark.parametrize("value", ["A", ["A"], {"A"}])
def test_a_right_from_the_attributes_of_a_user_compares_letter_case(value):
    """Server code can hand a user to the engine without a policy: the attributes are then the right."""
    adapter = create_tanstack_adapter(f":memory:{uuid.uuid4().hex}")
    try:
        adapter.controller.load_data_from_arrow("trades", pa.table({"desk": list(DESKS.values()), "amount": list(DESKS)}))
        user = User(id="ann", username="ann", role="viewer", attributes={"desk": value})
        request = PivotSpec(table="trades", rows=["desk"], filters=[])
        assert [f["value"] for f in apply_rls_to_spec(request, user).filters] == ["A"]
        rows = asyncio.run(adapter.handle_request(_grouped_by_desk(), user=user)).data
        assert _amounts(rows) == {1, 2}
    finally:
        adapter.controller.close()


def _grouped_by_desk():
    from pivot_engine.types.tanstack import TanStackOperation, TanStackRequest

    return TanStackRequest(
        operation=TanStackOperation.GET_DATA, table="trades", filters={}, sorting=[], grouping=["desk"], aggregations=[],
        columns=[{"id": "desk"}, {"id": "amount_sum", "aggregationField": "amount", "aggregationFn": "sum"}],
        pagination={"pageIndex": 0, "pageSize": 100})
