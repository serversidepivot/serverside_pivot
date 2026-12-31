"""A figure that is infinite, or that is not a number, is an empty cell of the answer on every host."""

from __future__ import annotations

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

VIEWER = SimpleNamespace(id="ann", role="viewer", attributes={})
WINDOW = {"start": 0, "end": 20, "intent": "structural", "needs_col_schema": True}


@pytest.fixture
def ask():
    """``ask(kind, payload, *measures)``: the answer of the FastAPI host to a request on a table whose column
    ``x`` holds an infinite value in group ``a`` and a value that is not a number in group ``c``."""
    adapter = create_tanstack_adapter(f":memory:{uuid.uuid4().hex}")
    adapter.controller.load_data_from_arrow("figures", pa.table({
        "g": ["a", "a", "b", "c", "c"],
        "x": pa.array([1.0, float("inf"), 2.0, float("nan"), 3.0], pa.float64()),
        "y": [1.0, 2.0, 3.0, 4.0, 5.0],
    }))
    service = PivotRuntimeService(adapter_getter=lambda: adapter)
    app = FastAPI()
    gateway = register_runtime_http_transport(
        app, lambda: service, current_user_dependency=lambda: VIEWER,
        dataset_authorizer=RuntimeDatasetAuthorizer({
            "figures": {"roles": {"viewer"}, "operations": {"read"}, "rowSecurity": {"mode": "global"}}}))
    client = TestClient(app)
    sent = iter(range(2, 1000))

    def read(kind, payload, *measures):
        number = next(sent)
        answer = client.post("/v1/runtime", json={
            "schemaVersion": 1, "kind": kind, "requestId": f"r{number}", "table": "figures", "windowSeq": number,
            "state": {"rowFields": ["g"], "colFields": [], "filters": {}, "sorting": [], "expanded": {},
                      "valConfigs": [{"field": field, "agg": agg} for field, agg in measures]},
            "payload": payload,
        })
        assert answer.status_code == 200, answer.text
        return answer.json()

    yield read
    gateway.close()
    adapter.controller.close()


def by_group(rows, figure):
    return {row["_path"]: row.get(figure) for row in rows if not row.get("_isTotal")}


@pytest.mark.parametrize("agg", ["sum", "max", "avg", "min"])
def test_a_figure_that_is_no_finite_number_is_an_empty_cell(ask, agg):
    answer = ask("data", WINDOW, ("x", agg), ("y", "sum"))
    assert answer["status"] == "data"
    rows = answer["payload"]["data"]
    assert by_group(rows, "y_sum") == {"a": 3.0, "b": 3.0, "c": 9.0}
    figures = by_group(rows, f"x_{agg}")
    assert figures["b"] == 2.0
    assert all(value is None or isinstance(value, (int, float)) for value in figures.values())
    assert figures["a"] is None or figures["a"] == 1.0


def test_the_colour_scale_of_such_a_view_has_finite_bounds_or_none(ask):
    stats = ask("data", WINDOW, ("x", "sum"))["payload"]["colorScaleStats"]
    bounds = [bound for column in stats["byCol"].values() for bound in column.values()] + list((stats["table"] or {}).values())
    assert all(bound is None or isinstance(bound, (int, float)) for bound in bounds)


def test_a_chart_of_such_a_view_is_answered(ask):
    answer = ask("chart", {**WINDOW, "intent": "chart", "chartType": "bar"}, ("x", "sum"))
    assert answer["status"] == "chart_data"
    assert by_group(answer["payload"]["rows"], "x_sum")["b"] == 2.0


def test_the_rows_behind_such_a_cell_are_answered(ask):
    answer = ask("drill", {"row_path": "a", "row_fields": ["g"], "page": 0, "page_size": 5}, ("x", "sum"))
    assert answer["status"] == "drillthrough"
    assert sorted((row["x"] is None, row["y"]) for row in answer["payload"]["rows"]) == [(False, 1.0), (True, 2.0)]


def test_a_large_answer_fetched_from_the_payload_route_is_json_that_a_browser_reads():
    import json

    adapter = create_tanstack_adapter(f":memory:{uuid.uuid4().hex}")
    adapter.controller.load_data_from_arrow("figures", pa.table({
        "g": [f"group {number:03d}" for number in range(300)],
        "x": pa.array([float("inf") if number % 7 == 0 else float(number) for number in range(300)], pa.float64()),
    }))
    service = PivotRuntimeService(adapter_getter=lambda: adapter)
    app = FastAPI()
    gateway = register_runtime_http_transport(
        app, lambda: service, current_user_dependency=lambda: VIEWER, inline_payload_bytes=1,
        dataset_authorizer=RuntimeDatasetAuthorizer({
            "figures": {"roles": {"viewer"}, "operations": {"read"}, "rowSecurity": {"mode": "global"}}}))
    client = TestClient(app)
    try:
        answer = client.post("/v1/runtime", json={
            "schemaVersion": 1, "kind": "data", "requestId": "r2", "table": "figures", "windowSeq": 2,
            "state": {"rowFields": ["g"], "colFields": [], "filters": {}, "sorting": [], "expanded": {},
                      "valConfigs": [{"field": "x", "agg": "sum"}]},
            "payload": {**WINDOW, "end": 299},
        }).json()
        fetched = client.get(answer["payload"]["payloadRef"]["url"])
        assert fetched.status_code == 200

        def refused(constant):
            raise AssertionError(f"a browser cannot read {constant}")

        rows = json.loads(fetched.content, parse_constant=refused)["data"]
        figures = by_group(rows, "x_sum")
        assert figures["group 000"] is None and figures["group 001"] == 1.0 and len(figures) == 300
    finally:
        gateway.close()
        adapter.controller.close()
