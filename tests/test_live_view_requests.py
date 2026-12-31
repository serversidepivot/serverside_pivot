"""A live view is the view that the table shows: the same groups, the same values, the same refusals."""

from __future__ import annotations

import datetime as dt
import uuid
from decimal import Decimal

import pyarrow as pa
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
from pivot_engine.core.registry import REGISTRY
from pivot_engine.runtime.subscription_service import RuntimeSubscriptionService
from pivot_engine.security import User
from pivot_engine.transport.core_bridge import _AGG
from pivot_engine.types.pivot_spec import Measure, PivotSpec

from .live_support import settled

# --------------------------------------------------------------------- every measure and filter on every type

DAY, SECOND = dt.date(2026, 1, 1), dt.datetime(2026, 1, 1)
TYPES = pa.table({
    "id": [1, 2, 3], "desk": ["A", "A", "B"], "small": pa.array([1, 2, None], pa.int32()), "number": [1.0, 2.0, None],
    "exact": pa.array([Decimal("1.10"), Decimal("2.20"), None], pa.decimal128(12, 2)), "flag": [True, False, None],
    "day": pa.array([DAY, None, DAY]), "second": pa.array([SECOND, None, SECOND], pa.timestamp("us")),
    "zoned": pa.array([SECOND, None, SECOND], pa.timestamp("us", "UTC")), "clock": pa.array([1, 2, None], pa.time64("us")),
    "raw": pa.array([b"a", b"b", None], pa.binary()), "several": pa.array([[1], [2], None], pa.list_(pa.int64())),
})
MEASURES = [Measure(column, agg, "v") for agg in sorted({*_AGG, *REGISTRY.names(), "mode"}) for column in TYPES.column_names]
MEASURES += [Measure("number", agg, "v", **more) for agg in sorted({*_AGG, *REGISTRY.names(), "mode"}) for more in (
    {"percentile": 0.9}, {"weighted_field": "small"}, {"weighted_field": "desk"}, {"order_by": "id"}, {"separator": ","})]
CONDITIONS = [Measure("number", "sum", "v", filter_condition=condition) for condition in (
    {"field": "desk", "op": "=", "value": "A"}, {"field": "nope", "op": "=", "value": 1}, {"field": "desk", "op": "~"}, "desk = 'A'")]
VALUES = [None, "x", "1", 1, 1.5, True, "2026-01-01", ["x", "1"], [1, 2]]
FILTERS = [{"field": column, "op": op, "value": value} for op in ("=", ">", "in", "between", "contains", "is_null", "regex")
           for column in TYPES.column_names for value in VALUES]


@pytest.fixture(scope="module")
def of_every_type():
    adapter = create_tanstack_adapter(f":memory:{uuid.uuid4().hex}")
    adapter.controller.load_data_from_arrow("trades", TYPES)
    yield adapter
    adapter.controller.close()


def outcome(ask):
    try:
        return ask() or "answered"
    except Exception as exc:
        return f"{type(exc).__name__}: {exc}"


def outcomes(adapter, spec):
    """What the table, the live view and its explanation answer."""
    coordinator = adapter.get_streaming_stack()["coordinator"]
    table = outcome(lambda: adapter.controller.run_pivot(spec.to_dict(), return_format="dict") and None)
    opened = outcome(lambda: coordinator.release_live_query(coordinator.acquire_live_query(spec).live_key))
    explained = outcome(lambda: adapter.explain_live("trades", spec)["mode"])
    return table, opened, "answered" if explained in {"exact_incremental", "consistent_refresh"} else explained


@pytest.mark.parametrize("mode", ["auto", "refresh"])
def test_every_measure_opens_as_it_is_explained_and_as_the_table_answers(of_every_type, mode):
    of_every_type.configure_live("trades", mode=mode)
    found = [(m, outcomes(of_every_type, PivotSpec("trades", rows=["desk"], measures=[m]))) for m in MEASURES]
    assert [(m, seen) for m, seen in found if len(set(seen)) > 1] == []
    assert {seen[0] == "answered" for _, seen in found} == {True, False}
    for m in CONDITIONS:  # a condition on a measure exists in live views only
        _, opened, explained = outcomes(of_every_type, PivotSpec("trades", rows=["desk"], measures=[m]))
        assert opened == explained and (opened == "answered") == (m is CONDITIONS[0])


def test_every_filter_opens_as_it_is_explained_and_as_the_table_answers(of_every_type):
    of_every_type.configure_live("trades", mode="auto")
    total = [Measure("id", "count", "rows")]
    found = [(f, outcomes(of_every_type, PivotSpec("trades", rows=["desk"], measures=total, filters=[f]))) for f in FILTERS]
    assert [(f, seen) for f, seen in found if seen[1] != seen[2]] == []
    apart = [f for f, (table, opened, _) in found if (table == "answered") != (opened == "answered")]
    assert apart == [{"field": "several", "op": "in", "value": None}]  # the table does not look into a column of lists


# --------------------------------------------------------------------- every option of the interface

ROWS = [{"id": n, "desk": desk, "book": book, "pnl": pnl, "qty": qty} for n, (desk, book, pnl, qty) in enumerate([
    ("A", "x", 40.0, 4.0), ("A", "y", 30.0, 2.0), ("B", "x", 10.0, 5.0), ("B", "y", 5.0, 1.0), ("C", "x", 60.0, 3.0),
    ("C", "y", -20.0, 8.0), ("D", "x", 1.0, 1.0)])]
# D/x passes 50, C/x falls below it, a new book appears, and a row moves from A to B.
PUSHED = [{"id": 6, "desk": "D", "book": "x", "pnl": 70.0, "qty": 7.0}, {"id": 4, "desk": "C", "book": "x", "pnl": 2.0, "qty": 3.0},
          {"id": 7, "desk": "D", "book": "z", "pnl": 90.0, "qty": 2.0}, {"id": 1, "desk": "B", "book": "y", "pnl": 30.0, "qty": 2.0}]
SUM, QTY = {"field": "pnl", "agg": "sum"}, {"field": "qty", "agg": "sum"}


def formula(text, name="f1", **more):
    return {"field": name, "agg": "formula", "formula": text, **more}


STATES = {
    "two levels": {"rowFields": ["desk", "book"], "valConfigs": [SUM, QTY]},
    "a filter on a value": {"filters": {"pnl_sum": {"type": "gt", "value": 50}}},
    "a filter on a value of two levels": {"rowFields": ["desk", "book"], "filters": {"pnl_sum": {"type": "gt", "value": 50}}},
    "a filter on a value and one on a column": {
        "filters": {"pnl_sum": {"operator": "AND", "conditions": [{"type": "gt", "value": 5}, {"type": "lt", "value": 95}]},
                    "book": {"type": "in", "value": ["x", "z"]}}},
    "a filter on a value that is not shown": {"valConfigs": [QTY, SUM], "filters": {"pnl_sum": {"type": "lte", "value": 50}}},
    "a number for a text": {"filters": {"desk": {"type": "ne", "value": 5}}},
    "a formula": {"valConfigs": [SUM, QTY, formula("pnl / qty")]},
    "a formula of a hidden value": {"valConfigs": [SUM, formula("pnl / qty")]},
    "a formula of the shown columns": {"valConfigs": [SUM, QTY, formula("[pnl_sum] / [qty_sum]", formulaScope="columns"),
                                                      formula("f1 + [pnl_sum]", "f2", formulaScope="columns")]},
    "a percentile": {"valConfigs": [{"field": "pnl", "agg": "percentile", "percentile": 0.9}]},
    "a weighted average": {"valConfigs": [{"field": "pnl", "agg": "weighted_avg", "weightField": "qty"}]},
    "columns": {"colFields": ["book"], "valConfigs": [SUM, QTY]},
    "columns and a filter on a value": {"colFields": ["book"], "filters": {"pnl_sum": {"type": "gt", "value": 50}}},
    "a share of the parent": {"rowFields": ["desk", "book"], "valConfigs": [{**SUM, "windowFn": "percent_of_parent"}]},
    "a custom dimension": {
        "rowFields": ["__custom_category__side"],
        "customDimensions": [{"id": "side", "field": "__custom_category__side", "name": "Side", "fallbackLabel": "loss", "rules": [
            {"label": "gain", "condition": {"op": "AND", "clauses": [{"field": "pnl", "operator": "gt", "value": 0}]}}]}]},
}


@pytest.fixture
def adapter():
    made = create_tanstack_adapter(f":memory:{uuid.uuid4().hex}")
    made.controller.load_data_from_arrow("trades", pa.Table.from_pylist(ROWS))
    yield made
    made.controller.close()


def figures(rows, fields):
    """The rows of a view without what only one of its two sources adds."""
    kept = [{name: value for name, value in row.items() if name in fields and value is not None} for row in rows]
    return sorted((sorted((name, round(value, 9) if isinstance(value, float) else value) for name, value in row.items())
                   for row in kept), key=repr)


def table_rows(adapter, state, fields):
    app, policy = FastAPI(), RuntimeDatasetAuthorizer({"*": {"roles": {"viewer"}, "rowSecurity": {"mode": "global"}}})
    register_runtime_http_transport(app, lambda: PivotRuntimeService(adapter_getter=lambda: adapter),
                                    current_user_dependency=lambda: User(id="ann", username="ann", role="viewer"), dataset_authorizer=policy)
    answer = TestClient(app).post("/v1/runtime", json={
        "schemaVersion": 1, "kind": "data", "requestId": uuid.uuid4().hex, "table": "trades", "state": state,
        "payload": {"intent": "structural", "start": 0, "end": 50}}).json()
    assert answer["status"] == "data", answer
    return figures(answer["payload"]["data"], fields)


@pytest.mark.parametrize("name", STATES)
def test_a_live_view_shows_what_the_table_shows(adapter, name):
    state = {"rowFields": ["desk"], "colFields": [], "valConfigs": [SUM], "filters": {}, "expanded": True,
             "showRowTotals": True, "showColTotals": True, **STATES[name]}
    values = [c["field"] if c["agg"] == "formula" else f"{c['field']}_{c['agg']}" for c in state["valConfigs"]]
    columns = ["x", "y", "z", "__RowTotal__"] if state["colFields"] else []
    fields = {*state["rowFields"], *values, *(f"{column}_{value}" for column in columns for value in values),
              *(f"__RowTotal__{value}" for value in values)}
    live = RuntimeSubscriptionService(lambda: adapter)
    opened = live.handle_command(table="trades", action="subscribe", payload={}, state=state)
    view = live.broker.get_subscription(opened["subscriptionId"]).live_query

    def live_rows():
        rows, total = settled(view).materialize_hierarchy_rows()
        assert not any(row.get("_syncing") for row in (*rows, total))
        return figures([*rows, total], fields)

    assert live_rows() == table_rows(adapter, state, fields)
    before = live_rows()
    adapter.push_stream_changes("trades", PUSHED, key_fields=["id"])
    live.handle_command(table="trades", action="poll", payload={"subscriptionId": opened["subscriptionId"]}, state=state)
    assert live_rows() == table_rows(adapter, state, fields) != before
