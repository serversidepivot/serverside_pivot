"""One filter selects the same records in the table, in its live view, in its filter menus and in its drill-through."""

from __future__ import annotations

import datetime as dt
import json
import uuid
from decimal import Decimal
from types import SimpleNamespace

import pyarrow as pa
import pytest

from pivot_engine import (
    PivotRuntimeService,
    RuntimeDatasetAuthorizer,
    create_tanstack_adapter,
    register_runtime_http_transport,
)
from pivot_engine.transport.filters import view_filters
from pivot_engine.transport.ssrm import read_rows

ROWS = [
    {"id": 1, "desk": "Alpha", "book": "x", "qty": 1, "day": dt.date(2026, 1, 1), "pnl": 1.0},
    {"id": 2, "desk": "Alpha", "book": "y", "qty": 5, "day": dt.date(2026, 1, 5), "pnl": 10.0},
    {"id": 3, "desk": "Alpha", "book": "Gamma", "qty": 9, "day": dt.date(2026, 1, 9), "pnl": 100.0},
    {"id": 4, "desk": "Alpha", "book": None, "qty": 20, "day": dt.date(2026, 1, 20), "pnl": 1000.0},
]


def every(*conditions):
    return {"operator": "AND", "conditions": list(conditions)}


def either(*conditions):
    return {"operator": "OR", "conditions": list(conditions)}


# Filters as the menus and the search box write them, and the records that they mean.
FILTERS = {
    "nothing": ({}, lambda r: True),
    "a value": ({"book": every({"type": "eq", "value": "x"})}, lambda r: r["book"] == "x"),
    "a list of values": ({"book": every({"type": "in", "value": ["x", "Gamma"]})}, lambda r: r["book"] in ("x", "Gamma")),
    "a list with the blank": ({"book": every({"type": "in", "value": ["x", None]})}, lambda r: r["book"] in ("x", None)),
    "the start of a text": ({"book": every({"type": "startsWith", "value": "ga"})}, lambda r: r["book"] == "Gamma"),
    "a text in its exact case": ({"book": every({"type": "contains", "value": "g", "caseSensitive": True})}, lambda r: False),
    "a text in any case": ({"book": every({"type": "contains", "value": "g"})}, lambda r: r["book"] == "Gamma"),
    "no value": ({"book": every({"type": "empty"})}, lambda r: r["book"] is None),
    "a range of numbers": ({"qty": every({"type": "between", "value": 2, "value2": 9})}, lambda r: 2 <= r["qty"] <= 9),
    "a range typed as text": ({"qty": every({"type": "between", "value": ["2", "9"]})}, lambda r: 2 <= r["qty"] <= 9),
    "a range of days": ({"day": every({"type": "between", "value": "2026-01-02", "value2": "2026-01-09"})},
                        lambda r: dt.date(2026, 1, 2) <= r["day"] <= dt.date(2026, 1, 9)),
    "one or the other": ({"book": either({"type": "eq", "value": "x"}, {"type": "eq", "value": "y"})},
                         lambda r: r["book"] in ("x", "y")),
    "several at once": ({"book": [{"type": "ne", "value": "x"}, {"type": "contains", "value": "y"}]}, lambda r: r["book"] == "y"),
    "a condition alone": ({"qty": {"type": "gte", "value": 9}}, lambda r: r["qty"] >= 9),
    "a condition by its operator": ({"qty": {"op": ">=", "value": 9}}, lambda r: r["qty"] >= 9),
    "a condition with its data type": ({"book": {"type": "text", "operator": "notContains", "value": "a"}},
                                       lambda r: r["book"] in ("x", "y")),
    "a typed text": ({"book": "am"}, lambda r: r["book"] == "Gamma"),
    "a plain list": ({"book": ["x", "y"]}, lambda r: r["book"] in ("x", "y")),
    "groups in a group": ({"qty": every(either({"type": "lt", "value": 2}, {"type": "gt", "value": 8}), {"type": "ne", "value": 9})},
                          lambda r: (r["qty"] < 2 or r["qty"] > 8) and r["qty"] != 9),
}


@pytest.fixture(scope="module")
def ask():
    fastapi = pytest.importorskip("fastapi")
    from fastapi.testclient import TestClient

    adapter = create_tanstack_adapter(f":memory:{uuid.uuid4().hex}")
    adapter.controller.load_data_from_arrow("trades", pa.Table.from_pylist(ROWS))
    service = PivotRuntimeService(adapter_getter=lambda: adapter)
    app = fastapi.FastAPI()
    register_runtime_http_transport(
        app, lambda: service, current_user_dependency=lambda: SimpleNamespace(id="v", role="viewer", attributes={}),
        dataset_authorizer=RuntimeDatasetAuthorizer({"trades": {"roles": {"viewer"}, "rowSecurity": {"mode": "global"}}}),
    )
    client = TestClient(app)

    def send(kind, filters, payload, **state):
        return client.post("/v1/runtime", json={
            "schemaVersion": 1, "kind": kind, "requestId": uuid.uuid4().hex, "table": "trades", "payload": payload,
            "state": {"rowFields": ["desk", "book"], "colFields": [], "valConfigs": [{"field": "pnl", "agg": "sum"}],
                      "filters": filters, **state}}).json()

    def live(filters):
        return client.post("/v1/runtime/subscription", json={
            "table": "trades", "action": "subscribe", "payload": {},
            "state": {"rowFields": ["desk", "book"], "valConfigs": [{"field": "pnl", "agg": "sum"}], "filters": filters},
        }).json()

    yield SimpleNamespace(send=send, live=live)
    adapter.controller.close()


def _table_total(ask, filters):
    answer = ask.send("data", filters, {"start": 0, "end": 50, "count": 50, "intent": "structural"})
    assert answer["status"] == "data", answer
    return next((row["pnl_sum"] for row in answer["payload"]["data"] if row["_id"] == "Grand Total"), None)


@pytest.mark.parametrize("name", FILTERS)
def test_a_filter_selects_the_same_records_everywhere(ask, name):
    filters, meant = FILTERS[name]
    records = [row for row in ROWS if meant(row)]
    total = sum(row["pnl"] for row in records) if records else None
    assert _table_total(ask, filters) == total
    assert (ask.live(filters)["grandTotal"] or {}).get("pnl_sum") == total
    menu = ask.send("filter_options", filters, {"columnId": "id", "limit": 50})
    assert (menu["payload"]["options"] or []) == [row["id"] for row in records]
    drill = ask.send("drill", {}, {"rowPath": "Alpha", "rowFields": ["desk"], "page": 0, "pageSize": 50, "filters": filters})
    assert sorted(row["id"] for row in drill["payload"]["rows"]) == [row["id"] for row in records]


def test_the_search_covers_the_row_fields_of_the_table_and_of_its_live_view(ask):
    for text, total in (("gam", 100.0), ("ALPHA", 1111.0), ("nowhere", None), ("  ", 1111.0)):
        assert _table_total(ask, {"global": text}) == total, text
        assert (ask.live({"global": text})["grandTotal"] or {}).get("pnl_sum") == total, text


def test_a_menu_offers_what_the_other_columns_allow(ask):
    filters = {"book": every({"type": "eq", "value": "x"}), "qty": every({"type": "gt", "value": 4})}
    menu = ask.send("filter_options", filters, {"columnId": "book", "limit": 50})
    assert set(menu["payload"]["options"]) == {"y", "Gamma", None}


def test_an_unknown_operator_is_refused_rather_than_read_as_another_one(ask):
    answer = ask.send("data", {"book": every({"type": "resembles", "value": "x"})},
                      {"start": 0, "end": 50, "count": 50, "intent": "structural"})
    assert answer["status"] == "error"


def test_the_conditions_of_a_specification_pass_unchanged():
    conditions = [{"field": "book", "op": "=", "value": "x"}, {"op": "OR", "conditions": [{"field": "qty", "op": ">", "value": 1}]}]
    assert view_filters(conditions) == conditions
    assert view_filters(None) == view_filters({}) == view_filters({"book": None, "__row_number__": "1", "": "x"}) == []


# --------------------------------------------------------------------- numbers

NUMBERS = {"price": "DECIMAL(12, 2)", "units": "INTEGER", "ratio": "DOUBLE"}
WRITTEN = ["1.1", "2.2", "2.5", "3", "300"]  # as in a request, where a number has no type
COMPARED = {"eq": ("equals", "="), "ne": ("notEqual", "<>"), "lt": ("lessThan", "<"), "lte": ("lessThanOrEqual", "<="),
            "gt": ("greaterThan", ">"), "gte": ("greaterThanOrEqual", ">=")}


@pytest.fixture(scope="module")
def numbers():
    """``trades`` with one row for each multiple of 1.1 (price, ratio) and of 1 (units), and one without values."""
    fastapi = pytest.importorskip("fastapi")
    from fastapi.testclient import TestClient

    adapter = create_tanstack_adapter(f":memory:{uuid.uuid4().hex}")
    con = adapter.controller.con
    con.raw_sql("CREATE TABLE trades (id INTEGER, desk VARCHAR, " + ", ".join(f"{k} {v}" for k, v in NUMBERS.items()) + ")")
    con.raw_sql("INSERT INTO trades SELECT i, 'A', 1.1 * i, i, 1.1 * i FROM range(1, 5) t(i) UNION ALL SELECT 5, 'A', NULL, NULL, NULL")
    service = PivotRuntimeService(adapter_getter=lambda: adapter)
    app = fastapi.FastAPI()
    register_runtime_http_transport(
        app, lambda: service, current_user_dependency=lambda: SimpleNamespace(id="v", role="viewer", attributes={}),
        dataset_authorizer=RuntimeDatasetAuthorizer({"trades": {"roles": {"viewer"}, "rowSecurity": {"mode": "global"}}}))
    client = TestClient(app)

    def state(filters, **more):
        return {"rowFields": ["desk", "id"], "colFields": [], "valConfigs": [{"field": "id", "agg": "count"}],
                "filters": filters, "expanded": True, **more}

    def send(kind, filters, payload, **more):
        answer = client.post("/v1/runtime", json={
            "schemaVersion": 1, "kind": kind, "requestId": uuid.uuid4().hex, "table": "trades", "payload": payload,
            "state": state(filters, **more)}).json()
        assert answer["status"] != "error", answer
        return answer["payload"]

    def live(action, filters=None, **payload):
        answer = client.post("/v1/runtime/subscription", json={
            "table": "trades", "action": action, "payload": payload, **({"state": state(filters)} if filters else {})})
        assert answer.status_code == 200, answer.text
        return answer.json()

    def truth(condition):
        return [row[0] for row in con.con.cursor().execute(f"SELECT id FROM trades WHERE {condition} ORDER BY id").fetchall()]

    yield SimpleNamespace(adapter=adapter, send=send, live=live, truth=truth)
    adapter.controller.close()


def _ids(rows):
    return sorted(int(row["id"]) for row in rows if str(row.get("id") or "").isdigit())


def _condition(column, op, written):
    """The condition in SQL, with the numbers as they are written."""
    literals = [f"CAST('{text}' AS {'DOUBLE' if column == 'ratio' else 'DECIMAL(20, 10)'})" for text in written]
    if op == "between":
        return f"{column} BETWEEN {' AND '.join(literals)}"
    if op in COMPARED:
        return f"{column} {COMPARED[op][1]} {literals[0]}"
    held = f"{column} IN ({', '.join(literals)})"
    return held if op == "in" else f"({held}) IS NOT TRUE"


@pytest.mark.parametrize("column", NUMBERS)
def test_a_number_is_compared_as_it_is_written(numbers, column):
    asked = [(op, [text]) for op in COMPARED for text in WRITTEN]
    asked += [(op, texts) for op in ("in", "notIn") for texts in (["1.1"], ["2.5"], ["1.1", "3", "3.3"])]
    asked += [("between", texts) for texts in (["1.1", "3.3"], ["1.5", "3.5"], ["2", "3"])]
    seen = set()
    for op, written in asked:
        expected = numbers.truth(_condition(column, op, written))
        seen.add(tuple(expected))
        for typed in ([json.loads(text) for text in written], written):  # JSON numbers, then texts
            value = typed[0] if op in COMPARED else typed
            filters = {column: every({"type": op, "value": value})}
            case = (column, op, value)
            table = numbers.send("data", filters, {"start": 0, "end": 50, "count": 50, "intent": "structural"})
            assert _ids(table["data"]) == expected, case
            opened = numbers.live("subscribe", filters)
            assert _ids(opened["rows"]) == expected, case
            numbers.live("unsubscribe", subscriptionId=opened["subscriptionId"])
            drill = numbers.send("drill", {}, {"rowPath": "A", "rowFields": ["desk"], "page": 0, "pageSize": 50, "filters": filters})
            assert _ids(drill["rows"]) == expected, case
            assert numbers.send("filter_options", filters, {"columnId": "id", "limit": 50})["options"] == expected, case
        if op in COMPARED or op == "in":  # AG Grid's number and set filters
            given = [json.loads(text) for text in written]
            model = ({"filterType": "set", "values": given} if op == "in" else
                     {"filterType": "number", "type": COMPARED[op][0], "filter": given[0]})
            grid = read_rows({"filterModel": {column: model}}, numbers.adapter.controller.con.table, dataset="trades")
            assert _ids(grid["rowData"]) == expected, (column, op, written)
    assert len(seen) > 6, "the filters select different records"


@pytest.mark.parametrize(("column", "value"), [("price", 1.1), ("price", 3.3), ("units", 2.5), ("ratio", 2.2)])
@pytest.mark.parametrize("op", ["eq", "ne", "gt", "lte"])
def test_a_live_view_goes_on_comparing_a_number_as_it_is_written(numbers, column, op, value):
    condition, filters = _condition(column, op, [str(value)]), {column: every({"type": op, "value": value})}
    assert numbers.live("explain", filters)["mode"] == "exact_incremental"
    opened, before = numbers.live("subscribe", filters), numbers.truth(condition)
    try:
        numbers.adapter.push_stream_changes("trades", key_fields=["id"], rows=[
            {"id": 10 + n, "desk": "A", "price": Decimal(text), "units": units, "ratio": float(text)}
            for n, (text, units) in enumerate([("1.10", 1), ("2.20", 2), ("3.30", 3), ("1.11", 4), ("9.90", 9)])])
        after = numbers.truth(condition)
        assert (after == before) == ((column, op) == ("units", "eq")), "no integer is 2.5"
        again = numbers.live("subscribe", filters)  # the same view, which followed the push in memory
        numbers.live("unsubscribe", subscriptionId=again["subscriptionId"])
        assert _ids(again["rows"]) == after
    finally:
        numbers.live("unsubscribe", subscriptionId=opened["subscriptionId"])
        numbers.adapter.push_stream_changes("trades", [{"id": 10 + n} for n in range(5)], mode="delete", key_fields=["id"])


def test_a_category_compares_a_number_as_it_is_written(numbers):
    field = "__custom_category__size"
    category = {"id": "size", "field": field, "name": "Size", "fallbackLabel": "large", "rules": [
        {"label": "one", "condition": {"op": "AND", "clauses": [{"field": "price", "operator": "eq", "value": 1.1}]}},
        {"label": "small", "condition": {"op": "AND", "clauses": [{"field": "units", "operator": "lt", "value": "2.5"}]}}]}
    table = numbers.send("data", {}, {"start": 0, "end": 50, "count": 50, "intent": "structural"},
                         rowFields=[field], customDimensions=[category])
    assert {row["_id"]: row["id_count"] for row in table["data"]} == {"one": 1, "small": 1, "large": 3, "Grand Total": 5}
