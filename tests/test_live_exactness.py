"""A live view kept up to date from row images shows what the same view shows when it is opened from SQL.

Every case ends with the comparison of the live view with SQL written separately, or with a view of the same
data that has just been opened.
"""

from __future__ import annotations

from dataclasses import fields
from datetime import date, datetime
from decimal import Decimal
import itertools
import threading
import time
from uuid import UUID

import duckdb
import ibis
import pyarrow as pa
import pytest

from pivot_engine import create_tanstack_adapter
from pivot_engine.core.authority.scope import compile_scope_predicate, scoped_execution
from pivot_engine.live import scheduler
from pivot_engine.runtime.dataset_authorization import RowScopeGrant, RuntimeDatasetAuthorizer
from pivot_engine.runtime.subscription_service import (
    build_pivot_spec_from_subscription_state,
    build_viewport_window_from_payload,
)
from pivot_engine.security import User
from pivot_engine.streaming import reactive_query_coordinator as coordinator_module
from pivot_engine.streaming.exact_measure_engine import SufficientStatCell
from pivot_engine.streaming.reactive_query_coordinator import build_live_spec_fingerprint
from pivot_engine.transport.core_bridge import CoreUnsupported
from pivot_engine.types.pivot_spec import Measure, PivotConfig, PivotSpec

from .live_support import around_next_read, caught_up, settled, until

_names = itertools.count()
SUM = [{"field": "pnl", "agg": "sum"}]


class Live:
    def __init__(self, rows, file=None):
        self.adapter = create_tanstack_adapter(f"duckdb://{file}" if file else f":memory:live_exact_{next(_names)}")
        if rows is not None:
            table = rows if isinstance(rows, pa.Table) else pa.Table.from_pylist(rows)
            self.adapter.controller.load_data_from_arrow("trades", table)
        self.broker = self.adapter.get_streaming_stack()["broker"]
        self.source = self.broker._source_adapter

    def spec(self, vals=SUM, rows=("desk",), cols=(), filters=None):
        state = {"rowFields": list(rows), "colFields": list(cols), "valConfigs": vals, "filters": filters or {},
                 "sorting": [], "expanded": {}}
        return build_pivot_spec_from_subscription_state("trades", state)

    def open(self, vals=SUM, rows=("desk",), cols=(), filters=None, grant=None):
        window = build_viewport_window_from_payload({"startRow": 0, "endRow": 100}, {})
        sub, _ = self.broker.subscribe(spec=self.spec(vals, rows, cols, filters), viewport=window, row_scope=grant)
        return sub

    def push(self, rows, mode="insert"):
        self.adapter.push_stream_changes("trades", rows, mode=mode, key_fields=["id"])

    def poll(self, sub, **ack):
        caught_up(sub.live_query)
        return self.broker.poll_updates(sub.subscription_id, **(ack or {"ack_seq": sub.event_seq}))

    def reopened(self):
        """The same records in an engine of its own: its views share nothing with these."""
        return Live(self.adapter.controller.resolve_table("trades").to_pyarrow())

    def sql(self, statement):
        return self.adapter.controller.resolve_table("trades")._find_backend().raw_sql(statement).fetchall()


def shown(sub, column="pnl_sum", field="desk"):
    rows, total = sub.live_query.materialize_hierarchy_rows()
    return {row[field]: row.get(column) for row in rows} | {"TOTAL": total.get(column)}


def grant(**values):
    return RowScopeGrant(table="trades", subject="u", field_values={k: tuple(v) for k, v in values.items()},
                         scope_fingerprint=repr(sorted(values.items())))


# ------------------------------------------------------------------------- which records belong to the view

VALUES = {
    "text": (pa.string(), [None, "", " ", "\t", "a", "A", "Test", "test 1", "my TEST", "%", "_", "É", "é", "ß", "Ş",
                           "\u0130", "Σ", "σας", "日本", "a|b", "10", "9"],
             ["", " ", "a", "Test", "É", "ß", "\u0130", "ΣΑΣ", "%", "日", "10", 10]),
    "whole": (pa.int64(), [None, -1, 0, 1, 2, 2**62, 10], [0, 1, "1", "01", 2.5, Decimal("1.0"), 2**70, None]),
    "real": (pa.float64(), [None, float("nan"), 0.0, -0.0, 0.1, 0.1 + 2**-56, 1.0, float("inf"), 1e300],
             [0, 0.1, "0.1", "0.10000000000000001", Decimal("0.1"), 1, 1e300, None]),
    "single": (pa.float32(), [None, 0.5, 0.1, 1.0, 16777216.0], [0.5, 0.1, 1, 16777217]),
    "money": (pa.decimal128(12, 2), [None, Decimal("1.00"), Decimal("1.01"), Decimal("-3.50")],
              [1, "1.01", 1.01, Decimal("1.005"), -3.5]),
    "day": (pa.date32(), [None, date(2026, 1, 5), date(2025, 12, 31)], ["2026-01-05", date(2025, 12, 31)]),
    "moment": (pa.timestamp("us"), [None, datetime(2026, 1, 5, 10), datetime(2026, 1, 5)],
               ["2026-01-05", "2026-01-05 10:00:00", datetime(2026, 1, 5, 10)]),
    "flag": (pa.bool_(), [None, True, False], [True, "false", 1]),
}
SINGLE = ["=", "!=", "<", "<=", ">", ">=", "contains", "not_contains", "starts_with", "ends_with"]


def _conditions(column, targets):
    for op in ["is_null", "is_not_null", "is_empty", "is_not_empty"]:
        yield {"field": column, "op": op}
    for case, op, target in itertools.product((True, False), SINGLE, targets):
        yield {"field": column, "op": op, "value": target, "caseSensitive": case}
    for op in ("in", "not_in"):
        for listed in ([], [None], targets[:2], [*targets[:2], None]):
            yield {"field": column, "op": op, "value": list(listed)}
    for low, high in itertools.permutations(targets[:4], 2):
        yield {"field": column, "op": "between", "value": [low, high]}


@pytest.mark.parametrize("column", VALUES)
def test_every_filter_selects_the_records_that_sql_selects(column):
    """Each operator, on each type, against the same filter run by DuckDB over the same values."""
    from pivot_engine.streaming.record_reader import Undecided, record_rules
    from pivot_engine.transport.core_bridge import view_query, view_records

    dtype, values, targets = VALUES[column]
    live = Live(pa.table({"id": pa.array(range(len(values))), column: pa.array(values, dtype)}))
    relation = live.adapter.controller.resolve_table("trades")
    if dtype in (pa.float64(), pa.float32()):
        relation = relation.mutate(**{column: relation[column].isnan().ifelse(ibis.null(), relation[column])})
    images = relation.order_by("id").to_pyarrow().to_pylist()
    checked = decided = 0
    for condition in _conditions(column, targets):
        try:
            spec = PivotSpec(table="trades", measures=[Measure("id", "count", "rows")], filters=[condition])
            predicates = view_query(spec, relation.schema()).filters
            expected = set(view_records(relation, spec).id.to_pyarrow().to_pylist())
        except Exception:  # noqa: BLE001 - refused by every read of the engine
            continue
        read = record_rules(relation.schema(), predicates, None, []).read
        checked += 1
        if read is None:
            continue
        for image in images:
            try:
                selected = read(image) is not None
            except Undecided:
                continue
            decided += 1
            assert selected == (image["id"] in expected), (condition, image)
    assert checked > 10 and decided > checked, "the fast path decides the usual filters"


def test_lower_case_is_the_one_of_the_database():
    from pivot_engine.streaming.record_reader import _lower

    letters = [chr(code) for code in range(1, 0x370) if code != 0x130]
    live = Live(pa.table({"id": range(len(letters)), "text": letters}))
    for text, lowered in live.sql("SELECT text, lower(text) FROM trades"):
        assert _lower(text) == lowered


@pytest.mark.parametrize("filters", [
    {"book": {"type": "not_contains", "value": "Test"}},
    {"book": {"type": "is_null"}},
    {"book": {"type": "is_not_null"}},
    {"book": {"type": "eq", "value": "cash"}},
    {"book": {"type": "in", "value": ["Cash", None]}},
    {"book": {"type": "not_in", "value": ["Cash"]}},
    {"book": {"operator": "OR", "conditions": [{"type": "contains", "value": "test"}, {"type": "eq", "value": "\u0130"}]}},
    {"day": {"type": "between", "value": ["2026-01-02", "2026-01-31"]}},
])
def test_a_filtered_view_equals_a_view_that_has_just_been_opened(filters):
    rows = [{"id": 1, "desk": "A", "book": "Cash", "day": date(2026, 1, 5), "pnl": 100.0},
            {"id": 2, "desk": "A", "book": "Test 1", "day": date(2026, 2, 5), "pnl": 7.0},
            {"id": 3, "desk": "B", "book": None, "day": None, "pnl": 20.0}]
    live = Live(rows)
    sub = live.open(filters=filters)
    books = ["Test 2", "cash", "CASH", "", " ", None, "\u0130", "i\u0307", "Other"]
    for index, book in enumerate(books):
        live.push([{"id": 10 + index, "desk": "AB"[index % 2], "book": book, "day": f"2026-01-0{index + 1}",
                    "pnl": 1000.0 * 2**index}])
        live.poll(sub)
        assert shown(sub) == shown(live.reopened().open(filters=filters)), book
    live.push([{"id": 10, "book": "Cash"}, {"id": 11, "book": "Test 9"}, {"id": 3, "book": "cash"}], mode="update")
    live.push([{"id": 12}], mode="delete")
    live.poll(sub)
    assert shown(sub) == shown(live.reopened().open(filters=filters))


@pytest.mark.parametrize("column, dtype, allowed, others", [
    ("owner", pa.string(), ["Desk1"], ["desk1", "DESK1", " Desk1", "Desk1 ", "", None]),
    ("owner", pa.string(), [5], ["5", "05", "5.0", None]),
    ("owner", pa.string(), ["a", "b"], ["A", "B", "ab", "a", "b"]),
    ("owner", pa.string(), ["a", None], ["A", "", "None", "a", None]),
    ("owner", pa.int64(), ["1"], ["1", "01", 1, 11, None]),
    ("owner", pa.decimal128(10, 2), ["1.10"], ["1.1", "1.100", 1.1, "1.11", None]),
    ("owner", pa.date32(), ["2026-01-05"], ["2026-01-05", date(2026, 1, 5), date(2026, 1, 6), None]),
    ("owner", pa.bool_(), [True], [True, False, None]),
])
def test_a_granted_view_follows_the_predicate_of_every_read(column, dtype, allowed, others):
    schema = pa.schema([("id", pa.int64()), ("desk", pa.string()), (column, dtype), ("pnl", pa.float64())])
    live = Live(pa.Table.from_pylist([], schema=schema))
    live.push([{"id": 1, "desk": "A", column: allowed[0], "pnl": 1.0}])
    own, relation = grant(**{column: allowed}), live.adapter.controller.resolve_table("trades")
    sub = live.open(grant=own)
    for index, value in enumerate(others):
        live.push([{"id": 10 + index, "desk": f"D{index}", column: value, "pnl": 10.0 * 2**index}])
        live.poll(sub)
        rows = relation.filter(compile_scope_predicate(relation, own)).to_pyarrow().to_pylist()
        expected = {row["desk"]: row["pnl"] for row in rows}
        assert shown(sub) == expected | {"TOTAL": sum(expected.values())}, value


def test_a_grant_that_cannot_be_evaluated_opens_nothing():
    live = Live([{"id": 1, "desk": "A", "pnl": 1.0}])
    for refused in (grant(missing=["x"]), grant(id=["x"]), grant(desk=[])):
        with pytest.raises(PermissionError):
            live.open(grant=refused)
        assert live.broker._coordinator.active_live_query_count() == 0


def test_a_granted_view_recomputes_under_the_grant():
    live = Live([{"id": 1, "desk": "A", "owner": "x", "pnl": 1.0}, {"id": 2, "desk": "A", "owner": "y", "pnl": 50.0}])
    own = grant(owner=["x"])
    with scoped_execution(own, connections=[live.adapter.controller.backend.con]):
        sub = live.open([*SUM, {"field": "pnl", "agg": "median"}, {"field": "pnl", "agg": "max"}], grant=own)
        live.push([{"id": 3, "desk": "A", "owner": "X", "pnl": 900.0}, {"id": 4, "desk": "A", "owner": "x", "pnl": 3.0}])
        live.push([{"id": 4}], mode="delete")
        live.poll(sub)
        settled(sub.live_query)
        live.poll(sub)
        assert [shown(sub, c)["A"] for c in ("pnl_sum", "pnl_median", "pnl_max")] == [1.0, 1.0, 1.0]


# ------------------------------------------------------------------------- one revision

def test_every_number_comes_from_one_revision():
    live = Live([{"id": 1, "desk": "A", "pnl": 60.0}, {"id": 2, "desk": "A", "pnl": 40.0}, {"id": 3, "desk": "B", "pnl": 200.0}])
    sub = live.open([*SUM, {"field": "pnl", "agg": "max"}])
    live.poll(sub)
    live.push([{"id": 1}], mode="delete")  # the maximum of A: SQL has to find the next one
    live.push([{"id": 4, "desk": "B", "pnl": 50.0}])
    frame = live.poll(sub)
    expected = dict(live.sql("SELECT desk, sum(pnl) FROM trades GROUP BY 1")) | {"TOTAL": 290.0}
    assert expected == {"A": 40.0, "B": 250.0, "TOTAL": 290.0} == shown(sub)
    assert frame["sourceRevision"] == live.source.read_coherent_revision("trades")[0]


@pytest.mark.parametrize("moment", ["before", "after"])
def test_a_commit_during_the_recompute_of_a_group_reaches_the_other_groups(monkeypatch, moment):
    live = Live([{"id": 1, "desk": "A", "pnl": 60.0}, {"id": 2, "desk": "A", "pnl": 40.0}, {"id": 3, "desk": "B", "pnl": 200.0}])
    query = live.open([*SUM, {"field": "pnl", "agg": "max"}]).live_query
    first = live.source.apply_mutation_batch("trades", [{"id": 1}], mode="delete", key_fields=["id"])
    seconds = []
    around_next_read(monkeypatch, query, **{moment: lambda: seconds.append(
        live.source.apply_mutation_batch("trades", [{"id": 4, "desk": "B", "pnl": 50.0}], mode="insert"))})
    query.apply_batch(first)
    settled(query)
    rows, total = query.materialize_hierarchy_rows()
    assert sum(row["pnl_sum"] for row in rows) == total["pnl_sum"] == 290.0, "before the next batch is applied"
    query.apply_batch(seconds[0])
    rows, total = query.materialize_hierarchy_rows()
    assert ({row["desk"]: row["pnl_sum"] for row in rows}, total["pnl_sum"]) == ({"A": 40.0, "B": 250.0}, 290.0)
    assert ({row["desk"]: row["pnl_max"] for row in rows}, total["pnl_max"]) == ({"A": 40.0, "B": 200.0}, 200.0)


@pytest.mark.parametrize(("rows", "mode", "largest"), [
    ([{"id": 2, "pnl": 10.0}], "update", 20.0),  # the value that the read has just found goes too
    ([{"id": 4, "desk": "A", "pnl": 50.0}], "insert", 50.0),
    ([{"id": 2, "desk": "B"}], "update", 20.0),
    ([{"id": 2}, {"id": 3}], "delete", None),
])
def test_a_commit_after_the_read_of_a_figure_is_counted_in_it(monkeypatch, rows, mode, largest):
    live = Live([{"id": 1, "desk": "A", "pnl": 60.0}, {"id": 2, "desk": "A", "pnl": 40.0}, {"id": 3, "desk": "A", "pnl": 20.0},
                 {"id": 9, "desk": "B", "pnl": 1.0}])
    query = live.open([*SUM, {"field": "pnl", "agg": "max"}]).live_query
    around_next_read(monkeypatch, query, after=lambda: live.push(rows, mode))
    live.push([{"id": 1}], mode="delete")
    query.advance()
    query.refresh_deferred()
    query._recompute.result(10)
    shown_now = {row["desk"]: row for row in query.materialize_hierarchy_rows()[0]}
    row = shown_now.get("A", {})
    assert row.get("pnl_max") == largest or "pnl_max" in row["_syncing"], "it is right, or it is marked"
    settled(query)
    figures = {row["desk"]: row["pnl_max"] for row in query.materialize_hierarchy_rows()[0]}
    assert figures == dict(live.sql("SELECT desk, max(pnl) FROM trades GROUP BY 1"))
    assert figures.get("A") == largest


def _the_database_is_away(patched):
    def down(*_args, **_kwargs):
        raise RuntimeError("the database is away")

    patched.setattr(coordinator_module.BaselineComparisonService, "aggregate_relation_hierarchy", down)


def test_a_batch_that_could_not_be_applied_is_read_again(monkeypatch):
    live = Live([{"id": 1, "desk": "A", "pnl": 1.0}, {"id": 2, "desk": "A", "pnl": 9.0}])
    sub = live.open([*SUM, {"field": "pnl", "agg": "max"}])
    live.poll(sub)
    live.push([{"id": 1, "desk": "A", "pnl": 1.0}], mode="replace")

    monkeypatch.setattr(scheduler, "_LONGEST_RETRY", 0.02)
    with monkeypatch.context() as patched:
        _the_database_is_away(patched)
        frame = live.broker.poll_updates(sub.subscription_id, ack_seq=sub.event_seq)
        sub.live_query._recompute.result(timeout=10)
        assert (frame["type"], shown(sub)) == ("HEARTBEAT", {"A": 10.0, "TOTAL": 10.0}), "the last state stays"
        assert (frame["freshness"]["state"], sub.live_query.behind) == ("rebuilding", True)
        assert sub.live_query.last_error == "RuntimeError: the database is away"
    frame = live.poll(sub)  # without another commit
    assert (frame["freshness"]["state"], sub.live_query.last_error) == ("live", None)
    assert frame["type"] in {"PATCH", "SNAPSHOT"}
    assert shown(sub) == {"A": 1.0, "TOTAL": 1.0}


def test_a_removed_maximum_waits_for_the_database(monkeypatch):
    """The sum goes on without it. The maximum of before is shown as what it is: not up to date."""
    monkeypatch.setattr(scheduler, "_LONGEST_RETRY", 0.02)
    live = Live([{"id": 1, "desk": "A", "pnl": 1.0}, {"id": 2, "desk": "A", "pnl": 9.0}])
    sub = live.open([*SUM, {"field": "pnl", "agg": "max"}])
    live.poll(sub)
    live.push([{"id": 2}], mode="delete")

    with monkeypatch.context() as patched:
        _the_database_is_away(patched)
        frame = live.poll(sub)
        assert {(p["colId"], p["value"], p["syncing"]) for p in frame["cellPatches"]} == {
            ("pnl_sum", 1.0, False), ("pnl_max", 9.0, True)}
        assert {(column, p["value"], p["syncing"]) for column, p in frame["grandTotalPatch"].items()} == {
            ("pnl_sum", 1.0, False), ("pnl_max", 9.0, True)}
        sub.live_query._recompute.result(timeout=10)
        assert sub.live_query._beside.failures == 1
    settled(sub.live_query)
    frame = live.poll(sub)
    assert {(p["colId"], p["value"], p["syncing"]) for p in frame["cellPatches"]} == {("pnl_max", 1.0, False)}
    assert shown(sub, "pnl_max") == {"A": 1.0, "TOTAL": 1.0}


def test_a_maximum_stays_unknown_when_something_else_of_its_group_changes(monkeypatch):
    live = Live([{"id": 1, "desk": "A", "side": "buy", "pnl": 1.0, "size": 1},
                 {"id": 2, "desk": "A", "side": "buy", "pnl": 9.0, "size": 1},
                 {"id": 3, "desk": "A", "side": "sell", "pnl": 5.0, "size": 1}])
    sub = live.open([{"field": "pnl", "agg": "max"}, {"field": "size", "agg": "sum"}], cols=("side",))
    live.poll(sub)
    monkeypatch.setattr(scheduler, "_LONGEST_RETRY", 0.02)
    with monkeypatch.context() as patched:
        _the_database_is_away(patched)
        live.push([{"id": 2}], mode="delete")
        for change in ({"id": 1, "size": 7}, {"id": 3, "pnl": 6.0}):  # another measure, and another pivot column
            live.push([change], mode="update")
            live.poll(sub)
            row, = sub.last_emitted_rows
            assert (row["buy_pnl_max"], row["_syncing"]) == (9.0, {"buy_pnl_max"})
        assert (row["buy_size_sum"], row["sell_pnl_max"]) == (7, 6.0)
    settled(sub.live_query)
    live.poll(sub)
    assert sub.last_emitted_rows[0]["buy_pnl_max"] == 1.0


def test_nobody_waits_for_the_maximum_of_no_value(monkeypatch):
    live = Live([{"id": 1, "desk": "A", "pnl": 1.0}, {"id": 2, "desk": "A", "pnl": 9.0},
                 {"id": 3, "desk": "A", "pnl": None}])
    sub = live.open([*SUM, {"field": "pnl", "agg": "max"}])
    live.poll(sub)
    with monkeypatch.context() as patched:
        _the_database_is_away(patched)
        live.push([{"id": 2}], mode="delete")
        live.poll(sub)
        assert sub.live_query.syncing
        live.push([{"id": 1}], mode="delete")
        frame = live.poll(sub)
        assert not sub.live_query.syncing
        assert {(p["colId"], p["value"], p["syncing"]) for p in frame["cellPatches"]} == {
            ("pnl_sum", None, False), ("pnl_max", None, False)}
        live.push([{"id": 3, "pnl": 4.0}], mode="update")  # the only value is the largest
        frame = live.poll(sub)
        assert not sub.live_query.syncing
        assert {(p["colId"], p["value"], p["syncing"]) for p in frame["cellPatches"]} == {
            ("pnl_sum", 4.0, False), ("pnl_max", 4.0, False)}


def test_a_figure_that_no_kept_state_has_stays_and_is_marked(monkeypatch):
    """B appears after the state that the lost maximum of A is taken from, and then loses its own maximum."""
    live = Live([{"id": 1, "desk": "A", "pnl": 1.0}, {"id": 2, "desk": "A", "pnl": 9.0}])
    sub = live.open([*SUM, {"field": "pnl", "agg": "max"}])
    live.poll(sub)
    with monkeypatch.context() as patched:
        _the_database_is_away(patched)
        live.push([{"id": 2}], mode="delete")
        live.poll(sub)
        live.push([{"id": 3, "desk": "B", "pnl": 4.0}, {"id": 4, "desk": "B", "pnl": 6.0}])
        live.poll(sub)
        assert [(row["desk"], row["pnl_max"], row.get("_syncing")) for row in sub.last_emitted_rows] == [
            ("A", 9.0, {"pnl_max"}), ("B", 6.0, None)]
        live.push([{"id": 4}], mode="delete")
        frame = live.poll(sub)
        assert {(p["rowId"], p["colId"], p["value"], p["syncing"]) for p in frame["cellPatches"]} == {
            ("B", "pnl_sum", 4.0, False), ("B", "pnl_max", 6.0, True)}


def test_a_maximum_is_not_taken_from_a_read_that_misses_a_change_without_its_rows(monkeypatch):
    """The read began before that change, which took the value that is the largest there. Another viewer who opens the
    view reads it whole, and then its own largest value goes."""
    largest, happened = [*SUM, {"field": "pnl", "agg": "max"}], []
    live = Live([{"id": number, "desk": "A", "pnl": float(number)} for number in range(1, 7)])
    sub = live.open(largest)
    live.poll(sub)

    def meanwhile():
        live.sql("DELETE FROM trades WHERE id = 5")
        live.adapter.notify_changed("trades")
        live.open(largest)
        assert not sub.live_query.syncing
        live.push([{"id": 4}], mode="delete")
        happened.append(True)

    around_next_read(monkeypatch, sub.live_query, after=meanwhile)
    live.push([{"id": 6}], mode="delete")
    live.poll(sub)
    until(lambda: happened)
    settled(sub.live_query)
    live.poll(sub)
    assert shown(sub, "pnl_max") == {"A": 3.0, "TOTAL": 3.0}
    assert shown(sub) == {"A": 6.0, "TOTAL": 6.0}


def test_infinite_values_are_no_figure_and_leave_no_trace():
    live = Live([{"id": 1, "desk": "A", "pnl": 1.0}, {"id": 2, "desk": "A", "pnl": 4.0}, {"id": 3, "desk": "B", "pnl": 2.0}])
    sub = live.open([{"field": "pnl", "agg": agg} for agg in ("sum", "avg", "min", "max", "count")])

    def figures(desk):
        live.poll(sub)
        settled(sub.live_query)
        live.poll(sub)
        return next([row[f"pnl_{agg}"] for agg in ("sum", "avg", "min", "max", "count")]
                    for row in sub.last_emitted_rows if row["desk"] == desk)

    for infinite, low, high in ((float("inf"), 4.0, None), (float("-inf"), None, 4.0)):
        live.push([{"id": 1, "pnl": infinite}], mode="update")
        assert figures("A") == [None, None, low, high, 2]
        live.push([{"id": 1, "pnl": 1.0}], mode="update")
        assert figures("A") == [5.0, 2.5, 1.0, 4.0, 2]
        assert figures("B") == [2.0, 2.0, 2.0, 2.0, 1]


ADDED = {"pnl_sum": "sum(pnl)", "pnl_avg": "avg(pnl)", "pnl_weighted_avg": "sum(pnl * size) / sum(size)"}


def _open_added(live):
    return live.open([*SUM, {"field": "pnl", "agg": "avg"},
                      {"field": "pnl", "agg": "weighted_avg", "weightField": "size"}])


def _assert_added(live, sub):
    figures = ", ".join(ADDED.values())
    expected = {row[0]: row[1:] for row in live.sql(f"SELECT desk, {figures} FROM trades GROUP BY 1")}
    expected["TOTAL"], = live.sql(f"SELECT {figures} FROM trades")
    found = [shown(sub, column) for column in ADDED]
    assert {name: tuple(column[name] for column in found) for name in found[0]} == {
        name: pytest.approx(row, rel=1e-9) for name, row in expected.items()}


@pytest.mark.parametrize("large", [1e13, 1e20, 1e300, 9.99e307])
@pytest.mark.parametrize(("value", "weight", "mode", "change"), [
    (1, 0.1, "update", {"pnl": 0.01}), (0.01, 1, "update", {"size": 0.1}), (0.0, 1, "update", {"size": 0.1}),
    (1, 1, "update", {"desk": "B", "pnl": 0.01, "size": 0.1}), (1, 0.1, "delete", {})])
def test_a_large_value_that_goes_leaves_no_trace(monkeypatch, large, value, weight, mode, change):
    """What the database lost of the other values, when it added them to the large one, cannot be told from memory."""
    first = {"id": 1, "desk": "A", "pnl": large if value == 1 else value, "size": large if weight == 1 else weight}
    live = Live([first, *({"id": n, "desk": "AAB"[n % 3], "pnl": n / 100, "size": n / 10} for n in range(2, 400))])
    monkeypatch.setattr(scheduler, "_LONGEST_RETRY", 0.02)
    sub = _open_added(live)
    live.poll(sub)
    with monkeypatch.context() as patched:
        _the_database_is_away(patched)
        live.push([{"id": 1, **change}], mode)
        frame = live.poll(sub)
        marked = {patch["colId"] for patch in frame["cellPatches"] if patch["rowId"] == "A" and patch["syncing"]}
        assert marked == {"pnl_weighted_avg", *(["pnl_sum", "pnl_avg"] if value == 1 else [])}
    settled(sub.live_query)
    _assert_added(live, sub)


@pytest.mark.parametrize("large", [[1e20], [1e300, 1e150], [1e150, 1e300], [1.7e308, -1.7e308]])
def test_large_values_that_come_and_go_leave_no_trace(large):
    """In a group that the database added up, and in one that is made of pushes alone."""
    live = Live([{"id": 0, "desk": "A", "pnl": 1e20, "size": 1.0},
                 *({"id": n, "desk": "A", "pnl": n / 10, "size": 1.0} for n in range(1, 50))])
    sub = _open_added(live)
    live.push([{"id": 100 + n, "desk": "B", "pnl": n / 10, "size": 1.0} for n in range(1, 50)])
    rows = [{"id": 200 + n, "desk": desk, "pnl": value, "size": 1.0}
            for n, (desk, value) in enumerate(itertools.product("AB", large))]
    live.push(rows)
    live.push([{"id": row["id"]} for row in rows], "delete")
    live.push([{"id": 0}], "delete")
    settled(sub.live_query)
    _assert_added(live, sub)


@pytest.mark.parametrize("large", [Decimal("1E+200"), Decimal("12345678901234567890.123456789")])
def test_a_sum_of_decimals_keeps_every_digit(large):
    cell, small = SufficientStatCell.empty("sum"), Decimal("1E-200")
    for value in (small, large, small):
        cell.add(value)
    assert cell.total - large == 2 * small
    cell.remove(large)
    assert cell.total == 2 * small


def test_a_sum_is_read_again_only_if_its_last_digits_could_be_seen(monkeypatch):
    """Accounts whose total is zero, a small value beside a large one that changes all the time, a group that is emptied
    to its last rows, and values that all return to zero."""
    live = Live([{"id": n, "desk": "A", "pnl": (-1) ** n * 1000.1, "size": 1.0} for n in range(200)]
                + [{"id": 200, "desk": "B", "pnl": 5e6, "size": 1.0}, {"id": 201, "desk": "B", "pnl": 0.25, "size": 2.0},
                   *({"id": 300 + n, "desk": "C", "pnl": 3.3, "size": 1.5} for n in range(100)),
                   *({"id": 500 + n, "desk": "D", "pnl": 0.0, "size": 0.5} for n in range(3))])
    sub = _open_added(live)
    live.poll(sub)
    query, reads = sub.live_query, []
    read = query._read_beside
    monkeypatch.setattr(query, "_read_beside", lambda engine: reads.append(engine) or read(engine))
    for turn in range(20):
        live.push([{"id": 900, "desk": "A", "pnl": 3.0, "size": 1.0}])
        live.push([{"id": 900}], "delete")
        live.push([{"id": 2 * turn, "pnl": 7.0 + turn}, {"id": 2 * turn + 1, "pnl": -7.0 - turn}], "update")
        live.push([{"id": 200, "pnl": 5e6 + turn}], "update")
        live.push([{"id": 300 + 4 * turn + n} for n in range(4)], "delete")
        live.push([{"id": 500, "pnl": 0.1}, {"id": 501, "pnl": 0.2}], "update")
        live.push([{"id": 500, "pnl": 0.0}, {"id": 501, "pnl": 0.0}], "update")
        live.poll(sub)
        assert not query.syncing
        assert shown(sub)["D"] == 0.0
        _assert_added(live, sub)
    assert not reads


@pytest.mark.parametrize("cols, change, where", [
    ((), {"book": "y"}, {"A x", "A y"}),  # what both groups are part of has the same rows as before
    ((), {"desk": "B"}, {"A", "A x", "B", "B x"}),
    ((), {"pnl": 0.1}, set()),
    ((), {"pnl": 0.2}, {"", "A", "A x"}),
    (("side",), {"side": "sell"}, {"", "A", "A x"}),
], ids=["another book", "another desk", "the same value", "another value", "another pivot column"])
def test_a_value_that_stays_in_a_group_is_not_counted_again(cols, change, where):
    """A sum of doubles keeps its last digits, and still counts as the one that was read from the same rows."""
    rows = [{"id": n, "desk": desk, "book": book, "side": "buy", "pnl": 0.1 * n} for n, desk, book in [
        (1, "A", "x"), (2, "A", "x"), (3, "A", "y"), (4, "B", "x"), (5, "B", "y")]]
    live = Live(rows)
    vals = [{"field": "pnl", "agg": agg} for agg in ("sum", "avg", "max")]
    state = live.open(vals=vals, rows=("desk", "book"), cols=cols).live_query.state
    before = {path: dict(group.cells) for path, group in state.groups.items()}
    state.apply(live.source.apply_mutation_batch("trades", [{**rows[0], **change}], mode="upsert", key_fields=["id"]))
    counted = {" ".join(state.groups[path].path_values) for path, cells in before.items()
               if any(state.groups[path].cells.get(key) is not cell for key, cell in cells.items())}
    assert counted == where


def test_a_value_that_returns_before_it_is_acknowledged_is_sent():
    live = Live([{"id": 1, "desk": "A", "pnl": 100.0}, {"id": 2, "desk": "B", "pnl": 1.0}])
    sub = live.open()
    acked = sub.event_seq
    live.poll(sub, ack_seq=acked)
    screen = None
    for value in (110.0, 100.0):
        live.push([{"id": 1, "pnl": value}], mode="update")
        for patch in live.poll(sub, ack_seq=acked).get("cellPatches", []):
            if "A" in patch["canonicalPath"]:
                screen = patch["value"]
        assert screen == value


# ------------------------------------------------------------------------- shared state

def test_every_property_of_a_measure_separates_the_shared_state():
    changed = {"weighted_field": "w", "expression": "a * b", "percentile": 0.9, "separator": ";", "null_handling": "as_zero",
               "filter_condition": "x", "order_by": "t", "ratio_numerator": "a", "ratio_denominator": "b",
               "ratio_format": "percentage", "ratio_null_value": 0.0, "window_func": "rank", "window_group_by": ["d"],
               "window_order_by": ["d"], "window_frame_start": -3, "window_frame_end": 0, "formula_scope": "columns"}
    assert changed.keys() == {f.name for f in fields(Measure)} - {"field", "agg", "alias"}, "a new field must be listed"
    keys = {build_live_spec_fingerprint(PivotSpec(table="t", measures=[Measure("v", "sum", "m", **extra)]))
            for extra in ({}, *({name: value} for name, value in changed.items()))}
    assert len(keys) == len(changed) + 1
    assert build_live_spec_fingerprint(PivotSpec(table="t", sort=[{"field": "a"}])) == build_live_spec_fingerprint(PivotSpec(table="t"))


def test_every_value_of_a_filter_or_of_a_right_separates_the_shared_state():
    values = [1, "1", 1.0, "1.0", True, "True", "true", Decimal("1"), "", " ", "A", "a", " a", "\u0061\u0301", "\u00e1",
              date(2026, 1, 1), "2026-01-01", datetime(2026, 1, 1), "2026-01-01 00:00:00", UUID(int=1), str(UUID(int=1))]
    filters = [[{"field": "a", "op": "=", "value": value}] for value in [*values, None, "None", "null"]]
    assert len({build_live_spec_fingerprint(PivotSpec(table="t", filters=f)) for f in filters}) == len(filters)
    rules = RuntimeDatasetAuthorizer({"t": {"rowSecurity": {"mode": "claims", "claims": {"claim": "a"}}}})
    rights = [*values[:8], *values[10:], [1, "1"], ["1", 1], ["A", "a"]]
    grants = [rules.authorize(principal=User(id="u", username="u", role="viewer", attributes={"claim": value}), table="t")
              for value in rights]
    assert len({grant.scope_fingerprint for grant in grants}) == len({grant.right for grant in grants}) == len(rights)


def test_two_formulas_with_one_name_are_two_results():
    live = Live([{"id": 1, "desk": "A", "pnl": 100.0, "qty": 4.0}])
    base = [*SUM, {"field": "qty", "agg": "sum"}]
    views = [live.open([*base, {"field": "formula_1", "agg": "formula", "formula": text}])
             for text in ("pnl / qty", "pnl * qty")]
    assert [shown(view, "formula_1")["A"] for view in views] == [25.0, 400.0]


def test_a_view_is_never_shared_before_it_has_its_state(monkeypatch):
    live = Live([{"id": 1, "desk": "A", "pnl": 5.0}])
    entered = threading.Event()
    acquire, spec = live.broker._coordinator.acquire_live_query, live.spec()
    native = coordinator_module.SharedLiveQuery.initialize

    def slow(query):  # the first viewer has registered the view and has not read it yet
        entered.set()
        time.sleep(0.5)
        return native(query)

    monkeypatch.setattr(coordinator_module.SharedLiveQuery, "initialize", slow)
    first = threading.Thread(target=acquire, args=(spec,))
    first.start()
    entered.wait(10)
    second = acquire(spec)
    assert second.materialize_hierarchy_rows()[1]["pnl_sum"] == 5.0
    first.join(10)
    assert second.ref_count == 2


def test_a_view_that_failed_to_open_is_not_kept(monkeypatch):
    live = Live([{"id": 1, "desk": "A", "pnl": 5.0}])
    with monkeypatch.context() as patched:
        _the_database_is_away(patched)
        with pytest.raises(RuntimeError):
            live.open()
    assert shown(live.open()) == {"A": 5.0, "TOTAL": 5.0}


# ------------------------------------------------------------------------- pivot columns, conditions, values

def test_a_pivot_column_stays_while_it_has_rows():
    live = Live([{"id": 1, "desk": "A", "year": "2025", "pnl": 5.0}, {"id": 2, "desk": "A", "year": "2026", "pnl": None},
                 {"id": 3, "desk": "A", "year": "2026", "pnl": None}, {"id": 4, "desk": "A", "year": "2026", "pnl": 9.0}])
    sub = live.open(cols=("year",))
    for gone, columns in ((2, ("2025", "2026")), (4, ("2025", "2026")), (3, ("2025",))):
        live.push([{"id": gone}], mode="delete")
        live.poll(sub)
        assert sub.live_query.col_keys == columns == tuple(y for (y,) in live.sql("SELECT DISTINCT year FROM trades ORDER BY 1"))


def test_pivot_columns_have_the_names_of_the_main_table():
    from pivot_engine.transport.core_bridge import core_column_catalog

    rows = [{"id": 1, "desk": "A", "year": None, "q": "Q1", "pnl": 5.0}, {"id": 2, "desk": "A", "year": "2026", "q": None, "pnl": 7.0},
            {"id": 3, "desk": "A", "year": "", "q": "Q1", "pnl": 11.0}]
    live = Live(rows)
    for cols in (("year",), ("year", "q")):
        sub = live.open(cols=cols)
        live.push([{"id": 10 + len(cols), "desk": "B", "year": None, "q": None, "pnl": 1.0}])
        live.poll(sub)
        spec = PivotSpec(table="trades", rows=["desk"], columns=list(cols), measures=[Measure("pnl", "sum", "pnl_sum")],
                         pivot_config=PivotConfig(enabled=True))
        catalog = core_column_catalog(lambda _: live.adapter.controller.resolve_table("trades"), spec)
        shown_keys = sub.live_query.col_keys
        assert sorted(key.strip("\0") for key in shown_keys) == sorted(entry["_col_key"] for entry in catalog)
        _, total = sub.live_query.materialize_hierarchy_rows()
        for entry in catalog:
            where = " AND ".join(f"{c} IS NOT DISTINCT FROM {'NULL' if entry[c] is None else repr(entry[c])}" for c in cols)
            assert total[f"{entry['_col_key']}_pnl_sum"] == live.sql(f"SELECT sum(pnl) FROM trades WHERE {where}")[0][0]


def test_two_pivot_columns_with_one_name_are_refused():
    live = Live([{"id": 1, "desk": "A", "x": "a|b", "y": "c", "pnl": 5.0}])
    sub = live.open(cols=("x", "y"))
    live.push([{"id": 2, "desk": "A", "x": "a", "y": "b|c", "pnl": 7.0}])
    for _ in range(2):
        frame = live.poll(sub)
        assert (frame["type"], frame["mode"], frame["freshness"]["state"]) == ("HEARTBEAT", "unavailable", "stopped")
        assert "a|b|c" in frame["message"]
        assert shown(sub, "a|b|c_pnl_sum") == {"A": 5.0, "TOTAL": 5.0}, "the last state stays"
    live.push([{"id": 1}], mode="delete")
    live.poll(sub)
    assert shown(sub, "a|b|c_pnl_sum") == {"A": 7.0, "TOTAL": 7.0}


def test_a_condition_that_the_main_table_refuses_is_refused_at_opening():
    live = Live([{"id": 1, "desk": "A", "status": "open", "pnl": 5.0}])
    with pytest.raises(CoreUnsupported):
        live.open([{"field": "pnl", "agg": "sum", "filterCondition": "status = 'open'"}])


def test_a_hugeint_is_a_value_like_any_other(tmp_path):
    """What DuckDB's ``sum`` of integers returns; Ibis reads it as a decimal, a cursor as an int."""
    with duckdb.connect(tmp_path / "huge.duckdb") as con:
        con.execute("CREATE TABLE trades AS SELECT 1::BIGINT AS id, 'A' AS desk, 10::HUGEINT AS size")
    live = Live(None, file=(tmp_path / "huge.duckdb").as_posix())
    vals = [{"field": "size", "agg": "sum"}, {"field": "size", "agg": "max"}]
    views = [(live.open(vals, rows=rows, filters=filters), rows, filters)
             for rows, filters in ((("desk",), None), (("size",), {"size": {"type": "gte", "value": 20}}))]
    for index, size in enumerate((20, "30", 40.0, None)):
        live.push([{"id": 5 + index, "desk": "A", "size": size}])
        for view, rows, filters in views:
            live.poll(view)
            fresh = live.reopened().open(vals, rows=rows, filters=filters)
            assert view.live_query.materialize_hierarchy_rows() == fresh.live_query.materialize_hierarchy_rows()
    assert views[0][0].live_query.apply_batch(
        live.source.apply_mutation_batch("trades", [{"id": 90, "desk": "A", "size": 1}], mode="insert")
    ).strategy_used == "tier_a_incremental"


def test_row_images_hold_what_the_table_stores():
    schema = pa.schema([("id", pa.int64()), ("day", pa.date32()), ("amount", pa.decimal128(12, 2)),
                        ("single", pa.float32()), ("ref", pa.string())])
    live = Live(pa.Table.from_pylist([{"id": 1, "day": date(2026, 1, 5), "amount": Decimal("1.00"), "single": 0.5, "ref": "7"}], schema=schema))
    vals = [{"field": "amount", "agg": "sum"}, {"field": "single", "agg": "sum"}]
    views = [live.open(vals, rows=("day",)), live.open(vals, rows=("ref",)), live.open(vals, rows=("day",), cols=("ref",))]
    live.push([{"id": "2", "day": "2026-01-05", "amount": 1.239, "single": 0.1, "ref": 7},
               {"id": 3, "day": datetime(2026, 1, 6), "amount": "2.005", "single": 1, "ref": UUID(int=7)}])
    live.push([{"id": "1", "amount": "5.55"}], mode="upsert")
    assert live.sql("SELECT count(*) FROM trades") == [(3,)]
    for view, (rows, cols) in zip(views, ((("day",), ()), (("ref",), ()), (("day",), ("ref",)))):
        live.poll(view)
        fresh = live.reopened().open(vals, rows=rows, cols=cols)
        assert view.live_query.groups.keys() == fresh.live_query.groups.keys()
        assert view.live_query.col_keys == fresh.live_query.col_keys
        assert view.live_query.materialize_hierarchy_rows() == fresh.live_query.materialize_hierarchy_rows()
