"""Live values that row deltas cannot maintain: medians, distinct counts, deviations, ranks, ratios over them.

SQL recomputes them beside the sums, which are kept in memory.
"""

from __future__ import annotations

import asyncio
import itertools
import random
import threading
import time
import uuid
from types import SimpleNamespace
from typing import Optional

import pyarrow as pa
import pytest

from pivot_engine import PivotRuntimeService, RuntimeDatasetAuthorizer, create_tanstack_adapter
from pivot_engine.runtime.http_transport import RuntimeHttpGateway
from pivot_engine.streaming.exact_measure_engine import decode_wire_value
from pivot_engine.streaming.reactive_query_coordinator import SharedLiveQuery
from pivot_engine.streaming.subscription_broker import ViewportWindow
from pivot_engine.types.pivot_spec import Measure, PivotSpec

from .live_support import around_next_read, caught_up, settled
from .test_streaming_diff_correctness import _make_stack

SYNCING = "_syncing"


def _trades(count: int = 80, seed: int = 5) -> list[dict]:
    pick = random.Random(seed)
    return [_trade(i, pick) for i in range(count)]


def _trade(key: int, pick: random.Random) -> dict:
    return {
        "id": key,
        "desk": pick.choice(["Bonds", "Equities", "Metals"]),
        "book": pick.choice(["Core", "Macro"]),
        "quarter": pick.choice(["Q1", "Q2"]),
        "pnl": pick.choice([None, *range(-9, 30)]),
        "size": pick.randint(1, 5),
    }


def _with_its_layout(state: dict) -> tuple[dict, dict]:
    """The state of an interface as its requests have it, and the part of it that travels beside."""
    beside = {name: state[name] for name in ("layoutMode",) if name in state}
    return {name: value for name, value in state.items() if name not in beside}, beside


class Desk:
    """One dataset, its HTTP gateway and the live views opened on it. An ``adapter`` that is given has the table
    already."""

    def __init__(self, rows: list[dict], security: Optional[dict] = None, adapter=None) -> None:
        self.address = f":memory:{uuid.uuid4().hex}"
        self.adapter = adapter or create_tanstack_adapter(backend_uri=self.address)
        if adapter is None:
            self.adapter.controller.load_data_from_arrow("trades", pa.Table.from_pylist(rows))
        service = PivotRuntimeService(adapter_getter=lambda: self.adapter)
        self.authorizer = RuntimeDatasetAuthorizer({"trades": {
            "roles": {"trader"}, "operations": {"read"},
            "rowSecurity": security or {"mode": "claims", "claims": {"books": "book"}},
        }})
        self.gateway = RuntimeHttpGateway(lambda: service, dataset_authorizer=self.authorizer)
        self.live = self.gateway.subscription_service
        self.sequence = itertools.count(1)

    def user(self, *books: str):
        return SimpleNamespace(id="user-" + "-".join(books), role="trader", attributes={"books": list(books)})

    def answer(self, user, state: dict, start: int = 0, stop: int = 200, client: str = "", **more) -> dict:
        """What the table answers now to ``client`` for its rows ``start`` to ``stop``, as a browser asks for them.
        ``more``: of its request."""
        number, (state, layout) = next(self.sequence), _with_its_layout(state)
        response = asyncio.run(self.gateway.process({
            "schemaVersion": 1, "kind": "data", "requestId": str(number), "table": "trades", "sessionId": "s",
            "clientInstance": client or user.id, "stateEpoch": 1, "windowSeq": number, "abortGeneration": 1,
            "state": state, "payload": {"table": "trades", "start": start, "end": stop, "needs_col_schema": True,
                                        "intent": "viewport", **layout, **more},
        }, principal=user))
        assert response["status"] == "data", response
        return response["payload"]

    def command(self, user, state: dict, action: str, payload: dict, row_scope) -> dict:
        """What the server answers to a live command."""
        state, layout = _with_its_layout(state)
        return self.live.handle_command(
            table="trades", action=action, payload={**layout, **payload}, state=state, principal=user,
            row_scope=row_scope)

    def table(self, user, state: dict) -> dict:
        return {row["_path"]: row for row in self.answer(user, state)["data"]}

    def commit(self, rows: list[dict], mode: str) -> None:
        self.live.source_adapter.apply_mutation_batch("trades", rows, mode=mode, key_fields=["id"])

    def open(self, user, state: dict) -> "View":
        return View(self, user, state)

    def close(self) -> None:
        self.live.close()
        self.adapter.get_streaming_stack()["broker"].close()
        self.adapter.controller.close()


class View:
    """What a browser holds: the snapshot, then every patch applied to it."""

    def __init__(self, desk: Desk, user, state: dict) -> None:
        self.desk, self.user, self.state = desk, user, state
        self.scope = desk.authorizer.authorize(principal=user, table="trades", operation="read")
        self.rows: dict[str, dict] = {}
        self.syncing: set[tuple[str, str]] = set()
        self.apply(self.send("subscribe", {"startRow": 0, "endRow": 200}))

    def send(self, action: str, payload: dict) -> dict:
        frame = self.desk.command(self.user, self.state, action, payload, self.scope)
        self.id = frame.get("subscriptionId", getattr(self, "id", None))
        return frame

    def apply(self, frame: dict) -> dict:
        if frame["type"] == "SNAPSHOT":
            rows = [*frame["rows"], *([frame["grandTotal"]] if frame["grandTotal"] else [])]
            self.rows = {row["_path"]: dict(row) for row in rows}
            self.syncing = {(row["_path"], column) for row in rows for column in row.get(SYNCING, ())}
        for op in frame.get("rowOps") or ():
            if op["op"] != "move":  # a row that is added comes with its own marks
                self.syncing = {(path, column) for path, column in self.syncing if path != op["rowId"]}
                self.rows.pop(op["rowId"], None)
            if op["op"] == "insert":
                self.rows[op["rowId"]] = dict(op["rowData"])
                self.syncing |= {(op["rowId"], column) for column in op["rowData"].get(SYNCING, ())}
        patches = [(p["rowId"], p["colId"], p) for p in frame.get("cellPatches") or ()]
        patches += [("__grand_total__", column, p) for column, p in (frame.get("grandTotalPatch") or {}).items()]
        for path, column, patch in patches:
            self.rows[path][column] = patch["value"]
            (self.syncing.add if patch.get("syncing") else self.syncing.discard)((path, column))
        return frame

    def poll(self) -> dict:
        viewer = self.desk.live.broker.get_subscription(self.id)
        if viewer is not None:
            caught_up(viewer.live_query)
        return self.apply(self.send("poll", {"subscriptionId": self.id}))

    def settle(self) -> None:
        """Poll as a stream does, until the recomputed values have arrived."""
        deadline = time.monotonic() + 20
        while time.monotonic() < deadline:
            if self.poll()["type"] == "HEARTBEAT" and not self.syncing:
                return
            time.sleep(0.005)
        pytest.fail(f"still syncing: {sorted(self.syncing)[:5]}")

    def assert_equals(self, expected: dict) -> None:
        wrong = []
        for path, row in expected.items():
            for column, value in row.items():
                if column in self.state["rowFields"] or column in ("depth", "subRows"):
                    continue
                if column.startswith("_") and not column.startswith("__RowTotal__"):
                    continue
                live = decode_wire_value(self.rows.get(path, {}).get(column, "absent"))
                same = live is value is None or (
                    isinstance(live, (int, float)) and value is not None and live == pytest.approx(value, abs=1e-9))
                if not same and live != value:
                    wrong.append((path, column, "table", value, "live", live))
        assert not wrong, wrong[:6]


@pytest.fixture
def desk():
    built = Desk(_trades())
    yield built
    built.close()


def value(agg: str, field: str = "pnl", **options) -> dict:
    return {"field": field, "agg": agg, **options}


def formula(expression: str, name: str = "ratio", **options) -> dict:
    return {"field": name, "agg": "formula", "formula": expression, "label": name, **options}


def state(measures: list[dict], columns: tuple = (), **options) -> dict:
    return {
        "rowFields": ["desk", "book"], "colFields": list(columns), "valConfigs": measures, "filters": {},
        "sorting": [], "expanded": True, "showColTotals": True, "showRowTotals": bool(columns), **options,
    }


BASIC = [value("sum"), value("count"), value("avg")]
HOLISTIC = ["median", "count_distinct", "stddev", "variance", "array_agg"]
MEASURES = {
    **{agg: [*BASIC, value(agg)] for agg in HOLISTIC},
    "first": [value("sum"), value("first", orderBy="id")],
    "last": [value("sum"), value("last", orderBy="id")],
    "ratio over a median": [value("sum"), value("median", "size"), formula("pnl / size")],
    "formula over a formula": [value("median"), formula("pnl * 2", formulaRef="twice"), formula("twice + 1", "more")],
    "formula over a field with no measure": [value("sum"), formula("size * 2")],
    "formula over a percentage": [value("sum", windowFn="percent_of_grand_total"), formula("pnl * 100")],
    **{f"{window} of {agg}": [value("sum", "size"), value(agg, windowFn=window)]
       for window in ("percent_of_row", "percent_of_col", "percent_of_grand_total") for agg in ("median", "avg", "sum")},
}
NO_COLUMNS = {f"{window} of {agg}": [value("sum", "size"), value(agg, windowFn=window)]
              for window in ("rank", "dense_rank", "cumulative", "running_avg", "moving_avg", "percent_of_parent")
              for agg in ("median", "avg", "sum")}
CASES = [pytest.param(m, c, id=f"{name}{' by quarter' if c else ''}")
         for columns, group in (((), {**MEASURES, **NO_COLUMNS}), (("quarter",), MEASURES))
         for name, m in group.items() for c in (columns,)]


@pytest.mark.parametrize(("measures", "columns"), CASES)
def test_every_live_measure_equals_the_table_before_and_after_a_tick(desk, measures, columns):
    user, shown = desk.user("Core", "Macro"), state(measures, columns)
    view = desk.open(user, shown)
    view.settle()
    view.assert_equals(desk.table(user, shown))
    desk.commit([{"id": 900, "desk": "Bonds", "book": "Core", "quarter": "Q2", "pnl": 25, "size": 4}], "insert")
    desk.commit([{"id": 3, "pnl": -7}, {"id": 4, "pnl": 12}], "update")
    desk.commit([{"id": 5}], "delete")
    view.settle()
    view.assert_equals(desk.table(user, shown))


def test_a_view_without_any_row_left_stops_recomputing(desk):
    """The grand total of an empty view is up to date once the database confirms it has no rows."""
    view = desk.open(desk.user("Core", "Macro"), state([value("median"), value("sum")], columns=("quarter",)))
    view.settle()
    desk.commit([{"id": key} for key in range(80)], "delete")
    view.settle()
    assert set(view.rows) <= {"__grand_total__"}
    assert not view.syncing


def test_formula_over_displayed_columns_follows_the_stream(desk):
    user = desk.user("Core", "Macro")
    shown = state([value("median"), formula("[Q1_pnl_median] - [Q2_pnl_median]", formulaScope="columns")], ("quarter",))
    view = desk.open(user, shown)
    desk.commit([{"id": 900 + i, "desk": "Bonds", "book": "Core", "quarter": "Q2", "pnl": 29, "size": 1}
                 for i in range(30)], "insert")
    view.settle()
    expected = desk.table(user, shown)
    assert expected["Bonds"]["ratio"] is not None
    view.assert_equals(expected)


def test_two_viewers_equal_sql_after_random_inserts_updates_and_deletes(desk):
    """Different views, filters and row access over the same commits, checked with plain SQL."""
    pick = random.Random(11)
    everything = desk.open(desk.user("Core", "Macro"), state(
        [*BASIC, value("median"), value("count_distinct"), value("stddev")], ("quarter",)))
    restricted = desk.open(desk.user("Macro"), state(
        [value("sum"), value("median"), value("max")], filters={"size": {"type": "gte", "value": 2}}))
    keys, new_key = list(range(80)), itertools.count(1000)
    for step in range(60):
        action = pick.choice(["insert", "update", "delete"])
        if action == "insert":
            rows = [_trade(next(new_key), pick) for _ in range(3)]
            keys += [row["id"] for row in rows]
        elif action == "update":
            rows = [{**_trade(key, pick)} if pick.random() < 0.5 else {"id": key, "pnl": pick.randint(-9, 60)}
                    for key in pick.sample(keys, 3)]
        else:
            rows = [{"id": keys.pop(pick.randrange(len(keys)))} for _ in range(3)]
        desk.commit(rows, action)
        if step % 7 == 0:
            everything.poll()
        if step % 5 == 0:
            restricted.poll()
    cursor = desk.adapter.controller.con.con.cursor()

    def sql(select: str, where: str, group: str) -> list[dict]:
        result = cursor.execute(f"SELECT desk, book, {select} FROM trades WHERE {where} GROUP BY {group}")
        names = [d[0] for d in result.description]
        return [dict(zip(names, row)) for row in result.fetchall()]

    def path(row: dict) -> str:
        return "|||".join(p for p in (row.pop("desk"), row.pop("book")) if p) or "__grand_total__"

    everything.settle()
    restricted.settle()
    aggregates = {
        "pnl_sum": "sum(pnl)", "pnl_count": "count(pnl)", "pnl_avg": "avg(pnl)", "pnl_median": "median(pnl)",
        "pnl_count_distinct": "count(DISTINCT pnl)", "pnl_stddev": "stddev_samp(pnl)",
    }
    filters = {"Q1_": "FILTER (quarter = 'Q1')", "Q2_": "FILTER (quarter = 'Q2')", "__RowTotal__": ""}
    select = ", ".join(f'{call} {where} AS "{prefix}{name}"'
                       for prefix, where in filters.items() for name, call in aggregates.items())
    everything.assert_equals({path(row): row for row in sql(select, "true", "ROLLUP (desk, book)")})
    restricted.assert_equals({path(row): row for row in sql(
        "sum(pnl) AS pnl_sum, median(pnl) AS pnl_median, max(pnl) AS pnl_max",
        "size >= 2 AND book = 'Macro'", "ROLLUP (desk, book)")})
    assert not any("Core" in row_path for row_path in restricted.rows)


# ------------------------------------------------------------------ speed, coalescing and the syncing mark


@pytest.fixture
def slow_median(monkeypatch):
    """Recomputes that wait for the test, and a count of them."""
    gate = SimpleNamespace(go=threading.Event(), started=threading.Event(), runs=0, running=0, most=0)
    read = SharedLiveQuery._read_deferred

    def slow(query):
        values = read(query)
        gate.runs += 1
        gate.running += 1
        gate.most = max(gate.most, gate.running)
        gate.started.set()
        assert gate.go.wait(20)
        gate.running -= 1
        return values

    monkeypatch.setattr(SharedLiveQuery, "_read_deferred", slow)
    yield gate
    gate.go.set()


def _mixed_spec() -> PivotSpec:
    return PivotSpec(table="trades", rows=["desk"], measures=[
        Measure(field="pnl", agg="sum", alias="pnl_sum"), Measure(field="pnl", agg="median", alias="pnl_median")])


def _until(condition, seconds: float = 10.0) -> None:
    deadline = time.monotonic() + seconds
    while not condition():
        assert time.monotonic() < deadline, "timed out"
        time.sleep(0.005)


def test_sums_and_commits_do_not_wait_for_a_slow_median(slow_median):
    adapter, source, _, _, _, broker = _make_stack(pa.Table.from_pylist(_trades()))
    first, snapshot = broker.subscribe(spec=_mixed_spec(), viewport=ViewportWindow(0, 50))
    # The median is not known yet: it is announced as syncing, never sent as an empty value.
    assert snapshot["grandTotal"][SYNCING] == ["pnl_median"]
    assert "pnl_median" not in snapshot["grandTotal"]
    assert all("pnl_median" not in row and "pnl_sum" in row for row in snapshot["rows"])

    total = decode_wire_value(snapshot["grandTotal"]["pnl_sum"])
    for step in range(1, 21):
        source.apply_mutation_batch("trades", [{"id": 500 + step, "desk": "Bonds", "book": "Core", "quarter": "Q1",
                                                "pnl": 1, "size": 1}], mode="insert", key_fields=["id"])
        frame = broker.poll_updates(first.subscription_id, ack_seq=first.event_seq)
        assert frame["summary"]["strategy"] == "tier_a_incremental"
        assert frame["grandTotalPatch"]["pnl_sum"]["value"] == total + step
        assert "pnl_median" not in frame["grandTotalPatch"]
    other, _ = broker.subscribe(
        spec=PivotSpec(table="trades", rows=["book"], measures=[Measure(field="pnl", agg="sum", alias="s")]),
        viewport=ViewportWindow(0, 50))
    source.apply_mutation_batch("trades", [{"id": 600, "desk": "Bonds", "book": "Core", "quarter": "Q1", "pnl": 1,
                                            "size": 1}], mode="insert", key_fields=["id"])
    assert broker.poll_updates(other.subscription_id)["type"] == "PATCH"
    assert (slow_median.runs, slow_median.most) == (1, 1), "21 commits share the recompute that is in flight"

    slow_median.go.set()
    live = first.live_query

    def settled() -> bool:
        broker.poll_updates(first.subscription_id, ack_seq=first.event_seq)
        return live.deferred_revision == live.last_applied_revision

    _until(settled)
    assert slow_median.runs == 2, "one more recompute covers all the commits made meanwhile"
    expected = adapter.controller.con.con.cursor().execute("SELECT median(pnl) FROM trades").fetchone()[0]
    broker.poll_updates(first.subscription_id, ack_seq=first.event_seq)
    assert first.last_emitted_grand_total["pnl_median"] == expected
    assert SYNCING not in first.last_emitted_grand_total


def test_an_old_median_is_marked_until_the_new_one_arrives(slow_median):
    slow_median.go.set()
    _, source, _, _, _, broker = _make_stack(pa.Table.from_pylist(_trades()))
    sub, snapshot = broker.subscribe(spec=_mixed_spec(), viewport=ViewportWindow(0, 50))
    _until(lambda: broker.poll_updates(sub.subscription_id, ack_seq=sub.event_seq)["type"] == "HEARTBEAT"
           and SYNCING not in sub.last_emitted_grand_total)
    before = sub.last_emitted_grand_total["pnl_median"]
    time.sleep(0.1)  # the rest between two recomputes
    slow_median.go.clear()
    source.apply_mutation_batch(
        "trades", [{"id": 700 + i, "desk": "Bonds", "book": "Core", "quarter": "Q1", "pnl": 1000, "size": 1}
                   for i in range(200)], mode="insert", key_fields=["id"])
    frame = broker.poll_updates(sub.subscription_id, ack_seq=sub.event_seq)
    patch = frame["grandTotalPatch"]["pnl_median"]
    assert (patch["value"], patch["syncing"]) == (before, True)
    marked = {p["rowId"]: p["syncing"] for p in frame["cellPatches"] if p["colId"] == "pnl_median"}
    assert marked == {"Bonds": True}, "a desk that no row touched keeps a current median"

    slow_median.go.set()
    seen = []
    _until(lambda: seen.append(broker.poll_updates(sub.subscription_id, ack_seq=sub.event_seq)) or any(
        (f.get("grandTotalPatch") or {}).get("pnl_median") for f in seen))
    patch = next(f["grandTotalPatch"]["pnl_median"] for f in seen if f.get("grandTotalPatch"))
    assert (patch["value"], patch["syncing"], patch["tickDir"]) == (1000, False, "up")


def test_a_failing_recompute_keeps_the_marked_value_and_is_not_repeated_at_once(monkeypatch):
    _, source, _, _, _, broker = _make_stack(pa.Table.from_pylist(_trades()))
    sub, _ = broker.subscribe(spec=_mixed_spec(), viewport=ViewportWindow(0, 50))
    _until(lambda: broker.poll_updates(sub.subscription_id)["type"] == "HEARTBEAT" and sub.live_query.deferred_revision)
    before = sub.last_emitted_grand_total["pnl_median"]
    time.sleep(0.1)
    calls = []

    def broken(query):
        calls.append(query)
        raise RuntimeError("the database is away")

    monkeypatch.setattr(SharedLiveQuery, "_read_deferred", broken)
    source.apply_mutation_batch("trades", [{"id": 1, "pnl": 1000}], mode="update", key_fields=["id"])
    _until(lambda: broker.poll_updates(sub.subscription_id, ack_seq=sub.event_seq) and calls)
    for _ in range(10):
        broker.poll_updates(sub.subscription_id, ack_seq=sub.event_seq)
        time.sleep(0.01)
    assert len(calls) == 1
    assert sub.last_emitted_grand_total["pnl_median"] == before
    assert "pnl_median" in sub.last_emitted_grand_total[SYNCING]


def test_closing_a_view_stops_its_recompute(slow_median):
    _, _, _, _, coordinator, broker = _make_stack(pa.Table.from_pylist(_trades()))
    sub, _ = broker.subscribe(spec=_mixed_spec(), viewport=ViewportWindow(0, 50))
    assert slow_median.started.wait(10)
    broker.unsubscribe(sub.subscription_id)
    slow_median.go.set()
    assert coordinator.active_live_query_count() == 0
    _until(lambda: sub.live_query._recompute.done())
    assert sub.live_query.deferred_revision == 0


def test_baseline_and_freeze_have_the_median(desk):
    user = desk.user("Core", "Macro")
    shown = state([value("sum"), value("median"), value("median", windowFn="rank", alias="place")])
    view = desk.open(user, shown)
    view.settle()
    before = desk.table(user, shown)
    captured = view.send("capture_baseline", {"label": "before"})["snapshot"]["snapshotId"]
    view.id = next(iter(desk.live.broker._subscriptions))
    desk.commit([{"id": 900 + i, "desk": "Bonds", "book": "Core", "quarter": "Q1", "pnl": 50, "size": 1}
                 for i in range(40)], "insert")
    view.apply(view.send("set_baseline", {"subscriptionId": view.id, "baselineId": captured, "startRow": 0, "endRow": 200}))
    view.settle()
    after = desk.table(user, shown)
    view.assert_equals(after)
    row = view.rows["Bonds"]
    assert decode_wire_value(row["_baseline"]["pnl_median"]) == before["Bonds"]["pnl_median"]
    assert decode_wire_value(row["_baseline"]["place"]) == before["Bonds"]["place"]

    view.apply(view.send("freeze", {"subscriptionId": view.id}))
    desk.commit([{"id": 2000, "desk": "Metals", "book": "Core", "quarter": "Q1", "pnl": 9999, "size": 1}], "insert")
    assert view.poll()["type"] == "HEARTBEAT"
    view.assert_equals(after)
    view.apply(view.send("resume", {"subscriptionId": view.id}))
    view.settle()
    view.assert_equals(desk.table(user, shown))


# ------------------------------------------------------------------ correctness of the in-memory path


def test_a_measure_with_its_own_condition_counts_only_matching_rows():
    adapter, source, _, _, _, broker = _make_stack(pa.Table.from_pylist(_trades()))
    spec = PivotSpec(table="trades", rows=["desk"], measures=[
        Measure(field="pnl", agg="sum", alias="big", filter_condition={"field": "size", "op": ">", "value": 3})])
    sub, _ = broker.subscribe(spec=spec, viewport=ViewportWindow(0, 50))
    source.apply_mutation_batch("trades", [{"id": 900, "desk": "Bonds", "book": "Core", "quarter": "Q1", "pnl": 500,
                                            "size": 1}], mode="insert", key_fields=["id"])
    expected = adapter.controller.con.con.cursor().execute("SELECT sum(pnl) FROM trades WHERE size > 3").fetchone()[0]
    _until(lambda: broker.poll_updates(sub.subscription_id)["type"] == "HEARTBEAT"
           and sub.live_query.deferred_revision == sub.live_query.last_applied_revision)
    assert sub.last_emitted_grand_total["big"] == expected


def test_percentiles_with_different_parameters_are_different_live_values():
    adapter, source, _, _, _, broker = _make_stack(pa.Table.from_pylist(_trades()))
    subs = {}
    for level in (0.1, 0.9):
        spec = PivotSpec(table="trades", rows=["desk"], measures=[
            Measure(field="pnl", agg="percentile", alias="p", percentile=level)])
        subs[level], _ = broker.subscribe(spec=spec, viewport=ViewportWindow(0, 50))
    for level, sub in subs.items():
        _until(lambda sub=sub: broker.poll_updates(sub.subscription_id)["type"] == "HEARTBEAT"
               and sub.live_query.deferred_revision > 0)
        expected = adapter.controller.con.con.cursor().execute(
            f"SELECT quantile_cont(pnl, {level}) FROM trades").fetchone()[0]
        assert sub.last_emitted_grand_total["p"] == pytest.approx(expected)


@pytest.mark.parametrize("moment", ["before", "after"])
def test_a_commit_made_during_a_partial_reread_still_reaches_the_other_groups(monkeypatch, moment):
    """Every group includes the commits made during the read of a new minimum."""
    _, source, _, _, coordinator, _ = _make_stack(pa.Table.from_pylist([
        {"id": 1, "desk": "Bonds", "pnl": 1.0}, {"id": 2, "desk": "Bonds", "pnl": 5.0},
        {"id": 3, "desk": "Metals", "pnl": 7.0}]))
    live = coordinator.acquire_live_query(PivotSpec(table="trades", rows=["desk"], measures=[
        Measure(field="pnl", agg="min", alias="low"), Measure(field="pnl", agg="sum", alias="total")]))
    later = []
    delete = source.apply_mutation_batch("trades", [{"id": 1}], mode="delete", key_fields=["id"])
    around_next_read(monkeypatch, live, **{moment: lambda: later.append(source.apply_mutation_batch(
        "trades", [{"id": 4, "desk": "Metals", "pnl": 100.0}], mode="insert", key_fields=["id"]))})
    live.apply_batch(delete)
    settled(live)
    live.apply_batch(later[0])
    rows, total = live.materialize_hierarchy_rows()
    assert {row["desk"]: row["total"] for row in rows} == {"Bonds": 5.0, "Metals": 107.0}
    assert {row["desk"]: row["low"] for row in rows} == {"Bonds": 5.0, "Metals": 7.0}
    assert total["total"] == 112.0


def test_a_column_keeps_its_place_while_it_still_has_rows():
    """A pivot column with rows stays visible while SQL computes its measures."""
    _, source, _, _, coordinator, _ = _make_stack(pa.Table.from_pylist([
        {"id": i, "desk": "Bonds", "quarter": "Q1", "pnl": float(i)} for i in range(5)]))
    live = coordinator.acquire_live_query(PivotSpec(table="trades", rows=["desk"], columns=["quarter"], measures=[
        Measure(field="pnl", agg="median", alias="m")]))
    live.apply_batch(source.apply_mutation_batch("trades", [{"id": 1}], mode="delete", key_fields=["id"]))
    assert live.col_keys == ("Q1",)
