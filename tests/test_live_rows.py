"""The rows of a live view: in the order of the table, with its open groups, each figure from one committed state."""

from __future__ import annotations

import itertools
import threading
import time

import ibis
import pyarrow as pa
import pytest

from pivot_engine.core.physical.union_all import days_of_tenor, tenor_days
from pivot_engine.live import view as view_module
from pivot_engine.streaming.exact_measure_engine import GroupValues, decode_wire_value
from pivot_engine.streaming.reactive_query_coordinator import SharedLiveQuery
from pivot_engine.streaming.subscription_broker import ViewportWindow
from pivot_engine.types.pivot_spec import Measure, PivotSpec

from .live_support import around_next_read, settled
from .test_live_recomputed_measures import Desk, formula, state, value

ROWS = [
    {"id": i, "desk": desk, "book": book, "quarter": quarter, "pnl": pnl, "place": place, "size": 1}
    for i, (desk, book, quarter, pnl, place) in enumerate([
        ("Bonds", "2Y", "Q1", 40, 3), ("Bonds", "10Y", "Q2", -90, 10), ("Bonds", "3M", "Q1", None, 1),
        ("Equities", "2Y", "Q1", -200, 9), ("Equities", "10Y", "Q1", 30, 8), ("Equities", None, "Q2", 5, 7),
        ("Metals", "1W", "Q2", None, 4), ("Metals", "2Y", "Q2", None, 5), ("alpha", "2Y", "Q1", 40, 6),
        ("alpha", "Jan 2027", "Q2", 41, 6), ("Zinc", "2Y", "Q1", 7, 0), (None, "2Y", "Q1", 7, 11),
    ])]
SUM, MEDIAN = value("sum"), value("median")


@pytest.fixture
def desk():
    built = Desk(ROWS, {"mode": "global"})
    yield built
    built.close()


SORTS = {
    "none": [],
    "first level down": [{"id": "desk", "desc": True}],
    "hierarchy column": [{"id": "hierarchy", "desc": True}],
    "second level": [{"id": "book", "desc": True}],
    "NULL members first": [{"id": "desk", "desc": False, "nulls": "first"}],
    "value": [{"id": "pnl_sum", "desc": True}],
    "value, NULL first": [{"id": "pnl_sum", "desc": True, "nulls": "first"}],
    "value ascending": [{"id": "pnl_sum", "desc": False}],
    "magnitude": [{"id": "pnl_sum", "desc": True, "sortType": "absolute"}],
    "value from SQL": [{"id": "pnl_median", "desc": True}],
    "two keys": [{"id": "pnl_sum", "desc": True}, {"id": "desk", "desc": True}, {"id": "book", "desc": True}],
    "tenor": [{"id": "book", "desc": False, "semanticType": "tenor"}],
    "tenor down": [{"id": "book", "desc": True, "sortType": "curve_pillar_tenor"}],
    "another column": [{"id": "desk", "desc": False, "sortKeyField": "place"}],
    "another column down": [{"id": "book", "desc": True, "sortKeyField": "place"}],
}
PIVOT_SORTS = {
    "a pivot column": [{"id": "Q1_pnl_sum", "desc": True}],
    "a pivot column, NULL first": [{"id": "Q2_pnl_sum", "desc": False, "nulls": "first"}],
    "a pivot column from SQL": [{"id": "Q1_pnl_median", "desc": True}],
    "the row total": [{"id": "__RowTotal__pnl_sum", "desc": True}],
    "the row total from SQL": [{"id": "__RowTotal__pnl_median", "desc": True}],
    "a value without its column": [{"id": "pnl_sum", "desc": True}],
    "another column": [{"id": "desk", "desc": False, "sortKeyField": "place"}],
    "a member between two values": [
        {"id": "Q1_pnl_sum", "desc": True}, {"id": "desk", "desc": True}, {"id": "Q2_pnl_sum", "desc": True}],
}
EXPANDED = {"all": True, "none": {}, "one": {"Bonds": True}, "all but one": {"__ALL__": True, "Bonds": False}}


def paths(rows) -> list:
    return [row["_path"] for row in rows if row["_path"] != "__grand_total__"]


def assert_same_order(desk, shown: dict) -> None:
    user = desk.user()
    view = desk.open(user, shown)
    view.settle()
    window = {"subscriptionId": view.id, "startRow": 0, "endRow": 200, "sortMode": "live_sort"}
    frame = view.send("modify_viewport", window)
    table = desk.table(user, shown)
    assert paths(frame["rows"]) == paths(table.values())
    assert frame["rowCount"] == len(paths(table.values()))
    if shown.get("showRowTotals") is False:
        assert not any(key.startswith("__RowTotal__") for row in frame["rows"] for key in row)
    view.apply(frame)
    view.assert_equals(table)


@pytest.mark.parametrize("expanded", EXPANDED.values(), ids=EXPANDED)
@pytest.mark.parametrize("sorting", SORTS.values(), ids=SORTS)
def test_the_rows_are_in_the_order_of_the_table(desk, sorting, expanded):
    assert_same_order(desk, state([SUM, MEDIAN], sorting=sorting, expanded=expanded))


@pytest.mark.parametrize("totals", [True, False], ids=["row totals", "no row totals"])
@pytest.mark.parametrize("sorting", PIVOT_SORTS.values(), ids=PIVOT_SORTS)
def test_the_rows_of_a_pivoted_view_are_in_the_order_of_the_table(desk, sorting, totals):
    assert_same_order(desk, state([SUM, MEDIAN], ("quarter",), sorting=sorting, showRowTotals=totals))


@pytest.mark.parametrize("window", ["rank", "cumulative", "percent_of_parent", "running_avg"])
def test_ranks_and_running_figures_follow_the_order(desk, window):
    for sorting in SORTS["value"], SORTS["first level down"], SORTS["another column down"]:
        assert_same_order(desk, state([SUM, value("sum", windowFn=window, alias="w")], sorting=sorting))


def _total(first: int, second: int) -> list:
    """Rows of a new group that bring the totals of the quarters, -76 and -44, to these."""
    return [{**ROWS[0], "id": 100 + i, "desk": "Rest", "quarter": quarter, "pnl": pnl}
            for i, (quarter, pnl) in enumerate([("Q1", first + 76), ("Q2", second + 44)])]


@pytest.mark.parametrize("total", [(-76, -44), (500, 300), (0, 0), (-90, 140)],
                         ids=["negative totals", "positive totals", "no totals", "one of each"])
@pytest.mark.parametrize("window", ["percent_of_grand_total", "percent_of_col", "percent_of_row"])
def test_rows_that_are_ordered_by_a_share_are_in_the_order_of_the_table(desk, window, total):
    desk.commit(_total(*total), "insert")
    sorts = {"desc": True}, {"desc": False}, {"desc": True, "sortType": "absolute"}
    for agg, sort in itertools.product(("sum", "median", "max"), sorts):
        shares = [value(agg, windowFn=window, alias="share")]
        assert_same_order(desk, state(shares, sorting=[{"id": "share", **sort}]))
        for column, totals in itertools.product(("Q1_share", "__RowTotal__share"), (True, False)):
            assert_same_order(desk, state(
                shares, ("quarter",), sorting=[{"id": column, **sort}], showRowTotals=totals))


@pytest.mark.parametrize("columns", [(), ("quarter",)], ids=["", "by quarter"])
@pytest.mark.parametrize("window", ["percent_of_grand_total", "percent_of_col"])
def test_the_order_of_the_shares_follows_the_sign_of_the_total(desk, window, columns):
    user = desk.user()
    shown = state([value(agg, windowFn=window, alias=agg) for agg in ("sum", "median", "count")], columns,
                  sorting=[{"id": "Q1_sum" if columns else "sum", "desc": True}], showRowTotals=False)
    view = desk.open(user, shown)
    view.send("modify_viewport", {"subscriptionId": view.id, "startRow": 0, "endRow": 200, "sortMode": "live_sort"})
    for total in (500, 300), (0, 0), (-10, -10), (-90, 140):
        desk.commit(_total(*total), "upsert")
        view.settle()
        table = desk.table(user, shown)
        view.assert_equals(table)
        kept = desk.live.broker.get_subscription(view.id).last_emitted_rows
        assert paths(kept) == paths(table.values()), total


def test_rows_are_in_the_order_of_the_shares_that_they_show_while_one_is_read_again(desk, monkeypatch):
    """The largest value of all is gone, and so is what every share was taken of: they stay as they were until then."""
    share = value("max", windowFn="percent_of_grand_total", alias="share")
    shown = state([SUM, share], sorting=[{"id": "share", "desc": True}], expanded={})
    view = desk.open(desk.user(), shown)
    view.send("modify_viewport", {"subscriptionId": view.id, "startRow": 0, "endRow": 200, "sortMode": "live_sort"})
    query = desk.live.broker.get_subscription(view.id).live_query
    with monkeypatch.context() as patched:
        patched.setattr(query, "refresh_deferred", lambda **_: None)
        desk.commit([{"id": 9}], "delete")
        desk.commit([{"id": 10, "pnl": 35}], "update")  # more than Equities have, and that is known at once
        view.poll()
        rows = desk.live.broker.get_subscription(view.id).last_emitted_rows
        assert {row["_path"]: row["pnl_sum"] for row in rows}["Zinc"] == 35
        shares = [row["share"] for row in rows if row["share"] is not None]
        assert shares == sorted(shares, reverse=True) and len(shares) == 5
    view.settle()
    assert_same_order(desk, shown)


# Where the row of a group stands: before its rows, after them, or nowhere.
LAYOUTS = {
    "outline": {"layoutMode": "outline"}, "tabular": {"layoutMode": "tabular"},
    "tabular without subtotals": {"layoutMode": "tabular", "showSubtotals": False},
    "hierarchy without subtotals": {"layoutMode": "hierarchy", "showSubtotals": False},
}


@pytest.mark.parametrize("pivoted", [False, True], ids=["", "by quarter"])
@pytest.mark.parametrize("layout", LAYOUTS.values(), ids=LAYOUTS)
@pytest.mark.parametrize("sorting", SORTS.values(), ids=SORTS)
def test_every_layout_has_the_rows_of_the_table(desk, sorting, layout, pivoted):
    assert_same_order(desk, state([SUM, MEDIAN], ("quarter",) * pivoted, sorting=sorting, **layout))


@pytest.mark.parametrize("layout", LAYOUTS.values(), ids=LAYOUTS)
def test_a_layout_with_other_options_has_the_rows_of_the_table(desk, layout):
    for more in (
        {"expanded": {}}, {"expanded": {"Bonds": True}}, {"showColTotals": False}, {"rowFields": ["desk"]},
        {"rowFields": []}, {"rowFields": ["desk", "book", "quarter"], "sorting": SORTS["another column"]},
        {"rowFields": ["desk", "book", "quarter"],
         "sorting": [{"id": "book", "desc": True}, {"id": "pnl_sum", "desc": False}]},
        *({"sorting": [{"id": "ratio", "desc": True}], "valConfigs": [SUM, formula("pnl * -2")], "expanded": opened}
          for opened in (True, {"Bonds": True}, {})),
    ):
        assert_same_order(desk, state([SUM, MEDIAN], **{**layout, **more}))
    for sorting in PIVOT_SORTS.values():
        assert_same_order(desk, state([SUM, MEDIAN], ("quarter",), sorting=sorting, **layout))


@pytest.mark.parametrize("layout", LAYOUTS.values(), ids=LAYOUTS)
@pytest.mark.parametrize("window", ["rank", "cumulative", "percent_of_parent", "running_avg"])
def test_figures_that_need_other_rows_are_those_of_the_table_in_every_layout(desk, window, layout):
    """A group that has no row in the layout is no parent to be a percentage of (REQ-AGG-007)."""
    for more in (
        {"sorting": SORTS["value"]}, {"sorting": SORTS["second level"]}, {"sorting": SORTS["another column down"]},
        {"rowFields": ["desk"]}, {"rowFields": ["desk", "book", "quarter"]},
    ):
        for agg in "sum", "median":
            assert_same_order(desk, state([SUM, value(agg, windowFn=window, alias="w")], **{**layout, **more}))


@pytest.mark.parametrize("agg", ["max", "median"])
def test_a_figure_that_waits_for_the_database_keeps_the_layout(desk, monkeypatch, agg):
    share = value(agg, windowFn="percent_of_parent", alias="share")
    shown = state([SUM, share], **LAYOUTS["tabular without subtotals"])
    view = desk.open(desk.user(), shown)
    view.settle()
    query = desk.live.broker.get_subscription(view.id).live_query
    monkeypatch.setattr(query, "refresh_deferred", lambda **_: None)
    desk.commit([{"id": 9}], "delete")  # the largest value of all, so no share is known
    view.poll()
    leaves = [path for path in view.rows if path != "__grand_total__"]
    assert leaves and all((path, "share") in view.syncing for path in leaves)
    assert {view.rows[path]["share"] for path in leaves} == {None}


@pytest.mark.parametrize("layout", LAYOUTS.values(), ids=LAYOUTS)
def test_a_layout_stays_while_rows_come_and_go(desk, layout):
    shown = state([SUM, MEDIAN], sorting=SORTS["value"], **layout)
    view = desk.open(desk.user(), shown)
    row = {"id": 100, "desk": "New", "book": "2Y", "quarter": "Q1", "pnl": 3, "place": 5, "size": 1}
    for change, mode in ([row, {**row, "id": 101, "book": "10Y"}], "insert"), ([{"id": 100}], "delete"):
        desk.commit(change, mode)
        view.settle()
        table = desk.table(desk.user(), shown)
        view.assert_equals(table)
        kept = desk.live.broker.get_subscription(view.id).last_emitted_rows
        assert paths(kept) == paths(table.values())
        assert set(paths(view.rows.values())) == set(paths(kept))


def test_a_viewer_can_change_the_layout(desk):
    user, shown = desk.user(), state([SUM], sorting=SORTS["value"])
    view = desk.open(user, shown)
    window = {"subscriptionId": view.id, "startRow": 0, "endRow": 200}
    for layout in (*LAYOUTS.values(), {}):
        now = {**shown, **layout}
        frame = desk.command(user, now, "modify_viewport", window, view.scope)
        assert paths(frame["rows"]) == paths(desk.table(user, now).values()), layout


@pytest.mark.parametrize("layout", LAYOUTS.values(), ids=LAYOUTS)
def test_a_comparison_and_a_frozen_view_keep_the_layout(desk, layout):
    shares = [value(agg, windowFn=window, alias=f"{agg}_{name}") for agg in ("sum", "median")
              for name, window in (("share", "percent_of_parent"), ("part", "percent_of_grand_total"))]
    user, shown = desk.user(), state([SUM, *shares], sorting=SORTS["value"], **layout)
    view, before = desk.open(user, shown), desk.table(user, shown)
    view.settle()
    window = {"subscriptionId": view.id, "startRow": 0, "endRow": 200, "sortMode": "live_sort"}
    captured = desk.command(user, shown, "capture_baseline", {"label": "before"}, view.scope)["snapshot"]["snapshotId"]
    desk.commit([{**ROWS[0], "pnl": 500}], "upsert")
    view.apply(view.send("set_baseline", {**window, "baselineId": captured}))
    view.settle()
    after = desk.table(user, shown)
    view.assert_equals(after)
    compared = view.send("modify_viewport", {**window, "baselineId": captured})["rows"]
    assert paths(compared) == paths(after.values())
    for row in compared:
        for name in "pnl_sum", "sum_share", "median_share", "sum_part", "median_part":
            assert decode_wire_value(row["_baseline"][name]) == pytest.approx(before[row["_path"]][name])

    view.apply(view.send("freeze", {"subscriptionId": view.id}))
    desk.commit([{**ROWS[1], "pnl": 9999}], "upsert")
    scrolled = view.send("modify_viewport", {**window, "startRow": 2})
    assert paths(scrolled["rows"]) == paths(after.values())[2:]
    view.apply(scrolled)
    view.assert_equals(dict(list(after.items())[2:]))


def test_a_sort_can_be_one_rule(desk):
    spec = PivotSpec("trades", rows=["desk"], measures=[Measure("pnl", "sum", "pnl_sum")],
                     sort={"field": "pnl_sum", "order": "desc"})
    broker = desk.adapter.get_streaming_stack()["broker"]
    _, frame = broker.subscribe(spec=spec, viewport=ViewportWindow())
    broker.close()
    table = desk.adapter.controller.run_pivot(spec, return_format="dict")["rows"]
    assert [row["desk"] for row in frame["rows"]] == [row[0] for row in table]


def test_the_order_follows_the_changes(desk):
    shown = state([SUM, MEDIAN], sorting=SORTS["value"], expanded={})
    view = desk.open(desk.user(), shown)
    view.settle()
    desk.commit([{"id": 100, "desk": "Zinc", "book": "2Y", "quarter": "Q1", "pnl": 5000, "place": 0, "size": 1}], "insert")
    view.settle()
    assert_same_order(desk, shown)
    assert next(iter(desk.table(desk.user(), shown))) == "Zinc"


def test_locked_rows_stay_until_one_comes_or_goes_or_others_are_shown(desk):
    """In each of these cases the screen reads its rows from the table, and the server goes on with the same order."""
    shown = state([SUM], sorting=SORTS["value"], expanded={})
    view = desk.open(desk.user(), shown)

    def places() -> tuple:
        """The rows as the server keeps them for the viewer, and as the table has them."""
        kept = desk.live.broker.get_subscription(view.id).last_emitted_rows
        return paths(kept), paths(desk.table(desk.user(), shown).values())

    first, new = places()[0], {"id": 100, "desk": "New", "book": "2Y", "quarter": "Q1", "pnl": 3, "place": 5, "size": 1}
    for pnl, change, mode in (9000, [new], "insert"), (-9000, [{"id": 100}], "delete"):
        desk.commit([{"id": 3, "pnl": pnl}], "update")
        assert not view.poll().get("rowOps")
        assert places()[0] == first != places()[1]
        desk.commit(change, mode)
        view.poll()
        first, now = places()
        assert first == now
    desk.commit([{"id": 3, "pnl": 9000}], "update")
    view.poll()
    for stop, stays in (200, True), (199, False):
        view.send("modify_viewport", {"subscriptionId": view.id, "startRow": 0, "endRow": stop})
        kept, now = places()
        assert (kept == first) == stays == (kept != now)


def test_a_row_keeps_its_place_while_the_value_that_it_is_sorted_by_is_read_again(desk, monkeypatch):
    desk.commit([{"id": 100, "desk": "Zinc", "book": "2Y", "quarter": "Q1", "pnl": 1, "place": 5, "size": 1}], "insert")
    shown = state([SUM], sorting=SORTS["another column"], expanded={})
    view = desk.open(desk.user(), shown)
    query = next(iter(desk.live.broker._subscriptions.values())).live_query
    window = {"subscriptionId": view.id, "startRow": 0, "endRow": 200, "sortMode": "live_sort"}
    with monkeypatch.context() as patched:
        patched.setattr(query, "refresh_deferred", lambda **_: None)
        desk.commit([{"id": 10}], "delete")  # the row of Zinc with the first place of all
        assert paths(view.send("modify_viewport", window)["rows"])[:2] == ["Zinc", "Bonds"]
    assert query.syncing
    settled(query)  # the sort key is hidden, so it has no syncing mark on the screen
    assert paths(view.poll()["rows"]) == ["Bonds", "Metals", "Zinc", "alpha", "Equities", ""]
    view.settle()
    assert paths(view.send("modify_viewport", window)["rows"]) == ["Bonds", "Metals", "Zinc", "alpha", "Equities", ""]
    assert_same_order(desk, shown)


# ---------------------------------------------------------------------------- the rows of a window


def test_window_arguments_for_sorting_and_comparison():
    sort = ({"field": "pnl_sum", "order": "desc"},)
    variance = ("pnl_sum", "delta", True)
    window = ViewportWindow(5, 15, None, None, (), sort, "live_sort", True, variance)
    assert (window.sort_specs, window.sort_mode, window.changed_only, window.sort_by_variance) == (
        sort, "live_sort", True, variance)
    assert window.collapsed_paths == ()


def test_only_the_rows_of_the_window_are_made(desk, monkeypatch):
    desk.commit([{"id": 1000 + i, "desk": f"D{i:04}", "book": "2Y", "quarter": "Q1", "pnl": i, "place": i, "size": 1}
                 for i in range(500)], "insert")
    made, row = set(), GroupValues.row
    monkeypatch.setattr(GroupValues, "row", lambda self, path: made.add(path) or row(self, path))
    view = desk.open(desk.user(), state([SUM], expanded={}))
    made.clear()
    frame = view.send("modify_viewport", {"subscriptionId": view.id, "startRow": 100, "endRow": 109})
    assert (len(frame["rows"]), frame["rowCount"]) == (10, 506)
    assert len(made) == 11, "the window and the grand total"


# ---------------------------------------------------------------------------- one state for each figure


@pytest.mark.parametrize(("agg", "removed", "previous", "remaining"), [
    ("max", 0, 40, -90), ("min", 1, -90, 40), ("median", 0, -25, -90)])
def test_a_poll_delivers_the_sum_without_waiting_for_a_long_read(desk, monkeypatch, agg, removed, previous, remaining):
    shown = state([SUM, value(agg, alias="price")], expanded={})
    view = desk.open(desk.user(), shown)
    view.settle()
    query, done = desk.live.broker.get_subscription(view.id).live_query, threading.Event()
    monkeypatch.setattr(view_module, "_FOR_ITS_LAST_FIGURES", view_module._FOR_ITS_LAST_FIGURES._replace(seconds=60))
    monkeypatch.setattr(query._beside, "seconds", 1.0)  # that is how long the last one took
    around_next_read(monkeypatch, query, before=lambda: done.wait(60))
    desk.commit([{"id": removed}], "delete")
    started = time.monotonic()
    frame = view.poll()
    assert time.monotonic() - started < 30, "the viewer waited for the background read"
    assert {p["colId"]: (p["value"], p["syncing"]) for p in frame["cellPatches"] if p["rowId"] == "Bonds"} == {
        "pnl_sum": (remaining, False), "price": (previous, True)}
    assert view.poll()["type"] == "HEARTBEAT"
    done.set()
    view.settle()
    assert view.rows["Bonds"]["price"] == remaining
    view.assert_equals(desk.table(desk.user(), shown))


@pytest.mark.parametrize("agg", ["max", "median"])
def test_what_is_read_in_a_moment_arrives_with_the_sum(desk, monkeypatch, agg):
    view = desk.open(desk.user(), state([SUM, value(agg, alias="price")], expanded={}))
    view.settle()
    query = desk.live.broker.get_subscription(view.id).live_query
    monkeypatch.setattr(query._beside, "seconds", 0.01)  # the last one, as on a machine that has nothing else to do
    monkeypatch.setattr(view_module, "_FOR_ITS_LAST_FIGURES", view_module._FOR_ITS_LAST_FIGURES._replace(seconds=60))
    desk.commit([{"id": 0}], "delete")
    frame = view.poll()
    assert {p["colId"]: (p["value"], p["syncing"]) for p in frame["cellPatches"] if p["rowId"] == "Bonds"} == {
        "pnl_sum": (-90, False), "price": (-90, False)}


@pytest.mark.parametrize("agg", ["max", "median"])
def test_pending_figures_use_the_pivot_columns_of_their_own_state(desk, monkeypatch, agg):
    desk.commit([{**ROWS[0], "id": 100, "pnl": 20}], "insert")
    shown = state([SUM, value(agg, alias="price"), value(agg, alias="share", windowFn="percent_of_row"),
                   formula("[Q1_price] - [Q2_pnl_sum]", "gap", formulaScope="columns")],
                  ("quarter",), expanded={}, showRowTotals=False, filters={"desk": {"type": "eq", "value": "Bonds"}})
    view = desk.open(desk.user(), shown)
    view.settle()
    query = desk.live.broker.get_subscription(view.id).live_query
    held = {name: view.rows["Bonds"][name] for name in ("Q1_share", "gap")}
    assert all(value is not None for value in held.values())
    with monkeypatch.context() as patched:
        patched.setattr(query, "refresh_deferred", lambda **_: None)
        desk.commit([{"id": 0}, {"id": 1}], "delete")
        frame = view.poll()
        assert frame["colKeys"] == ["Q1"]
        row = view.rows["Bonds"]
        assert row["Q1_pnl_sum"] == 20
        assert "Q2_pnl_sum" not in row
        assert set(held) <= set(row["_syncing"])
        assert {name: row[name] for name in held} == held
    view.settle()
    assert view.rows["Bonds"]["Q1_share"] == 1
    assert view.rows["Bonds"]["gap"] is None


def test_a_new_pivot_column_receives_its_empty_values_after_an_earlier_read(desk, monkeypatch):
    shown = state([SUM, MEDIAN], ("quarter",), expanded={}, showRowTotals=False)
    monkeypatch.setattr(SharedLiveQuery, "refresh_deferred", lambda self, **_: None)
    view = desk.open(desk.user(), shown)
    query = desk.live.broker.get_subscription(view.id).live_query
    earlier = query._read_deferred()
    desk.commit([{**ROWS[0], "id": 100, "quarter": "Q3"}], "insert")
    snapshot = view.poll()
    assert snapshot["colKeys"] == ["Q1", "Q2", "Q3"]
    column = "Q3_pnl_median"
    assert ("Zinc", column) in view.syncing
    query._install_deferred(earlier)
    partial = view.apply(view.send("poll", {"subscriptionId": view.id, "ackSeq": snapshot["seq"]}))
    assert ("Zinc", column) in view.syncing
    query._install_deferred(query._read_deferred())
    view.apply(view.send("poll", {"subscriptionId": view.id, "ackSeq": partial["seq"]}))
    assert not view.syncing
    assert view.rows["Zinc"][column] is None
    assert view.rows["Bonds"][column] == 40
    view.assert_equals(desk.table(desk.user(), shown))


def test_a_figure_over_several_others_takes_them_from_one_state(desk, monkeypatch):
    """The sum follows the changes at once and the median later. What is computed from both waits for the median."""
    across = formula("[pnl_sum] - [size_median]", "gap", formulaScope="columns")
    shown = state([SUM, value("median", "size"), across, formula("pnl / size", "ratio")], expanded={})
    view = desk.open(desk.user(), shown)
    view.settle()
    query = next(iter(desk.live.broker._subscriptions.values())).live_query
    read, gate = query._read_deferred, threading.Event()
    monkeypatch.setattr(query, "_read_deferred", lambda: gate.wait(10) and read())
    desk.commit([{"id": 0, "pnl": 1040, "size": 5}, {"id": 1, "size": 5}], "update")
    frame = view.poll()
    assert {p["colId"]: (p["value"], p["syncing"]) for p in frame["cellPatches"] if p["rowId"] == "Bonds"} == {
        "pnl_sum": (950, False), "size_median": (1, True), "gap": (-51, True), "ratio": (-50, True)}
    gate.set()
    view.settle()
    assert (view.rows["Bonds"]["gap"], view.rows["Bonds"]["ratio"]) == (945, 190)
    view.assert_equals(desk.table(desk.user(), shown))


@pytest.mark.parametrize("agg", ["max", "median"])
def test_a_pending_running_total_keeps_the_order_of_its_own_rows(desk, monkeypatch, agg):
    shown = state([SUM, value(agg, windowFn="cumulative", alias="running"),
                   formula("[running] + [pnl_sum]", "combined", formulaScope="columns")], expanded={})
    view = desk.open(desk.user(), shown)
    view.settle()
    query = desk.live.broker.get_subscription(view.id).live_query
    before = view.rows["alpha"].copy()
    with monkeypatch.context() as patched:
        patched.setattr(query, "refresh_deferred", lambda **_: None)
        desk.commit([{"id": i} for i in [0, 1, 2, 9]], "delete")
        view.poll()
        assert "Bonds" not in view.rows
        assert view.rows["alpha"]["pnl_sum"] == 40
        for commit in None, {"id": 3, "pnl": 1}:  # then the viewer does not have the rows of Bonds any more
            if commit is not None:
                desk.commit([commit], "update")
                view.poll()
            for column in ("running", "combined"):
                assert ("alpha", column) in view.syncing
                assert view.rows["alpha"][column] == before[column]
    view.settle()
    assert view.rows["alpha"]["running"] != before["running"]
    view.assert_equals(desk.table(desk.user(), shown))


@pytest.mark.parametrize("sorting", [
    [], [{"id": "median", "desc": True}], [{"id": "desk", "desc": True}], SORTS["value"], SORTS["another column down"],
], ids=["members", "the median", "members down", "the sum", "another column"])
@pytest.mark.parametrize("mode", ["in_place", "live_sort"])
def test_running_figures_follow_while_the_table_goes_on_changing(desk, monkeypatch, sorting, mode):
    """Each read of the database is older than the last change when it arrives. Its figures are shown all the same."""
    measures = [SUM, value("median", alias="median"), value("median", windowFn="cumulative", alias="running")]
    shown = state(measures, expanded={}, sorting=sorting)
    view = desk.open(desk.user(), shown)
    view.settle()
    window = {"subscriptionId": view.id, "startRow": 0, "endRow": 200, "sortMode": mode}
    view.apply(view.send("modify_viewport", window))
    query = desk.live.broker.get_subscription(view.id).live_query
    monkeypatch.setattr(query, "refresh_deferred", lambda **_: None)
    for step in 1, 2, 3:
        desk.commit([{"id": 3, "pnl": 1000 * step}], "update")
        if mode == "live_sort":  # the order of the table then: the locked order can be another one
            expected = desk.table(desk.user(), shown)
        else:
            order, total, expected = [path for path in view.rows if path != "__grand_total__"], 0, {}
            medians = desk.table(desk.user(), shown)
            for path in order:
                total += medians[path]["median"] or 0
                expected[path] = {"running": total, "median": medians[path]["median"]}
        read = query._read_deferred()
        desk.commit([{"id": 10, "pnl": 7 + step}], "update")
        query._install_deferred(read)
        view.poll()
        for path in ("Equities", "Metals", "Zinc", "alpha"):
            assert view.rows[path]["running"] == expected[path]["running"], (step, path)
            assert ("running" in [column for name, column in view.syncing if name == path]), (step, path)
    monkeypatch.undo()
    view.settle()
    if mode == "live_sort":
        view.assert_equals(desk.table(desk.user(), shown))


def test_a_running_figure_waits_if_the_order_of_its_rows_is_not_known(desk, monkeypatch):
    """The rows are ordered by a median, and the last state that knew every maximum does not have the medians."""
    shown = state([MEDIAN, value("max", windowFn="cumulative", alias="running")], expanded={},
                  sorting=[{"id": "pnl_median", "desc": True}])
    view = desk.open(desk.user(), shown)
    view.settle()
    window = {"subscriptionId": view.id, "startRow": 0, "endRow": 200, "sortMode": "live_sort"}
    view.apply(view.send("modify_viewport", window))
    before = {path: row.get("running") for path, row in view.rows.items()}
    query = desk.live.broker.get_subscription(view.id).live_query
    with monkeypatch.context() as patched:
        patched.setattr(query, "refresh_deferred", lambda **_: None)
        desk.commit([{"id": 9}], "delete")  # the largest value of alpha
        view.poll()
        for path in ("Bonds", "Equities", "Metals", "Zinc", "alpha"):
            assert (view.rows[path]["running"], (path, "running") in view.syncing) == (before[path], True)
    view.settle()
    view.assert_equals(desk.table(desk.user(), shown))


def test_a_change_of_another_column_leaves_a_figure_alone(desk):
    view = desk.open(desk.user(), state([SUM, value("max"), value("sum", "size")]))
    query = desk.live.broker.get_subscription(view.id).live_query
    before = {path: dict(group.cells) for path, group in query.groups.items()}
    desk.commit([{"id": 0, "size": 9}, {"id": 3, "pnl": -201}], "update")
    frame = view.poll()
    assert {p["colId"] for p in frame["cellPatches"] if p["rowId"].startswith("Bonds")} == {"size_sum"}
    for path, group in query.groups.items():
        if group.path_values[:1] == ("Bonds",):
            for alias in "pnl_sum", "pnl_max":
                assert group.cells[("", alias)] is before[path][("", alias)]


@pytest.mark.parametrize("change", [{"desk": "Metals"}, {"book": "3M"}, {"quarter": "Q2"}])
def test_a_row_takes_its_figures_to_its_new_place(desk, change):
    shown = state([SUM, value("max"), value("weighted_avg", weightField="size")], ("quarter",))
    view = desk.open(desk.user(), shown)
    desk.commit([{"id": 0, **change}], "update")
    view.settle()
    view.assert_equals(desk.table(desk.user(), shown))


def test_a_new_weight_changes_a_weighted_average(desk):
    shown = state([value("weighted_avg", weightField="size")])
    view = desk.open(desk.user(), shown)
    desk.commit([{"id": 0, "size": 9}], "update")
    view.settle()
    view.assert_equals(desk.table(desk.user(), shown))


@pytest.mark.parametrize(("options", "read"), [
    ({"showRowTotals": True}, True),
    ({"showRowTotals": False}, False),
    ({"showRowTotals": False, "sorting": PIVOT_SORTS["the row total"]}, False),  # the sums tell it
    ({"showRowTotals": False, "sorting": PIVOT_SORTS["the row total from SQL"]}, True),
])
def test_row_totals_are_read_to_be_shown_or_to_order_the_rows(desk, options, read):
    view = desk.open(desk.user(), state([SUM, MEDIAN], ("quarter",), **options))
    view.settle()
    total = desk.live.broker.get_subscription(view.id).live_query._deferred.groups["[]"]
    assert (("__RowTotal__", "pnl_median") in total.cells) == read


def test_a_viewer_who_orders_by_a_row_total_does_not_get_a_view_without_it(desk):
    others = desk.open(desk.user(), state([SUM, MEDIAN], ("quarter",), showRowTotals=False))
    others.settle()
    assert_same_order(desk, state(
        [SUM, MEDIAN], ("quarter",), showRowTotals=False, sorting=PIVOT_SORTS["the row total from SQL"]))


def test_a_rank_waits_with_the_value_that_was_removed(desk, monkeypatch):
    """One group loses its largest value: the ranks of all of them depend on it."""
    shown = state([SUM, value("max", windowFn="rank", alias="place"), value("max", alias="top")], expanded={})
    view = desk.open(desk.user(), shown)
    view.settle()
    before = {path: row["place"] for path, row in view.rows.items()}
    query = next(iter(desk.live.broker._subscriptions.values())).live_query
    read, gate = query._read_beside, threading.Event()
    monkeypatch.setattr(query, "_read_beside", lambda engine: gate.wait(10) and read(engine))
    desk.commit([{"id": 9}], "delete")  # 41, the largest of all
    view.poll()
    assert {path: row["place"] for path, row in view.rows.items()} == before
    assert {path for path, column in view.syncing if column == "place"} == set(view.rows)
    assert {path for path, column in view.syncing if column == "top"} == {"alpha", "__grand_total__"}
    assert (view.rows["alpha"]["pnl_sum"], view.rows["alpha"]["top"]) == (40, 41)
    gate.set()
    view.settle()
    view.assert_equals(desk.table(desk.user(), shown))


# ---------------------------------------------------------------------------- tenors

TEXTS = [
    "1D", "2w", "6M", "10Y", "1.5y", " 3 m ", "3x", "3mm", "M3", "", " ", "0D", "00012D", "1.D", ".5Y", "1e3D", "-1D",
    "2026-01-05", " 2026-12-31 ", "2026-1-5", "2026-13-45", "Jan 2027", "january 2027", "Febr 1999", "ju 2020", "Foo 2020",
    "Jan  2027", "Jan\t2027", "Jan 27", "jan2027", "١D", "1D\n", "\n1D", "10Y extra", "Sept 2026", "MAY 2026",
]


def test_a_tenor_has_the_same_days_in_memory_as_in_the_database():
    con = ibis.duckdb.connect()
    con.con.execute("SET threads=1")
    table = con.create_table("t", pa.table({"text": TEXTS}))
    found = table.select(text=table.text, days=tenor_days(table.text)).to_pyarrow().to_pylist()
    assert {row["text"]: row["days"] for row in found} == {text: pytest.approx(days_of_tenor(text)) for text in TEXTS}
    assert sum(days_of_tenor(text) is not None for text in TEXTS) > 15
