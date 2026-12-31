"""A live view that is open, in each of its modes and from one to another: what a viewer sees is always the table."""

from __future__ import annotations

import time

import pytest

from pivot_engine.live import ExactLiveUnavailable, scheduler
from pivot_engine.live import view as view_module
from pivot_engine.live.eligibility import EXACT, REFRESH, RELOAD, UNAVAILABLE
from pivot_engine.live.freshness import now
from pivot_engine.live.refresh import NotHeld
from pivot_engine.resource_governor import ResourceExhaustedError, ResourceKind
from pivot_engine.runtime.subscription_service import subscription_failure
from pivot_engine.streaming.subscription_broker import ViewportWindow
from pivot_engine.types.pivot_spec import Measure, MeasureAxisConfig, PivotSpec

from .live_support import around_next_read, until
from .test_live_recomputed_measures import CASES, Desk, _trades, state, value

SUM, MEDIAN, MAX = value("sum"), value("median"), value("max")


@pytest.fixture
def desk():
    built = Desk(_trades())
    yield built
    built.close()


def everyone(desk):
    return desk.user("Core", "Macro")


def row(key: int, book: str = "Core", desk: str = "Bonds", pnl: int = 25) -> dict:
    return {"id": key, "desk": desk, "book": book, "quarter": "Q2", "pnl": pnl, "size": 4}


def coordinator(desk):
    return desk.adapter.get_streaming_stack()["coordinator"]


def allow_cells(desk, cells: int) -> None:
    """How large a live view may be that is opened from now on."""
    coordinator(desk)._max_incremental_bytes_per_query = 96 * cells


def capture(desk) -> str:
    """The table as it is now, to compare with."""
    return desk.adapter.capture_baseline("trades").snapshot_id


def copies(desk) -> int:
    """How many copies of a table are kept, whoever may see them."""
    kept = desk.adapter.get_streaming_stack()["snapshot_provider"]._entries.values()
    return sum(not each.marked_for_deletion for each in kept)


def count_reads(desk, monkeypatch) -> list:
    """The reads of whole views and of their medians from now on."""
    service, reads = desk.adapter.get_streaming_stack()["comparison_service"], []
    read = service.aggregate_relation_hierarchy
    monkeypatch.setattr(service, "aggregate_relation_hierarchy",
                        lambda *args, **options: reads.append(args) or read(*args, **options))
    return reads


def query_of(desk, view):
    return desk.live.broker.get_subscription(view.id).live_query


# --------------------------------------------------------------------- settings that change while a view is open


def test_an_open_view_follows_the_settings_of_its_table(desk):
    shown = state([SUM, MEDIAN], expanded={})
    view = desk.open(everyone(desk), shown)
    view.settle()
    desk.adapter.configure_live("main.TRADES", mode="refresh")
    desk.commit([row(900)], "insert")
    frame = view.poll()
    assert (frame["mode"], frame["summary"]["strategy"]) == (REFRESH, "tier_c_authoritative")
    assert not view.syncing, "one read gives the sum and the median"
    view.assert_equals(desk.table(view.user, shown))

    desk.adapter.configure_live("trades")
    assert view.poll()["mode"] == EXACT
    desk.commit([row(901)], "insert")
    # The table is not read again. The median can have come before the poll, or not yet.
    assert view.poll()["summary"]["strategy"] in ("tier_a_incremental", "tier_b_targeted_sql")
    view.settle()
    view.assert_equals(desk.table(view.user, shown))


def test_a_view_that_cannot_be_exact_stops_and_keeps_its_last_state(desk, monkeypatch):
    shown = state([SUM, MEDIAN], expanded={})
    view = desk.open(everyone(desk), shown)
    view.settle()
    before = {path: dict(figures) for path, figures in view.rows.items()}
    desk.adapter.configure_live("trades", mode="exact")
    says, reads = "This table cannot be kept exact: MEDIAN requires SQL evaluation", count_reads(desk, monkeypatch)
    for _ in range(2):
        frame = view.poll()
        assert (frame["type"], frame["mode"], frame["message"]) == ("HEARTBEAT", UNAVAILABLE, says)
        desk.commit([{"id": 3, "pnl": 500}], "update")
    assert view.rows == before and not view.syncing
    time.sleep(0.1)
    assert not reads, "a view that stopped is not read"
    with pytest.raises(ExactLiveUnavailable):
        desk.open(everyone(desk), shown)

    desk.adapter.configure_live("trades", mode="auto")
    view.settle()
    assert view.rows != before
    view.assert_equals(desk.table(view.user, shown))


def test_a_view_that_stopped_and_missed_nothing_goes_on(desk):
    shown = state([SUM, MEDIAN], expanded={})
    view = desk.open(everyone(desk), shown)
    view.settle()
    desk.adapter.configure_live("trades", mode="exact")
    assert view.poll()["mode"] == UNAVAILABLE
    desk.adapter.configure_live("trades", mode="auto")
    until(lambda: view.poll()["mode"] == EXACT)
    for pnl in 1000, 2000:
        desk.commit([{"id": number, "pnl": pnl} for number in range(200)], "update")
        view.settle()
        view.assert_equals(desk.table(view.user, shown))


def test_medians_that_are_being_read_while_the_view_stops_are_not_put_beside_newer_sums(desk, monkeypatch):
    shown = state([SUM, MEDIAN], expanded={})
    view = desk.open(everyone(desk), shown)
    view.settle()

    def stop():
        desk.commit([row(960, pnl=5000)], "insert")
        desk.adapter.configure_live("trades", mode="exact")

    around_next_read(monkeypatch, query_of(desk, view), after=stop)
    desk.commit([row(900 + number, pnl=1000 + number) for number in range(50)], "insert")
    until(lambda: view.poll()["mode"] == UNAVAILABLE and not view.syncing)
    view.assert_equals(desk.table(view.user, shown))


def test_settings_that_change_nothing_read_nothing(desk, monkeypatch):
    view = desk.open(everyone(desk), state([SUM]))
    service = desk.adapter.get_streaming_stack()["comparison_service"]
    monkeypatch.setattr(service, "aggregate_relation_hierarchy", lambda *_a, **_k: pytest.fail("the view is read again"))
    for settings in ({}, {"refresh_interval": 2}, {"mode": "exact"}):
        desk.adapter.configure_live("trades", **settings)
        assert view.poll()["type"] == "HEARTBEAT"
    desk.commit([row(900)], "insert")
    assert view.poll()["summary"]["strategy"] == "tier_a_incremental"


# --------------------------------------------------------------------- a view that stops shows one state


class Story:
    """A live view of sums, medians and largest values, and its table after each commit."""

    def __init__(self, desk, measures) -> None:
        self.desk = desk
        self.view = desk.open(everyone(desk), state(measures))
        self.view.settle()
        self.query, self.states = query_of(desk, self.view), [self.table()]

    def table(self) -> dict:
        return self.desk.table(self.view.user, self.view.state)

    def commit(self, rows, mode="insert") -> None:
        self.desk.commit(rows, mode)
        self.states.append(self.table())

    def shown(self) -> list[int]:
        """Which of these states the view shows, in every row and figure."""
        def is_shown(table) -> bool:
            try:
                self.view.assert_equals(table)
            except AssertionError:
                return False
            return self.view.rows.keys() == table.keys()

        return [number for number, table in enumerate(self.states) if is_shown(table)]

    def look(self) -> dict:
        """What the viewer gets, whether the view is up to date or not."""
        return self.view.apply(self.view.send("poll", {"subscriptionId": self.view.id}))

    def leave_figures_behind(self, monkeypatch) -> None:
        """One read beside the view, with a commit just before it and one after it. From then on there is none."""
        time.sleep(0.3)  # the view is not as old as its first read
        read, first = self.query._read_beside, [True]

        def beside(engine):
            if not first:
                raise ConnectionError("no answer")
            first.pop()
            self.commit([row(901, pnl=2000)])
            known = read(engine)
            self.commit([{"id": 901, "pnl": 7}], "update")  # it was the largest value
            return known

        monkeypatch.setattr(self.query, "_read_beside", beside)
        if self.query._shown.aliases:
            self.commit([row(900, desk="Rates", pnl=1000)])
        else:
            self.commit([{"id": self.largest()}], "delete")
        until(lambda: self.look() and len(self.states) == 4 and self.query._beside.failures)
        self.look()
        assert self.view.syncing and not self.shown()

    def largest(self) -> int:
        con = self.desk.adapter.controller.con.con.cursor()
        return con.execute("SELECT arg_max(id, pnl) FROM trades").fetchone()[0]


def leave_the_table_without_a_column(desk, column="pnl", name="result") -> None:
    con = desk.adapter.controller.con.con.cursor()
    con.execute(f"ALTER TABLE trades RENAME COLUMN {column} TO {name}")
    con.close()
    desk.adapter.notify_changed("trades")


SHARE = value("median", "size", windowFn="percent_of_grand_total")


@pytest.mark.parametrize("measures", [[SUM, MEDIAN, MAX, SHARE], [SUM, MAX]], ids=["medians", "extrema"])
@pytest.mark.parametrize("why", ["settings", "settings and no answer", "table", "no answer"])
@pytest.mark.parametrize("compared", [False, True], ids=["live", "compare"])
def test_a_view_that_stops_ends_on_one_state(desk, monkeypatch, measures, why, compared):
    """On the newest one if it can still be read, or else on the last one of which it knew every figure."""
    monkeypatch.setattr(scheduler, "_LONGEST_RETRY", 0.05)
    story = Story(desk, measures)
    baseline = capture(desk) if compared else None
    if compared:
        story.view.apply(story.view.send(
            "set_baseline", {"subscriptionId": story.view.id, "startRow": 0, "endRow": 200, "baselineId": baseline}))
    story.leave_figures_behind(monkeypatch)

    def no_answer(*_args):
        raise ConnectionError("no answer")

    if why.endswith("no answer"):
        monkeypatch.setattr(story.query, "_state_of", no_answer)
    if why == "table":
        leave_the_table_without_a_column(desk)
    else:
        desk.adapter.configure_live("trades", mode="exact" if why.startswith("settings") else "auto",
                                    refresh_interval=0.3, max_staleness=0.3)
    until(lambda: story.look() and not story.view.syncing)
    assert story.shown() == [3 if why == "settings" else 2]
    frame, stops = story.look(), why == "table" or why != "no answer" and MEDIAN in measures
    assert (frame["type"], frame["mode"]) == ("HEARTBEAT", UNAVAILABLE if stops else EXACT)
    if why != "settings":
        assert frame["freshness"]["state"] == ("stopped" if stops else "late")
        since_the_first_read = 1000 * (now() - story.query._read_at)
        assert 0 <= frame["freshness"]["ageMs"] < since_the_first_read - 250
    if compared:
        assert_differences(desk.live.broker.get_subscription(story.view.id), story.states[0])

    if stops and why != "table":  # nothing brings it back but other settings
        shown = story.shown()
        story.commit([row(910, pnl=90)])
        assert story.look()["type"] == "HEARTBEAT" and story.shown() == shown
    monkeypatch.undo()
    if why == "table":
        leave_the_table_without_a_column(desk, "result", "pnl")
    desk.adapter.configure_live("trades")
    until(lambda: story.look() and len(story.states) - 1 in story.shown() and not story.view.syncing)


def test_a_view_does_not_end_on_medians_that_are_newer_than_its_sums(desk, monkeypatch):
    """Just before the medians are read comes a change whose rows nobody tells. Then the database is away."""
    monkeypatch.setattr(scheduler, "_LONGEST_RETRY", 0.05)
    desk.adapter.configure_live("trades", refresh_interval=0.3, max_staleness=0.3)
    story = Story(desk, [SUM, MEDIAN])

    def no_answer(*_args):
        raise ConnectionError("no answer")

    def write():
        with desk.adapter.controller.con.con.cursor() as con:
            con.execute("UPDATE trades SET pnl = pnl + 5000")
        desk.adapter.notify_changed("trades")
        story.states.append(story.table())

    around_next_read(monkeypatch, story.query, before=write,
                     after=lambda: monkeypatch.setattr(story.query, "_state_of", no_answer))
    story.commit([row(900, desk="Rates", pnl=1000)])
    until(lambda: story.look()["freshness"]["state"] == "late" and not story.view.syncing)
    assert story.shown() == [0]


def assert_differences(viewer, baseline: dict) -> None:
    """Every difference and its breakdown are those of the figures on the viewer's screen."""
    rows = {row["_path"]: row for row in [*viewer.last_emitted_rows, viewer.last_emitted_grand_total]}
    explained = 0
    for path in rows.keys() & baseline.keys():
        shown = rows[path]
        for column in ("pnl_sum", "pnl_max"):
            then = baseline[path].get(column)
            assert shown["_baseline"][column] == then
            assert then is None or shown["_delta"][column] == shown[column] - then
            for driver in shown.get("_varianceDrivers", {}).get(column, ()):
                assert driver["delta"] == rows[driver["path"]][column] - (baseline.get(driver["path"], {}).get(column) or 0)
                explained += 1
    assert explained


def test_a_figure_that_no_state_ever_had_is_empty_once_the_view_has_stopped(desk, monkeypatch):
    def no_answer(*_args):
        raise ConnectionError("no answer")

    monkeypatch.setattr(view_module.SharedLiveQuery, "_read_deferred", no_answer)
    view = desk.open(everyone(desk), state([SUM, MEDIAN], expanded={}))
    sums, total = {path: shown["pnl_sum"] for path, shown in view.rows.items()}, ("__grand_total__", "pnl_median")
    assert total in view.syncing and "pnl_median" not in view.rows["__grand_total__"]
    leave_the_table_without_a_column(desk)
    until(lambda: view.poll()["mode"] == UNAVAILABLE)
    assert not view.syncing
    assert {path: (shown["pnl_sum"], shown["pnl_median"]) for path, shown in view.rows.items()} == {
        path: (figure, None) for path, figure in sums.items()}


def test_a_view_whose_medians_cannot_be_read_goes_on_with_its_sums(desk, monkeypatch):
    """Its table is there. The medians are tried again, and marked until then."""
    monkeypatch.setattr(scheduler, "_LONGEST_RETRY", 0.05)
    desk.adapter.configure_live("trades", refresh_interval=0.2, max_staleness=0.2)
    view = desk.open(everyone(desk), state([SUM, MEDIAN], expanded={}))
    view.settle()
    query, tried, ended = query_of(desk, view), [], []

    def no_memory(*_args):
        tried.append(time.monotonic())
        raise MemoryError

    monkeypatch.setattr(query, "_read_beside", no_memory)
    monkeypatch.setattr(query, "_end_locked", lambda: ended.append(True))
    desk.commit([row(900, pnl=1000)], "insert")
    before, seen = view.rows["__grand_total__"]["pnl_sum"], []

    def looked():
        view.apply(view.send("poll", {"subscriptionId": view.id}))
        seen.append((view.rows["__grand_total__"]["pnl_sum"], ("__grand_total__", "pnl_median") in view.syncing))
        return len(tried) > 8 and tried[-1] - tried[0] > 1

    until(looked)
    assert set(seen) == {(before + 1000, True)} and not ended
    monkeypatch.undo()
    view.settle()
    view.assert_equals(desk.table(view.user, view.state))


def test_a_stopped_view_whose_rows_the_screen_reads_sends_none(desk):
    allow_cells(desk, 5)
    view = desk.open(everyone(desk), state([SUM]))
    desk.adapter.configure_live("trades", mode="exact")
    for frame in view.poll(), view.send("modify_viewport", {"subscriptionId": view.id, "startRow": 0, "endRow": 20}):
        assert (frame["mode"], frame["freshness"]["state"]) == (UNAVAILABLE, "stopped")
        assert (frame["rows"], frame["rowCount"], frame["grandTotal"]) == ([], None, None)
    assert view.poll()["type"] == "HEARTBEAT"


# --------------------------------------------------------------------- refresh


@pytest.mark.parametrize(("measures", "columns"), CASES)
def test_every_measure_of_a_refreshed_view_equals_the_table(desk, measures, columns):
    desk.adapter.configure_live("trades", mode="refresh")
    shown = state(measures, columns)
    view = desk.open(everyone(desk), shown)
    assert not view.syncing
    view.assert_equals(desk.table(view.user, shown))
    for rows, mode in ([row(900)], "insert"), ([{"id": 3, "pnl": -7}, {"id": 4, "pnl": 12}], "update"), ([{"id": 5}], "delete"):
        desk.commit(rows, mode)
    assert view.poll()["mode"] == REFRESH and not view.syncing
    view.assert_equals(desk.table(view.user, shown))


def test_the_rows_of_others_cause_no_read(desk, monkeypatch):
    desk.adapter.configure_live("trades", mode="refresh")
    view = desk.open(desk.user("Core"), state([SUM, MEDIAN], expanded={}))
    service, read = desk.adapter.get_streaming_stack()["comparison_service"], []
    native = service.aggregate_relation_hierarchy
    monkeypatch.setattr(
        service, "aggregate_relation_hierarchy", lambda *args, **options: read.append(1) or native(*args, **options))
    desk.commit([row(900, "Macro")], "insert")
    assert (view.poll()["type"], len(read)) == ("HEARTBEAT", 0)
    desk.commit([{"id": 900, "book": "Core"}], "update")
    assert (view.poll()["type"], len(read)) == ("PATCH", 1)
    desk.commit([{"id": 900, "book": "Macro"}], "update")
    assert (view.poll()["type"], len(read)) == ("PATCH", 2)
    view.assert_equals(desk.table(view.user, view.state))


# --------------------------------------------------------------------- views that the server does not hold


def assert_reloads(frame: dict) -> dict:
    """The frame that has a screen read its own rows."""
    assert (frame["type"], frame["mode"], frame["rows"], frame["grandTotal"], frame["rowCount"]) == (
        "SNAPSHOT", RELOAD, [], None, None)
    return frame


def test_a_view_too_large_for_memory_tells_the_screen_to_read_its_rows(desk):
    allow_cells(desk, 5)
    view = desk.open(desk.user("Core"), state([SUM]))
    assert view.rows == {}
    first = assert_reloads(view.send("modify_viewport", {"subscriptionId": view.id, "startRow": 0, "endRow": 20}))
    assert query_of(desk, view)._lease is None, "it takes no memory"
    assert view.poll()["type"] == "HEARTBEAT"
    desk.commit([row(900, "Macro")], "insert")
    assert view.poll()["type"] == "HEARTBEAT", "that row is not one of the viewer's"
    desk.commit([row(901)], "insert")
    second = assert_reloads(view.poll())
    assert second["changedRevision"] == second["structureRevision"] > first["changedRevision"]
    assert view.poll()["type"] == "HEARTBEAT"
    own = view.send("explain", {})
    assert (own["mode"], own["reasons"][0]["code"]) == (RELOAD, "too_many_groups")


def test_a_view_too_large_for_memory_is_not_loaded_to_find_out(desk, monkeypatch):
    loaded, build = [], view_module.ViewState

    def recorded(engine, groups, **options):
        loaded.append(len(groups))
        return build(engine, groups, **options)

    monkeypatch.setattr(view_module, "ViewState", recorded)
    allow_cells(desk, 9)  # one less than the view has
    view = desk.open(everyone(desk), state([SUM]))
    assert (view.rows, set(loaded)) == ({}, {0})


@pytest.mark.parametrize("mode", ["auto", "refresh", "exact"])
def test_a_view_that_grows_too_large_while_it_is_open(desk, mode):
    desk.adapter.configure_live("trades", mode=mode)
    allow_cells(desk, 12)
    shown = state([SUM])  # 3 desks with 2 books each, and the total
    view = desk.open(everyone(desk), shown)
    desk.commit([row(900 + index, desk=f"Desk {index}") for index in range(2)], "insert")  # 14 groups
    last = desk.table(view.user, shown)
    frame = view.poll()
    if mode == "exact":
        assert frame["mode"] == UNAVAILABLE
        assert frame["message"].startswith("This table cannot be kept exact: The view has more than 12 cells")
    else:
        assert_reloads(frame)
        assert query_of(desk, view)._lease is None, "its memory is free"
    desk.commit([{"id": 900}, {"id": 901}], "delete")
    assert view.poll()["mode"] == frame["mode"], "until its settings change"
    if mode == "exact":
        view.assert_equals(last)
    desk.adapter.configure_live("trades", mode=mode)
    assert view.poll()["mode"] == {"auto": EXACT, "refresh": REFRESH, "exact": EXACT}[mode]
    assert "Desk 0" not in view.rows
    view.assert_equals(desk.table(view.user, shown))


@pytest.mark.parametrize("beside", [[MEDIAN], [MEDIAN, value("median", "size"), value("count_distinct")]])
def test_a_view_too_large_for_its_medians(desk, beside):
    """The sums fit. What is read beside them does not fit with them, or not even alone."""
    allow_cells(desk, 15)
    view = desk.open(everyone(desk), state([SUM, *beside]))
    frames = []
    until(lambda: frames.append(view.poll()) or frames[-1]["mode"] == RELOAD)
    assert_reloads(frames[-1])


def test_compare_and_freeze_need_a_view_in_memory(desk):
    baseline_id = capture(desk)
    allow_cells(desk, 5)
    view = desk.open(everyone(desk), state([SUM]))
    payload = {"subscriptionId": view.id, "startRow": 0, "endRow": 20}
    kept = copies(desk)
    for action, more in ("set_baseline", {"baselineId": baseline_id}), ("freeze", {}):
        with pytest.raises(NotHeld) as refused:
            view.send(action, {**payload, **more})
        status, answer = subscription_failure(refused.value)
        assert (status, answer["code"]) == (422, "view_not_held")
        assert answer["message"] == (
            "Compare and Freeze are not possible for this view. "
            "The view has more than 5 cells, so the server does not hold it in memory.")
    assert copies(desk) == kept, "no copy is left"
    assert view.poll()["type"] == "HEARTBEAT", "the view goes on"

    compared = desk.live.handle_command(
        table="trades", action="subscribe", payload={**payload, "baselineId": baseline_id}, state=view.state,
        principal=view.user, row_scope=view.scope)
    assert "Compare and Freeze are not possible" in assert_reloads(compared)["message"]


def test_a_baseline_with_too_many_groups_is_refused(desk):
    desk.commit([row(900 + index, desk=f"Desk {index}") for index in range(2)], "insert")
    baseline_id = capture(desk)  # of 14 groups
    desk.commit([{"id": 900}, {"id": 901}], "delete")
    allow_cells(desk, 12)
    view = desk.open(everyone(desk), state([SUM]))
    window = {"subscriptionId": view.id, "startRow": 0, "endRow": 200}
    with pytest.raises(NotHeld):
        view.send("set_baseline", {**window, "baselineId": baseline_id})
    desk.commit([row(902)], "insert")
    frame = view.poll()
    assert (frame["type"], frame["baselineId"]) == ("PATCH", None), "the view goes on without it"
    view.assert_equals(desk.table(view.user, view.state))


def test_the_baselines_in_memory_are_bounded_by_their_size(desk):
    service = desk.adapter.get_streaming_stack()["comparison_service"]
    view = desk.open(everyone(desk), state([SUM]))
    query = query_of(desk, view)
    size = query.state.size
    service._max_cached_cells = 2 * size + 1  # room for two of them
    baselines = [capture(desk) for _ in range(3)]
    for baseline_id in baselines:
        coordinator(desk).copy_state(query, baseline_id, row_scope=view.scope)
        assert sum(each.size for each in service._baselines.values()) <= 2 * size
    assert len(service._baselines) == 2
    service._max_cached_cells = 1
    coordinator(desk).copy_state(query, baselines[0], row_scope=view.scope)
    assert len(service._baselines) == 1, "the one in use stays"


@pytest.mark.parametrize("action", ["freeze", "set_baseline"])
def test_a_copy_that_cannot_be_read_changes_nothing_for_the_viewer(desk, monkeypatch, action):
    baseline_id = capture(desk)
    view = desk.open(everyone(desk), state([SUM]))
    service, kept = desk.adapter.get_streaming_stack()["comparison_service"], copies(desk)
    before = {path: dict(figures) for path, figures in view.rows.items()}

    def away(*_args, **_options):
        raise ConnectionError("the database is away")

    with monkeypatch.context() as patched:
        patched.setattr(service, "state_of", away)
        with pytest.raises(ConnectionError):
            view.send(action, {"subscriptionId": view.id, "startRow": 0, "endRow": 200, "baselineId": baseline_id})
    viewer = desk.live.broker.get_subscription(view.id)
    assert (viewer.baseline_id, viewer.frozen_snapshot_id, viewer.pause_mode.value) == (None, None, "active")
    assert copies(desk) == kept
    assert view.poll()["type"] == "HEARTBEAT" and view.rows == before
    desk.commit([row(902)], "insert")
    assert view.poll()["type"] == "PATCH"
    view.assert_equals(desk.table(view.user, view.state))


def test_a_frozen_view_stays_when_the_table_grows(desk):
    allow_cells(desk, 12)
    view = desk.open(everyone(desk), state([SUM]))
    window = {"subscriptionId": view.id, "startRow": 0, "endRow": 200}
    frozen = view.apply(view.send("freeze", window))
    before = {path: dict(figures) for path, figures in view.rows.items()}
    desk.commit([row(900 + index, desk=f"Desk {index}") for index in range(2)], "insert")
    other = desk.open(everyone(desk), state([SUM]))
    other.poll()
    assert query_of(desk, view).mode == RELOAD
    again = view.apply(view.send("modify_viewport", window))
    assert (again["frozenSnapshotId"], again["rowCount"]) == (frozen["frozenSnapshotId"], frozen["rowCount"])
    assert view.rows == before
    assert_reloads(view.send("resume", window))


@pytest.mark.parametrize(("spec", "code"), [
    (dict(rows=["at"]), "group_type"),
    (dict(rows=["desk", "book"], group_allow_unbalanced=True), "unbalanced_groups"),
    (dict(rows=["desk"], measure_axis=MeasureAxisConfig(placement="rows")), "measure_axis"),
])
def test_groups_that_are_not_held_are_reloaded(desk, spec, code):
    desk.adapter.controller.con.raw_sql(
        "CREATE TABLE times AS SELECT *, TIME '10:00:00' AS at FROM trades")
    spec = PivotSpec("times", measures=[Measure("pnl", "sum", "pnl_sum")], **spec)
    broker = desk.adapter.get_streaming_stack()["broker"]
    viewer, frame = broker.subscribe(spec=spec, viewport=ViewportWindow())
    assert_reloads(frame)
    assert [reason["code"] for reason in desk.adapter.explain_live("times", spec)["reasons"]] == [code]
    assert broker.poll_updates(viewer.subscription_id)["type"] == "HEARTBEAT"
    with pytest.raises(NotHeld):
        broker.set_pause_mode(viewer.subscription_id, "freeze_snapshot")
    assert copies(desk) == 0
    desk.adapter.push_stream_changes("times", [{"id": 3, "pnl": 1}], mode="update", key_fields=["id"])
    assert_reloads(broker.poll_updates(viewer.subscription_id))
    desk.adapter.configure_live("times", mode="exact")
    with pytest.raises(ExactLiveUnavailable):
        broker.subscribe(spec=spec, viewport=ViewportWindow())


def test_a_server_without_memory_lets_the_screen_read(desk, monkeypatch):
    def refuse(*_args, **_options):
        raise ResourceExhaustedError(ResourceKind.CDC, reason="tenant")

    monkeypatch.setattr(coordinator(desk)._governor, "reserve", refuse)
    view = desk.open(everyone(desk), state([SUM]))
    assert view.rows == {}
    own = view.send("explain", {})
    assert (own["mode"], [reason["code"] for reason in own["reasons"]]) == (RELOAD, ["server"])
