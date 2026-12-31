"""A DuckDB table that is written with other SQL than push_stream_changes(): its live views find out."""

from __future__ import annotations

from contextlib import contextmanager
import itertools
import math
import random
import threading
import time
from types import SimpleNamespace
import uuid

import pytest

from pivot_engine import create_tanstack_adapter
from pivot_engine.live import audit, checks, scheduler
from pivot_engine.live.eligibility import EXACT, REFRESH, RELOAD, UNAVAILABLE
from pivot_engine.live.freshness import now
from pivot_engine.live.view import SharedLiveQuery
from pivot_engine.streaming.subscription_broker import ViewportWindow
from pivot_engine.types.pivot_spec import Measure, PivotSpec

from . import test_change_log as announced
from .live_support import around_next_read, until
from .test_live_checks import View, reads_of
from .test_live_recomputed_measures import Desk, _trade, _trades, state, value
from .test_live_scheduler import everyone, live_sum, outside, query_of

SUM, MEDIAN, MAX = value("sum"), value("median"), value("max")
AS_RELEASED = {name: getattr(audit, name) for name in ("_AFTER_OPENING", "LATE_NOTICE", "_CHEAP")}


@pytest.fixture(autouse=True)
def soon(monkeypatch):
    """Checks that do not wait for a page to open, or for a notice."""
    monkeypatch.setattr(audit, "_AFTER_OPENING", 0.0)
    monkeypatch.setattr(audit, "LATE_NOTICE", 0.1)
    monkeypatch.setattr(audit, "_CHEAP", 1 / 2)


@pytest.fixture
def desk():
    built = Desk(_trades(400))
    built.adapter.configure_live("trades", refresh_interval=0.1, max_staleness=1)
    yield built
    built.close()


def log_of(desk):
    return desk.live.source_adapter.log_of("trades")


def tallies(desk) -> list:
    return list(log_of(desk).tallies)


def covered(desk, view) -> SharedLiveQuery:
    """The view, once the table was measured for it."""
    query = query_of(desk, view)
    until(lambda: view.poll() and tallies(desk) and all(tally.rest is not None for tally in tallies(desk)))
    return query


def is_table(desk, view) -> bool:
    """Whether the viewer sees what the main table reads now."""
    desk.live.source_adapter.found_changed("trades")  # its answers are kept otherwise
    try:
        view.assert_equals(desk.table(view.user, view.state))
    except AssertionError:
        return False
    return not view.syncing


def looks(desk, view, times: int = 3) -> None:
    """Wait until the table was measured ``times`` more."""
    check = query_of(desk, view)._check
    for _ in range(times):
        seen = check.as_of
        until(lambda: view.poll() and check.as_of > seen)


WRITES = {
    "insert": "INSERT INTO trades VALUES (900, 'Metals', 'Core', 'Q1', 77, 3)",
    "update": "UPDATE trades SET pnl = 77 WHERE id = 7",
    "delete": "DELETE FROM trades WHERE id = 7",
    "null": "UPDATE trades SET pnl = NULL WHERE id = 7",
    "as many rows and the same total": """
        UPDATE trades SET pnl = CASE id WHEN 7 THEN pnl + 5 ELSE pnl - 5 END WHERE id IN (7, 8)""",
    "all rows": "CREATE OR REPLACE TABLE trades AS SELECT * REPLACE (pnl + 1 AS pnl) FROM trades",
}


@pytest.mark.parametrize("mode", ["auto", "exact"])
@pytest.mark.parametrize("write", WRITES)
def test_a_write_made_elsewhere_is_found_and_the_view_is_refreshed_from_then_on(desk, caplog, mode, write):
    desk.adapter.configure_live("trades", mode=mode, refresh_interval=0.1, max_staleness=1)
    outside(desk, "UPDATE trades SET pnl = 3 WHERE id IN (7, 8)")
    view = desk.open(everyone(desk), state([SUM, MAX]))
    query = covered(desk, view)
    assert query.mode == EXACT
    outside(desk, WRITES[write])
    until(lambda: view.poll() and query.mode != EXACT)
    until(lambda: view.poll() and is_table(desk, view))
    assert query.mode == (REFRESH if mode == "auto" else UNAVAILABLE)
    told = desk.adapter.explain_live("trades", query.spec, row_scope=view.scope)
    assert "written_elsewhere" in [reason["code"] for reason in told["reasons"]]
    assert "written" not in str(view.send("explain", {}))
    assert len([record for record in caplog.records if "written with other SQL" in record.message]) == 1

    before = {path: dict(row) for path, row in view.rows.items()}
    outside(desk, "UPDATE trades SET pnl = pnl + 1000 WHERE id = 9")
    if mode == "auto":
        until(lambda: view.poll() and is_table(desk, view))
    else:
        for _ in range(20):
            view.poll()
            time.sleep(0.02)
        assert view.rows == before and query.freshness().state == "stopped"

    desk.adapter.configure_live("trades", mode=mode, refresh_interval=0.1, max_staleness=1)
    assert view.poll() and query.mode != EXACT, "it says nothing new"
    desk.adapter.configure_live("trades", refresh_interval=0.1, max_staleness=1.5)  # the developer has corrected it
    until(lambda: view.poll() and query.mode == EXACT and is_table(desk, view))
    desk.commit([{"id": 9, "pnl": -5}], "update")
    view.settle()
    assert is_table(desk, view) and query.mode == EXACT


# --------------------------------------------------------------------- when it is written


@pytest.mark.parametrize("moment", ["before", "after"])
def test_a_write_beside_the_read_of_a_view_that_opens_is_found(desk, monkeypatch, moment):
    """What a check is compared with is older than what the view shows."""
    read, first = SharedLiveQuery._state_of, [True]

    def beside(self, *args):
        now_ = bool(first) and first.pop()
        if now_ and moment == "before":
            outside(desk, "UPDATE trades SET pnl = 500 WHERE id = 7")
        found = read(self, *args)
        if now_ and moment == "after":
            outside(desk, "UPDATE trades SET pnl = 500 WHERE id = 7")
        return found

    monkeypatch.setattr(SharedLiveQuery, "_state_of", beside)
    view = desk.open(everyone(desk), state([SUM]))
    until(lambda: view.poll() and query_of(desk, view).mode == REFRESH and is_table(desk, view))


@pytest.mark.parametrize("mode", ["auto", "refresh"])
def test_rows_are_never_older_than_the_figures_that_go_with_them(desk, monkeypatch, mode):
    """The read of a view can find more than what was announced."""
    desk.adapter.configure_live("trades", mode=mode, refresh_interval=600, max_staleness=600)
    view = desk.open(everyone(desk), state([SUM]))
    query, before = query_of(desk, view), {path: dict(row) for path, row in view.rows.items()}

    def another_write():
        desk.table(view.user, view.state)  # which is kept from now on
        outside(desk, "UPDATE trades SET pnl = 500 WHERE id = 7")

    around_next_read(monkeypatch, query, before=another_write, of="_read_whole")
    desk.adapter.notify_changed("trades")
    until(lambda: view.poll() and view.rows != before)
    view.assert_equals(desk.table(view.user, view.state))


def test_random_pushes_are_never_taken_for_writes_made_elsewhere(desk, monkeypatch):
    """In every mode, while the table is measured again and again, and while views with other columns come and go."""
    pick, keys, new, stop = random.Random(3), list(range(400)), itertools.count(1000), threading.Event()
    failed = []

    def push():
        try:
            while not stop.is_set():
                mode = pick.choice(["insert", "upsert", "update", "delete", "replace"] if pick.random() < 0.2 else
                                   ["insert", "upsert", "update", "delete"])
                if mode in ("insert", "replace"):
                    rows = [_trade(next(new), pick) for _ in range(pick.randint(1, 300 if mode == "replace" else 5))]
                    keys[:] = [*(keys if mode == "insert" else ()), *(row["id"] for row in rows)]
                elif mode == "delete":
                    rows = [{"id": keys.pop(pick.randrange(len(keys)))} for _ in range(min(3, len(keys)))]
                else:
                    rows = [{"id": key, "pnl": pick.randint(-9, 60)} for key in pick.sample(keys, min(3, len(keys)))]
                if rows:
                    desk.commit(rows, mode)
                time.sleep(0.002)
        except Exception as exc:  # noqa: BLE001 - the test shows it
            failed.append(exc)

    desk.adapter.configure_live("trades", refresh_interval=0.1, max_staleness=0.25)
    measured, measure = [], audit.checksums
    monkeypatch.setattr(audit, "checksums", lambda *args: measured.append(now()) or measure(*args))
    views = [desk.open(everyone(desk), state([SUM, MAX]))]
    writer = threading.Thread(target=push)
    writer.start()
    try:
        deadline = time.monotonic() + 120
        while len(measured) < 25 and not failed:
            assert time.monotonic() < deadline, f"the table was measured {len(measured)} times only"
            for view in views:
                view.poll()
            if pick.random() < 0.05:
                options = pick.choice([{"rowFields": ["book"]}, {"filters": {"size": {"op": "gt", "value": 2}}},
                                       {"colFields": ["quarter"]}])
                measures = [pick.choice([SUM, MEDIAN]), value("sum", "size")]
                views.append(desk.open(everyone(desk), state(measures, **options)))
            if len(views) > 4:
                view = views.pop(pick.randrange(1, len(views)))
                view.send("unsubscribe", {"subscriptionId": view.id})
    finally:
        stop.set()
        writer.join()
    assert not log_of(desk).written_elsewhere
    assert not failed
    for view in views:
        view.settle()
        assert is_table(desk, view) and query_of(desk, view).mode == EXACT

    looks(desk, views[0])
    outside(desk, "UPDATE trades SET size = size + 100 WHERE id = (SELECT min(id) FROM trades)")
    until(lambda: views[0].poll() and log_of(desk).written_elsewhere)


@pytest.mark.parametrize("name", list(announced.WRITES))
def test_no_write_of_the_engine_is_taken_for_one_made_elsewhere(name):
    addresses = itertools.repeat(f":memory:{uuid.uuid4().hex}")
    adapter = announced.create_tanstack_adapter(next(addresses))
    try:
        adapter.controller.load_data_from_arrow("trades", announced.TRADES)
        adapter.configure_live("trades", refresh_interval=0.1, max_staleness=1)
        screen = announced.Screen(adapter)
        log, check = adapter.get_streaming_stack()["source_adapter"].log_of("trades"), screen.viewer.live_query._check

        def measured(times=2):
            for _ in range(times):
                seen = check.as_of
                until(lambda: screen.poll() is not None and check.as_of > seen)

        measured()
        announced.WRITES[name](adapter)
        assert screen.poll() == announced.sql(adapter)
        measured()
        assert not log.written_elsewhere and screen.viewer.live_query.mode == EXACT
        adapter.controller.con.con.cursor().execute("UPDATE trades SET pnl = pnl + 1")
        until(lambda: screen.poll() == announced.sql(adapter) and log.written_elsewhere)
    finally:
        adapter.controller.close()


def test_a_write_that_is_announced_right_after_it_is_no_write_made_elsewhere(desk, monkeypatch):
    """An application can write with its own SQL and call notify_changed(). A check may see the write first."""
    monkeypatch.setattr(audit, "LATE_NOTICE", 1.5)
    view = desk.open(everyone(desk), state([SUM]))
    query, check = covered(desk, view), query_of(desk, view)._check
    for seen_first in [True, False] * 2 + [False] * 10:
        outside(desk, "UPDATE trades SET pnl = pnl + 1 WHERE id = 5")
        if seen_first:
            until(lambda: view.poll() and check._suspected is not None)
        desk.adapter.notify_changed("trades")
        until(lambda: view.poll() and view.rows["__grand_total__"]["pnl_sum"] == live_sum(desk, view))
        if seen_first:
            until(lambda: view.poll() and check._suspected is None)
            looks(desk, view)
    assert query.mode == EXACT and not log_of(desk).written_elsewhere


def test_a_push_before_the_first_measure_is_counted_for_every_view(desk, monkeypatch):
    """A view with another column opens while the first measure is still to come. The next one compares with the table
    as it was when that view was read."""
    monkeypatch.setattr(audit, "_AFTER_OPENING", 0.5)
    one = desk.open(everyone(desk), state([SUM]))
    assert query_of(desk, one)._check._snapshots
    desk.commit([{"id": 7, "pnl": 500}], "update")
    other = desk.open(everyone(desk), state([SUM, value("sum", "size")]))
    monkeypatch.setattr(audit, "_AFTER_OPENING", 0.0)
    for view in one, other:
        covered(desk, view)
        looks(desk, view)
        assert query_of(desk, view).mode == EXACT and is_table(desk, view)
    assert not log_of(desk).written_elsewhere


def test_every_moment_that_was_kept_is_let_go_once_it_is_measured(desk, monkeypatch):
    opened, taken = [], audit.session

    @contextmanager
    def counted(backend):
        with taken(backend) as own:
            opened.append(own)
            try:
                yield own
            finally:
                opened.remove(own)

    monkeypatch.setattr(audit, "session", counted)
    view = desk.open(everyone(desk), state([SUM]))
    query = covered(desk, view)
    looks(desk, view, 5)
    until(lambda: not query.gate._running)
    assert len(opened) <= 1, "the one that is measured now"
    view.send("unsubscribe", {"subscriptionId": view.id})
    until(lambda: not opened)


# --------------------------------------------------------------------- what is counted, and when


def test_only_columns_that_a_view_mentions_are_read(desk, monkeypatch):
    """A write in another one changes nothing that anybody sees."""
    view = desk.open(everyone(desk), state([SUM], rowFields=["desk"]))
    covered(desk, view)
    tally, = tallies(desk)
    assert tally.columns == ("book", "desk", "pnl")  # book: from the right of the viewer
    reads = reads_of(monkeypatch, desk.live.broker._coordinator._comparison_service)
    outside(desk, "UPDATE trades SET size = size + 1, quarter = 'Q3'")
    looks(desk, view)
    assert not reads and not log_of(desk).written_elsewhere

    other = desk.open(everyone(desk), state([value("sum", "size")], rowFields=["desk"]))
    covered(desk, other)
    tally, = tallies(desk)
    assert tally.columns == ("book", "desk", "pnl", "size")
    outside(desk, "UPDATE trades SET size = size + 1 WHERE id = 5")
    until(lambda: other.poll() and is_table(desk, other) and log_of(desk).written_elsewhere)


def test_a_row_of_which_the_hash_is_zero_is_counted(desk):
    outside(desk, "CREATE TABLE flags AS SELECT 0 AS flag FROM range(5)")
    desk.adapter.configure_live("flags", refresh_interval=0.1, max_staleness=1)
    broker = desk.adapter.get_streaming_stack()["broker"]
    spec = PivotSpec(table="flags", rows=["flag"], measures=[Measure("flag", "count", "flags")])
    viewer, _ = broker.subscribe(spec=spec, viewport=ViewportWindow(0, 50))
    log = desk.live.source_adapter.log_of("flags")

    def shown():
        broker.poll_updates(viewer.subscription_id, ack_seq=viewer.event_seq)
        return viewer.last_emitted_grand_total["flags"]

    until(lambda: shown() == 5 and log.tallies and all(tally.rest == (5, 0) for tally in log.tallies))
    outside(desk, "INSERT INTO flags VALUES (0)")
    until(lambda: shown() == 6)
    assert log.written_elsewhere


@pytest.mark.parametrize("measured", [True, False])
def test_a_view_that_has_left_does_not_touch_what_is_counted_for_the_next_one(desk, monkeypatch, measured):
    """Its last read can still run."""
    monkeypatch.setattr(audit, "_AFTER_OPENING", 0.0 if measured else 60.0)
    left = desk.open(everyone(desk), state([SUM]))
    query = covered(desk, left) if measured else query_of(desk, left)
    check = query._check
    left.send("unsubscribe", {"subscriptionId": left.id})
    check.before_read(query)
    assert not log_of(desk).tallies and not check._snapshots
    monkeypatch.setattr(audit, "_AFTER_OPENING", 0.0)
    view = desk.open(everyone(desk), state([SUM]))
    covered(desk, view)
    counted = log_of(desk).tallies
    assert query_of(desk, view)._check is not check
    check.before_read(query)
    assert log_of(desk).tallies is counted and counted
    desk.commit([{"id": 9, "pnl": -5}], "update")
    looks(desk, view)
    assert not log_of(desk).written_elsewhere


@pytest.mark.parametrize(("seconds", "after"), [(0.01, 5.0), (1.0, 20.0), (2.0, 40.0), (10.0, 49.0), (25.0, 75.0)])
def test_a_table_is_measured_as_often_as_its_size_allows(desk, monkeypatch, seconds, after):
    """At every interval if that costs nothing, and otherwise for a twentieth of the time. A write is on the screens
    within the longest age that they may show, if a measure does not take a third of the time for that."""
    for name, amount in AS_RELEASED.items():
        monkeypatch.setattr(audit, name, amount)
    clock, measure, started = SimpleNamespace(time=1000.0), audit.checksums, []
    for module in (audit, checks, scheduler):
        monkeypatch.setattr(module, "now", lambda: clock.time)

    def takes_long(*args):
        started.append(clock.time)
        clock.time += seconds
        return measure(*args)

    monkeypatch.setattr(audit, "checksums", takes_long)
    view = View(interval=5.0, staleness=60.0)
    view.mode, view.cost, view.backend = REFRESH, math.inf, desk.adapter.controller.con
    view.mentions = lambda column: column == "pnl"
    check = audit.Audit(log_of(desk))
    check.views.add(view)
    try:
        check.before_read(view)
        assert check.due() == clock.time + 0.25, "a page that opens reads what it shows first"
        for _ in range(4):
            clock.time = check.due()
            check.run()
        assert [later - earlier for earlier, later in zip(started, started[1:])] == pytest.approx([after] * 3)
    finally:
        check.close()


def test_nothing_is_counted_or_measured_when_nobody_has_a_view(desk):
    view = desk.open(everyone(desk), state([SUM]))
    query = covered(desk, view)
    view.send("unsubscribe", {"subscriptionId": view.id})
    assert not log_of(desk).tallies and not log_of(desk).checks._checks
    until(lambda: not query._scheduler._jobs)


def test_nothing_is_measured_while_nobody_looks(desk, monkeypatch):
    view = desk.open(everyone(desk), state([SUM]))
    query = covered(desk, view)
    monkeypatch.setattr("pivot_engine.live.view._WATCHED_SECONDS", 0.2)
    until(lambda: query.looked_after() is None)
    time.sleep(0.3)
    until(lambda: not query.gate._running)
    seen = query._check.as_of
    outside(desk, "UPDATE trades SET pnl = 500 WHERE id = 7")
    time.sleep(0.5)
    assert query._check.as_of == seen and not log_of(desk).written_elsewhere
    until(lambda: view.poll() and is_table(desk, view) and log_of(desk).written_elsewhere)


def test_views_that_are_refreshed_are_read_again_only_when_a_check_finds_something(desk, monkeypatch):
    desk.adapter.configure_live("trades", mode="refresh", refresh_interval=0.1, max_staleness=1)
    views = [desk.open(everyone(desk), state([SUM, MEDIAN], filters={"id": {"op": "!=", "value": number}}))
             for number in range(20)]
    queries = [query_of(desk, view) for view in views]
    assert len({id(query._check) for query in queries}) == 1
    for view in views:
        covered(desk, view)
    check, measured = queries[0]._check, []
    compare = check._compare
    monkeypatch.setattr(check, "_compare", lambda *found: measured.append(now()) or compare(*found))
    reads = reads_of(monkeypatch, desk.live.broker._coordinator._comparison_service)

    def look():
        for view in views:
            view.apply(view.send("poll", {"subscriptionId": view.id}))
        return True

    until(lambda: look() and len(measured) > 3)
    assert not reads and all(query.freshness().state == "refreshed" for query in queries)
    assert measured[-1] - measured[0] > 0.09 * (len(measured) - 1), "once in an interval"
    outside(desk, "UPDATE trades SET pnl = 500 WHERE id = 77")
    until(lambda: look() and len(reads) >= 20)
    until(lambda: all(is_table(desk, view) for view in views if view.poll()))
    assert len(reads) == 20, "each of them is read once"


def test_a_check_that_takes_longer_than_the_reads_is_not_made(desk, monkeypatch):
    """The views of a large table can be small."""
    desk.adapter.configure_live("trades", mode="refresh", refresh_interval=0.1, max_staleness=1)
    view = desk.open(everyone(desk), state([SUM]))
    query = covered(desk, view)
    monkeypatch.setattr(type(query), "cost", property(lambda _: 0.0))
    until(lambda: view.poll() and not query._check.tells)
    assert not log_of(desk).tallies
    outside(desk, "UPDATE trades SET pnl = 500 WHERE id = 7")
    until(lambda: view.poll() and is_table(desk, view))
    assert not query._check.tells
    monkeypatch.undo()
    until(lambda: view.poll() and query._check.tells and query._is_unchanged())


def test_a_view_of_which_nothing_vouches_for_the_changes_is_read_again(desk):
    """One that stopped is not looked after. Once it may go on, it cannot know what was written meanwhile."""
    view = desk.open(everyone(desk), state([SUM, MEDIAN]))
    query = covered(desk, view)
    view.settle()
    desk.adapter.configure_live("trades", mode="exact")
    until(lambda: view.poll() and query.stopped is not None)
    with log_of(desk).lock:
        query._check._tallies.close()
    outside(desk, "UPDATE trades SET pnl = 500 WHERE id = 7")
    desk.adapter.configure_live("trades")
    until(lambda: view.poll() and query.mode == EXACT and is_table(desk, view))


def test_a_view_that_goes_on_is_as_old_as_the_last_check(desk, monkeypatch):
    """It had stopped on the state that the table still has, so there is nothing to read again."""
    view = desk.open(everyone(desk), state([SUM, MEDIAN]))
    query = covered(desk, view)
    view.settle()
    desk.commit([{"id": 9, "pnl": 500}], "update")  # so its median is syncing when it stops, and it is read once more
    desk.adapter.configure_live("trades", mode="exact", refresh_interval=0.1, max_staleness=1)
    until(lambda: view.poll() and query.stopped is not None and query._ended)
    reads = reads_of(monkeypatch, desk.live.broker._coordinator._comparison_service)
    desk.adapter.configure_live("trades", mode="refresh", refresh_interval=0.1, max_staleness=1)
    until(lambda: view.poll() and query.mode == REFRESH and query._check.as_of > query._read_at + 0.5)
    assert not reads and query.freshness().age < now() - query._read_at - 0.4


# --------------------------------------------------------------------- what can go wrong


def test_a_table_that_cannot_be_measured_is_read_again(desk, monkeypatch, caplog):
    monkeypatch.setattr("pivot_engine.live.scheduler._LONGEST_RETRY", 0.05)
    view = desk.open(everyone(desk), state([SUM]))
    query, measure = covered(desk, view), audit.checksums

    def no_memory(*_args):
        raise MemoryError("no memory")

    monkeypatch.setattr(audit, "checksums", no_memory)
    until(lambda: view.poll() and query._check._pace.failures)
    outside(desk, "UPDATE trades SET pnl = 500 WHERE id = 7")
    until(lambda: view.poll() and is_table(desk, view))
    assert query.mode == EXACT
    assert len([record for record in caplog.records if "could not be measured" in record.message]) == 1
    monkeypatch.setattr(audit, "checksums", measure)
    covered(desk, view)
    outside(desk, "UPDATE trades SET pnl = 600 WHERE id = 7")
    until(lambda: view.poll() and is_table(desk, view) and log_of(desk).written_elsewhere)


def test_the_other_adapter_of_a_database_goes_on_when_one_is_closed(tmp_path):
    """They can share a table, as the sessions of a Streamlit application do."""
    path = tmp_path / "trades.duckdb"
    first, second = (announced.create_tanstack_adapter(str(path)) for _ in range(2))
    first.controller.load_data_from_arrow("trades", announced.TRADES)
    for adapter in first, second:
        adapter.configure_live("trades", refresh_interval=0.1, max_staleness=1)
    screens = [announced.Screen(adapter) for adapter in (first, second)]
    checks = {id(screen.viewer.live_query._check) for screen in screens}
    assert len(checks) == 1
    first.get_streaming_stack()["broker"].close()
    first.controller.close()
    announced.push(second)
    seen = screens[1].viewer.live_query._check.as_of
    until(lambda: screens[1].poll() == announced.sql(second) and screens[1].viewer.live_query._check.as_of > seen)
    assert screens[1].viewer.live_query.mode == EXACT
    second.controller.con.con.cursor().execute("UPDATE trades SET pnl = pnl + 1")
    until(lambda: screens[1].poll() == announced.sql(second))
    second.get_streaming_stack()["broker"].close()
    second.controller.close()
    path.unlink()  # nothing keeps the file open


def test_the_settings_of_another_session(desk):
    """A Streamlit application makes an adapter for each session, and gives it the same settings. That says nothing new
    about a table that was written elsewhere. Other settings do: the developer has looked at it."""
    view = desk.open(everyone(desk), state([SUM]))
    query = covered(desk, view)
    outside(desk, "UPDATE trades SET pnl = 500 WHERE id = 7")
    until(lambda: view.poll() and query.mode == REFRESH)
    session = create_tanstack_adapter(desk.address)
    try:
        session.configure_live("trades", refresh_interval=0.1, max_staleness=1)
        assert log_of(desk).written_elsewhere and view.poll() and query.mode == REFRESH
        assert "written_elsewhere" in str(session.explain_live("trades", query.spec)["reasons"])
        session.configure_live("trades", refresh_interval=0.2, max_staleness=1)
        until(lambda: view.poll() and query.mode == EXACT and is_table(desk, view))
    finally:
        session.controller.close()


def test_what_was_written_before_other_settings_is_forgiven(desk):
    """The table is trusted from then on: what it is compared with is the table of that moment."""
    view = desk.open(everyone(desk), state([SUM, MEDIAN]))
    query = covered(desk, view)
    outside(desk, "UPDATE trades SET pnl = 500 WHERE id = 7")
    until(lambda: view.poll() and query.mode == REFRESH and is_table(desk, view))
    covered(desk, view)
    outside(desk, "UPDATE trades SET pnl = 600 WHERE id = 7")
    desk.adapter.configure_live("trades", refresh_interval=0.1, max_staleness=1.5)
    until(lambda: view.poll() and query.mode == EXACT and is_table(desk, view))
    covered(desk, view)
    looks(desk, view, 5)
    assert query.mode == EXACT and not log_of(desk).written_elsewhere


def test_columns_that_somebody_else_changes(desk):
    """The views are read again. One of a column that is not there any more stops."""
    view = desk.open(everyone(desk), state([SUM]))
    query = covered(desk, view)
    read_at = query._read_at
    outside(desk, "ALTER TABLE trades ADD COLUMN extra INTEGER")
    until(lambda: view.poll() and query._read_at > read_at)
    covered(desk, view)
    assert query.mode == EXACT and not log_of(desk).written_elsewhere
    desk.commit([{"id": 9, "pnl": -5, "extra": 1}], "update")
    looks(desk, view)
    assert is_table(desk, view) and query.mode == EXACT
    outside(desk, "ALTER TABLE trades RENAME COLUMN pnl TO result")
    until(lambda: view.poll()["mode"] == UNAVAILABLE)
    assert "pnl" in view.poll()["message"]


def test_a_table_of_an_attached_database_is_refreshed_and_checked(desk, tmp_path):
    con = desk.adapter.controller.con
    con.raw_sql(f"ATTACH '{tmp_path / 'other.duckdb'}' AS other")
    con.raw_sql("CREATE TABLE other.main.sales AS SELECT * FROM trades")
    desk.adapter.controller.register_ibis_table("sales", con.table("sales", database=("other", "main")))
    desk.adapter.configure_live("sales", refresh_interval=0.1, max_staleness=1)
    broker = desk.adapter.get_streaming_stack()["broker"]
    viewer, _ = broker.subscribe(
        spec=PivotSpec(table="sales", rows=["desk"], measures=[Measure("pnl", "sum", "pnl_sum")]),
        viewport=ViewportWindow(0, 50))
    query = viewer.live_query
    told = desk.adapter.explain_live("sales", query.spec)
    assert (query.mode, [reason["code"] for reason in told["reasons"]], told["change_token"]) == (
        REFRESH, ["not_a_table"], "built_in")

    def total():
        broker.poll_updates(viewer.subscription_id, ack_seq=viewer.event_seq)
        return viewer.last_emitted_grand_total["pnl_sum"]

    until(lambda: total() is not None and query._is_unchanged() and query._check.as_of > query._read_at)
    outside(desk, "UPDATE other.main.sales SET pnl = 1000 WHERE id = 7")
    expected = con.con.cursor().execute("SELECT sum(pnl)::BIGINT FROM other.main.sales").fetchone()[0]
    until(lambda: total() == expected)
    viewer = None
    broker.close()
    con.raw_sql("DETACH other")


def test_a_view_that_its_screen_reads_is_told_only_when_a_check_finds_something(desk):
    desk.live.broker._coordinator._max_incremental_bytes_per_query = 96
    view = desk.open(everyone(desk), state([SUM]))
    query = query_of(desk, view)
    assert query.mode == RELOAD
    until(lambda: view.poll() and query._is_unchanged() and query._check.as_of > query._read_at)
    shown = query.version
    looks(desk, view)
    assert query.version == shown
    outside(desk, "UPDATE trades SET pnl = 1000 WHERE id = 7")
    until(lambda: view.poll() and query.version > shown)


# --------------------------------------------------------------------- what is told about it


def test_an_application_with_its_own_token_has_a_table_that_is_written_elsewhere(desk):
    version = [1]
    desk.adapter.configure_live("trades", refresh_interval=0.1, change_token=lambda: version[0])
    view = desk.open(everyone(desk), state([SUM]))
    query = query_of(desk, view)
    told = desk.adapter.explain_live("trades", query.spec, row_scope=view.scope)
    assert (query.mode, [reason["code"] for reason in told["reasons"]], told["change_token"]) == (
        REFRESH, ["change_token"], "custom")
    outside(desk, "UPDATE trades SET pnl = 1000 WHERE id = 7")
    version[0] = 2
    until(lambda: view.poll() and is_table(desk, view))


def test_an_exact_view_is_as_old_as_the_last_check(desk):
    """As long as nothing was pushed: nobody can say yet that its rows come through this process."""
    view = desk.open(everyone(desk), state([SUM]))
    query = covered(desk, view)
    until(lambda: view.poll() and query._check.as_of > query._read_at + 0.5)
    fresh = query.freshness()
    assert fresh.state == "refreshed" and fresh.age < now() - query._read_at - 0.4
    timing = desk.adapter.explain_live("trades", query.spec, row_scope=view.scope)
    assert 100 <= timing["current_interval_ms"] <= 1000 and timing["mode"] == EXACT
    assert any("within about 1.1 s, or 1 s if" in note for note in timing["notes"])
    desk.commit([{"id": 9, "pnl": -5}], "update")
    view.settle()
    assert query.freshness().state == "live"
