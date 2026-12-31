"""When the background reads of the live views run, how many at once, and under whose right."""

from __future__ import annotations

import random
import threading
import time
from types import SimpleNamespace
import uuid

import duckdb as duckdb_driver
import pyarrow as pa
import pytest

from pivot_engine import create_tanstack_adapter
from pivot_engine.backends.table_identity import TableIdentity
from pivot_engine.core import connection
from pivot_engine.core.authority.scope import current_scope
from pivot_engine.live import duckdb, freshness, scheduler
from pivot_engine.live import view as view_module
from pivot_engine.live.scheduler import NEVER, Gate, Limits, Pace, Scheduler
from pivot_engine.live.tables import LiveTables
from pivot_engine.runtime.subscription_service import subscription_failure
from pivot_engine.streaming import subscription_broker
from pivot_engine.streaming.subscription_broker import ViewportWindow
from pivot_engine.types.pivot_spec import Measure, PivotSpec

from .live_support import Elsewhere, caught_up, settled, until
from .test_live_recomputed_measures import Desk, _trades, state, value

SUM, MEDIAN = value("sum"), value("median")


@pytest.fixture
def clock(monkeypatch):
    built = SimpleNamespace(time=1000.0)
    monkeypatch.setattr(scheduler, "now", lambda: built.time)
    return built


# --------------------------------------------------------------------- how often one view is read


def test_a_read_leaves_its_database_most_of_the_time():
    whole, beside = Pace(share=1 / 3), Pace(share=1 / 2)
    whole.worked(100.0, 102.0)
    beside.worked(100.0, 102.0)
    assert (whole.free, beside.free) == (106.0, 104.0)


def test_a_read_that_failed_is_tried_again_after_a_while():
    pace, moment, waits = Pace(share=1 / 3), 100.0, []
    for _ in range(6):
        pace.failed(moment, moment + 1.0)
        waits.append(pace.free - moment - 1.0)
        moment = pace.free
    assert waits == [2.0, 4.0, 8.0, 16.0, 30.0, 30.0]
    pace.worked(moment, moment + 1.0)
    assert (pace.failures, pace.free) == (0, moment + 3.0)


def test_a_table_that_does_not_change_is_read_less_often():
    pace, moment, intervals = Pace(share=1 / 3), 100.0, []
    for changed in (True, False, False, False, False, False, False, False, True, False):
        pace.worked(moment, moment + 1.0)
        pace.saw(changed, shortest=5.0, longest=60.0)
        intervals.append(pace.next_look(5.0) - moment)
        moment = pace.next_look(5.0)
    assert intervals == [5.0, 7.5, 11.25, 16.875, 25.3125, 37.96875, 56.953125, 59.0, 5.0, 7.5]


def test_a_view_that_takes_long_to_read_is_read_at_longer_intervals():
    pace = Pace(share=1 / 3)
    pace.worked(100.0, 104.0)
    pace.saw(True, shortest=5.0, longest=60.0)
    assert pace.next_look(5.0) == 112.0


# --------------------------------------------------------------------- how much a source is read


def test_a_gate_lets_a_number_of_reads_run_at_once(clock):
    gate, two = Gate(), Limits(concurrent=2)
    gate.enter()
    assert gate.opens(two) <= clock.time
    gate.enter()
    assert gate.opens(two) == NEVER
    gate.leave(5.0)
    assert gate.opens(two) <= clock.time


def test_the_machine_of_a_local_database_rests_after_a_read(clock):
    gate, limits = Gate(), Limits(rests=True)
    gate.enter()
    clock.time += 3.0
    gate.leave(3.0)
    assert gate.opens(limits) == clock.time + 3.0
    clock.time += 3.0
    assert gate.opens(limits) <= clock.time


def test_a_source_has_a_budget_for_each_minute(clock):
    gate, limits = Gate(), Limits(concurrent=9, per_minute=3)
    started = []
    for _ in range(3):
        assert gate.opens(limits) <= clock.time
        gate.enter()
        gate.leave(0.1)
        started.append(clock.time)
        clock.time += 10.0
    assert (gate.last_minute(), gate.opens(limits)) == (3, started[0] + 60.0)
    clock.time = started[0] + 60.0
    assert (gate.last_minute(), gate.opens(limits) <= clock.time) == (2, True)
    gate.enter()
    assert gate.opens(limits) == started[1] + 60.0
    assert gate.opens(Limits(concurrent=9, per_minute=5)) <= clock.time, "the developer gave it more"


# --------------------------------------------------------------------- the scheduler


class Read:
    """A job that is due from ``when`` on, once for each number in ``seconds``."""

    def __init__(self, gate, ran, name="", when=-1.0, seconds=(0.0,), limits=Limits(), fails=False):
        self.gate, self.limits, self.name, self.when, self.seconds = gate, limits, name, when, list(seconds)
        self.ran, self.fails = ran, fails

    def due(self):
        return self.when if self.seconds else NEVER

    def run(self):
        self.ran.append((self.name, "starts"))
        time.sleep(self.seconds[0])
        self.ran.append((self.name, "ends"))
        self.seconds.pop(0)
        if self.fails:
            raise RuntimeError("the database is away")


def names(ran, what="starts"):
    return [name for name, event in ran if event == what]


def test_the_one_that_waits_longest_is_read_first_and_one_at_a_time():
    built, gate, ran = Scheduler(), Gate(), []
    first = Read(gate, ran, "first", seconds=(0.1,))
    built.add(first)
    until(lambda: ran)
    others = [Read(gate, ran, name, when) for name, when in (("late", 30.0), ("early", 10.0), ("middle", 20.0))]
    for job in others:
        built.add(job)
    until(lambda: len(ran) == 8)
    assert names(ran) == ["first", "early", "middle", "late"]
    assert [event for _, event in ran] == ["starts", "ends"] * 4
    for job in (first, *others):
        built.remove(job)


def test_a_database_that_is_away_does_not_stop_the_others():
    built, ran = Scheduler(), []
    broken, sound = Read(Gate(), ran, "broken", fails=True), Read(Gate(), ran, "sound", when=-0.5, seconds=(0.0, 0.0))
    built.add(broken)
    built.add(sound)
    until(lambda: names(ran, "ends").count("sound") == 2)

    class Unknown(Read):
        def due(self):
            raise RuntimeError("it cannot tell")

    built.add(Unknown(Gate(), ran))
    built.add(Read(Gate(), ran, "later"))
    until(lambda: "later" in names(ran, "ends"))
    for job in list(built._jobs):
        built.remove(job)


def test_there_is_no_thread_without_a_job():
    built, ran = Scheduler(), []
    job = Read(Gate(), ran)
    assert built._thread is None
    built.add(job)
    until(lambda: names(ran, "ends"))
    thread = built._thread
    built.remove(job)
    until(lambda: not thread.is_alive())
    assert (built._thread, built._workers) == (None, None)
    again = Read(Gate(), ran, "again")
    built.add(again)
    until(lambda: "again" in names(ran, "ends"))
    built.remove(again)


def test_a_job_that_was_removed_is_not_run_again():
    built, ran = Scheduler(), []
    job = Read(Gate(), ran, seconds=(1.0, 0.0, 0.0))
    built.add(job)
    until(lambda: ran)
    built.remove(job)
    until(lambda: names(ran, "ends"))
    time.sleep(0.15)
    assert len(names(ran)) == 1


def test_a_viewer_who_opens_a_view_does_not_wait_for_the_others():
    built, gate, ran = Scheduler(), Gate(), []
    job = Read(gate, ran, "background", limits=Limits(per_minute=2))
    with built.reading(gate), built.reading(gate):
        built.add(job)
        time.sleep(0.05)
        assert not ran, "the machine is busy with what a viewer waits for"
    assert gate.last_minute() == 2, "these reads are counted"
    time.sleep(0.05)
    assert not ran, "the budget is used up"
    job.limits = Limits(per_minute=3)
    built.wake()
    until(lambda: names(ran, "ends"))
    built.remove(job)


# --------------------------------------------------------------------- the reads of the live views


@pytest.fixture
def desk():
    built = Desk(_trades())
    yield built
    built.close()


@pytest.fixture
def reads(desk, monkeypatch):
    """The reads of the live views: when each of them started and ended, for which books and in which thread."""
    service, seen = desk.adapter.get_streaming_stack()["comparison_service"], []
    read = service.aggregate_relation_hierarchy

    def recorded(*args, **options):
        grant = current_scope().grant_for("trades")
        one = SimpleNamespace(started=time.monotonic(), ended=None, thread=threading.current_thread().name,
                              books=tuple(sorted(grant.field_values["book"])) if grant else None)
        seen.append(one)
        try:
            return read(*args, **options)
        finally:
            one.ended = time.monotonic()

    for each in (service, desk.live.broker._coordinator._comparison_service):
        monkeypatch.setattr(each, "aggregate_relation_hierarchy", recorded)
    return seen


def refreshed(desk, interval: float = 0.1, staleness: float = 60.0) -> None:
    desk.adapter.configure_live("trades", mode="refresh", refresh_interval=interval, max_staleness=staleness)


@pytest.fixture
def unchecked(monkeypatch):
    """The table as if it was a view of the database: nothing tells that it changed, so it is read at an interval."""
    monkeypatch.setattr(duckdb, "stored_table", lambda *_: None)


def outside(desk, sql: str) -> None:
    """A write that this process does not make."""
    desk.adapter.controller.con.con.cursor().execute(sql)


def live_sum(desk, view):
    """The sum of the viewer's rows, from the database itself."""
    books = ", ".join(f"'{book}'" for book in view.user.attributes["books"])
    return desk.adapter.controller.con.con.cursor().execute(
        f"SELECT sum(pnl)::BIGINT FROM trades WHERE book IN ({books})").fetchone()[0]


def follows(desk, view) -> None:
    """Poll until the viewer sees the table as it is, in every figure."""
    until(lambda: view.poll() and view.rows["__grand_total__"].get("pnl_sum") == live_sum(desk, view))
    view.assert_equals(desk.table(view.user, view.state))


def everyone(desk):
    return desk.user("Core", "Macro")


def query_of(desk, view):
    return desk.live.broker.get_subscription(view.id).live_query


def test_a_write_that_nobody_announces_is_seen_at_the_next_look(desk):
    refreshed(desk)
    shown = state([SUM, MEDIAN], expanded={})
    view = desk.open(everyone(desk), shown)
    before = view.rows["__grand_total__"]["pnl_sum"]
    outside(desk, "UPDATE trades SET pnl = pnl + 1000 WHERE id = 3")
    until(lambda: view.poll()["type"] != "HEARTBEAT")
    assert view.rows["__grand_total__"]["pnl_sum"] == before + 1000
    view.assert_equals(desk.table(view.user, shown))


@pytest.mark.parametrize("checked", [True, False])
@pytest.mark.parametrize("held", [True, False])
def test_the_rows_that_a_screen_reads_are_as_new_as_the_live_figures(desk, request, held, checked):
    """The answers of the table are cached. Nobody announced the change: the live view, or the check, found it."""
    if not checked:
        request.getfixturevalue("unchecked")
    refreshed(desk)
    if not held:
        desk.adapter.get_streaming_stack()["coordinator"]._max_incremental_bytes_per_query = 96
        desk.live.broker._coordinator._max_incremental_bytes_per_query = 96
    view = desk.open(everyone(desk), state([SUM]))
    assert (query_of(desk, view).mode == view_module.RELOAD) == (not held)
    frames = [view.poll()]
    for step in range(3):
        before = desk.table(view.user, view.state)
        assert desk.table(view.user, view.state) == before
        known = frames[-1]
        outside(desk, f"UPDATE trades SET pnl = pnl + {1000 + step} WHERE id = 3")
        until(lambda: frames.append(view.poll()) or frames[-1]["type"] != "HEARTBEAT")
        assert all(frames[-1][mark] > known[mark] for mark in ("sourceRevision", "changedRevision"))
        if held:
            view.assert_equals(desk.table(view.user, view.state))
        elif not checked:  # the last mark can be from just before the change
            until(lambda: view.poll()["type"] != "HEARTBEAT")
        assert desk.table(view.user, view.state)["__grand_total__"]["pnl_sum"] == live_sum(desk, view)


def test_a_view_is_read_only_while_somebody_looks_at_it(desk, reads, monkeypatch, unchecked):
    monkeypatch.setattr(view_module, "_WATCHED_SECONDS", 0.5)
    refreshed(desk, staleness=0.1)
    view = desk.open(everyone(desk), state([SUM]))
    until(lambda: view.poll() and len(reads) > 4)
    time.sleep(0.6)
    assert_no_more(reads)
    outside(desk, "UPDATE trades SET pnl = pnl + 1000 WHERE id = 3")
    until(lambda: view.poll()["type"] != "HEARTBEAT")
    view.assert_equals(desk.table(view.user, view.state))
    view.send("unsubscribe", {"subscriptionId": view.id})
    assert_no_more(reads)


@pytest.mark.parametrize("held", ["pause", "freeze"])
def test_a_view_that_is_held_is_not_read(desk, reads, monkeypatch, unchecked, held):
    monkeypatch.setattr(view_module, "_WATCHED_SECONDS", 0.3)
    refreshed(desk, staleness=0.1)
    view = desk.open(everyone(desk), state([SUM]))
    view.apply(view.send(held, {"subscriptionId": view.id, "startRow": 0, "endRow": 200}))
    deadline = time.monotonic() + 0.6
    while time.monotonic() < deadline:
        view.poll()
    until(lambda: all(one.ended for one in reads))
    seen = len(reads)
    deadline = time.monotonic() + 0.4
    while time.monotonic() < deadline:
        assert view.poll()["type"] == "HEARTBEAT"
    assert len(reads) == seen
    outside(desk, "UPDATE trades SET pnl = pnl + 1000 WHERE id = 3")
    view.apply(view.send("resume", {"subscriptionId": view.id, "startRow": 0, "endRow": 200}))
    follows(desk, view)


def test_who_opens_a_view_that_others_look_at_sees_what_is_in_the_table_now(desk, unchecked):
    refreshed(desk, interval=0.2)
    query = query_of(desk, desk.open(everyone(desk), state([SUM])))
    query._whole.free = NEVER  # it is not read in the background for a while
    time.sleep(0.25)
    outside(desk, "UPDATE trades SET pnl = pnl + 1000 WHERE id = 3")
    other = desk.open(everyone(desk), state([SUM]))
    assert query_of(desk, other) is query
    assert other.rows["__grand_total__"]["pnl_sum"] == live_sum(desk, other)


def test_a_table_without_changes_is_read_less_often(desk, reads, unchecked):
    refreshed(desk, interval=0.1, staleness=5.0)
    view = desk.open(everyone(desk), state([SUM]))
    pace = query_of(desk, view)._whole
    until(lambda: view.poll() and (pace.interval or 0) > 1.0, 60)
    assert reads[-1].started - reads[-2].started > 0.6
    outside(desk, "UPDATE trades SET pnl = pnl + 1000 WHERE id = 3")
    until(lambda: view.poll()["type"] != "HEARTBEAT")
    until(lambda: pace.interval < 0.5)  # the read that showed the change sets it at its end


def test_an_exact_view_is_not_read_at_an_interval(desk, reads):
    desk.adapter.configure_live("trades", refresh_interval=0.1)
    view = desk.open(everyone(desk), state([SUM]))
    seen = len(reads)
    for number in range(20):
        desk.commit([{"id": number, "pnl": 100 + number}], "update")
        view.poll()
        time.sleep(0.02)
    view.settle()
    assert len(reads) == seen
    view.assert_equals(desk.table(view.user, view.state))


def test_several_signals_are_one_read(desk, reads):
    refreshed(desk, interval=30)
    shown = state([SUM, MEDIAN], expanded={})
    view = desk.open(everyone(desk), shown)
    before = len(reads)
    for step in range(20):
        outside(desk, f"UPDATE trades SET pnl = {step} WHERE id = 3")
        desk.adapter.notify_changed("trades")
    frame = view.poll()
    assert (frame["type"], len(reads)) == ("PATCH", before + 1)
    view.assert_equals(desk.table(view.user, shown))


def test_a_read_in_flight_covers_the_changes_before_it_and_the_next_one_the_others(desk, reads, monkeypatch):
    refreshed(desk, interval=30)
    shown = state([SUM], expanded={})
    view = desk.open(everyone(desk), shown)
    query, entered, leave = query_of(desk, view), threading.Event(), threading.Event()
    read = query._state_of

    def slow(*args):
        state = read(*args)
        entered.set()
        leave.wait(20)
        return state

    monkeypatch.setattr(query, "_state_of", slow)
    before = len(reads)
    desk.commit([{"id": 3, "pnl": 100}], "update")
    desk.live.broker.poll_updates(view.id)
    entered.wait(20)
    for pnl in 200, 300, 400:
        desk.commit([{"id": 3, "pnl": pnl}], "update")
        assert desk.live.broker.poll_updates(view.id)["type"] == "HEARTBEAT", "nobody waits for a read that takes long"
    leave.set()
    until(lambda: view.poll()["type"] == "HEARTBEAT" and not query.behind)
    assert len(reads) - before == 2
    view.assert_equals(desk.table(view.user, shown))


def test_medians_are_read_one_at_a_time_and_none_is_starved(desk, reads):
    shown = [state([SUM, MEDIAN], expanded={}, filters={"id": {"type": "gte", "value": number}}) for number in range(8)]
    views = [desk.open(everyone(desk), each) for each in shown]
    for view in views:
        view.settle()
    reads.clear()
    arrived = {view.id: set() for view in views}
    deadline, step = time.monotonic() + 120.0, 0
    while min(map(len, arrived.values())) < 4:
        assert time.monotonic() < deadline, "a view is starved"
        step += 1
        desk.commit([{"id": 30, "pnl": step}], "update")
        for view in views:
            view.poll()
            arrived[view.id].add(query_of(desk, view).deferred_revision)
        time.sleep(0.02)
    for view in views:
        view.settle()
    background = sorted((one for one in reads if one.thread.startswith("pivot-live")), key=lambda one: one.started)
    assert background and all(one.ended <= later.started for one, later in zip(background, background[1:]))
    assert max(map(len, arrived.values())) <= 6, "they take turns"
    for view, each in zip(views, shown):
        view.assert_equals(desk.table(view.user, each))


def test_a_background_read_has_the_right_of_its_own_viewers(desk, reads):
    """The same threads read for viewers with different rights, one after the other and at the same time."""
    refreshed(desk, staleness=0.1)
    shown = state([SUM, MEDIAN, value("count")], expanded={})
    users = [desk.user("Core"), desk.user("Macro"), desk.user("Core", "Macro"), desk.user("core")]
    views = [desk.open(user, shown) for user in users]
    for view in views:
        query_of(desk, view).limits = Limits(concurrent=4)
    for step in range(8):
        outside(desk, f"UPDATE trades SET pnl = {step} WHERE id IN (3, 4, 5, 6)")
        for view in views:
            follows(desk, view)
    assert {one.books for one in reads if one.thread.startswith("pivot-live")} == {
        ("Core",), ("Macro",), ("Core", "Macro"), ("core",)}
    assert views[3].rows["__grand_total__"]["pnl_count"] in (0, None), "a right compares the letters as they are"


def assert_no_more(reads) -> None:
    """Nobody looks, so nothing is read."""
    time.sleep(0.2)  # for one that was about to start
    until(lambda: all(one.ended for one in reads))
    seen = len(reads)
    time.sleep(0.4)
    assert len(reads) == seen


def test_viewers_who_left_without_a_word_are_closed(desk, reads, monkeypatch):
    """A browser that is closed, or a computer that sleeps, does not say so."""
    monkeypatch.setattr(subscription_broker, "_CLEANED_EVERY_SECONDS", 0.05)
    refreshed(desk)
    left, stays = desk.open(desk.user("Core"), state([SUM])), desk.open(everyone(desk), state([SUM]))
    broker, scheduled = desk.live.broker, query_of(desk, stays)._scheduler
    broker._subscription_ttl_seconds = 3.0
    until(lambda: stays.poll() and broker.get_subscription(left.id) is None)
    assert left.poll()["reason"] == "unknown_subscription"
    deadline = time.monotonic() + 3.5
    while time.monotonic() < deadline:
        assert stays.poll()["type"] != "INVALIDATE"
    until(lambda: broker.get_subscription(stays.id) is None)
    assert desk.adapter.get_streaming_stack()["coordinator"].active_live_query_count() == 0
    until(lambda: not scheduled._jobs and scheduled._thread is None)
    assert_no_more(reads)


def test_the_last_viewer_whose_right_is_withdrawn_ends_the_reads(desk, reads, unchecked):
    refreshed(desk)
    view = desk.open(desk.user("Core"), state([SUM]))
    query = query_of(desk, view)
    until(lambda: view.poll() and len(reads) > 2)
    view.user.role = "nobody"
    assert view.poll()["type"] == "AUTH_REVOKED"
    assert query._closed and not query._scheduler._jobs
    assert_no_more(reads)


def test_an_explanation_tells_the_pace_and_the_age_of_a_view_that_is_open(desk, unchecked):
    refreshed(desk, interval=0.2, staleness=0.6)
    names = "current_interval_ms", "data_age_ms", "last_refresh_ms"
    user, shown = everyone(desk), state([SUM])
    scope = desk.authorizer.authorize(principal=user, table="trades", operation="read")
    spec = PivotSpec("trades", rows=["desk", "book"], measures=[Measure("pnl", "sum", "pnl_sum")])

    def told():
        return desk.adapter.explain_live("trades", spec, row_scope=scope)

    assert [told()[name] for name in names] == [None] * 3 and "Nobody has this view open" in told()["notes"][-1]
    view = desk.open(user, shown)
    spec = query_of(desk, view).spec
    until(lambda: view.poll() and told()["current_interval_ms"] > 200)
    now = told()
    assert 0 <= now["data_age_ms"] and 0 < now["last_refresh_ms"]
    assert 200 < now["current_interval_ms"] <= max(600, 3 * now["last_refresh_ms"] + 3), "a read takes a third of it"
    assert "Nobody has this view open" not in str(now["notes"])
    assert now["administrator"]["viewers"] == 1 and now["administrator"]["reads_in_the_last_minute"] > 0
    own = view.send("explain", {})
    assert set(names) < own.keys() and not {"administrator", "change_token", "notes"} & own.keys()


def test_what_was_asked_for_is_answered_once_it_is_there(desk):
    """Another viewer's opening read brings it: nobody waits for a second read of the same state."""
    refreshed(desk, interval=30)
    shown = state([SUM], expanded={})
    view = desk.open(everyone(desk), shown)
    query = query_of(desk, view)
    query._whole.free = NEVER  # nothing is read in the background for now
    desk.commit([{"id": 3, "pnl": 100}], "update")
    query.advance()
    query.refresh_deferred(wait=False)
    asked = query._recompute
    assert not asked.done()
    desk.open(everyone(desk), shown)
    assert asked.done() and not query.behind
    query._whole.free = 0.0
    desk.commit([{"id": 3, "pnl": 200}], "update")
    view.poll()
    settled(caught_up(query))
    view.poll()
    view.assert_equals(desk.table(view.user, shown))


# --------------------------------------------------------------------- tables that cannot be shown any more


def unannounced(desk, sql: str) -> None:
    outside(desk, sql)
    desk.adapter.notify_changed("trades")


@pytest.mark.parametrize("news", ["notice", "notice of another adapter", "settings", "opening"])
@pytest.mark.parametrize("mode", ["auto", "refresh"])
def test_a_table_without_a_column_of_the_view_stops_it_until_it_has_it_again(desk, monkeypatch, mode, news):
    desk.adapter.configure_live("trades", mode=mode, refresh_interval=30)
    view, tries = desk.open(everyone(desk), state([SUM])), []
    query = query_of(desk, view)
    read = query._read_whole
    monkeypatch.setattr(query, "_read_whole", lambda: tries.append(1) or read())
    before = {path: row["pnl_sum"] for path, row in view.rows.items()}
    unannounced(desk, "ALTER TABLE trades RENAME COLUMN pnl TO result")
    frame = view.poll()
    assert (frame["type"], frame["mode"]) == ("HEARTBEAT", "unavailable") and "pnl" in frame["message"]
    assert frame["freshness"]["state"] == "stopped"
    until(lambda: view.poll() and query._due() > freshness.now() + 10)
    tried = len(tries)
    for _ in range(10):
        view.poll()
        time.sleep(0.02)
    assert len(tries) == tried <= 2, "it is not tried again and again"
    assert {path: row["pnl_sum"] for path, row in view.rows.items()} == before, "the last state stays"

    outside(desk, "ALTER TABLE trades RENAME COLUMN result TO pnl")
    outside(desk, "UPDATE trades SET pnl = pnl + 1000 WHERE id = 3")
    if news.startswith("notice"):
        told = desk.adapter if news == "notice" else create_tanstack_adapter(desk.address)
        told.notify_changed("trades")
    elif news == "settings":
        desk.adapter.configure_live("trades", mode=mode, refresh_interval=30)
    else:  # nobody said that the table is back, and an opening looks
        other = desk.open(everyone(desk), state([SUM]))
        other.assert_equals(desk.table(view.user, view.state))
    until(lambda: view.poll()["mode"] != "unavailable")
    follows(desk, view)


@pytest.mark.parametrize("mode", ["auto", "refresh"])
def test_a_table_that_cannot_be_read_leaves_the_last_state_with_its_age(desk, monkeypatch, caplog, mode):
    monkeypatch.setattr(scheduler, "_LONGEST_RETRY", 0.05)
    desk.adapter.configure_live("trades", mode=mode, refresh_interval=0.1, max_staleness=0.5)
    view = desk.open(everyone(desk), state([SUM]))
    query, before = query_of(desk, view), {path: dict(row) for path, row in view.rows.items()}
    outside(desk, "ALTER TABLE trades RENAME TO kept")
    desk.adapter.controller.changes.tell(None)
    ages = []

    def is_late():
        frame = desk.live.broker.poll_updates(view.id)
        ages.append(frame["freshness"]["ageMs"])
        assert frame["type"] == "HEARTBEAT" and frame["freshness"]["state"] in ("refreshed", "rebuilding", "late")
        return frame["freshness"]["state"] == "late" and query._whole.failures > 2

    until(is_late)
    assert ages == sorted(ages) and ages[-1] >= 500 and "trades" in query.last_error
    assert view.rows == before
    warnings = [record.message for record in caplog.records if record.levelname == "WARNING"]
    assert len([message for message in warnings if "could not be read" in message]) == 1
    outside(desk, "UPDATE kept SET pnl = 77 WHERE id = 3")
    outside(desk, "ALTER TABLE kept RENAME TO trades")
    until(lambda: desk.live.broker.poll_updates(view.id)["type"] != "HEARTBEAT")
    view.apply(view.send("resume", {"subscriptionId": view.id, "startRow": 0, "endRow": 200}))
    follows(desk, view)
    until(lambda: query.last_error is None and query.freshness().state != "late")


def test_a_right_that_cannot_be_applied_any_more_ends_the_view(desk):
    view = desk.open(everyone(desk), state([SUM], rowFields=["desk"]))
    unannounced(desk, "ALTER TABLE trades RENAME COLUMN book TO folder")
    with pytest.raises(PermissionError) as refused:
        until(lambda: view.poll() is None)
    status, answer = subscription_failure(refused.value)
    assert (status, answer["type"]) == (403, "AUTH_REVOKED")


def test_the_settings_of_a_table_stay_while_its_database_is_away():
    away = []

    class Catalog:
        generation = 1

        def identify(self, name):
            if away:
                raise OSError("the database is away")
            return TableIdentity(name.lower(), ("db", name.lower()))

    catalog = Catalog()
    tables = LiveTables(SimpleNamespace(catalog=catalog))
    table = tables.of("trades")
    tables.configure("Trades", mode="refresh", refresh_interval=7)
    assert table.policy.refresh_interval == 7
    away.append(True)
    catalog.generation += 1
    assert table.policy.refresh_interval == 7
    away.clear()
    tables.configure("trades", mode="refresh", refresh_interval=8)
    assert table.policy.refresh_interval == 8


# --------------------------------------------------------------------- databases whose writes nobody announces


@pytest.fixture
def elsewhere(request, tmp_path):
    built = Elsewhere(request.param, tmp_path)
    yield built
    built.close()


KINDS = ["sqlite", "sqlite in memory", "postgres", "postgres by uri"]


@pytest.mark.parametrize("elsewhere", KINDS, indirect=True)
def test_a_view_follows_a_table_that_is_written_elsewhere(elsewhere, monkeypatch):
    threads, table = [], elsewhere
    table.adapter.configure_live("t", refresh_interval=0.1, max_staleness=1)
    query = table.open()
    assert (query.mode, table.shown()) == ("consistent_refresh", table.expected())
    read = query._state_of
    monkeypatch.setattr(query, "_state_of", lambda *args: threads.append(threading.current_thread()) or read(*args))
    pick = random.Random(7)
    for step in range(12):
        key, name = pick.randrange(8), pick.choice(["'A'", "'a'", "'B'", "NULL", "'C'"])
        table.write(pick.choice([
            f"INSERT INTO {table.name} VALUES ({key}, {name}, {step})", f"DELETE FROM {table.name} WHERE id = {key}",
            f"UPDATE {table.name} SET desk = {name}, pnl = {pick.choice(['NULL', '-3', '40'])} WHERE id = {key}"]))
        until(lambda: table.poll() and table.shown() == table.expected())
    here = threading.current_thread() is threads[0]
    assert here == (table.kind == "sqlite in memory") and len({thread is threads[0] for thread in threads if here}) <= 1


@pytest.mark.parametrize("elsewhere", ["sqlite", "postgres", "postgres by uri"], indirect=True)
def test_a_poll_asks_the_database_for_nothing(elsewhere):
    """Someone else works on the only connection, for as long as it takes."""
    table, held, release = elsewhere, threading.Event(), threading.Event()
    table.adapter.configure_live("t", refresh_interval=0.1)
    query = table.open()

    def work():
        with connection.exclusive(table.con):
            held.set()
            release.wait(20)

    thread = threading.Thread(target=work)
    thread.start()
    held.wait(20)
    table.write(f"UPDATE {table.name} SET pnl = 50 WHERE id = 1")
    table.adapter.controller.changes.tell(None)  # everything can have changed
    started = time.monotonic()
    frames = [table.poll() for _ in range(3)]
    took = time.monotonic() - started
    release.set()
    thread.join()
    assert took < 15 and all(frame["type"] in ("HEARTBEAT", "PATCH", "SNAPSHOT") for frame in frames)
    until(lambda: table.poll() and table.shown() == table.expected())
    assert query.last_error is None


@pytest.mark.parametrize("elsewhere", ["postgres"], indirect=True)
def test_each_table_of_a_database_on_a_server_has_its_own_limits(elsewhere):
    table, other = elsewhere, f"other_{uuid.uuid4().hex[:12]}"
    table.write(f"CREATE TABLE {other} AS SELECT * FROM {table.name}")
    table.adapter.controller.register_ibis_table("other", table.con.table(other))
    table.adapter.configure_live("t", max_concurrent_reads=3, max_reads_per_minute=20)
    one, two = table.open(), table.open("other")
    assert one.gate is not two.gate and one._scheduler is two._scheduler
    assert (one.limits, two.limits) == (Limits(3, 20), Limits(2, 60))
    assert (one.gate.last_minute(), two.gate.last_minute()) == (1, 1), "what a viewer waited for is counted"
    table.write(f"DROP TABLE {other}")


# --------------------------------------------------------------------- the end


def test_nothing_reads_any_more_once_the_adapter_is_closed(tmp_path, caplog, monkeypatch):
    """Neither for the viewers of its own broker, nor for those of a host."""
    monkeypatch.setattr(subscription_broker, "_CLEANED_EVERY_SECONDS", 0.2)
    path = tmp_path / "trades.duckdb"
    adapter = create_tanstack_adapter(str(path))
    adapter.controller.load_data_from_arrow("trades", pa.Table.from_pylist(_trades(40)))
    stack = adapter.get_streaming_stack()
    spec = PivotSpec("trades", rows=["desk"], measures=[Measure("pnl", agg, agg) for agg in ("sum", "median")])
    host = subscription_broker.SubscriptionBroker(**{
        name: stack[name] for name in ("source_adapter", "snapshot_provider", "coordinator")})
    viewers = [(broker, broker.subscribe(spec=spec, viewport=ViewportWindow(0, 50))[0])
               for broker in (stack["broker"], host)]
    adapter.capture_baseline("trades")
    query = viewers[0][1].live_query
    scheduled = query._scheduler
    assert scheduled._jobs and scheduled._thread is not None
    adapter.controller.close()
    assert query.closed and not {query, query._check} & scheduled._jobs.keys()
    frame = stack["broker"].poll_updates(viewers[0][1].subscription_id)
    assert (frame["type"], frame["reason"]) == ("INVALIDATE", "unknown_subscription")
    until(lambda: not host._subscriptions and scheduled._thread is None)  # nobody asks for that viewer again
    until(lambda: query._recompute is None or query._recompute.done())
    with duckdb_driver.connect(str(path)) as own:
        assert own.execute("SELECT table_name FROM duckdb_tables()").fetchall() == [("trades",)]
    path.unlink()  # nothing keeps the file open
    assert not [record for record in caplog.records if record.levelname == "WARNING"]
