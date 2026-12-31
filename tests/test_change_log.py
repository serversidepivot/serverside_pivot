"""Every write of the engine reaches the live views and the cached results of its table, whichever adapter makes it."""

from __future__ import annotations

import asyncio
import threading
import uuid

import duckdb
import ibis
import pyarrow as pa
import pytest

from pivot_engine import PivotRuntimeService, PivotViewState, create_tanstack_adapter
from pivot_engine.diff.baseline_comparison_service import BaselineComparisonService
from pivot_engine.diff.snapshot_provider import SnapshotError
from pivot_engine.streaming.subscription_broker import ViewportWindow
from pivot_engine.types.pivot_spec import Measure, PivotSpec

from .edit_support import editing_request
from .live_support import caught_up

TRADES = pa.table({"id": [1, 2, 3], "desk": ["A", "A", "B"], "pnl": [1.0, 2.0, 4.0]})


@pytest.fixture
def connect():
    """Adapters that end with the test. Those with one address share one database."""
    made, address = [], f":memory:{uuid.uuid4().hex}"

    def new(uri=address):
        made.append(create_tanstack_adapter(uri))
        return made[-1]

    yield new
    for adapter in made:
        adapter.controller.close()


@pytest.fixture
def adapter(connect):
    made = connect()
    made.controller.load_data_from_arrow("trades", TRADES)
    return made


def by_desk(table="trades"):
    return PivotSpec(table=table, rows=["desk"], measures=[Measure("pnl", "sum", "pnl_sum")])


class Screen:
    """An open live pivot by desk."""

    def __init__(self, adapter, table="trades"):
        self.broker = adapter.get_streaming_stack()["broker"]
        self.viewer, self.frame = self.broker.subscribe(spec=by_desk(table), viewport=ViewportWindow(0, 50))

    @property
    def shown(self):
        return {row["desk"]: row["pnl_sum"] for row in self.viewer.last_emitted_rows}

    def poll(self):
        caught_up(self.viewer.live_query)
        self.frame = self.broker.poll_updates(self.viewer.subscription_id, ack_seq=self.viewer.event_seq)
        assert self.viewer.last_emitted_grand_total["pnl_sum"] == (sum(self.shown.values()) or None)
        return self.shown


def ask(adapter, table="trades"):
    """The same pivot by the normal path, which keeps its results."""
    return {row[0]: row[1] for row in adapter.controller.run_pivot(by_desk(table).to_dict(), return_format="dict")["rows"]}


def sql(adapter, table="trades"):
    return dict(adapter.controller.con.con.cursor().execute(f"SELECT desk, sum(pnl) FROM {table} GROUP BY 1").fetchall())


# --------------------------------------------------------------------- the write paths


def push(adapter, key=1, pnl=10.0, table="trades"):
    return adapter.push_stream_changes(table, [{"id": key, "pnl": pnl}], mode="update", key_fields=["id"])


def edit(adapter, **transaction):
    result = asyncio.run(adapter.controller.apply_row_transaction("trades", transaction))
    assert sum(result["applied"].values()) == 1


class Grid:
    """The table that a user edits."""

    def __init__(self, adapter):
        self.service, self.sent = PivotRuntimeService(adapter_getter=lambda: adapter), 0

    def send(self, **transaction):
        self.sent += 1
        view = PivotViewState(row_fields=["desk"], val_configs=[{"field": "pnl", "agg": "sum"}], transaction_request={
            "refreshMode": "patch", "visibleRowPaths": ["A", "B", "__grand_total__"], "visibleCenterColumnIds": ["pnl_sum"],
            **transaction})
        response = self.service.process(view, editing_request(
            table="trades", trigger_prop="pivot-grid.runtimeRequest", viewport={
                "start": 0, "end": 20, "window_seq": self.sent, "state_epoch": 1, "abort_generation": 1, "session_id": "s",
                "client_instance": "grid", "intent": "viewport", "needs_col_schema": False}))
        assert sum(response.transaction_result["applied"].values()) > 0
        return response.transaction_result

    def edit_total(self):
        return self.send(update=[{"rowId": "A", "rowPath": "A", "colId": "pnl_sum", "value": 9, "oldValue": 3,
                                  "propagationStrategy": "equal"}])["eventId"]


def undo(adapter):
    grid = Grid(adapter)
    grid.send(eventAction="undo", eventId=grid.edit_total())


def redo(adapter):
    grid = Grid(adapter)
    event = grid.edit_total()
    grid.send(eventAction="undo", eventId=event)
    grid.send(eventAction="redo", eventId=event)


WRITES = {
    "a push": push,
    "a load": lambda adapter: adapter.controller.load_data_from_arrow("trades", TRADES.slice(1)),
    "an edited row": lambda adapter: edit(adapter, update=[{"key_columns": {"id": 1}, "updates": {"pnl": 8.0}}]),
    "an added row": lambda adapter: edit(adapter, add=[{"key_columns": {"id": 4}, "row_data": {"id": 4, "desk": "C", "pnl": 8.0}}]),
    "a removed row": lambda adapter: edit(adapter, remove=[{"key_columns": {"id": 3}}]),
    "an upsert": lambda adapter: edit(adapter, upsert=[{"key_columns": {"id": 2}, "row_data": {"pnl": 8.0}}]),
    "an edited cell": lambda adapter: asyncio.run(adapter.controller.update_cell("trades", 1, "pnl", 8.0, id_column="id")),
    "an edited total": lambda adapter: Grid(adapter).edit_total(),
    "undo": undo,
    "redo": redo,
}


@pytest.mark.parametrize("write", WRITES)
def test_a_write_reaches_every_adapter_of_the_database(adapter, connect, write):
    other = connect()
    screens = [Screen(each) for each in (adapter, other)]
    assert ask(adapter) == ask(other) == {"A": 3.0, "B": 4.0}
    WRITES[write](adapter)
    expected = sql(adapter)
    assert expected != {"A": 3.0, "B": 4.0} or write == "undo"
    assert [screen.poll() for screen in screens] == [expected, expected]
    assert ask(adapter) == ask(other) == expected


@pytest.mark.parametrize("write", WRITES)
def test_a_push_after_another_write_is_added_to_it(adapter, write):
    """The view must know of the write before it applies the rows of the push."""
    screen = Screen(adapter)
    WRITES[write](adapter)
    push(adapter, key=2, pnl=100.0)
    assert screen.poll() == sql(adapter)


class LetGo:
    """The lock that one write of a table holds at a time. ``then`` runs once, as soon as the first of them let go."""

    def __init__(self, lock, then):
        self.lock, self.then = lock, [then]

    def __enter__(self):
        self.lock.acquire()

    def __exit__(self, *_failure):
        self.lock.release()
        while self.then:
            self.then.pop()()


@pytest.mark.parametrize("write", [name for name in WRITES if name != "a push"])
def test_a_push_right_after_the_commit_of_another_write(adapter, write):
    """The write has not ended yet, and is known already: a viewer never sees the push without it."""
    screen, committed = Screen(adapter), []
    log = adapter.get_streaming_stack()["source_adapter"].log_of("trades")

    def push_and_look():
        committed.append(sql(adapter))
        push(adapter, key=2, pnl=100.0)
        committed.append(sql(adapter))
        screen.broker.poll_updates(screen.viewer.subscription_id, ack_seq=screen.viewer.event_seq)
        committed.append(screen.shown)

    log.writer = LetGo(log.writer, push_and_look)
    before = screen.shown
    WRITES[write](adapter)
    written, pushed, shown = committed
    assert before != written != pushed and shown in (before, written, pushed)
    assert screen.poll() == sql(adapter)


def test_what_another_adapter_shows_of_the_table(adapter, connect):
    """A name belongs to the adapter that registered it. The rows behind it are those of the database."""
    other = connect()
    con = other.controller.con
    other.controller.register_ibis_table("trades", con.table("trades").filter(ibis._.pnl >= 2))
    con.con.execute("CREATE VIEW large AS SELECT * FROM trades WHERE pnl >= 4")
    screens = {name: Screen(other, name) for name in ("trades", "large")}
    assert {name: screen.shown for name, screen in screens.items()} == {"trades": {"A": 2.0, "B": 4.0}, "large": {"B": 4.0}}
    for write in (push, WRITES["an edited row"]):
        write(adapter)
        shown = {name: screen.poll() for name, screen in screens.items()}
        largest = sql(adapter)["A"]
        assert shown == {"trades": {"A": largest, "B": 4.0}, "large": {"A": largest - 2.0, "B": 4.0}}
        assert ask(other) == shown["trades"]


def test_two_connections_to_one_file(connect, tmp_path):
    writer, reader = (connect(f"duckdb:///{(tmp_path / 'book.duckdb').as_posix()}") for _ in range(2))
    writer.controller.load_data_from_arrow("trades", TRADES)
    screen = Screen(reader)
    push(writer)
    assert screen.poll() == ask(reader) == {"A": 12.0, "B": 4.0}


def test_another_database_is_not_concerned(adapter, connect):
    other = connect(f":memory:{uuid.uuid4().hex}")
    other.controller.load_data_from_arrow("trades", TRADES)
    screen = Screen(other)
    push(adapter)
    assert (screen.poll(), screen.frame["type"]) == ({"A": 3.0, "B": 4.0}, "HEARTBEAT")


def test_a_write_that_failed_leaves_the_view_right(adapter):
    screen = Screen(adapter)
    with pytest.raises(duckdb.Error), adapter.controller.mutation_transaction("trades"):
        adapter.controller.con.raw_sql("UPDATE trades SET pnl = 100")
        adapter.controller.con.raw_sql("UPDATE nothing SET pnl = 100")
    assert screen.poll() == sql(adapter) == {"A": 3.0, "B": 4.0}


def test_a_name_that_is_given_to_another_table(adapter):
    con = adapter.controller.con
    con.con.execute("CREATE TABLE later AS SELECT 1 AS id, 'C' AS desk, 50.0::DOUBLE AS pnl")
    adapter.controller.register_ibis_table("deals", con.table("trades"))
    screen = Screen(adapter, "deals")
    push(adapter)
    assert screen.poll() == {"A": 12.0, "B": 4.0}
    adapter.controller.register_ibis_table("deals", con.table("later"))
    assert screen.poll() == {"C": 50.0}
    push(adapter, pnl=60.0, table="deals")
    push(adapter, pnl=1000.0)  # to the table that the name does not show any more
    assert screen.poll() == {"C": 60.0}


# --------------------------------------------------------------------- the log and the reads


@pytest.mark.parametrize("moment", ["before", "after"])
def test_a_push_during_an_opening_is_counted_once(adapter, connect, monkeypatch, moment):
    """The rows of the view come from one state: the push is in it, or it follows as a change."""
    other, pushed = connect(), []
    read = BaselineComparisonService.aggregate_relation_hierarchy

    def read_while_someone_writes(self, *args, **options):
        if moment == "before":
            pushed.append(push(other))
        result = read(self, *args, **options)
        if moment == "after":
            pushed.append(push(other))
        return result

    with monkeypatch.context() as patched:
        patched.setattr(BaselineComparisonService, "aggregate_relation_hierarchy", read_while_someone_writes)
        screen = Screen(adapter)
    assert len(pushed) == 1
    assert screen.shown == {"A": 12.0, "B": 4.0}  # the opening ends with the last known change
    assert screen.poll() == sql(adapter)


def test_writes_of_two_adapters_while_views_open(adapter, connect):
    other, done = connect(), threading.Event()
    failures = []

    def write(which, key):
        try:
            for step in range(30):
                if step % 5 == key:
                    edit(which, update=[{"key_columns": {"id": key}, "updates": {"pnl": float(step)}}])
                else:
                    push(which, key=key, pnl=float(step))
        except Exception as exc:  # noqa: BLE001 - told to the test
            failures.append(exc)

    writers = [threading.Thread(target=write, args=pair) for pair in ((adapter, 1), (other, 2))]
    for thread in writers:
        thread.start()
    screens = []
    while any(thread.is_alive() for thread in writers):
        if len(screens) < 12:
            screens += [Screen(adapter), Screen(other)]
        for screen in screens:
            screen.poll()
    done.set()
    assert failures == []
    assert [screen.poll() for screen in screens] == [{"A": 58.0, "B": 4.0}] * len(screens)


@pytest.mark.parametrize(("pushes", "strategy"), [(20, "tier_a_incremental"), (200, "tier_c_authoritative")])
def test_a_view_that_is_far_behind_is_read_again(adapter, monkeypatch, pushes, strategy):
    monkeypatch.setattr("pivot_engine.live.changes._MAX_BATCHES", 128)
    screen = Screen(adapter)
    for step in range(pushes):
        push(adapter, pnl=float(step))
    assert screen.poll() == {"A": pushes + 1.0, "B": 4.0}
    assert screen.frame["summary"]["strategy"] == strategy


def test_changes_are_kept_only_for_an_open_view(adapter):
    log = adapter.get_streaming_stack()["source_adapter"].log_of("trades")
    first, second = Screen(adapter), Screen(adapter)
    push(adapter)
    assert len(log._kept) == 1
    for screen in (first, second):
        screen.broker.unsubscribe(screen.viewer.subscription_id)
    assert len(log._kept) == 0
    push(adapter, pnl=11.0)
    assert len(log._kept) == 0
    assert Screen(adapter).shown == {"A": 13.0, "B": 4.0}


def test_a_paused_viewer_is_told_how_much_they_miss(adapter):
    screen = Screen(adapter)
    broker, viewer = screen.broker, screen.viewer.subscription_id
    push(adapter)
    screen.poll()
    assert broker.set_pause_mode(viewer, "pause_live")["bufferedUpdates"] == 0
    for missed in (1, 2):
        push(adapter, pnl=missed * 100.0)
        frame = broker.poll_updates(viewer)
        assert (frame["type"], frame["paused"], frame["bufferedUpdates"]) == ("HEARTBEAT", True, missed)
        assert screen.shown == {"A": 12.0, "B": 4.0}
    broker.set_pause_mode(viewer, "active")
    assert screen.poll() == {"A": 202.0, "B": 4.0}
    assert screen.viewer.buffered_updates_while_paused == 0


def test_a_viewer_that_cannot_open_leaves_nothing_behind(adapter, monkeypatch):
    stack = adapter.get_streaming_stack()
    baseline = adapter.capture_baseline("trades", label="close").snapshot_id

    def fails(*_args, **_options):
        raise RuntimeError("the database is away")

    with monkeypatch.context() as patched:
        patched.setattr(BaselineComparisonService, "compare_states", fails)
        with pytest.raises(RuntimeError):
            stack["broker"].subscribe(spec=by_desk(), viewport=ViewportWindow(0, 50), baseline_id=baseline)
    assert stack["coordinator"].active_live_query_count() == 0
    assert stack["snapshot_provider"].delete_snapshot(baseline)
    assert stack["snapshot_provider"].list_snapshots() == []


# --------------------------------------------------------------------- what is written to the database


def test_a_live_view_writes_nothing_to_the_database(adapter):
    screen = Screen(adapter)
    push(adapter)
    screen.poll()
    adapter.notify_changed("trades")
    screen.poll()
    adapter.explain_live("trades", by_desk())
    tables = adapter.controller.con.con.cursor().execute("SELECT table_name FROM duckdb_tables()").fetchall()
    assert tables == [("trades",)]


def test_a_file_that_is_opened_for_reading(adapter, tmp_path):
    path = str(tmp_path / "closed.duckdb")
    with duckdb.connect(path) as con:
        con.execute("CREATE TABLE deals AS SELECT 1 AS id, 'A' AS desk, 5.0::DOUBLE AS pnl")
    adapter.controller.register_ibis_table("deals", ibis.duckdb.connect(path, read_only=True).table("deals"))
    screen = Screen(adapter, "deals")
    assert screen.poll() == {"A": 5.0}
    assert screen.frame["type"] == "HEARTBEAT"
    assert adapter.explain_live("deals", by_desk("deals"))["measures"]
    with pytest.raises(SnapshotError, match="No copy of 'deals' can be kept"):
        adapter.capture_baseline("deals")
