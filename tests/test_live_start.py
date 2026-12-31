"""The start of a live view: the figures that it had when its viewer opened it, to compare it with by default."""

from __future__ import annotations

from dataclasses import dataclass, field
import random
import threading
import time
import uuid

import pyarrow as pa
import pytest

from .live_support import Elsewhere, caught_up, settled
from pivot_engine import create_tanstack_adapter
from pivot_engine.diff.snapshot_provider import SnapshotExpiredError
from pivot_engine.runtime.dataset_authorization import RuntimeDatasetAuthorizer
from pivot_engine.runtime.subscription_service import RuntimeSubscriptionService
from pivot_engine.streaming.exact_measure_engine import decode_wire_value
from pivot_engine.streaming.subscription_broker import START, ViewportWindow
from pivot_engine.types.pivot_spec import Measure, PivotSpec

DESKS, BOOKS = ["Bonds", "FX", "Rates", None], ["b1", "b2", "b3"]
SUMS = [Measure("pnl", "sum", "pnl")]
MANY = [
    *SUMS, Measure("pnl", "avg", "mean"), Measure("pnl", "min", "low"), Measure("pnl", "max", "high"),
    Measure("pnl", "median", "middle"), Measure("book", "count_distinct", "books"),
    Measure("pnl", "sum", "share", window_func="percent_of_total"), Measure("pnl", "sum", "place", window_func="rank"),
    Measure(None, "formula", "spread", expression="high - middle"),
]


def trade(key: int, dice: random.Random) -> dict:
    return {"id": key, "desk": dice.choice(DESKS), "book": dice.choice(BOOKS), "side": dice.choice(["buy", "sell"]),
            "pnl": dice.randrange(-500, 500)}


class Desk:
    def __init__(self) -> None:
        self.dice = random.Random(5)
        self.adapter = create_tanstack_adapter(f":memory:{uuid.uuid4().hex}")
        self.rows = {key: trade(key, self.dice) for key in range(1, 61)}
        self.adapter.controller.load_data_from_arrow("trades", pa.Table.from_pylist(list(self.rows.values())))
        self.stack = self.adapter.get_streaming_stack()
        self.broker, self.copies = self.stack["broker"], self.stack["snapshot_provider"]

    def write(self, times: int = 1) -> None:
        for _ in range(times):
            batch = {key: trade(key, self.dice) for key in self.dice.sample(range(1, 70), 5)}
            self.rows.update(batch)
            self.adapter.push_stream_changes("trades", list(batch.values()), key_fields=["id"])

    def open(self, rows=("desk", "book"), measures=SUMS, start=True, baseline=None, **options):
        spec = PivotSpec(table="trades", rows=list(rows), measures=list(measures), **options)
        return self.broker.subscribe(spec=spec, viewport=ViewportWindow(0, 200), start=start, baseline_id=baseline)

    def poll(self, viewer) -> dict:
        settled(viewer.live_query)
        return self.broker.poll_updates(viewer.subscription_id, ack_seq=viewer.event_seq)

    def compare(self, viewer, baseline, **window) -> dict:
        return self.broker.modify_viewport(
            viewer.subscription_id, ViewportWindow(**{"start_row": 0, "end_row": 200, **window}),
            baseline_id=baseline, update_baseline=True)

    def sums(self) -> dict:
        found: dict = {}
        for row in self.rows.values():
            for path in ((), (row["desk"],), (row["desk"], row["book"])):
                found[path] = found.get(path, 0) + row["pnl"]
        return found


@pytest.fixture
def desk():
    made = Desk()
    yield made
    made.adapter.controller.close()


def shown(frame: dict, *names: str) -> dict:
    return {
        row["_canonicalPath"]: {name: row.get(name) for name in names}
        for row in [*frame["rows"], frame["grandTotal"]]}


def test_a_view_is_compared_with_what_it_had_when_it_was_opened(desk):
    viewer, first = desk.open()
    before = desk.sums()
    assert first["start"]["id"].startswith("start_") and first["baselineId"] is None
    assert "_delta" not in first["rows"][0]  # nobody looks at the differences yet
    desk.write(6)
    desk.poll(viewer)
    frame, now = desk.compare(viewer, START), desk.sums()
    assert frame["baselineId"] == START
    rows = {tuple(row[name] for name in ("desk", "book") if name in row): row for row in frame["rows"]}
    rows[()] = frame["grandTotal"]
    assert rows.keys() == now.keys() | before.keys()
    for path, row in rows.items():
        assert decode_wire_value(row["pnl"]) == now.get(path, 0), path
        assert decode_wire_value(row["_delta"]["pnl"]) == now.get(path, 0) - before.get(path, 0), path
    below = {path[0]: now.get(path, 0) - before.get(path, 0) for path in rows if len(path) == 1}
    largest = sorted((abs(change) for change in below.values() if change), reverse=True)[:3]
    drivers = frame["grandTotal"]["_varianceDrivers"]["pnl"]
    assert [abs(decode_wire_value(part["delta"])) for part in drivers] == largest


@pytest.mark.parametrize("rows,options", [
    (("desk", "book"), {}), (("desk",), {"columns": ["side"]}), (("desk", "book"), {"columns": ["side"]}), ((), {}),
])
def test_the_start_gives_what_a_copy_of_the_table_gives(desk, rows, options):
    measures = [m for m in MANY if not options or m.agg != "formula" and m.window_func != "rank"]  # not beside columns
    viewer, _ = desk.open(rows, measures, **options)
    settled(viewer.live_query)
    assert "start" in desk.poll(viewer)
    copy = desk.adapter.capture_baseline("trades").snapshot_id
    for _ in range(4):
        desk.write(3)
        settled(viewer.live_query)
        names = ("_baseline", "_delta", "_pctDelta", "_diffStatus", "_varianceDrivers")
        assert shown(desk.compare(viewer, START), *names) == shown(desk.compare(viewer, copy), *names)


def test_a_screen_gets_the_same_rows_as_the_whole_view(desk):
    viewer, _ = desk.open(measures=MANY)
    settled(viewer.live_query)
    desk.poll(viewer)
    desk.write(5)
    settled(viewer.live_query)
    for changed_only in (False, True):
        whole = desk.compare(viewer, START, changed_only=changed_only)["rows"]
        parts = []
        for start in range(0, len(whole) + 4, 4):
            parts += desk.compare(viewer, START, start_row=start, end_row=start + 3, changed_only=changed_only)["rows"]
        assert parts == whole


def test_only_who_asks_for_it_gets_a_start(desk):
    _, frame = desk.open(start=False)
    assert "start" not in frame and not desk.copies._entries
    viewer, _ = desk.open()
    assert "start" in desk.poll(viewer)  # with every frame, so that none is needed to have been received
    assert not desk.adapter.controller.con.con.execute(
        "SELECT count(*) FROM information_schema.tables WHERE table_name LIKE '\\_\\_pivot\\_%' ESCAPE '\\'").fetchone()[0]
    assert desk.copies.list_snapshots("trades", kind="baseline") == []


def test_a_viewer_who_comes_back_keeps_the_start_of_the_same_view(desk):
    viewer, first = desk.open()
    before, known = desk.sums(), first["start"]["id"]
    desk.broker.unsubscribe(viewer.subscription_id)
    desk.write(3)
    again, frame = desk.open(start=known, baseline=START)
    assert frame["start"] == first["start"] and frame["baselineId"] == START
    assert decode_wire_value(frame["grandTotal"]["_baseline"]["pnl"]) == before[()]
    _, other = desk.open(rows=("book",), start=known)
    assert other["start"]["id"] != known  # these rows were never compared with anything
    _, unknown = desk.open(start="start_0123456789abcdef")
    assert unknown["start"]["id"] not in (known, "start_0123456789abcdef")
    desk.broker.unsubscribe(again.subscription_id)


def test_a_start_stays_as_long_as_somebody_looks_and_a_while_afterwards(desk, monkeypatch):
    clock, real = {"ahead": 0.0}, time.time
    monkeypatch.setattr("pivot_engine.diff.snapshot_provider.time.time", lambda: real() + clock["ahead"])
    viewer, first = desk.open()
    clock["ahead"] = 86_400.0  # a day later
    desk.write()
    assert desk.compare(viewer, START)["baselineId"] == START
    desk.broker.unsubscribe(viewer.subscription_id)
    clock["ahead"] += 7_200.0
    with pytest.raises(SnapshotExpiredError):
        desk.copies.get_descriptor(first["start"]["id"])
    _, frame = desk.open(start=first["start"]["id"])
    assert frame["start"]["id"] != first["start"]["id"] and len(desk.copies._entries) == 1


def test_the_starts_take_no_memory_from_requests_and_have_a_room_of_their_own(desk, monkeypatch):
    reserved = lambda: desk.copies._governor.snapshot()["reserved_bytes"]  # noqa: E731
    viewer, _ = desk.open(start=False)
    before, size = reserved(), viewer.live_query.whole_state().size
    desk.copies._max_start_cells = 3 * size
    (left, first), *others = [desk.open() for _ in range(3)]
    assert reserved() == before  # requests are refused when there is none left
    desk.broker.unsubscribe(left.subscription_id)
    others.append(desk.open())  # in the room of the one that nobody looks at
    ids = [frame["start"]["id"] for _, frame in others]
    assert sorted(desk.copies._entries) == sorted(ids) and first["start"]["id"] not in ids

    late, frame = desk.open(baseline=START)
    assert "start" not in frame and frame["baselineId"] is None and "message" not in frame
    monkeypatch.setattr(late.live_query, "whole_state", lambda: pytest.fail("it takes long to put together"))
    desk.write()
    desk.poll(late)
    assert late.last_emitted_grand_total["pnl"] == desk.sums()[()]
    assert sorted(desk.copies._entries) == sorted(ids)


def test_a_poll_that_waits_for_the_viewer_to_leave_keeps_nothing(desk):
    viewer, _ = desk.open()
    desk.open(start=False)  # the view goes on
    asked, answers = threading.Event(), []
    entered = desk.broker._viewer

    def viewer_of(subscription_id):
        found = entered(subscription_id)
        asked.set()
        return found

    desk.broker._viewer = viewer_of
    with viewer._lock:
        poll = threading.Thread(target=lambda: answers.append(desk.broker.poll_updates(viewer.subscription_id)))
        poll.start()
        assert asked.wait(20)
        desk.broker.unsubscribe(viewer.subscription_id)
    poll.join(20)
    assert answers and [entry.ref_count for entry in desk.copies._entries.values()] == [0]


def test_a_start_is_no_table_and_belongs_to_its_right(desk):
    _, frame = desk.open()
    with pytest.raises(SnapshotExpiredError):
        desk.open(baseline=frame["start"]["id"])
    service = RuntimeSubscriptionService(lambda: desk.adapter)
    state = {"rowFields": ["desk"], "colFields": [], "valConfigs": [{"field": "pnl", "agg": "sum"}]}

    def subscribe(**payload):
        return service.handle_command(table="trades", action="subscribe", state=state,
                                      payload={"startRow": 0, "endRow": 50, **payload})

    first = subscribe(startBaseline=True)
    assert subscribe(startBaseline=first["start"]["id"])["start"] == first["start"]
    assert "start" not in subscribe()



@dataclass(frozen=True)
class User:
    id: str
    attributes: dict
    role: str = "viewer"


@dataclass(frozen=True)
class OwnRight:
    """The right of an application that does not use the engine's own policies."""

    scope_fingerprint: str = "one desk"
    policy_version: str = "v1"
    field_values: dict = field(default_factory=lambda: {"desk": ("FX",)})


def test_a_start_is_given_only_to_the_viewer_the_view_and_the_right_that_it_was_kept_for(desk):
    policy = RuntimeDatasetAuthorizer({
        "trades": {"roles": ["viewer"], "rowSecurity": {"mode": "claims", "claims": {"desks": "desk"}}}})
    spec = PivotSpec(table="trades", rows=["desk"], measures=SUMS)
    fx, rates = User("fx", {"desks": ["FX"]}), User("rates", {"desks": ["Rates"]})

    def opened(user, right, known):
        viewer, frame = desk.broker.subscribe(
            spec=spec, viewport=ViewportWindow(0, 50), principal=user, row_scope=right, start=known, baseline_id=START)
        assert viewer.start is not None and frame["start"]["id"] == viewer.start.snapshot_id
        return viewer, frame["start"]["id"]

    def right_of(user):
        return policy.authorize(principal=user, table="trades")

    _, everything = opened(None, None, True)
    viewer, first = opened(fx, right_of(fx), True)
    others = [
        (rates, right_of(rates)),  # another right
        (User("other", fx.attributes), right_of(fx)),  # another user with the same right
        (User("fx", {"desks": ["FX", "Rates"]}), right_of(User("fx", {"desks": ["FX", "Rates"]}))),  # a new right
        (fx, right_of(fx).with_dataset_parameters({"year": 2026})),
        (None, None), (fx, OwnRight()), (fx, OwnRight(policy_version="v2")),
    ]
    for user, right in others:
        for known in (first, everything) if right is not None else (first,):
            mine = opened(user, right, known)[1]
            assert mine not in (first, everything), (user, right)
            assert opened(user, right, mine)[1] == mine  # but each has the start that is their own
    _, versioned = opened(fx, OwnRight(), True)
    assert opened(fx, OwnRight(policy_version="v2"), versioned)[1] != versioned

    desk.write(3)
    shown = desk.compare(viewer, START)["rows"]
    assert [row["desk"] for row in shown] == ["FX"]  # no more than the right gives, on either side
    desk.broker.unsubscribe(viewer.subscription_id)
    assert opened(rates, right_of(rates), first)[1] != first  # nor after they left
    assert opened(fx, right_of(fx), first)[1] == first


@pytest.mark.parametrize("kind", ["sqlite", "postgres", "postgres by uri"])
def test_other_databases_have_a_start_too(kind, tmp_path):
    table = Elsewhere(kind, tmp_path)
    try:
        table.adapter.configure_live("t", refresh_interval=0.2, max_staleness=2)
        spec = PivotSpec(table="t", rows=["desk"], measures=[Measure("pnl", "sum", "sum")])
        viewer, first = table.broker.subscribe(spec=spec, viewport=ViewportWindow(0, 50), start=True)
        assert first["noCopy"] and first["start"]
        table.write(f"INSERT INTO {table.name} VALUES (9, 'B', 100)")
        table.adapter.notify_changed("t")
        caught_up(viewer.live_query)
        frame = table.broker.modify_viewport(
            viewer.subscription_id, ViewportWindow(0, 50), baseline_id=START, update_baseline=True)
        changes = {row["desk"]: decode_wire_value(row["_delta"]["sum"]) for row in frame["rows"]}
        assert changes == {"A": 0, "a": 0, "B": 100, None: 0}
        assert decode_wire_value(frame["grandTotal"]["_delta"]["sum"]) == 100
    finally:
        table.close()


