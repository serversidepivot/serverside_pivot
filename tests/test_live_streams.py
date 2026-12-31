"""An event stream waits for news of its view, and nothing waits for the stream."""

from __future__ import annotations

import asyncio
from dataclasses import replace
import sqlite3
import threading
import time
import uuid

import httpx
import ibis
import pyarrow as pa
import pytest

from pivot_engine import create_tanstack_adapter
from pivot_engine.core.identity import CanonicalPathCodec
from pivot_engine.diff.snapshot_provider import SnapshotProvider
from pivot_engine.live.view import SharedLiveQuery
from pivot_engine.streaming.subscription_broker import SubscriptionBroker

from .test_live_cadence import ADA, Stream

STATE = {"rowFields": ["g"], "colFields": [], "valConfigs": [{"field": "v", "agg": "sum"}]}


async def until(condition, seconds: float = 20.0) -> None:
    deadline = time.monotonic() + seconds
    while not condition():
        assert time.monotonic() < deadline, "it did not happen"
        await asyncio.sleep(0.005)


class Held:
    """A method that waits, like a database that takes long, until the test lets it go on."""

    def __init__(self, monkeypatch, owner, name: str) -> None:
        method, self.entered, self.leave = getattr(owner, name), threading.Event(), threading.Event()

        def waits(*args, **options):
            self.entered.set()
            self.leave.wait(20)
            return method(*args, **options)

        monkeypatch.setattr(owner, name, waits)


async def ask(stream: Stream, action: str, **payload) -> httpx.Response:
    async with httpx.AsyncClient(transport=httpx.ASGITransport(stream.app), base_url="http://test") as client:
        return await client.post("/v1/runtime/subscription", json={
            "table": "t", "action": action, "payload": {"startRow": 0, "endRow": 10, **payload}, "state": STATE})


@pytest.mark.parametrize("work", ["stream", "subscribe", "capture_baseline", "freeze"])
def test_other_requests_are_answered_while_the_database_reads(monkeypatch, work):
    async def run():
        async with Stream({}) as stream:
            if work in ("stream", "subscribe"):
                held = Held(monkeypatch, SharedLiveQuery, "_state_of")
                stream.gateway.subscription_service.broker.close()  # so that the view is read again
            else:
                held = Held(monkeypatch, SnapshotProvider, "capture_snapshot")

            async def works():
                if work != "stream":
                    return await ask(stream, work, subscriptionId=stream.id)
                async with Stream({}, stream.adapter) as other:
                    return other.frames[0][1]

            task = asyncio.create_task(works())
            await until(held.entered.is_set)
            answer = await ask(stream, "list_baselines")
            assert answer.status_code == 200 and not task.done(), "it is answered meanwhile"
            held.leave.set()
            done = await task
            assert done["type"] == "SNAPSHOT" if work == "stream" else done.status_code == 200, done

    asyncio.run(run())


def test_a_stream_asks_for_nothing_while_nothing_happens_and_is_told_at_once(monkeypatch):
    polls, poll = [], SubscriptionBroker.poll_updates
    monkeypatch.setattr(SubscriptionBroker, "poll_updates",
                        lambda self, *args, **options: polls.append(options) or poll(self, *args, **options))

    async def run():
        async with Stream({"cadenceMs": 25}) as stream:
            await asyncio.sleep(0.5)
            del polls[:]
            started = time.monotonic()
            await asyncio.sleep(3)
            idle, delays = len(polls) / (time.monotonic() - started), []
            for value in range(1, 21):
                known, pushed = len(stream.frames), time.monotonic()
                stream.adapter.push_stream_changes(
                    "t", [{"id": 1, "v": float(value)}], mode="update", key_fields=["id"])
                await until(lambda: any(frame["type"] == "PATCH" for _, frame in stream.frames[known:]))
                delays.append(next(at for at, frame in stream.frames[known:] if frame["type"] == "PATCH") - pushed)
                await asyncio.sleep(0.05)
            return idle, sorted(delays), stream.frames[-1][1]

    idle, delays, last = asyncio.run(run())
    print("measured ", [round(delay * 1000) for delay in delays], "ms after a push")
    assert idle < 1.4, "about once in a second"
    assert delays[10] < 0.4, delays
    assert last["cellPatches"][0]["value"] == 20 and all(options == {"wait": False} for options in polls)


def test_the_stream_of_a_viewer_who_lost_their_right_ends():
    async def run():
        async with Stream({}) as stream:
            stream.user.role = "nobody"
            await until(lambda: stream.frames[-1][1]["type"] == "AUTH_REVOKED")
            await asyncio.wait_for(stream._task, 20)
            assert stream.gateway.subscription_service.broker.get_subscription(stream.id) is None

    asyncio.run(run())


def test_the_viewers_of_an_adapter_that_the_host_does_not_use_any_more_are_told():
    async def run():
        async with Stream({}) as stream:
            earlier, stream.adapter = stream.adapter, create_tanstack_adapter(f":memory:{uuid.uuid4().hex}")
            stream.adapter.controller.load_data_from_arrow("t", pa.table({"id": [1], "g": ["a"], "v": [7.0]}))
            answer = await ask(stream, "subscribe")
            assert answer.json()["grandTotal"]["v_sum"] == 7
            await until(lambda: stream.frames[-1][1]["type"] == "INVALIDATE")
            assert earlier.get_streaming_stack()["coordinator"].active_live_query_count() == 0

    asyncio.run(run())


@pytest.mark.parametrize("others", [0, 1])
def test_a_stream_that_ends_leaves_nothing_behind(others):
    """Its view is closed, unless somebody else looks at it."""
    async def run():
        async with Stream({}) as stream:
            broker = stream.gateway.subscription_service.broker
            query = broker.get_subscription(stream.id).live_query
            for _ in range(others):
                assert (await ask(stream, "subscribe")).status_code == 200
            await until(lambda: query._listeners)
            stream.closed = True
            await until(lambda: len(broker._subscriptions) == others)
            assert not query._listeners and query.ref_count == others and query.closed == (not others)

    asyncio.run(run())


@pytest.mark.parametrize("compared", [False, True])
def test_a_stream_shows_the_rows_of_its_viewer_only(compared):
    async def run():
        adapter = create_tanstack_adapter(f":memory:{uuid.uuid4().hex}")
        adapter.controller.load_data_from_arrow("t", pa.table({"id": [1, 2], "g": ["own", "other"], "v": [1.0, 2.0]}))
        stream = Stream({}, adapter, {"mode": "claims", "claims": {"group": "g"}})
        stream.user = ADA.model_copy(update={"attributes": {"group": "own"}})
        async with stream:
            if compared:
                stream.control("set_baseline", baselineId=stream.control("capture_baseline")["snapshot"]["snapshotId"])
            for value in (5.0, 6.0):
                known = len(stream.frames)
                adapter.get_streaming_stack()["comparison_service"]._baselines.clear()  # the copy is read again
                adapter.push_stream_changes(
                    "t", [{"id": 1, "v": value}, {"id": 2, "v": value}], mode="update", key_fields=["id"])
                await until(lambda: any(frame["type"] == "PATCH" for _, frame in stream.frames[known:]))
            return [frame for _, frame in stream.frames]

    frames = asyncio.run(run())
    assert {frame["type"] for frame in frames} <= {"SNAPSHOT", "PATCH", "HEARTBEAT"}
    assert [frame["cellPatches"][0]["value"] for frame in frames if frame["type"] == "PATCH"] == [5.0, 6.0]
    assert "own" in str(frames) and "other" not in str(frames)


def test_a_stream_says_that_its_table_was_looked_at_again():
    """The screen counts how old it is, and would show an age that is too great."""
    async def run():
        async with Stream({}) as stream:
            stream.adapter.configure_live("t", mode="refresh", refresh_interval=0.3, max_staleness=30)
            await until(lambda: stream.frames[-1][1].get("mode") == "consistent_refresh")
            shown, started = [], time.monotonic()
            while time.monotonic() < started + 6:
                at, frame = stream.frames[-1]
                shown.append(time.monotonic() - at + frame["freshness"]["ageMs"] / 1000)
                await asyncio.sleep(0.02)
            assert {frame["type"] for _, frame in stream.frames[-3:]} == {"HEARTBEAT"}
            return max(shown)

    assert asyncio.run(run()) < 4


def test_a_stream_says_when_the_rows_on_the_screen_are_not_the_right_ones_any_more():
    """Also if none of them changed. The screen reads its rows again, and says which ones it has then."""
    async def run():
        adapter = create_tanstack_adapter(f":memory:{uuid.uuid4().hex}")
        adapter.controller.load_data_from_arrow("t", pa.table({"id": [1, 2, 3], "g": [*"abc"], "v": [3.0, 2.0, 1.0]}))
        first, last = (CanonicalPathCodec.encode([group]) for group in "ac")
        rows = {"startRow": 0, "endRow": 0, "rowKeys": [first], "rowCount": 4, "sortMode": "live_sort"}
        async with Stream(rows, adapter, sorting=[{"id": "v_sum", "desc": True}]) as stream:
            assert stream.frames[0][1]["rowsCurrent"]
            adapter.push_stream_changes("t", [{"id": 3, "v": 1.0}], mode="update", key_fields=["id"])  # as it was
            await until(lambda: stream.frames[-1][1]["freshness"]["state"] == "live")
            await asyncio.sleep(0.3)
            known, pushed = len(stream.frames), time.monotonic()
            adapter.push_stream_changes(
                "t", [{"id": 2, "v": -1.5}, {"id": 3, "v": 4.5}], mode="update", key_fields=["id"])
            await until(lambda: not stream.frames[-1][1]["rowsCurrent"])
            at, told = stream.frames[-1]
            read = time.monotonic()
            stream.control("modify_viewport", **{
                **rows, "rowKeys": [last], "rowsRevision": told["changedRevision"], "rowsTogether": True})
            await until(lambda: stream.frames[-1][1]["rowsCurrent"])
            return at - pushed, stream.frames[-1][0] - read, {frame["type"] for _, frame in stream.frames[known:]}

    delay, later, kinds = asyncio.run(run())
    assert delay < 0.9 and later < 3 and kinds == {"HEARTBEAT"}, (delay, later, kinds)


def test_why_a_stream_ends_is_its_last_word():
    async def run():
        async with Stream({}) as stream:
            assert stream.control("freeze")["pauseMode"] == "freeze_snapshot"
            copies = stream.adapter.get_streaming_stack()["snapshot_provider"]
            for entry in copies._entries.values():
                entry.descriptor = replace(entry.descriptor, expires_at=0.0)
            await until(lambda: stream.frames[-1][1]["type"] == "ERROR")
            await asyncio.wait_for(stream._task, 20)
            return stream.frames[-1][1]

    frame = asyncio.run(run())
    assert frame["code"] == "snapshot_expired" and frame["message"]


def test_a_stream_whose_loop_is_gone_holds_no_write_up():
    stream, loop = Stream({}), asyncio.new_event_loop()
    loop.run_until_complete(stream.__aenter__())
    query = stream.gateway.subscription_service.broker.get_subscription(stream.id).live_query
    loop.run_until_complete(until(lambda: query._listeners))
    stream._task._log_destroy_pending = False
    loop.close()
    assert query._listeners
    stream.adapter.push_stream_changes("t", [{"id": 1, "v": 5.0}], mode="update", key_fields=["id"])
    query.advance()
    assert query.materialize_hierarchy_rows()[1]["v_sum"] == 5
    stream.gateway.subscription_service.close()
    stream.adapter.controller.close()


@pytest.mark.parametrize("path", [None, "file"])
def test_a_sqlite_database_is_read_where_it_can_be(tmp_path, path):
    """One in memory works only in the thread that opened it, which is the one of the event loop here."""
    con = ibis.sqlite.connect(tmp_path / "t.db" if path else None)
    con.con.execute("CREATE TABLE t (id INTEGER, g TEXT, v REAL)")
    con.con.execute("INSERT INTO t VALUES (1, 'a', 3)")
    con.con.commit()
    adapter = create_tanstack_adapter(f":memory:{uuid.uuid4().hex}")
    adapter.controller.register_ibis_table("t", con.table("t"))
    adapter.configure_live("t", refresh_interval=0.1, max_staleness=1)

    async def run():
        async with Stream({}, adapter) as stream:
            assert stream.frames[0][1]["grandTotal"]["v_sum"] == 3
            answer = await ask(stream, "subscribe")
            assert answer.json()["grandTotal"]["v_sum"] == 3
            writer = sqlite3.connect(tmp_path / "t.db") if path else con.con
            writer.execute("UPDATE t SET v = 8")
            writer.commit()
            if path:
                writer.close()
            await until(lambda: any(frame["type"] == "PATCH" for _, frame in stream.frames))
            return stream.frames[-1][1]

    frame = asyncio.run(run())
    assert frame["type"] == "HEARTBEAT" or frame["grandTotalPatch"]["v_sum"]["value"] == 8
