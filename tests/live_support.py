"""What the tests of live views share."""

from __future__ import annotations

from decimal import Decimal
import os
import sqlite3
import time
import uuid
from typing import Collection, Sequence
from urllib.parse import urlencode, urlsplit

import ibis
import pytest

from pivot_engine import create_tanstack_adapter
from pivot_engine.streaming.exact_measure_engine import decode_wire_value
from pivot_engine.streaming.subscription_broker import ViewportWindow
from pivot_engine.types.pivot_spec import Measure, PivotSpec


def until(condition, seconds: float = 20.0) -> None:
    deadline = time.monotonic() + seconds
    while not condition():
        assert time.monotonic() < deadline, "it did not happen"
        time.sleep(0.002)


def caught_up(query, seconds: float = 20.0):
    """The live view, once it has every change of its table and of its settings. A poll waits only for a moment, and a
    busy machine can need more."""
    deadline = time.monotonic() + seconds
    query.advance()
    while query._has_new_settings or query.behind and query.stopped is None:
        query.refresh_deferred()
        assert time.monotonic() < deadline, "the view was not read again"
        time.sleep(0.002)
    return query


def settled(query, seconds: float = 20.0):
    """The live view, once each of its figures is at its newest state."""
    deadline = time.monotonic() + seconds
    while caught_up(query).syncing:
        query.refresh_deferred()
        assert time.monotonic() < deadline, "the view is still syncing"
        time.sleep(0.002)
    return query


def around_next_read(monkeypatch, query, *, before=None, after=None, of: str = "_read_beside") -> None:
    """Run ``before`` and ``after`` around the next background read of a live view: a change made then is one that the
    read has, or has not. ``of``: the figures that are read beside the others, or the ``_read_whole`` view."""
    read, waiting = getattr(query, of), [True]

    def reading(*given):
        first = bool(waiting) and waiting.pop()
        if first and before is not None:
            before()
        found = read(*given)
        if first and after is not None:
            after()
        return found

    monkeypatch.setattr(query, of, reading)


def postgres_uri(**settings: str) -> str:
    """The server that the tests may use, with more settings for the connection."""
    uri = os.environ.get("PIVOT_TEST_POSTGRES_URI")
    if not uri:
        pytest.skip("PIVOT_TEST_POSTGRES_URI is not set")
    return uri + ("?" + urlencode(settings) if settings else "")


def needs_logical_wal(connection) -> None:
    """Skip a test of the change stream if the server writes no log for one."""
    if connection.execute("SHOW wal_level").fetchone()[0] != "logical":
        pytest.skip("the server needs wal_level = logical")


class Elsewhere:
    """A table that is written past the engine, and one live view of it. The adapter gets a connection that the test
    opened, or ("postgres by uri") opens it itself."""

    def __init__(self, kind: str, folder, uri: str = "") -> None:
        self.kind, self.name = kind, f"trades_{uuid.uuid4().hex[:12]}"
        self.adapter = None
        if kind.startswith("postgres"):
            uri = uri or postgres_uri()
            writer = pytest.importorskip("psycopg").connect(postgres_uri(), autocommit=True)
            if kind == "postgres by uri":
                self.adapter = create_tanstack_adapter(uri)
                self.con = self.adapter.controller.con
            else:
                self.con = ibis.connect(uri)
        else:
            path = folder / "trades.db" if kind == "sqlite" else None
            self.con = ibis.sqlite.connect(path)
            writer = sqlite3.connect(path, isolation_level=None) if path else self.con.con
        self.writer = writer
        self.write(f"CREATE TABLE {self.name} (id INTEGER, desk TEXT, pnl INTEGER)")
        for key, name in enumerate(["A", "A", "a", "B", None]):
            self.write(f"INSERT INTO {self.name} VALUES ({key}, {'NULL' if name is None else repr(name)}, {key + 1})")
        self.adapter = self.adapter or create_tanstack_adapter(f":memory:{uuid.uuid4().hex}")
        self.adapter.controller.register_ibis_table("t", self.con.table(self.name))
        self.broker = self.adapter.get_streaming_stack()["broker"]

    def write(self, sql: str) -> None:
        self.writer.execute(sql)
        if self.kind == "sqlite in memory":
            self.writer.commit()

    def rows(self, sql: str) -> list:
        return self.writer.execute(sql).fetchall()

    def open(self, table: str = "t"):
        measures = [Measure("pnl", agg, agg) for agg in ("sum", "count", "max")]
        spec = PivotSpec(table=table, rows=["desk"], measures=measures)
        self.viewer, _ = self.broker.subscribe(spec=spec, viewport=ViewportWindow(0, 50))
        return self.viewer.live_query

    def poll(self) -> dict:
        return self.broker.poll_updates(self.viewer.subscription_id, ack_seq=self.viewer.event_seq)

    def shown(self) -> list:
        rows = [*self.viewer.last_emitted_rows, {**self.viewer.last_emitted_grand_total, "desk": "TOTAL"}]
        return sorted((str(row["desk"]), row["sum"], row["count"], row["max"]) for row in rows)

    def expected(self) -> list:
        figures = "CAST(sum(pnl) AS INTEGER), count(pnl), max(pnl)"
        rows = self.rows(f"SELECT desk, {figures} FROM {self.name} GROUP BY desk")
        rows.append(("TOTAL", *self.rows(f"SELECT {figures} FROM {self.name}")[0]))
        return sorted((str(row[0]), *row[1:]) for row in rows)

    def close(self) -> None:
        self.adapter.controller.close()
        if self.kind.startswith("postgres"):
            self.write(f"DROP TABLE {self.name}")
        if self.kind != "sqlite in memory":
            self.writer.close()
        self.con.disconnect()


class Published:
    """A PostgreSQL database of its own, whose tables can have a change stream, and adapters that open it themselves.

    A table has the columns ``id``, ``desk`` and ``pnl``. :meth:`add` gives each desk the values 1, 2, 3 and so on, one
    commit for each, so its sum tells whether any of them is missing or counted twice.
    """

    def __init__(self, options: str = "") -> None:
        """``options``: of the database, such as its locale."""
        self._connect = pytest.importorskip("psycopg").connect
        self.name = f"pivot_{uuid.uuid4().hex[:12]}"
        self.server = self._connect(postgres_uri(), autocommit=True)
        needs_logical_wal(self.server)
        self.server.execute(f"CREATE DATABASE {self.name} {options}")
        self.uri = urlsplit(postgres_uri())._replace(path=f"/{self.name}").geturl()
        self.sql, self.adapters = self.connect(), []

    def connect(self, uri: str = ""):
        """Another program. What it commits is in the log of the server at once."""
        other = self._connect(uri or self.uri, autocommit=True)
        other.execute("SET synchronous_commit = on")
        return other

    def adapter(self, uri: str = "", **settings):
        adapter = create_tanstack_adapter(uri or self.uri)
        self.adapters.append(adapter)
        for table, chosen in settings.items():
            adapter.configure_live(table, **{"refresh_interval": 0.2, "max_staleness": 5, **chosen})
        return adapter

    def make(self, *tables: str, publication: str = "pivot_live", columns: str = "") -> None:
        for table in tables:
            self.sql.execute(f"CREATE TABLE {table} (id integer, desk text, pnl integer{columns})")
            self.sql.execute(f"ALTER TABLE {table} REPLICA IDENTITY FULL")
        if publication:
            self.sql.execute(f"CREATE PUBLICATION {publication} FOR TABLE {', '.join(tables)}")

    def add(self, table: str, count: int = 1, desk: str = "A", sql=None) -> None:
        sql = sql or self.sql
        for _ in range(count):
            sql.execute(f"INSERT INTO {table} SELECT count(*) + 1, %s, count(*) + 1 FROM {table} WHERE desk = %s",
                        (desk, desk))

    def slots(self) -> int:
        """How many replication slots the adapters have here."""
        return self.server.execute(
            "SELECT count(*) FROM pg_replication_slots WHERE database = %s", (self.name,)).fetchone()[0]

    def end_streams(self) -> int:
        """Close every connection that sends changes from here."""
        return len(self.server.execute(
            "SELECT pg_terminate_backend(active_pid) FROM pg_replication_slots WHERE database = %s AND active",
            (self.name,)).fetchall())

    def close(self) -> None:
        try:
            for adapter in self.adapters:
                adapter.controller.close()
            until(lambda: not self.slots())  # none is left behind
        finally:
            self.sql.close()
            self.server.execute(f"DROP DATABASE {self.name} WITH (FORCE)")
            self.server.close()


class Watcher:
    """Someone who looks at the desks of a table that is written with :meth:`Published.add`."""

    def __init__(self, adapter, table: str, *more: Measure) -> None:
        self.broker, self.table = adapter.get_streaming_stack()["broker"], table
        self.spec = PivotSpec(
            table=table, rows=["desk"], measures=[Measure("id", "count", "rows"), Measure("pnl", "sum", "sum"), *more])
        self.viewer, frame = self.broker.subscribe(spec=self.spec, viewport=ViewportWindow(0, 50))
        self.query, self.frames = self.viewer.live_query, []
        self._take(frame)

    def _take(self, frame: dict) -> None:
        self.frame = frame
        self.frames.append((time.monotonic(), frame["mode"], frame["freshness"]["state"], self.count))
        for row in self.viewer.last_emitted_rows:
            count = row["rows"] or 0
            assert (row["sum"] or 0) == count * (count + 1) // 2, (self.table, row, frame)

    @property
    def shown(self) -> dict:
        """How many rows each desk has on the screen."""
        return {row["desk"]: row["rows"] for row in self.viewer.last_emitted_rows}

    @property
    def count(self) -> int:
        return (self.viewer.last_emitted_grand_total or {}).get("rows") or 0

    @property
    def is_exact(self) -> bool:
        return self.frame["mode"] == "exact_incremental" and self.frame["freshness"]["state"] == "live"

    @property
    def reasons(self) -> list:
        """Why it is shown as it is."""
        return [reason.code for reason in self.query.decision.reasons]

    def look(self) -> "Watcher":
        self._take(self.broker.poll_updates(self.viewer.subscription_id, ack_seq=self.viewer.event_seq))
        return self

    def until(self, condition, seconds: float = 20.0) -> "Watcher":
        """Look until ``condition(self)`` holds."""
        deadline = time.monotonic() + seconds
        while not condition(self.look()):
            assert time.monotonic() < deadline, (self.frames[-1], self.reasons, self.frame.get("message"))
            time.sleep(0.002)
        return self

    def until_exact(self, count: int, seconds: float = 20.0) -> "Watcher":
        return self.until(lambda self: self.is_exact and self.count == count, seconds)

    def leave(self) -> None:
        self.broker.unsubscribe(self.viewer.subscription_id)


def _is_same(live, table) -> bool:
    """The table writes a decimal as a number."""
    return live == table or isinstance(live, Decimal) and table is not None and float(live) == float(table)


class Browser:
    """A screen with room for the rows ``start`` to ``stop``. It has them from the table itself, and reads them again
    when it is told that there are others. In between, the live frames change the figures of the rows that they have.
    It does not say which rows it shows.

    ``desk`` is a ``test_live_recomputed_measures.Desk``. Rows go by their key: NULL and an empty text have the same
    path.
    """

    def __init__(self, desk, user, state: dict, start: int, stop: int, mode: str = "in_place") -> None:
        self.desk, self.user, self.state = desk, user, state
        self.scope = desk.authorizer.authorize(principal=user, table="trades", operation="read")
        self.window = {"startRow": start, "endRow": stop, "sortMode": mode}
        self.live, self.syncing = {}, set()  # what the frames said last of each row that they have
        self.seen = (0, 0)
        self.frame = self.send("subscribe", self.window)
        self.id = self.frame["subscriptionId"]
        self._take(self.frame)
        self.read()

    def send(self, action: str, payload: dict) -> dict:
        return self.desk.command(self.user, self.state, action, payload, self.scope)

    def rows_of_the_table(self, start: int, stop: int) -> dict:
        """What the table answers now, by the key of the row. The grand total is its last one."""
        answer = self.desk.answer(self.user, self.state, start, stop, f"{self.user.id} {self.id}")
        return {row["_rowKey"]: row for row in answer["data"]}

    def read(self) -> None:
        """Read the rows of the window again."""
        self.rows = self.rows_of_the_table(self.window["startRow"], self.window["endRow"])

    def look(self) -> dict:
        """Take the next frame, and read the rows again if it says so."""
        self.frame = self.send("poll", {"subscriptionId": self.id, "ackSeq": self.frame.get("seq", 0)})
        if self._take(self.frame):
            self.read()
        return self.frame

    def scroll(self, start: int, stop: int) -> None:
        self.window.update(startRow=start, endRow=stop)
        self.frame = self.send("modify_viewport", {"subscriptionId": self.id, **self.window})
        self._take(self.frame)
        self.read()

    def _take(self, frame: dict) -> bool:
        """The figures of ``frame``. Return whether it tells of other rows, or leaves the figures to the table."""
        assert frame["type"] in {"SNAPSHOT", "PATCH", "HEARTBEAT"}, frame
        before = list(self.live)
        if frame["type"] == "SNAPSHOT":
            rows = [*frame["rows"], *([frame["grandTotal"]] if frame["grandTotal"] else [])]
            self.live = {row["_canonicalPath"]: dict(row) for row in rows}
            self.syncing = {(row["_canonicalPath"], name) for row in rows for name in row.get("_syncing", ())}
        for op in frame.get("rowOps") or ():
            key = op["canonicalPath"]
            if op["op"] == "remove":
                del self.live[key]
            elif op["op"] == "insert":
                self.live[key] = dict(op["rowData"])
                self.syncing |= {(key, name) for name in op["rowData"].get("_syncing", ())}
        patches = [(each["canonicalPath"], each["colId"], each) for each in frame.get("cellPatches") or ()]
        patches += [("[]", name, each) for name, each in (frame.get("grandTotalPatch") or {}).items()]
        for key, name, each in patches:
            self.live[key][name] = each["value"]
            (self.syncing.add if each["syncing"] else self.syncing.discard)((key, name))
        reloads = frame["mode"] == "visible_reload"
        seen, self.seen = self.seen, (
            frame.get("structureRevision", self.seen[0]), frame.get("changedRevision", 0) if reloads else 0)
        return self.seen != seen or bool(frame.get("rowOps")) or list(self.live) != before

    def shown(self) -> dict:
        """The figures on the screen, by the key of the row: those of the frames, or else those of the last read."""
        figures = [each.get("alias") or f"{each['field']}_{each['agg']}" for each in self.state["valConfigs"]]
        return {key: {name: decode_wire_value(self.live.get(key, row).get(name)) for name in figures}
                for key, row in self.rows.items()}

    def wrong(self, *, locked: Collection[str] = ()) -> list:
        """What the screen shows and the table does not say now. If its rows stay where they were seen, the figures
        ``locked`` go by the rows that were above them there."""
        now = self.rows_of_the_table(0, 1000)
        found = [(key, name, "screen", value, "table", now.get(key, {}).get(name))
                 for key, row in self.shown().items() for name, value in row.items() if name not in locked and (
                     key not in now or not _is_same(value, decode_wire_value(now[key].get(name))))]
        there = list(now)[self.window["startRow"]:self.window["endRow"] + 1]
        return found if locked or list(self.rows) == there else [*found, ("rows", list(self.rows), "table", there)]


class Grid(Browser):
    """A screen that says which rows of the table it shows, as the interface of this project does, and reads them again
    when it is told that they are not the right ones any more.

    It gets them from the table in blocks. One that it does not have yet comes with an answer of its own, but all that
    are on the screen are read again together.
    """

    def __init__(self, desk, user, state: dict, start: int, stop: int, mode: str = "in_place", block: int = 4) -> None:
        self.desk, self.user, self.state, self.block = desk, user, state, block
        self.scope = desk.authorizer.authorize(principal=user, table="trades", operation="read")
        self.window = {"startRow": start, "endRow": stop, "sortMode": mode}
        self.live, self.syncing, self.seen, self.frame = {}, set(), (0, 0), {}
        self.blocks = {}  # number: (the answer that it came with, what was known when it was asked for, the rows)
        self.id, self.known, self.count, self.answers = "", None, None, 0
        self._load()
        self._tell("subscribe")
        self.id = self.frame["subscriptionId"]

    @property
    def query(self):
        return self.desk.live.broker.get_subscription(self.id).live_query

    @property
    def rows(self) -> dict:
        """What the table said of the rows on the screen."""
        first = self.on_screen[0] * self.block
        together = [row for number in self.on_screen for row in self.blocks[number][2]]
        return {row["_rowKey"]: row
                for row in together[self.window["startRow"] - first:self.window["endRow"] + 1 - first]}

    @property
    def on_screen(self) -> range:
        """The numbers of the blocks."""
        return range(self.window["startRow"] // self.block, self.window["endRow"] // self.block + 1)

    def _ask(self, numbers: Sequence[int]) -> None:
        """Read these blocks, which are neighbours, with one answer."""
        start, known = numbers[0] * self.block, self.known
        answer = self.desk.answer(self.user, self.state, start, (numbers[-1] + 1) * self.block - 1,
                                  f"{self.user.id} {id(self)}")
        self.answers, self.count = self.answers + 1, answer["rowCount"]
        for number in numbers:
            at = number * self.block - start
            self.blocks[number] = self.answers, known, answer["data"][at:at + self.block]

    def _load(self) -> None:
        for number in self.on_screen:
            if number not in self.blocks:
                self._ask([number])

    def _tell(self, action: str = "modify_viewport") -> None:
        """Say which rows are on the screen, and take the frame that has their figures."""
        shown = [self.blocks[number] for number in self.on_screen]
        known = [each[1] for each in shown]
        self._heed(self.send(action, {
            **self.window, "subscriptionId": self.id, "startRow": self.on_screen[0] * self.block,
            "rowKeys": [row["_rowKey"] for _, _, rows in shown for row in rows], "rowCount": self.count,
            "rowsRevision": None if None in known else min(known),
            "rowsTogether": len({each[0] for each in shown}) == 1,
        }))

    def _heed(self, frame: dict) -> None:
        self._take(frame)
        self.frame, self.known = frame, frame.get("changedRevision", self.known)  # a held view does not tell it

    def read(self) -> None:
        """Read the rows on the screen again, all together."""
        self.blocks = {}
        self._ask(self.on_screen)
        self._tell()

    def look(self) -> dict:
        """Take the next frame, and read the rows again if it says so."""
        self._heed(self.send("poll", {"subscriptionId": self.id, "ackSeq": self.frame["seq"]}))
        if self.frame.get("rowsCurrent") is False:
            self.read()
        return self.frame

    def scroll(self, start: int, stop: int) -> None:
        self.window.update(startRow=start, endRow=stop)
        self._load()
        self._tell()
