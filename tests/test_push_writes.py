"""What ``push_stream_changes`` writes to a DuckDB table, and what it tells the live views about it."""

from __future__ import annotations

from collections import Counter
from datetime import date
from decimal import Decimal
import random
import uuid

import pytest

from pivot_engine import create_tanstack_adapter
from pivot_engine.live import push as push_module
from pivot_engine.live.tally import checksums
from pivot_engine.streaming.subscription_broker import ViewportWindow
from pivot_engine.streaming.versioned_source_adapter import SourceMutationError
from pivot_engine.types.pivot_spec import Measure, PivotSpec

from .live_support import caught_up


@pytest.fixture
def adapter():
    made = create_tanstack_adapter(f":memory:{uuid.uuid4().hex}")
    yield made
    made.controller.close()


def sql(adapter, statement):
    return adapter.controller.con.con.cursor().execute(statement).fetchall()


class Screen:
    """An open live pivot of ``t`` by desk, and the same view as SQL gives it."""

    def __init__(self, adapter):
        self.adapter, self.broker = adapter, adapter.get_streaming_stack()["broker"]
        spec = PivotSpec(table="t", rows=["desk"], measures=[Measure("pnl", "sum", "pnl_sum"), Measure("pnl", "count", "n")])
        self.viewer, _ = self.broker.subscribe(spec=spec, viewport=ViewportWindow(0, 100))
        self.rests = {}  # the checksum of the table without the pushes, for each tally that was open once

    def measure(self):
        """Without the pushes, nothing changes in the table."""
        log = self.adapter.get_streaming_stack()["source_adapter"].log_of("t")
        assert log.tallies, "every push says what it changes"
        for tally in log.tallies:
            measured, = checksums(self.adapter.controller.con.con.cursor(), log.table.sql, [tally.columns])
            rest = measured.without(tally.added)
            assert self.rests.setdefault(tally, rest) == rest

    def check(self):
        self.measure()
        caught_up(self.viewer.live_query)
        self.broker.poll_updates(self.viewer.subscription_id, ack_seq=self.viewer.event_seq)
        total = self.viewer.last_emitted_grand_total
        shown = {row["desk"]: (row["pnl_sum"], row["n"]) for row in self.viewer.last_emitted_rows}
        shown["TOTAL"] = total["pnl_sum"], total["n"]
        expected = {desk: (pnl, n) for desk, pnl, n in sql(self.adapter, "SELECT desk, sum(pnl), count(pnl) FROM t GROUP BY 1")}
        expected["TOTAL"], = sql(self.adapter, "SELECT sum(pnl), count(pnl) FROM t")
        assert shown == expected


def push(adapter, rows, mode, keys):
    return adapter.push_stream_changes("t", rows, mode=mode, key_fields=keys)


# --------------------------------------------------------------------- the rows that are written

DESKS = ["x", "X", "y", None]
SENT_AS = {  # a value as it can be sent, and as the table returns it
    "pnl": [(None, None), (Decimal("1.10"), Decimal("1.10")), ("2.005", Decimal("2.01")), (3, Decimal("3.00")), (0.1, Decimal("0.10"))],
    "day": [(None, None), ("2026-01-05", date(2026, 1, 5)), (date(2025, 12, 31), date(2025, 12, 31))],
}


def _random_row(pick, *, whole):
    """``(as it is sent, as it is stored)``. A row can leave out any column but its key."""
    sent = {"book": pick.choice(["a", "b", None]), "id": pick.choice([1, 2, 3, None])}
    stored = dict(sent)
    for name in ("desk", "pnl", "day"):
        if whole or pick.random() < 0.6:
            sent[name], stored[name] = (value := pick.choice(DESKS), value) if name == "desk" else pick.choice(SENT_AS[name])
    return sent, stored


def _expected(held, pushed, mode, keys):
    """The rows of the table after a push, by the definition of each mode."""
    whole = [{name: row.get(name) for name in ("book", "id", "desk", "pnl", "day")} for row in pushed]
    if mode == "insert":
        return held + whole
    if mode == "replace":
        return whole
    last = {tuple(row.get(key) for key in keys): row for row in pushed}
    found, after = set(), []
    for row in held:
        key = tuple(row[name] for name in keys)
        if key not in last or key == (None,):  # NULL alone finds no row
            after.append(row)
            continue
        found.add(key)
        if mode != "delete":
            after.append({**row, **last[key]})
    if mode == "upsert":
        after += [{name: row.get(name) for name in whole[0]} for key, row in last.items() if key not in found]
    return after


@pytest.mark.parametrize("seed", range(12))
def test_a_push_writes_the_rows_of_its_mode_and_tells_the_views(adapter, seed):
    pick = random.Random(seed)
    sql(adapter, "CREATE TABLE t (book VARCHAR, id INTEGER, desk VARCHAR, pnl DECIMAL(12, 2), day DATE)")
    held, screen = [], None

    def counted(images):
        return Counter(tuple(row[name] for name in ("book", "id", "desk", "pnl", "day")) for row in images)

    for _ in range(40):
        mode = pick.choice(["insert", "upsert", "upsert", "update", "delete", "replace"])
        keys = pick.choice([["id"], ["book", "id"]])
        rows = [_random_row(pick, whole=mode in ("insert", "replace")) for _ in range(pick.randint(1, 5))]
        before = held
        batch = push(adapter, [sent for sent, _ in rows], mode, keys)
        held = _expected(held, [stored for _, stored in rows], mode, keys)
        assert Counter(sql(adapter, "SELECT * FROM t")) == counted(held)
        assert counted(before) + counted(batch.new_rows) == counted(held) + counted(batch.old_rows)
        if screen is None:
            screen = Screen(adapter)
        screen.check()
    assert len(screen.rests) == 1


def test_a_column_that_is_not_sent_keeps_its_value(adapter):
    sql(adapter, "CREATE TABLE t AS SELECT 1 AS id, 'x' AS desk, 1.5 AS pnl, 'first' AS note")
    for mode in ("update", "upsert"):
        push(adapter, [{"id": 1, "pnl": 2.5}], mode, ["id"])
        assert sql(adapter, "SELECT desk, note FROM t") == [("x", "first")]


# --------------------------------------------------------------------- the rows of a key


@pytest.mark.parametrize("mode", ["update", "upsert", "delete"])
def test_every_row_of_a_key_is_written(adapter, mode):
    sql(adapter, "CREATE TABLE t (book VARCHAR, desk VARCHAR, pnl DOUBLE)")
    sql(adapter, "INSERT INTO t VALUES ('A', 'x', 1), ('A', 'y', 10), ('B', 'z', 100)")
    screen = Screen(adapter)
    push(adapter, [{"book": "A"} if mode == "delete" else {"book": "A", "pnl": 5.0}], mode, ["book"])
    assert sql(adapter, "SELECT sum(pnl) FROM t") == [(100,) if mode == "delete" else (110,)]
    screen.check()


@pytest.mark.parametrize("constraint", ["", "PRIMARY KEY"])
def test_keys_that_differ_by_letter_case_are_two_keys(adapter, constraint):
    """Also in a column whose collation calls them equal."""
    sql(adapter, f"CREATE TABLE t (code VARCHAR COLLATE NOCASE {constraint}, desk VARCHAR, pnl DOUBLE)")
    sql(adapter, "INSERT INTO t VALUES ('a', 'x', 1), ('A', 'x', 2), ('b', 'x', 4)")
    screen = Screen(adapter)
    push(adapter, [{"code": "a", "pnl": 10.0}, {"code": "A", "pnl": 20.0}], "update", ["code"])
    screen.check()
    push(adapter, [{"code": "B", "desk": "y", "pnl": 40.0}], "upsert", ["code"])
    screen.check()
    push(adapter, [{"code": "a"}], "delete", ["code"])
    screen.check()
    assert sorted(sql(adapter, "SELECT code, pnl FROM t")) == [("A", 20.0), ("B", 40.0), ("b", 4.0)]


def test_a_missing_part_of_a_key_is_null(adapter):
    sql(adapter, "CREATE TABLE t (book VARCHAR, id INTEGER, desk VARCHAR, pnl DOUBLE)")
    sql(adapter, "INSERT INTO t VALUES ('p', NULL, 'x', 1), ('p', 1, 'x', 2), (NULL, NULL, 'y', 4)")
    screen = Screen(adapter)
    push(adapter, [{"book": "p", "pnl": 10.0}], "upsert", ["book", "id"])
    screen.check()
    push(adapter, [{"book": None, "pnl": 5.0, "desk": "z"}], "upsert", ["book"])
    screen.check()
    assert sorted(pnl for pnl, in sql(adapter, "SELECT pnl FROM t")) == [2.0, 4.0, 5.0, 10.0]


# --------------------------------------------------------------------- types


def test_a_table_with_times_in_a_zone_can_be_pushed_to(adapter):
    sql(adapter, "CREATE TABLE t (id INTEGER PRIMARY KEY, desk VARCHAR, pnl DOUBLE, moment TIMESTAMPTZ)")
    sql(adapter, "INSERT INTO t VALUES (1, 'x', 1, '2026-01-05 09:00:00+01'), (2, 'x', 2, 'infinity'), (3, 'y', 4, NULL)")
    screen = Screen(adapter)
    push(adapter, [{"id": 1, "pnl": 5.0}, {"id": 2, "pnl": 6.0}], "update", ["id"])
    screen.check()
    push(adapter, [{"id": 4, "desk": "y", "pnl": 1.0, "moment": "2026-02-01 10:00:00+00"}], "upsert", ["id"])
    screen.check()
    assert sql(adapter, "SELECT id FROM t WHERE moment = TIMESTAMPTZ '2026-02-01 11:00:00+01' OR moment = 'infinity' ORDER BY 1") == [(2,), (4,)]


def test_a_list_can_be_written_again_and_again(adapter):
    sql(adapter, "CREATE TABLE t (id INTEGER PRIMARY KEY, desk VARCHAR, pnl DOUBLE, tags VARCHAR[])")
    screen = Screen(adapter)
    for step in range(4):
        push(adapter, [{"id": key, "desk": "x", "pnl": float(step), "tags": [str(step)]} for key in (1, 2)], "upsert", ["id"])
        screen.check()
    assert sql(adapter, "SELECT DISTINCT tags FROM t") == [(["3"],)]


# --------------------------------------------------------------------- size and errors


@pytest.mark.parametrize("mode", ["insert", "replace"])
def test_views_are_read_again_after_a_push_of_very_many_rows(adapter, monkeypatch, mode):
    monkeypatch.setattr(push_module, "_MAX_TRANSITIONS", 10)
    sql(adapter, "CREATE TABLE t AS SELECT range AS id, 'x' AS desk, 1.0 AS pnl FROM range(8)")
    screen = Screen(adapter)
    batch = push(adapter, [{"id": key, "desk": "y", "pnl": 2.0} for key in range(100, 120)], mode, ["id"])
    assert not batch.row_deltas_complete
    assert batch.transitions == ()
    screen.check()


def test_rows_beyond_one_statement(adapter):
    sql(adapter, "CREATE TABLE t (id INTEGER PRIMARY KEY, desk VARCHAR, pnl DOUBLE)")
    screen = Screen(adapter)
    rows = [{"id": key, "desk": "xy"[key % 2], "pnl": float(key)} for key in range(5_000)]
    for mode, sent in (("upsert", rows), ("update", [{**row, "pnl": 1.0} for row in rows]), ("delete", rows[::2])):
        push(adapter, sent, mode, ["id"])
        screen.check()
    assert sql(adapter, "SELECT count(*), sum(pnl) FROM t") == [(2_500, 2_500.0)]


@pytest.mark.parametrize(("rows", "mode", "keys", "message"), [
    ([{"id": 1, "nothing": 1}], "upsert", ["id"], "Unknown column 'nothing'"),
    ([[1, "x"]], "insert", None, "must be mappings"),
    ([{"id": 1}], "merge", ["id"], "Unsupported stream mutation mode"),
    ([{"id": 1}], "update", ["key"], "not in table allow-list"),
    ([{"id": 2, "pnl": "much"}], "upsert", ["id"], "much"),
    ([{"id": 2, "pnl": 1.0}, {"id": 1, "pnl": None}], "upsert", ["id"], "NOT NULL"),
])
def test_a_push_that_cannot_be_written_changes_nothing(adapter, rows, mode, keys, message):
    sql(adapter, "CREATE TABLE t (id INTEGER PRIMARY KEY, desk VARCHAR, pnl DOUBLE NOT NULL)")
    sql(adapter, "INSERT INTO t VALUES (1, 'x', 1)")
    screen = Screen(adapter)
    with pytest.raises(SourceMutationError, match=message):
        push(adapter, rows, mode, keys)
    assert sql(adapter, "SELECT * FROM t") == [(1, "x", 1.0)]
    screen.check()
    push(adapter, [{"id": 1, "pnl": 2.0}], "update", ["id"])
    screen.check()
