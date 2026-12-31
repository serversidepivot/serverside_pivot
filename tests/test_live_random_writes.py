"""Random writes to a table on each database, while several people look at it.

Whatever a screen does not mark as being computed again must be one state that the writer committed: its rows, its
totals and its figures, of what its viewer may see and of nothing else. They are computed here from the rows, without
SQL. More seeds: ``PIVOT_LIVE_SEEDS="100 101 102"``.
"""

from __future__ import annotations

import asyncio
from collections import defaultdict
from decimal import Decimal
import os
import random
import sqlite3
import statistics
import threading
import time
from types import SimpleNamespace
import uuid

import ibis
import pytest

from pivot_engine import create_tanstack_adapter
from pivot_engine.core.authority.scope import scoped_execution
from pivot_engine.live.view import SharedLiveQuery
from pivot_engine.runtime.dataset_authorization import RowSecurityPolicy
from pivot_engine.streaming.exact_measure_engine import decode_wire_value

from .live_support import needs_logical_wal, postgres_uri
from .test_live_recomputed_measures import Desk, View, formula, state, value

SEEDS = [int(seed) for seed in os.environ.get("PIVOT_LIVE_SEEDS", "1 2").split()]
COLUMNS = {"id": "INTEGER", "desk": "TEXT", "book": "TEXT", "quarter": "TEXT", "owner": "TEXT", "pnl": "DECIMAL(18, 2)",
           "size": "INTEGER"}
OWNERS = ["north", "North", "south"]
SECURITY = {"mode": "claims", "claims": {"owners": "owner"}}
TOTAL = "__RowTotal__"
_PATIENCE = 120  # seconds, for every screen to be up to date. SQLite is read by one view at a time


# --------------------------------------------------------------------- the figures, from the rows


def of(rows, column):
    return [row[column] for row in rows if row[column] is not None]


def ratio(above, below):
    return None if above is None or not below else above / below


def total(rows, column="pnl"):
    found = of(rows, column)
    return sum(found) if found else None


def median(rows):
    found = of(rows, "pnl")
    return statistics.median(found) if found else None


# Each one from the rows of its cell, those of its pivot column, and all those of the view.
FIGURES = {
    "pnl_sum": (value("sum"), lambda rows, *_: total(rows)),
    "size_sum": (value("sum", "size"), lambda rows, *_: total(rows, "size")),
    "pnl_count": (value("count"), lambda rows, *_: len(of(rows, "pnl"))),
    "pnl_avg": (value("avg"), lambda rows, *_: ratio(total(rows), len(of(rows, "pnl")))),
    "pnl_min": (value("min"), lambda rows, *_: min(of(rows, "pnl"), default=None)),
    "pnl_max": (value("max"), lambda rows, *_: max(of(rows, "pnl"), default=None)),
    "pnl_median": (value("median"), lambda rows, *_: median(rows)),
    "size_count_distinct": (value("count_distinct", "size"), lambda rows, *_: len(set(of(rows, "size")))),
    "id_count": (value("count", "id", windowFn="percent_of_grand_total"),
                 lambda rows, _, shown: ratio(Decimal(len(rows)), len(shown))),
    "pnl_part": (value("sum", windowFn="percent_of_grand_total", alias="pnl_part"),
                 lambda rows, _, shown: ratio(total(rows), total(shown))),
    "size_part": (value("sum", "size", windowFn="percent_of_col", alias="size_part"),
                  lambda rows, column, _: ratio(total(rows, "size"), total(column, "size"))),
    "median_part": (value("median", windowFn="percent_of_grand_total", alias="median_part"),
                    lambda rows, _, shown: ratio(median(rows), median(shown))),
    "ratio": (formula("pnl / size"), lambda rows, *_: ratio(total(rows), total(rows, "size"))),
}
EXACT = {"pnl_sum", "size_sum", "pnl_count", "pnl_min", "pnl_max", "size_count_distinct"}


def pivot(rows, fields, column, aliases) -> dict:
    """``{path: {column: value}}`` of these rows."""
    cells = defaultdict(lambda: defaultdict(list))
    for row in rows:
        for depth in range(len(fields) + 1):
            members = ["" if row[field] is None else row[field] for field in fields[:depth]]
            path = "|||".join(members) if members else "__grand_total__"
            for key in (f"{row[column]}_", TOTAL) if column else ("",):
                cells[path][key].append(row)
    whole = cells["__grand_total__"] if rows else {}
    return {path: {key + alias: FIGURES[alias][1](found.get(key, []), column_rows, rows)
                   for key, column_rows in whole.items() for alias in aliases} for path, found in cells.items()}


def is_same(shown, expected, exact) -> bool:
    if shown is None or expected is None:
        return shown is expected
    if exact:
        return Decimal(str(shown)) == expected
    return abs(float(shown) - float(expected)) <= 1e-9 * max(1000.0, abs(float(expected)))


# --------------------------------------------------------------------- a table that is written


class Database:
    """A table ``trades`` of the adapter, and one way to write it."""

    def __init__(self, kind: str, folder, rows) -> None:
        self.kind, self.name = kind, f"trades_{uuid.uuid4().hex[:12]}"
        self.adapter, self.mark, number = None, "?", COLUMNS["pnl"]
        if kind == "sqlite":
            con = ibis.sqlite.connect(folder / "trades.db")
            self.sql = sqlite3.connect(folder / "trades.db", isolation_level=None, check_same_thread=False)
            number = "REAL"
        elif kind.startswith("postgres"):
            psycopg, self.mark = pytest.importorskip("psycopg"), "%s"
            self.sql = psycopg.connect(postgres_uri(), autocommit=True)
            if kind != "postgres":
                self.adapter = create_tanstack_adapter(postgres_uri())
            con = ibis.connect(postgres_uri()) if self.adapter is None else self.adapter.controller.con
        else:
            self.adapter = create_tanstack_adapter(f":memory:{uuid.uuid4().hex}")
            con, self.name = self.adapter.controller.con, "trades"
            self.sql = con.con.cursor()
        self.exact = number != "REAL"
        types = {**COLUMNS, "pnl": number}
        self.sql.execute(f"CREATE TABLE {self.name} ({', '.join(' '.join(each) for each in types.items())})")
        if kind == "postgres exact":
            needs_logical_wal(self.sql)
            self.sql.execute(f"ALTER TABLE {self.name} REPLICA IDENTITY FULL")
            self.sql.execute(f"CREATE PUBLICATION {self.name} FOR TABLE {self.name}")
        self.commit([("insert", list(rows.values()))])
        self.has_two_phases = kind.startswith("postgres") and self.sql.execute(
            "SHOW max_prepared_transactions").fetchone() != ("0",)
        self.adapter = self.adapter or create_tanstack_adapter(f":memory:{uuid.uuid4().hex}")
        if self.name != "trades":
            self.con = con
            self.adapter.controller.register_ibis_table("trades", con.table(self.name))
        if kind == "postgres exact":
            self.adapter.configure_live("trades", refresh_interval=0.5, max_staleness=5)
        elif kind != "pushed" and kind != "announced":
            self.adapter.configure_live("trades", mode="refresh", refresh_interval=0.1, max_staleness=2)

    def write(self, changes, rows, pick) -> None:
        """Commit ``changes``, a list of ``(mode, rows)``, together if they come from another program. That can also
        empty the table and fill it with the ``rows`` that it has then."""
        if self.kind.startswith(("sqlite", "postgres")) or self.kind == "announced" and pick.random() < 0.7:
            self.commit(changes if pick.random() < 0.8 else [("fill", rows)], seconds=pick.choice([0, 0, 0.05]))
            if self.kind == "announced" or pick.random() < 0.1:
                self.adapter.notify_changed("trades")
            return
        assert len(changes) == 1
        (mode, rows), = changes
        if mode != "upsert" and pick.random() < 0.2:
            self.edit(mode, rows)
        else:
            self.adapter.push_stream_changes("trades", rows, mode=mode, key_fields=["id"])

    def edit(self, mode, rows) -> None:
        """The same, as one edit of a user who may see every row."""
        rights = SimpleNamespace(attributes={"owners": OWNERS})
        with scoped_execution(RowSecurityPolicy.from_value(SECURITY).grant(table="trades", principal=rights)):
            asyncio.run(self.adapter.controller.apply_row_transaction("trades", {
                {"insert": "add", "delete": "remove"}.get(mode, mode): [
                    {"key_columns": {"id": row["id"]}, "row_data": row,
                     "updates": {name: found for name, found in row.items() if name != "id"}} for row in rows]}))

    def commit(self, changes, end="COMMIT", seconds=0.0) -> None:
        self.sql.execute("BEGIN")
        self.change(self.sql, changes)
        time.sleep(seconds)
        self.sql.execute(end)

    def commit_together(self, first, second, pick, committing) -> None:
        """Two transactions on PostgreSQL that are open at the same time: ``first`` commits before ``second``. Some have
        a part that is undone, some are committed in two phases. ``committing`` is called before each commit."""
        import psycopg

        with psycopg.connect(postgres_uri(), autocommit=True) as other:
            started = [(self.sql, first), (other, second)]
            pick.shuffle(started)
            for sql, changes in started:
                sql.execute("BEGIN")
                self.change(sql, changes[:1])
                if pick.random() < 0.4:
                    sql.execute("SAVEPOINT here")
                    self.change(sql, changes)
                    sql.execute(pick.choice(["ROLLBACK TO here", "ROLLBACK TO here; RELEASE here"]))
                self.change(sql, changes[1:])
            for sql in self.sql, other:
                ends = ["COMMIT"]
                if pick.random() < 0.3 and self.has_two_phases:
                    ends = [f"PREPARE TRANSACTION '{self.name}'", f"COMMIT PREPARED '{self.name}'"]
                for end in ends:
                    if end is ends[-1]:
                        committing()
                    sql.execute(end)

    def change(self, sql, changes) -> None:
        for mode, rows in changes:
            if mode == "fill":
                sql.execute(f"{'DELETE FROM' if self.kind == 'sqlite' else 'TRUNCATE'} {self.name}")
            for row in rows:
                if not self.exact and row.get("pnl") is not None:
                    row = {**row, "pnl": float(row["pnl"])}
                if mode == "update":
                    others = [name for name in row if name != "id"]
                    sql.execute(
                        f"UPDATE {self.name} SET {', '.join(f'{name} = {self.mark}' for name in others)} "
                        f"WHERE id = {self.mark}", [row[name] for name in (*others, "id")])
                    continue
                if mode in ("delete", "upsert"):
                    sql.execute(f"DELETE FROM {self.name} WHERE id = {self.mark}", [row["id"]])
                if mode in ("insert", "upsert", "fill"):
                    sql.execute(f"INSERT INTO {self.name} ({', '.join(row)}) "
                                f"VALUES ({', '.join([self.mark] * len(row))})", list(row.values()))

    def close(self) -> None:
        self.adapter.controller.close()
        if self.kind == "postgres exact":
            self.sql.execute(f"DROP PUBLICATION {self.name}")
        if self.name != "trades":
            self.sql.execute(f"DROP TABLE {self.name}")
            self.con.disconnect()
        self.sql.close()


def new_row(key, pick) -> dict:
    return {
        "id": key, "desk": pick.choice(["A", "a", "B", "\u00c4", None]), "book": pick.choice(["Core", "core", "Macro"]),
        "quarter": pick.choice(["Q1", "Q1", "Q1", "Q2", "Q2", "Q3"]), "owner": pick.choice(OWNERS),
        "pnl": pick.choice([None, Decimal("0.01"), Decimal(10**9), *(
            Decimal(pick.randint(-99_999, 99_999)) / 100 for _ in range(4))]),
        "size": pick.choice([None, 0, 1, 2, 5])}


class Writer(threading.Thread):
    """One commit after the other. ``states`` has the rows after each of them, and those of the one that is being
    made. After a few it waits until every screen is up to date."""

    def __init__(self, pick, commits: int) -> None:
        super().__init__(daemon=True)
        self.pick, self.left, self.next = pick, commits, 41
        # Every owner has a row that stays.
        self.states = [{key: {**new_row(key, pick), **({"owner": OWNERS[key - 1]} if key <= 3 else {})}
                        for key in range(1, self.next)}]
        self.waits, self.stopped, self.failure = threading.Event(), False, None

    def change(self, rows: dict) -> tuple:
        """Some changes of one kind, made to ``rows`` and as a push has them."""
        pick, mode = self.pick, self.pick.choice(["insert", "update", "update", "upsert", "delete"])
        known = pick.sample(sorted(rows)[3:], min(len(rows) - 3, pick.randint(1, 3)))
        new = [self.next + number for number in range(pick.randint(1, 2))]
        if mode in ("insert", "upsert") or not known:
            self.next += len(new)
            changed = [new_row(key, pick) for key in ([*known, *new] if mode == "upsert" else new)]
            mode = "upsert" if mode == "upsert" else "insert"
        elif mode == "delete":
            changed = [{"id": key} for key in known]
        else:
            names = pick.sample([name for name in COLUMNS if name != "id"], pick.randint(1, 3))
            changed = [{"id": key, **{name: new_row(key, pick)[name] for name in names}} for key in known]
        for row in changed:
            if mode == "delete":
                del rows[row["id"]]
            else:
                rows[row["id"]] = {**rows.get(row["id"], {}), **row}
        return mode, changed

    def run(self) -> None:
        try:
            while self.left and not self.stopped:
                self.left -= 1
                pick, rows = self.pick, dict(self.states[-1])
                several = self.database.kind not in ("pushed", "refreshed", "announced")
                if self.database.kind == "postgres exact" and pick.random() < 0.3:
                    self.commit_together(rows)
                    continue
                changes = [self.change(rows) for _ in range(pick.randint(1, 3) if several else 1)]
                if several and pick.random() < 0.2:
                    self.database.commit(changes, "ROLLBACK")
                else:
                    self.states.append(rows)
                    self.database.write(changes, list(rows.values()), pick)
                time.sleep(pick.choice([0, 0, 0.002, 0.02, 0.1]))
                if self.left % 8 == 0:
                    self.waits.set()
                    while self.waits.is_set() and not self.stopped:
                        time.sleep(0.001)
        except BaseException as exc:  # noqa: BLE001 - told by the test
            self.failure = exc
            self.waits.set()

    def commit_together(self, rows: dict) -> None:
        """Two transactions at the same time, each on rows of its own."""
        keys, changes, states = sorted(rows), [], []
        for own in keys[3::2], keys[4::2]:
            part = {key: rows[key] for key in (*keys[:3], *own)}
            changes.append([self.change(part) for _ in range(self.pick.randint(1, 3))])
            rows = {**{key: row for key, row in rows.items() if key not in own}, **part}
            states.append(rows)
        self.database.commit_together(*changes, self.pick, lambda: self.states.append(states.pop(0)))


# --------------------------------------------------------------------- those who look


class Screen(View):
    """What one viewer has on their screen."""

    def __init__(self, desk, writer, pick, others) -> None:
        self.writer, self.at, self.modes = writer, 0, []
        self.owners = pick.choice([OWNERS, ["north"], ["North"]])
        self.fields = pick.choice([["desk"], ["desk", "book"], ["book"]])
        self.column = pick.choice([None, "quarter"])
        chosen = pick.sample([name for name in FIGURES if name not in others], pick.randint(1, 4))
        if "ratio" in chosen:
            chosen += [name for name in ("pnl_sum", "size_sum") if name not in chosen]
        self.aliases = [name for name in FIGURES if name in chosen]
        user = desk.user(*self.owners)
        user.attributes = {"owners": self.owners}
        super().__init__(desk, user, state(
            [FIGURES[name][0] for name in self.aliases], (self.column,) if self.column else (), rowFields=self.fields))

    def apply(self, frame: dict) -> dict:
        assert frame["type"] in {"SNAPSHOT", "PATCH", "HEARTBEAT"}, frame
        self.seq = frame.get("seq", 0)
        self.modes.append(frame["mode"])
        return super().apply(frame)

    def look(self) -> None:
        """Take what is new, and find the state that is shown now. It is never older than the last one."""
        self.apply(self.send("poll", {"subscriptionId": self.id, "ackSeq": self.seq}))
        self.find()

    def find(self) -> None:
        found = {}
        for number in range(self.at, len(self.writer.states)):
            found[number] = self.differs_from(number)
            if not found[number]:
                self.at = number
                return
        nearest = min(found, key=lambda number: (found[number][0][0] == "rows", len(found[number])))
        pytest.fail(f"{self} shows no state of {list(found)}. It differs from {nearest} in {found[nearest][:5]}")

    def differs_from(self, number: int) -> list:
        rows = [row for row in self.writer.states[number].values() if row["owner"] in self.owners]
        expected = pivot(rows, self.fields, self.column, self.aliases)
        if expected.keys() != self.rows.keys():
            return [("rows", sorted(expected.keys() ^ self.rows.keys()))]
        wrong = []
        for path, figures in expected.items():
            shown = self.rows[path]
            nothing = {name: None for name in shown if name.endswith(tuple(self.aliases)) and name not in figures}
            for name, right in {**nothing, **figures}.items():
                found = decode_wire_value(shown.get(name))
                if (path, name) in self.syncing or name in nothing and not found:
                    continue
                exact = self.desk.exact and name.endswith(tuple(EXACT))
                if not is_same(found, right, exact):
                    wrong.append((path, name, found, right))
        return wrong

    def is_up_to_date(self) -> bool:
        return not self.syncing and not self.differs_from(len(self.writer.states) - 1)

    def __str__(self) -> str:
        return f"{self.fields} by {self.column} of {self.aliases} for {self.owners}"


@pytest.fixture(autouse=True)
def slow_answers(monkeypatch):
    """Some answers of the database take a while to come, and the table is written meanwhile."""
    read, pick = SharedLiveQuery._state_of, random.Random(0)

    def state_of(self, *args):
        found = read(self, *args)
        time.sleep(pick.choice([0, 0, 0.03, 0.1]))
        return found

    monkeypatch.setattr(SharedLiveQuery, "_state_of", state_of)


KINDS = ["pushed", "refreshed", "announced", "sqlite", "postgres", "postgres by uri", "postgres exact"]


@pytest.mark.parametrize("seed", SEEDS)
@pytest.mark.parametrize("kind", KINDS)
def test_a_screen_shows_one_committed_state(tmp_path, kind, seed):
    pick = random.Random(f"{kind} {seed}")
    writer = Writer(random.Random(seed), commits=32)
    writer.database = database = Database(kind, tmp_path, writer.states[0])
    desk = Desk([], SECURITY, database.adapter)
    # SQLite has no median, and a sum of its doubles is not exactly zero.
    desk.exact, others = database.exact, {"pnl_median", "median_part", "pnl_part"} if kind == "sqlite" else set()
    try:
        screens = [Screen(desk, writer, pick, others)]
        writer.start()
        screens += [Screen(desk, writer, pick, others) for _ in range(3)]
        deadline = time.monotonic() + _PATIENCE
        while writer.is_alive() or writer.waits.is_set():
            for screen in screens:
                screen.look()
            if writer.failure is not None:
                raise writer.failure
            if writer.waits.is_set():
                if all(screen.is_up_to_date() for screen in screens):
                    writer.waits.clear()
                    deadline = time.monotonic() + _PATIENCE
            elif pick.random() < 0.05:  # one leaves, and another one comes
                leaves = screens.pop(0)
                leaves.send("unsubscribe", {"subscriptionId": leaves.id})
                screens.append(Screen(desk, writer, pick, others))
            assert time.monotonic() < deadline, [
                (str(screen), sorted(screen.syncing)[:3], screen.differs_from(len(writer.states) - 1)[:3])
                for screen in screens if not screen.is_up_to_date()]
        if kind == "postgres exact":
            modes = [mode for screen in screens for mode in screen.modes]
            assert modes.count("exact_incremental") > len(modes) / 2
    finally:
        writer.stopped = True
        writer.join()
        desk.close()
        database.close()
