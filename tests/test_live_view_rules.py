"""What a live view makes of the changes of its table, whatever the order in which things happen.

The test is the PostgreSQL server, as in ``test_live_stream_rules``, and here it has rows: in a SQLite file, where a
read sees what was committed when it began. So a test says when a commit can be seen, when the change stream brings it,
when the database is looked at, and what happens while a view is read. Nobody waits for time to pass.
"""

from __future__ import annotations

import os
import random
import sqlite3
from types import SimpleNamespace
from typing import Callable, Dict, List, Optional

import pytest

pytest.importorskip("psycopg")

from pivot_engine import create_tanstack_adapter  # noqa: E402
from pivot_engine.backends.table_identity import TableIdentity  # noqa: E402
from pivot_engine.live import changes, checks, postgres, replication, scheduler, sources, view  # noqa: E402
from pivot_engine.live.changes import Follower  # noqa: E402
from pivot_engine.live.eligibility import ExactLiveUnavailable  # noqa: E402
from pivot_engine.live.freshness import now as clock  # noqa: E402
from pivot_engine.live.pgoutput import Snapshot  # noqa: E402
from pivot_engine.live.scheduler import NEVER, Scheduler  # noqa: E402
from pivot_engine.live.view import SharedLiveQuery  # noqa: E402
from pivot_engine.streaming import subscription_broker, versioned_source_adapter  # noqa: E402
from pivot_engine.streaming.subscription_broker import ViewportWindow  # noqa: E402
from pivot_engine.types.pivot_spec import Measure, PivotSpec  # noqa: E402

from .live_support import until  # noqa: E402
from .test_live_pgoutput import DOUBLE, INTEGER, TEXT, begin, commit, delete, described, insert, update  # noqa: E402
from .test_live_stream_rules import TRADES, Server, alive, facts  # noqa: E402

SHAPE = described(TRADES, {"id": INTEGER, "desk": TEXT, "pnl": DOUBLE, "mark": DOUBLE})
COLUMNS = ({"name": "id", "type": INTEGER}, {"name": "desk", "type": TEXT, "collation": "C"},
           {"name": "pnl", "type": DOUBLE}, {"name": "mark", "type": DOUBLE})
SUM, HIGHEST = Measure("pnl", "sum", "sum"), Measure("pnl", "max", "max")
VALUES = Measure("pnl", "count_distinct", "values")  # only the database computes it
EXACT, REFRESH, UNAVAILABLE = "exact_incremental", "consistent_refresh", "unavailable"

# What a test can do in the middle of a read of a view.
ASKS, READS, HAS_READ = "it asks what it sees", "it sees one state", "it has read that"


class Commit:
    """A transaction in the log of the server."""

    def __init__(self, transaction: int, changed: dict, messages: list, end: int) -> None:
        self.transaction, self.changed, self.messages, self.end = transaction, changed, messages, end
        self.seen_since = NEVER  # by every read that begins later


class Database(Server):
    """A server with the table ``trades``: an id, and by it a desk, a pnl and a mark. An adapter that follows it."""

    def __init__(self, folder, monkeypatch) -> None:
        super().__init__()
        self.skipped = 0.0  # seconds that nobody waited for
        self.rows: Dict[int, tuple] = {}  # after the last commit
        self.commits: List[Commit] = []  # in the order of the log
        self.running: set = set()  # transactions that have a number, and that nobody sees yet
        self.is_away = False
        self.spares = True  # connections for reads beside the shared one
        self.reads = 0
        self.events: Dict[str, List[Callable]] = {}
        self._number, self._position, self._told, self.facts = 10, 100, {}, facts(columns=COLUMNS)
        monkeypatch.setattr(replication, "_Server", self.connect)
        self._stand_in_for_postgres(monkeypatch)
        path = folder / "trades.db"
        self._sql = sqlite3.connect(path, isolation_level=None)
        self._sql.execute("PRAGMA journal_mode = WAL")  # who reads holds up nobody who writes
        self._sql.execute("CREATE TABLE trades (id INTEGER, desk TEXT, pnl REAL, mark REAL)")
        self.adapter = create_tanstack_adapter(f"sqlite:///{path.as_posix()}")
        stack = self.adapter.get_streaming_stack()
        self.broker, self.coordinator = stack["broker"], stack["coordinator"]
        self.changes = stack["source_adapter"].changes
        self.configure()

    def configure(self, **settings) -> None:
        self.adapter.configure_live("trades", **{"refresh_interval": 5, "max_staleness": 60, **settings})

    def close(self) -> None:
        self.adapter.controller.close()
        self._sql.close()

    def _stand_in_for_postgres(self, monkeypatch) -> None:
        for module in (changes, checks, postgres, replication, scheduler, view, subscription_broker,
                       versioned_source_adapter):
            monkeypatch.setattr(module, "now", self.now)
        for module, name, found in (
                (sources, "is_postgres", True), (sources, "detect_ibis_backend_name", "postgres"),
                (sources, "built_in_token", None), (sources, "consistency_gap", None), (postgres, "is_plain", True),
                (postgres, "replication_dsn", "")):
            monkeypatch.setattr(module, name, lambda *_, found=found: found)
        monkeypatch.setattr(TableIdentity, "sql", "trades")
        monkeypatch.setattr(postgres.PostgresTable, "_ask", lambda *_: (self.look(), None))
        monkeypatch.setattr(Scheduler, "add", lambda planned, job: planned._jobs.setdefault(job, False))
        # Nothing happens in the background while a viewer waits.
        for name in "_FOR_THE_VIEW", "_FOR_ITS_LAST_FIGURES":
            monkeypatch.setattr(view, name, view._Patience(short=0.0, seconds=0.0))
        monkeypatch.setattr(view, "_FOLLOWED_WITHIN", 0.0)
        sight, state_of = postgres.PostgresTable.sight, SharedLiveQuery._state_of

        def sight_of(table, connection):
            def execute(_sql):
                self.happens(ASKS)
                self._answers()
                connection.execute("SELECT count(*) FROM trades").fetchone()  # it sees no later commit from now on
                answer = self.snapshot(), self.started
                return SimpleNamespace(fetchone=lambda: answer)

            return sight(table, SimpleNamespace(execute=execute) if self.spares else None)

        def read(query, *given):
            self.happens(READS)
            self._answers()
            self.reads += 1
            state = state_of(query, *given)
            self.happens(HAS_READ)
            return state

        monkeypatch.setattr(postgres.PostgresTable, "sight", sight_of)
        monkeypatch.setattr(SharedLiveQuery, "_state_of", read)

    def _answers(self) -> None:
        if self.is_away:
            raise ConnectionError("the server is away")

    def happens(self, moment: str) -> None:
        for event in self.events.pop(moment, ()):
            event()

    # ------------------------------------------------------------- time

    def now(self) -> float:
        return clock() + self.skipped

    def go_on(self, seconds: float = 0.0) -> None:
        """Let that time pass. Whatever is due in the background runs when it is, in this thread."""
        until_then, jobs = self.now() + seconds, self.changes.scheduler._jobs
        for _ in range(300):
            self._let_streams_go_on()
            when, _, job = min(((job.due(), at, job) for at, job in enumerate([*jobs])), default=(NEVER, 0, None),
                               key=lambda each: each[:2])
            if when > until_then:
                self.skipped += max(0.0, until_then - self.now())
                return
            self.skipped += max(0.0, when - self.now())
            job.run()
        raise AssertionError("something is due again and again")

    def _let_streams_go_on(self) -> None:
        """Until each of them has done all that it can do now."""
        for known in [*self.changes.streams._publications.values()] if self.changes.streams is not None else ():
            stream = known.stream
            if stream is not None and not self.waits_at:
                until(lambda: stream._members is not None or not stream._thread.is_alive())
        for _ in range(2):  # it can have been at work when it got the first one
            self.send()

    # ------------------------------------------------------------- what is committed

    def begin(self) -> int:
        self._number += 1
        self.running.add(self._number - 1)
        return self._number - 1

    def write(self, changed: Dict[int, Optional[tuple]], transaction: int = 0) -> Commit:
        """A commit that is in the log, so the stream can bring it, and that no read sees yet. ``changed``: the new row
        for each id, or None if there is none any more."""
        messages = []
        for key, new in changed.items():
            old, said = self.rows.pop(key, None), [None if one is None else str(one) for one in (key, *(new or ()))]
            if new is not None:
                self.rows[key] = new
            if old is None:
                messages.append(insert(TRADES, *said))
                continue
            before = [None if one is None else str(one) for one in (key, *old)]
            messages.append(delete(TRADES, *before) if new is None else update(TRADES, tuple(before), tuple(said)))
        self._position += 10
        self.commits.append(Commit(transaction or self.begin(), changed, messages, self._position))
        return self.commits[-1]

    def show(self, written: Commit) -> None:
        """Every read that begins from now on sees it."""
        written.seen_since = self.now()
        self._sql.execute("BEGIN IMMEDIATE")
        for key, new in written.changed.items():
            self._sql.execute("DELETE FROM trades WHERE id = ?", (key,))
            if new is not None:
                self._sql.execute("INSERT INTO trades VALUES (?, ?, ?, ?)", (key, *new))
        self._sql.execute("COMMIT")
        self.running.discard(written.transaction)

    def commit(self, changed: Dict[int, Optional[tuple]], transaction: int = 0) -> Commit:
        written = self.write(changed, transaction)
        self.show(written)
        return written

    def add(self, *values: float, desk: str = "A") -> Commit:
        """A transaction that adds rows with these values."""
        first = max(self.rows, default=0) + 1
        return self.commit({key: (desk, float(value), 0.0) for key, value in enumerate(values, first)})

    # ------------------------------------------------------------- what the server tells

    def snapshot(self) -> str:
        running = sorted(self.running)
        return f"{min(running, default=self._number)}:{self._number}:{','.join(map(str, running))}"

    def look(self) -> postgres._Look:
        self._answers()
        return postgres._Look(self.snapshot(), self._position, 0.0, 10, 10, self.facts)

    def tell(self, count: int = 1_000) -> None:
        """The stream brings the next ``count`` commits. Once it has them all, it says that it is there."""
        self._let_streams_go_on()
        for connection in self.open:
            if connection.began:
                connection.send(tuple(self._news_for(connection, count)))

    def _news_for(self, connection, count: int):
        told = self._told.get(connection, 0)
        self._told[connection], began = min(len(self.commits), told + count), Snapshot.parse(connection.began)
        for written in self.commits[told:told + count]:
            if not began.sees(written.transaction):
                yield begin(written.transaction)
                yield from (() if connection.has_described else (SHAPE,))
                connection.has_described = True
                yield from written.messages
                yield commit(end=written.end)
        if self._told[connection] == len(self.commits):
            yield alive(self._position)

    def exact(self, *measures: Measure, **view) -> "Screen":
        """Somebody who opens a view, once it is live, and once the stream has described the table. It does that with
        the first change, and then a look at the table has to follow."""
        screen = Screen(self, *measures, **view).until_live()
        self.commit(dict([*self.rows.items()][:1]))
        self.tell()
        return screen.until_live()


class Screen:
    """Somebody who looks at the desks."""

    def __init__(self, database: Database, *measures: Measure, **view) -> None:
        self.database, self.broker = database, database.broker
        spec = PivotSpec(table="trades", rows=["desk"], measures=[*(measures or (SUM,))], **view)
        self.viewer, self.frame = self.broker.subscribe(spec=spec, viewport=ViewportWindow(0, 50))
        self.query = self.viewer.live_query

    def look(self) -> "Screen":
        self.frame = self.broker.poll_updates(self.viewer.subscription_id, ack_seq=self.viewer.event_seq)
        return self

    def until_live(self) -> "Screen":
        for _ in range(20):
            self.database.go_on(0.2)
            if self.look().is_live and not self.syncing:
                return self
            self.database.tell()
        raise AssertionError(self.frame)

    def watch(self, seconds: float) -> "Screen":
        """Look every second, while the server goes on."""
        for _ in range(int(seconds)):
            self.database.go_on(1.0)
            self.look()
        return self

    @property
    def rows(self) -> Dict[Optional[str], dict]:
        """By desk. The grand total is ``TOTAL``."""
        total = self.viewer.last_emitted_grand_total
        return {**{row["desk"]: row for row in self.viewer.last_emitted_rows}, **({"TOTAL": total} if total else {})}

    @property
    def total(self) -> Optional[float]:
        return self.rows["TOTAL"]["sum"]

    @property
    def syncing(self) -> set:
        return {(desk, name) for desk, row in self.rows.items() for name in row.get("_syncing", ())}

    @property
    def is_live(self) -> bool:
        return self.frame["mode"] == EXACT and self.frame["freshness"]["state"] == "live"

    @property
    def age(self) -> float:
        """That the view claims, in seconds."""
        return self.frame["freshness"]["ageMs"] / 1000

    @property
    def reasons(self) -> list:
        return [reason.code for reason in self.query.decision.reasons]

    def leave(self) -> None:
        self.broker.unsubscribe(self.viewer.subscription_id)


@pytest.fixture
def database(tmp_path, monkeypatch):
    made = Database(tmp_path, monkeypatch)
    made.add(1, 2, 4)
    yield made
    made.close()
    until(lambda: not made.open)


def test_a_change_is_on_the_screen_as_soon_as_the_stream_brings_it(database):
    """Nothing is read for it."""
    screen, reads = database.exact(), database.reads
    database.add(8)
    assert screen.look().total == 7
    database.tell()
    assert screen.look().total == 15 and screen.is_live
    database.commit({1: None, 2: ("B", 3.0, 0.0)})
    database.tell()
    assert {desk: row["sum"] for desk, row in screen.look().rows.items()} == {"A": 12, "B": 3, "TOTAL": 15}
    screen.watch(60)
    assert database.reads == reads and screen.is_live


# --------------------------------------------------------------------- what vouches for a view


def test_an_exact_view_whose_stream_does_not_keep_up_is_read_at_its_interval(database):
    """The server says how far its log is, and the stream is not there. What it brings later is not counted twice."""
    screen = database.exact()
    database.add(8)
    assert screen.watch(25).total == 15 and not screen.is_live
    database.tell()
    assert screen.watch(6).total == 15 and screen.is_live


def test_whoever_opens_a_view_whose_stream_does_not_keep_up_sees_what_is_committed(database):
    database.exact()
    database.add(8)
    database.skipped += 20
    assert Screen(database).total == 15


def test_the_age_of_an_exact_view_counts_from_the_last_proof(database):
    """Not from its last read, which can be long ago."""
    database.configure(refresh_interval=30)
    screen, reads = database.exact(), database.reads
    assert screen.watch(35).is_live
    database.add(8)
    assert 15 < screen.watch(18).age < 25 and not screen.is_live
    assert screen.total == 7 and database.reads == reads


def test_the_age_of_a_view_is_that_of_the_changes_that_it_has(database, monkeypatch):
    """Not of one that comes, and is proven, while they are counted."""
    screen, since = database.exact(), Follower.since

    def and_then_one_comes(follower, number):
        found = since(follower, number)
        monkeypatch.setattr(Follower, "since", since)
        database.add(8)
        database.tell()
        follower.log.feed.look(None)
        assert follower.log.as_of > database.commits[-1].seen_since
        return found

    monkeypatch.setattr(Follower, "since", and_then_one_comes)
    screen.query.advance()
    assert screen.query.state.as_of < database.commits[-1].seen_since


@pytest.mark.parametrize(("mode", "meanwhile"), [("auto", REFRESH), ("exact", UNAVAILABLE)])
def test_a_view_is_exact_again_once_its_reads_can_tell_what_they_saw(database, mode, meanwhile):
    """Nothing changes in its table until then."""
    screen = database.exact()
    database.configure(mode=mode)
    assert screen.look().watch(1).is_live
    database.spares = False
    database.adapter.notify_changed("trades")
    assert screen.look().watch(1).frame["mode"] == meanwhile and screen.reasons == ["no_connection"]
    assert screen.watch(20).frame["mode"] == meanwhile
    database.spares = True
    assert screen.watch(7).is_live


def test_an_explanation_follows_the_settings_of_now(database):
    """Also of a view that waits for something."""
    screen, database.spares = database.exact(), False
    database.adapter.notify_changed("trades")
    screen.look().watch(1)
    assert [each.code for each in screen.query.decide().reasons] == ["no_connection"]
    database.adapter.controller.catalog.schema_cache_ttl = 0  # the table's metadata is read again each time
    assert [each.code for each in screen.query.decide().reasons] == ["no_connection"]
    database.configure(mode="refresh")
    assert [each.code for each in screen.query.decide().reasons] == ["configured_refresh"]


# --------------------------------------------------------------------- what a read has


def test_a_commit_that_comes_before_a_read_can_see_it_is_counted(database):
    """The server sends it as soon as it is in its log, which is a moment before anybody sees it."""
    database.exact()
    written = database.write({9: ("A", 8.0, 0.0)})
    database.tell()
    screen = Screen(database, SUM, HIGHEST)
    assert screen.total == 15
    database.show(written)
    assert screen.watch(8).total == 15


@pytest.mark.parametrize("moment", [ASKS, READS, HAS_READ])
@pytest.mark.parametrize("told", [False, True], ids=["told later", "told at once"])
def test_a_commit_during_the_first_read_is_counted_once(database, moment, told):
    database.exact()

    def one_more() -> None:
        database.add(8)
        if told:
            database.tell()

    database.events[moment] = [one_more]
    screen = Screen(database, SUM, HIGHEST)
    assert screen.total == (15 if told or moment == ASKS else 7)
    database.tell()
    assert screen.look().total == 15 and screen.is_live


def test_a_change_that_a_read_has_is_not_read_again_when_it_comes(database, monkeypatch):
    """Though its rows are not told, because there are too many."""
    monkeypatch.setattr(replication, "_MOST_ROWS", 3)
    screen = database.exact()
    database.add(8, 16, 32, 64)
    database.adapter.notify_changed("trades")
    assert screen.look().watch(1).total == 127
    reads = database.reads
    database.tell()
    assert screen.watch(8).total == 127 and screen.is_live and database.reads == reads


def test_a_figure_is_marked_if_a_later_read_of_the_view_has_more(database, monkeypatch):
    """Both reads lack a commit that the server has sent and does not show yet, so they go up to the same number."""
    monkeypatch.setattr(replication, "_MOST_ROWS", 3)
    screen = database.exact(SUM, VALUES)
    database.write({9: ("B", 8.0, 0.0)})
    database.tell()
    assert screen.look().watch(1).syncing == {("B", "values"), ("TOTAL", "values")}
    database.add(16, 32, 64, 128)  # their rows are not told
    database.tell()
    screen.query.initialize()
    assert screen.look().rows["A"]["sum"] == 247 and ("A", "values") in screen.syncing
    assert screen.watch(1).rows["A"]["values"] == 7


def test_a_read_that_began_earlier_does_not_replace_a_newer_one(database, monkeypatch):
    """The figures that only the database computes are read again while somebody else opens the view."""
    monkeypatch.setattr(replication, "_MOST_ROWS", 3)
    screen, other = database.exact(SUM, VALUES), []
    database.add(8)
    database.tell()
    assert screen.look().total == 15 and screen.syncing == {("A", "values"), ("TOTAL", "values")}

    def another_viewer() -> None:
        database.add(16, 32, 64, 128)  # their rows are not told
        database.tell()
        other.append(Screen(database, SUM, VALUES))
        assert other[0].total == 255

    database.events[READS] = [another_viewer]
    reads = database.reads
    database.go_on(1)
    assert database.reads == reads + 3 and screen.look().total == 255
    assert screen.watch(1).rows["A"]["values"] == 8 and not screen.syncing


def test_the_number_of_a_state_does_not_go_back(database):
    """The view stops, and the read that it ends with does not have the last commits that the view knows. Those changed
    nothing in it."""
    screen = database.exact(SUM, HIGHEST, filters=[{"field": "desk", "op": "=", "value": "A"}])
    database.configure(mode="exact")
    assert screen.look().watch(1).is_live
    database.commit({3: None})
    for number in range(4, 9):
        database.write({number: ("B", 1.0, 0.0)})
    database.tell()
    before = screen.look().frame["sourceRevision"]
    assert screen.total == 3 and screen.syncing == {("A", "max"), ("TOTAL", "max")}
    database.facts = facts(columns=[{**each, "exact": each["name"] != "desk"} for each in COLUMNS])
    assert screen.watch(6).frame["mode"] == UNAVAILABLE and "column_needs_sql" in screen.reasons
    assert screen.rows["A"]["max"] == 2 and not screen.syncing
    assert screen.query.state.revision < before <= screen.frame["sourceRevision"]


# --------------------------------------------------------------------- how often it is read


def test_a_view_is_read_once_when_a_change_is_announced(database):
    screen, reads = database.exact(), database.reads
    database.adapter.notify_changed("trades")
    assert screen.look().watch(20).is_live and database.reads == reads + 1


def test_a_table_that_cannot_be_followed_any_more_is_not_looked_at_again_and_again(database, monkeypatch):
    """Somebody still looks at a view that had to be exact."""
    screen, looks, look = database.exact(), [], database.look
    database.configure(mode="exact")
    assert screen.look().watch(1).is_live
    monkeypatch.setattr(database, "look", lambda: looks.append(database.now()) or look())
    database.facts = facts(columns=COLUMNS, identity="d")
    assert screen.watch(60).frame["mode"] == UNAVAILABLE and screen.reasons == ["replica_identity"]
    assert 0 < len(looks) < 15


def test_a_refreshed_view_is_read_at_its_interval_however_many_changes_come(database):
    """The stream is there for another view of the same table."""
    exact, refreshed = database.exact(), Screen(database, SUM, Measure("desk", "max", "last"))
    assert refreshed.frame["mode"] == REFRESH and refreshed.total == 7
    reads = database.reads
    for number in range(1, 41):
        database.add(1)
        database.tell()
        assert exact.look().total == 7 + number
        refreshed.look()
        database.go_on(0.25)
    assert reads + 1 <= database.reads <= reads + 3
    assert refreshed.watch(6).total == 47


# --------------------------------------------------------------------- any order of events

SEEN, ROWS = Measure("mark", "sum", "seen"), Measure("id", "count", "rows")
VIEWS = [(SEEN, SUM, ROWS), (SEEN, SUM, HIGHEST), (SEEN, ROWS, VALUES), (SEEN, HIGHEST, VALUES),
         (SEEN, ROWS, Measure("desk", "max", "last"))]


class Story:
    """Things happen to a table and its viewers in a random order. Each commit adds a row with a mark of its own, so the
    sum of the marks on a screen tells which commits it has. All of its figures have to be those of these commits."""

    def __init__(self, database: Database, seed: int) -> None:
        self.database, self.random = database, random.Random(seed)
        self.screens: List[Screen] = []
        self.had: Dict[Screen, set] = {}  # the commits that each screen had
        self.begun: List[int] = []  # transactions that commit later than others that began after them
        self.happened: List[str] = []
        self.first, self.before = dict(database.rows), len(database.commits)

    # What can happen.

    def commits(self) -> None:
        self.database.show(self._written())

    def is_in_the_log(self) -> None:
        self._written()

    def begins(self) -> None:
        self.begun.append(self.database.begin())

    def is_seen(self) -> None:
        hidden = self._hidden()
        if hidden:
            self.database.show(self.random.choice(hidden))

    def tells(self) -> None:
        self.database.tell(self.random.randint(1, 3))

    def goes_on(self) -> None:
        self.database.go_on(self.random.choice([0.01, 0.2, 1.0, 6.0]))

    def looks(self) -> None:
        if self.screens:
            self.check(self.random.choice(self.screens))

    def opens(self) -> None:
        try:
            screen = Screen(self.database, *self.random.choice(VIEWS))
        except (ExactLiveUnavailable, ConnectionError):
            return
        self.screens.append(screen)
        self.check(screen, look=False)

    def leaves(self) -> None:
        if len(self.screens) > 1:
            screen = self.screens.pop(self.random.randrange(len(self.screens)))
            screen.leave()

    def has_no_spare_connection(self) -> None:
        self.database.spares = not self.database.spares

    def is_away(self) -> None:
        self.database.is_away = not self.database.is_away

    def is_noticed(self) -> None:
        self.database.adapter.notify_changed("trades")

    def loses_its_stream(self) -> None:
        streams = self.database.changes.streams
        with self.database.changes.lock:
            for known in streams._publications.values() if streams is not None else ():
                if known.stream is not None:
                    known.stream.fail(replication._SILENT)

    def gets_settings(self) -> None:
        self.database.configure(mode=self.random.choice(["auto", "auto", "exact", "refresh"]))

    def is_altered(self) -> None:
        self.database.facts = facts(columns=COLUMNS, row=str(self.random.randint(1, 99)),
                                    identity=self.random.choice("fffd"))

    def happens_during_a_read(self) -> None:
        what = self.random.choice([self.commits, self.is_in_the_log, self.is_seen, self.tells, self.opens, self.looks])

        def event() -> None:
            # Whoever opens a view waits for the read of all of it that runs already.
            if what != self.opens or not any(
                    query._reading._is_owned() for query in self.database.coordinator._live_queries.values()):
                self.happened.append(f"  meanwhile {what.__name__}")
                what()

        self.database.events.setdefault(self.random.choice([ASKS, READS, HAS_READ]), []).append(event)

    READ = {"max", "values", "last"}  # the figures that can take a read of their own
    CHANCES = {commits: 8, is_in_the_log: 2, begins: 1, is_seen: 3, tells: 8, goes_on: 8, looks: 10, opens: 2,
               leaves: 1, has_no_spare_connection: 1, is_away: 1, is_noticed: 1, loses_its_stream: 1,
               gets_settings: 1, is_altered: 1, happens_during_a_read: 6}

    def go_on(self, steps: int) -> None:
        for what in self.random.choices([*self.CHANCES], [*self.CHANCES.values()], k=steps):
            self.happened.append(what.__name__)
            what(self)

    @property
    def commits_of_now(self) -> List[Commit]:
        return self.database.commits[self.before:]

    def _hidden(self) -> List[Commit]:
        return [each for each in self.database.commits if each.transaction in self.database.running]

    def _written(self) -> Commit:
        """A transaction that is in the log. It changes no row that another one has changed that nobody sees yet."""
        database, number = self.database, len(self.commits_of_now)
        held = {key for each in self._hidden() for key in each.changed}
        changed: Dict[int, Optional[tuple]] = {100 + number: (self.random.choice("ABC"), None, float(2 ** number))}
        for key in self.random.sample(range(1, 13), self.random.randint(0, 3)):
            if key not in held:
                gone = key in database.rows and self.random.random() < 0.3
                desk, value = self.random.choice(["A", "B", "C", None]), self.random.choice([None, *range(-3, 9)])
                changed[key] = None if gone else (desk, None if value is None else float(value), 0.0)
        return database.write(changed, self.begun.pop() if self.begun and self.random.random() < 0.5 else 0)

    # What has to hold.

    def check(self, screen: Screen, look: bool = True) -> None:
        if look:
            screen.look()
        moment, commits, fresh = self.database.now(), self.commits_of_now, screen.frame["freshness"]
        read_at = moment - fresh["ageMs"] / 1000
        marks = int(screen.rows["TOTAL"]["seen"] or 0)
        has = {number for number in range(len(commits)) if marks >> number & 1}
        table = dict(self.first)
        for number in sorted(has):
            table.update(commits[number].changed)
        rows = [(key, *row) for key, row in table.items() if row is not None]
        shown = screen.rows
        assert shown.keys() == {"TOTAL", *(desk for _, desk, _, _ in rows)}, self._told()
        for desk, row in shown.items():
            mine = [each for each in rows if desk == "TOTAL" or each[1] == desk]
            values = [value for _, _, value, _ in mine if value is not None]
            expected = {
                "seen": sum(mark for *_, mark in mine), "sum": sum(values) if values else None, "rows": len(mine),
                "max": max(values, default=None), "values": len(set(values)),
                "last": max((name for _, name, _, _ in mine if name is not None), default=None)}
            wrong = {name: (row[name], expected[name]) for name in expected
                     if name in row and name not in row.get("_syncing", ()) and row[name] != expected[name]}
            if fresh["state"] in ("late", "stopped"):  # nobody could read what is empty, and nobody tries any more
                wrong = {name: pair for name, pair in wrong.items() if name not in self.READ or pair[0] is not None}
            assert not wrong, (desk, wrong, sorted(has), self._told())
        # Nobody sees less than before, except of what was told before others could see it.
        lost = {number: moment - commits[number].seen_since for number in self.had.get(screen, has) - has}
        assert all(commits[number].seen_since >= read_at for number in lost), (fresh, lost, self._told())
        self.had[screen] = has
        # What is missing is not older than the screen says. If it is live, that is known to be not much.
        since = read_at - (postgres._PROVEN_WITHIN if fresh["state"] == "live" else 0)
        missing = {number: moment - each.seen_since for number, each in enumerate(commits) if number not in has}
        assert all(commits[number].seen_since >= since - 0.001 for number in missing), (fresh, missing, self._told())

    def ends(self) -> None:
        """Nothing is in the way any more: every view gets there."""
        database = self.database
        database.is_away, database.spares, database.facts, database.events = False, True, facts(columns=COLUMNS), {}
        database.configure()
        for hidden in self._hidden():
            database.show(hidden)
        database.running.clear()
        for _ in range(60):
            database.go_on(1.0)
            database.tell()
            for screen in self.screens:
                self.check(screen)
        for screen in self.screens:
            assert len(self.had[screen]) == len(self.commits_of_now) and not screen.syncing, self._told()
            assert screen.is_live or screen.reasons == ["column_needs_sql"], (screen.frame, self._told())

    def _told(self) -> str:
        return "\n".join(self.happened)


@pytest.mark.parametrize("seed", [int(seed) for seed in os.environ.get("PIVOT_LIVE_STORIES", "1 2 3 4 5 6").split()])
def test_a_screen_shows_one_committed_state_whatever_the_order_of_events(database, seed):
    story = Story(database, seed)
    story.opens()
    story.go_on(150)
    story.ends()
