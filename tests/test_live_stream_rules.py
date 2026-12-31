"""The rules by which a live view follows the change stream of PostgreSQL, one by one.

Here the test is the server. It says what the stream sends, what a look at the table finds and what a read sees, in the
order that it needs. ``test_live_postgres`` has a real server, where most of these moments last a few milliseconds.
"""

from __future__ import annotations

from collections import deque
from contextlib import nullcontext
import json
import select
import socket
from struct import pack
import threading
import time
from types import SimpleNamespace

import pytest

pytest.importorskip("psycopg")

from pivot_engine.backends.table_identity import TableIdentity  # noqa: E402
from pivot_engine.live import postgres, replication  # noqa: E402
from pivot_engine.live.changes import ChangeLog, Follower  # noqa: E402
from pivot_engine.live.freshness import now  # noqa: E402
from pivot_engine.live.pgoutput import Snapshot  # noqa: E402
from pivot_engine.live.policy import LivePolicy  # noqa: E402
from pivot_engine.live.replication import Sight, Stream, Streams  # noqa: E402

from .live_support import until  # noqa: E402
from .test_live_pgoutput import INTEGER, TEXT, begin, commit, described, insert  # noqa: E402

TRADES, BOOKS = 501, 502
SERVER, PUBLICATION, IN_IT, ALSO_IN_IT = (
    ("server", "1", ""), ("publication", "7", "1"), ("table", "8", "1"), ("table", "9", "1"))
SHAPE = described(TRADES, {"id": INTEGER})


def alive(position: int, *, wants_an_answer: bool = False) -> bytes:
    return b"k" + pack("!QQB", position, 0, wants_an_answer)


def transaction(number: int, *tables: int, rows: int = 1, end: int = 1) -> list:
    """It adds rows to these tables, which were described before."""
    return [begin(number), *(insert(table, str(row)) for table in tables or (TRADES,) for row in range(rows)),
            commit(end)]


class Server:
    """A PostgreSQL server, as its change streams see it."""

    version = 160000

    def __init__(self) -> None:
        self.began, self.started, self.places = "10:10:", "1", ("10", "10")
        self.members = [SERVER, PUBLICATION, IN_IT, ALSO_IN_IT]
        self.waits_at = ""  # it answers no question with this text
        self.connections: list = []

    def snapshot(self) -> str:
        """Of a transaction that begins now."""
        return self.began

    def connect(self, _dsn: str, bell: socket.socket) -> "Connection":
        self.connections.append(Connection(self, bell))
        return self.connections[-1]

    @property
    def open(self) -> list:
        return [each for each in self.connections if not each.is_closed]

    def send(self, *messages: bytes) -> None:
        """Send these to each stream, and wait until it has read them, or is over."""
        for connection in self.open:
            connection.send(messages)


class Connection:
    """What ``replication._Server`` stands for."""

    def __init__(self, server: Server, bell: socket.socket) -> None:
        self.version, self.is_closed = server.version, False
        self.began = ""  # the snapshot of the slot: the stream brings what that does not see
        self.has_described = False  # the table, as it does before its first row
        self.read_up_to: list = []  # as the stream said
        self._server, self._bell = server, bell
        self._messages, self._lock, self._idle = deque(), threading.Lock(), threading.Event()
        self._news, self._ring = socket.socketpair()

    def close(self) -> None:
        self.is_closed = True
        self._news.close()
        self._idle.set()

    def ask(self, sql: str, still_wanted) -> list:
        server = self._server
        while server.waits_at and server.waits_at in sql:
            still_wanted()
            time.sleep(0.002)
        if sql == replication.PLACES:
            return [server.places]
        if sql == replication._SIGHT:
            self.began = server.snapshot()
            return [(self.began, server.started)]
        return server.members if "pg_publication" in sql else []

    def received(self):
        while self._messages:
            yield self._messages.popleft()

    def acknowledge(self, position: int) -> None:
        self.read_up_to.append(position)

    def wait(self, seconds: float) -> None:
        with self._lock:
            if self._messages:
                return
            self._idle.set()
        for each in select.select([self._bell, self._news], [], [], max(0.0, seconds))[0]:
            each.recv(4096)

    def send(self, messages: tuple) -> None:
        with self._lock:
            self._idle.clear()
            self._messages.extend(each if each[:1] == b"k" else b"w" + bytes(24) + each for each in messages)
        self._ring.send(b"\0")
        assert self._idle.wait(10)


@pytest.fixture
def server(monkeypatch):
    made = Server()
    monkeypatch.setattr(replication, "_Server", made.connect)
    yield made
    until(lambda: not made.open)


# --------------------------------------------------------------------- one stream


class Table:
    """What the stream told a table."""

    def __init__(self, changes: ChangeLog) -> None:
        self.changes, self.heard = changes, []

    def joined(self, _stream) -> None:
        self.heard.append("joined")

    def brought(self, number, rows, is_described) -> None:
        self.changes.note(frozenset(), False)
        self.heard.append((number, None if rows is None else len(rows), is_described))

    def lost(self, _stream, why) -> None:
        self.heard.append(why.code)

    def tell(self) -> None:
        pass


class Together:
    """The streams of one database, and the tables that follow them."""

    def __init__(self) -> None:
        self.changes, self.followed = ChangeLog(), []
        self.streams = Streams(self.changes)

    def join(self, table: Table, oid: int = TRADES, member=IN_IT, **options):
        """Return the stream, or why there is none."""
        with self.changes.lock:
            stream, why = self.streams.join(
                table, oid, "p", frozenset({SERVER, PUBLICATION, member}), lambda: "",
                **{"takes_the_last": False, **options})
        if stream is not None:
            self.followed.append((table, stream))
        return stream or why

    def table(self, oid: int = TRADES, member=IN_IT) -> tuple:
        """One that has joined, and its stream."""
        table = Table(self.changes)
        stream = self.join(table, oid, member)
        until(lambda: table.heard == ["joined"])
        return table, stream

    def leave(self, table: Table, stream: Stream) -> None:
        self.followed.remove((table, stream))
        with self.changes.lock:
            self.streams.leave(table, stream)


@pytest.fixture
def together(server):
    made = Together()
    yield made
    for table, stream in [*made.followed]:
        made.leave(table, stream)


def reads(snapshot: str, server: str = "1"):
    """A connection whose transaction begins with this snapshot."""
    return SimpleNamespace(execute=lambda _sql: SimpleNamespace(fetchone=lambda: (snapshot, server)))


@pytest.mark.parametrize("snapshot, entries", [("10:10:", 0), ("10:12:10", 0), ("11:11:", 2), ("12:12:", 3)],
                         ids=["neither", "only the later one", "only the earlier one", "both"])
def test_a_read_has_what_was_told_up_to_the_first_transaction_that_it_does_not_see(server, together, snapshot, entries):
    """The earlier transaction has an entry for each of two tables."""
    _, stream = together.table()
    together.table(BOOKS, ALSO_IN_IT)
    server.send(begin(9), SHAPE, described(BOOKS, {"id": INTEGER}), commit())
    before = together.changes.number
    server.send(*transaction(10, TRADES, BOOKS), *transaction(11))
    assert together.changes.number == before + 3
    sight = stream.sight(reads(snapshot))
    assert (sight.revision, sight.stream) == (before + entries, stream)


def test_a_read_that_is_older_than_the_stream_has_nothing_that_came_since(server, together):
    """It misses a transaction that the stream does not bring, because the stream began after it."""
    server.began = "20:20:"
    with together.changes.lock:
        for _ in range(3):
            together.changes.note(frozenset(), False)
    _, stream = together.table()
    server.send(begin(20), SHAPE, commit(), *transaction(21))
    assert together.changes.number == 5
    assert stream.sight(reads("15:22:15")).revision == 3
    assert stream.sight(reads("22:22:")).revision == 5


def test_a_read_on_another_server_or_after_the_stream_sees_nothing_of_it(server, together):
    table, stream = together.table()
    assert stream.sight(reads("10:10:", "2")) is None
    together.leave(table, stream)
    until(lambda: stream.sight(reads("10:10:")) is None)


def test_which_of_two_reads_sees_more():
    """Two streams can be those of two servers, which number their transactions alike: that tells nothing."""
    one, other = object(), object()

    def compared(first, second, stream=one) -> tuple:
        first, second = Sight(1, Snapshot.parse(first), one), Sight(1, Snapshot.parse(second), stream)
        return first.has_all_of(second), first.is_before(second)

    less, more = (False, True), (True, False)
    assert (compared("10:10:", "11:11:"), compared("11:11:", "10:10:")) == (less, more)
    assert compared("11:11:", "11:11:") == more
    assert compared("10:12:10", "10:12:11") == compared("10:12:11", "10:12:10") == less, "each lacks one"
    assert compared("10:10:", "11:11:", other) == compared("11:11:", "10:10:", other) == (False, False)


def test_the_stream_is_nowhere_new_in_the_middle_of_a_transaction(server, together):
    """How far it has come proves that nothing older is missing. The server is told, and need not keep that."""
    _, stream = together.table()
    server.send(begin(10), SHAPE, insert(TRADES, "1"), alive(500, wants_an_answer=True))
    assert stream.position == 0 == server.connections[0].read_up_to[-1]
    server.send(insert(TRADES, "2"), commit(end=600))
    assert stream.position == 600
    server.send(alive(700, wants_an_answer=True))
    assert stream.position == 700 == server.connections[0].read_up_to[-1]


def test_the_server_is_told_how_far_the_stream_is_also_if_it_does_not_ask(server, together, monkeypatch):
    monkeypatch.setattr(replication, "_ASKS_EVERY", 0.02)
    together.table()
    server.send(alive(700))
    until(lambda: server.connections[0].read_up_to[-1] == 700)


def test_a_table_joins_between_two_transactions(server, together):
    """It is told all of a transaction or nothing."""
    first, _ = together.table()
    second = Table(together.changes)
    server.send(begin(10), SHAPE, insert(TRADES, "1"))
    together.join(second, BOOKS, ALSO_IN_IT)
    server.send(described(BOOKS, {"id": INTEGER}), insert(BOOKS, "1"))
    assert second.heard == []
    server.send(commit())
    server.send(*transaction(11, BOOKS))
    assert first.heard == ["joined", (10, 1, True)] and second.heard == ["joined", (11, 1, False)]


def test_a_table_joins_only_if_the_stream_has_its_changes(server, together):
    _, stream = together.table()
    other, member = Table(together.changes), ("table", "99", "1")
    with together.changes.lock:
        assert not together.streams.has("p", frozenset({member}))
        stream.want(other, BOOKS, frozenset({member}))
    server.send(*transaction(10, BOOKS))
    assert other.heard == []
    with together.changes.lock:
        stream.forget(other)
    server.members = [*server.members, member]
    assert together.join(other, BOOKS, member) is not stream
    until(lambda: other.heard == ["joined"])


def test_a_table_that_was_made_again_joins_again(server, together):
    table, stream = together.table()
    together.join(table, 777)
    until(lambda: table.heard == ["joined", "joined"])
    server.send(begin(10), described(777, {"id": INTEGER}), insert(777, "1"), insert(TRADES, "1"), commit())
    assert table.heard[2:] == [(10, 1, True)]


def test_a_table_that_was_only_described_is_told_so(server, together):
    """It can have other columns, or rights, than before."""
    table, _ = together.table()
    server.send(begin(10), SHAPE, commit())
    assert table.heard[1:] == [(10, 0, True)]


def test_a_transaction_with_too_many_rows_is_told_without_them(server, together, monkeypatch):
    monkeypatch.setattr(replication, "_MOST_ROWS", 3)
    table, _ = together.table()
    server.send(begin(9), SHAPE, commit(), *transaction(10, rows=3), *transaction(11, rows=4))
    assert table.heard[2:] == [(10, 3, False), (11, None, False)]


def test_a_look_is_due_once_many_transactions_were_seen_by_no_read(server, together, monkeypatch):
    """What each read has must be known of every one of them. It ends if no read says so for too long."""
    monkeypatch.setattr(replication, "_MANY_UNSEEN", 2)
    monkeypatch.setattr(replication, "_MOST_UNSEEN", 4)
    table, stream = together.table()
    server.send(*transaction(10), *transaction(11))
    assert stream.crowded_since is None
    server.send(*transaction(12))
    assert stream.crowded_since is not None
    stream.sight(reads("13:13:"))
    assert stream.crowded_since is None
    server.send(*(message for number in range(13, 17) for message in transaction(number)))
    assert table.heard[-1] != "stream_lost" and stream.crowded_since is not None
    server.send(*transaction(17))
    until(lambda: table.heard[-1] == "stream_lost")


def test_a_stream_ends_when_the_server_does_not_answer_any_more(server, together, monkeypatch):
    monkeypatch.setattr(replication, "_SILENT_FOR", 0.4)
    monkeypatch.setattr(replication, "_ASKS_EVERY", 0.02)
    table, _ = together.table()
    for _ in range(12):
        time.sleep(0.05)
        server.send(alive(1))
    assert table.heard == ["joined"]
    until(lambda: table.heard == ["joined", "stream_lost"], seconds=5)


def test_a_stream_that_failed_is_not_tried_again_at_once(server, together):
    server.places = ("1", "10")
    table = Table(together.changes)
    together.join(table)
    until(lambda: table.heard == ["no_spare_slot"])
    assert together.join(table).code == "no_spare_slot" and len(server.connections) == 1
    with together.changes.lock:
        assert together.streams.free("p", False) > now()
        assert together.streams.free("p", True) < now(), "one that may take the last place lacks nothing"
    together.join(table, takes_the_last=True)
    until(lambda: table.heard == ["no_spare_slot", "joined"])


def test_a_stream_that_fails_again_and_again_is_tried_less_often(server, together, monkeypatch):
    """Also if it opens each time, and is lost at once. One that lasted is the first of a new row."""
    monkeypatch.setattr(replication, "_OPENS_WITHIN", 0.02)
    table = Table(together.changes)

    def pause(*, opens: bool, steady: float = 60.0) -> float:
        """How long nobody tries again after one more stream."""
        monkeypatch.setattr(replication, "_STEADY", steady)
        server.waits_at = "" if opens else "CREATE_REPLICATION_SLOT"
        table.heard.clear()
        stream = together.join(table)
        if opens:
            until(lambda: table.heard == ["joined"])
            time.sleep(0.02)
            stream.fail(replication._SILENT)
        until(lambda: table.heard and table.heard[-1] in ("stream_failed", "stream_lost"))
        with together.changes.lock:
            seconds = together.streams.free("p", False) - now()
            together.streams._publications["p"].pace.free = 0.0
        return seconds

    pauses = [pause(opens=False), pause(opens=False), pause(opens=True)]
    assert 0 < pauses[0] < pauses[1] < pauses[2]
    assert pause(opens=True, steady=0.0) < pauses[1]


def test_a_stream_that_nobody_needs_ends_and_is_not_joined_any_more(server, together):
    table, stream = together.table()
    together.leave(table, stream)
    assert together.join(table) is not stream
    until(lambda: table.heard == ["joined", "joined"])
    until(lambda: len(server.open) == 1 and len(server.connections) == 2)


def test_nobody_waits_for_a_slot_that_nobody_needs(server, together):
    server.waits_at = "CREATE_REPLICATION_SLOT"
    table = Table(together.changes)
    stream = together.join(table)
    until(lambda: server.open)
    together.leave(table, stream)
    until(lambda: not server.open)
    assert table.heard == [] and together.streams.free("p", False) < now()


def test_a_stream_covers_nothing_unless_it_runs():
    """A process that was forked has the object, and not its thread."""
    stream = Stream(Streams(ChangeLog()), "p", lambda: "", takes_the_last=False)
    assert not stream.covers(frozenset())


# --------------------------------------------------------------------- one table


def facts(server: dict = {}, columns: tuple = (), **table) -> str:
    """What a look tells of the table ``trades``."""
    shape = columns or ({"name": "id", "type": INTEGER},)
    return json.dumps({
        "server": "1", "replica": False, "wal_level": "logical", "standbys": "", "role": "app", "may_replicate": True,
        "rds": False, "sharded": False, "folds": False, **server,
        "table": {
            "oid": TRADES, "name": "trades", "row": "1", "kind": "r", "persistence": "p", "identity": "f",
            "guarded": False, "parent": False, "can_be_added": None,
            "publication": {"name": "p", "member": [PUBLICATION, IN_IT]}, **table,
            "columns": [{"row": "1", "modifier": -1, "generated": False, "collation": None, "exact": True, **each}
                        for each in shape]}})


class View:
    """Somebody looks at it."""

    backend, needs_every_change = None, True

    def looked_after(self) -> LivePolicy:
        return LivePolicy(refresh_interval=5, max_staleness=60)


class Story:
    """The table ``trades`` with one view that needs every change of it."""

    def __init__(self, server: Server, monkeypatch) -> None:
        self.server, self.changes = server, ChangeLog()
        self.log = self.changes.of(TableIdentity("trades", ("db", "public", "trades")), None)
        self.follower = Follower(self.log, "trades", None)  # it keeps the entries
        self.table, self.view = postgres.table_of(self.log), View()
        self.check = self.new_check()
        self.found = postgres._Look("10:10:", 100, 0.0, 10, 10, facts())  # by the next look
        self.meanwhile = lambda: None  # what happens before it is answered
        monkeypatch.setattr(postgres.PostgresTable, "_ask", lambda *_: (self.meanwhile(), (self.found, None))[1])
        monkeypatch.setattr(postgres, "replication_dsn", lambda *_: "")

    def new_check(self) -> postgres.StreamCheck:
        check = postgres.StreamCheck(self.log)
        check.views.add(self.view)
        return check

    def look(self, token: str = "", **found) -> None:
        self.found = self.found._replace(**({"token": token} if token else {}), **found)
        self.check.run()

    def opened(self) -> "Story":
        """The stream of the table is open and proven."""
        self.look()
        until(lambda: self.table.known.stream is not None)
        self.look()
        self.server.send(begin(9), SHAPE, commit())
        self.look("10:10:")
        self.server.send(alive(100))
        assert self.table.is_live
        self.told()
        return self

    def told(self) -> list:
        """The entries of the log since the last time: the transaction, and the number of its rows if they are known."""
        entries = self.log.since(getattr(self, "_number", 0))
        self._number = self.changes.number
        return [(each.transaction, len(each.transitions) if each.row_deltas_complete else None) for each in entries]

    def close(self) -> None:
        self.check.close()
        self.follower.close()


READ_AGAIN = (None, None)  # an entry after which every view of the table is read again


@pytest.fixture
def story(server, monkeypatch):
    made = Story(server, monkeypatch)
    yield made
    made.close()


def test_a_table_is_live_once_a_look_that_was_asked_after_it_joined_is_proven(story, server):
    """What changed before may not have come with the stream, so every view is read again."""
    story.look()
    assert story.table.known.pending.code == "stream_opening" and not story.table.is_live
    until(lambda: story.table.known.stream is not None)
    assert story.told() == [READ_AGAIN]
    server.send(alive(100))
    assert not story.table.is_live, "the look was asked before"
    story.look(position=300)
    assert not story.table.is_live, "the stream is not there yet"
    server.send(alive(299))
    assert not story.table.is_live
    server.send(alive(300))
    assert story.table.is_live


def test_a_table_that_joins_a_stream_that_runs_waits_for_a_look_too(story, server):
    """The stream has described its columns before, so nothing in it tells that they may be others by now."""
    other = Table(story.changes)
    with story.changes.lock:
        streams = replication.streams_of(story.changes)
        stream, _ = streams.join(other, BOOKS, "p", frozenset({SERVER, PUBLICATION, ALSO_IN_IT}), lambda: "",
                                 takes_the_last=False)
    until(lambda: other.heard == ["joined"])
    server.send(begin(9), SHAPE, insert(TRADES, "1"), commit())
    story.look()
    until(lambda: story.table.known.stream is stream)
    with story.changes.lock:
        streams.leave(other, stream)
    assert story.told() == [READ_AGAIN]
    server.send(*transaction(20, rows=2), alive(100))
    assert story.told() == [] and not story.table.is_live
    story.look("21:21:")
    assert story.told() == [(20, 2)] and story.table.is_live


def test_nothing_is_proven_while_changes_wait_for_a_look(story, server):
    """The views do not have those yet, so they are not newer than before."""
    story.opened()
    before = story.table.as_of
    story.look(position=300)
    server.send(begin(20), SHAPE, insert(TRADES, "1"), commit(), alive(300))
    assert story.table.as_of == before
    story.look("21:21:")
    assert story.table.as_of > before


def test_a_proof_does_not_last(story, monkeypatch):
    story.opened()
    monkeypatch.setattr(postgres, "_PROVEN_WITHIN", 0.05)
    time.sleep(0.1)
    assert not story.table.is_live
    story.look()
    assert story.table.is_live


def test_a_commit_can_be_seen_before_it_is_in_the_log(story):
    """So a look proves only what was committed some time before it."""
    story.opened()
    before = story.table.as_of
    story.look(late=5.0)
    assert story.table.as_of == before
    story.look(late=0.0)
    assert before < story.table.as_of <= now()


def test_a_change_is_told_with_its_transaction(story, server):
    story.opened()
    server.send(*transaction(20, rows=2))
    assert story.told() == [(20, 2)]


def test_what_comes_after_the_table_was_described_waits_for_a_look(story, server):
    """The rows can be of other columns, or of another meaning, until a look tells that nothing is other."""
    story.opened()
    server.send(begin(20), SHAPE, insert(TRADES, "1"), commit(), *transaction(21, rows=2))
    assert story.told() == [] and not story.table.is_live
    assert story.table.wants_a_look_since is not None
    story.look("20:20:")
    assert story.told() == [] and not story.table.is_live, "the look did not see the transaction"
    story.look("22:22:")
    assert story.told() == [(20, 1), (21, 2)]
    assert story.table.is_live and story.table.wants_a_look_since is None


def test_a_look_that_was_asked_before_the_table_was_described_tells_nothing_about_it(story, server):
    story.opened()

    def described_meanwhile() -> None:
        story.meanwhile = lambda: None
        server.send(begin(20), SHAPE, insert(TRADES, "1"), commit())

    story.meanwhile = described_meanwhile
    story.look("21:21:")
    assert story.told() == [] and not story.table.is_live
    story.look()
    assert story.told() == [(20, 1)] and story.table.is_live


@pytest.mark.parametrize("columns", [False, True], ids=["the table", "its columns"])
def test_what_came_since_something_is_other_is_not_counted(story, server, columns):
    """Every view is read again instead."""
    story.opened()
    server.send(begin(20), SHAPE, insert(TRADES, "1"), commit())
    story.look("21:21:", facts=facts(
        row="2", columns=({"name": "id", "type": INTEGER}, {"name": "desk", "type": TEXT}) if columns else ()))
    assert story.told() == [READ_AGAIN]
    assert story.log._kept[-1].redefined == columns
    server.send(*transaction(22))
    assert story.told() == [(22, 1)]


@pytest.mark.parametrize("rows, transactions", [(3, 1), (1, 3)])
def test_too_many_changes_are_not_kept_while_a_look_is_due(story, server, monkeypatch, rows, transactions):
    monkeypatch.setattr(postgres, "_MOST_HELD", 2)
    story.opened()
    server.send(begin(20), SHAPE, commit(), *(
        message for number in range(transactions) for message in transaction(21 + number, rows=rows)))
    assert story.table._held == []
    story.look("30:30:")
    assert story.told() == [READ_AGAIN]
    server.send(*transaction(30))
    assert story.told() == [(30, 1)]


def test_a_table_whose_stream_is_lost_is_read_again_and_not_live(story, server):
    story.opened()
    story.table.known.stream.fail(replication._SILENT)
    until(lambda: story.table.known.stream is None)
    assert story.told() == [READ_AGAIN]
    assert not story.table.is_live and story.table.known.pending.code == "stream_lost"
    assert not story.table.is_followed


def test_a_server_that_was_replaced_can_be_behind_the_old_one(story, server):
    """Its log starts lower. What proved something about the old one does not stand in the way."""
    story.opened()
    story.look(position=9000)
    server.started, server.members = "2", [("server", "2", ""), *server.members[1:]]
    story.look("5:5:", position=50, facts=facts({"server": "2"}))
    until(lambda: len(server.connections) == 2 and story.table.known.stream is not None)
    story.look(position=60)
    server.send(alive(60))
    assert story.table.is_live


@pytest.mark.parametrize(("other", "pending"), [
    ({"identity": "d"}, None), ({"oid": 777}, "stream_opening"),
    ({"publication": {"name": "p", "member": [PUBLICATION, ("table", "8", "2")]}}, "stream_opening"),
], ids=["it has a gap", "it was made again", "it was added to the publication again"])
def test_a_stream_that_does_not_have_the_table_any_more_is_left(story, server, other, pending):
    """Until another one has it, if there can be one, the table is not live, and everybody knows why."""
    story.opened()
    server.waits_at = "CREATE_REPLICATION_SLOT"
    story.look(facts=facts(**other))
    known = story.table.known
    assert known.stream is None and not story.table.is_live
    assert (known.pending.code if known.pending is not None else None) == pending
    until(lambda: server.connections[0].is_closed)
    assert story.table.is_followed == (pending is not None)


def test_the_stream_ends_when_no_view_needs_it(story, server):
    story.opened()
    story.view.needs_every_change = False
    story.check.run()
    until(lambda: not server.open)
    assert story.table.known.sleeps


def test_only_the_check_of_now_ends_the_stream(story, server):
    """The settings of a table can change, and then the views have another check before the first one is closed."""
    story.opened()
    before, story.check = story.check, story.new_check()
    story.check.run()
    before.close()
    server.send(*transaction(20))
    assert story.told() == [(20, 1)] and story.table.is_followed
    story.check.close()
    until(lambda: not server.open)


def test_a_look_tells_the_stream_what_it_saw(story, server, monkeypatch):
    story.opened()
    monkeypatch.setattr(replication, "_MANY_UNSEEN", 1)
    server.send(*transaction(20), *transaction(21))
    assert story.table.wants_a_look_since is not None
    story.look("22:22:")
    assert story.table.wants_a_look_since is None


def test_what_a_look_tells_of_the_columns():
    """Which ones only the database compares, and whose letters are not folded as in Python."""
    columns = (
        {"name": "id", "type": INTEGER}, {"name": "code", "type": TEXT, "collation": "C"},
        {"name": "name", "type": TEXT, "collation": "default"}, {"name": "city", "type": TEXT, "collation": "en-x-icu"},
        {"name": "word", "type": TEXT, "collation": "any_case", "exact": False},
        {"name": "twice", "type": INTEGER, "generated": True}, {"name": "blob", "type": 17})
    for folds in False, True:
        told = postgres._facts_of(facts({"folds": folds}, columns), "trades", None)
        assert told.gaps == () and told.comparing.by_sql == {"word", "twice", "blob"}
        assert told.comparing.unfolded == {"city", "word"} | (set() if folds else {"name"})


def test_a_stream_of_another_server_does_not_have_the_table():
    here, there = (postgres._facts_of(facts({"server": number}), "trades", None).member for number in "12")
    assert SERVER in here and here != there and here - there == {SERVER}


def test_a_question_that_the_server_does_not_know_is_asked_once(monkeypatch):
    """An old server, or another database that speaks its language, has less to tell."""
    asked = []

    class Unknown(Exception):
        sqlstate = "42883"

    def row(sql, names):
        asked.append(sql)
        if names is not None:  # the first one is about the table too
            raise Unknown
        return "10:10:", 100

    monkeypatch.setattr(postgres, "_question", lambda _: nullcontext((row, 90600, None)))
    table = postgres.PostgresTable(ChangeLog().of(TableIdentity("trades", ("db", "public", "trades")), None))
    assert {table._ask(None)[0][:2] for _ in range(3)} == {("10:10:", 100)}
    assert len(asked) == 4 and asked[1:] == [postgres._STATE] * 3
