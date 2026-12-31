"""The change stream of a PostgreSQL publication: every transaction that changes its tables, as the server sends it.

All the tables of a publication that live views follow share one :class:`Stream`: one connection, one temporary
replication slot, which the server drops with the connection, and one thread, which does everything with both.

What a view has is told by transactions, never by positions in the server's log. A stream begins at a snapshot, and
brings every transaction that this snapshot does not see. A read knows by a snapshot of its own which transactions it
sees (:meth:`Stream.sight`). Either can be ahead of the other: a transaction is sent as soon as it is in the log, which
can be before anybody else sees it, and a read can see one that is still on its way.

What the threads share is kept under the lock of the change log. A method that expects it to be held says so.
"""

from __future__ import annotations

from contextlib import ExitStack
import logging
import math
import selectors
import socket
from struct import pack, unpack_from
import threading
import time
from typing import (
    TYPE_CHECKING,
    Any,
    Callable,
    Dict,
    FrozenSet,
    Iterator,
    List,
    NamedTuple,
    Optional,
    Protocol,
    Set,
    Tuple,
)
import uuid

from psycopg import pq

from .eligibility import Reason
from .freshness import now
from .pgoutput import Committed, Decoder, Snapshot
from .scheduler import Pace

if TYPE_CHECKING:
    from .changes import ChangeLog, Transition

__all__ = [
    "NAME", "NO_ROOM", "PLACES", "SERVER", "SETTINGS", "SPARE", "Followed", "Member", "Sight", "Stream", "Streams",
    "no_room", "streams_of",
]

_LOGGER = logging.getLogger(__name__)

NAME = "pivot_live"  # by which the server knows the connection of a stream, and its slot
SPARE = 2  # replication slots, and WAL senders, that a stream leaves free for other programs
# How the values are written (``live.pgoutput`` reads them), and how long the server waits, when it makes a slot, for
# each of the transactions that are open then.
SETTINGS = ("-c datestyle=ISO -c intervalstyle=postgres -c extra_float_digits=3 -c timezone=UTC -c statement_timeout=0 "
            "-c lock_timeout=30s")
_OPENS_WITHIN = 60.0  # seconds
_STEADY = 60.0  # a stream that lived so long did not fail for the reason of the one before
_ASKS_EVERY = 1.0  # how far the server is
_SILENT_FOR = 60.0  # while it reads a large transaction of other tables it does not answer
_MOST_ROWS = 10_000  # of a table in one transaction. If there are more, it is read again instead
_MANY_UNSEEN, _MOST_UNSEEN = 10_000, 100_000  # transactions that no read has seen yet

_CLOCK_STARTS = 946_684_800  # the one of PostgreSQL, on 2000-01-01, in seconds since 1970

# Something that makes the changes of a table a part of the stream. A row of the catalog that is written again gets
# another number (xmin), so what is the same at two moments was the same all the time between them.
Member = Tuple[str, ...]
SERVER = "(extract(epoch FROM pg_postmaster_start_time()) * 1000000)::bigint::text"  # this start of the server
_MEMBERS = f"""
    SELECT 'server', {SERVER}, '' UNION ALL
    SELECT 'publication', p.oid::text, p.xmin::text FROM pg_publication p WHERE p.pubname = {{name}} UNION ALL
    SELECT 'table', r.oid::text, r.xmin::text FROM pg_publication_rel r JOIN pg_publication p ON p.oid = r.prpubid
        WHERE p.pubname = {{name}}
"""  # nosec B608
_SCHEMAS = """ UNION ALL
    SELECT 'schema', s.oid::text, s.xmin::text FROM pg_publication_namespace s
        JOIN pg_publication p ON p.oid = s.pnpubid WHERE p.pubname = {name}
"""  # from PostgreSQL 15 on
_SIGHT = f"SELECT txid_current_snapshot()::text, {SERVER}"
# How many replication slots and WAL senders are free. A stream that is being opened asks too. It counts its own places,
# and of the others that are being opened only those that came first: of several processes that start at the same
# moment, as many go on as there is room for.
PLACES = f"""
    WITH senders AS (
        SELECT s.pid, s.backend_start, s.application_name IS NOT DISTINCT FROM '{NAME}' AND NOT EXISTS (
            SELECT FROM pg_replication_slots r WHERE r.active_pid = s.pid) AS has_no_slot_yet
        FROM pg_stat_replication s)
    SELECT current_setting('max_replication_slots')::int - (SELECT count(*) FROM pg_replication_slots)::int
            - (count(*) FILTER (WHERE has_no_slot_yet))::int AS slots,
        current_setting('max_wal_senders')::int - count(*)::int AS senders
    FROM senders s WHERE NOT has_no_slot_yet OR NOT EXISTS (
        SELECT FROM senders own WHERE own.pid = pg_backend_pid()
            AND (own.backend_start, own.pid) < (s.backend_start, s.pid))
"""  # nosec B608

_FAILURES = {
    "53400": Reason("no_free_slot", "The server has no free replication slot for the change stream",
                    "Raise max_replication_slots, and max_wal_senders with it, then restart the server"),
    "55P03": Reason(
        "open_transaction", "A transaction that stays open on the server keeps the change stream from starting",
        "End it: SELECT pid, state, xact_start, query FROM pg_stat_activity WHERE xact_start IS NOT NULL "
        "ORDER BY xact_start, or look in pg_prepared_xacts"),
}
_SILENT = Reason("stream_lost", "The change stream does not answer any more")
_TOO_MUCH = Reason("stream_lost", "No read has told for a long time which changes it has")
NO_ROOM = "no_spare_slot"


def no_room(slots: int, senders: int) -> Optional[Reason]:
    """Why a stream may not be open if it leaves only so many replication slots and WAL senders free, for the replicas
    and the other consumers of the server. None if it may."""
    short = [name for name, free in (("max_replication_slots", slots), ("max_wal_senders", senders)) if free < SPARE]
    if not short:
        return None
    return Reason(
        NO_ROOM, f"The change stream leaves {SPARE} replication slots and {SPARE} WAL senders of the server free for "
        "other programs, and there are not enough",
        f"Raise {' and '.join(short)}, then restart the server, or call configure_live() with mode='exact', which "
        "takes the last ones")


class Sight(NamedTuple):
    """What a read sees of the changes that a stream brings."""

    revision: int  # every change up to this number
    snapshot: Snapshot  # tells which later ones
    stream: "Stream"

    def has_all_of(self, other: "Sight") -> bool:
        """Whether everything that ``other`` sees is seen here too."""
        return self.stream is other.stream and self.snapshot.sees_all_of(other.snapshot)

    def is_before(self, other: "Sight") -> bool:
        """Whether ``other`` can see something of the same stream that is not seen here."""
        return self.stream is other.stream and not self.has_all_of(other)


class Followed(Protocol):
    """A table that live views follow. All but :meth:`tell` is called with the lock of the change log held."""

    def joined(self, stream: "Stream") -> None:
        """From now on it is told every transaction that changes the table."""

    def brought(self, transaction: int, rows: Optional[Tuple["Transition", ...]], described: bool) -> None:
        """A transaction changed the table: these ``rows``, or None if they are not known. ``described``: something
        about the table can be other than before."""

    def lost(self, stream: "Stream", why: Reason) -> None:
        """``stream`` tells nothing any more."""

    def tell(self) -> None:
        """Pass the news on."""


class _Ended(Exception):
    """The stream ends: for ``why``, or because no table needs it."""

    def __init__(self, why: Optional[Reason] = None) -> None:
        super().__init__(why.detail if why is not None else "no table needs it")
        self.why = why


class _Server:
    """A replication connection. Only the thread that opened it uses it."""

    def __init__(self, dsn: str, bell: socket.socket) -> None:
        self._bell, self._ready = bell, selectors.DefaultSelector()
        self._connection: Any = pq.PGconn.connect(dsn.encode())
        try:
            if self._connection.status != pq.ConnStatus.OK:
                raise _Ended(Reason(
                    "stream_failed", f"The server accepts no replication connection: {self._said()}",
                    "See max_wal_senders and pg_hba.conf on the server"))
            self._ready.register(self._connection.socket, selectors.EVENT_READ)
            self._ready.register(bell, selectors.EVENT_READ)
        except BaseException:
            self.close()
            raise

    def _said(self) -> str:
        return bytes(self._connection.error_message).decode("utf-8", "replace").strip()

    @property
    def version(self) -> int:
        return int(self._connection.server_version)

    def close(self) -> None:
        self._ready.close()
        self._connection.finish()

    def wait(self, seconds: float) -> None:
        """Until the server sends something, somebody rings, or the time is over."""
        for key, _ in self._ready.select(max(0.0, seconds)):
            if key.fileobj is self._bell:
                self._bell.recv(4096)
        self._connection.consume_input()

    def ask(self, sql: str, still_wanted: Callable[[], None]) -> List[Tuple[str, ...]]:
        """The rows that ``sql`` returns. ``still_wanted`` raises to stop waiting for them."""
        self._connection.send_query(sql.encode())
        rows: List[Tuple[str, ...]] = []
        while True:
            while self._connection.is_busy():
                still_wanted()
                self.wait(_ASKS_EVERY)
            result = self._connection.get_result()
            if result is None or result.status == pq.ExecStatus.COPY_BOTH:
                return rows
            if result.status not in (pq.ExecStatus.COMMAND_OK, pq.ExecStatus.TUPLES_OK):
                state = bytes(result.error_field(pq.DiagnosticField.SQLSTATE) or b"").decode()
                raise _Ended(_FAILURES.get(state) or Reason(
                    "stream_failed", f"The server starts no change stream: {self._said()}"))
            rows = [tuple(bytes(result.get_value(row, column) or b"").decode() for column in range(result.nfields))
                    for row in range(result.ntuples)]

    def received(self) -> Iterator[bytes]:
        """The messages that have arrived."""
        while True:
            size, data = self._connection.get_copy_data(1)
            if size > 0:
                yield bytes(data)
            elif size == 0:
                return
            else:
                self._connection.get_result()
                raise _Ended(Reason("stream_lost", f"The server ended the change stream: {self._said()}"))

    def acknowledge(self, position: int) -> None:
        """Everything up to ``position`` is done with, so the server need not keep it. It answers how far it is."""
        clock = int((time.time() - _CLOCK_STARTS) * 1_000_000)
        self._connection.put_copy_data(pack("!cQQQQB", b"r", position, position, position, clock, 1))
        self._connection.flush()


class Stream:
    """The changes of one publication for the tables that need them. It ends when none does, or when the server or the
    connection fails, and does not come back."""

    def __init__(
        self, streams: "Streams", publication: str, dsn: Callable[[], str], *, takes_the_last: bool,
    ) -> None:
        self.publication = publication
        self._takes_the_last = takes_the_last  # place that the server has
        self.position = 0  # up to here in the server's log, every change of the publication was told
        self._streams, self._changes = streams, streams.changes
        self._bell, self._rung = socket.socketpair()
        self._bell.setblocking(False)
        self._thread = threading.Thread(target=self._run, args=(dsn,), name="pivot-live-stream", daemon=True)
        self._failure: Optional[Reason] = None  # that somebody else than the thread found
        self._wanted: Dict[Followed, Tuple[int, FrozenSet[Member]]] = {}  # with the object id of each table
        self._told: Dict[Followed, int] = {}  # those that have joined
        self._members: Optional[FrozenSet[Member]] = None  # what belongs to the publication, once the stream is open
        self._began = Snapshot(0, 0, frozenset())
        self._began_after = 0  # the number of the last change then
        self._server = ""
        self._latest = self._began  # the snapshot of the last read
        self._unseen: Dict[int, int] = {}  # the transactions that no read has seen, and the number of their first entry
        self.crowded_since: Optional[float] = None  # there are many of them, so a look is due

    # ------------------------------------------------------------- the caller holds the lock of the change log

    def start(self) -> None:
        self._thread.start()

    def covers(self, member: FrozenSet[Member]) -> bool:
        """Whether every change of a table comes with it that is in the publication because of ``member``. That is
        known once it is open."""
        return self._thread.is_alive() and (self._members is None or member <= self._members)

    def want(self, table: Followed, oid: int, member: FrozenSet[Member]) -> None:
        if self._wanted.get(table) != (oid, member):
            self._wanted[table] = oid, member
            self._ring()

    def forget(self, table: Followed) -> bool:
        """``table`` needs nothing any more. Whether another one does."""
        self._wanted.pop(table, None)
        self._told.pop(table, None)
        self._ring()
        return bool(self._wanted)

    def fail(self, why: Reason) -> None:
        self._failure = why
        self._ring()

    def saw(self, snapshot: Snapshot) -> None:
        """A read had this ``snapshot``. Every later one sees as much."""
        self._unseen = {each: number for each, number in self._unseen.items() if not snapshot.sees(each)}
        self.crowded_since = None
        if snapshot.after > self._latest.after:
            self._latest = snapshot

    def _ring(self) -> None:
        try:
            self._bell.send(b"\0")
        except OSError:  # it has rung often enough, or the stream is over
            pass

    # ------------------------------------------------------------- for a read

    def sight(self, connection: Any) -> Optional[Sight]:
        """What the transaction sees that begins with this question on ``connection``. None if it is not one of the
        server that sends the changes, or if there is no stream any more."""
        with self._changes.lock:
            if self._members is None:
                return None
            number, unseen = self._changes.number, dict(self._unseen)
        text, server = connection.execute(_SIGHT).fetchone()
        if server != self._server:
            return None
        snapshot = Snapshot.parse(text)
        missing = [first for transaction, first in unseen.items() if not snapshot.sees(transaction)]
        if not snapshot.sees_all_of(self._began):  # it misses one that the stream does not bring
            missing.append(self._began_after + 1)
        with self._changes.lock:
            self.saw(snapshot)
        return Sight(min([number, *(first - 1 for first in missing)]), snapshot, self)

    # ------------------------------------------------------------- the thread

    def _run(self, dsn: Callable[[], str]) -> None:
        why: Optional[Reason] = None
        try:
            with ExitStack() as closing:
                server = _Server(dsn(), self._rung)
                closing.callback(server.close)
                self._open(server)
                self._follow(server)
        except _Ended as ended:
            why = ended.why
        except Exception as exc:  # noqa: BLE001 - whatever it is, nothing is told any more
            _LOGGER.debug("a change stream failed", exc_info=True)
            why = Reason("stream_lost", f"The change stream failed: {type(exc).__name__}: {exc}")
        finally:
            self._end(why)

    def _open(self, server: _Server) -> None:
        """Make the slot. The changes begin at the snapshot of the transaction that makes it."""
        until = now() + _OPENS_WITHIN

        def still_wanted() -> None:
            if not self._wanted:
                raise _Ended
            if now() > until:
                raise _Ended(Reason("stream_failed", f"The server started no change stream within {_OPENS_WITHIN:g} s"))

        if not self._takes_the_last:
            (slots, senders), = server.ask(PLACES, still_wanted)
            why = no_room(int(slots), int(senders))
            if why is not None:
                raise _Ended(why)
        name, slot = _literal(self.publication), f"{NAME}_{uuid.uuid4().hex[:16]}"
        members = _MEMBERS + (_SCHEMAS if server.version >= 150000 else "")
        published = server.ask(members.format(name=name), still_wanted)  # before the first change that is sent
        server.ask("BEGIN READ ONLY ISOLATION LEVEL REPEATABLE READ", still_wanted)
        server.ask(f'CREATE_REPLICATION_SLOT "{slot}" TEMPORARY LOGICAL pgoutput USE_SNAPSHOT', still_wanted)
        (snapshot, started), = server.ask(_SIGHT, still_wanted)
        server.ask("COMMIT", still_wanted)
        with self._changes.lock:
            self._began = self._latest = Snapshot.parse(snapshot)
            self._began_after, self._server = self._changes.number, started
        quoted = _literal('"' + self.publication.replace('"', '""') + '"')
        server.ask(f'START_REPLICATION SLOT "{slot}" LOGICAL 0/0 (proto_version \'1\', publication_names {quoted})',
                   still_wanted)
        with self._changes.lock:
            self._members = frozenset(published)
            self._streams.opened(self)

    def _follow(self, server: _Server) -> None:
        decoder, heard, asked = Decoder(_MOST_ROWS), now(), -math.inf
        while True:
            if self._failure is not None or not self._wanted:
                raise _Ended(self._failure)
            news: Set[Followed] = set()
            if decoder.is_between:
                self._take_in(decoder, news)
            has_to_answer = False
            for message in server.received():
                heard, end = now(), 0
                if message[:1] == b"w":  # after three positions and a clock
                    committed = decoder.read(message[25:])
                    if committed is not None:
                        self._tell(committed, news)
                    end = decoder.end
                elif message[:1] == b"k":
                    end, _, wants = unpack_from("!QQB", message, 1)
                    has_to_answer = has_to_answer or bool(wants)
                if decoder.is_between:
                    self.position = max(self.position, end)
            for table in news:
                table.tell()
            moment = now()
            if moment - heard > _SILENT_FOR:
                raise _Ended(_SILENT)
            if has_to_answer or moment - asked >= _ASKS_EVERY:
                server.acknowledge(self.position)
                asked = moment
            server.wait(asked + _ASKS_EVERY - moment)

    def _take_in(self, decoder: Decoder, news: Set[Followed]) -> None:
        """Between two transactions, the tables that want the changes from now on join."""
        with self._changes.lock:
            for table, (oid, member) in self._wanted.items():
                if self._told.get(table) != oid and self.covers(member):
                    self._told[table] = oid
                    table.joined(self)
                    news.add(table)
            decoder.followed = set(self._told.values())

    def _tell(self, committed: Committed, news: Set[Followed]) -> None:
        with self._changes.lock:
            transaction = self._latest.whole(committed.transaction)
            self._unseen[transaction] = self._changes.number + 1  # before any entry of it
            if len(self._unseen) > _MANY_UNSEEN and self.crowded_since is None:
                self.crowded_since = now()
            if len(self._unseen) > _MOST_UNSEEN:
                raise _Ended(_TOO_MUCH)
            for table, oid in self._told.items():
                if oid in committed.changes or oid in committed.described:
                    table.brought(transaction, committed.changes.get(oid, ()), oid in committed.described)
                    news.add(table)

    def _end(self, why: Optional[Reason]) -> None:
        with self._changes.lock:  # as whoever rings has it
            self._bell.close()
            self._rung.close()
            failures = self._streams.ended(self, why)
            tables = {*self._wanted, *self._told}
            self._wanted, self._told, self._unseen, self._members = {}, {}, {}, None
            for table in tables:
                table.lost(self, why or _SILENT)
        if why is not None:
            _LOGGER.log(
                logging.WARNING if failures <= 1 else logging.DEBUG,
                "The change stream of the publication %s ended: %s. Its tables are read again at an interval until "
                "there is another one.", self.publication, why.detail)
        for table in tables:
            table.tell()


class _Publication:
    """The stream of one publication, if it has one, and when it may have another one."""

    def __init__(self) -> None:
        self.stream: Optional[Stream] = None
        self.pace = Pace(share=1.0)
        self.opened_at = math.inf
        self.why: Optional[Reason] = None  # the last one failed

    def free(self, takes_the_last: bool) -> float:
        """When it may have another one, after some that failed."""
        if takes_the_last and self.why is not None and self.why.code == NO_ROOM:
            return -math.inf  # what those lacked is not needed
        return self.pace.free


class Streams:
    """The change streams of one database: one for each publication, as long as a table needs it. The caller holds the
    lock of the change log."""

    def __init__(self, changes: "ChangeLog") -> None:
        self.changes = changes
        self._publications: Dict[str, _Publication] = {}

    def has(self, publication: str, member: FrozenSet[Member]) -> bool:
        """Whether a table that is in ``publication`` because of ``member`` can join a stream that there is."""
        known = self._publications.get(publication)
        return known is not None and known.stream is not None and known.stream.covers(member)

    def join(
        self, table: Followed, oid: int, publication: str, member: FrozenSet[Member], dsn: Callable[[], str],
        *, takes_the_last: bool,
    ) -> Tuple[Optional[Stream], Optional[Reason]]:
        """The stream that is going to tell ``table`` what changes. If there can be none for now, why the last one
        failed. ``dsn`` gives what opens a connection for one, and ``takes_the_last`` is whether that may be the last
        place that the server has."""
        known = self._publications.setdefault(publication, _Publication())
        stream = known.stream
        if stream is None or not stream.covers(member):  # another one replaces it, and its tables move over
            if known.free(takes_the_last) > now():
                return None, known.why
            stream = known.stream = Stream(self, publication, dsn, takes_the_last=takes_the_last)
            stream.want(table, oid, member)
            stream.start()
        stream.want(table, oid, member)
        return stream, None

    def free(self, publication: str, takes_the_last: bool) -> float:
        """When there may be another stream of ``publication``, after some that failed."""
        known = self._publications.get(publication)
        return known.free(takes_the_last) if known is not None else -math.inf

    def leave(self, table: Followed, stream: Stream) -> None:
        known = self._publications[stream.publication]
        if not stream.forget(table) and known.stream is stream:
            known.stream = None

    def opened(self, stream: Stream) -> None:
        known = self._publications[stream.publication]
        if known.stream is stream:
            known.opened_at, known.why = now(), None

    def ended(self, stream: Stream, why: Optional[Reason]) -> int:
        """How many streams of this publication have failed one after the other."""
        known, moment = self._publications[stream.publication], now()
        if known.stream is stream:
            known.stream = None
            if why is not None:
                if moment - known.opened_at > _STEADY:
                    known.pace.failures = 0
                known.opened_at, known.why = math.inf, why
                known.pace.failed(moment, moment)
        return known.pace.failures


def streams_of(changes: "ChangeLog") -> Streams:
    """Those of the database whose changes are in ``changes``. The caller holds its lock."""
    if changes.streams is None:
        changes.streams = Streams(changes)
    return changes.streams


def _literal(text: str) -> str:
    return "'" + text.replace("'", "''") + "'"
