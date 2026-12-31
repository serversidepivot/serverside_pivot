"""What makes a PostgreSQL table exact: a change stream tells every row that changes in it (``live.replication``).

The server has to be set up for that. One statement, the *look*, asks for everything that matters, in one state of the
database: when a view is opened, and every few seconds as long as somebody looks at one. What is missing is told with
the command that adds it. Nothing on the server is changed from here: a stream has a temporary replication slot, which
is gone when nobody looks at an exact view of its tables any more.

The look has the token that tells the views that are read again whether something was committed. For the exact ones it
proves two things: that the table is still the one that the stream tells about, and that the stream keeps up. It says
how far the log of the server goes, and once the stream has come to that point, nothing older is missing.
"""

from __future__ import annotations

from collections import deque
from contextlib import contextmanager
from functools import partial
import json
import math
import threading
from typing import Any, Callable, Deque, FrozenSet, Iterator, List, NamedTuple, Optional, Set, Tuple

from ..backends.table_identity import TableIdentity
from ..core.connection import first_row
from ..core.postgres import CHANGED, SUPPLIED, beside, replication_dsn, why_alone
from ..streaming.record_reader import Comparing
from ..util.sql_builder import quote_ident
from .changes import TableLog, Transition
from .checks import TokenCheck, Viewed
from .eligibility import Reason
from .freshness import now
from .pgoutput import READ_AS, Snapshot
from .replication import (
    NAME, NO_ROOM, PLACES, SERVER, SETTINGS, SPARE, Member, Sight, Stream, no_room, streams_of)
from .scheduler import NEVER

__all__ = ["Facts", "Known", "PostgresTable", "StreamCheck", "is_plain", "known_of", "note_of", "table_of"]

_LOOKS_EVERY = 5.0  # seconds, at most, while an exact view needs the stream
_LOOKS_AGAIN = 0.1  # while something may be other about the table
_KNOWN_FOR = 1.0  # a view that is opened later looks again
_PROVEN_WITHIN = 15.0  # a figure is live only if the stream is known to have kept up so lately
_MOST_HELD = 10_000  # rows, and transactions
_OWN_PUBLICATION = "pivot_live"

# With everything that inherits from the table, such as its partitions: one can be a table of another server. Which rows
# a policy of the database shows can depend on the time.
_PLAIN = """
    WITH RECURSIVE parts(oid) AS (
        SELECT c.oid FROM pg_class c JOIN pg_namespace n ON n.oid = c.relnamespace
        WHERE n.nspname = %s AND c.relname = %s
        UNION SELECT i.inhrelid FROM pg_inherits i JOIN parts ON i.inhparent = parts.oid)
    SELECT bool_and(c.relkind IN ('r', 'p', 'm') AND NOT c.relrowsecurity)
    FROM parts JOIN pg_class c ON c.oid = parts.oid
"""
# The transactions that are over. It is another one after each commit that wrote something, in whichever table. A
# replica only has the position up to which it follows its primary.
_TOKEN = """
SELECT CASE WHEN pg_is_in_recovery() THEN pg_last_wal_replay_lsn()::text ELSE txid_current_snapshot()::text END"""  # nosec B105
# How far the log of the server goes. After a crash the last commits can be gone, and their numbers are given again, but
# the log goes on from where it was.
_STATE = f"{_TOKEN}, CASE WHEN NOT pg_is_in_recovery() THEN (pg_current_wal_flush_lsn() - '0/0')::bigint END"
# Rows of the catalogs are named with their xmin, as in ``replication.Member``.
_LOOK = f"""{_STATE},
  3 * extract(epoch FROM current_setting('wal_writer_delay')::interval)::float8, places.slots, places.senders,
  jsonb_build_object(
    'server', {SERVER}, 'replica', pg_is_in_recovery(), 'wal_level', current_setting('wal_level'),
    'standbys', current_setting('synchronous_standby_names'), 'role', session_user, 'may_replicate', EXISTS (
      SELECT FROM pg_roles r WHERE (r.rolname = session_user AND (r.rolreplication OR r.rolsuper))
        OR (r.rolname = 'rds_replication' AND pg_has_role(session_user, r.oid, 'member'))),
    'rds', EXISTS (SELECT FROM pg_roles WHERE rolname = 'rds_replication'),
    'sharded', EXISTS (SELECT FROM pg_extension WHERE extname = 'citus'),
    'folds', lower('ABCDEFGHIJKLMNOPQRSTUVWXYZ') = 'abcdefghijklmnopqrstuvwxyz',
    'table', (
      SELECT jsonb_build_object('oid', c.oid::bigint, 'name', c.relname, 'row', c.xmin::text, 'kind', c.relkind,
        'persistence', c.relpersistence, 'identity', c.relreplident, 'guarded', c.relrowsecurity,
        'parent', c.relkind = 'p' OR EXISTS (SELECT FROM pg_inherits i WHERE i.inhparent = c.oid),
        'columns', (
          SELECT jsonb_agg(jsonb_build_object('name', a.attname, 'row', a.xmin::text, 'type', a.atttypid::bigint,
            'modifier', a.atttypmod, 'generated', a.attgenerated <> '', 'collation', l.collname,
            'exact', coalesce(l.collisdeterministic, true)) ORDER BY a.attnum)
          FROM pg_attribute a LEFT JOIN pg_collation l ON l.oid = a.attcollation
          WHERE a.attrelid = c.oid AND a.attnum > 0 AND NOT a.attisdropped),
        'can_be_added', (
          SELECT p.pubinsert AND p.pubupdate AND p.pubdelete AND p.pubtruncate AND NOT p.puballtables
            AND NOT (p.pubviaroot AND c.relispartition)
            AND NOT EXISTS (SELECT FROM pg_publication_rel r WHERE r.prpubid = p.oid AND r.prrelid = c.oid)
          FROM pg_publication p WHERE p.pubname = %s),
        'publication', (
          SELECT jsonb_build_object('name', p.pubname, 'member', jsonb_build_array(
            jsonb_build_array('publication', p.oid::text, p.xmin::text), m.part))
          FROM pg_publication p CROSS JOIN LATERAL (
            SELECT 1 AS choice, jsonb_build_array('table', r.oid::text, r.xmin::text) AS part FROM pg_publication_rel r
              WHERE r.prpubid = p.oid AND r.prrelid = c.oid {{whole}}
            {{schemas}}
            UNION ALL SELECT 3, NULL WHERE p.puballtables) m
          WHERE p.pubinsert AND p.pubupdate AND p.pubdelete AND p.pubtruncate
            AND NOT (p.pubviaroot AND c.relispartition)
          ORDER BY m.choice, (SELECT count(*) FROM pg_publication_rel r WHERE r.prpubid = p.oid), p.pubname LIMIT 1))
      FROM pg_class c JOIN pg_namespace n ON n.oid = c.relnamespace WHERE n.nspname = %s AND c.relname = %s))::text
FROM ({PLACES}) AS places
"""  # nosec B608
# From PostgreSQL 15 on, a publication can have some rows or columns of a table only, and whole schemas.
_WHOLE = "AND r.prqual IS NULL AND r.prattrs IS NULL"
_SCHEMAS = """
            UNION ALL SELECT 2, jsonb_build_array('schema', s.oid::text, s.xmin::text) FROM pg_publication_namespace s
              WHERE s.pnpubid = p.oid AND s.pnnspid = c.relnamespace
"""

_ALONE = {
    SUPPLIED: Reason(
        "connection_supplied", "The adapter was given an open connection, and the change stream needs one of its own",
        "Give create_tanstack_adapter() the connection string instead of a connection"),
    CHANGED: Reason(
        "session_changed", "SQL may have changed the session of the adapter's connection, so another one may not see "
        "the same", "Put its settings in the connection string, and declare functions without side effects IMMUTABLE "
        "or STABLE"),
}
_TOO_OLD = Reason("old_server", "The server does not tell what a change stream needs", "Use PostgreSQL 13 or newer")
_NOT_A_TABLE = Reason("not_a_table", "It is not a permanent table of the database, so its changes are not told",
                      "Open the pivot on a table")
_REPLICA = Reason("replica", "The server is a replica, which has no change stream for its tables",
                  "Connect to the primary server")
_SHARDED = Reason("sharded", "Citus keeps the rows of its tables on other servers")
_PARENT = Reason("has_children", "Other tables are parts of it, or inherit from it, and the change stream tells their "
                 "changes as their own", "Open the pivot on one of them")
_GUARDED = Reason(
    "row_security", "The table has row security, which the change stream does not apply",
    "Let the application limit the rows of a viewer instead, with rowSecurity in the policy of the table")
_STANDBYS = Reason(
    "every_standby_waits", "synchronous_standby_names has a '*', so every commit would wait for the change stream",
    "Name the standby servers in synchronous_standby_names")
_HAS_A_TOKEN = Reason("change_token", "configure_live() has a change_token, which is for tables that are read again",
                      "Call configure_live() without a change_token")
_OPENING = Reason("stream_opening", "The change stream of the table is being opened",
                  "If that lasts, end the transactions that stay open on the server (see pg_stat_activity and "
                  "pg_prepared_xacts)")
_NO_CONNECTION = Reason("no_connection", "PostgreSQL gives the engine no other connection for now",
                        "See max_connections on the server")


def is_plain(backend: Any, table: TableIdentity) -> bool:
    """Whether the rows of ``table`` change only when something is committed. If it is gone, that brings it back."""
    if table.location is None:
        return False
    *_, schema, name = table.location
    plain = first_row(backend, _PLAIN, (schema, name))
    return plain is not None and plain[0] is not False


class Facts(NamedTuple):
    """What a look tells of a table. As long as nothing in ``told`` changes, the stream tells every change of it."""

    told: str
    gaps: Tuple[Reason, ...]  # why there can be no stream for it
    oid: int = 0
    columns: Tuple[Tuple[Any, ...], ...] = ()
    publication: str = ""
    member: FrozenSet[Member] = frozenset()  # what makes it a table of the publication
    comparing: Comparing = Comparing()


class Known(NamedTuple):
    """What the views of a table decide by. It is replaced when anything in it changes."""

    facts: Facts
    stream: Optional[Stream] = None  # that tells the changes of the table
    why: Optional[Reason] = None  # there is none, though it can have one

    @property
    def pending(self) -> Optional[Reason]:
        """What is missing for now, and comes by itself."""
        return None if self.facts.gaps or self.stream is not None else self.why or _OPENING

    @property
    def sleeps(self) -> bool:
        """Whether there is no stream only because no view needed one until now."""
        return self.pending is _OPENING


def known_of(
    backend: Any, table: TableIdentity, log: TableLog, *, has_a_token: bool, takes_the_last: bool,
) -> Known:
    """What is known of ``table`` now. The database is asked if that was some time ago. ``takes_the_last``: whether its
    stream may take the last place that the server has for one."""
    if has_a_token:
        return Known(Facts("", (_HAS_A_TOKEN,)))
    if table.location is None:
        return Known(Facts("", (_NOT_A_TABLE,)))
    followed = table_of(log)
    known = followed.known_now(backend)
    refused = known.why is not None and known.why.code == NO_ROOM
    if known.sleeps or refused and takes_the_last:
        return known._replace(why=followed.no_room(takes_the_last))
    return known


def note_of(facts: Facts) -> str:
    """For whoever develops the application: how the changes of a table come here, in plain words."""
    return (f"PostgreSQL tells the changes of the table through the publication {quote_ident(facts.publication)} as "
            "soon as they are committed, as long as somebody looks at a view that needs them. That takes one temporary "
            "replication slot and one WAL sender for each publication and each process of the application, and "
            f"{SPARE} of each stay free for other programs unless configure_live() has mode='exact'. If the table or "
            f"the publication is altered, that is noticed within about {_LOOKS_EVERY:g} s.")


def _facts_of(told: str, sql: str, alone: Optional[Reason]) -> Facts:
    """``told``: by a look. ``sql``: the table as it is written in a statement."""
    if not told:
        return Facts(told, (_TOO_OLD,))
    server = json.loads(told)
    gaps: List[Reason] = [alone] if alone is not None else []
    gaps += [_REPLICA] * server["replica"] + [_SHARDED] * server["sharded"]
    table = server["table"]
    if table is None or not table["parent"] and (table["kind"], table["persistence"]) != ("r", "p"):
        return Facts(told, (*gaps, _NOT_A_TABLE))
    gaps += [_PARENT] * table["parent"] + [_GUARDED] * table["guarded"]
    if server["wal_level"] != "logical":
        gaps.append(Reason("wal_level", f"The server writes its log with wal_level = {server['wal_level']}",
                           "ALTER SYSTEM SET wal_level = 'logical', then restart the server"))
    gaps += [_STANDBYS] * ("*" in server["standbys"])
    if not server["may_replicate"]:
        role = quote_ident(server["role"])
        gaps.append(Reason("replication_right", f"The role {role} may not open a change stream",
                           f"GRANT rds_replication TO {role}" if server["rds"] else f"ALTER ROLE {role} REPLICATION"))
    if table["identity"] != "f":
        gaps.append(Reason("replica_identity", "The change stream does not tell what a changed row was before",
                           f"ALTER TABLE {sql} REPLICA IDENTITY FULL"))
    publication = table["publication"] or {"name": "", "member": []}
    if not publication["name"]:
        own = table["can_be_added"]  # None if there is no publication of that name
        new = _OWN_PUBLICATION if own is None else quote_ident(f"{_OWN_PUBLICATION}_{table['name']}")
        gaps.append(Reason(
            "publication", "No publication of the database has every change of the table",
            f"ALTER PUBLICATION {_OWN_PUBLICATION} ADD TABLE {sql}" if own
            else f"CREATE PUBLICATION {new} FOR TABLE {sql}"))
    columns = table["columns"] or []
    return Facts(
        told, tuple(gaps), table["oid"],
        tuple((each["name"], each["type"], each["modifier"], each["collation"]) for each in columns),
        publication["name"],
        frozenset([("server", server["server"], ""), *(tuple(part) for part in publication["member"] if part)]),
        Comparing(
            by_sql=frozenset(each["name"] for each in columns
                             if each["type"] not in READ_AS or each["generated"] or not each["exact"]),
            unfolded=frozenset(each["name"] for each in columns if each["collation"] not in ("C", "POSIX", None)
                               and not (each["collation"] == "default" and server["folds"])),
            by_collation=True))


_QUESTIONS = _LOOK, _STATE, _TOKEN  # an old server, or another database that speaks this language, has less to tell


class _Look(NamedTuple):
    token: str  # which transactions are over
    position: Optional[int] = None  # how far the log of the server goes. None: there is no change stream here
    late: float = 0.0  # how long a commit that can be seen may not be in the log yet, in seconds
    slots: int = 0  # that are free
    senders: int = 0
    facts: str = ""


@contextmanager
def _question(backend: Any) -> Iterator[Tuple[Callable[..., Any], int, Optional[Reason]]]:
    """What asks the database for one row, the version of its server, and why the adapter has only one connection."""
    with beside(backend) as own:  # a request of the application can hold the other connection for long
        if own is not None:
            yield lambda *sql: own.con.execute(*sql).fetchone(), own.con.info.server_version, None
        else:
            row = partial(first_row, backend)
            version = backend.con.info.server_version or int(row("SHOW server_version_num")[0])  # 0: it was lost
            yield row, version, _ALONE.get(why_alone(backend) or "")


class PostgresTable:
    """One PostgreSQL table: what is known of it, and the stream that tells its changes (``replication.Followed``)."""

    def __init__(self, log: TableLog) -> None:
        """The caller holds the lock of the change log."""
        self.known: Optional[Known] = None
        self._log, self._changes, self._streams = log, log.changes, streams_of(log.changes)
        self._asking = threading.Lock()  # one look at a time: their answers come in the order of the questions
        self._looked_at = -math.inf  # when the last one that was answered was asked
        self._questions: Tuple[str, ...] = _QUESTIONS  # those that the database may understand
        # Everything below is changed only under the lock of the change log.
        self._places = 0, 0  # free replication slots and WAL senders, at the last look
        self._check: Optional["StreamCheck"] = None  # that says whether the table is followed
        self._listens_to: Set[Stream] = set()  # the one that is known, and one that is to take its place
        # A transaction, and when it came: something may be other about the table since then, until a later look tells.
        self._doubt: Optional[Tuple[int, float]] = None
        self._held: List[Tuple[int, Optional[Tuple[Transition, ...]]]] = []  # what came since the doubt
        self._held_rows = 0
        self._proofs: Deque[Tuple[int, float]] = deque(maxlen=100)  # nothing older is missing once the stream is there
        self._as_of = -math.inf

    # ------------------------------------------------------------- the look

    def known_now(self, backend: Any) -> Known:
        """What is known of the table. The database is asked if that was some time ago."""
        known = self.known
        if known is None or now() - self._looked_at > _KNOWN_FOR:
            try:
                known, _ = self.look(backend)
            except Exception:  # noqa: BLE001 - the database is away, and a check tells that
                if known is None:
                    raise
        return known

    def look(self, backend: Any) -> Tuple[Known, Tuple[str, Optional[int]]]:
        """Ask the database about the table. Return what is known then, and the token of its state."""
        with self._asking:
            asked = now()
            look, alone = self._ask(backend)
            known, has_news = self._learn(look, asked, alone)
            self._looked_at = asked
        if has_news:
            self.tell()
        return known, (look.token, look.position)

    def _ask(self, backend: Any) -> Tuple[_Look, Optional[Reason]]:
        *_, schema, table = self._log.table.location or ("", "")
        while True:
            question, *others = self._questions
            names = (_OWN_PUBLICATION, schema, table) if question is _LOOK else None
            try:
                with _question(backend) as (row, version, alone):
                    newer = version >= 150000
                    sql = question.format(whole=_WHOLE if newer else "", schemas=_SCHEMAS if newer else "")
                    return _Look(*row(sql, names)), alone
            except Exception as exc:  # noqa: BLE001 - only what the server says about the statement itself
                if not others or str(getattr(exc, "sqlstate", None) or "")[:2] not in {"0A", "42"}:
                    raise
            self._questions = tuple(others)

    def _learn(self, look: _Look, asked: float, alone: Optional[Reason]) -> Tuple[Known, bool]:
        """What is known now, and whether the views have to know of it."""
        with self._changes.lock:
            known, doubt = self.known, self._doubt
            snapshot = Snapshot.parse(look.token) if look.position is not None else None
            self._places = look.slots, look.senders
            told = look.facts + (alone.code if alone is not None else "")
            has_news = is_other = known is None or known.facts.told != told
            if known is None or is_other:
                known = self._is_other(known, _facts_of(look.facts, self._log.table.sql, alone)._replace(told=told))
            elif snapshot is not None and doubt is not None and doubt[1] <= asked and snapshot.sees(doubt[0]):
                has_news = True
                self._count_held()
            if snapshot is not None and look.position is not None:
                self._proofs.append((look.position, asked - look.late))
                if known.stream is not None:
                    known.stream.saw(snapshot)
            return known, has_news

    def _is_other(self, known: Optional[Known], facts: Facts) -> Known:
        """The table, or something that the stream depends on, is not what it was. What the views have is read again."""
        stream = known.stream if known is not None else None
        if facts.gaps or known is None or facts.oid != known.facts.oid or (
                stream is not None and not stream.covers(facts.member)):
            stream = None
            self._listen_to()
        self._forget_held()
        if known is not None:
            self._interrupt(redefined=(facts.oid, facts.columns) != (known.facts.oid, known.facts.columns))
        self.known = Known(facts, stream)
        return self.known

    def _interrupt(self, redefined: bool = False) -> None:
        """No view can go on from what it has: every one is read again."""
        self._proofs.clear()
        self._log.append(row_deltas_complete=False, redefined=redefined, streamed=True, source="stream")

    def _count_held(self) -> None:
        """Nothing is other about the table, so what came meanwhile is what it seems."""
        held, lost = self._held, self._held_rows < 0
        self._forget_held()
        if lost:
            self._interrupt()
        for transaction, rows in held:
            self._enter(transaction, rows)

    def _forget_held(self) -> None:
        self._doubt, self._held, self._held_rows = None, [], 0

    # ------------------------------------------------------------- the stream

    def belongs_to(self, check: "StreamCheck") -> None:
        """Only ``check`` says from now on whether the table is followed."""
        with self._changes.lock:
            self._check = check

    def dismiss(self, check: "StreamCheck") -> None:
        """``check`` does not ask any more. If there is no other one, nobody looks at the table."""
        with self._changes.lock:
            if check is self._check:
                self._check = None
                self._leave()

    def follow(self, check: "StreamCheck", backend: Any, takes_the_last: bool) -> None:
        """Have every change of the table told from now on."""
        with self._changes.lock:
            known = self.known
            if check is not self._check or known is None or known.facts.gaps:
                return
            facts, stream, why = known.facts, None, self._no_room_locked(takes_the_last)
            if why is None:
                stream, why = self._streams.join(
                    self, facts.oid, facts.publication, facts.member,
                    lambda: replication_dsn(backend, NAME, SETTINGS), takes_the_last=takes_the_last)
            self._listen_to(known.stream, stream)
            if known.stream is not None or why is None or why == known.why:
                return
            self.known = Known(facts, None, why)
        self.tell()

    def no_room(self, takes_the_last: bool) -> Optional[Reason]:
        """Why no stream may be opened for it now, though nothing else is missing."""
        with self._changes.lock:
            return self._no_room_locked(takes_the_last)

    def _no_room_locked(self, takes_the_last: bool) -> Optional[Reason]:
        if takes_the_last or self.known is None or self._streams.has(
                self.known.facts.publication, self.known.facts.member):
            return None
        slots, senders = self._places
        return no_room(slots - 1, senders - 1)

    def leave(self, check: "StreamCheck") -> None:
        """Nobody needs its changes now."""
        with self._changes.lock:
            if check is self._check:
                self._leave()

    def _leave(self) -> None:
        self._listen_to()
        self._forget_held()
        known = self.known
        if known is not None and (known.stream is not None or known.why is not None):
            self.known = Known(known.facts)

    def _listen_to(self, *streams: Optional[Stream]) -> None:
        """Leave every stream but these."""
        wanted = {stream for stream in streams if stream is not None}
        for stream in self._listens_to - wanted:
            self._streams.leave(self, stream)
        self._listens_to = wanted

    @property
    def is_followed(self) -> bool:
        return bool(self._listens_to)

    def free(self, takes_the_last: bool) -> float:
        """When it may be followed, after some streams that failed. Never, as long as it cannot be, or there is no room
        for a stream."""
        with self._changes.lock:
            if self.known is None:
                return -math.inf
            if self.known.facts.gaps or self._no_room_locked(takes_the_last) is not None:
                return NEVER
            return self._streams.free(self.known.facts.publication, takes_the_last)

    @property
    def wants_a_look_since(self) -> Optional[float]:
        """When it became necessary to look at the table. None if a look can wait."""
        doubt, stream = self._doubt, self.known.stream if self.known is not None else None
        if doubt is not None:
            return doubt[1]
        return stream.crowded_since if stream is not None else None

    # What the stream tells, under the lock of the change log.

    def joined(self, stream: Stream) -> None:
        known = self.known
        if known is None:
            return
        self._listen_to(stream)
        self._forget_held()
        # A change between the last look and this moment, or what a read found before, may not have come with it.
        self._doubt = 0, now()
        self._interrupt()
        self.known = Known(known.facts, stream)

    def brought(self, transaction: int, rows: Optional[Tuple[Transition, ...]], described: bool) -> None:
        if described:
            self._doubt = transaction, now()
        if self._doubt is None:
            return self._enter(transaction, rows)
        if self._held_rows >= 0:
            self._held.append((transaction, rows))
            self._held_rows += len(rows or ())
            if max(self._held_rows, len(self._held)) > _MOST_HELD:
                self._held, self._held_rows = [], -1  # there are too many to keep

    def _enter(self, transaction: int, rows: Optional[Tuple[Transition, ...]]) -> None:
        self._log.append(transitions=rows or (), row_deltas_complete=rows is not None, streamed=True, source="stream",
                         transaction=transaction)

    def lost(self, stream: Stream, why: Reason) -> None:
        known = self.known
        self._listens_to.discard(stream)
        if known is not None and known.stream in (stream, None):
            if known.stream is stream:
                self._forget_held()
                self._interrupt()
            self.known = Known(known.facts, None, why)

    def tell(self) -> None:
        self._log.tell()
        if self.wants_a_look_since is not None:
            self._changes.scheduler.wake()

    # ------------------------------------------------------------- for the views

    def sight(self, connection: Any) -> Tuple[Optional[Sight], Optional[Reason]]:
        """What a read sees of the changes that are told, if it begins now on ``connection``; or else why that is not
        known."""
        known = self.known
        if known is None or known.stream is None:
            return None, known.pending if known is not None else _OPENING
        sight = known.stream.sight(connection) if connection is not None else None
        return sight, None if sight is not None else _NO_CONNECTION

    @property
    def as_of(self) -> float:
        """Every change that was committed by then has been told."""
        with self._changes.lock:
            stream = self.known.stream if self.known is not None else None
            while stream is not None and self._doubt is None and self._proofs and self._proofs[0][0] <= stream.position:
                self._as_of = max(self._as_of, self._proofs.popleft()[1])
            return self._as_of

    @property
    def is_live(self) -> bool:
        """Whether every change is told as soon as it is committed, as far as anybody can know."""
        return (self.known is not None and self.known.stream is not None and self._doubt is None
                and now() - self.as_of <= _PROVEN_WITHIN)


class StreamCheck(TokenCheck):
    """Looks at a PostgreSQL table now and then, and has its changes told as long as an exact view needs them. It is its
    own token."""

    in_own_thread, is_free = False, True

    def __init__(self, log: TableLog) -> None:
        super().__init__(self, log.checks)
        self._table = table_of(log)
        self._table.belongs_to(self)

    def _needing(self) -> List[Viewed]:
        """The views that need every change of the table."""
        return [view for view in list(self.views) if view.needs_every_change]

    def _is_looked_after(self) -> bool:
        looked_after = super()._is_looked_after()
        if looked_after and self._needing():
            self._shortest = min(self._shortest, _LOOKS_EVERY)
        return looked_after

    def due(self) -> float:
        since, needing, followed = self._table.wants_a_look_since, self._needing(), self._table.is_followed
        if not needing and followed:  # nobody does any more
            return self._pace.free
        if needing and since is not None:
            return max(self._pace.free, since if since > self._pace.started else self._pace.started + _LOOKS_AGAIN)
        if needing and not followed:
            return min(max(self._pace.free, self._table.free(_have_to_be_exact(needing))), super().due())
        return super().due()

    def read(self) -> Tuple[str, Optional[int]]:
        view = next(iter(list(self.views)), None)
        if view is None:
            raise RuntimeError("nobody looks at the table any more")
        return self._table.look(view.backend)[1]

    def run(self) -> None:
        needing = self._needing()
        if needing or self._is_looked_after():
            super().run()
        if not needing:
            self._table.leave(self)
        elif self.failure is None:
            self._table.follow(self, needing[0].backend, _have_to_be_exact(needing))

    def close(self) -> None:
        self._table.dismiss(self)


def _have_to_be_exact(views: List[Viewed]) -> bool:
    """Whether the application asked for that, for one of ``views`` at least."""
    policies = [view.looked_after() for view in views]
    return any(policy is not None and policy.mode == "exact" for policy in policies)


def table_of(log: TableLog) -> PostgresTable:
    """The table whose changes are in ``log``."""
    with log.changes.lock:
        if log.feed is None:
            log.feed = PostgresTable(log)
        return log.feed
