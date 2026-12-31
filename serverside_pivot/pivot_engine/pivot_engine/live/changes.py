"""What changed in the tables of a database, in the order of the commits.

All the adapters of this process that work on one database share its :class:`ChangeLog`, so a change made through one of
them reaches the live views and the cached results of the others. The log is in memory: to follow a table writes nothing
to its database.

Every change takes the next number once it is committed, and a read takes the last number before it starts. So whatever
has a greater number than a read can be missing from it, and nothing else can. A change whose rows are known is replayed
on the views of its table: a read must then see it or find it in the log later, never both. That is what
:attr:`TableLog.lock` is for.
"""

from __future__ import annotations

import hashlib
import os
import threading
import time
import weakref
from collections import deque
from contextlib import contextmanager, nullcontext
from dataclasses import dataclass
from typing import (
    TYPE_CHECKING,
    Any,
    Callable,
    Deque,
    Dict,
    FrozenSet,
    Iterator,
    List,
    Mapping,
    NamedTuple,
    Optional,
    Set,
    Tuple,
)

from ..backends.table_identity import TableIdentity
from ..core.connection import session
from ..core.sqlite import file_of, is_sqlite
from .checks import Checks
from .freshness import now
from .scheduler import Gate, Scheduler
from .tally import Checksum, Columns, Tallies

if TYPE_CHECKING:
    from .postgres import PostgresTable
    from .replication import Streams

__all__ = [
    "ChangeLog", "Changed", "CommittedChangeBatch", "Follower", "TableLog", "Transition", "Write", "changes_of",
    "duckdb_file",
]

Transition = Tuple[Optional[Mapping[str, Any]], Optional[Mapping[str, Any]]]  # a row before and after a change
Tables = Optional[FrozenSet[str]]  # as the catalog names them (``tables_shown``); None if they are not known

# How much of a table's past is kept for its open views. A view that is further behind is read again.
_MAX_BATCHES = 100_000
_MAX_ROWS = 100_000
_MAX_RECENT = 256

_CHANGES_ATTR = "_pivot_changes"
_REGISTRY_LOCK = threading.Lock()
_BY_DATABASE: "weakref.WeakValueDictionary[str, ChangeLog]" = weakref.WeakValueDictionary()


@dataclass(frozen=True)
class CommittedChangeBatch:
    """One committed change of a table."""

    table: str
    source_revision: int
    schema_version: str
    committed_at: float
    transitions: Tuple[Transition, ...] = ()
    row_deltas_complete: bool = True  # False: the rows are not known, so the views of the table are read again
    redefined: bool = False  # it can have other columns than before
    mode: str = "upsert"
    source: str = "engine"  # who made it, as the caller of a push says
    # A change stream of the database tells it, for the views that need every change. The others look for themselves.
    streamed: bool = False
    transaction: Optional[int] = None  # that made it, if a read can tell whether it sees that one

    @property
    def old_rows(self) -> Tuple[Mapping[str, Any], ...]:
        return tuple(old for old, _ in self.transitions if old is not None)

    @property
    def new_rows(self) -> Tuple[Mapping[str, Any], ...]:
        return tuple(new for _, new in self.transitions if new is not None)


class TableLog:
    """The changes of one table, or of one registered query."""

    def __init__(self, table: TableIdentity, changes: "ChangeLog") -> None:
        self.table = table
        self.changes = changes
        self.schema_version = ""  # of the columns when they were last looked at
        self.changed_at = 0  # the number of the last change
        self.changes_made = 0
        self.fed = False  # its rows are known to come through this process, change by change
        self.gate = Gate()  # for the reads of this table, if its database is not in this process
        self.checks = Checks(changes.scheduler)
        self.tallies = Tallies()  # of the changes that are announced here, while an audit needs them (``live.audit``)
        self.written_elsewhere = False  # some changes were not, as an audit found out
        self.feed: Optional["PostgresTable"] = None  # tells the changes that are not made here, if something does
        self._settings: Any = None  # that the developer gave the table
        # A commit and its entry are made under this lock, and so are the start of a read and its number. Whoever holds
        # it waits for nothing but the database.
        self.lock = threading.RLock()
        self.writer = threading.RLock()  # one write of the engine at a time, whichever adapter it goes through
        self._followers: Set[Follower] = set()
        self._kept: Deque[CommittedChangeBatch] = deque()
        self._rows = 0
        self._complete_after = 0  # every change with a greater number is kept

    def now(self) -> int:
        """The number that a read takes before it starts, or at once with it under :attr:`lock`."""
        return self.changes.now()

    @property
    def known(self) -> Any:
        """What was found out about the table, beside its settings. It is compared, and changes with each of it."""
        return self.written_elsewhere, self.feed.known if self.feed is not None else None

    @property
    def as_of(self) -> float:
        """Every change that was committed by then, and that comes here one by one, is here."""
        return self.feed.as_of if self.feed is not None else now()

    @property
    def tells_every_change(self) -> bool:
        """Whether its changes are known to come here one by one, from this process or from the database."""
        return self.fed or (self.feed is not None and self.feed.is_live)

    def define(self, schema_version: str) -> None:
        """The columns as a read finds them. If they were others before, that is a change."""
        if self.schema_version and schema_version != self.schema_version:
            self.add(row_deltas_complete=False, schema_version=schema_version)
        self.schema_version = schema_version

    def add(
        self, *, transitions: Tuple[Transition, ...] = (), row_deltas_complete: bool = True,
        schema_version: Optional[str] = None, redefined: bool = False, mode: str = "changed", source: str = "engine",
        tables: Tables = None, checksums: Optional[Mapping[Columns, Checksum]] = None,
    ) -> CommittedChangeBatch:
        """The entry of a committed change. If its rows are known, the caller holds :attr:`lock` since before the
        commit. ``tables``: what changed, if that is more than this table. ``checksums``: what it adds to each of them
        that :attr:`tallies` counted when the write began."""
        with self.lock:
            if not self.tallies.add(checksums):
                transitions, row_deltas_complete = (), False
            with self.changes.lock:
                batch = self.append(
                    transitions=transitions, row_deltas_complete=row_deltas_complete, schema_version=schema_version,
                    redefined=redefined, mode=mode, source=source, tables=tables)
        self.tell()
        return batch

    def append(
        self, *, transitions: Tuple[Transition, ...] = (), row_deltas_complete: bool = True,
        schema_version: Optional[str] = None, redefined: bool = False, mode: str = "changed", source: str = "engine",
        tables: Tables = None, streamed: bool = False, transaction: Optional[int] = None,
    ) -> CommittedChangeBatch:
        """The entry itself. The caller holds the lock of the change log, and calls :meth:`tell` after it."""
        if schema_version is not None:
            redefined = redefined or bool(self.schema_version) and schema_version != self.schema_version
            self.schema_version = schema_version
        self.changed_at = self.changes.note(tables or self.table.names, redefined)
        self.changes_made += 1
        batch = CommittedChangeBatch(
            table=self.table.name, source_revision=self.changed_at, schema_version=self.schema_version,
            committed_at=time.time(), transitions=transitions, row_deltas_complete=row_deltas_complete,
            redefined=redefined, mode=mode, source=source, streamed=streamed, transaction=transaction)
        if not self._followers:
            self._forget()
            return batch
        self._kept.append(batch)
        self._rows += len(transitions)
        while len(self._kept) > _MAX_BATCHES or (self._rows > _MAX_ROWS and len(self._kept) > 1):
            oldest = self._kept.popleft()
            self._rows -= len(oldest.transitions)
            self._complete_after = oldest.source_revision
        return batch

    def tell(self) -> None:
        """There is something new for whoever follows the table."""
        with self.changes.lock:
            followers = list(self._followers)
        for follower in followers:
            follower.on_change()

    def configured(self, settings: Any) -> None:
        """The developer gives the table its settings. If they are other ones than before, it is trusted again, and
        read: an application can give the same ones each time that somebody opens it."""
        with self.lock:
            before, self._settings = self._settings, settings
            if self.written_elsewhere and settings != before:
                self.written_elsewhere = False
                self.add(row_deltas_complete=False)

    def since(self, number: int) -> Optional[List[CommittedChangeBatch]]:
        """The changes after ``number``, or None if not all of them are kept."""
        with self.changes.lock:
            if number >= self.changed_at:
                return []
            if number < self._complete_after:
                return None
            later: List[CommittedChangeBatch] = []
            for batch in reversed(self._kept):  # there can be thousands, and a view mostly has all but the last ones
                if batch.source_revision <= number:
                    break
                later.append(batch)
            return later[::-1]

    def _forget(self) -> None:
        """The caller holds the lock of the change log."""
        self._kept.clear()
        self._rows = 0
        self._complete_after = self.changed_at


class Follower:
    """A live view in the log of its table, which keeps the changes from now on."""

    def __init__(self, log: TableLog, name: str, catalog: Any, on_change: Callable[[], None] = lambda: None) -> None:
        self.log = log
        self.name = name  # what the view calls the table, in its catalog
        self.catalog = catalog
        # Called after each change by whoever made it, who may hold the lock of the log: it only passes the news on.
        self.on_change = on_change
        self.moved = False  # the name was given to something else since
        with log.changes.lock:
            log._followers.add(self)

    def since(self, number: int) -> Optional[List[CommittedChangeBatch]]:
        """The changes after ``number``, or None if the view must be read again to know what it misses."""
        return None if self.moved else self.log.since(number)

    def close(self) -> None:
        with self.log.changes.lock:
            self.log._followers.discard(self)
            if not self.log._followers:
                self.log._forget()


class _Recent(NamedTuple):
    number: int
    tables: Tables
    redefined: bool


class Changed(NamedTuple):
    """What changed since a number."""

    number: int  # up to this one
    tables: Tables
    redefined: Tables  # those that can have other columns than before


class ChangeLog:
    """The changes of one database, whichever adapter of this process makes them."""

    def __init__(self) -> None:
        self.lock = threading.Lock()  # held for a moment, around what is in memory here and in the logs of the tables
        self.number = 0  # of the last change
        self.streams: Optional["Streams"] = None  # that tell what others change in it, if it has some
        self.scheduler = Scheduler()  # of the background reads of all its tables
        self.gate = Gate()  # for these reads, if the database is in this process
        self._tables: Dict[Tuple[str, ...], TableLog] = {}  # by their location
        # What has no location belongs to one adapter: two of them can register different queries under one name.
        self._queries: "weakref.WeakKeyDictionary[Any, Dict[str, TableLog]]" = weakref.WeakKeyDictionary()
        self._recent: Deque[_Recent] = deque()
        self._recent_after = 0

    def now(self) -> int:
        with self.lock:
            self.number = self.number or 1
            return self.number

    def note(self, tables: Tables, redefined: bool) -> int:
        """Number a change, for the caches. The caller holds :attr:`lock`."""
        self.number += 1
        self._recent.append(_Recent(self.number, tables, redefined))
        if len(self._recent) > _MAX_RECENT:
            self._recent_after = self._recent.popleft().number
        return self.number

    def changed_since(self, number: Optional[int]) -> Changed:
        with self.lock:
            if number is None or number < self._recent_after:
                return Changed(self.number, None, None)
            changes = [change for change in self._recent if change.number > number]
            return Changed(self.number, _union([change.tables for change in changes]),
                           _union([change.tables for change in changes if change.redefined]))

    def of(self, table: TableIdentity, catalog: Any) -> TableLog:
        """The log of ``table``, which ``catalog`` identified."""
        with self.lock:
            logs: Dict[Any, TableLog] = (
                self._tables if table.location is not None else self._queries.setdefault(catalog, {}))
            key = table.location or table.name
            if key not in logs:
                logs[key] = TableLog(table, self)
            return logs[key]

    def _followers(self) -> List[Follower]:
        with self.lock:
            logs = [*self._tables.values(), *(log for named in self._queries.values() for log in named.values())]
            return [follower for log in logs for follower in log._followers]

    def tell(self, tables: Tables, *, but: Optional[TableLog] = None) -> None:
        """Whatever shows rows of ``tables``, as a view or a query does, changed too: its live views are read again.
        ``but``: the log that has the change already.

        The caller holds no lock: a catalog may have to ask its database what a name shows.
        """
        told = {but}
        for follower in self._followers():
            if follower.log not in told and follower.catalog.shows(follower.name, tables):
                told.add(follower.log)
                follower.log.add(row_deltas_complete=False)

    def renamed(self, name: Optional[str], catalog: Any) -> None:
        """``name``, or every name, was given to something else in ``catalog``."""
        for follower in self._followers():
            if follower.catalog is catalog and (name is None or follower.name.strip() == name.strip()):
                follower.moved = True
                follower.on_change()

    @contextmanager
    def writing(self, name: str, catalog: Any, *, redefines: bool = False) -> Iterator["Write"]:
        """Around a write of the engine to the table ``name`` whose rows are not known. The live views and the caches
        learn of it at the end, also if it failed: a commit whose answer was lost can have been made."""
        write = Write(self._written(name, catalog))
        try:
            with write.log.writer if write.log is not None else nullcontext():
                yield write
        finally:
            log = write.log or self._written(name, catalog)  # a new table can be found now
            if log is None:
                with self.lock:
                    self.note(None, True)
                self.tell(None)
            else:
                # The catalogs forget what was replaced only now, so what was read since the commit is read again.
                if redefines or not write.committed:
                    log.add(row_deltas_complete=False, redefined=redefines)
                self.tell(log.table.names, but=log)

    def _written(self, name: str, catalog: Any) -> Optional[TableLog]:
        try:
            return self.of(catalog.written_as(name), catalog)
        except Exception:  # noqa: BLE001 - there is no such table yet, or the write will say what is wrong
            return None


class Write:
    """A write whose rows are not known."""

    def __init__(self, log: Optional[TableLog]) -> None:
        self.log = log
        self.committed = False

    @contextmanager
    def committing(self) -> Iterator[None]:
        """Around the commit: no push that follows it is replayed on a view without this write."""
        if self.log is None:
            yield
            return
        with self.log.lock:
            yield
            self.log.add(row_deltas_complete=False)
            self.committed = True


def _union(parts: List[Tables]) -> Tables:
    known: Set[str] = set()
    for part in parts:
        if part is None:
            return None
        known |= part
    return frozenset(known)


def _name_in_memory(con: Any) -> Optional[str]:
    """The name by which other connections of this process reach a DuckDB database in memory."""
    given = [*getattr(con, "_con_args", ()), getattr(con, "_con_kwargs", {}).get("database")]
    return next((str(each) for each in given if str(each or "").startswith(":memory:") and each != ":memory:"), None)


def _file(path: str) -> str:
    return os.path.normcase(os.path.realpath(path))


def duckdb_file(con: Any) -> Optional[str]:
    """The path of a DuckDB database; None if it is in memory or at MotherDuck."""
    with session(con) as view:
        path, = view.con.execute(
            "SELECT path FROM duckdb_databases() WHERE database_name = current_database()").fetchone()
    return None if path is None or path.startswith("md:") else path


def _database_of(con: Any) -> Optional[str]:
    """What names the database of ``con`` in this process; None if no other connection is known to have the same."""
    name = getattr(con, "name", None)
    if name == "duckdb":
        path = duckdb_file(con)
        return _file(path) if path else _name_in_memory(con)
    if is_sqlite(con):
        path = file_of(con)
        return _file(path) if path else None
    opened_with = getattr(con, "_con_args", ()), sorted(getattr(con, "_con_kwargs", {}).items())
    if not any(opened_with):
        return None
    return f"{name} {hashlib.sha256(repr(opened_with).encode()).hexdigest()}"  # there can be a password in it


def changes_of(con: Any) -> ChangeLog:
    """The change log of the database behind an Ibis connection."""
    changes: Optional[ChangeLog] = getattr(con, _CHANGES_ATTR, None)
    if changes is not None:
        return changes
    database = _database_of(con)
    with _REGISTRY_LOCK:
        changes = getattr(con, _CHANGES_ATTR, None) or (_BY_DATABASE.get(database) if database else None)
        if changes is None:
            changes = ChangeLog()
            if database is not None:
                _BY_DATABASE[database] = changes
        object.__setattr__(con, _CHANGES_ATTR, changes)
        return changes
