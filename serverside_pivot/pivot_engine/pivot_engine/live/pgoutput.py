"""What a PostgreSQL change stream says: the messages of its output plugin ``pgoutput``, in version 1 of their format.

The server sends a transaction once it is committed: a message for each row, and before the first row of a table a
description of its columns. A value comes as text. :class:`Decoder` reads the messages in their order, and returns each
transaction with what it did to the tables that are followed, in values as a query returns them.
"""

from __future__ import annotations

from datetime import date, datetime
from decimal import Decimal
from struct import unpack_from
from typing import TYPE_CHECKING, Any, Callable, Dict, FrozenSet, List, NamedTuple, Optional, Set, Tuple
from uuid import UUID

if TYPE_CHECKING:
    from .changes import Transition

__all__ = ["READ_AS", "UNREAD", "Committed", "Decoder", "Snapshot", "UnknownMessage"]


class UnknownMessage(RuntimeError):
    """The server sent something that this version does not know, so what follows it cannot be trusted."""


class _Unread:
    """A value that Python may not hold as the database does. It is of no type that a view compares."""

    def __repr__(self) -> str:
        return "UNREAD"


UNREAD = _Unread()


def _decimal(text: str) -> Any:
    value = Decimal(text)
    return value if value.is_finite() else UNREAD


def _day(text: str) -> Any:
    try:
        return date.fromisoformat(text)
    except ValueError:  # infinity, or a year that Python does not have
        return UNREAD


def _moment(text: str) -> Any:
    whole, _, part = text.partition(".")
    try:
        return datetime.fromisoformat(f"{whole}.{part:0<6}")
    except ValueError:
        return UNREAD


def _unread(_text: str) -> Any:
    return UNREAD


# How the text of a value is read, by the object id of its type, which is the same in every database. A value of another
# type is not read: PostgreSQL compares or adds it in a way of its own, such as char(n), which ignores spaces.
READ_AS: Dict[int, Callable[[str], Any]] = {
    16: "t".__eq__,  # boolean
    20: int, 21: int, 23: int,  # bigint, smallint, integer
    25: str, 1043: str,  # text, varchar
    701: float,  # double precision
    1700: _decimal,  # numeric
    1082: _day,  # date
    1114: _moment,  # timestamp without time zone
    2950: UUID,
}


class Snapshot(NamedTuple):
    """Which transactions a read sees: those that were over by then, if they were committed."""

    oldest: int  # the first one that was not over. It and the others are whole numbers of 64 bits
    after: int  # the first one that had not begun
    running: FrozenSet[int]

    @classmethod
    def parse(cls, text: str) -> "Snapshot":
        """``text``: of ``txid_current_snapshot()``."""
        oldest, after, running = text.split(":")
        return cls(int(oldest), int(after), frozenset(map(int, running.split(","))) if running else frozenset())

    def sees(self, transaction: int) -> bool:
        return transaction < self.oldest or (transaction < self.after and transaction not in self.running)

    def sees_all_of(self, other: "Snapshot") -> bool:
        """Whether every transaction that ``other`` sees is seen here too."""
        return not any(map(other.sees, self.running)) and not any(map(other.sees, range(self.after, other.after)))

    def whole(self, transaction: int) -> int:
        """The whole number of a transaction close to these, of which a stream tells the lower 32 bits."""
        return self.after + (transaction - self.after + 2**31) % 2**32 - 2**31


class Committed(NamedTuple):
    """A transaction that told of a table of the publication."""

    transaction: int  # the lower 32 bits of its number
    # The rows of each followed table before and after it, by the object id of the table. None: they are not known.
    changes: Dict[int, Optional[Tuple[Transition, ...]]]
    described: FrozenSet[int]  # the followed tables that the server described again: something about them may be new


class Decoder:
    """Reads the messages of one stream."""

    def __init__(self, most_rows: int) -> None:
        """``most_rows``: of one table in one transaction. If there are more, they are not read."""
        self.followed: Set[int] = set()  # the object ids of tables. It changes only between two transactions
        self.end = 0  # where the server's log goes on after the last transaction
        self._most = most_rows
        self._columns: Dict[int, List[Tuple[str, Callable[[str], Any]]]] = {}  # of every table that was described
        self._transaction: Optional[int] = None  # that is being received
        self._changes: Dict[int, List[Transition]] = {}
        self._unknown: Set[int] = set()  # the tables that it changed in a way that is not known
        self._described: Set[int] = set()
        self._is_empty = True

    @property
    def is_between(self) -> bool:
        """Whether no transaction is being received."""
        return self._transaction is None

    def read(self, message: bytes) -> Optional[Committed]:
        """Take the next message. A transaction is returned with its last one, unless it told of no table."""
        kind = message[:1]
        if kind in (b"I", b"U", b"D"):
            self._is_empty = False
            table, = unpack_from("!I", message, 1)
            if table in self.followed and table not in self._unknown:
                self._change(table, message)
        elif kind == b"B":
            self._transaction, = unpack_from("!I", message, 17)
            self._changes, self._unknown, self._described, self._is_empty = {}, set(), set(), True
        elif kind == b"C":
            return self._commit(message)
        elif kind == b"R":
            self._describe(message)
        elif kind == b"T":
            self._is_empty = False
            count, = unpack_from("!i", message, 1)
            self._unknown |= self.followed.intersection(unpack_from(f"!{count}I", message, 6))
        elif kind not in (b"O", b"Y"):  # where it came from, and the name of a type
            raise UnknownMessage(f"PostgreSQL sent a message of the kind {kind!r}")
        return None

    def _commit(self, message: bytes) -> Optional[Committed]:
        transaction, self._transaction = self._transaction, None
        if transaction is None:
            raise UnknownMessage("PostgreSQL ended a transaction that it had not begun")
        self.end, = unpack_from("!Q", message, 10)
        if self._is_empty:
            return None
        changes = {table: tuple(rows) for table, rows in self._changes.items()}
        return Committed(transaction, {**changes, **dict.fromkeys(self._unknown)}, frozenset(self._described))

    def _describe(self, message: bytes) -> None:
        self._is_empty = False
        table, = unpack_from("!I", message, 1)
        _, at = _text(message, 5)  # its schema
        _, at = _text(message, at)  # its name
        count, = unpack_from("!h", message, at + 1)  # after how much of an old row is sent
        at += 3
        columns = []
        for _ in range(count):
            name, at = _text(message, at + 1)  # after whether it is part of a key
            kind, = unpack_from("!I", message, at)
            columns.append((name, READ_AS.get(kind, _unread)))
            at += 8  # and the modifier of the type
        self._columns[table] = columns
        if table in self.followed:
            self._described.add(table)

    def _change(self, table: int, message: bytes) -> None:
        columns, rows = self._columns.get(table), self._changes.setdefault(table, [])
        if columns is None or len(rows) >= self._most:
            self._unknown.add(table)
            return
        before = after = None
        part, at = message[5:6], 6
        if part == b"O":
            before, at = _row(columns, message, at, {})
            part, at = message[at:at + 1], at + 1
        if part == b"N":
            after, _ = _row(columns, message, at, before or {})
        if part == b"K" or (before is None and message[:1] != b"I"):  # what the row was is not told
            self._unknown.add(table)
            return
        rows.append((before, after))


def _row(
    columns: List[Tuple[str, Callable[[str], Any]]], message: bytes, at: int, before: Any
) -> Tuple[Dict[str, Any], int]:
    """One row from ``at`` on, and where it ends. ``before``: what it was, for a long text that an update left as it
    was."""
    row: Dict[str, Any] = {}
    at += 2  # the number of the columns
    for name, read in columns:
        kind = message[at]
        at += 1
        if kind == 0x74:  # "t"
            end = at + 4 + int.from_bytes(message[at:at + 4], "big")
            row[name] = read(str(message[at + 4:end], "utf-8"))
            at = end
        else:
            row[name] = None if kind == 0x6E else before.get(name, UNREAD)  # "n", or "u"
    return row, at


def _text(message: bytes, at: int) -> Tuple[str, int]:
    """The text from ``at`` on, and where the next one starts."""
    end = message.index(b"\0", at)
    return str(message[at:end], "utf-8"), end + 1
