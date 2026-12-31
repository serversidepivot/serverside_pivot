"""PostgreSQL through one psycopg connection: reading a result, and what to do when the server closes it.

A connection holds settings the caller relies on (a read-only session, ``statement_timeout``, a role). A new
connection must have the same ones, or none may be opened:

* a connection the engine opened from a URI (:func:`reopenable`) is opened again from that URI. The settings in the
  URI and the attributes of the psycopg connection carry over. SQL can change the rest (``SET``, a temporary table):
  the engine notices it, and then does not reopen;
* a connection the caller supplied is never replaced. Reads raise :class:`ConnectionLostError` until the caller
  provides another one.

A statement runs again only if it is a single read outside a transaction, or the ``BEGIN`` of a write.

One connection runs one statement at a time. For the reads of the live views, which nobody waits for, the engine opens
a few more (:func:`beside`), so that the requests of the application do not wait for them. The rule is the same, and
stricter: what the first connection was asked to run may not have called a function that can change its session either.
"""

from __future__ import annotations

import json
import logging
import math
import re
import threading
import time
import uuid
import weakref
from contextlib import ExitStack, contextmanager
from decimal import Decimal
from typing import Any, Iterator, List, Optional, Set, Tuple

import ibis.expr.types as ir
import pyarrow as pa

from .results import WIDE_INT

__all__ = ["CHANGED", "SUPPLIED", "ConnectionLostError", "beside", "hold", "is_postgres", "keep_beside", "lost",
           "reopen", "reopenable", "replication_dsn", "statement_timed_out", "to_arrow", "why_alone"]

_REOPEN_ATTR = "_pivot_reopen"
_FETCH_ROWS = 10_000
_CARRIED = ("autocommit", "isolation_level", "read_only", "deferrable", "prepare_threshold")
_MOST_BESIDE = 4  # connections beside the one of a backend
_CONNECT_SECONDS = 10  # unless the URI says how long to wait for the server
_IDLE_SECONDS = 60.0  # after that a firewall may have dropped one without a word
_REFUSED_SECONDS = 60.0  # the server has no more connections to give: not asked again for a while
# SQL that leaves something in the session. Ibis registers its in-memory tables again when needed, and drops the view
# with which it learns the columns of a query at once.
_SESSION_SQL = re.compile(
    r"(?:^|;)\s*(?:(?:SET|RESET)\b(?!\s+(?:LOCAL|TRANSACTION|CONSTRAINTS)\b)|DISCARD\b|DO\b|CALL\b|LOAD\b|PREPARE\b"
    r"|CREATE\s+(?:OR\s+REPLACE\s+)?(?:LOCAL\s+|GLOBAL\s+)?TEMP(?:ORARY)?\b"
    r"(?!\s+(?:TABLE\s+\"?ibis_\w*memtable|VIEW\s+\"?ibis_\w*metadata)))"
    r"|\bset_config\s*\(", re.IGNORECASE)
_TEXT_OR_COMMENT = re.compile(
    r"\"(?:[^\"]|\"\")*\"|(?<![\w$])[eE]'(?:[^'\\]|\\.|'')*'|'(?:[^']|'')*'"
    r"|(?<![\w$])\$((?:[^\W\d]\w*)?)\$.*?\$\1\$|--[^\n]*|/\*.*?\*/", re.DOTALL)
_CALLED = re.compile(  # a name before a parenthesis, unless it is the one of a table
    r"\b(?:INTO|TABLE|EXISTS|COPY)\s+(?:(?:\"[^\"]*\"|[\w$]+)\s*\.\s*)*(?:\"[^\"]*\"|[\w$]+)\s*\("
    r"|(?:\"([^\"]+)\"|([\w$]+))\s*\(", re.IGNORECASE)
# Functions with side effects are declared volatile, as they are if nothing is declared.
_CAN_CHANGE_THE_SESSION = """
    SELECT 1 FROM pg_proc WHERE proname = ANY(%s) AND pronamespace <> 'pg_catalog'::regnamespace
        AND (provolatile = 'v' OR prosrc ILIKE '%%set_config%%') LIMIT 1
"""

SUPPLIED, CHANGED = "supplied", "changed"  # why a backend has no other connection (:func:`why_alone`)
_HOLD = "SAVEPOINT pivot_hold; LOCK TABLE {} IN ACCESS SHARE MODE; RELEASE pivot_hold"

_log = logging.getLogger(__name__)


class ConnectionLostError(RuntimeError):
    """The database closed the connection and the engine may not replace it."""

    def __init__(self) -> None:
        super().__init__("The connection to the database was closed.")


def is_postgres(backend: Any) -> bool:
    return getattr(backend, "name", None) == "postgres" and hasattr(getattr(backend, "con", None), "transaction")


def lost(backend: Any) -> bool:
    return bool(backend.con.closed)


def statement_timed_out(backend: Any, error: BaseException) -> bool:
    """Whether the server stopped a statement at ``statement_timeout``. An administrator's cancel has the same
    SQLSTATE and a message in the server's language, so the setting tells them apart."""
    if getattr(error, "sqlstate", None) != "57014":
        return False
    try:
        with backend.con.transaction(), backend.con.cursor() as cursor:
            row = cursor.execute("SELECT current_setting('statement_timeout')").fetchone()
    except Exception:  # noqa: BLE001 - the connection is gone too: report the first error
        return False
    return row is not None and row[0] != "0"


def _code(sql: str) -> str:
    """``sql`` without its comments and texts: a value may read like a statement. A name in quotes stays."""
    return _TEXT_OR_COMMENT.sub(lambda found: found[0] if found[0].startswith('"') else " ", sql)


def _changes_session(sql: str) -> bool:
    return bool(_SESSION_SQL.search(_code(sql)))


class _Session:
    """What is known of a connection that the engine opened: whether SQL changed its session, and those beside it."""

    def __init__(self) -> None:
        self.changed = False
        self._called: Set[str] = set()  # what may be functions, in every statement so far
        self._entered = False  # one of them may have changed the session
        self._lock = threading.Lock()
        self._given_back = threading.Condition(self._lock)
        self._users: weakref.WeakSet[Any] = weakref.WeakSet()  # that need connections beside it
        self._idle: List[Tuple[Any, float]] = []
        self._open = 0
        self._refused_until = 0.0

    @property
    def is_other(self) -> bool:
        """Whether it may be another one than that of a new connection."""
        return self.changed or self._entered

    def note(self, sql: str) -> None:
        called = {quoted or name.lower() for quoted, name in _CALLED.findall(_code(sql))}
        with self._lock:
            self.changed = self.changed or _changes_session(sql)
            self._called |= called

    def is_like(self, other: Any) -> bool:
        """Whether the session is still the one of a new connection such as ``other``."""
        with self._lock:
            names = list(self._called)
        if names and not self._entered:
            try:
                self._entered = other.con.execute(_CAN_CHANGE_THE_SESSION, (names,)).fetchone() is not None
            except Exception:  # noqa: BLE001 - a role that may not read the catalog
                if other.con.closed:
                    raise
                self._entered = True
        return not self.is_other

    def take(self, backend: Any, patience: float) -> Tuple[Any, bool]:
        """``(connection, whether it was used before)``. It is an Ibis backend, or None if there can be none now. When
        all are in use, wait up to ``patience`` seconds for one of them."""
        until = time.monotonic() + patience
        with self._given_back:
            while True:
                at = time.monotonic()
                self._close_idle(math.inf if self.is_other else at - _IDLE_SECONDS)
                if self.is_other:
                    return None, False
                if self._idle:
                    return self._idle.pop()[0], True
                if self._open < _MOST_BESIDE and at >= self._refused_until:
                    break
                if not self._open or at >= until:
                    return None, False
                self._given_back.wait(until - at)
            self._open += 1
        try:
            other = _another(backend)
        except Exception as exc:  # noqa: BLE001 - too many connections, or the server is away: the first one says which
            with self._lock:
                self._open -= 1
                self._given_back.notify_all()
                known, self._refused_until = bool(self._refused_until), time.monotonic() + _REFUSED_SECONDS
            if not known:
                _log.warning("PostgreSQL gives no other connection (%s). The live views take turns with the "
                             "application on the one that is open.", exc)
            return None, False
        self._refused_until = 0.0
        return other, False

    def give_back(self, other: Any) -> None:
        other._memtables.clear()  # their temporary tables are gone with the transaction
        with self._lock:
            if self._users and not (self.is_other or other.con.closed):
                self._idle.append((other, time.monotonic()))
            else:
                self._close(other)
            self._given_back.notify()

    def reopened(self) -> None:
        """The first connection is a new one. The server is back, and may give others too."""
        self._refused_until = 0.0

    def keep(self, user: Any, wanted: bool) -> None:
        with self._lock:
            if wanted:
                self._users.add(user)
            else:
                self._users.discard(user)
            if not self._users:
                self._close_idle()

    def _close_idle(self, since: float = math.inf) -> None:
        """Those that nobody uses since then, or longer."""
        for other, left in self._idle:
            if left <= since:
                self._close(other)
        self._idle = [(other, left) for other, left in self._idle if left > since]

    def _close(self, other: Any) -> None:
        self._open -= 1
        other.con.close()


def _another(backend: Any) -> Any:
    """``backend`` on a new connection with the same settings, whose transactions see one state from start to end."""
    from psycopg import IsolationLevel

    other = type(backend)(*backend._con_args, **{"connect_timeout": _CONNECT_SECONDS, **backend._con_kwargs})
    other.reconnect()
    for name in _CARRIED:
        setattr(other.con, name, getattr(backend.con, name))
    other.con.autocommit = True  # it is in no transaction but those of ``beside``
    other.con.isolation_level = IsolationLevel.REPEATABLE_READ
    other._make_memtable_finalizer = lambda _name: None
    return other


@contextmanager
def beside(backend: Any, patience: float = 0.0) -> Iterator[Any]:
    """``backend`` on a connection of the engine's own, inside a transaction that sees one state of the database from
    its first statement on, and leaves nothing behind. None if there can be none: then all take turns. ``patience``: how
    many seconds to wait for one that another read has."""
    session: Optional[_Session] = getattr(backend, _REOPEN_ATTR, None)
    with ExitStack() as using:
        yield None if session is None else _begin(session, backend, patience, using)


def _begin(session: _Session, backend: Any, patience: float, using: ExitStack) -> Any:
    while True:
        other, used = session.take(backend, patience)
        if other is None:
            return None
        try:
            if not session.is_like(other):
                session.give_back(other)
                return None
            transaction = other.con.transaction(force_rollback=True)
            transaction.__enter__()
        except Exception:  # noqa: BLE001 - the server closed it while nobody used it
            other.con.close()
            session.give_back(other)
            if not used:
                raise
        else:
            using.callback(session.give_back, other)
            using.push(transaction)
            return other


def why_alone(backend: Any) -> Optional[str]:
    """Why ``backend`` never has a connection beside its own: the application supplied that one, or SQL changed its
    session. None if it can have one, though the server may give none now."""
    session: Optional[_Session] = getattr(backend, _REOPEN_ATTR, None)
    if session is None:
        return SUPPLIED
    return CHANGED if session.is_other else None


def replication_dsn(backend: Any, name: str, settings: str) -> str:
    """What opens a replication connection to the database of ``backend``, as the same user. ``settings``: for its
    session, after those of the URI. There can be a password in it."""
    from psycopg.conninfo import make_conninfo

    info = backend.con.info
    given = {"connect_timeout": _CONNECT_SECONDS, **info.get_parameters()}
    dsn: str = make_conninfo("", **{
        **given, "password": info.password or None, "replication": "database", "application_name": name,
        "client_encoding": "UTF8", "options": f"{given.get('options', '')} {settings}".strip()})
    return dsn


def hold(own: Any, table: str) -> None:
    """Keep ``table``, as SQL writes it, from being emptied or rewritten until the transaction of ``own`` ends, a
    connection of :func:`beside`. This comes before its first read, which chooses the state that it sees.

    PostgreSQL keeps a row that was changed or deleted for whoever may still see it, but no row of a table that was
    emptied or rewritten: a transaction that sees the state before that finds the table empty. A read takes the same
    lock, but after its state was chosen.
    """
    try:
        own.con.execute(_HOLD.format(table), prepare=False)  # nosec B608
    except Exception as exc:  # what cannot be locked, such as a materialized view, is read without
        if own.con.closed or str(getattr(exc, "sqlstate", None) or "")[:2] not in {"0A", "42"}:
            raise
        own.con.execute("ROLLBACK TO pivot_hold")


def keep_beside(backend: Any, user: Any, wanted: bool) -> None:
    """Whether the connections beside the one of ``backend`` stay open between two reads, for ``user``. When nobody
    needs them any more they are closed, now or at the end of their read."""
    session: Optional[_Session] = getattr(backend, _REOPEN_ATTR, None)
    if session is not None:
        session.keep(user, wanted)


def reopenable(backend: Any) -> None:
    """Let the engine open ``backend``'s connection again: it opened this one, and nothing has used it yet."""
    if is_postgres(backend) and getattr(backend, "_can_reconnect", False):
        setattr(backend, _REOPEN_ATTR, _Session())
        _watch(backend)


def _watch(backend: Any) -> None:
    session, connection = getattr(backend, _REOPEN_ATTR), backend.con
    connection.cursor_factory = _noting(connection.cursor_factory, session)
    connection.server_cursor_factory = _noting(connection.server_cursor_factory, session)


def _noting(base: Any, session: _Session) -> Any:
    class WatchingCursor(base):  # type: ignore[misc]  # the driver's class, known at run time
        def execute(self, query: Any, *args: Any, **kwargs: Any) -> Any:
            text = query.decode("utf-8", "replace") if isinstance(query, bytes) else query
            session.note(text if isinstance(text, str) else query.as_string(self.connection))
            return super().execute(query, *args, **kwargs)

    return WatchingCursor


def reopen(backend: Any) -> bool:
    """Replace a connection the server closed, if a new one is sure to have the same session settings."""
    session: Optional[_Session] = getattr(backend, _REOPEN_ATTR, None)
    if session is None or session.changed:
        _log.error("PostgreSQL closed the connection. It is not reopened because %s: a new one could lose session "
                   "settings such as read-only or statement_timeout. Provide a new connection%s.",
                   "SQL changed its session" if session is not None else "the application supplied it",
                   ", or put the settings in the connection URI" if session is not None else "")
        return False
    old = backend.con
    try:
        backend.reconnect()
    except Exception:  # noqa: BLE001 - the server is still away: the next read tries again
        _log.warning("PostgreSQL closed the connection and does not accept a new one yet.", exc_info=True)
        return False
    for name in _CARRIED:
        setattr(backend.con, name, getattr(old, name))
    backend._memtables.clear()  # temporary tables of the old session
    session.reopened()
    _watch(backend)
    _log.warning("PostgreSQL closed the connection. A new one was opened with the same settings.")
    return True


def to_arrow(backend: Any, expr: Any) -> Any:
    """``backend.to_pyarrow(expr)`` with the numbers the server computed.

    PostgreSQL returns ``numeric`` for the average of integers and the sum of bigints, which Ibis types as double
    and int64; and for a ``numeric`` without a declared scale, Ibis assumes a scale of 9.
    """
    backend._run_pre_execute_hooks(expr)
    table_expr = expr.as_table()
    schema = table_expr.schema()
    sql = backend.compile(table_expr)
    rows: List[Any] = []
    # A named cursor reads in chunks. Its name must be unique in the session.
    with backend.con.transaction(), backend.con.cursor(name=f"pivot_{uuid.uuid4().hex}") as cursor:
        cursor.execute(sql)
        while chunk := cursor.fetchmany(_FETCH_ROWS):
            rows.extend(chunk)
    columns = [_column([row[i] for row in rows], dtype) for i, dtype in enumerate(schema.types)]
    table = pa.Table.from_arrays(columns, names=list(schema.names))
    if isinstance(expr, ir.Table):
        return table
    return table[0][0] if expr.op().shape.is_scalar() else table[0]


def _column(values: List[Any], dtype: Any) -> Any:
    target = dtype.to_pyarrow()
    if dtype.is_floating():
        return pa.array([None if v is None else float(v) for v in values], type=target)
    if dtype.is_integer():
        whole = [None if v is None else int(v) for v in values]
        try:
            return pa.array(whole, type=target)
        except (pa.ArrowInvalid, OverflowError):  # a sum of integers (REQ-AGG-004)
            return pa.array([None if v is None else Decimal(v) for v in whole], type=WIDE_INT)
    if dtype.is_decimal():
        return _decimals(values, dtype.scale)
    if dtype.is_string():
        return pa.array([_text(v) for v in values], type=target)
    return pa.array(values, type=target)


def _decimals(values: List[Any], declared: Optional[int]) -> Any:
    """Exact decimals: at the declared scale, or at the server's own when it has more digits or none is declared."""
    numbers = [None if v is None or Decimal(v).is_nan() else Decimal(v) for v in values]  # a NaN is NULL (REQ-NULL-005)
    scale, whole = declared or 0, 1
    for number in numbers:
        if number is None or not number.is_finite():
            continue
        _sign, digits, exponent = number.as_tuple()
        places = -int(exponent)
        if places > scale and declared is not None:  # zeros past the declared scale add nothing
            trailing = len(digits) - len("".join(map(str, digits)).rstrip("0")) if any(digits) else places
            places = max(scale, places - trailing)
        scale = max(scale, places)
        whole = max(whole, number.adjusted() + 1)
    dtype = pa.decimal128(38, scale) if whole + scale <= 38 else pa.decimal256(76, scale)
    return pa.array(numbers, type=dtype)


def _text(value: Any) -> Any:
    if value is None or isinstance(value, str):
        return value
    return json.dumps(value) if isinstance(value, (dict, list)) else str(value)
