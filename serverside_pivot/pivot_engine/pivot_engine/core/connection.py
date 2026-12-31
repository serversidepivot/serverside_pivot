"""Who may use a backend's native connection, and when.

An Ibis backend owns one native connection (``backend.con``). It holds one transaction
and one pending result, so two threads using it at once corrupt each other: a lost
edit, an aborted transaction for every later caller, or a process frozen inside the
driver. Nothing in the package may touch it except through here
(``tests/core/test_connection_ownership.py`` checks the source):

* :func:`exclusive` owns the native connection for a write, a transaction or
  session-local state (temporary tables). A transaction holds it until it ends.
* :func:`session` gives a read a connection of its own: a cursor of DuckDB, which
  shares the database but not the connection, so reads and lookups never wait for a
  load or an edit; or a SQLite file opened again, in a thread that did not open it.
* :func:`read` and :func:`lookup` are the two common reads. A thread that owns the
  connection reads through it, so a transaction sees its own writes.
* :func:`coherent_reads` is for a read that must see what is committed now, and that nobody waits for.
* :func:`using` announces statements on any other cursor of DuckDB, and :func:`closing` ends them all: DuckDB closes the
  cursors with their connection, and the process crashes if a statement still runs on one.

Lock order: an owner must not wait for a table, store or catalog build lock. Run
cache invalidation after releasing the connection.

PostgreSQL has no cursors that read beside a transaction: one psycopg connection has
one transaction, and savepoints opened by two threads end in the wrong order. Reads,
lookups and writes therefore take turns on it; the reads of the live views have a few
connections beside it, if the engine may open them. :func:`once_more` handles one that
the server closed (``core.postgres``). They take turns on the connection of every other
database too, except those whose driver lets threads share it.
"""

from __future__ import annotations

import logging
import sys
import threading
import time
import weakref
from contextlib import contextmanager, suppress
from typing import Any, Callable, Iterable, Iterator, List

from . import sqlite
from .authority.scope import running_an_expression
from .literals import exact_decimals
from .postgres import ConnectionLostError, beside, hold, is_postgres, lost, reopen, to_arrow
from .results import ExactArrowData
from .transactions import newest_state

__all__ = ["base_lookup", "closing", "coherent_reads", "exclusive", "first_row", "lookup", "once_more", "prepare",
           "read", "read_batches", "reading", "session", "take_over", "using"]

_LOGGER = logging.getLogger(__name__)
_OWNER_ATTR = "_pivot_connection_owner"
_CREATE_LOCK = threading.Lock()
_PATIENCE = 5.0  # seconds that a live read waits for the connection of another one, before it takes turns with all
_LAST_STATEMENTS = 5.0  # seconds that the closing of a connection waits for the statements that run
_AGAIN = 0.02  # seconds: a read of several statements starts the next one after the first was interrupted
# Their drivers, or the engine itself, run the statements of several threads on one connection.
_SHARED_BY_THREADS = frozenset({
    "athena", "bigquery", "datafusion", "oracle", "polars", "pyspark", "snowflake", "trino"})


class _Use:
    """Statements of one thread on one cursor."""

    def __init__(self, uses: _Uses, writes: bool) -> None:
        self.cursor: Any = None
        self.thread = threading.get_ident()
        self.writes = writes
        self._uses = uses

    def may_close(self) -> bool:
        """The statements are over. Whether this thread closes the cursor: if not, it is closed with the connection."""
        return self._uses.may_close(self)


class _Uses:
    """Who uses the cursors of a DuckDB connection, until it is closed."""

    def __init__(self) -> None:
        self._changed = threading.Condition()
        self._open: List[_Use] = []
        self._ended = False

    @contextmanager
    def one(self, writes: bool) -> Iterator[_Use]:
        use = _Use(self, writes)
        with self._changed:
            self._refuse_if_ended()
            self._open.append(use)
        try:
            yield use
        finally:
            with self._changed:
                use.cursor = None
                self._open.remove(use)
                self._changed.notify_all()

    def take_over(self, cursor: Any) -> None:
        with self._changed:
            self._refuse_if_ended()
            for use in self._open:
                if use.cursor is cursor:
                    use.thread = threading.get_ident()

    def may_close(self, use: _Use) -> bool:
        with self._changed:
            if self._ended and use.thread != threading.get_ident():
                return False
            use.cursor, use.thread = None, threading.get_ident()
            return True

    def end(self, deadline: float) -> bool:
        """Let no other use begin, stop the reads and wait for the writes. False if a statement still runs then."""
        with self._changed:
            self._ended = True
            while True:
                others = [use for use in self._open if use.thread != threading.get_ident()]
                left = deadline - time.monotonic()
                if not others or left <= 0:
                    return not others
                for use in others:
                    if use.cursor is not None and not use.writes:
                        with suppress(Exception):
                            use.cursor.interrupt()
                self._changed.wait(min(left, _AGAIN))

    def _refuse_if_ended(self) -> None:
        if self._ended:
            import duckdb

            raise duckdb.ConnectionException("Connection Error: Connection already closed!")


class _Owner:
    """A re-entrant lock that can say whether the calling thread holds it."""

    def __init__(self) -> None:
        self.uses = _Uses()  # of its cursors, by the threads that do not hold it
        self._lock = threading.RLock()
        self._depth = 0
        self._thread = 0

    def held(self) -> bool:
        return self._depth > 0 and self._thread == threading.get_ident()

    def nested(self) -> bool:
        return self._depth > 1

    def __enter__(self) -> None:
        self.acquire()

    def acquire(self, timeout: float = -1) -> bool:
        if not self._lock.acquire(timeout=timeout):
            return False
        self._thread = threading.get_ident()
        self._depth += 1
        return True

    def __exit__(self, *_exc: object) -> None:
        self._depth -= 1
        self._lock.release()


_OWNER_OF_NATIVE = _Owner()  # shared by the connections of drivers that take no attribute


def _is_duckdb(backend: Any) -> bool:
    return getattr(backend, "name", None) == "duckdb" and callable(
        getattr(getattr(backend, "con", None), "cursor", None))


def _owner(backend: Any) -> _Owner:
    # An attribute, not a mapping: Ibis compares in-memory backends by parameters, so two different
    # databases are equal as dictionary keys.
    owner = getattr(backend, _OWNER_ATTR, None)
    if owner is None:
        with _CREATE_LOCK:
            owner = getattr(backend, _OWNER_ATTR, None)
            if owner is None:
                owner = _Owner()
                try:
                    object.__setattr__(backend, _OWNER_ATTR, owner)
                except AttributeError:
                    return _OWNER_OF_NATIVE
    return owner


@contextmanager
def exclusive(backend: Any) -> Iterator[None]:
    """Own ``backend``'s native connection (re-entrant)."""
    if backend is None or getattr(backend, "name", None) in _SHARED_BY_THREADS:
        yield
        return
    with _owner(backend):
        yield


@contextmanager
def using(backend: Any, *, writes: bool = False) -> Iterator[_Use]:
    """Around statements on a cursor of the DuckDB ``backend``, from before it is made until it is closed. The caller
    says which one it is. If the connection is closed meanwhile, a read is interrupted, and a write is waited for."""
    with (_owner(backend).uses if _is_duckdb(backend) else _Uses()).one(writes) as use:
        yield use


def take_over(backend: Any, cursor: Any) -> None:
    """This thread goes on with the session on ``cursor`` that another one opened."""
    _owner(backend).uses.take_over(cursor)


@contextmanager
def closing(backend: Any) -> Iterator[bool]:
    """Around the end of the native connection. Nothing uses it any more, unless this yields False: a statement still
    runs. Then the connection must not be closed, and ends with the last thread that uses it."""
    if not _is_duckdb(backend):
        yield True
        return
    owner = _owner(backend)
    deadline = time.monotonic() + (0.0 if sys.is_finalizing() else _LAST_STATEMENTS)  # the other threads are gone then
    if not (owner.uses.end(deadline) and owner.acquire(max(0.0, deadline - time.monotonic()))):
        _LOGGER.warning("A statement still runs on a DuckDB connection that is closed. The connection ends with it.")
        yield False
        return
    try:
        yield True
    finally:
        owner.__exit__()


def once_more(backend: Any, statement: Callable[[], Any]) -> Any:
    """Run a statement that changes nothing (a read, or the ``BEGIN`` of a write) on the connection this thread
    owns. If the server had closed the connection, run it once more on a new one, when there may be one."""
    if not is_postgres(backend):
        return statement()
    # Inside a transaction the earlier statements are lost with the connection: the caller must know.
    alone = not _owner(backend).nested() and backend.con.info.transaction_status.name in {"IDLE", "UNKNOWN"}
    try:
        return statement()
    except Exception as exc:
        if not lost(backend):
            raise
        if not alone or not reopen(backend):
            raise ConnectionLostError() from exc
    return statement()


def _cover(backend: Any, view: Any) -> None:
    """Hold ``view``, ``backend`` on another connection, to the same rule for raw SQL."""
    from .authority.scope import connection_guard

    guard = connection_guard(backend)
    if guard is not None:
        guard.cover(view)


@contextmanager
def session(backend: Any, *, writes: bool = False) -> Iterator[Any]:
    """A view of a DuckDB ``backend`` on its own cursor, or of a SQLite one on the file opened again. It is closed on
    exit: never keep it or its results."""
    if sqlite.is_sqlite(backend):
        connection = sqlite.open_again(backend)
        try:
            yield _view(backend, connection)
        finally:
            connection.close()
        return
    with using(backend, writes=writes) as use:
        connection = use.cursor = backend.con.cursor()
        try:
            yield _view(backend, connection)
        finally:
            if use.may_close():
                connection.close()


def _view(backend: Any, connection: Any) -> Any:
    """``backend`` on another ``connection`` to its database."""
    view = object.__new__(type(backend))
    guarded = {"table", "sql", "raw_sql"}
    view.__dict__.update({k: v for k, v in backend.__dict__.items()
                          if k not in guarded and not k.startswith("_pivot_")})
    view.con = connection
    # Registered in-memory tables belong to one connection, and go with this one.
    view._memtables = weakref.WeakSet()
    view._make_memtable_finalizer = lambda _name: None
    if sqlite.is_sqlite(backend):
        view._post_connect(backend._type_map)  # the functions that Ibis gives to a connection
    _cover(backend, view)
    return view


def _apart(backend: Any) -> bool:
    """Whether this thread reads on a connection of its own: with DuckDB unless it owns the native one, with SQLite if
    it did not open it."""
    if sqlite.is_sqlite(backend):
        return sqlite.elsewhere(backend)
    return _is_duckdb(backend) and not _owner(backend).held()


@contextmanager
def reading(backend: Any) -> Iterator[Any]:
    """``backend``, or a view of it on the connection that this thread reads with. Only for its catalog."""
    if _apart(backend):
        with session(backend) as view:
            yield view
    else:
        with exclusive(backend):
            yield backend


def first_row(backend: Any, sql: str, parameters: Any = ()) -> Any:
    """One row of what the database tells about itself now; None if there is none."""
    def ask(own: Any) -> Any:
        with newest_state(own):
            cursor = own.con.cursor()
            try:
                cursor.execute(sql, parameters) if parameters else cursor.execute(sql)
                return cursor.fetchone()
            finally:
                cursor.close()

    with reading(backend) as own:
        return once_more(own, lambda: ask(own))


def _only_on_the_native_connection(backend: Any) -> tuple[type[BaseException], ...]:
    """What a session of DuckDB raises for a temporary table, which only the native connection has."""
    if not _is_duckdb(backend):
        return ()
    import duckdb
    from ibis.common.exceptions import TableNotFound

    return (duckdb.CatalogException, TableNotFound)


def read(expr: Any, method: str = "to_pyarrow") -> Any:
    """``expr.to_pyarrow()`` (or ``execute``): the one place where results leave a database."""
    with exact_decimals():
        return _read(expr, method)


def _read(expr: Any, method: str) -> Any:
    try:
        backend = expr._find_backend()
    except Exception:  # noqa: BLE001 - no single backend (in-memory tables only): Ibis decides
        return getattr(expr, method)()
    if _apart(backend):
        try:
            with session(backend) as view:
                return _run(view, expr, method)
        except _only_on_the_native_connection(backend):
            pass
    with exclusive(backend):
        return once_more(backend, lambda: _run(backend, expr, method))


@running_an_expression()
def _run(backend: Any, expr: Any, method: str) -> Any:
    """``expr`` on the connection of ``backend``, which this thread may use."""
    if method != "to_pyarrow":
        return getattr(backend, method)(expr)
    if is_postgres(backend):
        return to_arrow(backend, expr)
    if sqlite.is_sqlite(backend):
        from .physical.fetch import sqlite_to_pyarrow

        return sqlite_to_pyarrow(backend, expr)
    if getattr(backend, "name", None) == "oracle":
        from .physical.fetch import oracle_to_pyarrow

        backend._run_pre_execute_hooks(expr.as_table())
        return oracle_to_pyarrow(expr, backend.con)
    if not _is_duckdb(backend):
        return backend.to_pyarrow(expr)
    # What Ibis's own ``to_pyarrow`` does, except that an integer sum may be wider than its declared type.
    relation = backend._to_duckdb_relation(expr)
    return expr.__pyarrow_result__(relation.to_arrow_table(), data_mapper=ExactArrowData)


def _read_beside(other: Any, expr: Any) -> Any:
    try:
        with exact_decimals():
            return _run(other, expr, "to_pyarrow")
    except Exception as exc:
        if lost(other):  # the reads before this one saw a state that a new connection does not
            raise ConnectionLostError() from exc
        raise


@contextmanager
def coherent_reads(backend: Any, tables: Iterable[str] = ()) -> Iterator[tuple[Any, Callable[[Any], Any]]]:
    """``(connection, read)`` whose reads see what is committed now. ``tables``: that they read, as SQL writes them;
    PostgreSQL has to know.

    With DuckDB, a SQLite file, and PostgreSQL if the engine may open connections there, they run in one transaction on
    a ``connection`` of their own, beside any write, and all see the state that the first one finds, except in a
    temporary table of DuckDB. With the others (``None``) each sees what is committed when it runs. A connection inside
    a transaction that hides this raises ``core.transactions.OpenTransactionError``.
    """
    if is_postgres(backend) and not _owner(backend).held():
        with beside(backend, _PATIENCE) as other:
            if other is not None:
                for table in tables:
                    hold(other, table)
                _cover(backend, other)
                yield other.con, lambda expr: _read_beside(other, expr)
                return
    own = bool(sqlite.file_of(backend)) if sqlite.is_sqlite(backend) else _is_duckdb(backend)
    if not own or (_is_duckdb(backend) and _owner(backend).held()):
        with exclusive(backend), newest_state(backend):
            yield None, read
        return
    with session(backend) as view:
        view.con.execute("BEGIN TRANSACTION")
        try:
            def coherent(expr: Any) -> Any:
                with exact_decimals():
                    try:
                        return _run(view, expr, "to_pyarrow")
                    except _only_on_the_native_connection(backend):
                        with exclusive(backend):
                            return _run(backend, expr, "to_pyarrow")

            yield view.con, coherent
        finally:
            view.con.execute("ROLLBACK")


@contextmanager
def read_batches(backend: Any, expr: Any, chunk_size: int) -> Iterator[Any]:
    """Keep a stream on the connection that owns its data until closed."""
    if _apart(backend):
        with session(backend) as view:
            try:
                with exact_decimals():
                    reader = view.to_pyarrow_batches(expr, chunk_size=chunk_size)
            except _only_on_the_native_connection(backend):
                pass
            else:
                # Never replay a partially consumed stream on a consumer error.
                with reader:
                    yield reader
                return
    with exclusive(backend):
        with exact_decimals():
            reader = backend.to_pyarrow_batches(expr, chunk_size=chunk_size)
        with reader:
            yield reader


def lookup(backend: Any, name: str, **location: Any) -> Any:
    """``backend.table(name)`` without sharing the native connection; the row scope applies as it does there."""
    from .authority.scope import apply_scope, connection_guard

    guard = connection_guard(backend)
    relation = base_lookup(backend, name, **location)
    return relation if guard is None else apply_scope(name, relation, protected=guard.protected)


def base_lookup(backend: Any, name: str, **location: Any) -> Any:
    """The relation before its row scope. For the table catalog only, which caches it and applies the scope."""
    from .authority.scope import connection_guard

    guard = connection_guard(backend)
    native = guard.raw_table if guard is not None else backend.table
    if _apart(backend):
        try:
            with session(backend) as view:
                return view.table(name, **location).op().copy(source=backend).to_expr()
        except _only_on_the_native_connection(backend):
            pass  # temporary, or being replaced by a load: the owner's view is the settled one
    with exclusive(backend):
        return once_more(backend, lambda: native(name, **location))


def prepare(backend: Any, expr: Any) -> None:
    """Register what a statement on its own cursor needs from the native connection.

    Only Python functions live there: builtin markers (``__pivot_bind``) need no registration, and a
    cursor registers its own in-memory tables. A statement without functions never waits for an owner.
    """
    if not _is_duckdb(backend):
        if not _apart(backend):  # another connection registers what it needs when it reads
            with exclusive(backend):
                backend._run_pre_execute_hooks(expr)
        return
    from ibis.expr.operations import ScalarUDF

    if any(udf.__input_type__.name.lower() != "builtin" for udf in expr.op().find(ScalarUDF)):
        with exclusive(backend):
            backend._register_udfs(expr)
