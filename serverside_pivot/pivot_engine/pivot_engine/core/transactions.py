"""The state of the database that a read sees on a connection that others use too.

Inside a transaction a connection can return the same old rows for ever (REPEATABLE READ, SNAPSHOT), or rows that nobody
committed. A live read must see what is committed when it runs: it never runs inside a transaction that somebody else
opened, unless each statement there sees the newest state, and it leaves none open.

The other databases are not listed: their connections open a transaction only when they are told to, and a statement
reads what is committed when it starts.
"""

from __future__ import annotations

from contextlib import contextmanager
from typing import Any, Callable, Dict, Iterator, Optional

__all__ = ["OpenTransactionError", "newest_state"]

_End = Optional[Callable[[], Any]]


class OpenTransactionError(RuntimeError):
    """A read would not see what is committed now."""

    def __init__(self) -> None:
        super().__init__(
            "The connection to the database is inside a transaction that the application opened, so a read would not "
            "see the changes that were committed since. End the transaction, or give the adapter its own connection.")


def _postgres(con: Any) -> _End:
    status = con.info.transaction_status.name
    if status == "INTRANS":
        from psycopg.rows import tuple_row

        with con.cursor(row_factory=tuple_row) as cursor:
            isolation, wrote = cursor.execute(
                "SELECT current_setting('transaction_isolation'), txid_current_if_assigned() IS NOT NULL").fetchone()
        if isolation == "read committed" and not wrote:
            return None
    if status in {"IDLE", "UNKNOWN"}:  # a statement of ours has its own transaction, and an unknown state is a lost
        return None  # connection, which the read itself handles
    raise OpenTransactionError()


def _mysql(con: Any) -> _End:
    cursor = con.cursor()
    try:
        # For the next transaction only, and refused inside one. A single statement is one by itself.
        cursor.execute("SET TRANSACTION ISOLATION LEVEL READ COMMITTED")
    except Exception as exc:
        if exc.args and exc.args[0] == 1568:
            raise OpenTransactionError() from exc
        raise
    finally:
        cursor.close()
    return None


def _sql_server(con: Any) -> _End:
    cursor = con.cursor()
    try:
        (level,) = cursor.execute("SELECT @@TRANCOUNT").fetchone()
        if not level:
            return None if con.autocommit else con.rollback  # any read opens a transaction and leaves it open
        (isolation,) = cursor.execute(
            "SELECT transaction_isolation_level FROM sys.dm_exec_sessions WHERE session_id = @@SPID").fetchone()
    finally:
        cursor.close()
    if isolation != 2:  # READ COMMITTED: each statement sees the newest state
        raise OpenTransactionError()
    return None


def _oracle(con: Any) -> _End:
    if getattr(con, "transaction_in_progress", False):
        raise OpenTransactionError()
    return con.rollback  # type: ignore[no-any-return]  # a session at SERIALIZABLE keeps the state of its first read


def _sqlite(con: Any) -> _End:
    if con.in_transaction:
        raise OpenTransactionError()
    return None


_BEFORE: Dict[str, Callable[[Any], _End]] = {
    "postgres": _postgres, "mysql": _mysql, "mssql": _sql_server, "oracle": _oracle, "sqlite": _sqlite}


@contextmanager
def newest_state(backend: Any) -> Iterator[None]:
    """Each statement inside reads what is committed when it runs. The caller owns the connection meanwhile."""
    before = _BEFORE.get(str(getattr(backend, "name", None)))
    end = before(backend.con) if before is not None else None
    try:
        yield
    finally:
        if end is not None:
            end()
