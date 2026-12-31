"""The tokens that tell that a table changed (``live.checks``): the one of a SQLite file, and the application's own.
That of PostgreSQL comes with everything else that it tells (``live.postgres``).

A database has one only for a plain table. What a view or a query shows can change without any write: it can use the
time of day, or read another server.
"""

from __future__ import annotations

import os
import sqlite3
import threading
from typing import Any, Callable, Optional, Tuple

from ..backends.table_identity import TableIdentity
from ..core import sqlite
from ..core.connection import first_row
from ..util.sql_builder import quote_ident
from .checks import Token
from .policy import LivePolicy

__all__ = ["ApplicationToken", "built_in_token"]


class ApplicationToken:
    """The ``change_token`` that the developer gave with ``configure_live()``."""

    in_own_thread, is_free = True, False

    def __init__(self, policy: LivePolicy) -> None:
        self._policy = policy

    def read(self) -> bytes:
        return self._policy.read_change_token()

    def close(self) -> None:
        pass


_SQLITE_PLAIN = "SELECT sql NOT LIKE 'CREATE VIRTUAL%' FROM {}.sqlite_master WHERE type = 'table' AND lower(name) = ?"


class SqliteToken:
    """The version of the file, for one connection that never writes: it grows with each commit of any other one."""

    in_own_thread, is_free = False, True

    def __init__(self, backend: Any, schema: str) -> None:
        self._backend = backend
        self._schema = schema
        self._lock = threading.Lock()
        self._connection: Optional[sqlite3.Connection] = None
        self._file: Tuple[int, int] = (0, 0)
        self._opened = 0

    def read(self) -> Tuple[int, int]:
        with self._lock:
            stat = os.stat(sqlite.file_of(self._backend, self._schema))
            if self._connection is None or self._file != (stat.st_dev, stat.st_ino):  # another file has its name now
                self._close()
                self._connection = sqlite.open_again(self._backend)
                self._file = stat.st_dev, stat.st_ino
                self._opened += 1
            version, = self._connection.execute(f"PRAGMA {quote_ident(self._schema)}.data_version").fetchone()
            return self._opened, version

    def close(self) -> None:
        with self._lock:
            self._close()

    def _close(self) -> None:
        if self._connection is not None:
            self._connection.close()
            self._connection = None


def built_in_token(backend: Any, table: TableIdentity) -> Optional[Callable[[], Token]]:
    """What makes the token that the database of ``table`` has for it; None if it has none. It reads metadata."""
    if table.location is None:
        return None
    *_, schema, name = table.location
    if sqlite.is_sqlite(backend) and sqlite.file_of(backend) and sqlite.file_of(backend, schema):
        plain = first_row(backend, _SQLITE_PLAIN.format(quote_ident(schema)), (name,))  # nosec B608
        return (lambda: SqliteToken(backend, schema)) if plain and plain[0] else None
    return None
