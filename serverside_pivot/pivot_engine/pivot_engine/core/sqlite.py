"""SQLite in a server: a connection works only in the thread that opened it.

Other threads open the file again for each read (:func:`open_again`), which costs about a millisecond. A database in
memory has one connection, so only the thread that opened it can read it.
"""

from __future__ import annotations

import os
import re
import sqlite3
from typing import Any, List, Tuple
from urllib.parse import quote

__all__ = ["elsewhere", "file_of", "is_sqlite", "one_thread", "open_again", "remember_files"]

_FILES_ATTR = "_pivot_sqlite_files"


def is_sqlite(backend: Any) -> bool:
    return getattr(backend, "name", None) == "sqlite" and isinstance(getattr(backend, "con", None), sqlite3.Connection)


def elsewhere(backend: Any) -> bool:
    """Whether another thread opened ``backend``'s connection, so this one cannot use it."""
    return not remember_files(backend)


def remember_files(backend: Any) -> bool:
    """Note which files ``backend``'s connection has open now, for other threads. False if this is another thread."""
    _ = backend.con.total_changes  # any thread may ask; it raises if the connection is closed
    try:
        rows = backend.con.execute("PRAGMA database_list").fetchall()
    except sqlite3.ProgrammingError:
        return False
    object.__setattr__(backend, _FILES_ATTR, [(row[1], row[2]) for row in rows if row[1] != "temp"])
    return True


def _files(backend: Any) -> List[Tuple[str, str]]:
    """The name and the path of each database that ``backend`` has open; no path for one in memory."""
    known: List[Tuple[str, str]] = getattr(backend, _FILES_ATTR, None) or []
    if not known:  # its own thread never used it here: what it was opened with
        given = [*getattr(backend, "_con_args", ()), getattr(backend, "_con_kwargs", {}).get("database")]
        path = next((str(each) for each in given if each and str(each) != ":memory:"), "")
        known = [("main", os.path.abspath(re.sub(r"^/(?=[A-Za-z]:)", "", path)) if path else "")]
    return known


def file_of(backend: Any, schema: str = "main") -> str:
    """The path of the database, or of one attached to it, which can be opened again; empty if it is in memory."""
    return next((path for name, path in _files(backend) if name == schema), "")


def one_thread(backend: Any) -> bool:
    """Whether only the thread that opened ``backend`` can read it: it is a database in memory."""
    return is_sqlite(backend) and not file_of(backend)


def _existing(path: str) -> str:
    """The URI of a file that SQLite opens, and does not create if it is gone."""
    path = quote(path.replace(os.sep, "/"), safe=":/")
    return f"file://{'' if path.startswith('/') else '/'}{path}?mode=rw"


def open_again(backend: Any) -> sqlite3.Connection:
    """Another connection to the same files, for one thread at a time. The caller closes it."""
    (_, main), *attached = _files(backend)
    if not main:
        raise sqlite3.ProgrammingError(
            "A SQLite database in memory can only be read by the thread that opened it. Use a file.")
    connection = sqlite3.connect(_existing(main), uri=True, check_same_thread=False, isolation_level=None)
    try:
        for name, path in attached:
            if path:
                quoted = name.replace('"', '""')
                connection.execute(f'ATTACH ? AS "{quoted}"', (_existing(path),))
    except BaseException:
        connection.close()
        raise
    return connection
