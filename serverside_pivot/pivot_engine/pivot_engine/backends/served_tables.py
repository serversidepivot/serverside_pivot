"""What a name stands for when server code did not register it: a table or a view that the database lists.

A file, a view of the system or a table that the engine keeps for itself is served once server code registers it, with
``register_ibis_table()`` or ``register_sql_dataset()``.
"""

from __future__ import annotations

import sqlite3
from typing import Any, List, Mapping, Optional, Tuple

import duckdb

from ..core.connection import exclusive, reading, session

__all__ = ["locate_in_duckdb", "serves"]

_OF_THE_ENGINE = "__pivot_"
_OF_THE_SYSTEM = {
    "bigquery": {"information_schema"},
    "clickhouse": {"system", "information_schema"},
    "databricks": {"system", "information_schema"},
    "mssql": {"sys", "information_schema"},
    "mysql": {"mysql", "sys", "information_schema", "performance_schema"},
    "oracle": {"sys", "system"},
    "postgres": {"pg_catalog", "pg_toast", "information_schema"},
    "snowflake": {"snowflake", "information_schema"},
    "trino": {"system", "information_schema"},
}


def serves(backend: Any, name: str, location: Mapping[str, Any]) -> bool:
    """Whether ``backend`` lists a table or a view ``name``. ``location`` is Ibis's: ``{"database": "schema"}``, for
    example. DuckDB and SQLite are asked. Other databases look a name up among their tables and those of the system."""
    place = tuple(part for value in location.values() for given in ([value] if isinstance(value, str) else value)
                  for part in given.split("."))
    parts = [part.strip(" \"`[]").casefold() for part in (*place, *name.split("."))]
    if any(part.startswith(_OF_THE_ENGINE) or "\0" in part for part in parts):
        return False
    engine, connection = getattr(backend, "name", None), getattr(backend, "con", None)
    if engine == "duckdb" and isinstance(connection, duckdb.DuckDBPyConnection):
        return locate_in_duckdb(backend, name, place) is not None
    if engine == "sqlite" and isinstance(connection, sqlite3.Connection):
        with reading(backend) as view:
            return _listed_by_sqlite(view.con, name, place)
    return _OF_THE_SYSTEM.get(str(engine), set()).isdisjoint(parts[:-1])


def locate_in_duckdb(backend: Any, name: str, place: Tuple[str, ...] = ()) -> Optional[Tuple[str, ...]]:
    """The full name of a table or view of DuckDB: database, schema, name. ``place`` is its schema, its database, or
    both. None if there is none."""
    with session(backend) as view:
        found = _first_listed(view.con, name, place)
    if found is None:  # temporary, or being replaced by a load: the native connection knows
        with exclusive(backend):
            found = _first_listed(backend.con, name, place)
    return found


def _first_listed(con: Any, name: str, place: Tuple[str, ...]) -> Optional[Tuple[str, ...]]:
    current, schema, search_path = con.execute(
        "SELECT current_database(), current_schema(), current_schemas(false)").fetchone()
    databases = {"temp", *(row[0].casefold() for row in con.execute(
        "SELECT database_name FROM duckdb_databases() WHERE NOT internal").fetchall())}
    candidates: List[Tuple[str, ...]]
    if not place:
        candidates = [("temp", "main", name), *((current, own, name) for own in search_path or [schema])]
    elif len(place) == 1:
        candidates = [(current, place[0], name)]
        if place[0].casefold() in databases:
            candidates += [(place[0], "main", name), (place[0], name)]
    else:
        candidates = [(*place, name)] if place[0].casefold() in databases else []
    return next((full for full in candidates if _lists(con, full)), None)


def _lists(con: Any, full_name: Tuple[str, ...]) -> bool:
    """Whether DuckDB has this table or view. It looks in its catalog only, unlike a query on the name."""
    if not all(full_name) or any('"' in part for part in full_name):
        return False
    quoted = ".".join(f'"{part}"' for part in full_name).replace("'", "''")
    try:
        return con.execute(f"SELECT 1 FROM pragma_table_info('{quoted}') LIMIT 1").fetchone() is not None  # nosec B608
    except (duckdb.CatalogException, duckdb.BinderException):
        return False


def _listed_by_sqlite(con: sqlite3.Connection, name: str, place: Tuple[str, ...]) -> bool:
    if name.casefold().startswith("sqlite_"):  # reserved by SQLite for its own tables
        return False
    databases = [row[1] for row in con.execute("PRAGMA database_list").fetchall()]
    return any(
        con.execute(
            f'SELECT 1 FROM "{database}".sqlite_master '  # noqa: S608  # nosec B608
            "WHERE type IN ('table', 'view') AND lower(name) = lower(?)", (name,)).fetchone()
        for database in databases if not place or place[-1].casefold() == database.casefold()
    )
