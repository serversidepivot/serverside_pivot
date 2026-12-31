"""Whether one statement reads one committed state of a table. If not, a total can mix two states of it.

A refreshed view is read in one statement, which starts when the application's transactions cannot hide anything from it
(``core.transactions``). The rest is up to the database: its documentation, its settings and how the table is stored.
"""

from __future__ import annotations

import logging
from typing import Any, Callable, Dict, FrozenSet, Optional

from ..backends.table_identity import sources_of
from ..core.connection import exclusive, first_row
from ..core.transactions import newest_state
from .eligibility import Reason

__all__ = ["consistency_gap"]

_LOGGER = logging.getLogger(__name__)

# Of their own tables, at the isolation level that their connections use.
_ALWAYS = frozenset({"motherduck", "sqlite", "postgres", "oracle", "snowflake", "bigquery"})

_SQL_SERVER = """
    SELECT CAST(own.is_read_committed_snapshot_on AS INT), session.transaction_isolation_level
    FROM sys.databases AS own CROSS JOIN sys.dm_exec_sessions AS session
    WHERE own.database_id = DB_ID() AND session.session_id = @@SPID
"""
_READ_COMMITTED, _WHOLE_STATE = 2, {4, 5}  # SERIALIZABLE and SNAPSHOT
_MYSQL = """
    SELECT LOWER(table_name), SUM(engine IS NULL OR engine <> 'InnoDB') FROM information_schema.tables
    WHERE table_schema NOT IN ('information_schema', 'mysql', 'performance_schema', 'sys')
      AND LOWER(table_name) IN ({})
    GROUP BY LOWER(table_name)
"""


def _duckdb(_backend: Any, relation: Any) -> Optional[Reason]:
    read = sources_of(relation)
    if read is not None and not read.files:
        return None
    return Reason(
        "statement_not_consistent",
        "The table reads files, or sources that are not known, which can change during a read",
        "Load the data into a DuckDB table")


def _sql_server(backend: Any, _relation: Any) -> Optional[Reason]:
    row = first_row(backend, _SQL_SERVER)
    if row is not None and (row[1] in _WHOLE_STATE or (row[1] == _READ_COMMITTED and row[0])):
        return None
    return Reason(
        "snapshot_isolation_off",
        "SQL Server can mix two states of the table in one read unless row versioning is on",
        "ALTER DATABASE CURRENT SET READ_COMMITTED_SNAPSHOT ON, then call configure_live() again")


def _mysql(backend: Any, relation: Any) -> Optional[Reason]:
    read = sources_of(relation)
    tables: FrozenSet[str] = read.tables if read is not None else frozenset()
    if tables:
        with exclusive(backend), newest_state(backend):
            cursor = backend.con.cursor()
            try:
                cursor.execute(_MYSQL.format(", ".join(["%s"] * len(tables))), sorted(tables))
                found = {name: others for name, others in cursor.fetchall()}
            finally:
                cursor.close()
        if tables == set(found) and not any(found.values()):
            return None
    return Reason(
        "statement_not_consistent",
        "Only InnoDB tables are read in one state, and the tables that this one reads are not all known to be InnoDB",
        "ALTER TABLE ... ENGINE = InnoDB, and open the pivot on a table or on a query of tables, not on a view")


_ASKED: Dict[str, Callable[[Any, Any], Optional[Reason]]] = {
    "duckdb": _duckdb, "mssql": _sql_server, "mysql": _mysql, "mariadb": _mysql}


def consistency_gap(relation: Any, backend: Any, name: str) -> Optional[Reason]:
    """Why one statement on ``relation`` may not read one committed state; None if it does. ``name`` is that of the
    database. Only its metadata is read."""
    if name in _ALWAYS:
        return None
    ask = _ASKED.get(name)
    if ask is None:
        return Reason(
            "statement_not_consistent", f"It is not known whether one read on {name} sees one state of the table")
    try:
        return ask(backend, relation)
    except Exception:  # noqa: BLE001 - no right to read the metadata, or the database is away: it cannot be relied on
        _LOGGER.warning("Could not read how %s isolates a read.", name, exc_info=True)
        return Reason("statement_not_consistent", f"The settings of {name} could not be read")
