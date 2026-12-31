"""What makes a DuckDB table exact: every change to it comes through this process.

DuckDB does not tell that a table changed. A table of the adapter's own database is exact because
``push_stream_changes()``, and every other writer of this package, publishes what it committed. Whether there are other
writers is found out by an audit (``live.audit``).
"""

from __future__ import annotations

import re
from typing import Any, List, NamedTuple, Optional, Tuple

from ..backends.table_identity import TableIdentity
from ..core.connection import session
from .eligibility import Reason

__all__ = ["StoredTable", "exact_gaps", "stored_table"]

_COLLATE = re.compile(r"\bcollate\b", re.IGNORECASE)
# Only what DuckDB stores itself has this process as its single writer. An identity folds the letters A to Z, as DuckDB
# does.
_STORED = """
    SELECT stored.sql, current_setting('default_collation'), stored.database_name = current_database()
    FROM duckdb_tables() AS stored JOIN duckdb_databases() AS databases USING (database_name)
    WHERE databases.type = 'duckdb' AND NOT stored.temporary
      AND [translate(name, 'ABCDEFGHIJKLMNOPQRSTUVWXYZ', 'abcdefghijklmnopqrstuvwxyz')
           FOR name IN [stored.database_name, stored.schema_name, stored.table_name]] = ?
"""

_SEVERAL_PROCESSES = Reason(
    "several_processes",
    "The application runs several server processes, and a change pushed to one of them does not reach the others",
    "Run one server process, or use a PostgreSQL table")
_COLLATED = Reason(
    "collated_text", "The table compares text with a collation, which only the database applies",
    "Remove the collation from the table and from DuckDB's default_collation setting")
_WRITTEN_ELSEWHERE = Reason(
    "written_elsewhere",
    "The table was written with other SQL than push_stream_changes(), and such a change is not announced",
    "Write to it with push_stream_changes(), or call notify_changed() right after each write, and restart the "
    "application")
_HAS_A_TOKEN = Reason(
    "change_token", "configure_live() has a change_token, so the table is written elsewhere",
    "Write to it with push_stream_changes(), and call configure_live() without a change_token")


class StoredTable(NamedTuple):
    """A table that DuckDB stores itself."""

    collated: bool
    own: bool  # of the adapter's own database. One transaction writes to one database


def stored_table(backend: Any, table: TableIdentity) -> Optional[StoredTable]:
    """None if ``table`` is something else, such as a view."""
    if table.location is None:
        return None
    with session(backend) as view:
        found = view.con.execute(_STORED, [list(table.location)]).fetchone()
    return found and StoredTable(bool(_COLLATE.search(found[0] or "") or found[1]), found[2])


def exact_gaps(
    name: str, stored: Optional[StoredTable], *, written_elsewhere: bool, has_a_token: bool, several_processes: bool,
) -> Tuple[Reason, ...]:
    """Why the changes of the table ``name`` cannot be followed one by one."""
    gaps: List[Reason] = []
    if stored is None or not stored.own:
        gaps.append(Reason(
            "not_a_table",
            f"'{name}' is a view, a query or a table of another database, so its changes do not come through "
            "this process",
            "Open the pivot on a table of the adapter's own DuckDB database, and write to it with "
            "push_stream_changes()"))
    elif stored.collated:
        gaps.append(_COLLATED)
    if has_a_token:
        gaps.append(_HAS_A_TOKEN)
    elif written_elsewhere:
        gaps.append(_WRITTEN_ELSEWHERE)
    if several_processes:
        gaps.append(_SEVERAL_PROCESSES)
    return tuple(gaps)
