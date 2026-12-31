"""Which table a name stands for, however it is spelled.

``trades``, ``TRADES`` and ``main.trades`` can be one table. Whatever belongs to the table as a whole (its change log,
its settings, a notification) is kept under its :class:`TableIdentity`, which is the same for every spelling.
"""

from __future__ import annotations

import logging
import re
import string
from dataclasses import dataclass
from typing import Any, FrozenSet, Iterable, List, Optional, Set, Tuple

import sqlglot as sg
from ibis.expr.operations import DatabaseTable, SQLQueryResult, SQLStringView
from sqlglot import exp

from ..core.connection import exclusive, once_more, session
from ..util.sql_builder import quote_ident
from .served_tables import locate_in_duckdb

__all__ = ["Sources", "TableIdentity", "identify", "sources_of", "tables_named", "tables_shown"]

_LOGGER = logging.getLogger(__name__)

# Ibis quotes every name. In these databases a quoted name keeps its letter case, so another spelling is no name of
# the table and its lookup fails. In the others both spellings are found: they are the same table.
_CASE_SENSITIVE = frozenset({"postgres", "snowflake", "bigquery", "oracle", "clickhouse"})
_LETTERS = str.maketrans(string.ascii_uppercase, string.ascii_lowercase)  # DuckDB folds these and no other

_READS_FILES = re.compile(r"read_\w+|\w+_scan", re.IGNORECASE)
_TABLES_AND_VIEWS = """
    SELECT lower(view_name), sql FROM duckdb_views() WHERE list_contains($names, lower(view_name))
    UNION ALL SELECT lower(table_name), NULL FROM duckdb_tables() WHERE list_contains($names, lower(table_name))
"""


@dataclass(frozen=True)
class TableIdentity:
    """One table or view of the engine's database, or one query that was registered under a name.

    ``name`` stands for it in messages and in the revisions that the database keeps. ``location`` is its full name
    there, one part each for the catalog, the schema and the table. A registered query has none, nor has a temporary
    table: the engine cannot write to them.
    """

    name: str
    location: Optional[Tuple[str, ...]] = None

    @property
    def key(self) -> str:
        """What is kept in memory for it is kept under this. A query can be registered under the name of a table."""
        return self.name if self.location is not None else f"{self.name} (query)"

    @property
    def names(self) -> FrozenSet[str]:
        """What :func:`tables_shown` calls it."""
        return frozenset({(self.name if self.location is None else self.location[-1]).casefold()})

    @property
    def sql(self) -> str:
        """Its full name in a statement."""
        if self.location is None:
            raise ValueError(f"'{self.name}' is not a table of this database")
        return ".".join(quote_ident(part) for part in self.location)


def _shortest(location: Tuple[str, ...], catalog: str, schema: str) -> str:
    parts = location
    if len(location) == 3 and location[0] == catalog:
        parts = location[1:] if location[1] != schema else location[2:]
    return ".".join(f'"{part}"' if "." in part else part for part in parts)


def _in_duckdb(backend: Any, table: DatabaseTable) -> Optional[TableIdentity]:
    place = tuple(part for part in (table.namespace.catalog, table.namespace.database) if part)
    location = locate_in_duckdb(backend, table.name, place)
    if location is None or location[0] == "temp":  # only the connection that made a temporary table sees it
        return None
    with session(backend) as view:
        catalog, schema = view.con.execute("SELECT current_database(), current_schema()").fetchone()
    location = tuple(part.translate(_LETTERS) for part in location)
    return TableIdentity(_shortest(location, catalog.translate(_LETTERS), schema.translate(_LETTERS)), location)


def _current(backend: Any, what: str) -> str:
    if not hasattr(type(backend), what):
        return ""
    with exclusive(backend):
        return str(once_more(backend, lambda: getattr(backend, what)) or "")


def _in_database(backend: Any, table: DatabaseTable) -> TableIdentity:
    catalog, schema = _current(backend, "current_catalog"), _current(backend, "current_database")
    location = (table.namespace.catalog or catalog, table.namespace.database or schema, table.name)
    if backend.name not in _CASE_SENSITIVE:
        catalog, schema = catalog.casefold(), schema.casefold()
        location = (location[0].casefold(), location[1].casefold(), location[2].casefold())
    return TableIdentity(_shortest(location, catalog, schema), location)


def identify(name: str, relation: Any, engine: Any, *, registered: bool) -> TableIdentity:
    """The table that ``name`` stands for. ``relation`` is what it was resolved to, ``engine`` the connection that
    the engine reads and writes with. A registered name keeps its letter case, like the catalog."""
    operation = relation.op()
    if isinstance(operation, DatabaseTable) and relation._find_backend(use_default=False) is engine:
        if getattr(engine, "name", None) != "duckdb":
            return _in_database(engine, operation)
        table = _in_duckdb(engine, operation)
        if table is not None:
            return table
    return TableIdentity(name if registered else name.casefold())


class Sources:
    """What a relation reads: ``tables``, by their names without a schema and in lower case, and maybe ``files``."""

    def __init__(self, tables: Iterable[str]) -> None:
        self.tables = frozenset(tables)
        self.files = False
        self._expressions: Set[str] = set()  # a name can be that of a common table expression, and of a table inside it

    def _add(self, sql: str, dialect: Any) -> None:
        query = sg.parse_one(sql, read=dialect)
        self._expressions |= {expression.alias.casefold() for expression in query.find_all(exp.CTE)}
        for table in query.find_all(exp.Table):
            source = table.this
            if isinstance(source, exp.Identifier):
                self.tables |= {source.name.casefold()}
            elif isinstance(source, (exp.ReadCSV, exp.ReadParquet)):
                self.files = True
            elif isinstance(source, exp.Anonymous):
                if not _READS_FILES.fullmatch(source.name):
                    raise ValueError(f"{source.name}() can read any table")
                self.files = True

    def _look_behind_views(self, backend: Any) -> None:
        seen: Set[str] = set()
        while names := self.tables - seen:
            with session(backend) as view:
                listed = view.con.execute(_TABLES_AND_VIEWS, {"names": sorted(names)}).fetchall()
            missing = names - {name for name, _ in listed} - self._expressions
            if missing:  # temporary ones, which only the native connection has
                with exclusive(backend):
                    found = backend.con.execute(_TABLES_AND_VIEWS, {"names": sorted(missing)}).fetchall()
                if missing - {name for name, _ in found}:
                    raise ValueError(f"{sorted(missing)} are no tables or views of the database")
                listed += found
            seen |= names
            for _, text in listed:
                if text is not None:
                    self._add(text, backend.dialect)


def sources_of(relation: Any) -> Optional[Sources]:
    """What ``relation`` reads; None if it is not known. It looks behind a view in DuckDB only."""
    try:
        operation = relation.op()
        backend = relation._find_backend(use_default=False)
        read = Sources(table.name.casefold() for table in operation.find(DatabaseTable))
        for query in operation.find((SQLQueryResult, SQLStringView)):
            read._add(query.query, backend.dialect)
        if backend.name == "duckdb":
            read._look_behind_views(backend)
    except Exception:  # noqa: BLE001 - a text that cannot be read or can read any table, or no Ibis relation
        _LOGGER.debug("what a relation reads is not known", exc_info=True)
        return None
    return read


def tables_named(relation: Any) -> List[str]:
    """The tables and views that the SQL of ``relation`` names, as it writes them, as far as it can be read."""
    operation, dialect = relation.op(), relation._find_backend(use_default=False).dialect
    named = [sg.table(table.name, db=table.namespace.database, catalog=table.namespace.catalog, quoted=True)
             for table in operation.find(DatabaseTable)]
    try:
        for text in operation.find((SQLQueryResult, SQLStringView)):
            query = sg.parse_one(text.query, read=dialect)
            inside = {expression.alias for expression in query.find_all(exp.CTE)}
            named += [exp.Table(**{part: table.args.get(part) for part in ("this", "db", "catalog")})
                      for table in query.find_all(exp.Table)
                      if isinstance(table.this, exp.Identifier) and (table.args.get("db") or table.name not in inside)]
    except sg.errors.SqlglotError:
        _LOGGER.debug("the text of a query cannot be read", exc_info=True)
    return sorted({table.sql(dialect) for table in named})


def tables_shown(name: str, relation: Any) -> Optional[FrozenSet[str]]:
    """The tables whose rows ``name``, which was resolved to ``relation``, shows; None if they are not known."""
    read = sources_of(relation)
    return None if read is None else read.tables | {name.casefold(), name.rsplit(".", 1)[-1].casefold()}
