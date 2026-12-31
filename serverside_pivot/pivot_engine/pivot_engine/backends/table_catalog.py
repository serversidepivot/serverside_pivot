"""Lazy Ibis table catalog and metadata cache for cloud and local backends.

Decouples logical pivot table identifiers from physical tables on a single
local connection so that:
1. Remote Ibis table expressions (e.g., Snowflake, BigQuery, Postgres,
   MotherDuck, or pre-filtered/joined Ibis views) can be registered lazily
   without materializing full tables into worker memory via ``to_pyarrow()``.
2. Qualified cloud table names (``schema.table`` or ``catalog.schema.table``)
   resolve cleanly across Ibis dialects.
3. Table column lists and schemas are cached with a bounded TTL to avoid
   redundant ``INFORMATION_SCHEMA`` / ``DESCRIBE`` round-trips on cloud warehouses.
"""

from __future__ import annotations

import logging
import os
import threading
import time
from typing import Any, Dict, FrozenSet, List, Optional, Tuple

from ibis.common.exceptions import TableNotFound

from ..core.connection import base_lookup
from ..core.physical.oracle_parameters import OracleCteMode, OracleDatasetParameters
from ..core.rejection import RequestRejected
from .served_tables import serves
from .table_identity import TableIdentity, identify, tables_shown

_logger = logging.getLogger(__name__)


def _default_schema_cache_ttl() -> float:
    raw = os.environ.get("PIVOT_SCHEMA_CACHE_TTL_SECONDS", "300")
    try:
        val = float(raw)
        return max(0.0, val)
    except (TypeError, ValueError):
        return 300.0


class _RawConnection:
    """Expose a connection's unscoped ``table()`` to the catalog's base cache."""

    def __init__(self, con: Any, *, any_name: bool) -> None:
        self._con = con
        self._any_name = any_name

    def table(self, name: str, **location: Any) -> Any:
        if not self._any_name and not serves(self._con, name, location):
            raise DatasetNotRegisteredError(name)
        try:
            return base_lookup(self._con, name, **location)
        except TableNotFound:
            raise DatasetNotRegisteredError(name) from None


class DatasetNotRegisteredError(ValueError, RequestRejected):
    """A name that is not a registered dataset, nor, unless the catalog is limited to those, a table of the database."""

    code = "unknown_dataset"

    def __init__(self, name: str) -> None:
        super().__init__(
            f"Dataset {name!r} is not registered. Server code can give a file, a view or a query a name with "
            "load_data().")


class IbisTableCatalog:
    """Registry of lazy Ibis table expressions and cached schema metadata."""

    def __init__(
        self,
        con: Optional[Any] = None,
        *,
        default_database: Optional[str] = None,
        default_schema: Optional[str] = None,
        schema_cache_ttl: Optional[float] = None,
        schema_ttl_seconds: Optional[float] = None,
        registered_only: Optional[bool] = None,
        any_name: bool = False,
    ) -> None:
        """``any_name``: also serve what the database finds under a name besides its tables, for names that only
        server code gives."""
        self._con = con
        self._registered_only = registered_only
        self._any_name = any_name
        self.default_database = default_database or os.environ.get("BACKEND_DATABASE") or None
        self.default_schema = default_schema or os.environ.get("BACKEND_SCHEMA") or None
        effective_ttl = schema_cache_ttl if schema_cache_ttl is not None else schema_ttl_seconds
        self.schema_cache_ttl = (
            _default_schema_cache_ttl()
            if effective_ttl is None
            else max(0.0, float(effective_ttl))
        )
        self._lock = threading.RLock()
        self._registered_tables: Dict[str, Any] = {}
        self._registered_backends: Dict[str, Any] = {}
        self._oracle_cte_modes: dict[str, dict[str, OracleCteMode]] = {}
        self._dataset_parameters: dict[str, OracleDatasetParameters] = {}
        self._schema_cache: Dict[str, Tuple[Any, List[str], float]] = {}
        self._table_expr_cache: Dict[str, Tuple[Any, Any, float]] = {}
        # What was found for a name, with the relation that it was found for.
        self._identities: Dict[str, Tuple[Any, TableIdentity]] = {}
        self._shown: Dict[str, Tuple[Any, Optional[FrozenSet[str]]]] = {}
        self._generation = 0  # advanced by every change that can make a running lookup stale

    def set_backend(self, con: Optional[Any]) -> None:
        """Update the underlying Ibis backend connection if changed."""
        with self._lock:
            if con is not None and con is not self._con:
                self._con = con
                self._generation += 1
                self._forget()

    @property
    def con(self) -> Optional[Any]:
        return self._con

    @con.setter
    def con(self, value: Optional[Any]) -> None:
        with self._lock:
            self._con = value
            self._generation += 1
            self._forget()

    def _forget(self) -> None:
        """Drop what was read from the database. The caller holds the lock."""
        for known in (self._schema_cache, self._table_expr_cache, self._identities, self._shown):
            known.clear()

    def register_table(
        self,
        table_name: str,
        table_expr: Any,
        *,
        backend: Optional[Any] = None,
        oracle_cte_modes: dict[str, OracleCteMode] | None = None,
        parameters: OracleDatasetParameters | None = None,
    ) -> None:
        """Register a lazy Ibis table expression under ``table_name``."""
        key = str(table_name or "").strip()
        if not key:
            raise ValueError("table_name must be a non-empty string")
        with self._lock:
            self._generation += 1
            if self._registered_only is None and getattr(self._con, "name", None) == "oracle":
                self._registered_only = True
                self._forget()
            self._registered_tables[key] = table_expr
            if parameters is not None:
                self._dataset_parameters[key] = parameters
            else:
                self._dataset_parameters.pop(key, None)
            if backend is not None:
                self._registered_backends[key] = backend
            if oracle_cte_modes:
                self._oracle_cte_modes[key] = dict(oracle_cte_modes)
            else:
                self._oracle_cte_modes.pop(key, None)
            self._schema_cache.pop(key, None)
            self._table_expr_cache.pop(key, None)

    def unregister_table(self, table_name: str) -> None:
        """Remove a registered lazy table expression and its cached schema."""
        key = str(table_name or "").strip()
        with self._lock:
            self._generation += 1
            self._registered_tables.pop(key, None)
            self._oracle_cte_modes.pop(key, None)
            self._dataset_parameters.pop(key, None)
            backend = self._registered_backends.pop(key, None)
            self._schema_cache.pop(key, None)
            self._table_expr_cache.pop(key, None)
        if backend is not None and hasattr(backend, "close"):
            try:
                backend.close()
            except Exception:  # nosec B110
                pass

    def has_registered_table(self, table_name: str) -> bool:
        key = str(table_name or "").strip()
        with self._lock:
            return key in self._registered_tables

    def oracle_cte_modes(self, table_name: str) -> dict[str, OracleCteMode]:
        with self._lock:
            return dict(self._oracle_cte_modes.get(str(table_name).strip(), {}))

    def parameters_for(self, table_name: str) -> OracleDatasetParameters | None:
        with self._lock:
            return self._dataset_parameters.get(str(table_name).strip())

    def invalidate(self, table_name: Optional[str] = None) -> None:
        """Read the metadata of one table again, under each of its names, or that of all tables."""
        self.invalidate_tables(None if table_name is None else self.tables_shown(table_name))

    def invalidate_tables(self, tables: Optional[FrozenSet[str]]) -> None:
        """Read the metadata again of whatever shows rows of ``tables`` (as :meth:`tables_shown` names them), or of
        everything."""
        with self._lock:
            known = {*self._schema_cache, *self._table_expr_cache}
        stale = [name for name in known if self.shows(name, tables)]
        with self._lock:
            self._generation += 1
            if tables is None:
                self._forget()
            for name in stale:
                for cache in (self._schema_cache, self._table_expr_cache, self._identities, self._shown):
                    cache.pop(name, None)

    @property
    def generation(self) -> int:
        """It moves when a name may stand for something else than before."""
        return self._generation

    def identify(self, table_name: str) -> TableIdentity:
        """Which table ``table_name`` is: the same answer for every spelling. A name that finds nothing raises.

        The database is asked once per name, until the table's metadata is read again.
        """
        key = str(table_name or "").strip()
        relation = self.base_table(key)
        known = self._identities.get(key)
        if known is None or known[0] is not relation:
            known = relation, identify(key, relation, self._con, registered=self.has_registered_table(key))
            self._identities[key] = known
        return known[1]

    def written_as(self, table_name: str) -> TableIdentity:
        """The table that a write to ``table_name`` reaches: behind a query registered under a table's name, that
        table."""
        key = str(table_name or "").strip()
        found = self.identify(key)
        if found.location is None and self.has_registered_table(key):
            try:
                table = self._resolve_unregistered_table(key, _RawConnection(self._con, any_name=False))
            except DatasetNotRegisteredError:  # the query has a name of its own
                return found
            found = identify(key, table, self._con, registered=False)
        return found

    def shows(self, name: str, tables: Optional[FrozenSet[str]]) -> bool:
        """Whether ``name`` shows rows of one of ``tables`` (as :meth:`tables_shown` names them): it is another spelling,
        a query registered on it, or a view of it.

        Two tables of different schemas with the same name count as one, and what is not known counts as shown. That
        costs a read, never a wrong value.
        """
        if tables is None:
            return True
        shown = self.tables_shown(name)
        return shown is None or not shown.isdisjoint(tables)

    def tables_shown(self, name: str) -> Optional[FrozenSet[str]]:
        """The tables whose rows ``name`` shows, by their names without a schema and in lower case, and ``name`` itself.
        None if they are not known."""
        key = str(name or "").strip()
        try:
            relation = self.base_table(key)
        except Exception:  # noqa: BLE001 - the table was dropped, or the database is away
            return None
        known = self._shown.get(key)
        if known is None or known[0] is not relation:
            known = self._shown[key] = relation, tables_shown(key, relation)
        return known[1]

    def resolve_table(
        self,
        table_name: str,
        *,
        fallback_con: Optional[Any] = None,
    ) -> Any:
        """Resolve ``table_name`` to an Ibis ``Table`` expression.

        The catalog caches only *unscoped* base relations; the active row
        scope is applied on every call (REQ-SEC-001), so a cached relation can
        never carry one tenant's grant into another tenant's request.
        """
        from ..core.authority.scope import apply_scope, protected_tables

        key = str(table_name or "").strip()
        if not key:
            raise ValueError("table_name must be a non-empty string")
        con = fallback_con if fallback_con is not None else self._con
        base = self._resolve_base(key, con)
        protected = set(protected_tables(con))
        with self._lock:
            registered_backend = self._registered_backends.get(key)
        if registered_backend is not None:
            protected |= protected_tables(registered_backend)
        return apply_scope(key, base, protected=protected)

    def base_table(self, table_name: str) -> Any:
        """``table_name`` without the active row scope: for metadata only, never to read its rows."""
        return self._resolve_base(str(table_name or "").strip(), self._con)

    def _resolve_base(self, key: str, con: Optional[Any]) -> Any:
        # The lock guards this object's maps only, never a database call: warm
        # readers must not wait for another table's lookup. A lookup that an
        # invalidation overtook serves its own request but is not cached.
        with self._lock:
            registered = self._registered_tables.get(key)
            if registered is None and self._registered_only:
                raise DatasetNotRegisteredError(key)
            if registered is not None:
                return registered

            if con is None or not hasattr(con, "table"):
                raise ValueError(f"Cannot resolve table '{key}': no Ibis connection is configured")

            if self.schema_cache_ttl > 0:
                cached_expr = self._table_expr_cache.get(key)
                if cached_expr is not None and cached_expr[0] is con and cached_expr[2] > time.monotonic():
                    return cached_expr[1]
            generation = self._generation

        resolved_expr = self._resolve_unregistered_table(key, _RawConnection(con, any_name=self._any_name))
        if self.schema_cache_ttl > 0 and resolved_expr is not None:
            with self._lock:
                if self._generation == generation:
                    self._table_expr_cache[key] = (con, resolved_expr, time.monotonic() + self.schema_cache_ttl)
        return resolved_expr

    def _resolve_unregistered_table(self, key: str, con: Any) -> Any:
        # Handle qualified names: schema.table or database.schema.table
        if "." in key:
            parts = [part.strip() for part in key.split(".") if part.strip()]
            if len(parts) == 2:
                schema_part, name_part = parts
                try:
                    return con.table(name_part, database=schema_part)
                except TypeError:
                    try:
                        return con.table(name_part, schema=schema_part)
                    except Exception as exc:
                        _logger.debug("Fallback schema table lookup failed for %s: %s", key, exc)
                except Exception as exc:
                    _logger.debug("Qualified table lookup failed for %s: %s", key, exc)
            elif len(parts) == 3:
                db_part, schema_part, name_part = parts
                try:
                    return con.table(name_part, database=(db_part, schema_part))
                except Exception as exc:
                    _logger.debug("Tuple database lookup failed for %s: %s", key, exc)
                    try:
                        return con.table(name_part, database=f"{db_part}.{schema_part}")
                    except Exception as fallback_exc:
                        _logger.debug("Dotted database lookup failed for %s: %s", key, fallback_exc)

        # Apply configured default database / schema if set
        if self.default_database or self.default_schema:
            db_arg: Any = None
            if self.default_database and self.default_schema:
                db_arg = f"{self.default_database}.{self.default_schema}"
            else:
                db_arg = self.default_database or self.default_schema
            try:
                return con.table(key, database=db_arg)
            except Exception as exc:
                _logger.debug("Default database lookup failed for %s (%s): %s", key, db_arg, exc)

        return con.table(key)

    def get_schema_and_columns(
        self,
        table_name: str,
        *,
        fallback_con: Optional[Any] = None,
        force_refresh: bool = False,
    ) -> Tuple[Any, List[str]]:
        """Return ``(schema, columns)`` for ``table_name`` using the TTL cache."""
        key = str(table_name or "").strip()
        now = time.monotonic()
        if self.schema_cache_ttl > 0 and not force_refresh:
            with self._lock:
                if self._registered_only and key not in self._registered_tables:
                    raise DatasetNotRegisteredError(key)
                cached = self._schema_cache.get(key)
                if cached is not None and cached[2] > now:
                    return cached[0], list(cached[1])

        with self._lock:
            generation = self._generation
        # Schema metadata only: no rows are read, so the base relation is used.
        table_expr = self._resolve_base(key, fallback_con if fallback_con is not None else self._con)
        schema_fn = getattr(table_expr, "schema", None)
        schema = schema_fn() if callable(schema_fn) else None
        raw_cols = getattr(table_expr, "columns", None)
        if raw_cols is not None:
            columns = list(raw_cols)
        elif schema is not None and hasattr(schema, "names"):
            columns = list(schema.names)
        elif isinstance(schema, dict):
            columns = list(schema.keys())
        else:
            columns = []

        if self.schema_cache_ttl > 0:
            with self._lock:
                if self._generation == generation:
                    self._schema_cache[key] = (schema, columns, now + self.schema_cache_ttl)
        return schema, columns

    def close(self) -> None:
        with self._lock:
            backends = list(self._registered_backends.values())
            self._registered_backends.clear()
            self._registered_tables.clear()
            self._forget()
        for backend in backends:
            if hasattr(backend, "close"):
                try:
                    backend.close()
                except Exception:  # nosec B110
                    pass
