"""The tables behind the live views of an adapter: what a push writes, and which changes a read sees.

A push is one transaction. Its rows go to the live views of the table through the change log of the database
(``live.changes``), and so does the news of a change whose rows are not known.
"""

from __future__ import annotations

from contextlib import ExitStack, contextmanager, nullcontext
import json
import logging
import time
import uuid
from typing import TYPE_CHECKING, Any, Callable, Dict, Iterator, List, Mapping, NamedTuple, Optional, Sequence, Tuple

import pyarrow as pa

from ..backends.table_identity import TableIdentity, tables_named
from ..core.connection import coherent_reads, session
from ..core.postgres import is_postgres
from ..live.changes import ChangeLog, CommittedChangeBatch, Follower, TableLog, changes_of, duckdb_file
from ..live.freshness import now
from ..live.push import PUSH_MODES, RowWriter, SourceMutationError, columns_of, schema_version_of

if TYPE_CHECKING:
    from ..live.collation import Ask
    from ..live.eligibility import Reason
    from ..live.replication import Sight

_LOGGER = logging.getLogger(__name__)


class DuckDBSingleOwnerError(RuntimeError):
    """A DuckDB file is used by an application that runs several server processes."""

    code = "duckdb_single_owner_violation"


class CommittedState(NamedTuple):
    """What a read sees of a table: every change up to ``revision``, and no later one unless the log names it too."""

    revision: int
    schema_version: str
    read: Callable[[Any], Any]
    together: bool  # whether all the reads see one state
    as_of: float  # a moment just before (``freshness.now``)
    # Of a table whose changes the database tells: which later ones the read sees all the same, or why nobody knows.
    sight: Optional["Sight"] = None
    gap: Optional["Reason"] = None
    ask: Optional["Ask"] = None  # runs a statement of PostgreSQL that gives one row


def _is_duckdb(con: Any) -> bool:
    return getattr(con, "name", None) == "duckdb"


def _asking(connection: Any) -> "Ask":
    """What asks PostgreSQL for one row on the ``connection`` of a read."""
    from psycopg.rows import tuple_row

    def ask(sql: str, parameters: Any = None) -> Any:
        # In a part of the transaction: a statement that the server refuses does not end the read.
        with connection.transaction(), connection.cursor(row_factory=tuple_row) as cursor:
            return cursor.execute(sql, parameters).fetchone()

    return ask


class VersionedSourceAdapter:
    """The tables that the live views of one adapter follow."""

    def __init__(
        self,
        controller: Any,
        *,
        distributed_runtime: Optional[Any] = None,
    ) -> None:
        self._controller = controller
        self._distributed_runtime = (
            distributed_runtime if distributed_runtime is not None
            else getattr(controller, "distributed_runtime", None)
        )
        if self._distributed_runtime is not None and _is_duckdb(controller.con) and duckdb_file(controller.con):
            raise DuckDBSingleOwnerError(
                "A DuckDB file belongs to one server process. It cannot be used with PIVOT_DISTRIBUTED_RUNTIME."
            )
        self.server_epoch_id: str = uuid.uuid4().hex  # the numbers of the changes start again in another process
        self._arrow_sources: Dict[str, Tuple[TableLog, int, pa.Table]] = {}
        self._unpublished: Dict[str, CommittedChangeBatch] = {}

    @property
    def changes(self) -> ChangeLog:
        return changes_of(self._controller.con)

    def identify(self, table: str) -> TableIdentity:
        """The table that ``table`` names. All its spellings share one log."""
        return self._controller.catalog.identify(table)

    def log_of(self, table: str) -> TableLog:
        return self.changes.of(self.identify(table), self._controller.catalog)

    def follow(self, table: str, on_change: Callable[[], None] = lambda: None) -> Follower:
        """Keep the changes of ``table`` from now on. Close it when they are not needed any more. ``on_change`` is
        called after each of them, and may not wait for anything."""
        return Follower(self.log_of(table), table, self._controller.catalog, on_change)

    # ------------------------------------------------------------- what a read sees

    @contextmanager
    def committed_state(self, table: str) -> Iterator[CommittedState]:
        """What is committed in ``table`` now, for a read of any length: writes go on beside it.

        On a connection of its own every ``read(expression)`` sees the same state (``together``). On one that all share
        it can see a later change too, which the log has then under a greater number.
        """
        identity = self.identify(table)
        log = self.changes.of(identity, self._controller.catalog)
        relation = self._controller.catalog.base_table(table)
        backend = relation._find_backend(use_default=False)
        duckdb, postgres = _is_duckdb(backend), is_postgres(backend)
        tables = tables_named(relation) if postgres else ()
        with ExitStack() as reading:
            # A push commits and adds its rows under this lock, so the state has them if its number says so.
            with log.lock if duckdb else nullcontext():
                revision, as_of = log.now(), now()
                connection, read = reading.enter_context(coherent_reads(backend, tables))
                sight, gap = None, None
                if not duckdb:  # nothing is read yet, and the connection may have been in use for long
                    revision, as_of = log.now(), now()
                    if log.feed is not None:
                        sight, gap = log.feed.sight(connection)
                        revision = sight.revision if sight is not None else revision
                if duckdb and identity.location is not None:
                    schema_version = _columns_version(connection or backend.con, identity)
                else:
                    schema_version = self._columns_now(table)
                log.define(schema_version)
            yield CommittedState(revision, schema_version, read, connection is not None, as_of, sight, gap,
                                 _asking(connection or backend.con) if postgres else None)

    def _columns_now(self, table: str) -> str:
        return schema_version_of(self._controller.table_schema(table)[0].items())

    def begin(self, cursor: Any, table: str) -> Tuple[int, str]:
        """Start a transaction of a DuckDB ``cursor``, and return ``(revision, schema version)`` of what it sees."""
        identity = self.identify(table)
        log = self.changes.of(identity, self._controller.catalog)
        with log.lock:
            revision = log.now()
            cursor.execute("BEGIN TRANSACTION")
            if identity.location is not None:
                schema_version = _columns_version(cursor, identity)
            else:
                schema_version = self._columns_now(table)
            log.define(schema_version)
        return revision, schema_version

    def read_coherent_revision(self, table: str) -> Tuple[int, str]:
        """``(revision, schema version)`` of what is committed now. No row is read."""
        backend = self._controller.catalog.base_table(table)._find_backend(use_default=False)
        if _is_duckdb(backend):
            with self.committed_state(table) as state:
                return state.revision, state.schema_version
        log = self.log_of(table)
        revision, schema_version = log.now(), self._columns_now(table)
        log.define(schema_version)
        return revision, schema_version

    def register_immutable_arrow_source(self, table: str, arrow_table: pa.Table) -> Tuple[int, str]:
        """Say that ``table`` holds the rows of ``arrow_table``: until it changes, a baseline of it needs no copy."""
        log = self.log_of(table)
        revision, schema_version = self.read_coherent_revision(table)
        self._arrow_sources[log.table.key] = (log, revision, arrow_table)
        return revision, schema_version

    def get_immutable_arrow_source(self, table: str) -> Optional[Tuple[int, str, pa.Table]]:
        if not self._arrow_sources:
            return None
        log = self.log_of(table)
        known, revision, arrow_table = self._arrow_sources.get(log.table.key, (None, 0, None))
        if known is not log or log.changed_at > revision:
            self._arrow_sources.pop(log.table.key, None)
            return None
        return revision, log.schema_version, arrow_table

    # ------------------------------------------------------------- what changes

    def apply_mutation_batch(
        self,
        table: str,
        rows: Sequence[Mapping[str, Any]],
        *,
        mode: str = "upsert",
        key_fields: Optional[Sequence[str]] = None,
        source: str = "push",
    ) -> CommittedChangeBatch:
        """Write ``rows`` to a DuckDB table in one transaction, and tell every live view that shows them."""
        mode = str(mode or "upsert").strip().lower()
        if mode not in PUSH_MODES:
            raise SourceMutationError(f"Unsupported stream mutation mode: '{mode}'.")
        controller = self._controller
        identity = controller.catalog.written_as(table)
        log = self.changes.of(identity, controller.catalog)
        if not rows and mode != "replace":
            return CommittedChangeBatch(
                table=identity.name, source_revision=log.now(), schema_version=log.schema_version,
                committed_at=time.time(), mode=mode, source=source)
        if not _is_duckdb(controller.con):
            raise SourceMutationError(
                f"Atomic local mutation is only supported on managed DuckDB tables (table='{table}').")
        if identity.location is None:
            raise SourceMutationError(
                f"'{table}' is not a table of the adapter's DuckDB database, so it cannot be written.")
        # A pivot of this adapter can need several statements for one answer. No push comes between them.
        with controller.execution_locks.lock_for(identity.name), log.writer, session(
                controller.con, writes=True) as view:
            batch = _write(view.con, log, table, rows, mode=mode, key_fields=key_fields, source=source)
        log.fed = True
        self.changes.tell(identity.names, but=log)
        self._publish(batch)
        controller.cache_coordinator.invalidate(  # the other server processes learn of it here
            event="stream_revision", reason=f"rev:{batch.source_revision}:{mode}", table=identity.name,
            structural=batch.redefined)
        return batch

    def notify_changed(self, table: str) -> CommittedChangeBatch:
        """Say that ``table`` was changed in a way that is not known. Whatever shows its rows is read again."""
        catalog = self._controller.catalog
        catalog.invalidate(table)  # its columns may have changed as well
        log, tables = self.log_of(table), catalog.tables_shown(table)
        batch = log.add(row_deltas_complete=False, redefined=True, source="notice", tables=tables)
        self.changes.tell(tables, but=log)
        self._controller.cache_coordinator.invalidate(
            event="live_change", reason="notice", table=table, structural=True)
        return batch

    def found_changed(self, table: str) -> None:
        """A read found other rows in ``table`` than the one before, and nobody had said that it changed: whatever is
        cached of it is read again. The live views of the table find out for themselves."""
        changes, tables = self.changes, self._controller.catalog.tables_shown(table)
        with changes.lock:
            changes.note(tables, False)
        self._controller.cache_coordinator.invalidate(event="live_change", reason="refresh", table=table)

    # ------------------------------------------------------------- several server processes

    def _publish(self, batch: CommittedChangeBatch) -> None:
        """Record a push for the observers of a distributed runtime. If that fails, the push still counts."""
        client = getattr(self._distributed_runtime, "client", None)
        if not hasattr(client, "xadd"):
            return
        settings = getattr(self._distributed_runtime, "settings", None)
        payload = {
            "table": batch.table,
            "observedSourceRevision": batch.source_revision,
            "schemaVersion": batch.schema_version,
            "serverEpochId": self.server_epoch_id,
            "committedAt": batch.committed_at,
            "schemaChanged": batch.redefined,
        }
        try:
            client.xadd(
                f"{getattr(settings, 'key_prefix', 'pivot')}:stream:observations:{batch.table}",
                {"payload": json.dumps(payload, separators=(",", ":"))}, maxlen=1000, approximate=True)
        except Exception as exc:  # noqa: BLE001 - Redis is away; reconcile_pending_observations() tries again
            _LOGGER.warning("Distributed observation publish failed table=%s rev=%s err=%s",
                            batch.table, batch.source_revision, type(exc).__name__)
            self._unpublished[batch.table] = batch
        else:
            self._unpublished.pop(batch.table, None)

    def reconcile_pending_observations(self) -> List[str]:
        """Publish what could not be published. Return the tables for which it worked."""
        pending = dict(self._unpublished)
        for batch in pending.values():
            self._publish(batch)
        return [table for table in pending if table not in self._unpublished]


def _columns_version(cursor: Any, table: TableIdentity) -> str:
    return schema_version_of(columns_of(cursor, table).items())


def _write(
    cursor: Any, log: TableLog, name: str, rows: Sequence[Mapping[str, Any]], *, mode: str,
    key_fields: Optional[Sequence[str]], source: str,
) -> CommittedChangeBatch:
    cursor.execute("BEGIN TRANSACTION")
    try:
        writer = RowWriter(cursor, log.table, name, log.tallies.columns)
        written = writer.write(rows, mode=mode, key_fields=key_fields)
        with log.lock:
            cursor.execute("COMMIT")
            return log.add(
                transitions=written.transitions, row_deltas_complete=written.complete,
                schema_version=writer.schema_version, mode=mode, source=source, checksums=writer.changed)
    except Exception as exc:
        try:
            cursor.execute("ROLLBACK")
        except Exception:  # noqa: BLE001 - the failed statement ended the transaction
            _LOGGER.debug("rollback after a failed write failed", exc_info=True)
        if isinstance(exc, SourceMutationError):
            raise
        raise SourceMutationError(f"Atomic mutation failed for table '{name}': {exc}") from exc
