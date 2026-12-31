"""Baselines and frozen snapshots: what a table held at one moment, kept while somebody looks at it.

A snapshot is the Arrow table that the source was loaded from, if it did not change since; a copy in the DuckDB database,
which every connection to it can read; or, for server code, another table that the application keeps. A copy holds only
the rows that its owner may see, and its memory is reserved before it is made. An expired snapshot is refused: nothing
else is ever shown in its place.

The start of a live view, which it is compared with by default, is no copy of its table. It is the figures that the view
had when it was opened, so every database can have one, and it belongs to that view and that viewer alone. All starts
together have a room of their own, so that the memory which requests are given stays as it is without them.
"""

from __future__ import annotations

# Security note (bandit): every ``# nosec B608`` in this module formats only identifiers that went
# through quote_ident (embedded quotes doubled) and ``?`` placeholders; all values are bound parameters.

import logging
import math
from dataclasses import dataclass, replace
import threading
import time
import uuid
from typing import Any, Dict, Hashable, List, Mapping, Optional, Tuple

try:
    from enum import StrEnum
except ImportError:  # Python 3.10
    from enum import Enum

    class StrEnum(str, Enum):
        __str__ = str.__str__
        __format__ = str.__format__

import duckdb
import ibis
import pyarrow as pa

from ..core.connection import lookup, session
from ..live.state import ViewState
from ..resource_governor import (
    ResourceExhaustedError,
    ResourceGovernor,
    ResourceKind,
    ResourceLease,
    WorkloadAccount,
    account_for_principal,
    get_worker_resource_governor,
)
from ..security_events import is_owner, principal_subject
from ..streaming.versioned_source_adapter import VersionedSourceAdapter
from ..util.sql_builder import quote_ident

_LOG = logging.getLogger(__name__)
_DEFAULT_SNAPSHOT_TTL_SECONDS = 3600.0
_MIN_RESERVATION_BYTES = 64 * 1024


class SnapshotStrategy(StrEnum):
    IMMUTABLE_ARROW_REF = "immutable_arrow_ref"
    DUCKDB_PERSISTENT_SNAPSHOT = "duckdb_persistent_snapshot"
    EXTERNAL_REFERENCE_TABLE = "external_reference_table"
    VIEW_FIGURES = "view_figures"


class SnapshotError(RuntimeError):
    code = "snapshot_error"


class SnapshotExpiredError(SnapshotError):
    """Fail-closed error when a pinned baseline or frozen snapshot has expired."""

    code = "snapshot_expired"


class SnapshotOwnerError(SnapshotError):
    """A user asked to delete a snapshot that nothing shows to be theirs."""

    code = "snapshot_not_owned"


class SnapshotAuthorizationError(SnapshotError):
    """Fail-closed error when a caller lacks access to a snapshot's RLS scope."""

    code = "snapshot_unauthorized"


@dataclass(frozen=True)
class SnapshotDescriptor:
    """Immutable metadata describing one retained baseline or frozen snapshot."""

    snapshot_id: str
    table: str
    label: str
    kind: str  # "baseline" | "freeze_snapshot" | "start"
    strategy: SnapshotStrategy
    source_revision: int
    schema_version: str
    created_at: float
    expires_at: float
    owner_subject: Optional[str]  # None: captured by server code
    row_scope_fingerprint: str
    policy_version: str
    byte_size: int
    row_count: int
    immutable_verified: bool
    physical_table_name: Optional[str] = None

    def to_wire_dict(self) -> Dict[str, Any]:
        return {
            "snapshotId": self.snapshot_id,
            "baselineId": self.snapshot_id,
            "table": self.table,
            "label": self.label,
            "kind": self.kind,
            "strategy": self.strategy.value,
            "sourceRevision": self.source_revision,
            "schemaVersion": self.schema_version,
            "createdAt": self.created_at,
            "expiresAt": self.expires_at,
            "byteSize": self.byte_size,
            "rowCount": self.row_count,
            "immutableVerified": self.immutable_verified,
        }


@dataclass(frozen=True)
class _Content:
    """What a snapshot shows."""

    strategy: SnapshotStrategy
    source_revision: int
    schema_version: str
    row_count: int = 0
    byte_size: int = 0
    immutable: bool = True
    physical_table_name: Optional[str] = None
    arrow_table: Optional[pa.Table] = None
    view: Optional[Tuple[Hashable, ViewState]] = None  # the key of the live view, and its figures
    lease: Optional[ResourceLease] = None


@dataclass
class _ManagedSnapshotEntry:
    descriptor: SnapshotDescriptor
    content: _Content
    source: str  # the key of the table's identity: every spelling of the name finds the snapshot
    ref_count: int = 0
    marked_for_deletion: bool = False

    def release_memory(self) -> None:
        if self.content.lease is not None:
            self.content.lease.release()


def _copy_name(snapshot_id: str) -> str:
    """The name of the table that holds the copy of a snapshot."""
    return f"__pivot_{snapshot_id}"


def _row_scope_fingerprint(row_scope: Any) -> str:
    if row_scope is None:
        return "global"
    fp = getattr(row_scope, "scope_fingerprint", None)
    if fp:
        return str(fp)
    return "global"


def _owner_of(principal: Any) -> Optional[str]:
    return None if principal is None else principal_subject(principal)


def _policy_version(row_scope: Any) -> str:
    if row_scope is None:
        return "v1"
    return str(getattr(row_scope, "policy_version", None) or "v1")


def _build_rls_where_sql(row_scope: Any) -> Tuple[str, List[Any]]:
    """Build parameterized SQL WHERE clauses for a RowScope if claim filters exist."""
    if row_scope is None:
        return "", []
    if isinstance(getattr(row_scope, "field_values", None), Mapping):
        # Server-issued grant: exact, typed, NULL-aware (REQ-SEC-003).
        from ..core.authority.scope import scope_where_sql

        return scope_where_sql(row_scope, lambda name: quote_ident(name))
    filters = getattr(row_scope, "filters", None)
    if not filters:
        apply_fn = getattr(row_scope, "apply_to_filters", None)
        if callable(apply_fn):
            applied = apply_fn({})
            if isinstance(applied, Mapping) and applied:
                filters = applied
    if not isinstance(filters, Mapping) or not filters:
        return "", []

    clauses: List[str] = []
    params: List[Any] = []
    for col, spec in filters.items():
        quoted_col = quote_ident(str(col))
        if isinstance(spec, Mapping):
            op = str(spec.get("op") or "=").strip().lower()
            val = spec.get("value")
            if op in {"=", "eq"}:
                clauses.append(f"{quoted_col} = ?")
                params.append(val)
            elif op == "in" and isinstance(val, (list, tuple, set)):
                vals = list(val)
                if not vals:
                    clauses.append("1 = 0")
                else:
                    placeholders = ", ".join("?" for _ in vals)
                    clauses.append(f"{quoted_col} IN ({placeholders})")
                    params.extend(vals)
            elif "conditions" in spec and isinstance(spec["conditions"], list):
                sub_parts: List[str] = []
                for cond in spec["conditions"]:
                    if not isinstance(cond, Mapping):
                        continue
                    c_op = str(cond.get("op") or cond.get("type") or "=").strip().lower()
                    c_val = cond.get("value")
                    if c_op in {"=", "eq", "equals"}:
                        sub_parts.append(f"{quoted_col} = ?")
                        params.append(c_val)
                    elif c_op == "in" and isinstance(c_val, (list, tuple, set)):
                        vals = list(c_val)
                        if not vals:
                            sub_parts.append("1 = 0")
                        else:
                            placeholders = ", ".join("?" for _ in vals)
                            sub_parts.append(f"{quoted_col} IN ({placeholders})")
                            params.extend(vals)
                if sub_parts:
                    joiner = " OR " if str(spec.get("operator") or "AND").upper() == "OR" else " AND "
                    clauses.append("(" + joiner.join(sub_parts) + ")")
        elif isinstance(spec, (list, tuple, set)):
            vals = list(spec)
            if not vals:
                clauses.append("1 = 0")
            else:
                placeholders = ", ".join("?" for _ in vals)
                clauses.append(f"{quoted_col} IN ({placeholders})")
                params.extend(vals)
        else:
            clauses.append(f"{quoted_col} = ?")
            params.append(spec)

    if not clauses:
        return "", []
    return " WHERE " + " AND ".join(clauses), params


class SnapshotProvider:
    """The snapshots of one adapter, until they expire, are deleted or the adapter closes."""

    def __init__(
        self,
        controller: Any,
        source_adapter: VersionedSourceAdapter,
        *,
        resource_governor: Optional[ResourceGovernor] = None,
        default_ttl_seconds: float = _DEFAULT_SNAPSHOT_TTL_SECONDS,
        max_start_cells: int = 512 * 1024,
    ) -> None:
        self._controller = controller
        self._source_adapter = source_adapter
        self._governor = (
            resource_governor
            or getattr(controller, "resource_governor", None)
            or get_worker_resource_governor()
        )
        self._default_ttl_seconds = max(1.0, float(default_ttl_seconds))
        self._max_start_cells = max(0, int(max_start_cells))  # of all of them together
        self._lock = threading.RLock()
        self._entries: Dict[str, _ManagedSnapshotEntry] = {}

    def _ibis_con(self) -> Any:
        con = getattr(self._controller, "con", None)
        return con if con is not None else getattr(getattr(self._controller, "backend", None), "con", None)

    def _source_sql(self, table: str) -> str:
        """What a copy of ``table`` selects from: exactly the rows that its views read, before any row right."""
        identity = self._source_adapter.identify(table)
        if identity.location is not None:
            return identity.sql
        return f"({self._ibis_con().compile(self._controller.catalog.base_table(table))}) AS source"

    def _drop_copy(self, snapshot_id: str) -> None:
        """Drop the copy that a snapshot made, which is named after the snapshot's id. A table of the application stays."""
        try:
            with session(self._ibis_con()) as view:
                view.con.execute(f"DROP TABLE IF EXISTS {quote_ident(_copy_name(snapshot_id))}")
        except Exception:  # the connection may be closed already
            _LOG.debug("snapshot table cleanup failed", exc_info=True)

    def _drop_locked(self, snapshot_id: str) -> None:
        entry = self._entries.pop(snapshot_id)
        if entry.content.strategy == SnapshotStrategy.DUCKDB_PERSISTENT_SNAPSHOT:
            self._drop_copy(snapshot_id)
        entry.release_memory()

    def _evict_expired_locked(self) -> None:
        now = time.time()
        for snap_id, entry in list(self._entries.items()):
            if entry.ref_count <= 0 and (entry.marked_for_deletion or entry.descriptor.expires_at <= now):
                self._drop_locked(snap_id)

    def capture_snapshot(
        self,
        table: str,
        *,
        principal: Any = None,
        row_scope: Any = None,
        label: Optional[str] = None,
        kind: str = "baseline",
        ttl_seconds: Optional[float] = None,
        external_table: Optional[str] = None,
    ) -> SnapshotDescriptor:
        """Keep what ``table`` holds now, as far as ``row_scope`` allows it, or refer to ``external_table`` instead."""
        if kind not in {"baseline", "freeze_snapshot"}:
            raise SnapshotError(f"Unsupported snapshot kind '{kind}'.")
        with self._lock:
            self._evict_expired_locked()

        now = time.time()
        snapshot_id = f"snap_{uuid.uuid4().hex[:16]}"
        content = self._content(table, snapshot_id, row_scope, account_for_principal(principal), external_table)
        name = "Snapshot" if kind == "baseline" else "Frozen"
        ttl = self._default_ttl_seconds if ttl_seconds is None else max(0.1, float(ttl_seconds))
        descriptor = SnapshotDescriptor(
            snapshot_id=snapshot_id,
            table=table,
            label=label or f"{name} {time.strftime('%H:%M:%S', time.localtime(now))}",
            kind=kind,
            strategy=content.strategy,
            source_revision=content.source_revision,
            schema_version=content.schema_version,
            created_at=now,
            expires_at=now + ttl,
            owner_subject=_owner_of(principal),
            row_scope_fingerprint=_row_scope_fingerprint(row_scope),
            policy_version=_policy_version(row_scope),
            byte_size=content.byte_size,
            row_count=content.row_count,
            immutable_verified=content.immutable,
            physical_table_name=content.physical_table_name,
        )
        with self._lock:
            self._entries[snapshot_id] = _ManagedSnapshotEntry(
                descriptor=descriptor, content=content, source=self._source_adapter.identify(table).key)
        return descriptor

    def keep_start(
        self, key: Hashable, view: ViewState, *, table: str, principal: Any = None, row_scope: Any = None,
    ) -> SnapshotDescriptor:
        """Keep the figures that ``view``, the live view ``key``, has now, and hold them for the caller, who compares it
        with them later. They stay for a while after ``release_snapshot()``, if no other start needs the room.

        :raises ResourceExhaustedError: there is no room for them beside the starts that are in use.
        """
        snapshot_id = f"start_{uuid.uuid4().hex[:16]}"
        content = _Content(SnapshotStrategy.VIEW_FIGURES, view.revision, view.schema_version, view=(key, view))
        descriptor = SnapshotDescriptor(
            snapshot_id=snapshot_id, table=table, label="Start", kind="start", strategy=content.strategy,
            source_revision=view.revision, schema_version=view.schema_version, created_at=time.time(),
            expires_at=math.inf, owner_subject=_owner_of(principal),
            row_scope_fingerprint=_row_scope_fingerprint(row_scope), policy_version=_policy_version(row_scope),
            byte_size=0, row_count=0, immutable_verified=True)
        entry = _ManagedSnapshotEntry(
            descriptor=descriptor, content=content, source=self._source_adapter.identify(table).key, ref_count=1)
        with self._lock:
            self._make_room_locked(view.size)
            self._entries[snapshot_id] = entry
        return descriptor

    def _make_room_locked(self, cells: int) -> None:
        """Drop starts that nobody holds, the ones that were left first, until there is room for ``cells`` more."""
        self._evict_expired_locked()
        starts = [(entry.descriptor.expires_at, entry.ref_count, snapshot_id, entry.content.view[1].size)
                  for snapshot_id, entry in self._entries.items() if entry.content.view is not None]
        over = cells + sum(size for *_, size in starts) - self._max_start_cells
        for _, holders, snapshot_id, size in sorted(starts):
            if over <= 0 or holders:
                break
            self._drop_locked(snapshot_id)
            over -= size
        if over > 0:
            _LOG.info("the starts of the live views that are open leave no room for another one")
            raise ResourceExhaustedError(ResourceKind.CACHE, reason="live_starts")

    def acquire_start(self, snapshot_id: str, key: Hashable, *, principal: Any = None) -> Optional[SnapshotDescriptor]:
        """Hold the start of the live view ``key`` again, for the viewer who had it. None: it is not kept any more, or
        it is of another view or viewer. The right of the viewer is part of the key."""
        with self._lock:
            self._evict_expired_locked()
            entry = self._entries.get(snapshot_id)
            if (entry is None or entry.content.view is None or entry.content.view[0] != key
                    or entry.descriptor.owner_subject != _owner_of(principal)):
                return None
            entry.ref_count += 1
            entry.descriptor = replace(entry.descriptor, expires_at=math.inf)
            return entry.descriptor

    def start_figures(
        self, snapshot_id: str, *, row_scope: Any = None
    ) -> Optional[Tuple[ViewState, SnapshotDescriptor]]:
        """The figures that ``keep_start()`` kept. None: the snapshot has rows, like every other one."""
        with self._lock:
            descriptor = self.get_descriptor(snapshot_id, row_scope=row_scope)
            view = self._entries[snapshot_id].content.view
        return None if view is None else (view[1], descriptor)

    def _loaded(self, table: str, row_scope: Any) -> Optional[Tuple[int, str, pa.Table]]:
        """The rows of ``table`` that are still in memory as they were loaded. No row right is applied to them."""
        if _row_scope_fingerprint(row_scope) != "global":
            return None
        return self._source_adapter.get_immutable_arrow_source(table)

    def no_copy_of(self, table: str, row_scope: Any = None) -> Optional[str]:
        """Why the server cannot keep the rows that ``table`` has now, for the viewer. None: it can. A baseline that
        server code captures of a table of its own (``external_table``) needs no copy."""
        if getattr(self._ibis_con(), "name", None) == "duckdb" or self._loaded(table, row_scope) is not None:
            return None
        return "Freeze and Baseline need a DuckDB table"

    def _content(
        self, table: str, snapshot_id: str, row_scope: Any, account: WorkloadAccount, external_table: Optional[str]
    ) -> _Content:
        source = self._source_adapter
        if external_table:
            revision, schema_version = source.read_coherent_revision(external_table)
            return _Content(SnapshotStrategy.EXTERNAL_REFERENCE_TABLE, revision, schema_version, immutable=False,
                            physical_table_name=external_table)
        loaded = self._loaded(table, row_scope)
        if loaded is not None:
            revision, schema_version, arrow_table = loaded
            # The rows are in memory already, so only what describes the snapshot counts.
            lease = self._governor.reserve(ResourceKind.CACHE, _MIN_RESERVATION_BYTES, account=account)
            return _Content(SnapshotStrategy.IMMUTABLE_ARROW_REF, revision, schema_version, arrow_table.num_rows,
                            arrow_table.nbytes, arrow_table=arrow_table, lease=lease)
        refused = self.no_copy_of(table, row_scope)
        if refused:
            raise SnapshotError(refused)
        return self._copy(table, snapshot_id, row_scope, account)

    def _copy(self, table: str, snapshot_id: str, row_scope: Any, account: WorkloadAccount) -> _Content:
        """Copy the rows of one committed state. Writes of the application go on beside it."""
        copy, source = _copy_name(snapshot_id), self._source_sql(table)
        where, given = _build_rls_where_sql(row_scope)
        lease: Optional[ResourceLease] = None
        with session(self._ibis_con()) as view:
            cursor = view.con
            revision, schema_version = self._source_adapter.begin(cursor, table)
            try:
                columns = len(cursor.execute(f"DESCRIBE SELECT * FROM {source}").fetchall())  # nosec B608
                rows, = cursor.execute(f"SELECT count(*) FROM {source}{where}", given).fetchone()  # nosec B608
                size = max(_MIN_RESERVATION_BYTES, rows * columns * 16)
                lease = self._governor.reserve(ResourceKind.CACHE, size, account=account)
                cursor.execute(
                    f"CREATE TABLE {quote_ident(copy)} AS SELECT * FROM {source}{where}", given)  # nosec B608
                cursor.execute("COMMIT")
            except BaseException as exc:
                if lease is not None:
                    lease.release()
                try:
                    cursor.execute("ROLLBACK")
                except duckdb.Error:  # the failed statement ended the transaction
                    _LOG.debug("rollback after failed capture failed", exc_info=True)
                if isinstance(exc, duckdb.Error):
                    _LOG.warning("no copy of table=%s can be kept", table, exc_info=True)
                    raise SnapshotError(f"No copy of '{table}' can be kept in its database.") from exc
                raise
        return _Content(SnapshotStrategy.DUCKDB_PERSISTENT_SNAPSHOT, revision, schema_version, rows, size,
                        physical_table_name=copy, lease=lease)

    def get_descriptor(
        self,
        snapshot_id: str,
        *,
        table: Optional[str] = None,
        row_scope: Any = None,
        require_unexpired: bool = True,
    ) -> SnapshotDescriptor:
        """The snapshot ``snapshot_id``, for a caller with the right ``row_scope``. A snapshot stays with its table:
        with ``table``, one of another table does not exist."""
        source = None if table is None else self._source_adapter.identify(table).key
        with self._lock:
            entry = self._entries.get(snapshot_id)
            if entry is None or source not in (None, entry.source):
                raise SnapshotExpiredError(f"Snapshot '{snapshot_id}' does not exist or has expired.")
            if require_unexpired and entry.descriptor.expires_at <= time.time():
                self._evict_expired_locked()
                raise SnapshotExpiredError(f"Snapshot '{snapshot_id}' has expired.")
            caller_scope = _row_scope_fingerprint(row_scope)
            if (
                entry.descriptor.row_scope_fingerprint != "global"
                and caller_scope != entry.descriptor.row_scope_fingerprint
            ):
                raise SnapshotAuthorizationError(
                    f"Caller authorization scope cannot access snapshot '{snapshot_id}'."
                )
            return entry.descriptor

    def acquire_snapshot(
        self,
        snapshot_id: str,
        *,
        table: Optional[str] = None,
        row_scope: Any = None,
    ) -> SnapshotDescriptor:
        """Hold the snapshot: until ``release_snapshot()`` it is not removed, even if it is deleted meanwhile."""
        with self._lock:
            descriptor = self.get_descriptor(snapshot_id, table=table, row_scope=row_scope)
            entry = self._entries[snapshot_id]
            if entry.marked_for_deletion:
                raise SnapshotExpiredError(f"Snapshot '{snapshot_id}' was deleted.")
            if entry.content.view is not None:
                raise SnapshotExpiredError(f"Snapshot '{snapshot_id}' has figures of one view, and no rows.")
            entry.ref_count += 1
            return descriptor

    def release_snapshot(self, snapshot_id: str) -> None:
        with self._lock:
            entry = self._entries.get(snapshot_id)
            if entry is None:
                return
            entry.ref_count = max(0, entry.ref_count - 1)
            if entry.content.view is not None and entry.ref_count == 0:  # its viewer can come back
                entry.descriptor = replace(entry.descriptor, expires_at=time.time() + self._default_ttl_seconds)
            self._evict_expired_locked()

    def delete_snapshot(
        self, snapshot_id: str, *, table: Optional[str] = None, principal: Any = None, row_scope: Any = None
    ) -> bool:
        """Delete a snapshot. A user (``principal``) deletes only what they captured; server code deletes any."""
        with self._lock:
            entry = self._entries.get(snapshot_id)
            if entry is None:
                return False
            if principal is not None:
                descriptor = self.get_descriptor(
                    snapshot_id, table=table, row_scope=row_scope, require_unexpired=False)
                if not is_owner(principal, descriptor.owner_subject):
                    raise SnapshotOwnerError("A baseline can be deleted only by the user who captured it.")
            entry.marked_for_deletion = True
            self._evict_expired_locked()
            return True

    def list_snapshots(
        self,
        table: Optional[str] = None,
        *,
        row_scope: Any = None,
        kind: Optional[str] = None,
    ) -> List[SnapshotDescriptor]:
        caller_scope = _row_scope_fingerprint(row_scope)
        source = None if table is None else self._source_adapter.identify(table).key
        now = time.time()
        with self._lock:
            self._evict_expired_locked()
            result: List[SnapshotDescriptor] = []
            for entry in self._entries.values():
                if entry.marked_for_deletion:
                    continue
                desc = entry.descriptor
                if desc.expires_at <= now:
                    continue
                if source not in (None, entry.source):
                    continue
                if kind is not None and desc.kind != kind:
                    continue
                if desc.row_scope_fingerprint != "global" and desc.row_scope_fingerprint != caller_scope:
                    continue
                result.append(desc)
            return sorted(result, key=lambda d: d.created_at, reverse=True)

    def resolve_snapshot_table(self, snapshot_id: str, *, row_scope: Any = None) -> Tuple[Any, SnapshotDescriptor]:
        """The rows of a snapshot, as an Ibis table."""
        with self._lock:
            descriptor = self.get_descriptor(snapshot_id, row_scope=row_scope)
            content = self._entries[snapshot_id].content
        if content.arrow_table is not None:
            return ibis.memtable(content.arrow_table), descriptor
        return lookup(self._ibis_con(), str(content.physical_table_name)), descriptor

    def close(self) -> None:
        with self._lock:
            for snapshot_id in list(self._entries):
                self._drop_locked(snapshot_id)
