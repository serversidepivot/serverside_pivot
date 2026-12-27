"""Shared reactive query coordinator with two-tier keys and 3-tier execution.

This module owns Component 4 of the streaming and analytical diff architecture:
- Two-tier sharing keys (`LiveQueryKey` vs `ComparisonKey`) so users comparing
  different baselines reuse one shared live aggregation state under RLS isolation
- `IncrementalStateAdmissionPolicy` governed by `ResourceGovernor` leases
- Query-scoped dynamic pivot column discovery across both `old_rows` and `new_rows`
- 3-Tier execution routing:
  - Tier A: Exact sufficient-statistics incremental updates (`ExactMeasureEngine`)
  - Tier B: Revision-stamped targeted dirty-group SQL recomputation
  - Tier C: Full authoritative SQL query (`AuthoritativeQueryResult`)
- Blocker 1A contract: `AuthoritativeQueryResult` stamps `node.applied_revision = R_query`
  so concurrent commits already included in `R_query` are never applied twice
- In-flight `schema_version` evolution detection and `query_epoch` invalidation
"""

from __future__ import annotations

from concurrent.futures import CancelledError, Future, ThreadPoolExecutor, TimeoutError as FutureTimeoutError
from dataclasses import dataclass
from decimal import Decimal
import logging
import threading
import time
from typing import Any, Callable, Dict, FrozenSet, Iterable, List, Mapping, Optional, Sequence, Set, Tuple

try:
    from enum import StrEnum
except ImportError:  # Python 3.10
    from enum import Enum

    class StrEnum(str, Enum):
        __str__ = str.__str__
        __format__ = str.__format__

from ..core.authority.scope import compile_scope_predicate, is_protecting, submit_with_scope
from ..core.connection import read
from ..diff.baseline_comparison_service import (
    BaselineComparisonResult,
    BaselineComparisonService,
    fingerprint,
    shows_row_totals,
    spec_identity,
)
from ..diff.snapshot_provider import SnapshotDescriptor, SnapshotProvider
from ..resource_governor import (
    ResourceExhaustedError,
    ResourceGovernor,
    ResourceKind,
    ResourceLease,
    SYSTEM_ACCOUNT,
    WorkloadAccount,
    account_for_principal,
    get_worker_resource_governor,
)
from ..types.pivot_spec import Measure, PivotSpec
from .exact_measure_engine import (
    AmbiguousColumn,
    CanonicalPathCodec,
    DependencyScope,
    ExactMeasureEngine,
    GRAND_TOTAL_CANONICAL_PATH,
    GRAND_TOTAL_DISPLAY_PATH,
    GroupSufficientStats,
    GroupValues,
    HIDDEN_MEASURE_PREFIX,
    PivotColumns,
    column_prefix,
    ROW_TOTAL_COL_KEY,
    SufficientStatsProjector,
    normalize_numeric,
    split_live_measures,
    value_of_no_rows,
)
from .record_reader import RecordReader, Undecided, record_reader
from .versioned_source_adapter import CommittedChangeBatch, VersionedSourceAdapter


_LOGGER = logging.getLogger(__name__)

# SQL recomputes that run at the same time, for all live views together. The others wait their turn.
_MAX_CONCURRENT_RECOMPUTES = 2
# After a recompute the database rests for as long as the recompute took, up to this many seconds.
_MAX_RECOMPUTE_REST_SECONDS = 5.0
_MAX_RECOMPUTE_RETRY_SECONDS = 30.0
# A recompute as short as this is waited for, so that its values arrive in the same frame as the sums.
_SHORT_RECOMPUTE_SECONDS = 0.025


class ExecutionStrategy(StrEnum):
    INCREMENTAL_INITIALIZED = "incremental_initialized"
    QUERY_ONLY_DIFF = "query_only_diff"


@dataclass(frozen=True)
class LiveQueryKey:
    """Tier-1 shared key: independent of baseline so live state is computed once."""

    source_id: str
    live_spec_fingerprint: str
    auth_scope_fingerprint: str
    schema_version: str
    policy_version: str = "v1"


@dataclass(frozen=True)
class ComparisonKey:
    """Tier-2 shared key: joins one SharedLiveQuery with one immutable baseline."""

    live_query_key: LiveQueryKey
    baseline_id: str
    comparison_spec_fingerprint: str


@dataclass(frozen=True)
class AuthoritativeQueryResult:
    """Blocker 1A: Revision-stamped authoritative replacement from Tier B or Tier C."""

    groups: Dict[str, GroupSufficientStats]
    col_keys: Tuple[str, ...]
    source_revision: int
    schema_version: str


@dataclass(frozen=True)
class DeferredValues:
    """Values that only SQL can compute, for every group, as they were at one committed revision."""

    revision: int
    # path -> pivot column -> output column id -> value
    shown: Mapping[str, Mapping[str, Mapping[str, Any]]]
    # The same before percentages, which is what rows are sorted by.
    raw: Mapping[str, Mapping[str, Mapping[str, Any]]]


@dataclass(frozen=True)
class LiveQueryDelta:
    """Structured result of applying one CommittedChangeBatch to a SharedLiveQuery."""

    source_revision: int
    schema_version: str
    strategy_used: str  # "tier_a_incremental" | "tier_b_targeted_sql" | "tier_c_authoritative"
    dirty_paths: Tuple[str, ...]
    added_paths: Tuple[str, ...]
    removed_paths: Tuple[str, ...]
    dirty_cells: Tuple[Tuple[str, str], ...]
    grand_total_changed: bool
    grand_total_dependents_dirty: bool
    columns_changed: bool
    schema_changed: bool
    query_epoch: int


def build_live_spec_fingerprint(spec: PivotSpec) -> str:
    return fingerprint(spec_identity(spec))


def _rls_filters_from_scope(row_scope: Any) -> List[Dict[str, Any]]:
    if row_scope is None:
        return []
    applied = {}
    apply_fn = getattr(row_scope, "apply_to_filters", None)
    if callable(apply_fn):
        res = apply_fn({})
        if isinstance(res, Mapping):
            applied = dict(res)
    out: List[Dict[str, Any]] = []
    for field_name, spec in applied.items():
        if isinstance(spec, Mapping):
            if "field" in spec:
                out.append(dict(spec))
            elif "conditions" in spec:
                out.append(dict(spec))
            else:
                out.append({"field": field_name, "op": spec.get("op") or spec.get("type") or "=",
                            "value": spec.get("value"), "caseSensitive": True})
        elif isinstance(spec, (list, tuple, set)):
            out.append({"field": field_name, "op": "in", "value": list(spec), "caseSensitive": True})
        else:
            out.append({"field": field_name, "op": "=", "value": spec, "caseSensitive": True})
    return out


class SharedLiveQuery:
    """Shared live analytical state for one LiveQueryKey across all subscribers."""

    def __init__(
        self,
        *,
        live_key: LiveQueryKey,
        spec: PivotSpec,
        controller: Any,
        source_adapter: VersionedSourceAdapter,
        comparison_service: BaselineComparisonService,
        resource_governor: ResourceGovernor,
        account: WorkloadAccount = SYSTEM_ACCOUNT,
        row_scope: Any = None,
        max_incremental_bytes: int = 16 * 1024 * 1024,
        submit: Optional[Callable[[Callable[[], None]], "Future[None]"]] = None,
    ) -> None:
        self.live_key = live_key
        self.spec = spec
        self._controller = controller
        self._source_adapter = source_adapter
        self._comparison_service = comparison_service
        self._governor = resource_governor
        self._account = account
        self._row_scope = row_scope
        self._max_incremental_bytes = max(0, int(max_incremental_bytes))

        measures = list(spec.measures or [])
        row_totals = shows_row_totals(spec)
        # Every measure, for groups that SQL has just read in full (a freeze or a baseline).
        self.full_engine = ExactMeasureEngine(measures, row_totals=row_totals)
        incremental, deferred, self._deferred_aliases = split_live_measures(self.full_engine.measures)
        # What row deltas maintain in memory. Only these measures decide how a batch is applied.
        self.engine = ExactMeasureEngine(incremental, row_totals=row_totals)
        # What needs SQL. A background recompute maintains it: see refresh_deferred().
        self._deferred_measures = deferred
        self._deferred: Optional[DeferredValues] = None
        self._submit = submit
        self._recompute: Optional["Future[None]"] = None
        self._recompute_seconds: Optional[float] = None
        self._recompute_failures = 0
        self._recompute_not_before = 0.0
        self._closed = False
        # The last revision that touched each group, per pivot column, and the last that touched any of them.
        self._touched: Dict[str, Dict[str, int]] = {}
        self._touched_everywhere = 0
        self._last_touch = 0
        # The last revision that reached any group of this view, and the last that added or removed one.
        # A chart beside the table reads its rows again when they concern it.
        self.changed_revision = 0
        self.structure_revision = 0
        self._lock = threading.RLock()
        self.ref_count: int = 0
        self.query_epoch: int = 1
        self.schema_version: str = live_key.schema_version
        self.last_applied_revision: int = 0
        self.strategy: ExecutionStrategy = ExecutionStrategy.INCREMENTAL_INITIALIZED
        self._lease: Optional[ResourceLease] = None

        # Authoritative in-memory group state (when strategy == INCREMENTAL_INITIALIZED)
        self.groups: Dict[str, GroupSufficientStats] = {}
        self.col_keys: Tuple[str, ...] = ()
        # Issue 8: Query-scoped pivot column counts across filtered/authorized rows
        self.pivot_col_row_counts: Dict[str, int] = {}

        # Effective filters = user filters + server-owned RLS filters
        rls_filters = _rls_filters_from_scope(row_scope)
        self._effective_filters: List[Dict[str, Any]] = list(spec.filters or []) + rls_filters
        # A grant is applied to the table itself, with the predicate of every other read: see _relation().
        self._grant = row_scope if is_protecting(row_scope) else None
        self._record_filters = self._effective_filters if self._grant is None else list(spec.filters or [])
        # Selects the row images that belong to the view. Without one, every change is read again with SQL.
        self._read_record: Optional[RecordReader] = None
        self._columns = PivotColumns(spec.columns or [])
        # True until SQL has given the state, and after a failure that may have left it incomplete.
        self._behind = True
        self._has_custom_dims: bool = bool(getattr(spec, "custom_dimensions", None))

    def _effective_spec(
        self, measures: Optional[Sequence[Measure]] = None, filters: Optional[Sequence[Mapping[str, Any]]] = None
    ) -> PivotSpec:
        copied = self.spec.copy() if hasattr(self.spec, "copy") else self.spec
        copied.filters = list(self._effective_filters if filters is None else filters)
        copied.measures = list(self.full_engine.measures if measures is None else measures)
        return copied

    def _relation(self) -> Any:
        """The source table, limited to the rows that the view's grant allows."""
        relation = self._controller.resolve_table(self.spec.table)
        return relation if self._grant is None else relation.filter(compile_scope_predicate(relation, self._grant))

    def _record_reader_for(self, schema: Any) -> Optional[RecordReader]:
        from ..transport.core_bridge import core_record_predicates

        if self._has_custom_dims:
            return None
        used = {*(self.spec.rows or []), *(self.spec.columns or [])}
        used.update(f for m in self.engine.base_measures for f in (m.field, m.weighted_field) if f)
        return record_reader(
            schema, core_record_predicates(schema, self.spec, self._record_filters), self._grant, used)

    def _estimate_state_bytes(self, group_count: int, col_count: int) -> int:
        measure_count = max(1, len(self.spec.measures or []))
        return max(4096, group_count * max(1, col_count) * measure_count * 96)

    def _admit_incremental_lease_locked(self, group_count: int, col_count: int) -> bool:
        est_bytes = self._estimate_state_bytes(group_count, col_count)
        if est_bytes > self._max_incremental_bytes:
            self._release_lease_locked()
            self.strategy = ExecutionStrategy.QUERY_ONLY_DIFF
            return False
        try:
            if self._lease is None:
                self._lease = self._governor.reserve(
                    ResourceKind.CDC, est_bytes, account=self._account
                )
            elif est_bytes > self._lease.reserved_bytes:
                self._lease.grow(est_bytes - self._lease.reserved_bytes)
            self.strategy = ExecutionStrategy.INCREMENTAL_INITIALIZED
            return True
        except ResourceExhaustedError:
            self._release_lease_locked()
            self.strategy = ExecutionStrategy.QUERY_ONLY_DIFF
            return False

    def _release_lease_locked(self) -> None:
        if self._lease is not None:
            self._lease.release()
            self._lease = None

    def close(self) -> None:
        with self._lock:
            self._closed = True
            if self._recompute is not None:
                self._recompute.cancel()
            self._deferred = None
            self._touched.clear()
            self.groups.clear()
            self.pivot_col_row_counts.clear()
            self._release_lease_locked()

    def _execute_authoritative_full_locked(self) -> AuthoritativeQueryResult:
        """Execute a coherent Tier C SQL query returning revision-stamped result."""
        table_name = self.spec.table
        with self._source_adapter._execution_locks.lock_for(table_name):
            rev, schema_ver = self._source_adapter.read_coherent_revision(table_name)
            planning_lock = getattr(self._controller, "planning_lock", None)
            if planning_lock is not None:
                with planning_lock:
                    tbl = self._relation()
            else:
                tbl = self._relation()
            self._read_record = self._record_reader_for(tbl.schema())
            self._columns = PivotColumns(self.spec.columns or [])
            if not self._has_custom_dims:
                # A measure that SQL cannot compute is refused now, not in the background later.
                SufficientStatsProjector.build_projections(tbl, self._deferred_measures)
            groups, col_keys = self._comparison_service.aggregate_relation_hierarchy(
                tbl, self._effective_spec(self.engine.measures, self._record_filters), source_revision=rev,
                columns=self._columns,
            )
            return AuthoritativeQueryResult(
                groups=groups,
                col_keys=col_keys,
                source_revision=rev,
                schema_version=schema_ver,
            )

    def _execute_authoritative_dirty_paths(
        self, dirty_paths: Sequence[Tuple[Any, ...]], expected_revision: int
    ) -> Optional[AuthoritativeQueryResult]:
        """Execute a coherent Tier B SQL query for specific dirty group paths.

        None if only the whole view can be read: the table is no longer at ``expected_revision`` (these groups
        would be newer than the others, and totals of two revisions do not add up), or a path has a value
        that a literal cannot name exactly.
        """
        table_name = self.spec.table
        row_dims = list(self.spec.rows or [])
        col_dims = list(self.spec.columns or [])
        measures = self.engine.measures
        from contextlib import nullcontext

        from ..transport.core_bridge import core_records

        with self._source_adapter._execution_locks.lock_for(table_name):
            rev, schema_ver = self._source_adapter.read_coherent_revision(table_name)
            if rev != expected_revision or schema_ver != self.schema_version:
                return None
            # A literal of these types may not compare equal to the stored value it was read from.
            if any(isinstance(value, (float, Decimal)) for path in dirty_paths for value in path):
                return None
            planning_lock = getattr(self._controller, "planning_lock", None)
            lock_ctx = planning_lock if planning_lock is not None else nullcontext()

            # Group dirty paths by depth so we run at most one batched SQL query per depth.
            by_depth: Dict[int, List[Tuple[Any, ...]]] = {}
            for pvals in dirty_paths:
                by_depth.setdefault(len(pvals), []).append(pvals)

            recomputed: Dict[str, GroupSufficientStats] = {}
            seen_cols: Set[str] = set()

            with lock_ctx:
                filtered = core_records(self._relation(), self.spec, self._record_filters)

                for depth, paths_at_depth in by_depth.items():
                    level_dims = row_dims[:depth]
                    sub_tbl = filtered
                    if depth > 0:
                        or_filter = None
                        for pvals in paths_at_depth:
                            and_filter = None
                            for dim, val in zip(level_dims, pvals):
                                cond = sub_tbl[dim].isnull() if val is None else (sub_tbl[dim] == val)
                                and_filter = cond if and_filter is None else (and_filter & cond)
                            if and_filter is not None:
                                or_filter = and_filter if or_filter is None else (or_filter | and_filter)
                        if or_filter is not None:
                            sub_tbl = sub_tbl.filter(or_filter)

                    projections = SufficientStatsProjector.build_projections(
                        sub_tbl, measures
                    )
                    group_cols = level_dims + col_dims
                    expr = sub_tbl.group_by(group_cols).aggregate(projections) if group_cols else sub_tbl.aggregate(projections)
                    rows_out = read(expr).to_pylist()

                    # Pre-seed requested paths as empty (row_count=0) in case all members were deleted.
                    for pvals in paths_at_depth:
                        cpath = CanonicalPathCodec.encode(pvals)
                        recomputed[cpath] = GroupSufficientStats(
                            canonical_path=cpath,
                            path_values=pvals,
                            applied_revision=rev,
                            row_count=0,
                            initialized=True,
                        )

                    for rdict in rows_out:
                        pvals = tuple(rdict.get(d) for d in level_dims)
                        cpath = CanonicalPathCodec.encode(pvals)
                        ck = self._columns.key(rdict)
                        if ck:
                            seen_cols.add(ck)
                        existing = recomputed.get(cpath)
                        if existing is not None and existing.row_count == 0 and not existing.cells:
                            existing = None
                        recomputed[cpath] = self.engine.init_group_from_projected_row(
                            rdict,
                            path_values=pvals,
                            source_revision=rev,
                            col_key=ck,
                            existing=existing,
                        )

            return AuthoritativeQueryResult(
                groups=recomputed,
                col_keys=tuple(sorted(seen_cols)),
                source_revision=rev,
                schema_version=schema_ver,
            )

    def _rebuild_pivot_col_counts_locked(self) -> None:
        self.pivot_col_row_counts.clear()
        gt = self.groups.get(GRAND_TOTAL_CANONICAL_PATH)
        if gt is None:
            return
        self.pivot_col_row_counts.update({ck: gt.col_row_counts.get(ck, 1) for ck in self.col_keys})

    def install_authoritative_result(
        self,
        result: AuthoritativeQueryResult,
        *,
        partial: bool = False,
    ) -> None:
        """Blocker 1A: Atomically install revision-stamped result without double-apply."""
        with self._lock:
            if not partial:
                if result.schema_version != self.schema_version:
                    self.schema_version = result.schema_version
                    self.query_epoch += 1
                same_structure = self.groups.keys() == result.groups.keys() and self.col_keys == tuple(result.col_keys)
                self.groups = dict(result.groups)
                self.col_keys = tuple(result.col_keys)
                self.last_applied_revision = max(self.last_applied_revision, result.source_revision)
                self._behind = False
                # Which groups changed since the previous state is not known.
                self._touched.clear()
                self._touched_everywhere = self._last_touch = self.last_applied_revision
                self.changed_revision = self.last_applied_revision
                if not same_structure:
                    self.structure_revision = self.last_applied_revision
                self._rebuild_pivot_col_counts_locked()
                self._admit_incremental_lease_locked(len(self.groups), len(self.col_keys))
                return

            # Partial Tier B replacement, read at the revision of the batch being applied.
            for cpath, replacement in result.groups.items():
                existing = self.groups.get(cpath)
                if existing is not None and existing.applied_revision > result.source_revision:
                    continue
                if replacement.row_count <= 0 and cpath != GRAND_TOTAL_CANONICAL_PATH:
                    self.groups.pop(cpath, None)
                else:
                    self.groups[cpath] = replacement
            if result.col_keys:
                merged_cols = sorted(set(self.col_keys) | set(result.col_keys))
                self.col_keys = tuple(merged_cols)

    def initialize(self) -> AuthoritativeQueryResult:
        """Bootstrap the shared live query at a coherent authoritative revision."""
        with self._lock:
            result = self._execute_authoritative_full_locked()
            self.install_authoritative_result(result, partial=False)
            return result

    def ensure_ready(self) -> None:
        """Wait until the state has been read. Whoever comes first reads it."""
        with self._lock:
            if not self._closed:
                self.catch_up()

    def catch_up(self) -> None:
        """Read the whole state again if a batch could not be applied."""
        with self._lock:
            if self._behind:
                self.initialize()

    def _replace_from_sql_locked(
        self, prev_paths: Set[str], prev_cols: Tuple[str, ...]
    ) -> LiveQueryDelta:
        """Read every group at the newest revision; the batches it covers are skipped later."""
        full = self._execute_authoritative_full_locked()
        self.install_authoritative_result(full, partial=False)
        next_paths = set(self.groups.keys())
        return LiveQueryDelta(
            source_revision=full.source_revision,
            schema_version=full.schema_version,
            strategy_used="tier_c_authoritative",
            dirty_paths=tuple(next_paths | prev_paths),
            added_paths=tuple(next_paths - prev_paths),
            removed_paths=tuple(prev_paths - next_paths),
            dirty_cells=(),
            grand_total_changed=True,
            grand_total_dependents_dirty=self.engine.graph.has_grand_total_dependents,
            columns_changed=(prev_cols != self.col_keys),
            schema_changed=False,
            query_epoch=self.query_epoch,
        )

    def _extract_col_key_from_row(self, row: Mapping[str, Any]) -> str:
        return self._columns.key(row)

    def _extract_path_tuple(self, row: Mapping[str, Any]) -> Tuple[Any, ...]:
        return tuple(row.get(d) for d in (self.spec.rows or []))

    def apply_batch(
        self,
        batch: CommittedChangeBatch,
        *,
        on_before_tier_b_sql: Optional[Callable[[], None]] = None,
    ) -> LiveQueryDelta:
        """Apply one committed batch via Tier A, Tier B (revision-stamped), or Tier C."""
        with self._lock:
            if self._behind:
                return self._replace_from_sql_locked(set(self.groups.keys()), self.col_keys)
            self._behind = True  # until the batch is fully applied
            delta = self._apply_batch_locked(batch, on_before_tier_b_sql)
            self._behind = False
            return delta

    def _apply_batch_locked(
        self, batch: CommittedChangeBatch, on_before_tier_b_sql: Optional[Callable[[], None]]
    ) -> LiveQueryDelta:
        with self._lock:
            prev_paths = set(self.groups.keys())
            prev_cols = self.col_keys
            # Schema evolution check: invalidate state, bump queryEpoch, re-init!
            if batch.schema_changed or batch.schema_version != self.schema_version:
                self.schema_version = batch.schema_version
                self.query_epoch += 1
                self.groups.clear()
                full = self._execute_authoritative_full_locked()
                self.install_authoritative_result(full, partial=False)
                return LiveQueryDelta(
                    source_revision=full.source_revision,
                    schema_version=full.schema_version,
                    strategy_used="tier_c_authoritative",
                    dirty_paths=tuple(self.groups.keys()),
                    added_paths=(),
                    removed_paths=(),
                    dirty_cells=(),
                    grand_total_changed=True,
                    grand_total_dependents_dirty=self.engine.graph.has_grand_total_dependents,
                    columns_changed=True,
                    schema_changed=True,
                    query_epoch=self.query_epoch,
                )

            if batch.source_revision <= self.last_applied_revision:
                return LiveQueryDelta(
                    source_revision=self.last_applied_revision,
                    schema_version=self.schema_version,
                    strategy_used="tier_a_incremental",
                    dirty_paths=(),
                    added_paths=(),
                    removed_paths=(),
                    dirty_cells=(),
                    grand_total_changed=False,
                    grand_total_dependents_dirty=False,
                    columns_changed=False,
                    schema_changed=False,
                    query_epoch=self.query_epoch,
                )

            # Non-incremental fallback (QUERY_ONLY_DIFF, missing row deltas, custom dimensions, or replace)
            if (
                self.strategy != ExecutionStrategy.INCREMENTAL_INITIALIZED
                or not batch.row_deltas_complete
                or self._read_record is None
                or batch.mode == "replace"
                or not self.groups
            ):
                return self._replace_from_sql_locked(prev_paths, prev_cols)

            # Tier A: Exact Sufficient-Statistics Incremental Update
            row_dims = list(self.spec.rows or [])
            col_dims = list(self.spec.columns or [])
            dirty_paths: Set[str] = set()
            added_paths: Set[str] = set()
            removed_paths: Set[str] = set()
            dirty_cells: Set[Tuple[str, str]] = set()
            tier_b_needed_paths: Dict[str, Tuple[Any, ...]] = {}
            columns_changed = False

            # Track old/new filtered transitions
            transitions: List[Tuple[Optional[Mapping[str, Any]], Optional[Mapping[str, Any]]]] = []
            images: Iterable[Tuple[Optional[Mapping[str, Any]], Optional[Mapping[str, Any]]]]
            if batch.changes:
                images = [(ch.old_row, ch.new_row) for ch in batch.changes]
            else:
                images = [*((row, None) for row in batch.old_rows), *((None, row) for row in batch.new_rows)]
            try:
                for old_image, new_image in images:
                    old_r = self._read_record(old_image) if old_image is not None else None
                    new_r = self._read_record(new_image) if new_image is not None else None
                    for row in (old_r, new_r) if col_dims else ():
                        if row is not None:
                            self._columns.key(row)
                    if old_r is not None or new_r is not None:
                        transitions.append((old_r, new_r))
            except (Undecided, AmbiguousColumn):
                return self._replace_from_sql_locked(prev_paths, prev_cols)

            def _touch(cpath: str, ck: str) -> None:
                if self._deferred_measures:
                    self._touched.setdefault(cpath, {})[ck] = batch.source_revision
                    self._last_touch = max(self._last_touch, batch.source_revision)

            def _apply_one_side(
                row: Mapping[str, Any],
                *,
                is_add: bool,
                target_rev: int,
            ) -> None:
                nonlocal columns_changed
                ck = self._extract_col_key_from_row(row)
                if col_dims:
                    prev_cnt = self.pivot_col_row_counts.get(ck, 0)
                    next_cnt = prev_cnt + 1 if is_add else max(0, prev_cnt - 1)
                    if is_add and prev_cnt == 0 and ck not in self.col_keys:
                        columns_changed = True
                        self.col_keys = tuple(sorted(set(self.col_keys) | {ck}))
                    if next_cnt == 0:
                        self.pivot_col_row_counts.pop(ck, None)
                        if not is_add and prev_cnt > 0:
                            columns_changed = True
                    else:
                        self.pivot_col_row_counts[ck] = next_cnt

                full_vals = self._extract_path_tuple(row)
                for depth in range(0, len(row_dims) + 1):
                    pvals = full_vals[:depth]
                    cpath = CanonicalPathCodec.encode(pvals)
                    _touch(cpath, ck)
                    grp = self.groups.get(cpath)
                    if grp is None:
                        if not is_add:
                            continue
                        grp = GroupSufficientStats(
                            canonical_path=cpath,
                            path_values=pvals,
                            applied_revision=target_rev - 1,
                            row_count=0,
                            initialized=True,
                        )
                        self.groups[cpath] = grp
                        if cpath != GRAND_TOTAL_CANONICAL_PATH:
                            added_paths.add(cpath)
                            removed_paths.discard(cpath)

                    # Blocker 1A: If a prior Tier B SQL result already reflects `target_rev`, skip!
                    if target_rev <= grp.applied_revision:
                        continue

                    needs_b, changed_cells = self.engine.apply_row_transition(
                        grp,
                        col_key=ck,
                        old_row=None if is_add else row,
                        new_row=row if is_add else None,
                        source_revision=target_rev,
                    )
                    dirty_paths.add(cpath)
                    for cell_ck, alias in changed_cells:
                        dirty_cells.add((cpath, f"{column_prefix(cell_ck)}{alias}"))
                    if needs_b:
                        tier_b_needed_paths[cpath] = pvals

            # Pair same-(path, col_key) old/new updates so monotonic min/max/sum see atomic transitions;
            # split cross-group or cross-pivot-column moves into exact (-old, +new).
            for old_r, new_r in transitions:
                same_coords = (
                    old_r is not None
                    and new_r is not None
                    and self._extract_path_tuple(old_r) == self._extract_path_tuple(new_r)
                    and self._extract_col_key_from_row(old_r) == self._extract_col_key_from_row(new_r)
                )
                if same_coords:
                    if not (old_r is not None and new_r is not None):
                        raise RuntimeError("invariant violated: old_r is not None and new_r is not None")
                    ck = self._extract_col_key_from_row(new_r)
                    full_vals = self._extract_path_tuple(new_r)
                    for depth in range(0, len(row_dims) + 1):
                        pvals = full_vals[:depth]
                        cpath = CanonicalPathCodec.encode(pvals)
                        _touch(cpath, ck)
                        grp = self.groups.get(cpath)
                        if grp is None:
                            tier_b_needed_paths[cpath] = pvals
                            continue
                        if batch.source_revision <= grp.applied_revision:
                            continue
                        needs_b, changed_cells = self.engine.apply_row_transition(
                            grp,
                            col_key=ck,
                            old_row=old_r,
                            new_row=new_r,
                            source_revision=batch.source_revision,
                        )
                        dirty_paths.add(cpath)
                        for cell_ck, alias in changed_cells:
                            dirty_cells.add((cpath, f"{column_prefix(cell_ck)}{alias}"))
                        if needs_b:
                            tier_b_needed_paths[cpath] = pvals
                else:
                    if old_r is not None:
                        _apply_one_side(old_r, is_add=False, target_rev=batch.source_revision)
                    if new_r is not None:
                        _apply_one_side(new_r, is_add=True, target_rev=batch.source_revision)

            # Stamp applied_revision on Tier-A updated groups and prune emptied non-root groups.
            for cpath in list(dirty_paths):
                if cpath in tier_b_needed_paths:
                    continue
                grp = self.groups.get(cpath)
                if grp is None:
                    continue
                if grp.applied_revision < batch.source_revision:
                    grp.applied_revision = batch.source_revision
                if grp.row_count <= 0 and cpath != GRAND_TOTAL_CANONICAL_PATH:
                    self.groups.pop(cpath, None)
                    removed_paths.add(cpath)
                    added_paths.discard(cpath)

            # Re-verify pivot column catalog if a column may have emptied.
            if columns_changed and col_dims:
                self.col_keys = tuple(sorted(self.pivot_col_row_counts.keys()))

            strategy_used = "tier_a_incremental"

            # Tier B: Targeted dirty-group SQL recomputation (with Blocker 1A revision stamp!).
            if tier_b_needed_paths:
                strategy_used = "tier_b_targeted_sql"
                if on_before_tier_b_sql is not None:
                    # Release internal lock around hook so concurrency tests can commit rev+1!
                    self._lock.release()
                    try:
                        on_before_tier_b_sql()
                    finally:
                        self._lock.acquire()
                auth_result = self._execute_authoritative_dirty_paths(
                    list(tier_b_needed_paths.values()), batch.source_revision
                )
                if auth_result is None:
                    return self._replace_from_sql_locked(prev_paths, prev_cols)
                self.install_authoritative_result(auth_result, partial=True)
                for cpath in tier_b_needed_paths:
                    dirty_paths.add(cpath)
                    if cpath not in self.groups and cpath != GRAND_TOTAL_CANONICAL_PATH:
                        removed_paths.add(cpath)

            # Check admission budget after group growth
            self._admit_incremental_lease_locked(len(self.groups), len(self.col_keys))

            self.last_applied_revision = max(self.last_applied_revision, batch.source_revision)
            if dirty_paths or added_paths or removed_paths:
                self.changed_revision = self.last_applied_revision
            if added_paths or removed_paths or columns_changed:
                self.structure_revision = self.last_applied_revision
            gt_changed = GRAND_TOTAL_CANONICAL_PATH in dirty_paths
            gt_dependents_dirty = gt_changed and self.engine.graph.has_grand_total_dependents
            if DependencyScope.SCOPE_PARENT in self.engine.graph.scope.values():
                changed_parents = dirty_paths | added_paths | removed_paths
                dirty_paths.update(
                    key for key, group in self.groups.items()
                    if group.parent_path in changed_parents
                )

            return LiveQueryDelta(
                source_revision=batch.source_revision,
                schema_version=self.schema_version,
                strategy_used=strategy_used,
                dirty_paths=tuple(sorted(dirty_paths)),
                added_paths=tuple(sorted(added_paths)),
                removed_paths=tuple(sorted(removed_paths)),
                dirty_cells=tuple(sorted(dirty_cells)),
                grand_total_changed=gt_changed,
                grand_total_dependents_dirty=gt_dependents_dirty,
                columns_changed=columns_changed,
                schema_changed=False,
                query_epoch=self.query_epoch,
            )

    # ------------------------------------------------------------- values that need SQL

    @property
    def deferred_revision(self) -> int:
        """The revision of the values that SQL recomputes; 0 before the first ones."""
        deferred = self._deferred
        return deferred.revision if deferred is not None else 0

    def _deferred_is_current(self) -> bool:
        return not self._deferred_measures or (
            self._deferred is not None and self._deferred.revision >= self._last_touch
        )

    def refresh_deferred(self) -> None:
        """Start the recompute of the values that need SQL, if rows changed since the last one.

        It never holds up the caller, a commit or another view. One recompute runs at a time and reads the
        newest revision, so commits made meanwhile are covered together by the next one.
        """
        with self._lock:
            if self._closed or self._submit is None or self._deferred_is_current():
                return
            if self._recompute is not None and not self._recompute.done():
                return
            if time.monotonic() < self._recompute_not_before:
                return
            started = self._recompute = self._submit(self._recompute_deferred)
            short = self._recompute_seconds is None or self._recompute_seconds < _SHORT_RECOMPUTE_SECONDS
        if short:
            try:
                started.result(timeout=2 * _SHORT_RECOMPUTE_SECONDS)
            except (FutureTimeoutError, CancelledError):
                pass

    def _recompute_deferred(self) -> None:
        started = time.monotonic()
        try:
            values = self._read_deferred()
        except Exception:  # noqa: BLE001 - whatever the database reports, the view keeps its last values
            with self._lock:
                self._recompute_failures += 1
                rest = min(_MAX_RECOMPUTE_RETRY_SECONDS, 2.0 ** self._recompute_failures)
                self._recompute_not_before = time.monotonic() + rest
                self._recompute_seconds = time.monotonic() - started
                if not self._closed:
                    _LOGGER.warning("live recompute failed for table=%s; next try in %.0f s",
                                    self.spec.table, rest, exc_info=True)
            return
        with self._lock:
            if self._closed:
                return
            self._recompute_failures = 0
            self._recompute_seconds = time.monotonic() - started
            self._recompute_not_before = time.monotonic() + min(self._recompute_seconds, _MAX_RECOMPUTE_REST_SECONDS)
            if self._deferred is None or values.revision >= self._deferred.revision:
                self._deferred = values
                self._touched = {
                    path: newer for path, columns in self._touched.items()
                    if (newer := {ck: rev for ck, rev in columns.items() if rev > values.revision})
                }

    def _read_deferred(self) -> DeferredValues:
        table_name = self.spec.table
        with self._source_adapter.committed_state(table_name) as (revision, reader):
            groups, col_keys = self._comparison_service.aggregate_relation_hierarchy(
                self._relation(),
                self._effective_spec(self._deferred_measures, self._record_filters),
                source_revision=revision,
                reader=reader,
            )
        engine = ExactMeasureEngine(self._deferred_measures, row_totals=self.engine.row_totals)
        values = GroupValues(engine, groups, col_keys if self.spec.columns else ("",))
        return DeferredValues(
            revision=revision,
            shown={path: values.shown(path) for path in groups},
            raw={path: values.raw(path) for path in groups},
        )

    def reader(
        self, groups: Mapping[str, GroupSufficientStats]
    ) -> Callable[[str, Sequence[str]], Tuple[Dict[str, Any], FrozenSet[str]]]:
        """Read ``groups`` of this query: ``(path, pivot columns) -> (output columns, columns still syncing)``.

        Call it under the query's lock. The reader keeps what it needs, so it can be used after that. A
        column whose value is not known yet is left out and reported as syncing; it is never an empty value.
        """
        deferred = self._deferred
        current = self._deferred_is_current()
        everywhere = deferred is None or self._touched_everywhere > deferred.revision
        touched = {} if current or deferred is None else {
            path: {ck for ck, rev in columns.items() if rev > deferred.revision}
            for path, columns in self._touched.items()
        }
        graph = self.full_engine.graph
        aliases = [
            (alias, graph.scope[alias] != DependencyScope.SCOPE_SELF, value_of_no_rows(graph.by_alias[alias]))
            for alias in sorted(self._deferred_aliases) if not alias.startswith(HIDDEN_MEASURE_PREFIX)
        ]
        values: Optional[GroupValues] = None
        values_for: Optional[Sequence[str]] = None

        def read_row(path: str, col_keys: Sequence[str]) -> Tuple[Dict[str, Any], FrozenSet[str]]:
            nonlocal values, values_for
            if values is None or values_for is not col_keys:
                values, values_for = GroupValues(self.engine, groups, col_keys), col_keys
            row = values.row(path)
            if not aliases:
                return row, frozenset()
            # Once the recompute is current, a group it does not have holds no rows, such as the total of an empty view.
            known = deferred.shown.get(path, {} if current else None) if deferred is not None else None
            changed = touched.get(path, ())
            syncing: Set[str] = set()
            for ck in (*col_keys, ROW_TOTAL_COL_KEY) if self.engine.row_totals else col_keys:
                prefix = column_prefix(ck)
                cells = known.get(ck, {}) if known is not None else {}
                stale = everywhere or ck in changed or (ck == ROW_TOTAL_COL_KEY and bool(changed))
                for alias, depends_on_others, no_rows in aliases:
                    col_id = f"{prefix}{alias}"
                    if known is not None:
                        row[col_id] = cells.get(col_id, no_rows)
                    if known is None or (not current and (stale or depends_on_others)):
                        syncing.add(col_id)
            return row, frozenset(syncing)

        return read_row

    def knows_order(self, sort_specs: Optional[Sequence[Mapping[str, Any]]]) -> bool:
        """False while rows are to be sorted by a value that has never been computed."""
        return self._deferred is not None or not any(
            str(rule.get("field") or rule.get("id") or "").endswith(alias)
            for rule in sort_specs or () for alias in self._deferred_aliases
        )

    # ------------------------------------------------------------- rows

    def materialize_hierarchy_rows(
        self,
        *,
        sort_specs: Optional[Sequence[Mapping[str, Any]]] = None,
        expanded_paths: Optional[Iterable[str]] = None,
        frozen_row_order: Optional[Sequence[str]] = None,
    ) -> Tuple[List[Dict[str, Any]], Optional[Dict[str, Any]]]:
        """Materialize ordered hierarchy row dicts + Grand Total from current live state.

        A row's ``_syncing`` names its columns whose value is older than the row's revision.
        """
        with self._lock:
            col_keys = self.col_keys or ("",)
            read_row = self.reader(self.groups)
            deferred = self._deferred.raw if self._deferred is not None else {}
            maintained = GroupValues(self.engine, self.groups, col_keys)

            def sort_values(path: str) -> Dict[str, Any]:
                """What rows are sorted by: values before percentages, as in the main table."""
                return {
                    f"{column_prefix(ck)}{alias}": value
                    for source in (deferred.get(path, {}), maintained.raw(path))
                    for ck, values in source.items() for alias, value in values.items()
                }

            return self._ordered_rows(
                self.groups, lambda path: read_row(path, col_keys), sort_values,
                sort_specs, expanded_paths, frozen_row_order,
            )

    def materialize_groups(
        self,
        groups: Mapping[str, GroupSufficientStats],
        col_keys: Sequence[str],
        *,
        sort_specs: Optional[Sequence[Mapping[str, Any]]] = None,
        expanded_paths: Optional[Iterable[str]] = None,
        frozen_row_order: Optional[Sequence[str]] = None,
    ) -> Tuple[List[Dict[str, Any]], Optional[Dict[str, Any]]]:
        """The same rows for groups that SQL read in full, such as those of a frozen snapshot."""
        values = GroupValues(self.full_engine, groups, col_keys or ("",))
        return self._ordered_rows(
            groups, lambda path: (values.row(path), frozenset()), values.row,
            sort_specs, expanded_paths, frozen_row_order,
        )

    def _ordered_rows(
        self,
        groups: Mapping[str, GroupSufficientStats],
        read_row: Callable[[str], Tuple[Dict[str, Any], FrozenSet[str]]],
        sort_values: Callable[[str], Dict[str, Any]],
        sort_specs: Optional[Sequence[Mapping[str, Any]]],
        expanded_paths: Optional[Iterable[str]],
        frozen_row_order: Optional[Sequence[str]],
    ) -> Tuple[List[Dict[str, Any]], Optional[Dict[str, Any]]]:
        row_dims = list(self.spec.rows or [])

        def finish(rows: List[Tuple[str, Dict[str, Any]]]) -> None:
            """Add what depends on the displayed siblings, and say what is still syncing."""
            syncing = [set(row.pop("_syncing")) for _, row in rows]
            self.full_engine.finish_rows([row for _, row in rows], syncing)
            for (_, row), pending in zip(rows, syncing):
                if pending:
                    row["_syncing"] = frozenset(pending)

        grand_total_dict: Optional[Dict[str, Any]] = None
        if GRAND_TOTAL_CANONICAL_PATH in groups:
            scalars, syncing = read_row(GRAND_TOTAL_CANONICAL_PATH)
            grand_total_dict = {
                "_canonicalPath": GRAND_TOTAL_CANONICAL_PATH,
                "_path": GRAND_TOTAL_DISPLAY_PATH,
                "_id": "Grand Total",
                "_isTotal": True,
                "depth": 0,
                "_syncing": syncing,
                **scalars,
            }
            finish([(GRAND_TOTAL_CANONICAL_PATH, grand_total_dict)])

        children_by_parent: Dict[str, List[Tuple[str, Dict[str, Any]]]] = {}
        for cpath, grp in groups.items():
            if cpath == GRAND_TOTAL_CANONICAL_PATH or grp.row_count <= 0:
                continue
            scalars, syncing = read_row(cpath)
            row_dict: Dict[str, Any] = {
                "_canonicalPath": cpath,
                "_path": grp.display_path(),
                "_id": "" if not grp.path_values else ("" if grp.path_values[-1] is None else str(grp.path_values[-1])),
                "_isTotal": False,
                "depth": max(0, len(grp.path_values) - 1),
                "_has_children": len(grp.path_values) < len(row_dims),
                "_syncing": syncing,
                **scalars,
            }
            for idx, dim in enumerate(row_dims):
                if idx < len(grp.path_values):
                    row_dict[dim] = grp.path_values[idx]
            children_by_parent.setdefault(grp.parent_path, []).append((cpath, row_dict))

        # Order siblings: either frozen_row_order (in_place Sort Lock) or live_sort
        frozen_rank = (
            {cpath: idx for idx, cpath in enumerate(frozen_row_order)}
            if frozen_row_order is not None
            else None
        )
        # These have a value only once the rows are in order; the main table does not sort by them either.
        unsortable = {
            alias for alias, scope in self.full_engine.graph.scope.items()
            if scope in (DependencyScope.SCOPE_GLOBAL_RANK, DependencyScope.SCOPE_PARENT)
        }

        def _sort_children(
            items: List[Tuple[str, Dict[str, Any]]]
        ) -> List[Tuple[str, Dict[str, Any]]]:
            if frozen_rank is not None:
                # Surviving rows keep frozen order; newly added rows append stably.
                return sorted(
                    items,
                    key=lambda pair: (
                        0 if pair[0] in frozen_rank else 1,
                        frozen_rank.get(pair[0], 0),
                        pair[1]["_path"],
                    ),
                )
            def member_key(pair: Tuple[str, Dict[str, Any]]) -> Any:
                row = pair[1]
                value = normalize_numeric(row.get(row_dims[row["depth"]])) if row_dims else None
                return (value is None, value, pair[0])

            ordered = sorted(items, key=member_key)
            level_dim = row_dims[ordered[0][1]["depth"]] if ordered and row_dims else None
            for rule in reversed(sort_specs or ()):
                field = str(rule.get("field") or rule.get("id") or "")
                if field in unsortable or (field in row_dims and field != level_dim):
                    continue
                desc = str(rule.get("order") or ("desc" if rule.get("desc") else "asc")).lower() == "desc"
                absolute = rule.get("absoluteSort") or rule.get("absolute_sort")
                present, missing = [], []
                for item in ordered:
                    source = item[1] if field == level_dim else sort_values(item[0])
                    value = normalize_numeric(source.get(field))
                    if value is None:
                        missing.append(item)
                    else:
                        if absolute and isinstance(value, (int, float, Decimal)):
                            value = abs(value)
                        present.append((value, item))
                ranked = [item for _, item in sorted(present, key=lambda pair: pair[0], reverse=desc)]
                ordered = missing + ranked if rule.get("nullsFirst") or rule.get("nulls_first") else ranked + missing
            return ordered

        expanded_set = set(expanded_paths) if expanded_paths is not None else None
        if expanded_set is not None and "__ALL__" in expanded_set:
            expanded_set = None
        ordered_rows: List[Dict[str, Any]] = []

        def _walk(parent_path: str) -> None:
            siblings = _sort_children(children_by_parent.get(parent_path, []))
            finish(siblings)
            for cpath, row_dict in siblings:
                ordered_rows.append(row_dict)
                if expanded_set is None or cpath in expanded_set or row_dict["_path"] in expanded_set:
                    _walk(cpath)

        _walk(GRAND_TOTAL_CANONICAL_PATH)
        return ordered_rows, grand_total_dict


class ReactiveQueryCoordinator:
    """Component 4: Registry of shared live queries & baseline comparison views."""

    def __init__(
        self,
        controller: Any,
        source_adapter: VersionedSourceAdapter,
        snapshot_provider: SnapshotProvider,
        comparison_service: Optional[BaselineComparisonService] = None,
        *,
        resource_governor: Optional[ResourceGovernor] = None,
        max_incremental_bytes_per_query: int = 16 * 1024 * 1024,
    ) -> None:
        self._controller = controller
        self._source_adapter = source_adapter
        self._snapshot_provider = snapshot_provider
        self._comparison_service = comparison_service or BaselineComparisonService(
            controller, snapshot_provider
        )
        self._governor = (
            resource_governor
            or getattr(controller, "resource_governor", None)
            or get_worker_resource_governor()
        )
        self._max_incremental_bytes_per_query = max_incremental_bytes_per_query
        self._lock = threading.RLock()
        self._live_queries: Dict[LiveQueryKey, SharedLiveQuery] = {}
        self._recompute_pool: Optional[ThreadPoolExecutor] = None
        self._comparison_refs: Dict[ComparisonKey, int] = {}

    def _submit_recompute(self, work: Callable[[], None]) -> "Future[None]":
        """Run ``work`` in the background with the caller's row scope."""
        with self._lock:
            if self._recompute_pool is None:
                self._recompute_pool = ThreadPoolExecutor(
                    max_workers=_MAX_CONCURRENT_RECOMPUTES, thread_name_prefix="pivot-live-recompute"
                )
            return submit_with_scope(self._recompute_pool, work)

    def make_live_key(
        self,
        spec: PivotSpec,
        *,
        row_scope: Any = None,
        schema_version: Optional[str] = None,
    ) -> LiveQueryKey:
        resolved_schema = schema_version
        if resolved_schema is None:
            _, resolved_schema = self._source_adapter.read_coherent_revision(spec.table)
        scope_fp = str(getattr(row_scope, "scope_fingerprint", None) or "global")
        policy_ver = str(getattr(row_scope, "policy_version", None) or "v1")
        return LiveQueryKey(
            source_id=str(spec.table),
            live_spec_fingerprint=build_live_spec_fingerprint(spec),
            auth_scope_fingerprint=scope_fp,
            schema_version=resolved_schema,
            policy_version=policy_ver,
        )

    def acquire_live_query(
        self,
        spec: PivotSpec,
        *,
        principal: Any = None,
        row_scope: Any = None,
    ) -> SharedLiveQuery:
        """Return or initialize one shared live query for `(spec, auth_scope)`."""
        live_key = self.make_live_key(spec, row_scope=row_scope)
        with self._lock:
            query = self._live_queries.get(live_key)
            if query is None:
                query = self._live_queries[live_key] = SharedLiveQuery(
                    live_key=live_key,
                    spec=spec,
                    controller=self._controller,
                    source_adapter=self._source_adapter,
                    comparison_service=self._comparison_service,
                    resource_governor=self._governor,
                    account=account_for_principal(principal),
                    row_scope=row_scope,
                    max_incremental_bytes=self._max_incremental_bytes_per_query,
                    submit=self._submit_recompute,
                )
            query.ref_count += 1
        try:
            query.ensure_ready()
        except BaseException:
            self.release_live_query(live_key)
            raise
        return query

    def release_live_query(self, live_key: LiveQueryKey) -> None:
        with self._lock:
            query = self._live_queries.get(live_key)
            if query is None:
                return
            query.ref_count = max(0, query.ref_count - 1)
            if query.ref_count == 0:
                self._live_queries.pop(live_key, None)
                query.close()

    def active_live_query_count(self) -> int:
        with self._lock:
            return len(self._live_queries)

    def queries_for_table(self, table: str) -> List[SharedLiveQuery]:
        with self._lock:
            return [q for k, q in self._live_queries.items() if k.source_id == table]

    def apply_committed_batch(self, batch: CommittedChangeBatch) -> Dict[LiveQueryKey, LiveQueryDelta]:
        deltas: Dict[LiveQueryKey, LiveQueryDelta] = {}
        for query in self.queries_for_table(batch.table):
            deltas[query.live_key] = query.apply_batch(batch)
        return deltas

    def compute_comparison_for_live_query(
        self,
        live_query: SharedLiveQuery,
        *,
        baseline_id: str,
        principal: Any = None,
        row_scope: Any = None,
        changed_only: bool = False,
        sort_by_variance: Optional[Tuple[str, str, bool]] = None,
        sort_specs: Optional[Sequence[Mapping[str, Any]]] = None,
        frozen_row_order: Optional[Sequence[str]] = None,
        expanded_paths: Optional[Iterable[str]] = None,
    ) -> BaselineComparisonResult:
        """Join shared live state against cached immutable T0 baseline without duplicating live work."""
        base_groups, base_col_keys, descriptor = self._comparison_service.get_or_compute_baseline_state(
            baseline_id,
            live_query._effective_spec(),
            principal=principal,
            row_scope=row_scope,
        )
        with live_query._lock:
            cur_groups = {k: v.clone() for k, v in live_query.groups.items()}
            cur_cols = live_query.col_keys
            cur_rev = live_query.last_applied_revision
            read_row = live_query.reader(cur_groups)
        return self._comparison_service.compare_states(
            spec=live_query.spec,
            current_groups=cur_groups,
            current_col_keys=cur_cols,
            current_revision=cur_rev,
            baseline_groups=base_groups,
            baseline_col_keys=base_col_keys,
            snapshot_descriptor=descriptor,
            changed_only=changed_only,
            sort_by_variance=sort_by_variance,
            sort_specs=sort_specs,
            frozen_row_order=frozen_row_order,
            expanded_paths=expanded_paths,
            current_values=read_row,
        )

    def close(self) -> None:
        with self._lock:
            for query in list(self._live_queries.values()):
                query.close()
            self._live_queries.clear()
            self._comparison_refs.clear()
            pool, self._recompute_pool = self._recompute_pool, None
        if pool is not None:
            pool.shutdown(wait=False, cancel_futures=True)
