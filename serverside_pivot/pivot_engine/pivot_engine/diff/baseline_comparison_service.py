"""Full analytical baseline comparison engine (T1 Current vs. T0 Baseline).

This module owns Component 3B of the streaming and analytical diff architecture:
- Caches immutable T0 aggregates per `(snapshot_id, live_spec_fingerprint,
  auth_scope_fingerprint, schema_version)` so live ticks never rescan T0
- Evaluates AST formulas and window ratios independently on T1 and T0 before
  computing delta and %delta (protecting non-additive ratios like Margin %)
- Aligns multi-level hierarchy nodes via `CanonicalPathCodec`, synthesizing
  `_diffStatus: "added" | "removed" | "modified" | "unchanged"`
- Applies exact extensive vs. intensive removed-group semantics
- Computes Top-3 child variance attribution (`_varianceDrivers`) for PnL Explain
- Supports full-dataset variance sorting (`delta` / `pct_delta`) and `changedOnly`
"""

from __future__ import annotations

from collections import OrderedDict, defaultdict
from dataclasses import dataclass, field, replace
from decimal import Decimal
import hashlib
import json
import threading
from typing import Any, Callable, Dict, FrozenSet, Iterable, List, Mapping, NamedTuple, Optional, Sequence, Tuple

from ..core.connection import read
from ..core.identity import GRAND_TOTAL_CANONICAL_PATH, GRAND_TOTAL_DISPLAY_PATH
from ..live.refresh import read_groups
from ..live.rows import Arrangement, Figures
from ..live.state import ViewState
from ..streaming.exact_measure_engine import (
    ExactMeasureEngine,
    GroupSufficientStats,
    PivotColumns,
    column_prefix,
    MeasureDiffResult,
    compute_measure_diff,
    encode_wire_value,
    normalize_numeric,
    numeric_magnitude,
    reads_row_totals,
    shows_row_totals,
)
from ..transport.core_bridge import ViewOrder, view_records
from ..types.pivot_spec import PivotSpec
from .snapshot_provider import SnapshotDescriptor, SnapshotProvider, SnapshotStrategy


@dataclass(frozen=True)
class BaselineComparisonRow:
    """One aligned hierarchy row combining T1 values, T0 values, deltas, and drivers."""

    canonical_path: str
    display_path: str
    path_values: Tuple[Any, ...]
    depth: int
    diff_status: str  # "unchanged" | "modified" | "added" | "removed"
    current_values: Dict[str, Any]
    baseline_values: Dict[str, Any]
    diffs: Dict[str, MeasureDiffResult]
    variance_drivers: Dict[str, List[Dict[str, Any]]] = field(default_factory=dict)
    is_grand_total: bool = False
    syncing: FrozenSet[str] = frozenset()  # columns whose current value is still being recomputed

    def to_row_dict(self, row_fields: Sequence[str]) -> Dict[str, Any]:
        row: Dict[str, Any] = {
            "_canonicalPath": self.canonical_path,
            "_path": GRAND_TOTAL_DISPLAY_PATH if self.is_grand_total else self.display_path,
            "depth": self.depth,
            "_isTotal": self.is_grand_total,
            "_diffStatus": self.diff_status,
            "_baseline": {k: encode_wire_value(v) for k, v in self.baseline_values.items()},
            "_delta": {k: encode_wire_value(d.delta) for k, d in self.diffs.items()},
            "_pctDelta": {k: d.pct_delta for k, d in self.diffs.items()},
            "_deltaUnit": {k: d.delta_unit for k, d in self.diffs.items()},
        }
        if self.is_grand_total:
            row["_id"] = "Grand Total"
        else:
            row["_id"] = (
                "" if not self.path_values else ("" if self.path_values[-1] is None else str(self.path_values[-1]))
            )
            for idx, field_name in enumerate(row_fields):
                if idx < len(self.path_values):
                    row[field_name] = self.path_values[idx]
        for col_id, diff_res in self.diffs.items():
            row[col_id] = diff_res.current
        if self.variance_drivers:
            row["_varianceDrivers"] = self.variance_drivers
        if self.syncing:
            row["_syncing"] = self.syncing
        return row


@dataclass(frozen=True)
class BaselineComparisonResult:
    """A view beside a baseline at `(current_revision, baseline_descriptor)`."""

    snapshot_descriptor: SnapshotDescriptor
    current_revision: int
    rows: List[BaselineComparisonRow]  # those that were asked for
    paths: List[str]  # of all the rows that there are, in their order
    grand_total: Optional[BaselineComparisonRow]
    col_keys: Tuple[str, ...]
    in_order: bool  # False while rows are to be sorted by a value that was never read


class _Rule(NamedTuple):
    """How the figures of a column are compared."""

    agg: str = "sum"
    value_format: Optional[str] = None


def _rules(spec: PivotSpec, figures: Figures) -> Dict[str, _Rule]:
    """The rule of each output column, which is that of its measure."""
    found = {}
    for m in spec.measures or []:
        shown_as = getattr(m, "format", None)
        rule = _Rule(m.agg or "sum", "percent" if getattr(m, "ratio_format", None) == "percentage" else shown_as)
        found[m.alias] = rule
        found.update({f"{column_prefix(key)}{m.alias}": rule for key in figures.shown_keys})
    return found


# What a view shows of its groups, per viewer: it does not change the groups.
_VIEW_ONLY_FIELDS = frozenset({"sort", "limit", "offset", "cursor", "column_sort_options"})


def spec_identity(spec: PivotSpec) -> Dict[str, Any]:
    """Every part of ``spec`` that decides the values of its groups. A field added later is part of it."""
    identity = {k: v for k, v in vars(spec).items() if k not in _VIEW_ONLY_FIELDS}
    identity["measures"] = [vars(m) for m in spec.measures or []]
    identity["row_totals"] = reads_row_totals(spec)  # the one thing that a sort can add to them
    return identity


def fingerprint(payload: Mapping[str, Any]) -> str:
    """A key for ``payload`` in which values of different types differ, such as 1 and '1'."""
    def typed(value: Any) -> Any:
        fields = getattr(value, "__dict__", None)
        return [type(value).__name__, fields if fields else str(value)]

    text = json.dumps(payload, sort_keys=True, default=typed, separators=(",", ":"))
    return hashlib.sha256(text.encode("utf-8")).hexdigest()[:32]


def _numeric_sort_key(value: Any, *, descending: bool = False) -> Tuple[int, Any]:
    norm = normalize_numeric(value)
    if not isinstance(norm, (int, float, Decimal)) or isinstance(norm, bool):
        return (1, 0)
    if descending:
        norm = norm.copy_negate() if isinstance(norm, Decimal) else -norm
    return (0, norm)


class BaselineComparisonService:
    """Component 3B: Evaluates cached T0 aggregates and aligns T1 vs T0 hierarchies."""

    def __init__(
        self,
        controller: Any,
        snapshot_provider: SnapshotProvider,
        *,
        max_cached_baselines: int = 32,
        max_cached_cells: int = 512 * 1024,
    ) -> None:
        self._controller = controller
        self._snapshot_provider = snapshot_provider
        self._lock = threading.RLock()
        self._max_cached_baselines = max(4, int(max_cached_baselines))
        self._max_cached_cells = max(0, int(max_cached_cells))  # of all of them together
        # The baselines that were read, by (snapshot_id, spec_fp, scope_fp, schema_ver)
        self._baselines: "OrderedDict[str, ViewState]" = OrderedDict()

    @staticmethod
    def _baseline_cache_key(
        snapshot_id: str,
        spec: PivotSpec,
        auth_scope_fingerprint: str,
        schema_version: str,
    ) -> str:
        return fingerprint({
            "snapshot_id": snapshot_id,
            "spec": spec_identity(spec),
            "auth_scope": auth_scope_fingerprint,
            "schema_version": schema_version,
        })

    def aggregate_relation_hierarchy(
        self,
        records: Any,
        spec: PivotSpec,
        *,
        reader: Callable[[Any], Any] = read,
        together: bool = False,
        followed: bool = False,
        limit: Optional[int] = None,
        columns: Optional[PivotColumns] = None,
    ) -> Tuple[Dict[str, GroupSufficientStats], Tuple[str, ...]]:
        """The groups of a view over its ``records`` (``view_records``) and the names of its pivot columns: every read
        of a whole view comes here. The options are those of ``live.refresh.read_groups``."""
        columns = PivotColumns(list(spec.columns or [])) if columns is None else columns
        groups = read_groups(records, spec, read=reader, together=together, followed=followed, limit=limit,
                             columns=columns)
        return groups, tuple(sorted(columns.members))

    def state_of(self, relation: Any, spec: PivotSpec, *, together: bool, limit: Optional[int] = None) -> ViewState:
        """Every figure of a view over ``relation``, whose rows do not change."""
        groups, _ = self.aggregate_relation_hierarchy(
            view_records(relation, spec), spec, together=together, limit=limit)
        engine = ExactMeasureEngine(list(spec.measures or []), row_totals=shows_row_totals(spec))
        return ViewState(engine, groups, fields=spec.rows or [])

    def baseline_state(
        self, snapshot_id: str, spec: PivotSpec, *, row_scope: Any = None, limit: Optional[int] = None,
    ) -> Tuple[ViewState, SnapshotDescriptor]:
        """The view over a baseline. It is read once: the baseline does not change.

        :raises NotHeld: it has more than ``limit`` groups, counted once per pivot column.
        """
        snap_table, descriptor = self._snapshot_provider.resolve_snapshot_table(snapshot_id, row_scope=row_scope)
        scope_fp = getattr(row_scope, "scope_fingerprint", None) or "global"
        cache_key = self._baseline_cache_key(
            snapshot_id, spec, str(scope_fp), descriptor.schema_version
        )
        with self._lock:
            cached = self._baselines.get(cache_key)
            if cached is not None:
                self._baselines.move_to_end(cache_key)
                return cached, descriptor

        state = self.state_of(  # all are copies, except for a table of the application
            snap_table, spec, together=descriptor.strategy != SnapshotStrategy.EXTERNAL_REFERENCE_TABLE, limit=limit)
        with self._lock:
            kept = self._baselines
            kept[cache_key] = state
            while len(kept) > 1 and (len(kept) > self._max_cached_baselines
                                     or sum(each.size for each in kept.values()) > self._max_cached_cells):
                kept.popitem(last=False)
        return state, descriptor

    def compare_states(
        self,
        *,
        spec: PivotSpec,
        current: Figures,
        baseline: Figures,
        order: ViewOrder,
        current_revision: int,
        snapshot_descriptor: SnapshotDescriptor,
        changed_only: bool = False,
        sort_by_variance: Optional[Tuple[str, str, bool]] = None,  # (col_id, "delta"|"pct_delta"|"abs_delta", desc)
        locked: Optional[Sequence[str]] = None,
        on_screen: Optional[Sequence[str]] = None,
        start: int = 0,
        stop: Optional[int] = None,
    ) -> BaselineComparisonResult:
        """The rows of ``current`` and those that only ``baseline`` has, from ``start`` up to ``stop``, with the
        differences between them. Of a screen
        that has its rows from the table only those that are ``on_screen``: it shows none that only the baseline has,
        and hides the unchanged ones itself.

        Each side computes its formulas, percentages and ranks over its own groups before anything is compared. A
        figure that ``current`` does not know yet is left out of its row.
        """
        rules, arrangement = _rules(spec, current), Arrangement(order, current, locked=locked)
        groups = {**baseline.state.groups, **current.state.groups}
        below: Dict[str, List[GroupSufficientStats]] = defaultdict(list)
        for group in groups.values():
            if group.parent_path is not None:
                below[group.parent_path].append(group)
        # A group is compared when its row is asked for, or the row above it: a screen has a few of them.
        ordered: Dict[str, List[GroupSufficientStats]] = {}
        children: Dict[str, Dict[str, BaselineComparisonRow]] = {}

        def compared(siblings: Sequence[GroupSufficientStats], finished: bool = True) -> List[BaselineComparisonRow]:
            paths = [group.canonical_path for group in siblings]
            # The grand total belongs to both sides even with no matching records. Its count is then
            # zero and its sum is NULL. Only a group absent on one side is added or removed.
            return [
                _compared(group, now if path in current.state.groups else None, syncing,
                          before if path in baseline.state.groups else None, rules)
                for group, path, (now, syncing), (before, _) in zip(
                    siblings, paths, current.rows(paths, arrangement, finished=finished),
                    baseline.rows(paths, arrangement, finished=finished))]

        def arranged(found: Iterable[GroupSufficientStats], *, flat: bool = False) -> List[GroupSufficientStats]:
            by_rule = arrangement.arrange(found, flat=flat)
            if sort_by_variance is None:
                return by_rule
            column, metric, descending = sort_by_variance
            differences = [row.diffs.get(column) for row in compared(by_rule, finished=False)]
            keys = [_numeric_sort_key(_variance(found, metric), descending=descending) for found in differences]
            return [group for _, group in sorted(zip(keys, by_rule), key=lambda pair: pair[0])]

        def in_order(above: str) -> List[GroupSufficientStats]:
            if above not in ordered:
                ordered[above] = arranged(below.get(above, ()))
            return ordered[above]

        def rows_below(above: str) -> Dict[str, BaselineComparisonRow]:
            if above not in children:
                children[above] = {row.canonical_path: row for row in compared(in_order(above))}
            return children[above]

        def row_of(path: str) -> BaselineComparisonRow:
            return rows_below(str(groups[path].parent_path))[path]

        def explained(row: BaselineComparisonRow) -> BaselineComparisonRow:
            parts = rows_below(row.canonical_path)
            drivers = _drivers(row, list(parts.values())) if parts else {}
            return replace(row, variance_drivers=drivers) if drivers else row

        shown = arrangement.paths(
            groups, lambda above: [group.canonical_path for group in in_order(above)], arranged)
        if on_screen is not None:
            shown = [path for path in shown if path in current.state.groups]
        elif changed_only:
            shown = [path for path in shown if row_of(path).diff_status != "unchanged"]
        asked = shown[start:stop] if on_screen is None else [
            path for path in on_screen if path in current.state.groups and path != GRAND_TOTAL_CANONICAL_PATH]
        total = [groups[path] for path in (GRAND_TOTAL_CANONICAL_PATH,) if path in groups]
        return BaselineComparisonResult(
            snapshot_descriptor=snapshot_descriptor,
            current_revision=current_revision,
            rows=[explained(row_of(path)) for path in asked],
            paths=shown,
            grand_total=explained(compared(total)[0]) if total else None,
            col_keys=current.col_keys,
            in_order=arrangement.is_known,
        )


def _compared(
    group: GroupSufficientStats, now: Optional[Dict[str, Any]], syncing: FrozenSet[str],
    before: Optional[Dict[str, Any]], rules: Mapping[str, _Rule],
) -> BaselineComparisonRow:
    """The row of a group with its figures ``now`` and ``before``, each None if that side lacks the group."""
    status = "added" if before is None and now is not None else "removed" if now is None and before is not None else "unchanged"
    # A group of today states every figure that is known: one that is missing is still being computed.
    columns = list(before or ()) if status == "removed" else list(now or ())
    diffs = {}
    for column in columns:
        rule = rules.get(column, _Rule())
        diffs[column] = compute_measure_diff(
            (now or {}).get(column), (before or {}).get(column), agg=rule.agg, diff_status=status,
            value_format=rule.value_format)
    if status == "unchanged" and any(found.changed for found in diffs.values()):
        status = "modified"
    total = not group.path_values
    return BaselineComparisonRow(
        canonical_path=group.canonical_path,
        display_path=GRAND_TOTAL_DISPLAY_PATH if total else group.display_path(),
        path_values=group.path_values,
        depth=max(0, len(group.path_values) - 1),
        diff_status=status,
        current_values=now or {},
        baseline_values=before or {},
        diffs=diffs,
        is_grand_total=total,
        syncing=syncing if now is not None else frozenset(),
    )


def _variance(found: Optional[MeasureDiffResult], metric: str) -> Any:
    if found is None:
        return None
    if metric == "pct_delta":
        return found.pct_delta
    return numeric_magnitude(found.delta) if metric == "abs_delta" and found.delta is not None else found.delta


def _drivers(row: BaselineComparisonRow, children: Sequence[BaselineComparisonRow]) -> Dict[str, List[Dict[str, Any]]]:
    """For each figure of ``row``, the three children whose own difference is the largest."""
    drivers: Dict[str, List[Dict[str, Any]]] = {}
    for column, whole in row.diffs.items():
        # A breakdown needs the total and every contribution at the same revision.
        if column in row.syncing or any(column in child.syncing for child in children):
            continue
        found: List[Tuple[Any, BaselineComparisonRow, Any]] = []
        for child in children:
            part = child.diffs.get(column)
            if part is None or not isinstance(part.delta, (int, float, Decimal)):
                continue
            if part.delta != 0:
                found.append((numeric_magnitude(part.delta), child, part.delta))
        found.sort(key=lambda item: item[0], reverse=True)
        known = isinstance(whole.delta, (int, float, Decimal)) and whole.delta != 0
        if found:
            drivers[column] = [
                {
                    "path": child.display_path,
                    "canonicalPath": child.canonical_path,
                    "label": "" if child.path_values[-1] is None else str(child.path_values[-1]),
                    "delta": encode_wire_value(delta),
                    "pctShare": round(float(delta) / float(whole.delta), 4) if known else None,
                    "status": child.diff_status,
                }
                for _, child, delta in found[:3]]
    return drivers
