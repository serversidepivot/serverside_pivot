"""The live views of one adapter: viewers who look at the same rows and measures share one (``live.view``)."""

from __future__ import annotations

from dataclasses import dataclass, replace
import threading
from typing import Any, Dict, Optional, Sequence, Tuple

from ..core.authority.scope import compile_scope_predicate, connections_of
from ..core.postgres import keep_beside
from ..diff.baseline_comparison_service import (
    BaselineComparisonResult,
    BaselineComparisonService,
    fingerprint,
    spec_identity,
)
from ..diff.snapshot_provider import SnapshotDescriptor, SnapshotProvider
from ..live import LiveDecision, LiveTables
from ..live.eligibility import Reason, SourceFacts, decide, view_facts
from ..live.refresh import NotHeld, check_measures
from ..live.rows import Figures, with_sort_keys
from ..live.state import ViewState
from ..live.view import LiveQueryDelta, SharedLiveQuery, Timing, record_rules_of
from ..resource_governor import ResourceGovernor, account_for_principal, get_worker_resource_governor
from ..transport.core_bridge import ViewOrder, view_records
from ..types.pivot_spec import PivotSpec
from .versioned_source_adapter import VersionedSourceAdapter

__all__ = ["LiveQueryDelta", "LiveQueryKey", "ReactiveQueryCoordinator", "SharedLiveQuery"]


_SIZE_UNKNOWN = ("Nobody has this view open. Whether it fits in the memory that a live view may use is known when it "
                 "is opened.")
_ORDER_UNKNOWN = "Each read costs money here. How the database orders texts is asked when the view is opened."


@dataclass(frozen=True)
class LiveQueryKey:
    """What viewers have in common who share a live view. A baseline is not part of it."""

    source_id: str
    live_spec_fingerprint: str
    auth_scope_fingerprint: str
    schema_version: str
    policy_version: str = "v1"


def build_live_spec_fingerprint(spec: PivotSpec) -> str:
    return fingerprint(spec_identity(spec))


class ReactiveQueryCoordinator:
    """Opens, shares and closes the live views of one adapter, and compares them with a baseline."""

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
        self.tables = LiveTables(controller)
        self._lock = threading.RLock()
        self._live_queries: Dict[LiveQueryKey, SharedLiveQuery] = {}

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

    def configure(self, table: str, **settings: Any) -> None:
        """Set how the views of ``table`` are kept up to date (``LivePolicy``)."""
        self.tables.configure(table, **settings)

    def _with_sort_keys(self, spec: PivotSpec) -> PivotSpec:
        """The view that is held for ``spec``: it knows what its rows are sorted by."""
        schema, _ = self._controller.table_schema(spec.table)
        return with_sort_keys(spec, schema)

    def decide(self, spec: PivotSpec, *, row_scope: Any = None) -> LiveDecision:
        """How this view is kept up to date, and why. It reads metadata, never a row."""
        selected, grant = record_rules_of(spec, row_scope)
        schema, _ = self._controller.table_schema(spec.table)
        table = self.tables.of(spec.table)
        source = table.facts().awake()
        view = view_facts(selected, schema, grant, source.comparing)
        if not view.not_held:
            view = replace(view, not_held=self._told_by_the_database(selected, grant, source))
        return decide(table.policy, view, source)

    def _told_by_the_database(self, spec: PivotSpec, grant: Any, source: SourceFacts) -> Tuple[Reason, ...]:
        """Why the server cannot hold a view, as its first read would find out. No row is read here.

        :raises RequestRejected: the database cannot compute what the view shows.
        """
        relation = self._controller.catalog.base_table(spec.table)
        if grant is not None:
            relation = relation.filter(compile_scope_predicate(relation, grant))
        check_measures(view_records(relation, spec), spec)
        if source.texts is not None and not (source.billed or source.texts.by_code_points):
            try:
                with self._source_adapter.committed_state(spec.table) as read:
                    source.texts.of(relation, spec, read)
            except NotHeld as found:
                return (found.reason,)
        return ()

    def explain(self, spec: PivotSpec, *, row_scope: Any = None, administrator: bool = False) -> Dict[str, Any]:
        """The decision for this view in plain data: all of it for the ``administrator`` of the server, and what
        comes from the view itself for the one who looks at it. A view that is open tells its own."""
        spec, table = self._with_sort_keys(spec), self.tables.of(spec.table)
        key = self.make_live_key(spec, row_scope=row_scope)
        with self._lock:
            query = self._live_queries.get(key)
            viewers = query.ref_count if query is not None else 0
        policy, decision = table.policy, self.decide(spec, row_scope=row_scope) if query is None else query.decide()
        freshness = {
            "refresh_interval_ms": round(policy.refresh_interval * 1000),
            "max_staleness_ms": round(policy.max_staleness * 1000),
            **(Timing() if query is None else query.timing()).to_dict(),
        }
        if not administrator:
            return {**decision.for_viewer(), **freshness}
        facts = table.facts()
        return {
            **decision.to_dict(), **freshness,
            "change_token": facts.change_token,
            "configured": policy.configured,
            "notes": [*facts.notes_for(decision.mode), *([_SIZE_UNKNOWN] if query is None else []),
                      *([_ORDER_UNKNOWN] if query is None and facts.billed else [])],
            "administrator": {
                "database": facts.name,
                "viewers": viewers,
                "max_concurrent_reads": policy.concurrent_reads(local=facts.local),
                "max_reads_per_minute": policy.reads_per_minute(local=facts.local),
                "reads_in_the_last_minute": None if query is None else query.gate.last_minute(),
                "last_error": None if query is None else query.last_error,
            },
        }

    def acquire_live_query(
        self,
        spec: PivotSpec,
        *,
        principal: Any = None,
        row_scope: Any = None,
    ) -> SharedLiveQuery:
        """The live view of ``spec`` under a right, ready to be shown. Release it when it is not needed any more.

        :raises ExactLiveUnavailable: ``mode="exact"`` was asked for, and a condition is missing.
        """
        spec, table = self._with_sort_keys(spec), self.tables.of(spec.table)
        live_key = self.make_live_key(spec, row_scope=row_scope)
        with self._lock:
            query = self._live_queries.get(live_key)
            if query is None:
                query = self._live_queries[live_key] = SharedLiveQuery(
                    live_key=live_key,
                    spec=spec,
                    table=table,
                    controller=self._controller,
                    source_adapter=self._source_adapter,
                    comparison_service=self._comparison_service,
                    resource_governor=self._governor,
                    account=account_for_principal(principal),
                    row_scope=row_scope,
                    max_bytes=self._max_incremental_bytes_per_query,
                )
            query.ref_count += 1
            self._keep_connections()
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
                self._keep_connections()

    def _keep_connections(self) -> None:
        """What is opened to read live views stays open as long as somebody looks at one."""
        for connection in connections_of(self._controller):
            keep_beside(connection, self, bool(self._live_queries))

    def active_live_query_count(self) -> int:
        with self._lock:
            return len(self._live_queries)

    def keep_start(
        self, live_query: SharedLiveQuery, known: Optional[str] = None, *, principal: Any = None, row_scope: Any = None,
    ) -> Optional[SnapshotDescriptor]:
        """The start of the view for one viewer, held until ``release_snapshot()``: ``known``, which they had before, or
        else its figures of now. None: the server does not have them all yet.

        :raises ResourceExhaustedError: there is no room for it.
        """
        key, provider = live_query.live_key, self._snapshot_provider
        kept = provider.acquire_start(known, key, principal=principal) if known else None
        if kept is not None:
            return kept
        view = live_query.whole_state()
        return provider.keep_start(
            key, view, table=live_query.spec.table, principal=principal, row_scope=row_scope) if view else None

    def copy_state(
        self, live_query: SharedLiveQuery, snapshot_id: str, *, row_scope: Any = None
    ) -> Tuple[ViewState, SnapshotDescriptor]:
        """The view over a copy of its table, which is read once.

        :raises NotHeld: the copy has more groups than the server holds for a view.
        """
        state, descriptor = self._comparison_service.baseline_state(
            snapshot_id, live_query._effective_spec(), row_scope=row_scope,
            limit=live_query.most_groups(len(live_query.spec.measures or [])))
        live_query.put_in_order(state)
        return state, descriptor

    def compute_comparison_for_live_query(
        self,
        live_query: SharedLiveQuery,
        *,
        baseline_id: str,
        order: ViewOrder = ViewOrder(),
        row_scope: Any = None,
        changed_only: bool = False,
        sort_by_variance: Optional[Tuple[str, str, bool]] = None,
        locked: Optional[Sequence[str]] = None,
        on_screen: Optional[Sequence[str]] = None,
        start: int = 0,
        stop: Optional[int] = None,
    ) -> BaselineComparisonResult:
        """The view as it is now beside the baseline: see ``BaselineComparisonService.compare_states``.

        :raises NotHeld: the baseline has too many groups.
        """
        kept = self._snapshot_provider.start_figures(baseline_id, row_scope=row_scope)
        if kept is not None:
            baseline, descriptor = kept
            live_query.put_in_order(baseline)
        else:
            baseline, descriptor = self.copy_state(live_query, baseline_id, row_scope=row_scope)
        with live_query._lock:
            col_keys = sorted({*live_query.col_keys, *baseline.col_keys})
            return self._comparison_service.compare_states(
                spec=live_query.spec,
                current=live_query.figures(col_keys, baseline=baseline, subtotals=order.has_subtotals),
                baseline=Figures(baseline, col_keys=col_keys, subtotals=order.has_subtotals),
                order=order,
                current_revision=live_query.shown_revision,
                snapshot_descriptor=descriptor,
                changed_only=changed_only,
                sort_by_variance=sort_by_variance,
                locked=locked,
                on_screen=on_screen,
                start=start,
                stop=stop,
            )

    def frozen_figures(
        self, live_query: SharedLiveQuery, snapshot_id: str, *, row_scope: Any = None, subtotals: bool = True,
    ) -> Tuple[Figures, SnapshotDescriptor]:
        """The figures of the view over a copy of its table. It raises ``NotHeld`` as the comparison does."""
        state, descriptor = self.copy_state(live_query, snapshot_id, row_scope=row_scope)
        return Figures(state, subtotals=subtotals), descriptor

    def close(self) -> None:
        with self._lock:
            for query in list(self._live_queries.values()):
                query.close()
            self._live_queries.clear()
            self._keep_connections()
