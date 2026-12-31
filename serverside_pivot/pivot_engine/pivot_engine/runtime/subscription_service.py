"""Runtime capability facade for live streaming subscriptions and baseline diffs.

Keeps `PivotRuntimeService`, `RuntimeRequestRouter`, `RuntimeHttpGateway`, and
Dash callbacks thin by encapsulating all subscription & snapshot lifecycle logic
in one dedicated runtime service module (respecting the one-way dependency
boundaries enforced by `test_runtime_capability_architecture.py`).
"""

from __future__ import annotations

from dataclasses import replace
import keyword
import logging
import re
import threading
from typing import Any, Callable, Container, Dict, List, Mapping, Optional, Sequence, Tuple

from ..answer_limits import last_row
from ..core.authority.scope import ScopeError, connections_of, is_protecting, scoped_execution
from ..core.identity import GRAND_TOTAL_CANONICAL_PATH
from ..core.postgres import ConnectionLostError
from ..core.rejection import RequestRejected
from ..core.sqlite import one_thread
from ..core.transactions import OpenTransactionError
from ..live import ExactLiveUnavailable
from ..resource_governor import ResourceExhaustedError
from ..security_events import principal_subject
from .dataset_authorization import RowScopeAuthorizationError, RuntimeDatasetAuthorizationError
from .models import PivotRequestContext, PivotViewState
from .request_factory import RuntimeRequestFactory
from ..diff.snapshot_provider import (
    SnapshotAuthorizationError,
    SnapshotError,
    SnapshotExpiredError,
)
from ..streaming.exact_measure_engine import HIDDEN_MEASURE_PREFIX
from ..streaming.subscription_broker import (
    PROTOCOL_VERSION_V2,
    RowsOnScreen,
    SubscriptionBroker,
    ViewportWindow,
)
from ..streaming.versioned_source_adapter import (
    VersionedSourceAdapter,
)
from ..transport.request_mapper import TanStackRequestMapper
from ..types.pivot_spec import Measure, PivotSpec
from ..types.tanstack import TanStackRequest


_LOGGER = logging.getLogger(__name__)
_MIN_CADENCE_MS, _MAX_CADENCE_MS = 25, 5000
_MOST_ROWS_ON_SCREEN = 2000
# A name in brackets, or a name that is not a function call.
_FORMULA_NAME_RE = re.compile(r"\[([^\]]+)\]|([A-Za-z_][A-Za-z0-9_]*)(?!\s*\()\b")


def _bracketed(expression: Any, names: Optional[Container[str]] = None) -> str:
    """``expression`` with its bare names (those in ``names``) in brackets, as a live formula reads them."""
    def bracket(match: "re.Match[str]") -> str:
        name = match.group(2)
        bare = name and not keyword.iskeyword(name) and (names is None or name in names)
        return f"[{name}]" if bare else match.group(0)

    return _FORMULA_NAME_RE.sub(bracket, str(expression or ""))


def _with_shown_measures(mapper: TanStackRequestMapper, spec: PivotSpec, columns: Sequence[Dict[str, Any]]) -> PivotSpec:
    """``spec`` with everything that the table shows of ``columns`` among its measures, in their order.

    The core computes the aggregations and the formulas over them, and the adapter the formulas over displayed
    columns after it. A live view maintains them all together.
    """
    aggregated = {measure.alias: measure for measure in spec.measures}
    formulas = {formula["id"]: formula["expr"] for formula in spec.formulas or ()}
    displayed: Dict[str, str] = {}
    for column in columns:
        if mapper._is_column_formula_column(column):
            for name in (column["id"], mapper._formula_reference_key(column)):
                displayed[str(name).lower()] = column["id"]
    measures: List[Measure] = []
    for column in columns:
        name = column.get("id")
        if name in formulas:
            measures.append(Measure(None, "formula", name, expression=_bracketed(formulas[name])))
        elif mapper._is_column_formula_column(column):
            expression = mapper._canonicalize_formula_expression(column.get("formulaExpr"), displayed)
            measures.append(Measure(None, "formula", name, expression=_bracketed(expression, displayed.values()),
                                    formula_scope="columns"))
        elif name in aggregated:
            percent = str(column.get("format") or "").strip().lower() == "percent"
            measures.append(replace(aggregated[name], filter_condition=column.get("filterCondition"),
                                    ratio_format="percentage" if percent else "decimal"))
    spec.measures, spec.formulas = measures, None
    return spec


def _table_request(table: str, view: PivotViewState) -> TanStackRequest:
    """What the table is asked for the same view."""
    return RuntimeRequestFactory.build_request(view, PivotRequestContext(table=table))


def build_pivot_spec_from_subscription_state(table: str, state: Mapping[str, Any]) -> PivotSpec:
    """The specification of a live view: the one that the table reads for the same state of the interface."""
    configs = [
        {**cfg, "alias": cfg.get("alias") or cfg.get("id"),
         "agg": cfg.get("agg") or ("formula" if cfg.get("formula") else "sum")}
        for cfg in state.get("valConfigs") or () if isinstance(cfg, Mapping)
    ]
    view = PivotViewState.from_snapshot({**state, "valConfigs": configs})
    request = _table_request(table, view)
    for column in request.columns:
        if column.get("_isImplicitFormulaRef"):  # computed for a formula, never shown
            column["id"] = f"{HIDDEN_MEASURE_PREFIX}{column['aggregationField']}"
    mapper = TanStackRequestMapper()
    spec = replace(mapper.convert_tanstack_request_to_pivot_spec(request), own_rows=view.own_rows)
    return _with_shown_measures(mapper, spec, request.columns)


def subscription_failure(exc: BaseException) -> Optional[Tuple[int, Dict[str, Any]]]:
    """The HTTP status and the answer that tell a viewer why a live command failed; None for an unexpected error."""
    if isinstance(exc, ScopeError):  # the reason stays on the server
        exc = RowScopeAuthorizationError()
    if isinstance(exc, (RuntimeDatasetAuthorizationError, SnapshotAuthorizationError)):
        return 403, {"type": "AUTH_REVOKED", "code": "authorization_denied", "message": str(exc)}
    failure = {"type": "ERROR", "code": getattr(exc, "code", None), "message": str(exc)}
    if isinstance(exc, ExactLiveUnavailable):
        _LOGGER.warning("A live view was refused. %s", exc)
        return 409, {**failure, "message": exc.for_viewer()}
    if isinstance(exc, SnapshotExpiredError):
        return 410, failure
    if isinstance(exc, ResourceExhaustedError):
        return 503, {**failure, "message": "The server has no memory left for a copy of this table. "
                                           "Pause the live updates instead, or filter the table."}
    if isinstance(exc, (ConnectionLostError, OpenTransactionError)):
        _LOGGER.warning("A live view could not be read. %s", exc)
        return 503, {**failure, "code": "backend_unavailable", "message": "The database cannot be read now."}
    if isinstance(exc, (SnapshotError, RequestRejected)):
        return 422, failure
    if isinstance(exc, ValueError):
        return 422, {**failure, "code": "invalid_subscription_request"}
    return None


def stream_cadence_ms(payload: Mapping[str, Any], default: int = 100) -> int:
    """The least time between two frames of an event stream, from ``cadenceMs`` or the older ``intervalMs``."""
    for name in ("cadenceMs", "intervalMs"):
        try:
            requested = float(payload.get(name) or 0)
        except (TypeError, ValueError):
            continue
        if requested > 0:  # not for NaN
            return int(max(_MIN_CADENCE_MS, min(_MAX_CADENCE_MS, requested)))
    return default


def _rows_on_screen(payload: Mapping[str, Any], *, counts_total: bool) -> Optional[RowsOnScreen]:
    """The rows that a screen has from the table, if it tells them. The grand total is none of them; ``counts_total``:
    the table counts it as one."""
    keys = payload.get("rowKeys")
    if keys is None:
        return None
    if not isinstance(keys, (list, tuple)) or len(keys) > _MOST_ROWS_ON_SCREEN or not all(
            isinstance(key, str) for key in keys):
        raise ValueError(f"rowKeys has to be a list of up to {_MOST_ROWS_ON_SCREEN} row keys.")
    numbers = {name: payload.get(name) for name in ("rowCount", "rowsRevision")}
    for name, number in numbers.items():
        if number is not None and (isinstance(number, bool) or not isinstance(number, int) or number < 0):
            raise ValueError(f"{name} has to be a whole number.")
    count = numbers["rowCount"]
    return RowsOnScreen(
        tuple(key for key in keys if key != GRAND_TOTAL_CANONICAL_PATH),
        None if count is None else max(0, count - counts_total), numbers["rowsRevision"],
        payload.get("rowsTogether") is True)


def build_viewport_window_from_payload(
    payload: Mapping[str, Any],
    state: Mapping[str, Any],
) -> ViewportWindow:
    start_row = int(payload.get("start", payload.get("startRow", 0)) or 0)
    end_row = int(payload.get("end", payload.get("endRow", start_row + 47)) or (start_row + 47))
    col_start = payload.get("colStart", payload.get("col_start"))
    col_end = payload.get("colEnd", payload.get("col_end"))
    raw_expanded = state.get("expanded", payload.get("expanded"))
    expanded_paths: Optional[Tuple[str, ...]] = ()
    collapsed_paths: Tuple[str, ...] = ()
    if raw_expanded is True:
        expanded_paths = None  # expand all
    elif isinstance(raw_expanded, Mapping):
        if bool(raw_expanded.get("__ALL__")):
            expanded_paths = None
            collapsed_paths = tuple(str(k) for k, v in raw_expanded.items() if v is False and k != "__ALL__")
        else:
            expanded_paths = tuple(str(k) for k, v in raw_expanded.items() if v and k != "__ALL__")
    elif isinstance(raw_expanded, (list, tuple)):
        flat_items = [str(x) for x in raw_expanded]
        if "__ALL__" in flat_items or "['__ALL__']" in flat_items:
            expanded_paths = None
        else:
            expanded_paths = tuple(flat_items)

    sorting = tuple(dict(s) for s in (state.get("sorting") or []) if isinstance(s, Mapping))
    sort_mode = str(payload.get("sortMode") or ("in_place" if payload.get("lockSortOnStream", True) else "live_sort")).strip().lower()
    if sort_mode not in {"in_place", "live_sort"}:
        sort_mode = "in_place"

    changed_only = bool(payload.get("changedOnly", False))
    sort_by_var = None
    raw_var_sort = payload.get("sortByVariance")
    if isinstance(raw_var_sort, Mapping) and raw_var_sort.get("columnId"):
        sort_by_var = (
            str(raw_var_sort["columnId"]),
            str(raw_var_sort.get("metric") or "delta"),
            bool(raw_var_sort.get("desc", True)),
        )

    request = _table_request("", PivotViewState.from_snapshot(
        {**state, "valConfigs": [], "layoutMode": payload.get("layoutMode")}))
    return ViewportWindow(
        start_row=max(0, start_row),
        end_row=last_row(max(0, start_row), max(max(0, start_row), end_row)),
        col_start=int(col_start) if col_start is not None else None,
        col_end=int(col_end) if col_end is not None else None,
        expanded_paths=expanded_paths,
        collapsed_paths=collapsed_paths,
        subtotals=request.subtotal_position,
        on_screen=_rows_on_screen(payload, counts_total=bool(request.totals)),
        sort_specs=sorting,
        sort_mode=sort_mode,
        changed_only=changed_only,
        sort_by_variance=sort_by_var,
    )


class RuntimeSubscriptionService:
    """Host-neutral orchestrator for subscription & baseline requests."""

    def __init__(
        self,
        adapter_getter: Callable[[], Any],
        *,
        authorizer: Optional[Callable[[Any, str], Any]] = None,
    ) -> None:
        self._adapter_getter = adapter_getter
        self._authorizer = authorizer
        self._lock = threading.Lock()
        self._stack: Dict[str, Any] = {}

    def _ensure_stack(self) -> Dict[str, Any]:
        """The parts that serve the live views of the adapter. The broker is one of this service, which asks the host
        whether a viewer still has their right."""
        shared = self._adapter_getter().get_streaming_stack()
        with self._lock:
            if self._stack.get("coordinator") is not shared["coordinator"]:
                if self._stack:  # the host has another adapter now
                    self._stack["broker"].close()
                self._stack = {**shared, "broker": SubscriptionBroker(
                    source_adapter=shared["source_adapter"],
                    snapshot_provider=shared["snapshot_provider"],
                    coordinator=shared["coordinator"],
                    authorizer=self._authorizer,
                )}
            return self._stack

    @property
    def broker(self) -> SubscriptionBroker:
        return self._ensure_stack()["broker"]

    @property
    def source_adapter(self) -> VersionedSourceAdapter:
        return self._ensure_stack()["source_adapter"]

    @property
    def one_thread(self) -> bool:
        """Whether its commands have to run in the thread of the host: one of its databases works in no other one."""
        return any(map(one_thread, connections_of(self._adapter_getter())))

    # Actions that address an existing subscription by id (REQ-LIVE-SEC-001).
    _SUBSCRIPTION_ID_ACTIONS = frozenset({
        "poll", "sync", "stream_sync", "ack", "modify_viewport", "set_baseline",
        "update_options", "pause", "resume", "unfreeze", "set_pause_mode",
        "freeze", "unsubscribe", "set_cadence",
    })

    def _require_owner(self, broker: Any, sub_id: str, principal: Any, row_scope: Any) -> None:
        """Only the principal + grant that created a subscription may drive it."""
        sub = broker.get_subscription(sub_id) if sub_id else None
        if sub is None:
            return  # the broker reports unknown/expired ids itself
        same_principal = principal_subject(sub.principal) == principal_subject(principal)
        same_scope = (getattr(sub.row_scope, "scope_fingerprint", None) or "global") == (
            getattr(row_scope, "scope_fingerprint", None) or "global"
        )
        if not (same_principal and same_scope):
            raise RuntimeDatasetAuthorizationError("Subscription is not owned by this principal.")

    def handle_command(
        self,
        *,
        table: str,
        action: str,
        payload: Mapping[str, Any],
        state: Mapping[str, Any],
        principal: Any = None,
        row_scope: Any = None,
    ) -> Dict[str, Any]:
        """Dispatch a command with ownership checks and the grant bound to dataset access."""
        act = str(action or "").strip().lower()
        if act in self._SUBSCRIPTION_ID_ACTIONS:
            self._require_owner(self.broker, str(payload.get("subscriptionId") or ""), principal, row_scope)
        connections = connections_of(self._adapter_getter()) if is_protecting(row_scope) else ()
        with scoped_execution(row_scope, connections=connections):
            return self._dispatch_command(
                table=table, action=act, payload=payload, state=state,
                principal=principal, row_scope=row_scope,
            )

    def _dispatch_command(
        self,
        *,
        table: str,
        action: str,
        payload: Mapping[str, Any],
        state: Mapping[str, Any],
        principal: Any = None,
        row_scope: Any = None,
    ) -> Dict[str, Any]:
        """Dispatch a subscription or baseline command and return a JSON-safe payload."""
        stack = self._ensure_stack()
        snapshot_provider, coordinator, broker = stack["snapshot_provider"], stack["coordinator"], stack["broker"]
        act = str(action or "").strip().lower()

        if act == "subscribe":
            spec = build_pivot_spec_from_subscription_state(table, state)
            viewport = build_viewport_window_from_payload(payload, state)
            baseline_id = payload.get("baselineId") or payload.get("snapshotId")
            start = payload.get("startBaseline")
            _, snapshot_frame = broker.subscribe(
                spec=spec,
                viewport=viewport,
                principal=principal,
                row_scope=row_scope,
                baseline_id=str(baseline_id) if baseline_id else None,
                start=start if isinstance(start, str) else bool(start),
            )
            return snapshot_frame

        if act in {"poll", "sync", "stream_sync"}:
            sub_id = str(payload.get("subscriptionId") or "")
            ack_seq = payload.get("ackSeq", payload.get("lastAckSeq"))
            client_epoch = payload.get("serverEpochId")
            return broker.poll_updates(
                sub_id,
                ack_seq=int(ack_seq) if ack_seq is not None else None,
                client_server_epoch_id=str(client_epoch) if client_epoch else None,
            )

        if act == "ack":
            sub_id = str(payload.get("subscriptionId") or "")
            ack_seq = int(payload.get("ackSeq", payload.get("seq", 0)) or 0)
            ok = broker.acknowledge(sub_id, ack_seq)
            return {"type": "ACK", "protocolVersion": PROTOCOL_VERSION_V2, "subscriptionId": sub_id, "ackSeq": ack_seq, "ok": ok}

        if act == "set_cadence":
            sub_id = str(payload.get("subscriptionId") or "")
            cadence_ms = stream_cadence_ms(payload)
            ok = broker.set_cadence(sub_id, cadence_ms / 1000.0)
            return {"type": "ACK", "protocolVersion": PROTOCOL_VERSION_V2, "subscriptionId": sub_id, "cadenceMs": cadence_ms, "ok": ok}

        if act in {"modify_viewport", "set_baseline", "update_options"}:
            sub_id = str(payload.get("subscriptionId") or "")
            viewport = build_viewport_window_from_payload(payload, state)
            update_baseline = "baselineId" in payload or "snapshotId" in payload or act == "set_baseline"
            baseline_id = payload.get("baselineId", payload.get("snapshotId"))
            return broker.modify_viewport(
                sub_id,
                viewport,
                baseline_id=str(baseline_id) if baseline_id else None,
                update_baseline=update_baseline,
            )

        if act in {"pause", "resume", "unfreeze", "set_pause_mode", "freeze"}:
            sub_id = str(payload.get("subscriptionId") or "")
            if act in {"resume", "unfreeze"}:
                mode = "active"
            elif act == "freeze":
                mode = "freeze_snapshot"
            elif act == "pause":
                mode = str(payload.get("pauseMode") or "pause_live")
            else:
                mode = str(payload.get("pauseMode") or payload.get("mode") or "active")
            ttl = payload.get("ttlSeconds")
            return broker.set_pause_mode(
                sub_id,
                mode,
                ttl_seconds=float(ttl) if ttl is not None else None,
            )

        if act == "unsubscribe":
            sub_id = str(payload.get("subscriptionId") or "")
            closed = broker.unsubscribe(sub_id)
            return {"type": "UNSUBSCRIBED", "protocolVersion": PROTOCOL_VERSION_V2, "subscriptionId": sub_id, "closed": closed}

        if act in {"capture_baseline", "capture_snapshot"}:
            if payload.get("externalTable") or payload.get("timeTravelToken"):
                # The viewer's right is on ``table``. Only the application may name another one.
                raise ValueError("A baseline from another table or version is captured by server code: keep the "
                                 "earlier rows in a table and call capture_baseline(..., external_table=...).")
            kind = "freeze_snapshot" if payload.get("kind") == "freeze_snapshot" else "baseline"
            ttl = payload.get("ttlSeconds")
            desc = snapshot_provider.capture_snapshot(
                table,
                principal=principal,
                row_scope=row_scope,
                label=payload.get("label"),
                kind=kind,
                ttl_seconds=float(ttl) if ttl is not None else None,
            )
            return {"type": "BASELINE_CAPTURED", "protocolVersion": PROTOCOL_VERSION_V2, "snapshot": desc.to_wire_dict()}

        if act in {"delete_baseline", "clear_baseline"}:
            snap_id = str(payload.get("baselineId") or payload.get("snapshotId") or "")
            deleted = bool(snap_id) and snapshot_provider.delete_snapshot(
                snap_id, table=table, principal=principal, row_scope=row_scope)
            return {"type": "BASELINE_DELETED", "protocolVersion": PROTOCOL_VERSION_V2, "snapshotId": snap_id, "deleted": deleted}

        if act == "list_baselines":
            snaps = snapshot_provider.list_snapshots(table=table, row_scope=row_scope, kind="baseline")
            return {
                "type": "BASELINE_LIST",
                "protocolVersion": PROTOCOL_VERSION_V2,
                "table": table,
                "snapshots": [s.to_wire_dict() for s in snaps],
            }

        if act == "explain":
            return {
                "type": "EXPLANATION",
                "protocolVersion": PROTOCOL_VERSION_V2,
                "table": table,
                **coordinator.explain(build_pivot_spec_from_subscription_state(table, state), row_scope=row_scope),
            }

        raise ValueError(f"Unsupported subscription action: '{action}'.")

    def close(self) -> None:
        """End its viewers. The live views and the baselines belong to the adapter."""
        with self._lock:
            if self._stack:
                self._stack["broker"].close()
