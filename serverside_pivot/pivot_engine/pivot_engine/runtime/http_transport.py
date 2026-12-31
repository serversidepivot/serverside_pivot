"""Fast, host-neutral HTTP transport for Pivot Runtime Protocol V1.

This module deliberately knows nothing about Dash or Streamlit.  It validates
the one canonical V1 envelope, binds a server-authenticated principal, lets
the runtime lifecycle cancel superseded viewport work, and externalizes large
payloads so UI state is never used as a data channel.
"""

import inspect
import hashlib
import json
import os
import threading
import time
from dataclasses import replace
from decimal import Decimal
from typing import Any, Callable, Dict, Iterable, List, Optional, Tuple

from ..core.authority.scope import ScopeError
from ..core.rejection import RequestRejected
from ..types.tanstack import TanStackOperation, TanStackRequest
from ..security import MutationAuthorizationError
from ..security_events import log_authorization_denied, principal_subject
from ..resource_governor import ResourceExhaustedError, ResourceGovernor, ResourceKind, account_for_principal, current_workload_account
from .lifecycle import RuntimeRequestLifecycle
from .contracts import (
    RUNTIME_SCHEMA_VERSION,
    RuntimeContractError,
    build_runtime_response,
    build_resource_exhausted_response,
    build_export_job_response,
    validate_runtime_request_v1,
    validate_runtime_response_v1,
)
from .models import (
    PivotRequestContext,
    PivotServiceResponse,
    PivotViewState,
    safe_int,
)
from .mutation_authorization import RuntimeMutationAuthorizer
from .dataset_authorization import (
    RowScopeAuthorizationError,
    RuntimeDatasetAuthorizationError,
    RuntimeDatasetAuthorizer,
)
from .payload_store import RuntimePayloadStore, no_figure, runtime_payload_store_from_env
from .distributed import RedisRuntimeState, DistributedRuntimeUnavailable, distributed_runtime_from_env
from .distributed import export_job_store_for_runtime
from .export_jobs import EXPORT_JOB_LIMIT_CODES, ExportJobSnapshot
from .export_job_runner import ExportJobRunner
from .request_factory import RuntimeRequestFactory
from .router import DistributedEditingUnavailable


_COMMAND_TRIGGER_PROPS = {
    "data": "runtime.viewport",
    "filter_options": "runtime.filterRequest",
    "chart": "runtime.chartRequest",
    "detail": "runtime.detailRequest",
    "drill": "runtime.drillThrough",
    "update": "runtime.cellUpdates",
    "transaction": "runtime.transaction",
    "export": "runtime.export",
}


def _object(value: Any) -> Dict[str, Any]:
    return dict(value) if isinstance(value, dict) else {}


def _list(value: Any) -> list:
    return list(value) if isinstance(value, list) else []


def _inline_limit_bytes() -> int:
    try:
        value = int(os.getenv("PIVOT_RUNTIME_HTTP_INLINE_BYTES", "262144"))
    except (TypeError, ValueError):
        value = 262144
    return max(0, value)


def _json_safe(value: Any) -> Any:
    """Return a JSON-native copy before schema validation or HTTP encoding. A figure that JSON cannot write is null."""
    return json.loads(json.dumps(value, default=str, separators=(",", ":")), parse_constant=no_figure)


def _number(value: Decimal) -> Optional[float]:
    return float(value) if value.is_finite() else None


def _numeric_rows(rows: Optional[Iterable[Any]], label_fields: Iterable[str] = ()) -> List[Any]:
    """Send decimal measures as JSON numbers, so that formats and charts apply to them.

    A decimal group label stays exact text: it is the text of the row's path.
    """
    labels = set(label_fields)
    return [
        {
            key: (str(value) if key in labels else _number(value)) if isinstance(value, Decimal) else value
            for key, value in row.items()
        }
        if isinstance(row, dict) and any(isinstance(value, Decimal) for value in row.values())
        else row
        for row in rows or []
    ]


class RuntimeHttpGateway:
    """Map authenticated V1 envelopes onto :class:`PivotRuntimeService`.

    The browser can provide a client instance for local request ordering, but
    the session namespace and RLS constraints always come from ``principal``.
    """

    def __init__(
        self,
        runtime_service_getter: Callable[[], Any],
        *,
        payload_store: Optional[RuntimePayloadStore] = None,
        payload_url_prefix: str = "/v1/runtime/payload",
        inline_payload_bytes: Optional[int] = None,
        mutation_authorizer: Optional[RuntimeMutationAuthorizer] = None,
        dataset_authorizer: Optional[RuntimeDatasetAuthorizer] = None,
        distributed_runtime: Optional[RedisRuntimeState] = None,
        export_payload_metadata: Optional[Dict[str, Any]] = None,
    ) -> None:
        self._runtime_service_getter = runtime_service_getter
        self._resource_lock = threading.RLock()
        self._closed = False
        self._export_payload_metadata = dict(export_payload_metadata or {})
        self.distributed_runtime = distributed_runtime or distributed_runtime_from_env()
        self._payload_store = payload_store
        self._fallback_lifecycle: Optional[RuntimeRequestLifecycle] = None
        self._export_job_store = None
        self._export_job_runner = None
        self._subscription_service = None
        self.payload_url_prefix = payload_url_prefix.rstrip("/")
        self.inline_payload_bytes = (
            _inline_limit_bytes()
            if inline_payload_bytes is None
            else max(0, int(inline_payload_bytes))
        )
        # No policy is intentionally equivalent to a read-only HTTP runtime.
        # Applications must opt in to edits with a server-owned table policy.
        self.mutation_authorizer = mutation_authorizer or RuntimeMutationAuthorizer()
        # Table access is independent of row predicates and mutation grants.
        # An omitted dataset policy is intentionally deny-by-default.
        self.dataset_authorizer = dataset_authorizer or RuntimeDatasetAuthorizer()

    def _lifecycle(self) -> RuntimeRequestLifecycle:
        service = self._runtime_service_getter()
        lifecycle = getattr(service, "_lifecycle", None)
        if lifecycle is not None:
            return lifecycle
        # Compatibility with hosts providing their own service implementation:
        # retain one gateway lifecycle, never create a per-request governor.
        with self._resource_lock:
            if self._fallback_lifecycle is None:
                governor = getattr(service, "resource_governor", None)
                self._fallback_lifecycle = RuntimeRequestLifecycle(resource_governor=governor)
            return self._fallback_lifecycle

    @property
    def resource_governor(self) -> ResourceGovernor:
        return self._lifecycle().resource_governor

    @property
    def payload_store(self) -> RuntimePayloadStore:
        with self._resource_lock:
            if self._payload_store is None:
                self._payload_store = runtime_payload_store_from_env(
                    runtime_state=self.distributed_runtime,
                    governor=self.resource_governor,
                )
            if self._payload_store.governor is not self.resource_governor:
                raise ValueError("Runtime payload store must use its worker governor")
            return self._payload_store

    @property
    def export_job_store(self):
        with self._resource_lock:
            if self._export_job_store is None:
                self._export_job_store = export_job_store_for_runtime(self.distributed_runtime)
            return self._export_job_store

    @property
    def export_job_runner(self):
        with self._resource_lock:
            if self._closed:
                raise RuntimeError("Runtime export gateway is closed.")
            if self._export_job_runner is None:
                self._export_job_runner = ExportJobRunner(
                    self._runtime_service_getter(), self.export_job_store, self.payload_store,
                    payload_metadata=self._export_payload_metadata,
                )
            return self._export_job_runner

    @property
    def subscription_service(self):
        with self._resource_lock:
            if self._subscription_service is None:
                from .subscription_service import RuntimeSubscriptionService

                def _adapter_getter():
                    service = self._runtime_service_getter()
                    return service._adapter_getter()

                def _authorize_read(principal, table_name):
                    return self.dataset_authorizer.authorize(
                        principal=principal,
                        table=table_name,
                        operation="read",
                    )

                self._subscription_service = RuntimeSubscriptionService(
                    _adapter_getter,
                    authorizer=_authorize_read,
                )
            return self._subscription_service

    def close(self) -> None:
        with self._resource_lock:
            self._closed = True
            if self._export_job_runner is not None:
                self._export_job_runner.close()
            if self._subscription_service is not None:
                self._subscription_service.close()

    def _export_job_response(self, request, snapshot):
        if snapshot.phase == "failed" and snapshot.error_code:
            # Same envelope as the synchronous export limit (status "error", payload.limitCode).
            # Other reasons use payload.code: clients read every limitCode as a size limit.
            key = "limitCode" if snapshot.error_code in EXPORT_JOB_LIMIT_CODES else "code"
            return validate_runtime_response_v1(build_runtime_response(
                kind="export", request_id=request.get("requestId"), status="error",
                payload={key: snapshot.error_code},
            ))
        response = build_export_job_response(snapshot, request_id=request.get("requestId"))
        payload = response["payload"]
        reference = payload.get("payloadRef")
        if isinstance(reference, dict) and reference.get("id"):
            reference["url"] = f'{self.payload_url_prefix}/{reference["id"]}'
        return validate_runtime_response_v1(response)

    def _missing_export_job(self, request, *, principal, table):
        log_authorization_denied(
            principal=principal, table=table, operation="export", reason="job_not_found",
        )
        return validate_runtime_response_v1(build_runtime_response(
            kind="export", request_id=request.get("requestId"), status="error",
            payload={"code": "export_job_not_found"},
        ))

    def _process_export_job(self, request, context, state):
        payload = _object(request.get("payload"))
        action = payload.get("action")
        store = self.export_job_store
        subject = principal_subject(context.principal)
        account = context.accounting_account.tenant_id or "system"
        if action == "start":
            # A replay of the same V1 Start is the same logical job, even if
            # its first HTTP acknowledgement was lost. Identity comes from
            # the authenticated server context, never a client-supplied job ID,
            # and a file holds the rows of one right.
            right = getattr(context.row_scope, "scope_fingerprint", None)
            identity = json.dumps([subject, account, context.table, right, request["requestId"]],
                                  ensure_ascii=False, separators=(",", ":")).encode("utf-8")
            job_id = hashlib.blake2b(identity, digest_size=16).hexdigest()
            snapshot = store.create(ExportJobSnapshot(job_id, subject, account, context.table))
            try:
                self.export_job_runner.start(snapshot, context, state)
            except BaseException:
                store.request_cancel(snapshot.job_id)
                raise
            current = store.get(snapshot.job_id, subject, context.table, accounting_account_id=account)
            return self._export_job_response(request, current or snapshot)
        job_id = payload.get("jobId")
        snapshot = store.get(job_id, subject, context.table, accounting_account_id=account)
        if snapshot is None:
            return self._missing_export_job(request, principal=context.principal, table=context.table)
        if action == "cancel":
            snapshot = store.request_cancel(
                job_id, subject=subject, table=context.table, accounting_account_id=account,
            )
            if snapshot is None:
                return self._missing_export_job(request, principal=context.principal, table=context.table)
            if self._export_job_runner is not None:
                self._export_job_runner.signal_cancel(job_id)
        return self._export_job_response(request, snapshot)

    def _state_from_request(
        self,
        request: Dict[str, Any],
        *,
        principal: Any,
        row_scope: Any,
    ) -> PivotViewState:
        snapshot = _object(request.get("state"))
        payload = _object(request.get("payload"))
        override = payload.get("state_override") or payload.get("stateOverride")
        if isinstance(override, dict):
            # Shared frontend commands attach the current UI snapshot here.
            # Dataset row scope is applied below, after the override, so a
            # browser cannot replace server-owned security filters.
            snapshot = {**snapshot, **override}
        filters = _object(snapshot.get("filters"))

        # Bind only policy-declared row claims before a request reaches the
        # adapter cache. A principal attribute alone is not an authorization
        # policy, and a claims-scoped table cannot reach this point without a
        # complete server-derived row scope.
        filters = row_scope.apply_to_filters(filters)

        kind = str(request["kind"])
        updates = _list(payload.get("updates") or payload.get("cellUpdates"))
        layout_mode = payload.get("layoutMode") or payload.get("layout_mode")
        return PivotViewState.from_snapshot(
            {**snapshot, "layoutMode": layout_mode or snapshot.get("layoutMode")},
            filters=filters,
            cell_update=(
                _object(payload.get("update"))
                if kind == "update" and isinstance(payload.get("update"), dict)
                else (payload if kind == "update" and payload.get("rowId") is not None else None)
            ),
            cell_updates=[item for item in updates if isinstance(item, dict)],
            transaction_request=payload if kind == "transaction" else None,
            drill_through=payload if kind == "drill" else None,
            detail_request=payload if kind == "detail" else None,
            export_request=payload if kind == "export" else {},
            viewport=payload,
            chart_request=payload if kind == "chart" else {},
        )

    def _context_from_request(
        self,
        request: Dict[str, Any],
        *,
        principal: Any,
    ) -> PivotRequestContext:
        table = str(request.get("table") or "").strip()
        if not table:
            raise RuntimeContractError("Runtime request requires table.")
        payload = {
            **_object(request.get("payload")),
            "requestId": request.get("requestId"),
            "clientInstance": request.get("clientInstance") or "default",
            "stateEpoch": request.get("stateEpoch", 0),
            "windowSeq": request.get("windowSeq", 0),
            "abortGeneration": request.get("abortGeneration", 0),
            "cacheKey": request.get("cacheKey"),
        }
        context = PivotRequestContext.from_frontend(
            table=table,
            trigger_prop=_COMMAND_TRIGGER_PROPS[str(request["kind"])],
            viewport=payload,
        )
        if request["kind"] == "data" and payload.get("intent") == "analysis":
            # An independently awaited read does not replace the grid viewport.
            context = replace(context, intent="analysis")
        return replace(
            context,
            # Do not trust the browser-provided session namespace.
            session_id=f"principal:{principal_subject(principal)}",
            client_instance=str(request.get("clientInstance") or "default"),
            principal=principal,
            accounting_account=account_for_principal(principal),
        )

    async def _process_filter_options(
        self,
        service: Any,
        state: PivotViewState,
        context: PivotRequestContext,
        payload: Dict[str, Any],
    ) -> PivotServiceResponse:
        column_id = payload.get("columnId") or payload.get("column_id")
        if not column_id:
            return PivotServiceResponse(
                status="error", message="Missing filter request column."
            )
        limit = min(max(safe_int(payload.get("limit"), 250), 1), 500)
        offset = max(safe_int(payload.get("offset"), 0), 0)
        request = TanStackRequest(
            operation=TanStackOperation.GET_UNIQUE_VALUES,
            table=context.table,
            columns=RuntimeRequestFactory.build_columns(
                state.row_fields, state.col_fields, state.val_configs
            ),
            filters=state.filters,
            custom_dimensions=state.custom_dimensions,
            measure_axis=state.measure_axis or None,
            sorting=[],
            grouping=state.row_fields,
            aggregations=[],
            pagination={
                "pageIndex": offset // limit,
                "pageSize": limit,
                "offset": offset,
                "search": str(payload.get("search") or ""),
            },
            global_filter=str(column_id),
        )
        adapter = service._adapter_getter()
        lifecycle = self._lifecycle()
        response = await lifecycle.run_backend_operation(
            context, "filter_options",
            lambda: adapter.handle_request(
                request, user=context.principal, row_scope=context.row_scope,
            ),
            resource_kind=ResourceKind.QUERY,
            reservation_bytes=lifecycle.reservation_bytes(ResourceKind.QUERY),
        )
        pagination = _object(getattr(response, "pagination", None))
        values = [row.get("value") for row in (getattr(response, "data", None) or []) if isinstance(row, dict)]
        return PivotServiceResponse(
            status="filter_options",
            filter_options={
                "columnId": str(column_id),
                "options": values,
                "search": str(payload.get("search") or ""),
                "offset": offset,
                "limit": limit,
                "total": safe_int(pagination.get("totalRows"), len(values)),
                "hasMore": bool(pagination.get("hasMore", False)),
            },
        )

    def may_receive(self, item: Any, principal: Any) -> bool:
        """Whether a stored payload was made for ``principal``, who still has the right that its rows were read under."""
        made = item.metadata if isinstance(item.metadata, dict) else {}
        account = made.get("accountingAccountId")
        if (made.get("subject") != principal_subject(principal)
                or account not in (None, account_for_principal(principal).tenant_id or "system")):
            return False
        if made.get("table") is None:
            return True
        try:
            grant = self.dataset_authorizer.authorize(
                principal=principal, table=made["table"], operation=made.get("operation", "read"),
            )
        except RuntimeDatasetAuthorizationError:
            return False
        return made.get("right") == getattr(grant, "right", None)

    def _externalize_payload(
        self,
        payload: Dict[str, Any],
        *,
        context: PivotRequestContext,
        request_id: Optional[str],
    ) -> Dict[str, Any]:
        serialized = self.payload_store.serialize_json(payload)
        if not self.inline_payload_bytes or len(serialized) <= self.inline_payload_bytes:
            return payload
        reference = self.payload_store.put_json(
            payload,
            serialized_body=serialized,
            compress=True,
            url_prefix=self.payload_url_prefix,
            metadata={
                "requestId": request_id,
                "clientInstance": context.client_instance,
                "stateEpoch": context.state_epoch,
                "subject": principal_subject(context.principal),
                "table": context.table,
                "right": getattr(context.row_scope, "right", None),
                "dataVersion": context.window_seq,
            },
        )
        return {"payloadRef": reference}

    def _externalize_export_payload(
        self,
        payload: Dict[str, Any],
        *,
        context: PivotRequestContext,
        request_id: Optional[str],
    ) -> Dict[str, Any]:
        """Turn a server-local export file into an authenticated browser URL.

        Runtime exports are written to a temporary file so large XLSX files do
        not enter a JSON envelope.  Unlike Dash's callback adapter, the HTTP
        gateway previously exposed that local path directly, which leaves
        React and Streamlit with nothing the browser can download.
        """
        if not isinstance(payload, dict):
            return {}

        metadata = {
            "requestId": request_id,
            "clientInstance": context.client_instance,
            "stateEpoch": context.state_epoch,
            "windowSeq": context.window_seq,
            "subject": principal_subject(context.principal),
            "table": context.table,
            "operation": "export",
            "right": getattr(context.row_scope, "right", None),
            "filename": payload.get("filename"),
            "exportFormat": payload.get("format"),
            "rowCount": payload.get("rows"),
            "partId": payload.get("partId"),
        }
        content_type = str(payload.get("contentType") or "application/octet-stream")
        content_path = payload.get("contentPath") or payload.get("content_path")
        if isinstance(content_path, str) and content_path:
            reference = self.payload_store.put_file(
                content_path,
                content_type=content_type,
                metadata=metadata,
                url_prefix=self.payload_url_prefix,
            )
        else:
            content = payload.get("content")
            if not isinstance(content, (bytes, bytearray)):
                return {
                    key: value
                    for key, value in payload.items()
                    if key not in {"content", "contentPath", "content_path"}
                }
            reference = self.payload_store.put_bytes(
                bytes(content),
                content_type=content_type,
                metadata=metadata,
                url_prefix=self.payload_url_prefix,
            )

        return {
            "payloadRef": reference,
            "payloadInline": False,
            "format": payload.get("format"),
            "filename": payload.get("filename"),
            "rows": payload.get("rows"),
            "columns": payload.get("columns"),
            "partId": payload.get("partId"),
        }

    def _response_from_service(
        self,
        result: PivotServiceResponse,
        *,
        request: Dict[str, Any],
        context: PivotRequestContext,
        row_fields: Iterable[str] = (),
    ) -> Dict[str, Any]:
        kind = str(request["kind"])
        status = result.status
        payload: Dict[str, Any]

        if status == "data":
            kind = "transaction" if kind == "transaction" and result.transaction_result else kind
            payload = {
                "data": _numeric_rows(result.data, row_fields),
                "rowCount": result.total_rows if result.total_rows is not None else 0,
                "columns": result.columns,
                "colSchema": result.col_schema,
                "layoutRevision": result.layout_revision,
                "dataOffset": result.data_offset,
                "dataVersion": result.data_version,
                "transaction": result.transaction_result,
                "editOverlay": result.edit_overlay,
                "formulaErrors": result.formula_errors,
                "colorScaleStats": result.color_scale_stats,
                **(
                    {"availableFields": result.available_fields}
                    if result.available_fields is not None
                    else {}
                ),
            }
            payload = self._externalize_payload(
                payload, context=context, request_id=request.get("requestId")
            )
        elif status == "filter_options":
            kind, status, payload = "filter_options", "ok", result.filter_options or {}
        elif status == "drillthrough":
            kind, payload = "drill", result.drill_payload or {"rows": result.drill_records or []}
        elif status == "detail_data":
            kind, payload = "detail", result.detail_payload or {}
        elif status == "chart_data":
            chart = result.chart_data or {}
            kind, payload = "chart", {**chart, "rows": _numeric_rows(chart.get("rows"), row_fields)} if chart else {}
        elif status == "export":
            kind, status = "export", "ok"
            payload = self._externalize_export_payload(
                result.export_payload or {},
                context=context,
                request_id=request.get("requestId"),
            )
        elif status == "transaction_applied":
            kind, payload = "transaction", {"transaction": result.transaction_result or {}}
        elif status == "patched":
            patch = dict(result.patch_payload or {})
            if patch.get("rows"):
                patch["rows"] = _numeric_rows(patch["rows"], row_fields)
            kind, payload = "transaction", {
                "patch": patch,
                "dataOffset": result.data_offset,
                "dataVersion": result.data_version,
                "transaction": result.transaction_result or {},
                "editOverlay": result.edit_overlay,
            }
        else:
            payload = (
                result.export_payload or {}
                if kind == "export" and status == "error"
                else {}
            )
            if status == "error" and result.error_code:
                payload = {**payload, "code": result.error_code}

        response = build_runtime_response(
            kind=kind,
            request_id=request.get("requestId"),
            status=status,
            payload=_json_safe(payload),
            table=context.table,
            session_id=context.session_id,
            client_instance=context.client_instance,
            state_epoch=context.state_epoch,
            window_seq=context.window_seq,
            message=result.message,
            profile=_json_safe(result.profile) if isinstance(result.profile, dict) else None,
        )
        return validate_runtime_response_v1(response)

    async def process(self, envelope: Any, *, principal: Any,
                      payload_session_subject: Optional[str] = None) -> Dict[str, Any]:
        token = current_workload_account.set(account_for_principal(principal))
        try:
            return await self._process(envelope, principal=principal,
                                       payload_session_subject=payload_session_subject)
        except ResourceExhaustedError as exc:
            # Validation and authorization have already completed before any
            # admitted backend operation or payload retention is attempted.
            return validate_runtime_response_v1(build_resource_exhausted_response(
                exc, kind=envelope["kind"], request_id=envelope["requestId"],
                client_instance=envelope.get("clientInstance"),
                state_epoch=envelope.get("stateEpoch"),
                window_seq=envelope.get("windowSeq"),
            ))
        except DistributedRuntimeUnavailable:
            return validate_runtime_response_v1(build_runtime_response(
                kind="export", request_id=envelope.get("requestId"), status="error",
                payload={"code": "distributed_runtime_unavailable"},
            ))
        finally:
            current_workload_account.reset(token)

    async def _process(self, envelope: Any, *, principal: Any,
                       payload_session_subject: Optional[str] = None) -> Dict[str, Any]:
        """Validate, authorize, execute, and encode exactly one V1 request."""
        started_at = time.perf_counter()
        request = validate_runtime_request_v1(envelope)
        context = self._context_from_request(request, principal=principal)
        if payload_session_subject is not None:
            context = replace(context, session_id=payload_session_subject)
        kind = str(request["kind"])
        dataset_operation = (
            "mutate"
            if kind in {"transaction", "update"}
            else ("export" if kind == "export" else "read")
        )
        row_scope = self.dataset_authorizer.authorize(
            principal=principal,
            table=context.table,
            operation=dataset_operation,
        )
        context = replace(context, row_scope=row_scope)
        if self.distributed_runtime is not None and kind in {"transaction", "update"}:
            result = PivotServiceResponse(
                status="error",
                message=DistributedEditingUnavailable.code,
            )
            response = self._response_from_service(
                result,
                request=request,
                context=context,
            )
            profile = _object(response.get("profile"))
            profile["transport"] = {
                "protocol": "v1",
                "gatewayMs": round((time.perf_counter() - started_at) * 1000, 3),
                "payloadExternalized": False,
            }
            response["profile"] = profile
            return validate_runtime_response_v1(response)
        if kind in {"transaction", "update"}:
            grant = self.mutation_authorizer.authorize(
                principal=principal,
                table=context.table,
                kind=str(request["kind"]),
                payload=_object(request.get("payload")),
                row_scope=row_scope,
            )
            context = replace(context, mutation_grant=grant)
        state = self._state_from_request(
            request,
            principal=principal,
            row_scope=row_scope,
        )
        payload = _object(request.get("payload"))
        if kind == "export" and payload.get("action") in {"status", "cancel"}:
            return self._process_export_job(request, context, state)
        service = self._runtime_service_getter()
        # Bind before export jobs and filter options, which do not pass through process_async.
        bind_parameters = getattr(service, "bind_dataset_parameters", None)
        if callable(bind_parameters):
            service._adapter_getter()  # the application's own code: its errors are not the request's
            try:
                context = bind_parameters(context)
            except ValueError as exc:
                raise RuntimeContractError(str(exc), code="invalid_dataset_parameters") from exc
        elif context.dataset_parameters:
            raise RuntimeContractError("Invalid dataset parameters.", code="invalid_dataset_parameters")
        if kind == "export" and payload.get("action") == "start":
            return self._process_export_job(request, context, state)
        if request["kind"] == "filter_options":
            try:
                result = await self._process_filter_options(
                    service, state, context, _object(request.get("payload"))
                )
            except ScopeError as exc:
                raise RowScopeAuthorizationError() from exc
            except RequestRejected as exc:
                result = PivotServiceResponse(status="error", message=exc.code)
        else:
            process_async = getattr(service, "process_async", None)
            if callable(process_async):
                result = process_async(state, context)
                result = await result if inspect.isawaitable(result) else result
            else:
                result = service.process(state, context)
                result = await result if inspect.isawaitable(result) else result
            if getattr(result, "message", None) == "authorization_denied":
                raise RowScopeAuthorizationError()
        response = self._response_from_service(
            result, request=request, context=context, row_fields=state.row_fields
        )
        profile = _object(response.get("profile"))
        profile["transport"] = {
            "protocol": "v1",
            "gatewayMs": round((time.perf_counter() - started_at) * 1000, 3),
            "payloadExternalized": bool(
                _object(response.get("payload")).get("payloadRef")
            ),
        }
        response["profile"] = profile
        return validate_runtime_response_v1(response)


def register_runtime_http_transport(
    app: Any,
    runtime_service_getter: Callable[[], Any],
    *,
    current_user_dependency: Optional[Callable[..., Any]] = None,
    payload_store: Optional[RuntimePayloadStore] = None,
    route_prefix: str = "/v1/runtime",
    inline_payload_bytes: Optional[int] = None,
    mutation_authorizer: Optional[RuntimeMutationAuthorizer] = None,
    dataset_authorizer: Optional[RuntimeDatasetAuthorizer] = None,
    distributed_runtime: Optional[RedisRuntimeState] = None,
    payload_url_prefix: Optional[str] = None,
) -> RuntimeHttpGateway:
    """Register the canonical V1 HTTP API on a FastAPI application.

    ``current_user_dependency`` is injectable for applications that already
    own authentication.  The default uses the package security dependency.

    ``payload_url_prefix`` overrides the prefix of returned payload URLs for
    hosts whose public path differs from ``route_prefix``. Browsers resolve a
    relative prefix against the runtime endpoint.
    """
    try:
        from fastapi import APIRouter, Body, Depends, HTTPException, Request
        from fastapi.responses import FileResponse, JSONResponse, Response
    except ImportError as exc:  # pragma: no cover - optional API dependency
        raise RuntimeError("FastAPI support requires serverside-pivot[api].") from exc

    if current_user_dependency is None:
        from ..security import get_current_user

        current_user_dependency = get_current_user

    normalized_prefix = "/" + route_prefix.strip("/")
    gateway = RuntimeHttpGateway(
        runtime_service_getter,
        payload_store=payload_store,
        payload_url_prefix=payload_url_prefix or f"{normalized_prefix}/payload",
        inline_payload_bytes=inline_payload_bytes,
        mutation_authorizer=mutation_authorizer,
        dataset_authorizer=dataset_authorizer,
        distributed_runtime=distributed_runtime,
    )
    app.router.add_event_handler("shutdown", gateway.close)
    router = APIRouter(prefix=normalized_prefix, tags=["pivot-runtime"])

    @router.post("")
    async def runtime_request(envelope: Any = Body(...), user: Any = Depends(current_user_dependency)):
        try:
            response = await gateway.process(envelope, principal=user)
            if _object(response.get("payload")).get("code") == ResourceExhaustedError.code:
                return JSONResponse(
                    status_code=503, content=response,
                    headers={"Retry-After": str((response["payload"]["retryAfterMs"] + 999) // 1000)},
                )
            error_code = _object(response.get("payload")).get("code")
            if error_code == "export_job_not_found":
                return JSONResponse(status_code=404, content=response)
            if error_code == "distributed_runtime_unavailable":
                return JSONResponse(status_code=503, content=response)
            return response
        except (MutationAuthorizationError, RuntimeDatasetAuthorizationError) as exc:
            candidate = envelope if isinstance(envelope, dict) else {}
            kind = str(candidate.get("kind") or "data")
            if kind not in _COMMAND_TRIGGER_PROPS:
                kind = "data"
            operation = (
                "mutate"
                if kind in {"transaction", "update"}
                else ("export" if kind == "export" else "read")
            )
            if isinstance(exc, MutationAuthorizationError):
                log_authorization_denied(
                    principal=user,
                    table=candidate.get("table"),
                    operation=operation,
                    reason="mutation_policy",
                )
            request_id = candidate.get("requestId")
            request_id = str(request_id) if request_id is not None else None
            error_response = build_runtime_response(
                kind=kind,
                request_id=request_id,
                status="error",
                payload={},
                message=str(exc),
            )
            return JSONResponse(
                status_code=403,
                content=validate_runtime_response_v1(error_response),
            )
        except RuntimeContractError as exc:
            candidate = envelope if isinstance(envelope, dict) else {}
            kind = str(candidate.get("kind") or "data")
            if kind not in _COMMAND_TRIGGER_PROPS:
                kind = "data"
            request_id = candidate.get("requestId")
            request_id = str(request_id) if request_id is not None else None
            error_response = build_runtime_response(
                kind=kind,
                request_id=request_id,
                status="error",
                payload={"code": exc.code},
                message=str(exc),
            )
            return JSONResponse(
                status_code=422,
                content=validate_runtime_response_v1(error_response),
            )

    class AdmittedPayloadResponse(Response):
        """Keep the lease through file/body send and release on disconnect too."""

        def __init__(self, response, lease):
            super().__init__(status_code=response.status_code, headers=dict(response.headers))
            self.response = response
            self.lease = lease

        async def __call__(self, scope, receive, send):
            try:
                await self.response(scope, receive, send)
            finally:
                self.lease.release()

    @router.get("/payload/{token}")
    async def runtime_payload(token: str, request: Request, user: Any = Depends(current_user_dependency)):
        lease = None
        try:
            lifecycle = gateway._lifecycle()
            lease = lifecycle.resource_governor.reserve(
                ResourceKind.DOWNLOAD, lifecycle.reservation_bytes(ResourceKind.DOWNLOAD),
                account=account_for_principal(user),
            )
            response = await payload_response(token, request, user, lease)
            return AdmittedPayloadResponse(response, lease)
        except ResourceExhaustedError as exc:
            if lease is not None:
                lease.release()
            response = build_resource_exhausted_response(exc, kind="data")
            return JSONResponse(
                status_code=503, content=response,
                headers={"Retry-After": str((response["payload"]["retryAfterMs"] + 999) // 1000)},
            )
        except BaseException:
            if lease is not None:
                lease.release()
            raise

    async def payload_response(token, request, user, lease):
        item = gateway.payload_store.get(token)
        if item is None or not gateway.may_receive(item, user):
            raise HTTPException(status_code=404, detail="Runtime payload was not found.")
        etag = f'W/"{item.token}-{item.size}"'
        if request.headers.get("if-none-match") == etag:
            return Response(status_code=304, headers={"ETag": etag})
        if not item.file_path and item.size > lease.reserved_bytes:
            lease.grow(item.size - lease.reserved_bytes)
        filename = item.metadata.get("filename") if isinstance(item.metadata, dict) else None
        headers = {
            "Cache-Control": "no-store" if filename else "private, max-age=120",
            "ETag": etag,
            "Vary": "Authorization",
        }
        if item.metadata.get("contentEncoding"):
            headers["Content-Encoding"] = str(item.metadata["contentEncoding"])
        if item.file_path:
            if not os.path.isfile(item.file_path):
                raise HTTPException(status_code=404, detail="Runtime payload was not found.")
            safe_filename = (
                str(filename or "pivot_export")
                .replace("\\", "_")
                .replace("/", "_")
                .replace('"', "")
                .replace("\r", "")
                .replace("\n", "")
            )
            return FileResponse(
                item.file_path,
                media_type=item.content_type,
                filename=safe_filename,
                headers=headers,
            )
        if filename:
            safe_filename = (
                str(filename)
                .replace("\\", "_")
                .replace("/", "_")
                .replace('"', "")
                .replace("\r", "")
                .replace("\n", "")
            )
            headers["Content-Disposition"] = f'attachment; filename="{safe_filename}"'
        return Response(content=item.body, media_type=item.content_type, headers=headers)

    def _live_failure(exc: Exception, user: Any, table: str) -> Tuple[int, Dict[str, Any]]:
        """The HTTP status and the answer that tell a viewer why. An error that is not for them is raised again."""
        from .subscription_service import subscription_failure

        if isinstance(exc, ScopeError):  # the grant cannot be applied to the dataset
            log_authorization_denied(principal=user, table=table, operation="read", reason="row_scope_denied")
        failure = subscription_failure(exc)
        if failure is None:
            raise exc
        return failure

    def _live_answer(body: Any, user: Any, action: str = "") -> Tuple[int, Dict[str, Any]]:
        """The HTTP status of a live command, and its answer. ``action``: in place of the one that ``body`` names."""
        envelope, live = _object(body), gateway.subscription_service
        payload = _object(envelope.get("payload"))
        table = str(envelope.get("table") or "").strip()
        if not table:
            table = getattr(live.broker.get_subscription(str(payload.get("subscriptionId") or "")), "table", "")
        if not table:
            return 422, {"status": "error", "code": "missing_table"}
        try:
            return 200, _json_safe(live.handle_command(
                table=table,
                action=action or str(envelope.get("action") or "poll"),
                payload=payload,
                state=_object(envelope.get("state")),
                principal=user,
                row_scope=gateway.dataset_authorizer.authorize(principal=user, table=table, operation="read"),
            ))
        except Exception as exc:  # noqa: BLE001 - re-raised unless a viewer can be told why
            return _live_failure(exc, user, table)

    async def _beside_the_loop(command: Callable[..., Any], *args: Any) -> Any:
        """A live command can wait for the database, so it runs in a worker thread: other requests are answered in the
        event loop meanwhile."""
        from starlette.concurrency import run_in_threadpool

        if gateway.subscription_service.one_thread:
            return command(*args)
        return await run_in_threadpool(command, *args)

    @router.post("/subscription")
    async def runtime_subscription_command(
        body: Any = Body(...),
        user: Any = Depends(current_user_dependency),
    ):
        status, answer = await _beside_the_loop(_live_answer, body, user)
        return JSONResponse(status_code=status, content=answer)

    @router.post("/stream")
    async def runtime_subscription_stream(
        request: Request,
        body: Any = Body(...),
        user: Any = Depends(current_user_dependency),
    ):
        from starlette.responses import StreamingResponse
        from .subscription_service import stream_cadence_ms

        status, opened = await _beside_the_loop(_live_answer, body, user, "subscribe")
        if status != 200:
            return JSONResponse(status_code=status, content=opened)
        broker, viewer = gateway.subscription_service.broker, opened["subscriptionId"]
        broker.set_cadence(viewer, stream_cadence_ms(_object(_object(body).get("payload"))) / 1000.0)

        def _format_sse(frame: Dict[str, Any]) -> str:
            event_name = "frame" if frame.get("type") in {"SNAPSHOT", "PATCH"} else "control"
            seq_val = frame.get("seq")
            lines = [f"event: {event_name}"]
            if seq_val is not None:
                lines.append(f"id: {seq_val}")
            lines.append("data: " + json.dumps(_json_safe(frame), separators=(",", ":")))
            return "\n".join(lines) + "\n\n"

        async def _sse_generator():
            yield _format_sse(opened)
            try:
                async for frame in broker.stream_events(viewer, is_disconnected=request.is_disconnected):
                    yield _format_sse(frame)
            except Exception as exc:  # noqa: BLE001 - re-raised unless a viewer can be told why
                yield _format_sse(_live_failure(exc, user, opened["table"])[1])

        return StreamingResponse(
            _sse_generator(),
            media_type="text/event-stream",
            headers={
                "Cache-Control": "no-cache, no-store",
                "Connection": "keep-alive",
                "X-Accel-Buffering": "no",
            },
        )

    app.include_router(router)
    return gateway
