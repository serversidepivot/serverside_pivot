"""Streaming package with strict one-way import boundaries (PEP 562 lazy facade)."""

from __future__ import annotations

from typing import Any

from .exact_state import (
    CDCJobSnapshot,
    CDCStateStore,
    CanonicalScalarCodec,
    ExactCDCStateError,
    ExactGroupState,
    ExactMeasureAccumulator,
    MemoryCDCStateStore,
    RedisCDCStateStore,
    StateVersionConflict,
)
from .streaming_processor import StreamAggregationProcessor
from .versioned_source_adapter import (
    CommittedChangeBatch,
    DuckDBSingleOwnerError,
    SourceMutationError,
    VersionedSourceAdapter,
)
from .exact_measure_engine import (
    CanonicalPathCodec,
    CrossNodeDependencyGraph,
    DependencyScope,
    ExactMeasureEngine,
    GroupSufficientStats,
    MeasureAlgebraClass,
    MeasureDiffResult,
    RunningSum,
    SufficientStatCell,
    compute_measure_diff,
    decode_wire_value,
    encode_wire_value,
)

_LAZY_EXPORTS = {
    "LiveQueryDelta": (".reactive_query_coordinator", "LiveQueryDelta"),
    "LiveQueryKey": (".reactive_query_coordinator", "LiveQueryKey"),
    "ReactiveQueryCoordinator": (".reactive_query_coordinator", "ReactiveQueryCoordinator"),
    "SharedLiveQuery": (".reactive_query_coordinator", "SharedLiveQuery"),
    "ClientViewportSubscription": (".subscription_broker", "ClientViewportSubscription"),
    "PROTOCOL_VERSION_V2": (".subscription_broker", "PROTOCOL_VERSION_V2"),
    "PauseMode": (".subscription_broker", "PauseMode"),
    "SubscriptionBroker": (".subscription_broker", "SubscriptionBroker"),
    "ViewportWindow": (".subscription_broker", "ViewportWindow"),
}


def __getattr__(name: str) -> Any:
    target = _LAZY_EXPORTS.get(name)
    if target is None:
        raise AttributeError(f"module {__name__!r} has no attribute {name!r}")
    module_name, attr_name = target
    import importlib

    module = importlib.import_module(module_name, __name__)
    return getattr(module, attr_name)


__all__ = [
    "CDCJobSnapshot",
    "CDCStateStore",
    "CanonicalPathCodec",
    "CanonicalScalarCodec",
    "ClientViewportSubscription",
    "CommittedChangeBatch",
    "CrossNodeDependencyGraph",
    "DependencyScope",
    "DuckDBSingleOwnerError",
    "ExactCDCStateError",
    "ExactGroupState",
    "ExactMeasureAccumulator",
    "ExactMeasureEngine",
    "GroupSufficientStats",
    "LiveQueryDelta",
    "LiveQueryKey",
    "MeasureAlgebraClass",
    "MeasureDiffResult",
    "MemoryCDCStateStore",
    "PROTOCOL_VERSION_V2",
    "PauseMode",
    "ReactiveQueryCoordinator",
    "RedisCDCStateStore",
    "SharedLiveQuery",
    "SourceMutationError",
    "StateVersionConflict",
    "StreamAggregationProcessor",
    "SubscriptionBroker",
    "RunningSum",
    "SufficientStatCell",
    "VersionedSourceAdapter",
    "ViewportWindow",
    "compute_measure_diff",
    "decode_wire_value",
    "encode_wire_value",
]
