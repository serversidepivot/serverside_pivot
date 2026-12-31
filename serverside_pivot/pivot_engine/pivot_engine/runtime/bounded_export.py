"""Bounded export paging and writer control.

Formatting stays behind a small protocol so these resource and cancellation
helpers do not depend on the runtime service or its compatibility facade.
"""

from __future__ import annotations

# The only deserialization source below is this worker's anonymous spool.
import pickle  # nosec B403
import tempfile
import threading
from contextvars import ContextVar
from dataclasses import dataclass, field
from typing import Any, AsyncIterable, BinaryIO, Callable, Dict, Iterator, List, Optional, Protocol

from ..export_limits import ExportLimits
from ..resource_governor import ResourceLease
from ..types.tanstack import TanStackResponse
from .models import PivotViewState


class ExportCancelledError(RuntimeError):
    """Cooperative writer stop; the runner acknowledges after cleanup."""


@dataclass
class ExportWriteControl:
    directory: str
    lease: ResourceLease
    progress: Callable[[int | None, int | None], Any]
    ensure_bytes: Callable[[int], None] = lambda size: None
    cancelled: threading.Event = field(default_factory=threading.Event)
    paths: set[str] = field(default_factory=set)
    workspace_bytes: int = 0

    def reserve_workspace(self, size: int) -> None:
        if size > self.lease.reserved_bytes:
            self.lease.grow(size - self.lease.reserved_bytes)

    def checkpoint(self, rows: int | None = None, size: int | None = None) -> None:
        if self.cancelled.is_set():
            raise ExportCancelledError()
        if size is not None:
            self.ensure_bytes(size)
        if size is not None:
            self.reserve_workspace(self.workspace_bytes + size)
        if rows is not None or size is not None:
            self.progress(rows, size)


current_export_write: ContextVar[ExportWriteControl | None] = ContextVar("pivot_export_write", default=None)


def _export_checkpoint(rows: int | None = None, size: int | None = None) -> None:
    control = current_export_write.get()
    if control is not None:
        control.checkpoint(rows, size)


def _export_tempfile(prefix: str, suffix: str) -> tuple[int, str]:
    control = current_export_write.get()
    _export_checkpoint()
    fd, path = tempfile.mkstemp(prefix=prefix, suffix=suffix, dir=control.directory if control else None)
    if control is not None:
        control.paths.add(path)
    return fd, path


class _DiskExportRows:
    """Trusted internal row spool; only bounded pages enter Python memory."""

    def __init__(self, stream: BinaryIO) -> None:
        self.stream = stream
        self.count = 0
        self.first: Dict[str, Any] | None = None

    def append(self, row: Dict[str, Any]) -> None:
        if self.first is None:
            self.first = row
        pickle.dump(row, self.stream, protocol=pickle.HIGHEST_PROTOCOL)
        self.count += 1

    def __len__(self) -> int:
        return self.count

    def __getitem__(self, index: int) -> Dict[str, Any]:
        if index != 0 or self.first is None:
            raise IndexError(index)
        return self.first

    def __iter__(self) -> Iterator[Dict[str, Any]]:
        self.stream.seek(0)
        for _ in range(self.count):
            # The stream is the TemporaryFile opened by build_paged_export in
            # this worker and contains only rows it wrote during this call.
            # No token, path, upload, or Redis value can replace its handle.
            yield pickle.load(self.stream)  # nosec B301


class ExportFormatting(Protocol):
    """Formatting and limit operations consumed by bounded writers."""

    limits: ExportLimits

    def build_export_payload(
        self, response: TanStackResponse, state: PivotViewState,
        export_request: Optional[Dict[str, Any]],
    ) -> Dict[str, Any]: ...

    def _project_export_rows_for_layout(
        self, rows: List[Dict[str, Any]], state: PivotViewState,
    ) -> List[Dict[str, Any]]: ...


async def build_paged_export(
    service: ExportFormatting,
    pages: AsyncIterable[TanStackResponse],
    state: PivotViewState,
    export_request: Optional[Dict[str, Any]],
) -> Dict[str, Any]:
    """Spool validated bounded response pages, then reuse faithful writers.

    The spool is private, anonymous and never deserializes external input.
    It preserves Decimal/date values without retaining all Python rows.
    """
    control = current_export_write.get()
    columns: List[Dict[str, Any]] = []
    with tempfile.TemporaryFile(mode="w+b", dir=control.directory if control else None) as stream:
        rows = _DiskExportRows(stream)
        try:
            async for page in pages:
                _export_checkpoint()
                if not columns:
                    columns = page.columns or []
                projected = service._project_export_rows_for_layout(page.data, state)
                service.limits.ensure_rows(len(rows) + len(projected))
                for row in projected:
                    _export_checkpoint()
                    rows.append(row)
                if control:
                    control.workspace_bytes = stream.tell()
                    control.reserve_workspace(control.workspace_bytes)
            return service.build_export_payload(TanStackResponse(data=rows, columns=columns), state, export_request)
        finally:
            if control:
                control.workspace_bytes = 0
