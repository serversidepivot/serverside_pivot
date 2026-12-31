"""Shares of the total in a report that reads its rows one branch at a time (REQ-AGG-011)."""

from __future__ import annotations

from dataclasses import replace
from typing import Any, Dict, Mapping, Optional, Sequence

from ..core.shares import share_of, whole
from ..hierarchy_rows import ROW_META_KEYS
from ..types.pivot_spec import share_named
from ..types.tanstack import TanStackRequest, TanStackResponse

_ROW_TOTAL = "__RowTotal__"


class ReportShares:
    """What a report shows as a share of its total, or of the total of each of its columns.

    A branch is read under the filter of its path, so the total of that read is not the one of the report. These
    measures are read as they are, and divided by ``total``: the row of the whole report, read once.
    """

    def __init__(self, columns: Sequence[Mapping[str, Any]]) -> None:
        """``columns`` are those of a request for the report."""
        shares = {str(column["id"]): share_named(column.get("windowFn")) for column in columns
                  if column.get("aggregationFn") or column.get("isFormula")}
        self._shares = {name: share for name, share in shares.items() if share in ("total", "column")}
        self._names = sorted(shares, key=len, reverse=True)
        self.total: Optional[Mapping[str, Any]] = None

    def __bool__(self) -> bool:
        return bool(self._shares)

    def plain(self, request: TanStackRequest) -> TanStackRequest:
        """``request`` for the values that are to be divided, in the order of the shares (REQ-SORT-007)."""
        columns = [{**column, "windowFn": None} if column.get("id") in self._shares else column
                   for column in request.columns]
        sorting = []
        for sort in request.sorting or []:
            name = self._measure(str(sort["id"]))
            of = whole(self._total_of(sort["id"], name)) if name in self._shares else 1.0
            if of is not None:  # else no row has a share: they are all alike
                sorting.append(sort if of > 0 else {**sort, "desc": not sort.get("desc")})
        return replace(request, columns=columns, sorting=sorting)

    def shown(self, response: TanStackResponse, request: TanStackRequest) -> TanStackResponse:
        """The answer to the plain ``request`` as the report shows it. The rows are new ones."""
        asked = {column["id"]: column for column in request.columns if column.get("id") in self._shares}
        others = {*ROW_META_KEYS, *(request.grouping or ())}
        rows = [self._shown(row, others) for row in response.data or [] if isinstance(row, dict)]
        return replace(
            response, data=rows, columns=[asked.get(column.get("id"), column) for column in response.columns or []])

    def _shown(self, row: Mapping[str, Any], others: Any) -> Dict[str, Any]:
        shown: Dict[str, Any] = {}
        for key, value in row.items():
            name = None if key in others else self._measure(key)
            shown[key] = value if name not in self._shares else share_of(value, whole(self._total_of(key, name)))
        return shown

    def _measure(self, key: str) -> Optional[str]:
        """The measure of a column: of its own, of a pivot column or of a row total. The longest name that fits."""
        return next((name for name in self._names if key == name or key.endswith(f"_{name}")), None)

    def _total_of(self, key: str, name: str) -> Any:
        total = self.total or {}
        if self._shares[name] == "column" and key != name:
            return total.get(key)
        return total.get(f"{_ROW_TOTAL}{name}", total.get(name))
