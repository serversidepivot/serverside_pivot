"""Measures that are shown as a share of a total (REQ-AGG-011).

What is aggregated, stored, filtered and read by formulas is the plain value. It becomes a share in the answer to a
read, over the grand total or the row of that same read, and never over the rows that a page happens to have.
"""

from __future__ import annotations

import math
from dataclasses import replace
from decimal import Decimal
from typing import Any, Dict, List, Mapping, Optional

import pyarrow as pa

from .frame import ResultFrame, _col_to_pylist
from .ir import PivotQuery, cell_name

__all__ = ["in_shares", "share_of", "whole"]


def whole(total: Any) -> Optional[float]:
    """What the shares of ``total`` are taken of; None if it is missing, zero or not finite, so there are none."""
    size = float(total) if _is_number(total) else 0.0
    return size if size and math.isfinite(size) else None


def share_of(value: Any, of: Optional[float]) -> Any:
    """``value`` as a share of a :func:`whole`. A text or a date has no share: it is shown as it is."""
    if not _is_number(value):
        return value
    share = math.nan if of is None else float(value) / of
    return share if math.isfinite(share) else None


def _is_number(value: Any) -> bool:
    return isinstance(value, (int, float, Decimal)) and not isinstance(value, bool)


def in_shares(query: PivotQuery, frame: ResultFrame) -> ResultFrame:
    """``frame`` as it is shown. It has its grand total if a share is one of it (``PivotQuery.needs_total``)."""
    if not query.shares():
        return frame
    record = frame.grand_total_record()
    totals = record["values"] if record is not None else {}

    def of_columns(data: Optional[Dict[str, List[Any]]]) -> Optional[Dict[str, List[Any]]]:
        return None if data is None else {**data, **_shares(query, data, totals)}

    def of_table(table: Optional[pa.Table]) -> Optional[pa.Table]:
        names = _columns(query)
        if table is None or not set(names) <= set(table.column_names):  # nobody asked for it
            return table
        for name, values in _shares(query, {name: _col_to_pylist(table[name]) for name in names}, totals).items():
            table = table.set_column(table.schema.get_field_index(name), pa.field(name, pa.float64()),
                                     pa.array(values, pa.float64()))
        return table

    return replace(frame, table=of_table(frame.table), grand_total=of_table(frame.grand_total),
                   _data=of_columns(frame._data), _gt_data=of_columns(frame._gt_data))


def _columns(query: PivotQuery) -> List[str]:
    return [name for alias in query.shares() for name in _columns_of(query, alias)]


def _columns_of(query: PivotQuery, alias: str) -> List[str]:
    """The measure over all pivot columns, then its cells."""
    return [alias, *(cell_name(j, alias) for j in range(len(query.column_members)))]


def _shares(query: PivotQuery, data: Mapping[str, List[Any]], totals: Mapping[str, Any]) -> Dict[str, List[Any]]:
    """The columns of ``data`` that are shares. ``totals`` has the values of the grand total."""
    shown: Dict[str, List[Any]] = {}
    for alias, of in query.shares().items():
        for name in _columns_of(query, alias):
            if of == "row":
                shown[name] = [share_of(value, whole(row)) for value, row in zip(data[name], data[alias], strict=True)]
            else:
                total = whole(totals.get(name if of == "column" else alias))
                shown[name] = [share_of(value, total) for value in data[name]]
    return shown
