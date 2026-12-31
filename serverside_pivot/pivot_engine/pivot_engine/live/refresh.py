"""Read the groups of a live view: every level and every measure, from one committed state of the database.

What row changes can maintain is read as the statistics that they maintain, such as a sum and how many values it has.
The core computes the other measures, as it does for the main table.
"""

from __future__ import annotations

from typing import Any, Callable, Dict, Iterable, Iterator, List, Optional, Sequence, Tuple

import ibis
import ibis.expr.datatypes as dt

from ..core.identity import GRAND_TOTAL_CANONICAL_PATH
from ..core.physical.capabilities import backend_name, check_capabilities, refusing_untranslatable
from ..core.rejection import RequestRejected
from ..core.physical.lowering import weighted_pair
from ..streaming.exact_measure_engine import (
    ROW_TOTAL_COL_KEY,
    DatabaseValue,
    ExactMeasureEngine,
    GroupSufficientStats,
    PivotColumns,
    RunningSum,
    SufficientStatCell,
    aggregation_of,
    average_scale,
    field_of,
    reads_row_totals,
)
from ..types.pivot_spec import Measure, PivotSpec
from .eligibility import Reason, too_many_groups

__all__ = ["NotHeld", "check_measures", "read_groups"]

Row = Tuple[Any, ...]


@ibis.udf.scalar.builtin(name="hash")
def _hash(value) -> dt.UInt64:  # of any type
    """The one of DuckDB as it is. Ibis's own goes through a text of 64 digits to give it a sign."""


_ROWS = "rows"
_MERGED = {"min": "min", "max": "max"}  # how a level is made from the statistics of the one below: others add up
_ADDED_IN_DOUBLES = {"stddev", "variance"}
_HASHED = {"duckdb"}  # databases with a 64-bit hash of any value
_TEXTS_COUNTED_AS_ONE = Reason(
    "collated_text", "The database counts different texts as one group, such as 'a' and 'A'",
    "Give the grouped columns a collation that tells all texts apart", of_the_view=True)


class NotHeld(RequestRejected):
    """The groups of a view cannot be held in memory, for ``reason``: the screen has to read its own rows."""

    code = "view_not_held"

    def __init__(self, reason: Reason) -> None:
        super().__init__(f"Compare and Freeze are not possible for this view. {reason.detail}.")
        self.reason = reason


class _Statistics:
    """The aggregates of a read, each of them once, and the cells that they fill."""

    def __init__(self, records: Any, measures: Iterable[Measure], followed: bool) -> None:
        self._records, self._followed = records, followed
        self._hashed = backend_name(records) in _HASHED
        self._positions: Dict[Tuple[Any, ...], int] = {}
        self._aggregates: List[Any] = []
        self._merged: List[str] = []
        # Whether a level can be made from the statistics of the one below. If not, each one reads the records.
        self.add_up = True
        self.row_count = self._column(_ROWS)
        self.cells: List[Tuple[str, Callable[[Row], Any]]] = [(m.alias, self._cell_of(m)) for m in measures]
        self.width = len(self._aggregates)

    def _column(self, kind: str, *of: Any) -> int:
        """The position of an aggregate over the columns ``of``. The same one is read once."""
        key = (kind, *(part.alias if isinstance(part, Measure) else part for part in of))
        if key not in self._positions:
            self._positions[key] = len(self._aggregates)
            self._aggregates.append(self._aggregate(kind, *of))
            self._merged.append(_MERGED.get(kind, "sum"))
        return self._positions[key]

    def _aggregate(self, kind: str, *of: Any) -> Any:
        if kind == _ROWS:
            return self._records.count()
        if kind == "measure":
            from ..transport.core_bridge import core_measure_expr

            return core_measure_expr(self._records, of[0])
        values = self._values(*of)
        if kind == "hash":
            return _hash(values).sum().cast("decimal(38, 0)")
        return values.abs().sum() if kind == "size" else getattr(values, kind)()

    def _values(self, field: str, weight: Optional[str] = None, part: int = 0) -> Any:
        column = self._records[field]
        return column if weight is None else weighted_pair(column, self._records[weight])[part]

    def _fingerprint(self, *of: Any) -> Optional[int]:
        """Of values that the database adds up in doubles. It does so in parallel, in no fixed order: two reads of
        the same rows can differ in the last digits of their sum, and never in this. With the number of the values it
        tells which ones they are: the hash of zero is zero."""
        return self._column("hash", *of) if self._hashed else None

    def _sum_of_doubles(self, counted: int, *of: Any) -> Callable[[Row, RunningSum], None]:
        """What fills a sum in from a row. ``counted`` is how many values it has. Their size tells how much of the sum
        the database can have lost: only one that values are taken out of needs that."""
        amount, size = self._column("sum", *of), self._column("size", *of) if self._followed else None

        def fill(row: Row, found: RunningSum) -> None:
            found.amount = row[amount] or 0.0
            if size is not None:
                found.was_read(row[size], row[counted])

        return fill

    def _in_single_precision(self, agg: str, name: Optional[str]) -> bool:
        """Whether the database can add up the numbers of ``name`` in single precision, as PostgreSQL does. The sum of a
        group is not the one of its parts then, and its average is not that sum divided by how many there are."""
        return (agg in {"sum", "avg"} and name is not None and self._records[name].type().is_float32()
                and not self._hashed)

    def _cell_of(self, measure: Measure) -> Callable[[Row], Any]:
        agg, name, weight = aggregation_of(measure), field_of(measure), measure.weighted_field
        if (measure.filter_condition or agg not in {"count", "sum", "avg", "weighted_avg", "min", "max"}
                or self._in_single_precision(agg, name)):
            self.add_up = False
            value = self._column("measure", measure)
            hashed = self._fingerprint(name) if agg in _ADDED_IN_DOUBLES and not measure.filter_condition else None
            if hashed is None:
                return lambda row: DatabaseValue(row[value])
            values, mark = self._column("count", name), hashed
            return lambda row: DatabaseValue(row[value], nn_count=row[values], inputs=_number(row[mark]))
        if agg == "count":
            counted = self._column("count", name) if name else self.row_count
            return lambda row: SufficientStatCell(agg=agg, nn_count=row[counted])
        if agg == "weighted_avg":
            counted = self._column("count", name, weight)
            (total, marks), (weights, others) = [
                (self._sum_of_doubles(counted, name, weight, part), self._fingerprint(name, weight, part))
                for part in (0, 1)]

            def weighted(row: Row) -> SufficientStatCell:
                own = RunningSum()
                cell = SufficientStatCell(
                    agg=agg, weights=own, nn_count=row[counted], inputs=None if marks is None or others is None
                    else _number(row[marks]) + _number(row[others]) * 2**96)
                total(row, cell)
                weights(row, own)
                return cell

            return weighted
        counted = self._column("count", name)
        if agg in {"min", "max"}:
            extremum = self._column(agg, name)
            return lambda row: SufficientStatCell(agg=agg, extremum=row[extremum], nn_count=row[counted])
        scale, floating = average_scale(measure, self._records.schema()), self._records[name].type().is_floating()
        if not floating:
            added = self._column("sum", name)
            return lambda row: SufficientStatCell(
                0 if row[added] is None else row[added], agg=agg, nn_count=row[counted], scale=scale)
        fill, hashes = self._sum_of_doubles(counted, name), self._fingerprint(name)

        def of_doubles(row: Row) -> SufficientStatCell:
            cell = SufficientStatCell(
                agg=agg, nn_count=row[counted], inputs=None if hashes is None else _number(row[hashes]))
            fill(row, cell)
            return cell

        return of_doubles

    def of_records(self) -> Dict[str, Any]:
        """The aggregates over the records."""
        return {f"__live_{index}": aggregate for index, aggregate in enumerate(self._aggregates)}

    def of_level(self, level: Any) -> Dict[str, Any]:
        """The same ones, made from those of the groups of ``level``, of which there can be none."""
        made = {}
        for index, how in enumerate(self._merged):
            column = level[f"__live_{index}"]
            merged = getattr(column, how)()
            made[f"__live_{index}"] = (merged.coalesce(0) if how == "sum" else merged).cast(column.type())
        return made


def _key(records: Any, name: str) -> Any:
    """The members of a level. A text of a fixed length is one without the blanks that fill it up, as in the table."""
    column = records[name]
    dtype = column.type()
    return column.cast("string") if dtype.is_string() and dtype.length is not None else column


class _Groups:
    """The groups that the rows of a read describe."""

    def __init__(self, statistics: _Statistics, columns: PivotColumns, limit: Optional[int]) -> None:
        self._statistics, self._columns, self._limit = statistics, columns, limit
        self._groups: Dict[Tuple[Any, ...], GroupSufficientStats] = {
            (): GroupSufficientStats(GRAND_TOTAL_CANONICAL_PATH, ())}
        # The rows of each (group, pivot column) that has any.
        self._counts: Dict[Tuple[Tuple[Any, ...], str], int] = {}

    def _group(self, values: Tuple[Any, ...]) -> GroupSufficientStats:
        found = self._groups.get(values)
        if found is None:
            found = self._groups[values] = self._group(values[:-1]).child(values[-1])
        return found

    def _count(self, values: Tuple[Any, ...], column: str, rows: int) -> None:
        self._group(values).row_count += rows
        self._counts[(values, column)] = self._counts.get((values, column), 0) + rows
        if self._limit is not None and len(self._counts) > self._limit:
            raise NotHeld(too_many_groups(self._limit))

    def add(self, values: Tuple[Any, ...], member: Optional[Tuple[Any, ...]], row: Row) -> None:
        """The statistics ``row`` of the group ``values`` in the pivot column ``member``, or in all of them (None)."""
        cells = self._group(values).cells
        column = ROW_TOTAL_COL_KEY if member is None else self._columns.name(member)
        if member is not None:
            self._count(values, column, row[self._statistics.row_count])
        for alias, cell in self._statistics.cells:
            cells[(column, alias)] = cell(row)

    def add_up(self, depth: int) -> None:
        """Make every level above ``depth`` from the one below it."""
        for level in range(depth, 0, -1):
            for (values, column), rows in [item for item in self._counts.items() if len(item[0][0]) == level]:
                self._count(values[:-1], column, rows)
                cells, above = self._groups[values].cells, self._groups[values[:-1]].cells
                for alias, _ in self._statistics.cells:
                    cell, key = cells[(column, alias)], (column, alias)
                    if key not in above:
                        above[key] = SufficientStatCell.empty(cell.agg, cell.scale)
                    above[key].absorb(cell)

    def check(self) -> None:
        """Every group is the sum of those below it, unless the database compares texts in its own way."""
        below: Dict[Tuple[Tuple[Any, ...], str], int] = {}
        for (values, column), rows in self._counts.items():
            if values:
                above = (values[:-1], column)
                below[above] = below.get(above, 0) + rows
        if any(self._counts.get(above) != rows for above, rows in below.items()):
            raise NotHeld(_TEXTS_COUNTED_AS_ONE)

    def finish(self) -> Dict[str, GroupSufficientStats]:
        self._groups[()].column_rows = {column: rows for (values, column), rows in self._counts.items() if not values}
        return {group.canonical_path: group for group in self._groups.values()}


def _grouped(relation: Any, keys: Sequence[Any], aggregates: Dict[str, Any]) -> Any:
    if not keys:
        return relation.aggregate(**aggregates)
    return relation.group_by(**{f"__key_{index}": key for index, key in enumerate(keys)}).aggregate(**aggregates)


def _number(total: Any) -> int:
    return 0 if total is None else int(total)


def _every_level(records: Any, rows: List[str], columns: List[str], statistics: _Statistics, totals: bool) -> Any:
    """One statement for all levels. A row says first which level it belongs to: ``n``, or ``-n - 1`` for the row totals
    of level ``n``. Then come its members, NULL for those that the level does not have, and the statistics."""
    keys = [_key(records, name) for name in (*rows, *columns)]
    leaves = _grouped(records, keys, statistics.of_records())
    parts = []
    for level in range(len(rows), -1, -1):
        for across in (False, True) if totals else (False,):
            used = [*range(level), *(() if across else range(len(rows), len(keys)))]
            if statistics.add_up:
                part = leaves if len(used) == len(keys) else _grouped(
                    leaves, [leaves[f"__key_{index}"] for index in used], statistics.of_level(leaves))
            else:
                part = _grouped(records, [keys[index] for index in used], statistics.of_records())
            members = {index: part[f"__key_{place}"] for place, index in enumerate(used)}
            parts.append(part.select(
                __level=ibis.literal(-level - 1 if across else level, type="int64"),
                **{f"__key_{index}": members.get(index, ibis.null().cast(key.type()))
                   for index, key in enumerate(keys)},
                **{name: part[name] for name in statistics.of_records()},
            ))
    return ibis.union(*parts, distinct=False) if len(parts) > 1 else parts[0]


def check_measures(records: Any, spec: PivotSpec) -> None:
    """Refuse a view as :func:`read_groups` does if its database cannot compute one of the measures. Nothing is read.

    :raises BackendCapabilityError: with what the database lacks.
    """
    measures = ExactMeasureEngine(list(spec.measures or [])).base_measures
    totals = _grouped(records, [], _Statistics(records, measures, False).of_records())
    check_capabilities(totals)
    with refusing_untranslatable(totals):
        totals.compile()


def read_groups(
    records: Any,
    spec: PivotSpec,
    *,
    read: Callable[[Any], Any],
    together: bool,
    followed: bool = False,
    limit: Optional[int] = None,
    columns: Optional[PivotColumns] = None,
) -> Dict[str, GroupSufficientStats]:
    """The groups of a view, by canonical path, over its ``records`` (``core_bridge.view_records``).

    ``read`` runs an expression. If all of its reads see one state (``together``), each level can have its own
    statement; otherwise one statement reads them all. If every change will be counted in the groups (``followed``),
    the database tells all texts apart as Python does, so the levels are added up here where the measures allow it.
    ``columns`` receives the pivot columns that were found.

    :raises NotHeld: the view has more than ``limit`` cells, or its levels do not add up.
    :raises BackendCapabilityError: the database cannot compute one of the measures.
    """
    rows, pivoted = list(spec.rows or []), list(spec.columns or [])
    engine = ExactMeasureEngine(list(spec.measures or []), row_totals=reads_row_totals(spec))
    statistics = _Statistics(records, engine.base_measures, followed)
    groups = _Groups(statistics, PivotColumns(pivoted) if columns is None else columns, limit)
    totals, width = engine.needs_row_total_query, statistics.width

    # A statement gives a row for each cell, and one for each row total: there are no more of these than cells.
    most = None if limit is None else (limit + 1) * (2 if totals else 1)

    def rows_of(expression: Any) -> Iterator[Row]:
        expression = expression if most is None else expression.limit(most)
        check_capabilities(expression)
        with refusing_untranslatable(expression):
            table = read(expression)
        if most is not None and table.num_rows >= most:  # the rest was cut off
            raise NotHeld(too_many_groups(limit or 0))
        return zip(*(column.to_pylist() for column in table.columns))

    if statistics.add_up and followed:
        keys = [_key(records, name) for name in (*rows, *pivoted)]
        for row in rows_of(_grouped(records, keys, statistics.of_records())):
            groups.add(row[:len(rows)], row[len(rows):-width], row[-width:])
        groups.add_up(len(rows))
        return groups.finish()
    if together and not statistics.add_up:
        for level in range(len(rows), -1, -1):
            for across in (False, True) if totals else (False,):
                keys = [_key(records, name) for name in (*rows[:level], *(() if across else pivoted))]
                for row in rows_of(_grouped(records, keys, statistics.of_records())):
                    groups.add(row[:level], None if across else row[level:-width], row[-width:])
    else:
        for row in rows_of(_every_level(records, rows, pivoted, statistics, totals)):
            level, across = (row[0], False) if row[0] >= 0 else (-row[0] - 1, True)
            groups.add(row[1:level + 1], None if across else row[len(rows) + 1:-width], row[-width:])
    groups.check()
    return groups.finish()
