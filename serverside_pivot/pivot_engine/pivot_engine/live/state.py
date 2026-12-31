"""The groups of a live view in memory, as they were in one committed state of its table."""

from __future__ import annotations

from collections import defaultdict
import copy
from dataclasses import dataclass, replace
import math
from typing import TYPE_CHECKING, Any, Dict, Iterable, List, Mapping, Optional, Sequence, Set, Tuple

from ..core.identity import GRAND_TOTAL_CANONICAL_PATH, CanonicalPathCodec
from ..streaming.exact_measure_engine import (
    ExactMeasureEngine,
    GroupSufficientStats,
    GroupValues,
    PivotColumns,
    SufficientStatCell,
    aggregation_of,
    average_scale,
    field_of,
)
from ..streaming.record_reader import RecordReader, Undecided
from .changes import CommittedChangeBatch
from .collation import Ask, LearnedOrder, Unplaced

if TYPE_CHECKING:
    from .replication import Sight

__all__ = ["Change", "ViewState"]

Groups = Dict[str, GroupSufficientStats]


def _same_inputs(cell: Any, other: Any) -> bool:
    return (cell.inputs is not None and other is not None
            and cell.nn_count == other.nn_count and cell.inputs == other.inputs)


@dataclass(frozen=True)
class Change:
    """What a batch did to a view."""

    touched: Mapping[str, Set[str]]  # the pivot columns whose rows changed, by the path of the group
    structure: bool = False  # a group or a pivot column appeared, or lost its last row


class ViewState:
    """Every group of a view, for the measures of ``engine``, at one committed ``revision`` of the table.

    The groups themselves never change: a batch replaces those that it touches. So a copy of the dictionary keeps the
    state of a moment.
    """

    def __init__(
        self,
        engine: ExactMeasureEngine,
        groups: Groups,
        *,
        columns: Optional[PivotColumns] = None,
        fields: Sequence[str] = (),
        revision: int = 0,
        schema_version: str = "",
        schema: Any = None,
        read_record: Optional[RecordReader] = None,
        as_of: float = -math.inf,
        sight: Optional["Sight"] = None,
        orders: Mapping[str, LearnedOrder] = {},
    ) -> None:
        self.engine = engine
        self.groups = groups
        self.fields = tuple(fields)  # the row fields, from the first level down
        self.revision = revision
        self.sight = sight  # of the read: it can have some of the later changes too
        self.schema_version = schema_version
        # Of the texts, by row field and by measure. Those that are not named here go by their code points.
        self.orders = orders
        self.columns = columns if columns is not None else PivotColumns(())
        grand_total = groups.get(GRAND_TOTAL_CANONICAL_PATH)
        self.column_rows: Dict[str, int] = dict((grand_total and grand_total.column_rows) or {})
        self.size = sum(len(group.cells) for group in groups.values())  # how many cells there are
        # Cells whose value only the database can tell since a batch, as (pivot column, measure), by path.
        self.lost: Dict[str, Set[Tuple[str, str]]] = {}
        self.held: Optional["ViewState"] = None  # the last state that knew every value, as long as this one does not
        self.as_of = as_of  # the last moment (``freshness.now``) at which it was known to be the state of the table
        self.read_record = read_record  # selects the row images that belong to the view; None if only SQL can
        self.schema = schema  # of the table; None if the groups are only shown
        self._measures = [] if schema is None else [
            (m.alias, aggregation_of(m), field_of(m), m.weighted_field, average_scale(m, schema))
            for m in engine.base_measures]
        self._children: Dict[str, Dict[str, None]] = {}  # of each group, once they were asked for
        # By pivot columns, with or without subtotals.
        self._values: Dict[Tuple[Tuple[str, ...], bool], GroupValues] = {}

    @property
    def col_keys(self) -> Tuple[str, ...]:
        """The names of the pivot columns, in order. A view without column fields has none."""
        return tuple(sorted(name for name in self.column_rows if name))

    def values(self, col_keys: Sequence[str] = (), *, subtotals: bool = True) -> GroupValues:
        """The figures of the groups, computed when they are asked for: those of ``col_keys`` in place of the state's
        own pivot columns, which another state can have more of, and in a layout with or without ``subtotals``."""
        keys = tuple(col_keys) or self.col_keys or ("",)
        if (keys, subtotals) not in self._values:
            self._values[keys, subtotals] = GroupValues(self.engine, self.groups, keys, subtotals)
        return self._values[keys, subtotals]

    def children(self, path: str) -> Iterable[str]:
        """The groups right below ``path``."""
        if not self._children:
            self._children = defaultdict(dict)
            for group in self.groups.values():
                if group.parent_path is not None:
                    self._children[group.parent_path][group.canonical_path] = None
        return self._children.get(path, ())

    def put_in_order(self, orders: Mapping[str, LearnedOrder], ask: Ask) -> None:
        """Arrange the texts of the groups by the ``orders`` of a view. The database is asked where the new ones go."""
        texts: Dict[LearnedOrder, Set[str]] = defaultdict(set)
        levels = [orders.get(name) for name in self.fields]
        figures = {name: order for name, order in orders.items() if name not in self.fields}
        for group in self.groups.values():
            order = levels[len(group.path_values) - 1] if group.path_values else None
            if order is not None and isinstance(group.path_values[-1], str):
                texts[order].add(group.path_values[-1])
            for (_, alias), cell in group.cells.items() if figures else ():
                if alias in figures and isinstance(shown := cell.value(), str):
                    texts[figures[alias]].add(shown)
        for order, found in texts.items():
            order.learn(found, ask)
        self.orders = orders

    # ------------------------------------------------------------- changes

    def has(self, batch: CommittedChangeBatch) -> bool:
        """Whether the read that the state comes from, or a batch since then, brought the rows of ``batch`` already."""
        return batch.source_revision <= self.revision or (
            batch.transaction is not None and self.sight is not None and self.sight.snapshot.sees(batch.transaction))

    def has_all_of(self, other: "ViewState") -> bool:
        """Whether its read saw everything that the read of ``other`` saw, also what nobody has told yet."""
        return other.sight is None or self.sight is not None and self.sight.has_all_of(other.sight)

    def apply(self, batch: CommittedChangeBatch) -> Change:
        """Count the rows of ``batch``: all of them, or none if ``Undecided``, ``AmbiguousColumn`` or ``Unplaced`` is
        raised."""
        if self.has(batch):
            self.revision = max(self.revision, batch.source_revision)
            return Change({})
        if self.read_record is None:
            raise Undecided
        draft = _Draft(self)
        for old, new in batch.transitions:
            draft.replace(self.read_record(old) if old is not None else None,
                          self.read_record(new) if new is not None else None)
        if draft.unplaced:
            raise Unplaced(draft.unplaced)
        change = self._install(draft)
        self.revision = batch.source_revision
        return change

    def _install(self, draft: "_Draft") -> Change:
        lost = {path: draft.settle(group, self.lost.get(path, set())) for path, group in draft.groups.items()}
        held = self.copy() if any(lost.values()) and not self.lost else self.held
        self.children(GRAND_TOTAL_CANONICAL_PATH)  # the index has to exist before it is maintained
        children, other_columns = self._children, draft.columns.keys() != self.column_rows.keys()
        structure = other_columns
        for path, group in reversed(draft.groups.items()):  # what is below a group comes before it
            self.lost.pop(path, None)
            earlier, above = self.groups.get(path), group.parent_path
            self.size -= len(earlier.cells) if earlier is not None else 0
            if group.row_count <= 0 and above is not None:
                if earlier is not None:
                    structure = True
                    del self.groups[path], children[above][path]
                    children.pop(path, None)
                continue
            self.size += len(group.cells)
            if lost[path]:
                self.lost[path] = lost[path]
            if earlier is None and above is not None:
                structure = True
                children[above][path] = None
            self.groups[path] = group
        self.held = held if self.lost else None
        self.column_rows = draft.columns
        if other_columns:  # those of before are not asked for again
            self._values.clear()
        self._forget(draft.groups)
        return Change(draft.touched, structure)

    def _forget(self, paths: Iterable[str]) -> None:
        for values in self._values.values():
            values.forget(paths)

    def keep_figures_of(self, previous: "ViewState") -> bool:
        """Take the figures of ``previous`` for the same values, and tell whether anything else is different.

        A database adds doubles up in no fixed order, so two reads of the same rows can differ in the last digits.
        """
        other = self.groups.keys() != previous.groups.keys() or self.column_rows != previous.column_rows
        for path, group in self.groups.items():
            before = previous.groups.get(path)
            if before is None:
                continue
            other = other or group.row_count != before.row_count or group.cells.keys() != before.cells.keys()
            for key, cell in group.cells.items():
                shown = before.cells.get(key)
                if shown is None or shown is cell:
                    continue
                if _same_inputs(cell, shown):
                    group.cells[key] = shown
                else:
                    other = other or cell.nn_count != shown.nn_count or cell.value() != shown.value()
        return other

    def compared_with(self, baseline: "ViewState") -> "ViewState":
        """Use the baseline's figure for identical inputs before evaluating formulas and windows.

        The baseline and the live view are shared. Only this comparison sees the substituted cells.
        """
        result = self
        for path, group in self.groups.items():
            earlier = baseline.groups.get(path)
            if earlier is None:
                continue
            same = {key: old for key, cell in group.cells.items()
                    if _same_inputs(cell, old := earlier.cells.get(key)) and cell != old}
            if same:
                if result is self:
                    result = self.copy()
                result.groups[path] = replace(group, cells={**group.cells, **same})
        if self.held is not None:
            held = self.held.compared_with(baseline)
            if held is not self.held:
                result = self.copy() if result is self else result
                result.held = held
        return result

    def copy(self) -> "ViewState":
        """The state as it is now, whatever is counted in this one later."""
        copied = copy.copy(self)
        copied.groups, copied.column_rows = dict(self.groups), dict(self.column_rows)
        copied.lost = {path: set(cells) for path, cells in self.lost.items()}
        copied._children, copied._values = {}, {}
        return copied

    def adopt(self, other: "ViewState") -> Dict[str, Set[str]]:
        """Take the lost values from ``other``, a state of the same revision. Return where, like ``Change.touched``."""
        self.held = other.held or self.held
        found: Dict[str, Set[str]] = {}
        for path, keys in list(self.lost.items()):
            source, group = other.groups.get(path), self.groups[path]
            known = {key for key in keys if source is not None and key in source.cells and not source.cells[key].lost}
            if not known or source is None:
                continue
            self.groups[path] = replace(group, cells={**group.cells, **{key: source.cells[key] for key in known}})
            found[path] = {column for column, _ in known}
            self.lost[path] = keys - known
            if not self.lost[path]:
                del self.lost[path]
        if not self.lost:
            self.held = None
        self._forget(found)
        return found


class _Draft:
    """The groups that a batch touches, while it is applied."""

    def __init__(self, state: ViewState) -> None:
        self._state = state
        self.groups: Groups = {}
        self.columns = dict(state.column_rows)
        self.touched: Dict[str, Set[str]] = defaultdict(set)
        self.unplaced: Dict[LearnedOrder, Set[str]] = defaultdict(set)  # texts whose place is not known
        # The cells that this batch changed, one for each measure, by the path of the group and the pivot column.
        self._cells: Dict[str, Dict[str, List[Optional[SufficientStatCell]]]] = defaultdict(dict)
        self._found: Dict[Tuple[str, Any], GroupSufficientStats] = {}  # by the path above and the value

    def _group(self, above: Optional[GroupSufficientStats], value: Any) -> GroupSufficientStats:
        """The group of ``value`` right below ``above``. The values of a column are of one type, so equal ones are one
        group, whose path is written out once."""
        place = "" if above is None else above.canonical_path, value
        group = self._found.get(place)
        if group is None:
            path = (GRAND_TOTAL_CANONICAL_PATH if above is None
                    else CanonicalPathCodec.child(above.canonical_path, value))
            group = self._found[place] = self.groups.get(path) or self._open(path, above, value)
        return group

    def _open(self, path: str, above: Optional[GroupSufficientStats], value: Any) -> GroupSufficientStats:
        known = self._state.groups.get(path)
        if known is not None:
            group = replace(known, cells=dict(known.cells))
        elif above is not None:
            group = above.child(value)
            order = self._state.orders.get(self._state.fields[len(above.path_values)])
            if order is not None and isinstance(value, str) and value not in order.places:
                self.unplaced[order].add(value)
        else:
            group = GroupSufficientStats(path, ())
        self.groups[path] = group
        return group

    def replace(self, old: Optional[Mapping[str, Any]], new: Optional[Mapping[str, Any]]) -> None:
        """Take the row ``old`` out of its groups and count ``new`` in its own. None: the view has no such row.

        Where both are counted, a value that stays is not touched: a sum keeps its last digits, and an extremum stays
        known.
        """
        before, after, nothing = self._values(old), self._values(new), self._values(None)
        (column, groups), (new_column, new_groups) = self._place(old), self._place(new)
        both = 0
        if column == new_column:
            for left, entered in zip(groups, new_groups):
                if left is not entered:
                    break
                both += 1
        self._count(groups[:both], column, 0, before, after)
        self._count(groups[both:], column, -1, before, nothing)
        self._count(new_groups[both:], new_column, 1, nothing, after)
        if column != new_column:
            self._count_column(column, -1)
            self._count_column(new_column, 1)

    def _values(self, row: Optional[Mapping[str, Any]]) -> List[Tuple[Any, Any]]:
        """What the row brings to each measure: a value and its weight."""
        measures = self._state._measures
        if row is None:
            return [(None, None)] * len(measures)
        return [(row[field] if field else 1, row[weight] if weight else None) for _, _, field, weight, _ in measures]

    def _place(self, row: Optional[Mapping[str, Any]]) -> Tuple[Optional[str], List[GroupSufficientStats]]:
        """The pivot column of the row, and its groups from the grand total down."""
        if row is None:
            return None, []
        groups = [self._group(None, None)]
        for name in self._state.fields:
            groups.append(self._group(groups[-1], row[name]))
        return self._state.columns.key(row), groups

    def _count_column(self, column: Optional[str], more: int) -> None:
        if column is not None:
            rows = self.columns.pop(column, 0) + more
            if rows > 0:
                self.columns[column] = rows

    def _count(
        self, groups: List[GroupSufficientStats], column: Optional[str], more: int,
        before: List[Tuple[Any, Any]], after: List[Tuple[Any, Any]],
    ) -> None:
        """Count ``more`` rows in each of ``groups``, and the values ``after`` in place of those ``before``."""
        if not groups or column is None:
            return
        changes = [(at, *old, *new) for at, (old, new) in enumerate(zip(before, after)) if old != new]
        for group in groups:
            group.row_count += more
            self.touched[group.canonical_path].add(column)
            cells = self._cells[group.canonical_path].setdefault(column, [None] * len(before))
            for at, value, weight, new_value, new_weight in changes:
                cell = cells[at] or self._change(group, column, cells, at)
                cell.remove(value, weight)
                cell.add(new_value, new_weight)

    def _change(
        self, group: GroupSufficientStats, column: str, cells: List[Optional[SufficientStatCell]], at: int
    ) -> SufficientStatCell:
        """The cell of one measure, which this batch may change from now on."""
        alias, agg, _, _, scale = self._state._measures[at]
        known = group.cells.get((column, alias))
        cell = known.clone() if known is not None else SufficientStatCell.empty(agg, scale)
        group.cells[column, alias] = cells[at] = cell
        return cell

    def settle(self, group: GroupSufficientStats, lost: Set[Tuple[str, str]]) -> Set[Tuple[str, str]]:
        """Drop the cells of ``group`` that have no value left. Return those that are lost, if ``lost`` were before."""
        lost = set(lost)
        for column, cells in self._cells[group.canonical_path].items():
            for (alias, *_), cell in zip(self._state._measures, cells):
                if cell is None:
                    continue
                lost.discard((column, alias))
                if cell.nn_count <= 0:
                    del group.cells[column, alias]
                elif cell.lost:
                    lost.add((column, alias))
        return lost
