"""The figures of a live view, and the rows that each of its viewers sees.

Every figure belongs to one committed state. The state in memory is the newest. The figures that only the database
computes belong to its last read of them, and a figure that a change made unknown, such as the smallest value when it is
removed, to the last state that knew them all: both are *syncing* while a newer change concerns them. What is computed
from several figures (a formula, a percentage, a rank) takes all of them from one state.
"""

from __future__ import annotations

from dataclasses import replace
from decimal import Decimal
from typing import (
    Any, Callable, Collection, Dict, FrozenSet, Iterable, List, Mapping, NamedTuple, Optional, Sequence, Set, Tuple,
    Union,
)

from ..core.identity import GRAND_TOTAL_CANONICAL_PATH, GRAND_TOTAL_DISPLAY_PATH, CanonicalPathCodec
from ..core.ir import SortKey
from ..core.physical.union_all import days_of_tenor
from ..core.shares import share_of, whole
from ..streaming.exact_measure_engine import (
    HIDDEN_MEASURE_PREFIX,
    ROW_TOTAL_COL_KEY,
    DependencyScope,
    ExactMeasureEngine,
    GroupSufficientStats,
    column_prefix,
    normalize_numeric,
    numeric_magnitude,
    numeric_opposite,
)
from ..transport.core_bridge import RowOrder, ViewOrder, view_order
from ..types.pivot_spec import Measure, PivotSpec, sort_rules
from .state import ViewState

__all__ = ["Arrangement", "Figures", "FromDatabase", "ShownRows", "with_sort_keys"]

Row = Dict[str, Any]
Figure = Tuple[str, str]  # a pivot column and a measure

_NOTHING: FrozenSet[str] = frozenset()


class FromDatabase(NamedTuple):
    """The measures that only the database computes, as they were in its last read of them."""

    engine: ExactMeasureEngine  # with the measures that their formulas need
    shown: Collection[str]  # the measures that the view takes from here
    state: Optional[ViewState]  # None before the first read
    current: bool  # nothing changed in the view since, or nobody will read them any more
    # The pivot columns of a group whose rows changed since; None if that is not known.
    changed: Callable[[str], Optional[Collection[str]]]


class _Part:
    """The figures that one state gives, for the pivot columns ``col_keys`` or else for its own."""

    def __init__(self, state: ViewState, col_keys: Sequence[str] = (), *, subtotals: bool) -> None:
        self.state = state
        self.col_keys = tuple(col_keys) or state.col_keys
        self._values = state.values(col_keys, subtotals=subtotals)

    def rows(
        self, paths: Sequence[str], behind: Dict[str, Set[str]], finished: bool,
        earlier: Optional["Arrangement"] = None,
    ) -> Dict[str, Row]:
        """Those of ``paths`` that the state has: the children of one group, in the order that they are shown in.

        ``behind`` names the columns of a row that are not up to date; what is computed from them is added.
        ``earlier``: the state is an earlier one, whose rows may have been others, in another order.
        """
        groups, engine = self.state.groups, self.state.engine
        rows = {path: self._values.row(path) for path in paths if path in groups}
        if finished and rows and engine.finishes_rows:
            above, ordered = groups[next(iter(rows))].parent_path, True
            if earlier is not None and engine.has_sibling_windows and above is not None:
                # Siblings that are not there any more had their part in the ranks and the running figures.
                siblings = earlier.of_earlier(self, above)
                ordered = siblings is not None
                rows = {path: rows[path] if path in rows else self._values.row(path)
                        for path in siblings or self.state.children(above)}
            engine.finish_rows(
                list(rows.values()), [behind.setdefault(path, set()) for path in rows],
                [dict(zip(self.state.fields, groups[path].path_values)) for path in rows], ordered=ordered)
        return rows

    def value(self, path: str, figure: Figure) -> Any:
        """A figure before percentages; None if the state does not have it."""
        key, alias = figure
        values = self._values.over_columns(path) if key == ROW_TOTAL_COL_KEY else self._values.raw(path).get(key)
        return values.get(alias) if values else None


class Figures:
    """The figures of a view at one moment: until its state changes."""

    def __init__(
        self, state: ViewState, *, col_keys: Sequence[str] = (), database: Optional[FromDatabase] = None,
        subtotals: bool = True,
    ) -> None:
        """``subtotals``: False for a layout in which only the deepest groups and the grand total have a row."""
        self.state = state
        self.col_keys = tuple(col_keys) or state.col_keys
        keys = self.col_keys or ("",)
        self.shown_keys = (*keys, ROW_TOTAL_COL_KEY) if state.engine.row_totals and keys != ("",) else keys
        self._memory = _Part(state, keys, subtotals=subtotals)
        # A previous state needs its own columns, including those that have disappeared, to compute its
        # percentages and formulas. Only the result is projected onto the columns on screen.
        self._held = _Part(state.held, subtotals=subtotals) if state.held is not None else None
        self._database = database if database is not None and database.shown else None
        self._read = None
        self.needs_siblings = state.engine.has_sibling_windows or (
            self._database is not None and self._database.engine.has_sibling_windows)
        # A figure that depends on other groups is unknown everywhere if it is anywhere.
        self._lost_measures = {alias for figures in state.lost.values() for _, alias in figures
                               if _depends_on_others(state.engine, alias)}
        self._lost_everywhere = self._columns(self._lost_measures)
        self._from_database: Set[str] = set()
        self._read_columns: List[Tuple[str, str, bool]] = []
        if self._database is not None:
            engine, shown = self._database.engine, self._database.shown
            if self._database.state is not None:
                self._read = _Part(
                    self._database.state, keys if self._database.current else (), subtotals=subtotals)
                if not self._database.current:
                    old_keys = self._database.state.col_keys or ("",)
                    # A new column has no values yet, even where SQL will find NULL. A disappearing
                    # column can still be an input of a formula from the last read.
                    changed = set(keys) ^ set(old_keys)
                    inputs = dict.fromkeys((*self.shown_keys, *old_keys))
                    self._read_columns = [
                        (f"{column_prefix(key)}{alias}", key, key in changed or _depends_on_others(engine, alias))
                        for alias in engine.graph.by_alias for key in inputs]
            self._from_database = self._columns(alias for alias in engine.graph.by_alias if alias in shown) | {
                alias for alias in engine.column_formulas.by_alias if alias in shown}

    def _columns(self, aliases: Iterable[str], keys: Optional[Sequence[str]] = None) -> Set[str]:
        """The output columns of measures, without those that only feed a formula."""
        return {f"{column_prefix(key)}{alias}" for alias in aliases if not alias.startswith(HIDDEN_MEASURE_PREFIX)
                for key in (self.shown_keys if keys is None else keys)}

    def rows(
        self, paths: Sequence[str], arrangement: "Arrangement", *, finished: bool = True,
    ) -> List[Tuple[Row, FrozenSet[str]]]:
        """The figures of ``paths`` by output column, each with those that are syncing. One that is not known at all is
        left out: it is an empty value only if it never will be.

        ``paths`` are the children of one group in the order that ``arrangement`` gives them, or the grand total alone.
        ``finished``: with the ranks, running figures and column formulas, which need that order.
        """
        behind = {path: self._unknown(path) for path in paths} if self.state.lost else {}
        shown = self._memory.rows(paths, behind, finished)
        held = self._held.rows(paths, {}, finished, arrangement) if self._held is not None else {}
        read = self._read_rows(paths, arrangement, finished)
        found: List[Tuple[Row, FrozenSet[str]]] = []
        for path in paths:
            if path not in shown:
                found.append(({}, _NOTHING))
                continue
            row, syncing = shown[path], behind.get(path) or set()
            for column in syncing:
                if column in held.get(path, ()):
                    row[column] = held[path][column]
                else:
                    row.pop(column, None)
            if read is not None:
                figures, older = read[path]
                row.update(figures)
                syncing = syncing | older
            found.append((row, frozenset(syncing) if syncing else _NOTHING))
        return found

    def _unknown(self, path: str) -> Set[str]:
        """The columns of a row that the state in memory does not know since a change."""
        unknown, readers = set(self._lost_everywhere), self.state.engine.graph.readers
        for key, alias in self.state.lost.get(path, ()):
            keys = (key, ROW_TOTAL_COL_KEY) if self.state.engine.row_totals else (key,)
            unknown |= self._columns((alias, *readers[alias]), keys)
        return unknown

    def _read_rows(
        self, paths: Sequence[str], arrangement: "Arrangement", finished: bool,
    ) -> Optional[Dict[str, Tuple[Row, Set[str]]]]:
        """What the last read of the database gives to each row, and which of it is syncing."""
        if self._database is None:
            return None
        nothing: Tuple[Row, Set[str]] = ({}, self._from_database)
        if self._read is None:
            if self._database.current:
                nothing = dict.fromkeys(self._from_database), set()
            return {path: nothing for path in paths}
        behind = {} if self._database.current else {path: self._changed_columns(path) for path in paths}
        rows = self._read.rows(paths, behind, finished, None if self._database.current else arrangement)
        return {path: ({column: value for column, value in rows[path].items() if column in self._from_database},
                       behind.get(path, set()) & self._from_database) if path in rows else nothing for path in paths}

    def _changed_columns(self, path: str) -> Set[str]:
        changed = self._database.changed(path) if self._database is not None else None
        return {column for column, key, on_others in self._read_columns
                if changed is None or on_others or key in changed or (key == ROW_TOTAL_COL_KEY and changed)}

    # ------------------------------------------------------------- what rows are ordered by

    def places(self) -> Dict[str, Mapping[str, int]]:
        """Where the database puts the texts of each row field and each measure. One that is not here goes by code
        points."""
        return {name: order.places for name, order in self.state.orders.items()}

    def is_known(self, alias: str) -> bool:
        """False if ``alias`` is a measure that only the database computes, and that it never has."""
        return self._read is not None or self._database is None or alias not in self._database.shown

    def value(self, path: str, figure: Figure) -> Any:
        """A figure before percentages, from the state that the shown one belongs to."""
        key, alias = figure
        part: Optional[_Part] = self._memory
        if self._database is not None and alias in self._database.shown:
            part = self._read
        elif alias in self._lost_measures or any(
                 key in (column, ROW_TOTAL_COL_KEY)
                 and (alias == lost or alias in self.state.engine.graph.readers[lost])
                 for column, lost in self.state.lost.get(path, ())):
            part = self._held
        return part.value(path, figure) if part is not None else None


def _sort_key(field: str) -> str:
    """The name of the hidden measure that members are ordered by: no column has such a name."""
    return f"{HIDDEN_MEASURE_PREFIX}\0{field}"


def with_sort_keys(spec: PivotSpec, schema: Any) -> PivotSpec:
    """``spec`` with what its rows are ordered by and do not show: the least value of another column
    (``SortKey.by``)."""
    if not (spec.sort or spec.custom_dimensions):
        return spec
    fields = dict.fromkeys(by.key.by for by in view_order(spec, schema, sort=sort_rules(spec)).sort if by.key.by)
    hidden = [Measure(field=field, agg="min", alias=_sort_key(field)) for field in fields]
    return replace(spec, measures=[*(spec.measures or []), *hidden]) if hidden else spec


def _depends_on_others(engine: ExactMeasureEngine, alias: str) -> bool:
    return engine.graph.scope[alias] != DependencyScope.SCOPE_SELF


class Arrangement:
    """The groups of a view as one viewer sees them: their order, by the rules of the main table, and which are open."""

    def __init__(self, order: ViewOrder, figures: Figures, *, locked: Optional[Sequence[str]] = None) -> None:
        """``locked``: the order of the rows that were shown before, which stays. Another row comes after them."""
        self._order, self._figures = order, figures
        self._fields, self._places = figures.state.fields, figures.places()
        self._rank = None if locked is None else {path: index for index, path in enumerate(locked)}

    @property
    def is_known(self) -> bool:
        """False while groups are to be ordered by a figure that was never read."""
        return all(by.key.field in self._fields or self._figures.is_known(by.key.field) for by in self._order.sort)

    def paths(
        self, groups: Mapping[str, GroupSufficientStats], children: Callable[[str], Iterable[str]],
        arrange: Callable[..., List[GroupSufficientStats]],
    ) -> List[str]:
        """The rows that the viewer has of ``groups``, from the first to the last, without the grand total.

        ``children`` gives the groups right below one, in their order. ``arrange`` is :meth:`arrange`, or what a caller
        does with its result.
        """
        position, deepest = self._order.subtotals, len(self._fields)
        if position == "none":
            return [group.canonical_path for group in arrange(
                (group for group in groups.values() if len(group.path_values) == deepest > 0), flat=True)]
        found: List[str] = []

        def walk(above: str) -> None:
            for path in children(above):
                if position == "before":
                    found.append(path)
                if self.is_open(groups[path]):
                    walk(path)
                if position == "after":
                    found.append(path)

        walk(GRAND_TOTAL_CANONICAL_PATH)
        return found

    def is_open(self, group: GroupSufficientStats) -> bool:
        """Whether the groups below ``group`` are shown."""
        if len(group.path_values) >= len(self._fields):
            return False
        opened = self._order.expanded
        return group.path_values not in self._order.collapsed if opened is None else group.path_values in opened

    def of_earlier(self, part: _Part, above: str) -> Optional[List[str]]:
        """The children of ``above`` in an earlier state, as the viewer saw them. None if that is not known any more:
        one of them has left the locked order, or the state does not have what they are ordered by."""
        siblings = [part.state.groups[path] for path in part.state.children(above)]
        if self._rank is not None:
            if any(group.canonical_path not in self._rank for group in siblings):
                return None
        elif not all(self._ordered_by(by.key) in (None, *part.state.engine.graph.by_alias) for by in self._order.sort):
            return None
        return [group.canonical_path for group in self.arrange(siblings, figures=part)]

    def _ordered_by(self, key: SortKey) -> Optional[str]:
        """The measure whose value ``key`` orders groups by. None: the members themselves."""
        if key.field not in self._fields:
            return key.field
        return _sort_key(key.by) if key.by else None

    def arrange(
        self, groups: Iterable[GroupSufficientStats], *, flat: bool = False,
        figures: Union[Figures, _Part, None] = None,
    ) -> List[GroupSufficientStats]:
        """``groups`` in their order, by the figures of the view or by those given. They are the children of one group,
        or, if ``flat``, all the deepest groups of the view as one list (REQ-LAYOUT-002)."""
        if self._rank is not None:
            rank = self._rank
            return sorted(groups, key=lambda group: (
                group.canonical_path not in rank, rank.get(group.canonical_path, 0), group.display_path()))
        ordered = sorted(groups, key=self._by_all_members() if flat else self._by_member)
        if not ordered:
            return ordered
        deepest = len(ordered[0].path_values)
        for by in reversed(self._order.sort):  # the first key decides, so it sorts last
            key = by.key
            level = self._fields.index(key.field) + 1 if key.field in self._fields else deepest
            if level != deepest and not flat:
                continue
            of_member: Dict[Tuple[Any, ...], Any] = {}  # of the groups above the deepest ones
            present: List[Tuple[Any, GroupSufficientStats]] = []
            missing: List[GroupSufficientStats] = []
            for group in ordered:
                members = group.path_values[:level]
                if level == deepest:
                    value = self._value(group.canonical_path, members[-1], by, figures or self._figures)
                elif members in of_member:
                    value = of_member[members]
                else:
                    value = of_member[members] = self._value(
                        CanonicalPathCodec.encode(members), members[-1], by, figures or self._figures)
                if value is None:
                    missing.append(group)
                else:
                    magnitude = key.absolute and isinstance(value, (int, float, Decimal))
                    present.append((numeric_magnitude(value) if magnitude else value, group))
            present.sort(key=lambda pair: pair[0], reverse=key.desc)
            found = [group for _, group in present]
            ordered = missing + found if key.nulls_first else found + missing
        return ordered

    def _value(self, path: str, member: Any, by: RowOrder, figures: Union[Figures, _Part]) -> Any:
        """What ``by`` orders the group at ``path`` by, which is that of ``member`` in the one above it."""
        key, columns, measure = by.key, figures.col_keys, self._ordered_by(by.key)
        if key.field not in self._fields:
            own = (ROW_TOTAL_COL_KEY if columns else "", key.field)
            figure = own if by.column is None else (by.column, key.field)
            value = self._placed(key.field, figures.value(path, figure))
            if by.share is None or value is None:
                return value
            if by.share == "row":  # each row is the whole of itself: these are ordered by their values
                return value if figure == own else share_of(value, whole(figures.value(path, own)))
            total = whole(figures.value(GRAND_TOTAL_CANONICAL_PATH, figure if by.share == "column" else own))
            return None if total is None else value if total > 0 else numeric_opposite(value)
        if measure is not None:  # the least value of another column over the rows of the member
            values = [self._placed(measure, figures.value(path, (name, measure))) for name in columns or ("",)]
            return min((value for value in values if value is not None), default=None)
        if key.semantic == "tenor" and isinstance(member, str):
            return days_of_tenor(member)
        return self._placed(key.field, member)

    def _by_member(self, group: GroupSufficientStats) -> Tuple[bool, Any, str]:
        value = self._placed(self._fields[len(group.path_values) - 1], group.path_values[-1])
        return value is None, value, group.canonical_path

    def _by_all_members(self) -> Callable[[GroupSufficientStats], List[Any]]:
        """By the member of the first level, then by that of the second one, and so on."""
        known: List[Dict[Any, Tuple[bool, Any]]] = [{} for _ in self._fields]

        def key(group: GroupSufficientStats) -> List[Any]:
            found: List[Any] = []
            for name, values, member in zip(self._fields, known, group.path_values):
                if member not in values:
                    values[member] = member is None, self._placed(name, member)
                found.append(values[member])
            return [*found, group.canonical_path]

        return key

    def _placed(self, name: str, value: Any) -> Any:
        """``value``, of a row field or a measure, as the database compares it."""
        places = self._places.get(name)
        if places is None or not isinstance(value, str):
            return normalize_numeric(value)
        place = places.get(value)
        return (True, 0, value) if place is None else (False, place, "")  # one that it was not asked about goes last


class ShownRows:
    """The rows of one viewer. A row is made when it is asked for."""

    def __init__(self, figures: Figures, arrangement: Arrangement) -> None:
        self._figures, self._arrangement = figures, arrangement
        self._children: Dict[str, List[str]] = {}  # of each group, in order, once they were asked for
        self._made: Dict[str, Row] = {}
        self.paths = arrangement.paths(figures.state.groups, self._below, arrangement.arrange)

    def _below(self, above: str) -> List[str]:
        if above not in self._children:
            state = self._figures.state
            self._children[above] = [group.canonical_path for group in self._arrangement.arrange(
                state.groups[path] for path in state.children(above))]
        return self._children[above]

    def window(self, start: int = 0, stop: Optional[int] = None) -> List[Row]:
        """The rows from ``start`` up to ``stop``, which is not one of them."""
        return [self._row(path) for path in self.paths[start:stop]]

    def at(self, paths: Iterable[str]) -> List[Row]:
        """The rows of ``paths``, open or not, without those that the view does not have."""
        groups = self._figures.state.groups
        return [self._row(path) for path in paths if path in groups]

    def total(self) -> Optional[Row]:
        """The grand total."""
        if GRAND_TOTAL_CANONICAL_PATH not in self._figures.state.groups:
            return None
        (figures, syncing), = self._figures.rows([GRAND_TOTAL_CANONICAL_PATH], self._arrangement)
        return {"_canonicalPath": GRAND_TOTAL_CANONICAL_PATH, "_path": GRAND_TOTAL_DISPLAY_PATH, "_id": "Grand Total",
                "_isTotal": True, "depth": 0, **({"_syncing": syncing} if syncing else {}), **figures}

    def _row(self, path: str) -> Row:
        if path not in self._made:
            above = str(self._figures.state.groups[path].parent_path)
            # Ranks and running figures need all the children of a group in order. The others need their own row.
            together = self._below(above) if self._figures.needs_siblings else [path]
            for sibling, (figures, syncing) in zip(together, self._figures.rows(together, self._arrangement)):
                self._made[sibling] = self._with_members(self._figures.state.groups[sibling], figures, syncing)
        return self._made[path]

    def _with_members(self, group: GroupSufficientStats, figures: Row, syncing: FrozenSet[str]) -> Row:
        fields, member = self._figures.state.fields, group.path_values[-1]
        return {
            "_canonicalPath": group.canonical_path,
            "_path": group.display_path(),
            "_id": "" if member is None else str(member),
            "_isTotal": False,
            "depth": len(group.path_values) - 1,
            "_has_children": len(group.path_values) < len(fields),
            **({"_syncing": syncing} if syncing else {}), **figures, **dict(zip(fields, group.path_values)),
        }
