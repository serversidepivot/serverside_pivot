"""The rows of a report (REQ-RPT).

The definition of a report is a tree of levels: a field, the order of its groups, how many of them are shown, and the
level that opens below each one. Every open level is a request of the table, for the groups of its field among the
records of its parent. So its groups, figures, order, columns and rights are those of the table, and so is the row
"Other": the total of the request of its level, without the groups that are shown.
"""

from __future__ import annotations

from dataclasses import replace
from functools import cached_property
import math
from typing import Any, AsyncIterator, Callable, Dict, List, NamedTuple, Optional, Sequence, Set, Tuple

from ..answer_limits import row_count
from ..core.identity import GRAND_TOTAL_CANONICAL_PATH, CanonicalPathCodec
from ..core.registry import type_family
from ..hierarchy_rows import (
    COLLAPSED_PATH_TOKEN, EXPAND_ALL_TOKEN, HIERARCHY_PATH_SEPARATOR, compute_hierarchy_color_scale_stats,
)
from ..transport.core_bridge import GRID_PATH_PREFIX, CoreUnsupported, _coerce as coerce, row_key_members
from ..transport.filters import view_filters
from ..types.pivot_spec import share_named
from ..types.tanstack import TanStackRequest, TanStackResponse
from .models import PivotRequestContext, PivotViewState
from .report_service import RuntimeReportService as Definition
from .report_shares import ReportShares
from .request_factory import RuntimeRequestFactory

_PART = 100  # rows: the adapter keeps parts of this size
_MOST = 10_000  # rows that are read at once
_FEW = 4  # open groups of a level: each of them can say itself how many rows are below it
_FIRST_COLUMNS = 24  # that the table shows as long as the page has not said which it wants
_ROW_TOTAL = "__RowTotal__"
_OTHER = "__other__"  # nosec B105 - the member of the row "Other" in its path
_NUMBERS = ("integer", "floating", "decimal")

_Node = Dict[str, Any]  # a level of the definition (``RuntimeReportService.report_root``)
_Row = Dict[str, Any]
_Key = Tuple[Optional[str], ...]  # the members in the id of a row, from some level on


class _Place(NamedTuple):
    """The groups that are open above a level."""

    fields: Tuple[str, ...] = ()
    members: Tuple[Any, ...] = ()
    path: Tuple[str, ...] = ()  # the members as the table writes them
    key: str = GRAND_TOTAL_CANONICAL_PATH

    def below(self, field: str, member: Any, text: str) -> "_Place":
        return _Place((*self.fields, field), (*self.members, member), (*self.path, text),
                      CanonicalPathCodec.child(self.key, member))

    @property
    def values(self) -> Dict[str, Any]:
        return dict(zip(self.fields, self.members))


class _Open:
    """Which groups of a level are open: those that one of the ``keys`` names, or all but these."""

    def __init__(self, keys: Sequence[_Key], all_but: bool, family: str) -> None:
        self._all_but = all_but
        self._named: Set[Any] = set()
        self._below: Dict[Any, List[_Key]] = {}
        for text, *below in keys:
            try:
                member = None if text is None else coerce(text, family)
            except CoreUnsupported:
                continue  # of another type: it names no group of this level
            if below:
                self._below.setdefault(member, []).append(tuple(below))
            else:
                self._named.add(member)
        self._to_find = set(self._named)

    @staticmethod
    def keys(paths: Sequence[Sequence[str]], all_but: bool) -> List[_Key]:
        """The keys in ``paths``: the ids that the grid gives its rows, as the request factory splits them."""
        keys: List[_Key] = []
        for path in paths:
            if (path[0] == COLLAPSED_PATH_TOKEN) == all_but:
                key = tuple(path[1:] if all_but else path)
                try:
                    keys.append(row_key_members(key[0]) if key and key[0].startswith(GRID_PATH_PREFIX) else key)
                except CoreUnsupported:
                    continue  # it names no row
        return [key for key in keys if key]

    def take(self, member: Any) -> bool:
        """Whether a group is open. Each one is asked for once."""
        self._to_find.discard(member)
        return (member in self._named) != self._all_but

    @property
    def unfinished(self) -> bool:
        """Whether a group that was not asked for yet can be open."""
        return self._all_but or bool(self._to_find)

    @property
    def members(self) -> Optional[List[Any]]:
        """The groups that can be open, None: all of the level."""
        return None if self._all_but else list(self._named)

    def below(self, member: Any) -> List[_Key]:
        return self._below.get(member, [])


class _Level:
    """The groups of one level below a place, read in parts."""

    def __init__(self, report: "ReportRows", node: _Node, place: _Place) -> None:
        self._report, self.node, self.place = report, node, place
        self.fields = (*place.fields, node["field"])
        self.request = report.request(node, place)
        self.size: float = math.inf  # how many groups there are, once some of them were read
        self.members: Dict[int, Any] = {}
        self._compared = report.compared(node, place)
        self._start, self._rows, self._ids = 0, [], frozenset()  # type: ignore[var-annotated]
        self._figures: Optional[Dict[str, _Row]] = None
        self._below: Dict[str, Callable[[str], Optional[int]]] = {}

    async def rows_from(self, index: int, wanted: float) -> List[_Row]:
        """Its rows from ``index`` on, as many as are ``wanted``, in whole parts."""
        if not self._start <= index < self._start + len(self._rows):
            part = self._report.part
            first = index - index % part
            last = math.ceil(min(index + wanted, first + self._report.most) / part) * part - 1
            if self.node["topN"] and not self.node.get("filters"):
                last = min(last, self.node["topN"] - 1)
            answer, self._rows = await self._report.groups(self.request, first, last)
            self._start, self._figures = first, None
            self._ids = frozenset(column.get("id") for column in answer.columns or [])
            self.size = answer.total_rows - bool(self.request.totals)
            if index >= first + len(self._rows):  # groups can go while a report is read
                self.size = min(self.size, index)
            if self.node["topN"] or self.node.get("filters"):  # for the row "Other"
                self.members.update((first + at, self.member(row)) for at, row in enumerate(self._rows))
        return self._rows[index - self._start:]

    @staticmethod
    def member(row: _Row) -> Any:
        return CanonicalPathCodec.decode(row["_rowKey"])[0]

    def place_of(self, row: _Row) -> _Place:
        """Where the level below a group is."""
        return self.place.below(self.node["field"], self.member(row), row["_path"])

    async def facts(self, row: _Row) -> _Row:
        """What a condition compares: the groups above, the group, and figures of the whole row, by the names that the
        definition gives them."""
        missing = sorted({*self._compared.values()} - self._ids)
        if missing and self._figures is None:  # they are not among the columns that the page wants
            self._figures = await self._report.figures(self.request, self._start, len(self._rows), missing)
        known = {**row, **self._figures.get(row["_rowKey"], {})} if self._figures else row
        return {**self.place.values, **row, **{name: known.get(column) for name, column in self._compared.items()}}

    async def rows_below(self, row: _Row, child: _Node, opened: _Open) -> Optional[int]:
        """How many rows the level ``child`` has below one of the open groups, as long as none of its own is open.
        One request counts for all of them. None: that level has to say it itself."""
        members, field = opened.members, child["field"]
        if child.get("filters") or (self.size if members is None else len(members)) <= _FEW:
            return None
        if field not in self._below:
            self._below[field] = await self._report.groups_below(self, field, members)
        size, most = self._below[field](row["_rowKey"]), child["topN"] or math.inf
        return None if size is None else int(min(size, most)) + (size > most and child["format"]["showSubtotal"])


class ReportRows:
    """One reading of a report: what a page shows of it, or all of it for an export."""

    def __init__(self, adapter: Any, request: TanStackRequest, state: PivotViewState, context: PivotRequestContext,
                 root: _Node, expanded_paths: Sequence[Sequence[str]], *, columns: Optional[Sequence[str]] = None,
                 part: Optional[int] = None) -> None:
        """``columns`` are the ids of those that are wanted, None: the ones that ``context`` says. ``part``: read no
        more rows than this at once."""
        self._adapter, self._state, self._context, self._root = adapter, state, context, root
        self._ids = list(columns) if columns else None
        self.part, self.most = part or _PART, part or _MOST
        self._all_but = [EXPAND_ALL_TOKEN] in expanded_paths
        self._keys = _Open.keys(expanded_paths, self._all_but)
        self._measures = [column for column in RuntimeRequestFactory.build_columns([], [], state.val_configs)
                          if column.get("aggregationFn") or column.get("isFormula")]
        self._shares = ReportShares(self._measures)
        self._ranks = [column["id"] for column in self._measures  # there are none with pivot columns
                       if column.get("windowFn") and not share_named(column["windowFn"])]
        self._fields = Definition.report_fields(root)
        self._conditions = view_filters(request.filters, search_in=self._fields)
        self._base = replace(
            request, include_subtotals=True, group_allow_unbalanced=False, unbalanced_values=None, locate_path=None,
            include_source_rows=False, global_filter=None, full_export=False,
            pagination={"pageIndex": 0, "pageSize": _PART})
        self._first, self._last = 0.0, math.inf  # the rows that are wanted
        self._at = 0  # the place of the next row
        self._answer: Optional[TanStackResponse] = None  # the first one: it has the columns
        self._total: Optional[_Row] = None
        self._errors: Dict[str, str] = {}
        self.columns_changed = False  # since the first answer

    # ------------------------------------------------------------------------------------------- what is asked for

    async def window(self) -> TanStackResponse:
        """The rows that the page wants, and how many there are."""
        context = self._context
        if context.viewport_active and context.end_row is not None:
            self._first, self._last = max(context.start_row, 0), context.end_row
        else:
            self._last = row_count(None) - 1
        rows = [row async for row in self._rows(with_total=context.include_grand_total)]
        return self._page(rows, total_rows=self._at, color_scale_stats=compute_hierarchy_color_scale_stats(
            [row for row in rows if not row.get("_isOther")], self._fields, self._state.col_fields))

    async def pages(self) -> AsyncIterator[TanStackResponse]:
        """All rows, a part at a time."""
        rows: List[_Row] = []
        async for row in self._rows():
            if len(rows) == self.part:
                yield self._page(rows)
                rows = []
            rows.append(row)
        yield self._page(rows)

    def _page(self, rows: List[_Row], **more: Any) -> TanStackResponse:
        answer = self._answer or TanStackResponse(data=[], columns=[])
        return TanStackResponse(
            data=rows, columns=[column for column in answer.columns or [] if not column.get("_isImplicitFormulaRef")],
            version=self._base.version, col_schema=answer.col_schema, layout_revision=answer.layout_revision,
            formula_errors=self._errors or None, **more)

    # ------------------------------------------------------------------------------------------- the walk

    async def _rows(self, with_total: bool = False) -> AsyncIterator[_Row]:
        """The wanted rows, the total of the report after the others."""
        async for row in self._level(self._root, _Place(), self._keys):
            yield row
        if self._total is not None:
            if with_total or self._first <= self._at <= self._last:
                yield self._total
            self._at += 1

    async def _level(self, node: _Node, place: _Place, keys: Sequence[_Key]) -> AsyncIterator[_Row]:
        """The wanted rows of a level with those that are open below them. All of them are counted."""
        level = _Level(self, node, place)
        condition, most = node.get("filters"), node["topN"] or math.inf
        opened = _Open(keys, self._all_but, self._family(node["field"])) if self._opens(
            node, place.fields, keys) else _Open([], False, "")
        index, kept, reach = 0, [], self.part  # type: ignore[var-annotated]
        # Each group counts as long as a condition chooses among them, or one that is open is still to be found.
        while (condition or opened.unfinished) and index < level.size and len(kept) < most:
            for row in await level.rows_from(index, reach):
                if len(kept) == most:
                    break
                index += 1
                if condition and not Definition._evaluate_report_condition(condition, await level.facts(row)):
                    continue
                kept.append(index - 1)
                member, wanted = level.member(row), self._is_wanted(self._at)
                is_open = opened.take(member)
                self._at += 1
                if not (is_open or wanted):
                    continue
                branch, child = await self._child(level, row, member)
                if wanted:
                    yield self._shown(level, row, branch, child, is_open)
                if is_open and child:
                    keys_below, passed = opened.below(member), None
                    if not (self._is_wanted(self._at) or self._opens(child, level.fields, keys_below)):
                        passed = await level.rows_below(row, child, opened)
                    if passed is not None and (self._at > self._last or self._at + passed <= self._first):
                        self._at += passed
                        continue
                    async for under in self._level(child, level.place_of(row), keys_below):
                        yield under
            reach = min(reach * 10, self.most)
        if not condition:  # the others are closed: a row each
            ahead = max(self._first - self._at, 0)
            if level.size == math.inf:  # nothing was read yet
                is_near = index + ahead < most and self._at <= self._last
                await level.rows_from(*(int(index + ahead), self._last - self._at - ahead + 1) if is_near else (0, 1))
            end = max(index, int(min(level.size, most)))
            index, self._at = index + int(min(ahead, end - index)), self._at + int(min(ahead, end - index))
            while index < end and self._at <= self._last:
                rows = await level.rows_from(index, self._last - self._at + 1)
                end = max(index, int(min(level.size, most)))
                for row in rows[:end - index]:
                    if self._at > self._last:
                        break
                    yield self._shown(level, row, *await self._child(level, row, level.member(row)), False)
                    index, self._at = index + 1, self._at + 1
            self._at += end - index
            kept = range(end)
        left = int(level.size) - len(kept)
        if left > 0 and node["format"]["showSubtotal"]:
            if self._is_wanted(self._at):
                yield await self._other(level, kept, left)
            self._at += 1

    def _is_wanted(self, at: float) -> bool:
        return self._first <= at <= self._last

    def _opens(self, node: _Node, above: Sequence[str], keys: Sequence[_Key]) -> bool:
        """Whether a group of a level can be open."""
        return bool(keys or self._all_but) and bool(
            node.get("defaultChild") or node.get("childrenByValue") or node.get("branches")
            or self._measure_level((*above, node["field"])))

    async def _child(self, level: _Level, row: _Row, member: Any) -> Tuple[Optional[_Node], Optional[_Node]]:
        """The branch of a level that a group takes, and the level below the group."""
        node = level.node
        facts = await level.facts(row) if node.get("branches") else row
        return (Definition._get_branching_report_branch(node, facts),
                Definition._get_branching_report_child(node, member, facts) or self._measure_level(level.fields))

    def _shown(self, level: _Level, row: _Row, branch: Optional[_Node], child: Optional[_Node],
               is_open: bool) -> _Row:
        """A row of the report."""
        node, place = level.node, level.place_of(row)
        shown = {**level.place.values, **row, **self._where(node, place), "_has_children": child is not None,
                 "_is_expanded": is_open and child is not None}
        if branch and branch["label"]:
            shown["_label"] = branch["label"]
        if node["topN"]:
            shown["_levelTopN"] = node["topN"]
            if level.size > node["topN"]:
                shown["_groupTotalCount"] = int(level.size)
        return self._described(shown, node, place, shown.get("_label", shown["_id"]), branch)

    async def _other(self, level: _Level, kept: Sequence[int], left: int) -> _Row:
        """The row of the ``left`` groups that the level leaves out: its measures over the records of these groups."""
        node, field = level.node, level.node["field"]
        for index in kept:
            if index not in level.members:
                await level.rows_from(index, len(kept) - index)
        rest = {"field": field, "op": "not_in", "value": [
            level.members[index] for index in kept if index in level.members]}
        request = replace(level.request, totals=True, sorting=[], filters={
            **level.request.filters, **({"__report__rest": rest} if kept else {})})
        total = await self._total_of(self._with_columns(request)) or {}
        if self._ranks:  # they say where a group stands among others, and this row is no group
            total = {**total, **dict.fromkeys(self._ranks)}
            self._adapter._apply_formula_columns([total], request)
        place = level.place.below(field, _OTHER, _OTHER)
        shown = {**level.place.values, **total, **self._where(node, place), field: "Other", "_id": "Other",
                 "_label": "Other", "_pivotPath": list(place.members), "_has_children": False, "_is_expanded": False,
                 "_isOther": True, "_otherCount": left}
        shown.pop("_isTotal", None)
        return self._described(shown, node, place, "Other", None, "Subtotal/other row")

    @staticmethod
    def _where(node: _Node, place: _Place) -> _Row:
        return {"_path": HIERARCHY_PATH_SEPARATOR.join(place.path), "_rowKey": place.key,
                "_pathFields": list(place.fields), "depth": len(place.fields) - 1,
                "_levelLabel": node["label"] or node["field"], "_levelField": node["field"]}

    @staticmethod
    def _described(row: _Row, node: _Node, place: _Place, label: Any, branch: Optional[_Node],
                   children: Optional[str] = None) -> _Row:
        return Definition._decorate_report_row_metadata(
            row, node=node, depth=row["depth"], row_path=row["_path"], row_path_values=list(place.path),
            row_path_fields=list(place.fields), base_label=label, branch_match=branch,
            children_source=children or ("Custom children" if branch and branch["child"] else "Default children"))

    # ------------------------------------------------------------------------------------------- its requests

    def request(self, node: _Node, place: _Place) -> TanStackRequest:
        """The request of the table for the groups of a level."""
        field = node["field"]
        request = replace(
            self._base, grouping=[field], sorting=self._sorting(node, place),
            columns=RuntimeRequestFactory.build_columns([field], self._state.col_fields, self._state.val_configs),
            filters=_filters(self._records_of(place) if place.fields else self._conditions))
        return self._with_columns(replace(request, totals=False)) if place.fields else request

    def _records_of(self, place: _Place) -> List[Dict[str, Any]]:
        """The conditions of the records that the groups below a place have."""
        return [*self._conditions_below, *(
            {"field": field, "op": "in", "value": [member]} for field, member in place.values.items())]

    @cached_property
    def _conditions_below(self) -> List[Dict[str, Any]]:
        """The conditions of the levels below the first: one on a figure chooses among the groups of the first level."""
        figures = {column["id"] for column in self._measures}

        def on_records(condition: Dict[str, Any]) -> Optional[Dict[str, Any]]:
            if "conditions" not in condition:
                return None if condition["field"] in figures else condition
            if condition["op"] != "AND":
                return condition
            kept = [term for term in map(on_records, condition["conditions"]) if term]
            return {**condition, "conditions": kept} if kept else None

        return [condition for condition in map(on_records, self._conditions) if condition]

    def _with_columns(self, request: TanStackRequest) -> TanStackRequest:
        """``request`` with the pivot columns of the first level: its own records can lack some of them."""
        return replace(request, columns_of=self._columns_of, layout_revision=None, layout_manifest=None,
                       pinned_column_ids=())

    @cached_property
    def _columns_of(self) -> Optional[TanStackRequest]:
        if not self._state.col_fields:
            return None
        return self._shares.plain(replace(self.request(self._root, _Place()), sorting=[]))

    def _sorting(self, node: _Node, place: _Place) -> List[Dict[str, Any]]:
        """The order of a level: its own, else the one of the table."""
        field, by = node["field"], node["sortBy"]
        if by:
            column = field if by == "__field__" else self._column(by)
            asked = [{"id": column, "desc": node["sortDir"] != "asc",
                      **({"absoluteSort": True} if node["sortAbs"] and self._is_number(by) else {})}]
        else:  # what it says of the groups of another level is not for this one
            others = {*self._fields, self._axis.get("label"), *(["hierarchy"] if place.fields else [])} - {field}
            asked = [sort for sort in self._state.sorting or []
                     if isinstance(sort, dict) and sort.get("id") not in others]
        return RuntimeRequestFactory.build_sorting(replace(self._state, row_fields=[field], sorting=asked))[0]

    @cached_property
    def _named(self) -> Dict[str, Dict[str, Any]]:
        """The measures by the names that a definition can give them: "<field>_<aggregation>" too."""
        return {**{f"{measure['aggregationField']}_{measure['aggregationFn']}": measure
                   for measure in reversed(self._measures) if not measure.get("isFormula")},
                **{measure["id"]: measure for measure in self._measures}}

    def _column(self, name: str) -> str:
        """The column that has for the whole of a row what a definition calls ``name``."""
        measure, pivoted = self._named.get(name), bool(self._state.col_fields)
        if measure is None:
            return name
        if self._axis:
            label = self._axis["labels"].get(measure["id"])
            if label is None or pivoted or self._axis["placement"] == "rows":
                raise CoreUnsupported([
                    f"a report level by {name!r} with the measures on {self._axis['placement']}: no column has it"])
            return f"{label}_{self._axis['value']}"
        return f"{_ROW_TOTAL}{measure['id']}" if pivoted and measure.get("formulaScope") != "columns" else measure["id"]

    def compared(self, node: _Node, place: _Place) -> Dict[str, str]:
        """The figures that the conditions of a level name, each with its column."""
        conditions = [node.get("filters"), *(branch["condition"] for branch in node.get("branches") or [])]
        names = {clause["field"] for condition in conditions if condition for clause in condition["clauses"]}
        return {name: self._column(name) for name in names - {*place.fields, node["field"]}}

    def _is_number(self, name: str) -> bool:
        """Whether what a level is sorted by has a magnitude."""
        measure = self._named.get(name) or next((
            measure for measure in self._measures if name.endswith(f"_{measure['id']}")), None)
        if measure is not None and measure.get("aggregationFn") not in ("min", "max", "first", "last"):
            return True
        return self._family(measure["aggregationField"] if measure else name) in _NUMBERS

    def _family(self, field: str) -> str:
        return self._families.get(field, "string")  # a custom category is a text

    @cached_property
    def _families(self) -> Dict[str, str]:
        schema, _ = self._adapter.controller.table_schema(self._base.table)
        return {name: type_family(dtype) for name, dtype in schema.items()}

    # ------------------------------------------------------------------------------------------- the measure axis

    @cached_property
    def _axis(self) -> Dict[str, Any]:
        """Where the names of the measures stand, if they are members of the rows or of the columns."""
        if not self._state.measure_axis:
            return {}
        axis = self._adapter.convert_tanstack_request_to_pivot_spec(replace(
            self._base, columns=self._measures, grouping=[], sorting=[], filters={})).measure_axis
        if axis is None or axis.placement == "none":
            return {}
        return {"placement": axis.placement, "label": axis.label_field, "value": axis.value_field,
                "labels": {member.get("measureAlias"): member.get("label") for member in axis.members}}

    def _measure_level(self, above: Sequence[str]) -> Optional[_Node]:
        """The level of the measures: below every group that the definition does not open."""
        if self._axis.get("placement") != "rows" or self._axis["label"] in above:
            return None
        return Definition._normalize_branching_report_node({"field": self._axis["label"]})

    # ------------------------------------------------------------------------------------------- what is read

    async def groups(self, request: TanStackRequest, first: int, last: int) -> Tuple[TanStackResponse, List[_Row]]:
        """The groups ``first`` to ``last`` of a level."""
        if self._shares and self._adapter._has_column_formula_sort(request):
            # In the order of figures that need the shares first: all of them are read.
            answer = await self._read(replace(request, sorting=[]), 0, None)
            rows = self._adapter._sort_rows_for_formula_sort(_groups(answer), request)
            return answer, rows[first:last + 1]
        answer = await self._read(request, first, last)
        return answer, _groups(answer)

    async def figures(self, request: TanStackRequest, first: int, count: int, columns: List[str]) -> Dict[str, _Row]:
        """These ``columns`` of the groups of a level, by the keys of the groups."""
        request = self._with_columns(replace(request, row_totals=True))
        if request.columns_of is not None:
            request = replace(request, columns_of=replace(request.columns_of, row_totals=True))
        answer = await self._read(request, first, first + count - 1, columns=columns)
        return {row["_rowKey"]: row for row in _groups(answer)}

    async def groups_below(self, level: _Level, field: str,
                           members: Optional[List[Any]]) -> Callable[[str], Optional[int]]:
        """How many groups ``field`` has in a group of a level, or in one of ``members``, by its key."""
        if field == self._axis.get("label"):  # every measure has its row
            return lambda key: len(self._axis["labels"])
        if field not in self._families:  # a custom category: only its own level knows
            return lambda key: None
        above, conditions = level.node["field"], self._records_of(level.place)
        if members is not None:
            conditions.append({"field": above, "op": "in", "value": members})
        groups, known, records = (f"__report__{name}" for name in ("groups", "known", "records"))
        answer = await self._ask(replace(
            self._base, grouping=[above], sorting=[], totals=False, row_totals=False, measure_axis=None,
            layout_revision=None, layout_manifest=None, pinned_column_ids=(), filters=_filters(conditions), columns=[
                {"id": above}, *({"id": name, "aggregationField": of, "aggregationFn": how} for name, of, how in (
                    (groups, field, "count_distinct"), (known, field, "count"), (records, "*", "count")))],
        ), 0, None, all_columns=True)
        # The records without a member are a group too.
        return {row["_rowKey"]: row[groups] + (row[known] < row[records]) for row in _groups(answer)}.get

    async def _total_of(self, request: TanStackRequest) -> Optional[_Row]:
        """The total of the groups of a request."""
        answer = await self._read(request, 0, 0, with_total=True)
        return next((row for row in answer.data if row.get("_isTotal")), None)

    async def _read(self, request: TanStackRequest, first: int, last: Optional[int], *,
                    columns: Optional[List[str]] = None, with_total: bool = False) -> TanStackResponse:
        """Rows of the table, with the shares of the whole report and what is computed from them."""
        shares = self._shares
        if shares and shares.total is None:
            shares.total = {}
            whole = replace(self.request(self._root, _Place()), sorting=[], totals=True, row_totals=True)
            answer = await self._ask(self._with_columns(shares.plain(whole)), 0, 0, all_columns=True, with_total=True)
            shares.total = next((row for row in answer.data if row.get("_isTotal")), {})
        opening = self._answer is None and columns is None
        answer = await self._ask(shares.plain(request) if shares else request, first, last, columns=columns,
                                 with_total=with_total or opening and bool(request.totals), with_schema=opening)
        if shares:
            answer = shares.shown(answer, request)
            answer.formula_errors = {**(answer.formula_errors or {}),
                                     **(self._adapter._apply_formula_columns(answer.data, request) or {})}
        self._errors.update(answer.formula_errors or {})
        if opening:
            self._answer = answer
            total = next((row for row in answer.data if row.get("_isTotal")), None)
            self._total = {**total, "_has_children": False, "_is_expanded": False} if total else None
        elif columns is None and answer.layout_revision != self._answer.layout_revision:
            self.columns_changed = True
        return answer

    async def _ask(self, request: TanStackRequest, first: int, last: Optional[int], *,
                   columns: Optional[List[str]] = None, all_columns: bool = False, with_total: bool = False,
                   with_schema: bool = False) -> TanStackResponse:
        context = self._context
        end = context.col_end
        if end is None and context.needs_col_schema:  # what the table shows then
            end = context.col_start + _FIRST_COLUMNS - 1
        return await self._adapter.handle_virtual_scroll_request(
            request, first, last, [], user=context.principal, row_scope=context.row_scope,
            col_start=0 if all_columns else context.col_start, col_end=None if all_columns else end,
            needs_col_schema=with_schema and (context.needs_col_schema or bool(self._ids)),
            include_grand_total=with_total, requested_center_ids=columns or (None if all_columns else self._ids),
            _allow_prefetch=False)


def _groups(answer: TanStackResponse) -> List[_Row]:
    return [row for row in answer.data if not row.get("_isTotal")]


def _filters(conditions: Sequence[Dict[str, Any]]) -> Dict[str, Dict[str, Any]]:
    """Conditions as the filters of a request."""
    return {f"__report__{index}": condition for index, condition in enumerate(conditions)}
