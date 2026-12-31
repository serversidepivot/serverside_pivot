"""The rows of a report (REQ-RPT), against plain SQL.

``Walk`` goes through the definition of a report by itself. It asks a DuckDB connection for the groups of each level
among the records of their parent, puts them in order, keeps the first ones, and asks for the figures of the records
that are left."""

from __future__ import annotations

from dataclasses import replace
from datetime import date, datetime
from decimal import Decimal
import asyncio
import json
import os
import random
import re
from types import SimpleNamespace
from typing import Any, Dict, List, NamedTuple, Optional, Tuple
from urllib.parse import quote
import uuid

import duckdb
import pyarrow as pa
import pytest

from pivot_engine import create_tanstack_adapter
from pivot_engine.core.identity import CanonicalPathCodec
from pivot_engine.runtime import (
    PivotRequestContext, PivotRuntimeService, PivotViewState, RuntimeDatasetAuthorizer, report_rows,
)
from pivot_engine.runtime.report_service import RuntimeReportService
from pivot_engine.tanstack_adapter import TanStackOperation, TanStackRequest
from tests.export_qualification_fixture import read_csv_export
from tests.test_runtime_export_job_runner import setup_runner, snapshot, wait_for

# The measures of the reports, and what each one is in SQL.
MEASURES = {
    "total": ("SUM(v)", {"field": "v", "agg": "sum"}),
    "mean": ("AVG(v)", {"field": "v", "agg": "avg"}),
    "least": ("MIN(v)", {"field": "v", "agg": "min"}),
    "most": ("MAX(v)", {"field": "v", "agg": "max"}),
    "middle": ("MEDIAN(v)", {"field": "v", "agg": "median"}),
    "filled": ("COUNT(v)", {"field": "v", "agg": "count"}),
    "kinds": ("COUNT(DISTINCT v)", {"field": "v", "agg": "count_distinct"}),
    "weighed": ("SUM(v * w) / SUM(w) FILTER (WHERE v IS NOT NULL)",
                {"field": "v", "agg": "weighted_avg", "weightField": "w"}),
    "weight": ("SUM(w)", {"field": "w", "agg": "sum"}),
    "pieces": ("SUM(n)", {"field": "n", "agg": "sum"}),
    "ratio": ("SUM(n) / SUM(w)", {"field": "ratio", "agg": "formula", "formula": "n / w"}),
}
TABLE = "sales"
COUNTS = ("filled", "kinds")
ALL = tuple(MEASURES)
SCHEMA = pa.schema([
    ("tenant", pa.string()), ("region", pa.string()), ("desk", pa.int64()), ("account", pa.string()),
    ("period", pa.string()), ("v", pa.int64()), ("w", pa.int64()), ("n", pa.int64())])


def records(pick: random.Random, count: int = 160) -> List[Dict[str, Any]]:
    """Some groups have no name, or an empty one, and the figures of some have no value. Many of them are equal."""
    rows = [{
        "tenant": pick.choice("AAB"), "region": pick.choice(["North", "South", "East", "west", "Zero", "", None]),
        "desk": pick.choice([1, 2, 3, 10, None]), "account": pick.choice(["a", "b", "c", "A|||B", "null", None]),
        "period": pick.choice(["Q1", "Q2", "Q3"]), "v": pick.choice([None, *range(-4, 9)]),
        "w": pick.randint(1, 5), "n": pick.randint(0, 3),
    } for _ in range(count)]
    return [{**row, "v": None} if row["region"] == "Zero" else row for row in rows]


# ------------------------------------------------------------------------------------- what a report has to show


class Row(NamedTuple):
    path: Tuple[Any, ...]  # the members of the row. Of an "Other" row: those of its parent
    fields: Tuple[str, ...]  # the levels of these members
    figures: Dict[str, Any]
    label: str  # with what the level adds to it
    level: str
    left_out: Optional[int] = None  # of an "Other" row: how many groups it stands for
    has_children: bool = False
    is_expanded: bool = False
    among: Optional[Tuple[int, Optional[int]]] = None  # the first N, and of how many, if there are more


def literal(value: Any) -> str:
    return "NULL" if value is None else str(value) if isinstance(value, int) else "'" + value.replace("'", "''") + "'"


def is_one_of(field: str, members: Any) -> str:
    return "(" + " OR ".join(f"{field} IS NOT DISTINCT FROM {literal(member)}" for member in members) + ")"


class Walk:
    """The rows of a report, in their order. ``where`` is what the viewer may see and has not filtered away."""

    def __init__(self, rows: List[Dict[str, Any]], root: Dict[str, Any], *, measures: Any = ALL, pivoted: bool = False,
                 where: str = "TRUE", opened: Any = True) -> None:
        self._connection = duckdb.connect()
        self._connection.register("given", pa.Table.from_pylist(rows, schema=SCHEMA))
        self._connection.execute("CREATE TABLE t AS SELECT * FROM given")
        self._root, self._measures, self._where, self._opened = root, measures, where, opened
        self._periods = [period for period, in self._connection.execute(
            f"SELECT DISTINCT period FROM t WHERE {where} ORDER BY 1").fetchall()] if pivoted else []

    def rows(self) -> List[Row]:
        return list(self._level(self._root, self._where, (), ()))

    def total(self) -> Dict[str, Any]:
        return self._figures(self._where)[None]

    def _figures(self, where: str, field: str = "NULL") -> Dict[Any, Dict[str, Any]]:
        """Of each group among the records ``where``: every figure of the whole row by its name, and those of the
        pivot columns by ``<period>_<name>``."""
        found: Dict[Any, Dict[str, Any]] = {}
        columns = ", ".join(MEASURES[name][0] for name in self._measures)
        for member, whole, period, *values in self._connection.execute(
                f"SELECT {field} AS member, GROUPING(period), period, {columns} "
                f"FROM t WHERE {where} GROUP BY GROUPING SETS ((member, period), (member))").fetchall():
            figures = found.setdefault(member, {
                f"{cell}_{name}": 0 if name in COUNTS else None for cell in self._periods for name in self._measures})
            figures.update(zip((name if whole else f"{period}_{name}" for name in self._measures), values))
        return found

    def _level(self, node: Dict[str, Any], where: str, path: Tuple[Any, ...], fields: Tuple[str, ...]) -> Any:
        field = node["field"]
        look = {"labelPrefix": "", "labelSuffix": "", **node.get("format", {})}
        groups = self._figures(where, field)
        here = {(*fields, field)[depth]: member for depth, member in enumerate(path)}
        order = self._ordered(groups, node)
        shown = [member for member in order if holds(node.get("filters"), {**here, field: member, **groups[member]})]
        shown, places = shown[:node.get("topN")], node.get("topN")
        among = (places, len(order) if len(order) > places else None) if places else None
        for member in shown:
            mine = (*path, member)
            branch = next((branch for branch in node.get("branches") or []
                           if holds(branch["condition"], {**here, field: member, **groups[member]})), {})
            text = "" if member is None else str(member)
            by_value = {} if node.get("branches") else node.get("childrenByValue", {})  # it has one or the other
            child = branch.get("child") or by_value.get(text) or node.get("defaultChild")
            is_open = bool(child) and (self._opened is True or mine in self._opened)
            yield Row(mine, (*fields, field), groups[member],
                      f"{look['labelPrefix']}{branch.get('label') or text}{look['labelSuffix']}",
                      node.get("label") or field, None, bool(child), is_open, among)
            if is_open:
                yield from self._level(child, f"{where} AND {is_one_of(field, [member])}", mine, (*fields, field))
        left = [member for member in order if member not in shown]
        if left and look.get("showSubtotal") is not False:
            figures = self._figures(f"{where} AND {is_one_of(field, left)}")[None]
            yield Row(path, (*fields, field), figures, f"{look['labelPrefix']}Other{look['labelSuffix']}",
                      node.get("label") or field, len(left))

    @staticmethod
    def _ordered(groups: Dict[Any, Dict[str, Any]], node: Dict[str, Any]) -> List[Any]:
        """By the value, those without one last in both directions, and equal ones by their name, without one last."""
        by, falling = node.get("sortBy"), node.get("sortDir") != "asc"
        members = sorted(groups, key=lambda member: (member is None, member if member is not None else 0))
        if by is None:
            return members
        if by in ("__field__", node["field"]):
            named = [member for member in members if member is not None]
            return [*(reversed(named) if falling else named), *([None] if None in groups else [])]

        def weight(member: Any) -> Any:
            value = groups[member][by]
            return abs(value) if node.get("sortAbs") else value

        with_value = [member for member in members if groups[member][by] is not None]
        return [*sorted(with_value, key=weight, reverse=falling),
                *(member for member in members if groups[member][by] is None)]


def holds(condition: Optional[Dict[str, Any]], row: Dict[str, Any]) -> bool:
    """Whether a condition of a definition holds for a group: it compares what the row shows."""
    if not condition:
        return True

    def one(clause: Dict[str, Any]) -> bool:
        value, wanted = row[clause["field"]], clause.get("value")
        text = "" if value is None else str(value)
        if clause["operator"] == "in":
            return text in clause["values"]
        if clause["operator"] == "contains":
            return wanted.lower() in text.lower()
        return value is not None and {"gte": value >= float(wanted), "lt": value < float(wanted)}[clause["operator"]]

    return (any if condition.get("op") == "OR" else all)(one(clause) for clause in condition["clauses"])


# --------------------------------------------------------------------------------------------- what it does show


class Report:
    """A report of a page: its table, its viewer, and what the page asks for."""

    def __init__(self, rows: List[Dict[str, Any]], root: Optional[Dict[str, Any]], *, measures: Any = ALL,
                 pivoted: bool = False, row_totals: bool = True, viewer: str = "", **state: Any) -> None:
        self.adapter = create_tanstack_adapter(backend_uri=":memory:" + uuid.uuid4().hex)
        self.adapter.controller.load_data_from_arrow(TABLE, pa.Table.from_pylist(rows, schema=SCHEMA))
        self.service = PivotRuntimeService(adapter_getter=lambda: self.adapter)
        self.names = names_of(measures, pivoted, row_totals)
        self.state = PivotViewState(**{
            "view_mode": "report", "report_def": {"root": root}, "row_fields": ["region", "desk", "account"],
            "col_fields": ["period"] if pivoted else [], "show_row_totals": row_totals, "expanded": True,
            "val_configs": [{"alias": name, **MEASURES[name][1]} for name in measures], **state})
        self.who: Dict[str, Any] = {}
        if viewer:
            user = SimpleNamespace(id=f"viewer of {viewer}", role="viewer", attributes={"tenant": viewer})
            self.who = {"principal": user, "row_scope": RuntimeDatasetAuthorizer({TABLE: {
                "roles": {"viewer"}, "operations": {"read"},
                "rowSecurity": {"mode": "claims", "claims": {"tenant": "tenant"}},
            }}).authorize(principal=user, table=TABLE, operation="read")}

    def __enter__(self) -> "Report":
        return self

    def __exit__(self, *_: Any) -> None:
        self.adapter.controller.close()

    def ask(self, first: int = 0, last: int = 2000, *, state: Optional[Dict[str, Any]] = None, **context: Any) -> Any:
        return self.service.process(
            PivotViewState(**{**vars(self.state), **(state or {})}),
            PivotRequestContext(**{
                "table": TABLE, "viewport_active": True, "start_row": first, "end_row": last, "needs_col_schema": True,
                "include_grand_total": True, "col_start": 0, "col_end": 500, **self.who, **context}))

    def read(self, first: int = 0, last: int = 2000, **asked: Any) -> Any:
        answer = self.ask(first, last, **asked)
        assert answer.status == "data", (answer.status, answer.message)
        return answer

    def show(self, row: Row) -> Dict[str, Any]:
        """The figures of a row as the page has them."""
        return {name: row.figures[name.replace("__RowTotal__", "")] for name in self.names}

    def assert_shows(self, answer: Any, walk: Walk) -> None:
        wanted, rows = walk.rows(), answer.data
        assert [name_of(row) for row in rows[:len(wanted)]] == [
            (path_text(row), "Other" if row.left_out is not None else "") for row in wanted]
        for row, expected in zip(rows, wanted):
            where = (expected.path, expected.label)
            others = expected.left_out is not None
            shown = {name: value for name, value in row.items()
                     if name in self.names or not known(name, expected.fields)}
            assert shown == pytest.approx(self.show(expected)), where
            assert {field: row[field] for field in expected.fields} == dict(
                zip(expected.fields, (*expected.path, "Other"))), where
            assert (row["depth"], row["_levelField"], row["_levelLabel"], row["_pathFields"]) == (
                len(expected.fields) - 1, expected.fields[-1], expected.level, list(expected.fields)), where
            assert (row["_has_children"], row["_is_expanded"], row.get("_levelTopN"), row.get("_groupTotalCount")) == (
                expected.has_children, expected.is_expanded, *(expected.among or (None, None))), where
            assert (row["_reportDisplayLabel"], row.get("_isOther"), row.get("_otherCount")) == (
                expected.label, True if others else None, expected.left_out), where
            if not others:
                assert row["_rowKey"] == CanonicalPathCodec.encode(expected.path), where
        assert len({row["_rowKey"] for row in rows}) == len(rows) == len(wanted) + 1
        assert rows[-1]["_path"] == "__grand_total__" and rows[-1]["_isTotal"] is True
        assert {name: rows[-1][name] for name in self.names} == pytest.approx(
            {name: walk.total()[name.replace("__RowTotal__", "")] for name in self.names})
        assert answer.total_rows == len(rows)


def names_of(measures: Any, pivoted: bool, row_totals: bool) -> List[str]:
    """The columns that a page shows of some measures."""
    return [*(f"{period}_{name}" for period in ("Q1", "Q2", "Q3") for name in measures),
            *(f"__RowTotal__{name}" for name in measures if row_totals)] if pivoted else list(measures)


def known(name: str, fields: Any) -> bool:
    return name.startswith("_") and not name.startswith("__RowTotal__") or name == "depth" or name in fields


def path_text(row: Row) -> str:
    """The path of a row as the table writes it."""
    return "|||".join(["" if member is None else str(member) for member in row.path]
                      + (["__other__"] if row.left_out is not None else []))


def name_of(row: Dict[str, Any]) -> Tuple[str, str]:
    return row["_path"], "Other" if row.get("_isOther") else ""


def path_of(row: Dict[str, Any]) -> Tuple[Any, ...]:
    return tuple(CanonicalPathCodec.decode(row["_rowKey"]))


def grid_id(row: Dict[str, Any]) -> str:
    """What the grid calls a row when it opens it (src/lib/runtime/rowIdentity.ts)."""
    members = [None if row[field] is None else str(row[field]) for field in row["_pathFields"]]
    text = "|||".join(member or "" for member in members)
    if all(member and member != "null" and "|||" not in member for member in members):
        return row["_path"]
    assert text == row["_path"]
    return "@pivot-path:" + quote(json.dumps(members, separators=(",", ":"), ensure_ascii=False), safe="!~*'()")


ONE = {"field": "region", "sortBy": "total", "sortDir": "desc", "topN": 3}
TWO = {**ONE, "defaultChild": {"field": "desk", "sortBy": "filled", "sortDir": "desc", "topN": 2}}
DEFINITIONS = {
    "the first groups": ONE,
    "the last groups": {**ONE, "sortDir": "asc"},
    "more places than groups": {**ONE, "topN": 50},
    "exactly as many places as groups": {**ONE, "topN": 7},
    "every group": {**ONE, "topN": None},
    "by name": {"field": "region", "sortBy": "__field__", "sortDir": "asc", "topN": 5},
    "by name, downwards": {"field": "region", "sortBy": "__field__", "sortDir": "desc", "topN": 5},
    "without an order": {"field": "region", "topN": 4},
    "by an average": {**ONE, "sortBy": "mean"},
    "by a median, upwards": {**ONE, "sortBy": "middle", "sortDir": "asc"},
    "by a formula": {**ONE, "sortBy": "ratio"},
    "by magnitude": {**ONE, "sortBy": "least", "sortAbs": True},
    "numbers as groups": {"field": "desk", "sortBy": "weighed", "sortDir": "asc", "topN": 2},
    "two levels": TWO,
    "three levels": {"field": "region", "sortBy": "most", "sortDir": "asc", "topN": 4, "defaultChild": {
        "field": "desk", "sortBy": "__field__", "sortDir": "desc", "topN": 3, "defaultChild": {
            "field": "account", "sortBy": "pieces", "sortDir": "desc", "topN": 2}}},
    "a condition": {**TWO, "topN": None, "filters": {
        "op": "AND", "clauses": [{"field": "total", "operator": "gte", "value": "10"}]}},
    "a condition and the first groups": {**TWO, "filters": {
        "op": "OR", "clauses": [{"field": "region", "operator": "contains", "value": "o"},
                                {"field": "mean", "operator": "lt", "value": "2"}]}},
    "branches": {**ONE, "topN": 5, "defaultChild": {"field": "account", "topN": 2}, "branches": [
        {"label": "", "condition": {"op": "AND", "clauses": [
            {"field": "region", "operator": "in", "values": ["North", ""]}]},
         "child": {"field": "desk", "sortBy": "mean", "sortDir": "desc", "topN": 1}},
        {"label": "Large", "condition": {"op": "AND", "clauses": [
            {"field": "total", "operator": "gte", "value": "20"}]}, "child": None}]},
    "branches and no value": {**ONE, "topN": None, "branches": [{"label": "", "condition": {
        "op": "AND", "clauses": [{"field": "total", "operator": "lt", "value": "10"}]}, "child": {"field": "account"}}],
        "childrenByValue": {"North": {"field": "desk"}, "South": {"field": "desk"}}},
    "children by value": {**ONE, "topN": None, "childrenByValue": {
        "": {"field": "account", "sortBy": "total", "sortDir": "desc", "topN": 1},
        "South": {"field": "desk", "sortBy": "total", "sortDir": "asc", "topN": 3}}},
    "no row for the rest": {**TWO, "format": {"showSubtotal": False}},
    "words of its own": {**TWO, "label": "Area", "format": {"labelPrefix": "<", "labelSuffix": ">"}},
}


@pytest.mark.parametrize("pivoted, row_totals", [(False, True), (True, True), (True, False)],
                         ids=["", "pivot columns", "pivot columns without row totals"])
@pytest.mark.parametrize("title", DEFINITIONS)
def test_a_report_shows_what_sql_says(title, pivoted, row_totals):
    """REQ-RPT-001, REQ-RPT-002: the groups of a level, their figures and their order, and what is left of them."""
    rows = records(random.Random(title))
    with Report(rows, DEFINITIONS[title], pivoted=pivoted, row_totals=row_totals) as report:
        report.assert_shows(report.read(), Walk(rows, DEFINITIONS[title], pivoted=pivoted))


FIELDS = ("region", "desk", "account")
SORTS = ("total", "mean", "least", "middle", "filled", "kinds", "weighed", "ratio", "__field__", None)


def definition(pick: random.Random, fields: Tuple[str, ...] = FIELDS, above: Tuple[str, ...] = ()) -> Dict[str, Any]:
    node: Dict[str, Any] = {"field": fields[0], "sortBy": pick.choice(SORTS), "sortDir": pick.choice(["asc", "desc"]),
                            "topN": pick.choice([None, 1, 2, 3, 50])}

    def condition() -> Dict[str, Any]:
        return {"op": pick.choice(["AND", "OR"]), "clauses": [
            {"field": pick.choice(["total", "mean", "pieces"]), "operator": pick.choice(["gte", "lt"]),
             "value": str(pick.randint(-3, 20))},
            {"field": pick.choice([*above, fields[0]]), "operator": "in",
             "values": pick.sample(["", "North", "South", "1", "2", "a"], 3)},
        ][:pick.choice([1, 2])]}

    if pick.random() < .3:
        node["filters"] = condition()
    if pick.random() < .2:
        node.update(label="Level", format={"labelPrefix": "- ", "showSubtotal": pick.random() < .5})
    if fields[1:] and pick.random() < .85:
        node["defaultChild"] = definition(pick, fields[1:], (*above, fields[0]))
    if fields[1:] and pick.random() < .3:
        node["branches"] = [{"label": pick.choice(["", "Named"]), "condition": condition(),
                             "child": pick.choice([None, definition(pick, fields[1:], (*above, fields[0]))])}]
    return node


@pytest.mark.parametrize("seed", range(int(os.environ.get("PIVOT_REPORT_SEEDS", "30"))))
def test_random_reports_show_what_sql_says(monkeypatch, seed):
    """Any definition, with any of its groups open, under a right and a filter, page by page."""
    pick = random.Random(seed)
    monkeypatch.setattr(report_rows, "_FEW", pick.choice([0, report_rows._FEW]))
    rows, root, pivoted = records(pick), definition(pick), pick.random() < .5
    right, filters = pick.random() < .5, pick.random() < .5
    where = " AND ".join(["TRUE", *(["tenant = 'A'"] if right else []), *(["n >= 1"] if filters else [])])
    measures = pick.sample(ALL, 4)
    measures = [name for name in ALL if name in {*measures, "total", "mean", "pieces", "weight", *used(root)}]
    options = {"measures": measures, "pivoted": pivoted}
    everything = [row.path for row in Walk(rows, root, where=where, **options).rows() if row.left_out is None]
    opened = pick.choice([True, set(), set(pick.sample(everything, len(everything) // 2))])
    with Report(rows, root, viewer="A" if right else "", row_totals=pick.random() < .5,
                filters={"n": {"type": "gte", "value": 1}} if filters else {}, **options) as report:
        whole = report.read()
        report.assert_shows(whole, Walk(rows, root, where=where, **options))
        if opened is not True:
            ids = {path_of(row): grid_id(row) for row in whole.data[:-1] if not row.get("_isOther")}
            asked = {"state": {"expanded": {ids[path]: True for path in opened}}}
            whole = report.read(**asked)
            report.assert_shows(whole, Walk(rows, root, where=where, opened=opened, **options))
        else:
            asked = {}
        for _ in range(6):
            first = pick.randrange(len(whole.data))
            last = first + pick.choice([0, 3, 25])
            page = report.read(first, last, include_grand_total=False, needs_col_schema=False, **asked)
            assert (page.data, page.total_rows) == (whole.data[first:last + 1], whole.total_rows)


def used(node: Dict[str, Any]) -> List[str]:
    """The measures that a definition names."""
    return re.findall("|".join(rf"\b{name}\b" for name in ALL), json.dumps(node))


# ------------------------------------------------------------------------------------------ one rule after another


def plain(rows: Any, *fields: str) -> List[Dict[str, Any]]:
    """Records from the few values that a test is about."""
    return [{"tenant": "A", "region": None, "desk": None, "account": None, "period": "Q1", "v": None, "w": 1, "n": 1,
             **dict(zip(fields, row))} for row in rows]


@pytest.mark.parametrize("pivoted", [False, True], ids=["", "pivot columns"])
def test_a_group_without_a_name_is_a_row_like_any_other(pivoted):
    """REQ-RPT-001, REQ-NULL-002: it has its key, it can be opened, and it counts in what is left out."""
    rows = plain([(None, 50, "x"), ("", 30, "x"), ("North", 20, "y"), (None, 5, None)], "region", "v", "account")
    root = {"field": "region", "sortBy": "total", "defaultChild": {"field": "account", "sortBy": "total", "topN": 1}}
    name = "Q1_total" if pivoted else "total"
    with Report(rows, root, measures=["total"], pivoted=pivoted, row_totals=False, expanded={}) as report:
        closed = report.read().data
        assert [(row["region"], row["_path"], path_of(row), row[name]) for row in closed[:3]] == [
            (None, "", (None,), 55), ("", "", ("",), 30), ("North", "North", ("North",), 20)]
        opened = report.read(state={"expanded": {grid_id(closed[0]): True}}).data
        assert [(row["_path"], row["_id"], row[name]) for row in opened] == [
            ("", "", 55), ("|||x", "x", 50), ("|||__other__", "Other", 5), ("", "", 30), ("North", "North", 20),
            ("__grand_total__", "Grand Total", 105)]
        assert [path_of(row) for row in opened if not row.get("_isOther")] == [
            (None,), (None, "x"), ("",), ("North",), ()]
        report.state.report_def["root"]["topN"] = 1
        report.state.report_def["root"]["sortDir"] = "asc"
        assert [(row["_id"], row[name], row.get("_otherCount")) for row in report.read().data] == [
            ("North", 20, None), ("Other", 85, 2), ("Grand Total", 105, None)]


@pytest.mark.parametrize("order", ["asc", "desc"])
def test_groups_without_a_value_come_last_in_both_directions(order):
    """REQ-SORT-001, for each level of a report. Equal groups stand by their names."""
    rows = plain([("a", None), ("b", 5), ("c", None), ("d", 5), ("e", 7), ("f", 5)], "region", "v")
    root = {"field": "region", "sortBy": "mean", "sortDir": order, "topN": 3}
    with Report(rows, root, measures=["mean"]) as report:
        shown = {"asc": ["b", "d", "f"], "desc": ["e", "b", "d"]}[order]
        assert [row["_id"] for row in report.read().data] == [*shown, "Other", "Grand Total"]
        root["topN"] = 4
        assert [row["_id"] for row in report.read().data][:4] == {
            "asc": ["b", "d", "f", "e"], "desc": ["e", "b", "d", "f"]}[order]


@pytest.mark.parametrize("pivoted", [False, True], ids=["", "pivot columns"])
def test_the_rows_of_a_level_add_up(pivoted):
    """REQ-RPT-002: with what is left out, the sums and counts of a level are those of its parent."""
    pick = random.Random(7)
    rows = records(pick, 400)
    measures = ["total", "filled", "weight"]
    root = {"field": "region", "topN": 2, "sortBy": "mean", "defaultChild": {
        "field": "desk", "topN": 1, "sortBy": "least", "sortDir": "asc", "defaultChild": {
            "field": "account", "topN": 3}}}
    with Report(rows, root, measures=[*measures, "mean", "least"], pivoted=pivoted) as report:
        answer = report.read().data
        summed = [name for name in report.names if name.endswith(tuple(measures))]
        parents = {path_of(row): row for row in answer if row["_has_children"] or row.get("_isTotal")}
        assert len(parents) == 1 + 2 + 2
        for path, parent in parents.items():
            level = [row for row in answer[:-1] if path_of(row)[:-1] == path]
            assert {name: sum(row[name] or 0 for row in level) for name in summed} == {
                name: parent[name] or 0 for name in summed}, path


def test_every_pivot_column_of_a_report_can_be_reached():
    """REQ-RPT-004: every window of columns is part of one list, which is the same for every row."""
    pick = random.Random(3)
    rows = [{**row, "period": f"P{pick.randrange(60):02d}"} for row in records(pick, 500)]
    names = [f"{period}_total" for period in sorted({row["period"] for row in rows})]
    root = {"field": "region", "topN": 2, "sortBy": "total", "defaultChild": {"field": "desk", "topN": 1}}
    with Report(rows, root, measures=["total"], pivoted=True, row_totals=False) as report:
        whole = report.read()
        assert [column["id"] for column in whole.col_schema["columns"]] == names
        assert all(set(names) <= set(row) for row in whole.data)
        first, table = report.read(col_end=None), report.read(col_end=None, state={"view_mode": "pivot"})
        assert first.col_schema == table.col_schema and first.col_schema["total_center_cols"] == len(names)
        assert all([name for name in row if name in names] == names[:24] for row in first.data)
        for start in (0, 24, 50):
            part = report.read(col_start=start, col_end=start + 11)
            window = names[start:start + 12]
            assert [column["id"] for column in part.col_schema["columns"]] == window
            assert part.col_schema["total_center_cols"] == len(names)
            assert part.layout_revision == whole.layout_revision
            assert [{name: value for name, value in row.items() if name in names} for row in part.data] == [
                {name: row[name] for name in window} for row in whole.data]


def test_a_pinned_pivot_column_stays_with_the_rows_of_every_level():
    """REQ-RPT-004: also when the window of columns has moved on."""
    rows = plain([("a", 1, "Q1", 1), ("a", 2, "Q2", 2), ("b", 1, "Q3", 4)], "region", "desk", "period", "v")
    root = {"field": "region", "defaultChild": {"field": "desk"}}
    with Report(rows, root, measures=["total"], pivoted=True, row_totals=False) as report:
        first, *_ = report.read().col_schema["columns"]
        page = report.read(col_start=2, col_end=2, pinned_column_ids=(first["layoutId"],))
        assert [(row["_path"], row["Q1_total"], row["Q3_total"]) for row in page.data] == [
            ("a", 1, None), ("a|||1", 1, None), ("a|||2", None, None), ("b", None, 4), ("b|||1", None, 4),
            ("__grand_total__", 1, 4)]
        assert not any("Q2_total" in row for row in page.data)


def test_a_level_by_a_formula_over_columns_has_the_pivot_columns_of_the_report():
    """REQ-RPT-004: its own records can lack some of them, and a window of columns is the same for every row."""
    rows = plain([("a", 1, "Q2", 5), ("a", 2, "Q1", 3), ("a", 3, "Q2", 9), ("b", 1, "Q3", 4), ("b", 2, "Q1", 1)],
                 "region", "desk", "period", "v")
    configs = [{"field": "v", "agg": "sum", "alias": "total"},
               {"field": "double", "agg": "formula", "formulaScope": "columns", "formula": "[__RowTotal__total] * 2"}]
    root = {"field": "region", "defaultChild": {"field": "desk", "sortBy": "double", "sortDir": "desc"}}
    with Report(rows, root, val_configs=configs, pivoted=True) as report:
        for first, last, shown in [(0, 9, "Q1 Q2 Q3 __RowTotal_"), (1, 1, "Q2"), (2, 2, "Q3")]:
            answer = report.read(col_start=first, col_end=last)
            assert [row["_path"] for row in answer.data] == [
                "a", "a|||3", "a|||1", "a|||2", "b", "b|||1", "b|||2", "__grand_total__"]
            assert [[name for name in row if name.endswith("_total")] for row in answer.data] == [
                [f"{name}_total" for name in shown.split()]] * 8, first


@pytest.mark.parametrize("own_first", [True, False])
def test_the_same_groups_with_other_columns_are_another_answer(own_first):
    """REQ-RPT-004: a level has the pivot columns of the report, the table those of its own records."""
    rows = plain([("a", 1, "Q1", 1), ("a", 2, "Q2", 2), ("b", 1, "Q3", 4)], "region", "desk", "period", "v")
    root = {"field": "region", "defaultChild": {"field": "desk"}}
    options = {"measures": ["total"], "pivoted": True, "row_totals": False}
    asked: List[Any] = []
    with Report(rows, root, **options) as report:
        read = report.adapter.handle_virtual_scroll_request

        def keep(request: Any, *args: Any, **more: Any) -> Any:
            asked.append((request, args, {**more, "needs_col_schema": False}))
            return read(request, *args, **more)

        report.adapter.handle_virtual_scroll_request = keep
        report.read()
    request, args, more = next(each for each in asked if each[0].columns_of is not None)
    requests = {("Q1_total", "Q2_total"): replace(request, columns_of=None),
                ("Q1_total", "Q2_total", "Q3_total"): request}
    with Report(rows, root, **options) as report:
        for names in sorted(requests, key=len, reverse=not own_first) * 2:
            for schema in (True, False):
                answer = asyncio.run(report.adapter.handle_virtual_scroll_request(
                    requests[names], *args, **{**more, "needs_col_schema": schema}))
                assert all(tuple(name for name in row if name.endswith("_total")) == names for row in answer.data)
                assert len(answer.data) == 2


@pytest.mark.parametrize("pivoted", [False, True], ids=["", "pivot columns"])
def test_a_report_shows_only_what_its_viewer_may_see(pivoted):
    """REQ-RPT-003: what is left out and every count too."""
    rows = plain([
        ("A", "North", "Q1", 5), ("A", "South", "Q1", 3), ("A", "East", "Q2", 1), ("B", "North", "Q1", 1000),
        ("B", "Hidden", "Q9", 2000), ("B", "Secret", "Q1", 4000)], "tenant", "region", "period", "v")
    root = {"field": "region", "sortBy": "total", "topN": 1, "defaultChild": {"field": "tenant", "topN": 1}}
    with Report(rows, root, viewer="A", measures=["total", "filled"], pivoted=pivoted, row_totals=False) as report:
        answer = report.read()
        name = "Q1_{}" if pivoted else "{}"
        assert [(row["_id"], row[name.format("total")], row[name.format("filled")], row.get("_otherCount"))
                for row in answer.data] == [
            ("North", 5, 1, None), ("A", 5, 1, None), ("Other", 3 if pivoted else 4, 1 if pivoted else 2, 2),
            ("Grand Total", 8 if pivoted else 9, 2 if pivoted else 3, None)]
        assert answer.data[0]["_groupTotalCount"] == 3
        assert not re.search("Hidden|Secret|Q9|1000|2000|4000", str(
            [answer.data, answer.columns, answer.col_schema, answer.color_scale_stats, answer.total_rows]))


def test_the_pivot_columns_of_a_level_are_found_under_the_right_of_its_viewer():
    """REQ-RPT-005: the request that says which columns there are has the condition of the right itself."""
    with Report(records(random.Random(1), 10), ONE, viewer="A") as report:
        request = TanStackRequest(
            operation=TanStackOperation.GET_DATA, table=TABLE, columns=[], filters={}, sorting=[], grouping=[],
            aggregations=[])
        scoped = report.adapter._request_with_row_scope(replace(request, columns_of=request), report.who["row_scope"])
        assert scoped.filters and scoped.columns_of.filters == scoped.filters


@pytest.mark.parametrize("pivoted", [False, True], ids=["", "pivot columns"])
def test_the_filters_of_the_table_hold_for_every_level(pivoted):
    """REQ-RPT-003: a filter on the field of a level too, and the search text looks at every field of the report."""
    pick = random.Random(11)
    rows = records(pick, 300)
    root = {"field": "region", "sortBy": "total", "topN": 2, "defaultChild": {
        "field": "account", "sortBy": "total", "topN": 1}}
    options = {"measures": ["total", "mean", "filled"], "pivoted": pivoted}
    some = ["North", "South", "", None]
    for filters, where in [
        ({"region": {"type": "in", "value": some}}, is_one_of("region", some)),
        ({"region": {"operator": "OR", "conditions": [
            {"type": "contains", "value": "o"}, {"type": "eq", "value": "East"}]},
          "account": {"type": "not_in", "value": ["b"]}},
         "region IN ('North', 'South', 'East', 'Zero') AND account IS DISTINCT FROM 'b'"),
        ({"global": "A"}, "(contains(lower(region), 'a') OR contains(lower(account), 'a'))"),
    ]:
        with Report(rows, root, filters=filters, **options) as report:
            report.assert_shows(report.read(), Walk(rows, root, where=where, **options))


def test_a_filter_on_a_figure_chooses_the_rows_of_the_first_level():
    """REQ-RPT-003: the levels below show all that these rows consist of, so every level adds up."""
    rows = plain([("North", "a", 5), ("North", "b", 9), ("South", "a", 2), ("South", "b", 1), ("East", "a", 20)],
                 "region", "account", "v")
    root = {"field": "region", "sortBy": "total", "defaultChild": {"field": "account", "sortBy": "total"}}
    with Report(rows, root, measures=["total"], filters={"total": {"type": "gt", "value": 8}}) as report:
        assert [(row["_path"], row["total"]) for row in report.read().data] == [
            ("East", 20), ("East|||a", 20), ("North", 14), ("North|||b", 9), ("North|||a", 5), ("__grand_total__", 34)]
        both = {"operator": "AND", "conditions": [
            {"field": "account", "type": "in", "value": ["a"]}, {"field": "total", "type": "gt", "value": 2}]}
        assert [(row["_path"], row["total"]) for row in report.read(state={"filters": {"account": both}}).data] == [
            ("East", 20), ("East|||a", 20), ("North", 5), ("North|||a", 5), ("__grand_total__", 25)]
        root["topN"] = 1
        assert [(row["_path"], row["total"]) for row in report.read().data] == [
            ("East", 20), ("East|||a", 20), ("__other__", 14), ("__grand_total__", 34)]


SIZE = {"id": "__custom_category__size", "field": "__custom_category__size", "name": "Size", "fallbackLabel": "small",
        "rules": [{"label": "large", "condition": {"op": "AND", "clauses": [
            {"field": "w", "operator": "gte", "value": 3}]}}]}
NAMES = [{"measureAlias": name, "label": name.title()} for name in ("total", "mean", "filled")]
VIEWS = {
    "": {},
    "pivot columns": {"pivoted": True},
    "measures as rows": {"measure_axis": {"placement": "rows", "members": NAMES}, "row_fields": ["region", "desk"]},
    "measures as rows, pivot columns": {
        "measure_axis": {"placement": "rows", "members": NAMES}, "row_fields": ["desk"], "pivoted": True},
    "measures as columns": {"measure_axis": {"placement": "columns", "members": NAMES}},
    "measures as columns, pivot columns": {
        "measure_axis": {"placement": "columns", "members": NAMES}, "pivoted": True},
    "a category below": {"custom_dimensions": [SIZE], "row_fields": ["region", SIZE["id"]]},
    "a category above": {"custom_dimensions": [SIZE], "row_fields": [SIZE["id"], "region"]},
    "figures beside others": {"val_configs": [
        {"field": "w", "agg": "sum", "alias": name, "windowFn": name}
        for name in ("percent_of_parent", "percent_of_grand_total", "rank", "cumulative")]},
}


@pytest.mark.parametrize("few", [None, 0], ids=["", "each open group is counted"])
@pytest.mark.parametrize("view", VIEWS)
def test_a_report_without_rules_has_the_rows_of_the_table(monkeypatch, view, few):
    """REQ-RPT-001: its levels are the same groups, in the same order, with the same figures."""
    if few is not None:
        monkeypatch.setattr(report_rows, "_FEW", few)
    pick = random.Random(view)
    state = {"row_fields": ["region", "desk", "account"], "measures": ["total", "mean", "filled"], **VIEWS[view]}
    root: Optional[Dict[str, Any]] = None
    for field in reversed(state["row_fields"]):
        root = {"field": field, **({"defaultChild": root} if root else {})}
    sorts = [[], [{"id": "region", "desc": True}], *([[{"id": "total", "desc": True}]] if view in (
        "", "a category below", "a category above") else [])]
    with Report(records(pick, 100), root, **state) as report:

        def same(first: int = 0, last: int = 2000, **asked: Any) -> List[Dict[str, Any]]:
            shown = report.read(first, last, state=asked)
            table = report.read(first, last, state={**asked, "view_mode": "pivot"})
            assert [{name: value for name, value in row.items() if name in other} for row, other in zip(
                shown.data, table.data)] == table.data
            assert (len(shown.data), shown.total_rows, shown.color_scale_stats) == (
                len(table.data), table.total_rows, table.color_scale_stats)
            return shown.data

        for sorting in sorts:
            whole = same(sorting=sorting, expanded=True)
            groups = [grid_id(row) for row in whole if row["_has_children"]]
            for expanded in ({}, {name: True for name in pick.sample(groups, min(9, len(groups)))}):
                size = len(same(sorting=sorting, expanded=expanded))
                for _ in range(3):
                    first = pick.randrange(size)
                    same(first, first + pick.choice([0, 5, 30]), sorting=sorting, expanded=expanded)


def test_a_level_without_an_order_of_its_own_has_that_of_the_table():
    rows = plain([("a", 1, 1), ("a", 2, 7), ("b", 1, 9), ("b", 2, 3), ("c", 3, 30)], "region", "desk", "v")
    root = {"field": "region", "defaultChild": {"field": "desk"}}
    with Report(rows, root, measures=["total"]) as report:

        def order(sorting: Any) -> List[str]:
            return [row["_path"] for row in report.read(state={"sorting": sorting}).data[:-1]]

        assert order([]) == ["a", "a|||1", "a|||2", "b", "b|||1", "b|||2", "c", "c|||3"]
        assert order([{"id": "total", "desc": True}]) == [
            "c", "c|||3", "b", "b|||1", "b|||2", "a", "a|||2", "a|||1"]
        assert order([{"id": "desk", "desc": True}]) == [
            "a", "a|||2", "a|||1", "b", "b|||2", "b|||1", "c", "c|||3"]
        assert order([{"id": "region", "desc": True}]) == order([{"id": "hierarchy", "desc": True}]) == [
            "c", "c|||3", "b", "b|||1", "b|||2", "a", "a|||1", "a|||2"]
        root["sortBy"], root["sortDir"] = "__field__", "asc"
        assert order([{"id": "total", "desc": True}]) == [
            "a", "a|||2", "a|||1", "b", "b|||1", "b|||2", "c", "c|||3"]


def test_an_order_of_tenors_is_for_the_level_that_it_names():
    rows = plain([(group, name) for group in "ab" for name in ("3M", "9D", "1Y")], "region", "account")
    root = {"field": "region", "defaultChild": {"field": "account"}}
    with Report(rows, root, measures=["total"]) as report:
        for desc, shown in ((False, ["9D", "3M", "1Y"]), (True, ["1Y", "3M", "9D"])):
            answer = report.read(state={"sorting": [{"id": "account", "desc": desc, "semanticType": "tenor"}]})
            assert [row["_id"] for row in answer.data[:-1]] == ["a", *shown, "b", *shown]


def test_magnitudes_order_numbers_and_leave_texts_and_dates_as_they_are():
    """REQ-RPT-001: a level can ask for the order of magnitudes whatever its figure is."""
    rows = plain([("a", -9, "y"), ("b", 5, "x"), ("c", 7, "z")], "region", "v", "account")
    first = {"field": "account", "agg": "min", "alias": "first"}
    configs = [first, {"field": "v", "agg": "sum", "alias": "total"}, {"field": "v", "agg": "max"}]
    for by, falling, rising in [("total", "acb", "bca"), ("v_max", "acb", "bca"), ("first", "cab", "bac"),
                                ("__field__", "cba", "abc")]:
        for direction, shown in (("desc", falling), ("asc", rising)):
            root = {"field": "region", "sortBy": by, "sortDir": direction, "sortAbs": True}
            with Report(rows, root, measures=["total"], val_configs=configs) as report:
                assert "".join(row["region"] or "" for row in report.read().data) == shown, (by, direction)


def test_a_level_can_go_by_a_formula_over_the_shares_that_it_shows(monkeypatch):
    """REQ-RPT-001, REQ-AGG-011: whichever part of the level a page reads."""
    monkeypatch.setattr(report_rows, "_PART", 3)
    rows = plain([(f"R{group}", group * 7 % 11) for group in range(11)], "region", "v")
    configs = [{"field": "v", "agg": "sum", "alias": "total", "windowFn": "percent_of_grand_total"},
               {"field": "gap", "agg": "formula", "formulaScope": "columns",
                "formula": "([total] - 1) * ([total] - 1)"}]
    root = {"field": "region", "sortBy": "gap", "sortDir": "asc", "topN": 8}  # how near a share is to all of it
    values = [value / 55 for value in (10, 9, 8, 7, 6, 5, 4, 3, 2 + 1 + 0, 55)]
    with Report(rows, root, val_configs=configs) as report:
        whole = report.read().data
        assert [(row["total"], row["gap"]) for row in whole] == [
            pytest.approx((value, (value - 1) ** 2)) for value in values]
        for first, last in ((0, 1), (4, 6), (7, 8), (9, 9)):
            assert report.read(first, last, include_grand_total=False).data == whole[first:last + 1]


def test_only_groups_have_a_rank_or_a_running_figure():
    """REQ-RPT-002: they are those among all groups of a level. The row of the others is no group."""
    names = ("rank", "cumulative", "moving_avg", "percent_of_parent")
    configs = [{"field": "v", "agg": "sum", "alias": "my_rank"},
               *({"field": "v", "agg": "sum", "alias": name, "windowFn": name} for name in names),
               {"field": "twice", "agg": "formula", "formulaScope": "columns", "formula": "[rank] * 2"}]
    root = {"field": "region", "sortBy": "my_rank", "topN": 2, "defaultChild": {
        "field": "desk", "sortBy": "my_rank", "topN": 1}}
    rows = plain([("a", 1, 5), ("a", 2, 6), ("b", 1, 7), ("b", 2, 1), ("c", 1, 4), ("d", 1, 3)], "region", "desk", "v")
    with Report(rows, root, val_configs=configs) as report:
        cells = ("my_rank", *names, "twice")
        assert {row["_path"]: [row[name] for name in cells] for row in report.read().data[:-1]} == {
            "a": [11, 1, 11, 11, pytest.approx(11 / 26), 2], "a|||2": [6, 1, 6, 6, pytest.approx(6 / 11), 2],
            "a|||__other__": [5, None, None, None, None, None],
            "b": [8, 2, 19, 9.5, pytest.approx(8 / 26), 4], "b|||1": [7, 1, 7, 7, pytest.approx(7 / 8), 2],
            "b|||__other__": [1, None, None, None, None, None], "__other__": [7, None, None, None, None, None]}


# What a clause of a condition says, and the groups of GROUPS that it means.
GROUPS = [("Alpha", 5), ("alpine", 2), ("Beta", None), (None, 5), ("", 7)]
CLAUSES = [
    ("region", "eq", "Alpha", ["Alpha"]), ("region", "eq", "alpha", []), ("region", "eq", "", ["", None]),
    ("region", "not_eq", "Alpha", ["alpine", "Beta", None, ""]), ("region", "not_eq", "", ["Alpha", "alpine", "Beta"]),
    ("region", "in", ["Alpha", "Beta", "x"], ["Alpha", "Beta"]), ("region", "in", ["", "Beta"], ["Beta", None, ""]),
    ("region", "in", [None, "Beta"], ["Beta", None, ""]), ("region", "in", [], []),
    ("region", "not_in", ["", "Beta"], ["Alpha", "alpine"]),
    ("region", "contains", "AL", ["Alpha", "alpine"]), ("region", "not_contains", "AL", ["Beta", None, ""]),
    ("region", "gt", "A", []), ("region", None, "Beta", ["Beta"]),
    ("mean", "eq", "5", ["Alpha", None]), ("mean", "eq", "5.00", ["Alpha", None]), ("mean", "eq", "", ["Beta"]),
    ("mean", "not_eq", "5", ["alpine", "Beta", ""]), ("mean", "in", ["2.0", "7"], ["alpine", ""]),
    ("mean", "not_in", ["2.0", "7", ""], ["Alpha", None]), ("mean", "gt", "5", [""]),
    ("mean", "gte", "5", ["Alpha", None, ""]), ("mean", "lt", "5", ["alpine"]),
    ("mean", "lte", "5", ["Alpha", "alpine", None]), ("mean", "lt", "", []), ("mean", "gte", "many", []),
]


def condition_of(field: str, operator: Optional[str], wanted: Any) -> Dict[str, Any]:
    return {"op": "AND", "clauses": [{
        "field": field, **({"operator": operator} if operator else {}),
        **({"values": wanted} if isinstance(wanted, list) else {"value": wanted})}]}


@pytest.mark.parametrize("field, operator, wanted, shown", CLAUSES)
def test_a_condition_compares_texts_as_texts_and_figures_as_numbers(field, operator, wanted, shown):
    """REQ-RPT-002: a group without a name is an empty text, and a figure without a value is no number."""
    root = {"field": "region", "filters": condition_of(field, operator, wanted)}
    with Report(plain(GROUPS, "region", "v"), root, measures=["mean"]) as report:
        rows = report.read().data[:-1]
        assert {row["region"] for row in rows if not row.get("_isOther")} == set(shown)
        assert [row["_otherCount"] for row in rows if row.get("_isOther")] == (
            [len(GROUPS) - len(shown)] if len(shown) < len(GROUPS) else [])


@pytest.mark.parametrize("kind, values, texts", [
    (pa.bool_(), [False, True], ["false", "true"]),
    (pa.int64(), [0, 10], ["0", "10"]),
    (pa.float64(), [2.5, 5.0], ["2.5", "5"]),
    (pa.decimal128(10, 2), [Decimal("2.50"), Decimal("5.00")], ["2.5", "5"]),
    (pa.date32(), [date(2026, 3, 1), date(2026, 3, 2)], ["2026-03-01", "2026-03-02"]),
    (pa.timestamp("us"), [datetime(2026, 3, 1), datetime(2026, 3, 1, 9)],
     ["2026-03-01T00:00:00", "2026-03-01T09:00:00"]),
    (pa.string(), ["5", "True"], ["5", "True"]),
], ids=lambda kind: str(kind) if isinstance(kind, pa.DataType) else "")
def test_a_definition_names_a_group_as_the_page_writes_it(kind, values, texts):
    """REQ-RPT-002, REQ-RPT-005: in a condition, and where a value has a level of its own."""
    adapter = create_tanstack_adapter(backend_uri=":memory:")
    try:
        adapter.controller.load_data_from_arrow(TABLE, pa.table({"k": pa.array([*values, None], kind), "v": [1, 2, 3]}))

        def shown(root: Dict[str, Any]) -> List[Any]:
            answer = PivotRuntimeService(lambda: adapter).process(
                PivotViewState(row_fields=["k"], val_configs=[{"field": "v", "agg": "sum"}], view_mode="report",
                               report_def={"root": {"field": "k", "format": {"showSubtotal": False}, **root}},
                               show_col_totals=False),
                PivotRequestContext(table=TABLE, viewport_active=True, start_row=0, end_row=20))
            assert answer.status == "data", answer.message
            return [row["k"] for row in answer.data if root.get("filters") or row["_has_children"]]

        for value, text in [*zip(values, texts), (None, "")]:
            assert shown({"filters": condition_of("k", "eq", text)}) == [value]
            assert shown({"filters": condition_of("k", "not_in", [text])}) == [
                each for each in [*values, None] if each != value]
            assert shown({"childrenByValue": {text: {"field": "v"}}}) == [value]
    finally:
        adapter.controller.close()


def test_a_condition_can_compare_figures_that_the_page_does_not_show():
    """REQ-RPT-002: the figure of the whole row without row totals, and a cell outside the window of columns."""
    rows = plain([("a", "Q1", 5), ("a", "Q2", 6), ("b", "Q1", 5), ("b", "Q3", 9), ("c", "Q2", 2), ("c", "Q3", 3),
                  ("d", "Q1", 1)], "region", "period", "v")

    for name, value, shown in [("total", "6", "ab"), ("v_sum", "6", "ab"), ("Q3_total", "3", "bc")]:
        condition = condition_of(name, "gte", value)
        root = {"field": "region", "filters": condition, "defaultChild": {"field": "period"}}
        named = {"field": "region", "branches": [{"label": "Large", "condition": condition, "child": None}]}
        with Report(rows, root, measures=["total"], pivoted=True, row_totals=False, expanded={}) as report:
            page = report.read(0, 5, col_start=0, col_end=0)
            assert [row["_id"] for row in page.data] == [*shown, "Other", "Grand Total"], name
            assert {key for row in page.data for key in row if key.endswith("_total")} == {"Q1_total"}
            page = report.read(1, 2, col_start=0, col_end=0, include_grand_total=False,
                               state={"report_def": {"root": named}})
            assert [row["_reportDisplayLabel"] for row in page.data] == [
                "Large" if group in shown else group for group in "bc"], name


def test_the_names_of_figures_hold_with_the_measures_as_columns():
    """REQ-RPT-001, REQ-RPT-002: a level goes by the same measure wherever the names of the measures stand."""
    rows = records(random.Random(23))
    root = {**ONE, "sortBy": "mean", "sortAbs": True, "filters": {"op": "AND", "clauses": [
        {"field": "total", "operator": "gte", "value": "5"}]}}
    with Report(rows, root, measures=["total", "mean", "filled"]) as report:
        beside = report.read().data
        as_columns = report.read(state={"measure_axis": {"placement": "columns", "members": NAMES}}).data
        assert len(beside) == 5
        assert [(row["_path"], *(row[name] for name in ("total", "mean", "filled"))) for row in beside] == [
            (row["_path"], *(row[f"{name}___measure_value__"] for name in ("Total", "Mean", "Filled")))
            for row in as_columns]


@pytest.mark.parametrize("placement, pivoted", [("rows", False), ("rows", True), ("columns", True)])
def test_a_level_by_a_figure_that_no_column_has_is_refused(placement, pivoted):
    """The measures are members of the rows or of the pivot columns then."""
    rules = {"sortBy": "total", "topN": 2}, {"filters": {
        "op": "AND", "clauses": [{"field": "total", "operator": "gte", "value": "5"}]}}
    with Report(records(random.Random(29), 40), None, measures=["total", "mean", "filled"], pivoted=pivoted,
                measure_axis={"placement": placement, "members": NAMES}) as report:
        for rule in rules:
            answer = report.ask(state={"report_def": {"root": {"field": "region", **rule}}})
            assert (answer.status, answer.message) == ("error", "unsupported_query")
        by_name = {"field": "region", "sortBy": "__field__", "sortDir": "desc", "topN": 2}
        assert [row["region"] for row in report.read(state={"report_def": {"root": by_name}}).data if not row["depth"]][
            :2] == ["west", "Zero"]


@pytest.mark.parametrize("expanded", [True, None], ids=["all are open", "every other one is open"])
def test_a_page_reads_only_the_groups_that_it_shows(expanded):
    """However many groups are open: one request counts the rows below all of them."""
    rows = plain([(f"R{group:02d}", desk, group) for group in range(90) for desk in (1, 2, 3, None)],
                 "region", "desk", "v")
    root = {"field": "region", "defaultChild": {"field": "desk", "topN": 3}}
    opened = expanded or {f"R{group:02d}": True for group in range(0, 90, 2)}
    with Report(rows, root, measures=["total"], expanded=opened) as report:
        whole = report.read()
        assert whole.total_rows == len(whole.data) == 90 + (90 if expanded else 45) * 4 + 1
        read, asked = report.adapter.handle_virtual_scroll_request, []

        async def counted(request: Any, *args: Any, **options: Any) -> Any:
            asked.append(request)
            return await read(request, *args, **options)

        report.adapter.handle_virtual_scroll_request = counted
        for first in (0, 100, 200, whole.total_rows - 20):
            asked.clear()
            page = report.read(first, first + 19, needs_col_schema=False, include_grand_total=False)
            assert (page.data, page.total_rows) == (whole.data[first:first + 20], whole.total_rows)
            # The level, the count, and each open group on the page with its row "Other".
            assert len(asked) <= 2 + 2 * 5, first


def test_a_level_is_read_only_as_far_as_it_is_needed():
    """Until the open group and the rows of the page are found."""
    rows = plain([(f"R{group:04d}", group) for group in range(900)], "region", "v")
    root = {"field": "region", "defaultChild": {"field": "v"}}
    with Report(rows, root, measures=["total"], expanded={"R0003": True}) as report:
        read, asked = report.adapter.handle_virtual_scroll_request, []

        async def counted(request: Any, first: int, last: int, *args: Any, **options: Any) -> Any:
            asked.append((*request.grouping, first, last))
            return await read(request, first, last, *args, **options)

        report.adapter.handle_virtual_scroll_request = counted
        for first, last, wanted in [(0, 9, []), (505, 514, [("region", 500, 599)]), (890, 899, [("region", 800, 899)])]:
            asked.clear()
            page = report.read(first, last, needs_col_schema=False, include_grand_total=False)
            assert page.total_rows == 902
            assert [each for each in asked if each[0] == "region"] == [("region", 0, 99), *wanted], first
            assert len(asked) == 2 + len(wanted)


@pytest.mark.parametrize("rules", [{}, {"topN": 30}, {"filters": {
    "op": "AND", "clauses": [{"field": "total", "operator": "gte", "value": "0"}]}}], ids=["", "top 30", "condition"])
@pytest.mark.parametrize("expanded", [{}, {"R03": True, "R44": True}, True], ids=["closed", "two are open", "open"])
@pytest.mark.parametrize("first, last", [(0, 500), (20, 45)])
def test_a_report_ends_when_groups_go_while_it_is_read(monkeypatch, rules, expanded, first, last):
    """Its parts are requests of their own, and another program can remove records between two of them."""
    monkeypatch.setattr(report_rows, "_PART", 10)
    monkeypatch.setattr(report_rows, "_MOST", 20)
    rows = plain([(f"R{group:02d}", desk, group) for group in range(50) for desk in (1, 2)], "region", "desk", "v")
    root = {"field": "region", "defaultChild": {"field": "desk", "topN": 1}, **rules}
    for reads in range(1, 6):
        with Report(rows, root, measures=["total"], expanded=expanded) as report:
            read, asked = report.adapter.handle_virtual_scroll_request, []

            async def going(request: Any, *args: Any, **options: Any) -> Any:
                asked.append(request)
                assert len(asked) < 200, "the report never ends"
                if len(asked) == reads:
                    with report.adapter.controller.con.con.cursor() as other:
                        other.execute(f"DELETE FROM {TABLE} WHERE region >= 'R12'")
                    report.adapter.notify_changed(TABLE)
                return await read(request, *args, **options)

            report.adapter.handle_virtual_scroll_request = going
            answer = report.read(first, last)
            assert all(row["_otherCount"] > 0 for row in answer.data if row.get("_isOther"))
            report.adapter.handle_virtual_scroll_request = read
            after = report.read(0, 500)
            assert after.total_rows == len(after.data)
            if len(asked) < reads:
                assert reads > 1
                break  # it needs no more than these
            assert {row["region"] for row in after.data if not row["depth"] and not row.get("_isTotal")} == {
                f"R{group:02d}" for group in range(12)}


@pytest.mark.parametrize("rules", [{}, {"topN": 25}], ids=["", "top 25"])
def test_a_report_ends_although_an_answer_has_fewer_rows_than_it_counts(monkeypatch, rules):
    """The groups can be counted before another program removes some of them, and read after."""
    monkeypatch.setattr(report_rows, "_PART", 10)
    rows = plain([(f"R{group:02d}", group) for group in range(40)], "region", "v")
    for reads in range(1, 5):
        with Report(rows, {"field": "region", **rules}, measures=["total"]) as report:
            read, asked = report.adapter.handle_virtual_scroll_request, []

            async def fewer(request: Any, *args: Any, **options: Any) -> Any:
                asked.append(request)
                assert len(asked) < 50, "the report never ends"
                answer = await read(request, *args, **options)
                return replace(answer, data=answer.data[:4]) if len(asked) >= reads else answer

            report.adapter.handle_virtual_scroll_request = fewer
            answer = report.read(0, 60)
            assert answer.total_rows == len(answer.data) > 0


def test_a_list_of_levels_with_exceptions_stays_small():
    """A level is one node, whatever opens it."""
    levels = [{"field": f"f{depth}", "conditionalChildren": {
        str(value): {"field": f"x{depth}", "topN": value + 1} for value in range(9)}} for depth in range(30)]
    waiting, seen = [RuntimeReportService.report_root({"levels": levels})], {}
    while waiting:
        node = waiting.pop()
        if node and id(node) not in seen:
            seen[id(node)] = node
            waiting.extend([node.get("defaultChild"), *node.get("childrenByValue", {}).values()])
    assert len(seen) == 30 + 29 * 9 + 9


def test_levels_are_a_report_like_its_tree():
    """A definition by ``levels`` is the tree that the page makes of it (src/lib/hooks/normalization/reports.ts)."""
    rows = records(random.Random(5))
    region = {"field": "region", "label": "Region", "sortBy": "total", "sortDir": "desc", "topN": 3}
    desk, account = {"field": "desk", "topN": 2, "sortBy": "mean"}, {"field": "account", "sortBy": "total", "topN": 1}
    for levels, root in [
        ([region, desk, account], {**region, "defaultChild": {**desk, "defaultChild": account}}),
        ([{**region, "conditionalChildren": {"North": account}}, desk],
         {**region, "childrenByValue": {"North": account}, "defaultChild": desk}),
        ([{**region, "conditionalChildren": {"": account, "*": {"field": "period"}}}, desk],
         {**region, "childrenByValue": {"": account}, "defaultChild": {"field": "period"}}),
        ([{"topN": 2}, {"sortBy": "total"}], {"field": "region", "topN": 2, "defaultChild": {
            "field": "desk", "sortBy": "total", "defaultChild": {"field": "account"}}}),
        ({**region, "conditionalChildren": {"North": account, "*": desk}},
         {**region, "childrenByValue": {"North": account}, "defaultChild": desk}),
        ({**region, "childrenByValue": {"": account, "*": desk}},
         {**region, "childrenByValue": {"": account}, "defaultChild": desk}),
    ]:
        with Report(rows, None) as report:
            shown = report.read(state={"report_def": {"levels" if isinstance(levels, list) else "root": levels}})
            report.assert_shows(shown, Walk(rows, root))
            assert shown.data == report.read(state={"report_def": {"root": root}}).data


@pytest.mark.parametrize("definition", [
    None, {}, {"levels": []}, {"root": {"field": ""}}, {"root": {}, "levels": None}])
def test_a_report_without_a_definition_is_the_table(tmp_path, definition):
    rows = records(random.Random(6))
    with Report(rows, None, measures=["total"], expanded={"North": True}) as report:
        shown = report.read(state={"report_def": definition})
        table = report.read(state={"report_def": None, "view_mode": "pivot"})
        assert (shown.data, shown.total_rows) == (table.data, table.total_rows)
        for way in ("job", "answer"):
            report.state.report_def, report.state.view_mode = definition, "report"
            shown = export(report, way, tmp_path / way, {"allRows": True})
            report.state.report_def, report.state.view_mode = None, "pivot"
            assert shown == export(report, way, tmp_path / f"table {way}", {"allRows": True}), way
            assert len(shown) > 50


@pytest.mark.parametrize("layout", ["tabular", "outline", "hierarchy"])
def test_a_report_has_a_layout_of_its_own(tmp_path, layout):
    rows = records(random.Random(8))
    with Report(rows, TWO, measures=["total", "filled"]) as report:
        shown, written = report.read().data, export(report, "job", tmp_path / "report", {"allRows": True})
        for subtotals in (True, False):
            report.state.layout_mode, report.state.show_subtotals = layout, subtotals
            assert report.read().data == shown
            assert export(report, "job", tmp_path / f"{layout} {subtotals}", {"allRows": True}) == written


def test_a_report_tells_which_of_its_formulas_have_no_value():
    rows = plain([("a", 1, 2), ("a", 2, 0), ("b", 1, 3)], "region", "desk", "w")
    configs = [{"field": "w", "agg": "sum", "alias": "weight"},
               {"field": "inverse", "agg": "formula", "formula": "1 / w"}]
    root = {"field": "region", "defaultChild": {"field": "desk"}}
    with Report(rows, root, val_configs=configs, expanded={}) as report:
        assert report.read().formula_errors is None
        assert report.read(state={"expanded": {"a": True}}).formula_errors == {"inverse": "expression_error"}


def test_only_groups_colour_the_cells():
    """The row of what is left out can be far larger than any group that the report shows."""
    rows = plain([("a", 5), ("b", 3), ("c", 100), ("d", 200)], "region", "v")
    root = {"field": "region", "sortBy": "total", "sortDir": "asc", "topN": 2}
    with Report(rows, root, measures=["total"]) as report:
        answer = report.read()
        assert [row["total"] for row in answer.data] == [3, 5, 300, 308]
        assert answer.color_scale_stats == {"byCol": {"total": {"min": 3, "max": 5}}, "table": {"min": 3, "max": 5}}


# ------------------------------------------------------------------------------------- what a page does with a row


@pytest.mark.parametrize("pivoted", [False, True], ids=["", "pivot columns"])
def test_a_row_is_opened_and_closed_by_what_the_grid_calls_it(pivoted):
    """REQ-RPT-005: at every level, one row at a time, and all of them but some."""
    pick = random.Random(13)
    rows = records(pick, 90)
    root = {"field": "region", "topN": 6, "sortBy": "total", "defaultChild": {
        "field": "desk", "sortBy": "total", "topN": 4, "defaultChild": {"field": "account"}}}
    options = {"measures": ["total"], "pivoted": pivoted}
    with Report(rows, root, **options) as report:
        whole = report.read().data[:-1]
        groups = [row for row in whole if row["_has_children"]]
        paths = {id(row): path_of(row) for row in groups}
        for row in pick.sample(groups, 12):
            path = paths[id(row)]
            opened = {path[:depth] for depth in range(1, len(path) + 1)}
            ids = {grid_id(other): True for other in groups if paths[id(other)] in opened}
            shown = report.read(state={"expanded": ids})
            report.assert_shows(shown, Walk(rows, root, opened=opened, **options))
            assert {path_of(other) for other in shown.data[:-1] if other["_is_expanded"]} == opened
        closed = pick.sample(groups, 5)
        shown = report.read(state={"expanded": {"__ALL__": True, **{grid_id(row): False for row in closed}}})
        report.assert_shows(shown, Walk(
            rows, root, opened=set(paths.values()) - {paths[id(row)] for row in closed}, **options))
        stale = {"nobody": True, "North|||99": True, "@pivot-path:%5B%22gone%22%5D": True, "@pivot-path:": True}
        report.assert_shows(report.read(state={"expanded": stale}), Walk(rows, root, opened=set(), **options))


def test_an_id_that_is_no_member_of_its_level_opens_nothing():
    """REQ-RPT-005: the group without a name neither."""
    rows = plain([("North", None, "x"), ("North", 1, "y")], "region", "desk", "account")
    root = {"field": "region", "defaultChild": {"field": "desk", "defaultChild": {"field": "account"}}}
    ids = ["North", "North|||abc", "North|||1.5", "North|||"]
    with Report(rows, root, measures=["pieces"], expanded=dict.fromkeys(ids, True)) as report:
        assert [(row["_path"], row["_is_expanded"]) for row in report.read().data[:-1]] == [
            ("North", True), ("North|||1", False), ("North|||", False)]


def test_every_row_has_its_records():
    """REQ-RPT-005: the page asks for the records of a row with the key and the fields that the row carries."""
    rows = records(random.Random(17), 120)
    root = {"field": "region", "sortBy": "filled", "defaultChild": {
        "field": "desk", "defaultChild": {"field": "account"}}}
    with Report(rows, root, measures=["filled"], viewer="A") as report:
        mine = [row for row in rows if row["tenant"] == "A"]
        shown = report.read().data[:-1]
        assert {row["depth"] for row in shown} == {0, 1, 2}
        for row in shown[::3]:
            detail = report.ask(state={"detail_request": {
                "rowPath": row["_path"], "rowKey": row["_rowKey"], "rowFields": row["_pathFields"], "pageSize": 200,
            }}, trigger_prop="pivot.detailRequest").detail_payload
            members = [row[field] for field in row["_pathFields"]]
            wanted = [record for record in mine if [record[field] for field in row["_pathFields"]] == members]
            assert detail["totalRows"] == len(wanted) > 0, members
            assert sorted(map(str, ([record[name] for name in SCHEMA.names] for record in detail["rows"]))) == sorted(
                map(str, ([record[name] for name in SCHEMA.names] for record in wanted)))


@pytest.mark.parametrize("pivoted", [False, True], ids=["", "pivot columns"])
@pytest.mark.parametrize("way", ["job", "answer"])
def test_an_export_has_the_rows_of_the_report(tmp_path, way, pivoted):
    """REQ-RPT-006: all of them, whatever is open, with the labels and the figures that the page shows."""
    pick = random.Random(19)
    rows = records(pick, 300)
    root = {"field": "region", "sortBy": "total", "topN": 4, "format": {"labelPrefix": "<", "labelSuffix": ">"},
            "defaultChild": {"field": "desk", "sortBy": "mean", "topN": 2, "defaultChild": {"field": "account"}}}
    options = {"measures": ["total", "mean", "filled"], "pivoted": pivoted}
    walk = Walk(rows, root, where="tenant = 'A'", **options)
    with Report(rows, root, viewer="A", expanded={}, **options) as report:
        document = export(report, way, tmp_path, {"allRows": True, "colIds": ["hierarchy", *report.names]})
        wanted = [(row.label, report.show(row)) for row in walk.rows()]
        wanted.append(("Grand Total", report.show(Row((), (), walk.total(), "Grand Total", ""))))
        assert len(wanted) > 32
        assert [line[0] for line in document[1:]] == [label for label, _ in wanted]
        for line, (label, figures) in zip(document[1:], wanted):
            assert [None if cell == "" else float(cell) for cell in line[1:]] == pytest.approx(
                list(figures.values())), label


def test_an_export_of_the_page_has_the_columns_that_it_names(tmp_path):
    """REQ-RPT-006: wherever they are in the list of all pivot columns."""
    rows = plain([(group, f"P{period:02d}", period) for group in "ab" for period in range(40)], "region", "period", "v")
    with Report(rows, {"field": "region"}, measures=["total"], pivoted=True) as report:
        document = export(report, "answer", tmp_path, {"colIds": ["hierarchy", "P39_total", "P02_total"]})
        assert document[1:] == [["a", "39", "2"], ["b", "39", "2"], ["Grand Total", "78", "4"]]


def test_a_report_whose_columns_change_meanwhile_is_not_exported(tmp_path):
    """REQ-RPT-006: all rows of a file have the same columns."""
    rows = plain([(f"R{group:02d}", group) for group in range(90)], "region", "v")
    with Report(rows, {"field": "region"}, measures=["total"], pivoted=True) as report:
        read, asked = report.adapter.handle_virtual_scroll_request, []

        async def adding(request: Any, *args: Any, **options: Any) -> Any:
            asked.append(request)
            if len(asked) == 3:
                report.adapter.push_stream_changes(TABLE, [{**rows[0], "region": "R89", "period": "Q2"}], mode="insert")
            return await read(request, *args, **options)

        report.adapter.handle_virtual_scroll_request = adding
        with pytest.raises(AssertionError, match="export_layout_changed"):
            export(report, "job", tmp_path, {"allRows": True})


def export(report: Report, way: str, folder: Any, asked: Dict[str, Any]) -> List[List[str]]:
    state = {"export_request": {"format": "csv", **asked}}
    if way == "answer":
        payload = report.ask(state=state, trigger_prop="pivot.exportRequest", col_end=None).export_payload
        try:
            return read_csv_export(payload["contentPath"])
        finally:
            os.remove(payload["contentPath"])
    runner, store, payloads, _, _, context, job = setup_runner(
        folder, report.adapter, governor=report.adapter.controller.resource_governor)
    try:
        runner.start(job, PivotRequestContext(**{**vars(context), **report.who}),
                     PivotViewState(**{**vars(report.state), **state}))
        done = wait_for(lambda: (item := snapshot(store)).phase in {"completed", "failed"} and item, timeout=30)
        assert done.phase == "completed", done.error_code
        return read_csv_export(payloads.get(done.payload_ref["id"]).file_path)
    finally:
        runner.close()
        payloads.clear()
