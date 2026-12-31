"""A share of a total is that of the whole view (REQ-AGG-011): of each row under its filters and its viewer's rights.

It is the same on every page and in every layout, with closed or open groups, and whether the total is shown or not.
The values and the totals that the shares are compared with come from plain SQL.
"""

from __future__ import annotations

import asyncio
import itertools
import math
import random
import sqlite3
import uuid

import duckdb
import ibis
import pyarrow as pa
import pytest

from pivot_engine import create_tanstack_adapter
from pivot_engine.core.identity import CanonicalPathCodec
from pivot_engine.types.pivot_spec import Measure, PivotSpec

from .live_support import postgres_uri
from .test_live_recomputed_measures import Desk, formula, state, value

ALL = object()  # in the place of a member: every one of them
PAGE = 48  # rows, as many as the browser asks for at once
AGGS = ["sum", "avg", "median", "max", "count"]
SHARES = {"total": "percent_of_grand_total", "column": "percent_of_col", "row": "percent_of_row"}
TOTALS = {"a positive total": 10, "a negative total": -10, "no total": 0}
VIEWS = {
    "closed": {"expanded": {}},
    "closed, no total": {"expanded": {}, "showColTotals": False},
    "one open, no total": {"expanded": {"D005": True, "D101": True}, "showColTotals": False},
    "open": {"expanded": True},
    "tabular, no total": {"layoutMode": "tabular", "showColTotals": False},
    "tabular without subtotals": {"layoutMode": "tabular", "showSubtotals": False},
    "tabular without subtotals, no total": {"layoutMode": "tabular", "showSubtotals": False, "showColTotals": False},
}


def rows_of(total: int) -> list[dict]:
    """More desks than fit on a page. The sums of each book in each quarter are ``total``, so those of all are its
    multiples."""
    pick = random.Random(11)
    desks = [None, *(f"D{number:03d}" for number in range(110))]
    rows = [{"desk": pick.choice(desks), "book": pick.choice(["Core", "Macro"]), "quarter": pick.choice(["Q1", "Q2"]),
             "pnl": pick.choice([None, *range(-40, 60)]), "size": pick.randint(1, 3)} for _ in range(600)]
    for book, quarter in itertools.product(["Core", "Macro"], ["Q1", "Q2"]):
        added = sum(row["pnl"] or 0 for row in rows if (row["book"], row["quarter"]) == (book, quarter))
        rows.append({"desk": "rest", "book": book, "quarter": quarter, "pnl": total - added, "size": 1})
    return [{"id": number, **row} for number, row in enumerate(rows)]


def plain(rows: list[dict], where: str = "TRUE") -> dict:
    """``{(aggregation, desk, book, quarter): value}`` from SQL."""
    names = ["desk", "book", "quarter"]
    con = duckdb.connect()
    con.register("trades", pa.Table.from_pylist(rows))
    columns = [f"grouping({name}), {name}" for name in names] + [f"{agg}(pnl)" for agg in AGGS]
    found = con.execute(
        f"SELECT {', '.join(columns)} FROM trades WHERE {where} GROUP BY CUBE ({', '.join(names)})").fetchall()
    return {(agg, *(ALL if row[at] else row[at + 1] for at in (0, 2, 4))): row[6 + number]
            for row in found for number, agg in enumerate(AGGS)}


def share_of(values: dict, agg: str, share: str, desk=ALL, book=ALL, quarter=ALL):
    of = {"total": (ALL, ALL, ALL), "column": (ALL, ALL, quarter), "row": (desk, book, ALL)}[share]
    whole, part = values.get((agg, *of)), values.get((agg, desk, book, quarter), 0 if agg == "count" else None)
    found = math.nan if part is None or not whole or math.isinf(whole) else float(part) / float(whole)
    return found if math.isfinite(found) else None


def measures(aggs=AGGS, shares=tuple(SHARES)) -> list[dict]:
    return [value(agg, windowFn=SHARES[share], alias=f"{agg}_{share}") for agg in aggs for share in shares]


def differences(shown: list[dict], values: dict, columns: tuple, aggs=AGGS) -> list:
    """The shares of these rows that are not those of SQL."""
    found = []
    for row in shown:
        members = CanonicalPathCodec.decode(row["_rowKey"])
        desk, book = (*members, ALL, ALL)[:2]
        for agg, share in itertools.product(aggs, SHARES):
            for quarter, name in ({"Q1": "Q1_", "Q2": "Q2_", ALL: "__RowTotal__"} if columns else {ALL: ""}).items():
                expected = share_of(values, agg, share, desk, book, quarter)
                got = row.get(f"{name}{agg}_{share}", "absent")
                if got != (None if expected is None else pytest.approx(expected, rel=1e-9, abs=1e-12)):
                    found.append((members, f"{name}{agg}_{share}", got, expected))
    return found


def pages(desk: Desk, user, shown: dict, pick: random.Random) -> list[dict]:
    """Every row of a view, read page by page in any order, and the first page once more at the end."""
    def answer(start):
        return desk.answer(user, shown, start, start + PAGE - 1, col_start=0, col_end=99)

    count = answer(0)["rowCount"]
    starts = list(range(0, count, PAGE))
    pick.shuffle(starts)
    found = {start: answer(start)["data"] for start in [*starts, 0]}
    rows = {row["_rowKey"] + str(row.get("_isTabularSubtotal")): row for start in sorted(found) for row in found[start]}
    assert len(rows) == count > PAGE
    return list(rows.values())


@pytest.mark.parametrize("columns", [(), ("quarter",)], ids=["", "by quarter"])
@pytest.mark.parametrize("books", [("Core", "Macro"), ("Core",)], ids=["", "with a right"])
@pytest.mark.parametrize("total", TOTALS.values(), ids=TOTALS)
def test_a_share_is_that_of_the_whole_view_on_every_page(total, books, columns):
    rows, pick = rows_of(total), random.Random(3)
    values, desk = plain(rows, f"list_contains({list(books)}, book)"), Desk(rows)
    try:
        for view in VIEWS.values():
            shown = pages(desk, desk.user(*books), state(measures(), columns, **view), pick)
            assert not differences(shown, values, columns)[:5], view
            assert any(row["_path"] == "__grand_total__" for row in shown) == view.get("showColTotals", True)
    finally:
        desk.close()


@pytest.mark.parametrize("columns", [(), ("quarter",)], ids=["", "by quarter"])
def test_an_infinite_total_has_no_shares(columns):
    rows = rows_of(10)
    rows[0]["pnl"] = math.inf
    desk = Desk(rows)
    try:
        user, asked = desk.user("Core", "Macro"), state(measures(), columns)
        shown = pages(desk, user, asked, random.Random(3))
        assert not differences(shown, plain(rows), columns)[:5]
        assert math.isinf(plain(rows)["sum", ALL, ALL, ALL])
        view = desk.open(user, asked)
        view.settle()
        view.assert_equals({row["_path"]: row for row in shown if row["_path"] in view.rows})
        assert len(view.rows) > PAGE
    finally:
        desk.close()


# --------------------------------------------------------------------- the order


def expected_paths(values: dict, agg: str, share: str | None, quarter, shown: dict) -> list[tuple]:
    """The groups as a sort by one column of shares has them (REQ-SORT-007): without a share they come last. ``share``
    None: a column of values."""
    sort, groups = shown["sorting"][0], {key[1:3] for key in values if key[3] is ALL and key[1] is not ALL}
    absolute = sort.get("sortType") == "absolute"

    def place(group):
        # Every row is the whole of itself, so these are ordered by their values.
        own = share is None or share == "row" and quarter is ALL
        found = values.get((agg, *group, quarter)) if own else share_of(values, agg, share, *group, quarter)
        names = [(name is None, name or "") for name in group if name is not ALL]
        if found is None:
            return True, 0, names
        return False, (abs(found) if absolute else found) * (-1 if sort["desc"] else 1), names

    leaves = sorted((group for group in groups if group[1] is not ALL), key=place)
    if shown.get("layoutMode") == "tabular":  # without subtotals
        return leaves
    desks = sorted((group for group in groups if group[1] is ALL), key=place)
    return [group[:1] if group[1] is ALL else group
            for desk in desks for group in (desk, *(leaf for leaf in leaves if leaf[0] == desk[0]))]


@pytest.mark.parametrize("share", SHARES)
@pytest.mark.parametrize("total", TOTALS.values(), ids=TOTALS)
def test_the_rows_are_in_the_order_of_the_shares_that_they_show(total, share):
    rows, pick = rows_of(total), random.Random(5)
    values, desk = plain(rows), Desk(rows)
    user, layouts = desk.user("Core", "Macro"), (VIEWS["open"], VIEWS["tabular without subtotals"])
    try:
        for (columns, quarter), sort in itertools.product(
                (((), ALL), (("quarter",), "Q1"), (("quarter",), ALL)),
                ({"desc": False}, {"desc": True}, {"desc": True, "sortType": "absolute"})):
            agg = pick.choice(["sum", "median"])
            column = f"{agg}_{share}"
            if columns:
                column = f"__RowTotal__{column}" if quarter is ALL else f"{quarter}_{column}"
            shown = state(measures([agg], [share]), columns, sorting=[{"id": column, **sort}], showColTotals=False,
                          **layouts[pick.random() < 0.5], showRowTotals=pick.random() < 0.5)
            paths = [CanonicalPathCodec.decode(row["_rowKey"]) for row in pages(desk, user, shown, pick)]
            assert paths == expected_paths(values, agg, share, quarter, shown), shown
            path = pick.choice(paths)
            found = desk.answer(user, shown, intent="analysis", locatePath=list(path))["data"]
            assert found == [{"_rowIndex": paths.index(path)}]
    finally:
        desk.close()


def test_each_column_is_in_the_order_of_its_own_total():
    """One of them can be above zero and the next one below, and a change of the data can turn them round."""
    pick = random.Random(7)
    rows = [{"id": number, "desk": f"D{number % 7}", "book": "Core", "quarter": f"Q{1 + number % 3}",
             "pnl": pick.randint(-20, 20), "size": 1} for number in range(80)]
    desk, quarters = Desk(rows), {"Q1": "Q1_", "Q2": "Q2_", "Q3": "Q3_", ALL: "__RowTotal__"}
    user = desk.user("Core")
    try:
        for totals in itertools.permutations((10, -10, 0)):
            now = plain(rows)
            added = [{"id": len(rows) + n, "desk": f"D{n}", "book": "Core", "quarter": quarter, "size": 1,
                      "pnl": total - now["sum", ALL, ALL, quarter]}
                     for n, (quarter, total) in enumerate(zip(quarters, totals))]
            desk.commit(added, "insert")
            rows += added
            values = plain(rows)
            assert [values["sum", ALL, ALL, quarter] for quarter in quarters] == [*totals, 0]
            for share, (quarter, name) in itertools.product(["column", "total", "column"], quarters.items()):
                shown = state(measures(["sum", "max"]), ("quarter",), sorting=[
                    {"id": f"{name}{pick.choice(['sum', 'max'])}_{share}", "desc": pick.random() < 0.5}])
                agg = shown["sorting"][0]["id"].removeprefix(name).split("_")[0]
                found = desk.answer(user, shown, 0, PAGE)["data"]
                paths = [CanonicalPathCodec.decode(row["_rowKey"]) for row in found[:-1]]
                assert paths == expected_paths(values, agg, share, quarter, shown), (totals, shown["sorting"])
    finally:
        desk.close()


# --------------------------------------------------------------------- other questions about the same view


@pytest.fixture(scope="module")
def trades():
    built = Desk(rows_of(-10))
    yield built
    built.close()


CLASSES = [{"id": "class", "field": "book", "name": "Class", "fallbackLabel": "Other", "rules": [
    {"label": "Main", "condition": {"op": "AND", "clauses": [{"field": "size", "operator": "gt", "value": 1}]}}]}]
QUESTIONS = {
    "a filter": {"filters": {"size": {"type": "gte", "value": 2}}},
    "a filter on a value": {"filters": {"plain": {"type": "gt", "value": 0}}},
    "a filter on a share": {"filters": {"sum_total": {"type": "gt", "value": 0}}},  # it compares the value
    "a custom dimension": {"customDimensions": CLASSES, "rowFields": ["__custom_category__class", "desk"]},
    "groups of any depth": {"groupAllowUnbalanced": True, "unbalancedValues": [None], "rowFields": ["book", "desk"]},
}


@pytest.mark.parametrize(("question", "columns"), [
    *((question, ()) for question in QUESTIONS), *((question, ("quarter",)) for question in [*QUESTIONS][:-1])])
def test_a_share_is_that_of_the_total_that_its_view_shows(trades, question, columns):
    user, pick = trades.user("Core", "Macro"), random.Random(1)
    figures = [value("sum", alias="plain"), *measures(["sum"])]
    asked = state(figures, columns, **{"rowFields": ["desk"], **QUESTIONS[question]})
    shown = {row["_rowKey"]: row for row in pages(trades, user, asked, pick)}
    total = shown.pop("[]")
    assert shown
    for row in shown.values():
        for name in ("Q1_", "Q2_", "__RowTotal__") if columns else ("",):
            of = {"total": total["__RowTotal__plain" if columns else "plain"], "column": total[f"{name}plain"],
                  "row": row["__RowTotal__plain" if columns else "plain"]}
            for share, whole in of.items():
                found, plain_value = row[f"{name}sum_{share}"], row[f"{name}plain"]
                assert found == (pytest.approx(plain_value / whole) if plain_value is not None and whole else None)
    hidden = pages(trades, user, {**asked, "showColTotals": False}, pick)
    assert {row["_rowKey"]: {**row} for row in hidden}.keys() == shown.keys()
    names = [name for name in total if "sum_" in name]
    assert names and all(row[name] == shown[row["_rowKey"]][name] for row in hidden for name in names)


def test_a_value_and_its_shares_are_answers_of_their_own(trades):
    """They have one name here, and each is asked for again after the others."""
    user, values = trades.user("Core", "Macro"), plain(rows_of(-10))
    for share in [None, *SHARES, None, *SHARES]:
        asked = state([value("sum", alias="figure", windowFn=SHARES.get(share))], ("quarter",), rowFields=["desk"])
        for row in trades.answer(user, asked, 0, 200)["data"]:
            desk = (*CanonicalPathCodec.decode(row["_rowKey"]), ALL)[0]
            expected = values.get(("sum", desk, ALL, "Q1")) if share is None else share_of(
                values, "sum", share, desk, quarter="Q1")
            assert row["Q1_figure"] == (None if expected is None else pytest.approx(expected)), share


def test_a_formula_reads_the_value_and_not_the_share(trades):
    """A formula over measures has the values; one over the columns that are shown has what they show."""
    asked = state([
        value("sum", alias="part", windowFn=SHARES["total"]), value("sum", alias="plain"), formula("pnl * 2", "twice"),
        formula("[part] * 2", "shown", formulaScope="columns")], rowFields=["desk"])
    rows = trades.answer(trades.user("Core"), asked, 48, 95, include_grand_total=True)["data"]
    assert len(rows) == 49 and rows[-1]["part"] == 1
    for row in rows:
        if row["plain"] is None:
            assert row["part"] is row["twice"] is row["shown"] is None
            continue
        assert row["part"] == pytest.approx(row["plain"] / rows[-1]["plain"])
        assert (row["twice"], row["shown"]) == (row["plain"] * 2, pytest.approx(row["part"] * 2))


def test_a_chart_shows_the_shares_of_the_whole_view(trades):
    rows = trades.answer(trades.user("Core"), state(measures(), rowFields=["desk"]), 0, 200)["data"]
    asked = state(measures(), rowFields=["desk"], showColTotals=False)
    response = asyncio.run(trades.gateway.process({
        "schemaVersion": 1, "kind": "chart", "requestId": "chart", "table": "trades", "sessionId": "s",
        "clientInstance": "chart", "stateEpoch": 1, "windowSeq": 1, "abortGeneration": 1, "state": asked,
        "payload": {"table": "trades", "start": 60, "end": 80, "intent": "chart"},
    }, principal=trades.user("Core")))
    charted = response["payload"]["rows"]
    assert len(charted) == 21
    names = [measure["alias"] for measure in measures()]
    assert [[row[name] for name in names] for row in charted] == [[row[name] for name in names] for row in rows[60:81]]


@pytest.mark.parametrize("placement", ["rows", "columns"])
def test_a_member_of_the_measure_axis_shows_its_value(trades, placement):
    """Its column has the values of several measures, so it has no total that all of them are parts of."""
    on_rows = placement == "rows"
    asked = [value("sum", windowFn=SHARES["total"], alias="share"), value("sum", alias="plain")]
    axis = {"placement": placement, "labelField": "measure", "valueField": "figure",
            "members": [{"measureAlias": each["alias"], "label": each["alias"]} for each in asked]}
    shown = trades.answer(trades.user("Core"), state(
        asked, () if on_rows else ("measure",), rowFields=["desk", *["measure"] * on_rows], measureAxis=axis),
        0, PAGE, col_start=0, col_end=99)["data"]
    values, found = plain(rows_of(-10), "book = 'Core'"), {}
    for row in shown:
        if on_rows and row.get("measure"):
            found[row["desk"], row["measure"]] = row["figure"]
        elif not on_rows and row["_path"] != "__grand_total__":
            found.update({(row["desk"], name): row[f"{name}_figure"] for name in ("share", "plain")})
    assert len(found) > PAGE / 2
    assert found == {(desk, name): values["sum", desk, ALL, ALL] for desk, name in found}


def test_the_pages_of_a_query_have_the_shares_of_the_whole_table():
    rows = rows_of(-10)
    controller = create_tanstack_adapter(f":memory:{uuid.uuid4().hex}").controller
    controller.load_data_from_arrow("trades", pa.Table.from_pylist(rows))
    values, found, cursor = plain(rows), {}, None
    while cursor or not found:
        page = controller.run_pivot(PivotSpec(
            "trades", rows=["desk"], sort=[{"field": "part", "order": "desc"}], limit=40, cursor=cursor,
            measures=[Measure("pnl", "sum", "part", window_func="percent_of_total")]), return_format="dict")
        found.update((row[0], row[page["columns"].index("part")]) for row in page["rows"])
        cursor = page["next_cursor"]
    controller.close()
    desks = {key[1] for key in values if key[2] is key[3] is ALL is not key[1]}
    assert found == pytest.approx({desk: share_of(values, "sum", "total", desk) for desk in desks})
    order = [share for share in found.values() if share is not None]
    assert order == sorted(order, reverse=True) and len(found) > 100


# --------------------------------------------------------------------- other databases


@pytest.fixture(params=["sqlite", "postgres"])
def elsewhere(request, tmp_path):
    """``(rows, adapter)`` of the same table in another database."""
    rows, name = rows_of(-10), f"trades_{uuid.uuid4().hex[:12]}"
    if request.param == "sqlite":
        writer, mark = sqlite3.connect(tmp_path / "trades.db", isolation_level=None), "?"
    else:
        writer, mark = pytest.importorskip("psycopg").connect(postgres_uri(), autocommit=True), "%s"
    writer.execute(f"CREATE TABLE {name} (id INTEGER, desk TEXT, book TEXT, quarter TEXT, pnl INTEGER, size INTEGER)")
    writer.execute("BEGIN")
    writer.cursor().executemany(
        f"INSERT INTO {name} VALUES ({', '.join([mark] * 6)})", [list(row.values()) for row in rows])
    writer.execute("COMMIT")
    con = ibis.sqlite.connect(tmp_path / "trades.db") if request.param == "sqlite" else ibis.connect(postgres_uri())
    adapter = create_tanstack_adapter(f":memory:{uuid.uuid4().hex}")
    adapter.controller.register_ibis_table("trades", con.table(name))
    yield rows, adapter
    adapter.controller.close()
    con.disconnect()
    writer.execute(f"DROP TABLE {name}")
    writer.close()


@pytest.mark.parametrize("columns", [(), ("quarter",)], ids=["", "by quarter"])
def test_other_databases_give_the_same_shares(elsewhere, columns):
    rows, adapter = elsewhere
    aggs = [agg for agg in AGGS if agg != "median"]  # SQLite has none
    desk, pick = Desk(rows, adapter=adapter), random.Random(3)
    for books in ("Core", "Macro"), ("Core",):
        values = plain(rows, f"list_contains({list(books)}, book)")
        for name in "one open, no total", "tabular without subtotals":
            shown = pages(desk, desk.user(*books), state(measures(aggs), columns, **VIEWS[name]), pick)
            assert not differences(shown, values, columns, aggs)[:5]
    for desc, share in itertools.product((False, True), (None, *SHARES)):
        # The value and each share of it have one name here.
        figure = value("sum", alias="figure", windowFn=SHARES.get(share))
        shown = state([figure], columns, rowFields=["desk"], showColTotals=False, sorting=[
            {"id": "Q2_figure" if columns else "figure", "desc": desc}])
        user, quarter = desk.user("Core", "Macro"), "Q2" if columns else ALL
        paths = [CanonicalPathCodec.decode(row["_rowKey"]) for row in pages(desk, user, shown, pick)]
        expected = expected_paths(plain(rows), "sum", share, quarter, shown)
        assert paths == [path for path in expected if len(path) == 1], shown["sorting"]
