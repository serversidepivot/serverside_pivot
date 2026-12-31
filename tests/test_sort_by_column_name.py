"""A column is sorted by its values whatever its name. The order of tenors (REQ-SORT-005) is for a row field of texts
that its name says holds tenors, or for a request that asks for it. A live view and an export have the same order."""

from __future__ import annotations

import asyncio
import csv
import datetime
import io

import pytest

from pivot_engine.core.rejection import RequestRejected
from pivot_engine.runtime import PivotRuntimeService
from pivot_engine.runtime.models import PivotRequestContext, PivotViewState
from pivot_engine.transport.request_mapper import named_as_tenors, row_sort

from .test_live_recomputed_measures import Desk, state, value

NAMES = ["delta", "alpha", "charlie", "bravo"]
TENORS = ["10Y", "1M", "2Y", "3M"]
DAYS = ["2030-01-01", "2027-01-01", "2029-01-01", "2028-01-01"]
COLUMNS = {
    "issuer": NAMES, "terminal": NAMES, "payment_terms": NAMES, "determined_by": NAMES,
    "maturity_date": [datetime.date.fromisoformat(day) for day in DAYS], "maturityDate": DAYS, "term_date": DAYS,
    "term": [4, 10, 3, 2], "term_years": [4, 1, 3, 2], "yearsToMaturity": ["d", "a", "c", "b"],
    "tenor": TENORS, "swapTenor": TENORS, "maturity_bucket": TENORS, "pillar": TENORS,
    "maturity": ["2030-01-01", "6M", "Jan 2029", "2Y"],
}
BY_VALUE = ["issuer", "terminal", "payment_terms", "determined_by", "maturity_date", "maturityDate", "term_date",
            "term", "term_years", "yearsToMaturity", "pillar"]
IN_ORDER = {**{name: sorted(COLUMNS[name]) for name in BY_VALUE},
            **dict.fromkeys(["tenor", "swapTenor", "maturity_bucket"], ["1M", "3M", "2Y", "10Y"]),
            # 6M and 2Y are tenors: 182.6 and 730.5 days. Jan 2029 and 2030-01-01 are days counted from 1970.
            "maturity": ["6M", "2Y", "Jan 2029", "2030-01-01"]}


@pytest.fixture(scope="module")
def desk():
    built = Desk([{**{name: values[i] for name, values in COLUMNS.items()}, "id": i, "quarter": f"Q{i % 2 + 1}",
                   "amount": amount} for i, amount in enumerate([4.0, 1.0, 3.0, 2.0])], {"mode": "global"})
    yield built
    built.close()


def shown(desk, view: dict) -> list:
    """The rows of the table, without its total."""
    return [row for row in desk.answer(desk.user(), view)["data"] if row["_path"] != "__grand_total__"]


def by(field: str, desc: bool, **more) -> dict:
    return state([value("sum", "amount")], rowFields=[field], sorting=[{"id": field, "desc": desc, **more}])


def process(desk, view: dict, **more):
    """What the runtime answers for the first rows of ``view``. ``more``: of its state."""
    service = PivotRuntimeService(adapter_getter=lambda: desk.adapter)
    return asyncio.run(service.process_async(
        PivotViewState(row_fields=view["rowFields"], val_configs=view["valConfigs"], sorting=view["sorting"], **more),
        PivotRequestContext(table="trades", viewport_active=True, start_row=0, end_row=9)))


@pytest.mark.parametrize("name, tenors", [
    ("tenor", True), ("swap_tenor", True), ("swapTenor", True), ("Maturity", True), ("tenor_bucket", True),
    ("maturity_bucket", True), ("term", True), ("long term", True), ("long_term", True),
    ("maturity_date", False), ("maturityDate", False), ("Maturity Date", False), ("term_years", False),
    ("tenor_in_days", False), ("day_of_maturity", False), ("term_months", False), ("month_term", False),
    ("terminal", False), ("payment_terms", False), ("determined_by", False), ("intermediate", False),
    ("tenors", False), ("maturities", False), ("issuer", False), ("updated_term", True),
])
def test_a_name_says_tenors_when_one_of_its_words_does_and_none_says_dates_or_numbers(name, tenors):
    assert named_as_tenors(name) is tenors


def test_the_sort_of_a_request_says_whether_the_name_suggested_the_order_of_tenors():
    suggested, = row_sort([{"id": "tenor", "desc": True}], grouping=["tenor"])
    assert (suggested["semanticType"], suggested["semanticImplied"]) == ("tenor", True)
    asked, = row_sort([{"id": "tenor", "desc": True, "semanticType": "tenor"}], grouping=["tenor"])
    assert asked["semanticType"] == "tenor" and "semanticImplied" not in asked
    for name, rows in ("terminal", ["terminal"]), ("tenor", ["issuer"]):  # and a measure can be named like that
        plain, = row_sort([{"id": name, "desc": True}], grouping=rows)
        assert plain == {"field": name, "order": "desc"}


@pytest.mark.parametrize("desc", [False, True], ids=["up", "down"])
@pytest.mark.parametrize("field", IN_ORDER)
def test_a_column_is_in_its_order_in_the_table_in_a_live_view_and_in_an_export(desk, field, desc):
    expected = [str(member) for member in IN_ORDER[field][::-1 if desc else 1]]
    view = by(field, desc)
    assert [row["_path"] for row in shown(desk, view)] == expected

    live = desk.open(desk.user(), view)
    frame = live.send("modify_viewport", {
        "subscriptionId": live.id, "startRow": 0, "endRow": 9, "sortMode": "live_sort"})
    assert [row["_path"] for row in frame["rows"]] == expected
    live.send("unsubscribe", {"subscriptionId": live.id})

    for all_rows in (True, False):
        answer = process(desk, view, export_request={"format": "csv", "allRows": all_rows})
        assert answer.status == "export", answer.message
        with open(answer.export_payload["contentPath"], encoding="utf-8-sig") as written:
            exported = [row[0].strip() for row in csv.reader(io.StringIO(written.read()))]
        assert [text for text in exported if text in expected] == expected


@pytest.mark.parametrize("desc", [False, True], ids=["up", "down"])
@pytest.mark.parametrize("columns, column", [
    ((), "maturity"), (("quarter",), "Q1_maturity"), (("quarter",), "__RowTotal__maturity")])
def test_a_figure_is_sorted_by_its_value_whatever_its_name(desk, columns, column, desc):
    """The maturity of a bond is a measure in one report and a row field in another."""
    view = state([value("max", "term", alias="maturity")], columns, rowFields=["issuer"],
                 sorting=[{"id": column, "desc": desc}])
    figures = [row[column] for row in shown(desk, view)]
    known = [figure for figure in figures if figure is not None]
    assert figures == [*sorted(known, reverse=desc), *[None] * (len(figures) - len(known))] and len(known) > 1


def test_the_order_of_tenors_that_a_request_asks_for_is_that_of_any_column_of_texts_and_of_no_other(desk):
    for desc in (False, True):
        rows = shown(desk, by("pillar", desc, semanticType="tenor"))
        assert [row["_path"] for row in rows] == IN_ORDER["tenor"][::-1 if desc else 1]
    refused = by("maturity_date", False, semanticType="tenor")
    assert process(desk, refused).status == "error"
    with pytest.raises(RequestRejected):
        desk.command(desk.user(), refused, "subscribe", {"startRow": 0, "endRow": 9}, None)
