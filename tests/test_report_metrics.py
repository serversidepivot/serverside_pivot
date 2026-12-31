"""ReportEditor metric keys must rank real overall aggregates with pivot axes."""

import random
import statistics

import pyarrow as pa
import pytest
from types import SimpleNamespace

from pivot_engine import create_tanstack_adapter
from pivot_engine.runtime import (
    PivotRequestContext, PivotRuntimeService, PivotViewState, RuntimeDatasetAuthorizer, report_rows,
)


class _ObservedAdapter:
    """Record real adapter calls without replacing aggregate execution."""

    def __init__(self, adapter, calls):
        self.adapter, self.calls = adapter, calls

    def __getattr__(self, name):
        return getattr(self.adapter, name)

    async def handle_request(self, request, **kwargs):
        self.calls.append(("aggregate", request, kwargs))
        return await self.adapter.handle_request(request, **kwargs)

    async def handle_virtual_scroll_request(self, request, *args, **kwargs):
        self.calls.append(("pivot", request, kwargs))
        return await self.adapter.handle_virtual_scroll_request(request, *args, **kwargs)


def _report(rows, *, col_fields, show_row_totals, measures=None, sort_by="sales_sum",
            calls=None, root_changes=None, principal=None, row_scope=None, filters=None,
            show_col_totals=True):
    adapter = create_tanstack_adapter(backend_uri=":memory:")
    adapter.controller.load_data_from_arrow("report_metrics", pa.Table.from_pylist(rows))
    observed = _ObservedAdapter(adapter, calls if calls is not None else [])
    root = {"field": "region", "sortBy": sort_by, "sortDir": "desc", "topN": 1}
    root.update(root_changes or {})
    response = PivotRuntimeService(adapter_getter=lambda: observed).process(
        PivotViewState(
            row_fields=["region"], col_fields=col_fields,
            val_configs=measures or [{"field": "sales", "agg": "sum"}],
            show_row_totals=show_row_totals, show_col_totals=show_col_totals,
            view_mode="report", report_def={"root": root}, expanded=True,
            filters=filters or {},
        ),
        PivotRequestContext(table="report_metrics", viewport_active=True,
                            start_row=0, end_row=100, needs_col_schema=True,
                            include_grand_total=True, principal=principal, row_scope=row_scope),
    )
    assert response.status == "data", response.error
    return response


@pytest.mark.parametrize("col_fields", [[], ["period"]], ids=["flat", "period"])
@pytest.mark.parametrize("show_row_totals", [True, False])
def test_native_sum_topn_selects_highest_overall_metric(col_fields, show_row_totals):
    calls = []
    response = _report([
        {"region": "A-low", "period": "Q1", "sales": 1},
        {"region": "Z-high", "period": "Q1", "sales": 100},
    ], col_fields=col_fields, show_row_totals=show_row_totals, calls=calls)
    assert [row["_id"] for row in response.data] == ["Z-high", "Other", "Grand Total"]
    metric = "Q1_sales_sum" if col_fields else "sales_sum"
    assert [row[metric] for row in response.data] == [100, 1, 101]
    if col_fields:
        public_metrics = {"Q1_sales_sum"}
        if show_row_totals:
            public_metrics.add("__RowTotal__sales_sum")
        assert {column["id"] for column in response.col_schema["columns"]} == public_metrics
        assert response.layout_revision == response.col_schema["layoutRevision"]
        assert all("sales_sum" not in row for row in response.data)
        assert all({key for key in row if key.startswith("__RowTotal__")} ==
                   (public_metrics - {"Q1_sales_sum"}) for row in response.data)
    assert len(calls) == 2  # the group that is shown with the total, and what is left of the others


@pytest.mark.parametrize("show_row_totals", [True, False])
@pytest.mark.parametrize("formula", [False, True], ids=["avg", "formula-of-avg"])
def test_native_metric_topn_aggregates_source_rows_not_period_averages(show_row_totals, formula):
    # A-low has mean 10, despite period means 100 and 0 (naive mean 50).
    # Z-high has mean 20. Squaring the overall mean must also rank Z-high.
    rows = [{"region": "A-low", "period": "Q1", "sales": 100}]
    rows += [{"region": "A-low", "period": "Q2", "sales": 0}] * 9
    rows += [{"region": "Z-high", "period": period, "sales": 20}
             for period in ("Q1", "Q2")]
    measures = [{"field": "sales", "agg": "avg"}]
    if formula:
        measures.append({"field": "squared", "agg": "formula",
                         "formula": "[sales] * [sales]", "formulaScope": "measures"})
    response = _report(rows, col_fields=["period"], show_row_totals=show_row_totals,
                       measures=measures, sort_by="squared" if formula else "sales_avg")
    assert [row["_id"] for row in response.data] == ["Z-high", "Other", "Grand Total"]
    assert [row["Q1_sales_avg"] for row in response.data] == [20, 100, 60]
    assert [row["Q2_sales_avg"] for row in response.data] == [20, 0, 2]
    if show_row_totals:
        assert [row["__RowTotal__sales_avg"] for row in response.data] == pytest.approx([20, 10, 140 / 12])
    else:
        assert all(not any(key.startswith("__RowTotal__") for key in row) for row in response.data)
    assert all("sales_avg" not in row and "squared" not in row for row in response.data)


@pytest.mark.parametrize("show_row_totals", [True, False])
def test_native_metric_sort_without_topn_maps_configured_measure_alias(show_row_totals):
    response = _report([
        {"region": "A-low", "period": "Q1", "sales": 1},
        {"region": "Z-high", "period": "Q1", "sales": 100},
    ], col_fields=["period"], show_row_totals=show_row_totals,
        measures=[{"field": "sales", "agg": "sum", "alias": "revenue"}],
        root_changes={"topN": None})
    assert [row["_id"] for row in response.data] == ["Z-high", "A-low", "Grand Total"]
    assert [row["Q1_revenue"] for row in response.data] == [100, 1, 101]


def test_a_level_is_sorted_by_a_formula_over_pivot_columns():
    response = _report([
        {"region": "A-low", "period": "Q1", "sales": 1},
        {"region": "Z-high", "period": "Q1", "sales": 100},
    ], col_fields=["period"], show_row_totals=False, sort_by="doubled",
        measures=[{"field": "sales", "agg": "sum"}, {
            "field": "doubled", "agg": "formula", "formulaScope": "columns",
            "formula": "[Q1_sales_sum] * 2",
        }])
    assert [row["_id"] for row in response.data] == ["Z-high", "Other", "Grand Total"]
    assert [row["doubled"] for row in response.data] == [200, 2, 202]


@pytest.mark.parametrize("sort_dir,sort_abs", [("asc", False), ("desc", True)])
def test_native_metric_sort_retains_direction_and_absolute_options(sort_dir, sort_abs):
    response = _report([
        {"region": "A-negative", "period": "Q1", "sales": -100},
        {"region": "Z-positive", "period": "Q2", "sales": 20},
    ], col_fields=["period"], show_row_totals=False,
        root_changes={"sortDir": sort_dir, "sortAbs": sort_abs})
    assert [row["_id"] for row in response.data] == ["A-negative", "Other", "Grand Total"]


@pytest.mark.parametrize("show_row_totals", [True, False])
def test_native_metric_sparse_child_other_and_grand_are_scoped(show_row_totals):
    user = SimpleNamespace(id="viewer-A", role="viewer", attributes={"tenant": "A"})
    scope = RuntimeDatasetAuthorizer({"report_metrics": {
        "roles": {"viewer"}, "operations": {"read"},
        "rowSecurity": {"mode": "claims", "claims": {"tenant": "tenant"}},
    }}).authorize(principal=user, table="report_metrics", operation="read")
    calls = []
    response = _report([
        {"tenant": "A", "scope": "Included", "region": "North", "account": "First", "period": "Q1", "sales": 10},
        {"tenant": "A", "scope": "Included", "region": "North", "account": "Second", "period": "Q2", "sales": 30},
        {"tenant": "B", "scope": "Included", "region": "North", "account": "PRIVATE", "period": "PRIVATE", "sales": 999},
        {"tenant": "A", "scope": "Excluded", "region": "South", "account": "FILTERED", "period": "FILTERED", "sales": 1000},
    ], col_fields=["period"], show_row_totals=show_row_totals,
        calls=calls, principal=user, row_scope=scope,
        filters={"scope": {"type": "text", "operator": "equals", "value": "Included"}},
        root_changes={"sortBy": "__field__", "topN": None, "defaultChild": {
            "field": "account", "sortBy": "sales_sum", "sortDir": "desc", "topN": 1,
        }})
    assert [row["_path"] for row in response.data] == [
        "North", "North|||Second", "North|||__other__", "__grand_total__",
    ]
    assert [(row["Q1_sales_sum"], row["Q2_sales_sum"]) for row in response.data] == [
        (10, 30), (None, 30), (10, None), (10, 30),
    ]
    headers = {"Q1_sales_sum", "Q2_sales_sum"}
    if show_row_totals:
        headers.add("__RowTotal__sales_sum")
        assert [row["__RowTotal__sales_sum"] for row in response.data] == [40, 30, 10, 40]
    assert {column["id"] for column in response.col_schema["columns"]} == headers
    assert response.layout_revision == response.col_schema["layoutRevision"]
    assert all(set(row) & {"sales_sum", "__RowTotal__sales_sum"} ==
               ({"__RowTotal__sales_sum"} if show_row_totals else set()) for row in response.data)
    assert all("PRIVATE" not in str(row) and "FILTERED" not in str(row) for row in response.data)
    # The regions with the total, the accounts of North, and what is left of these.
    assert [request.grouping for _, request, _ in calls] == [["region"], ["account"], ["account"]]
    assert all(kwargs["user"] is user and kwargs["row_scope"] is scope for _, _, kwargs in calls)
    assert all("Included" in str(request.filters) for _, request, _ in calls)
    assert all("North" in str(request.filters) for _, request, _ in calls[1:])


# --------------------------------------------------------------------- shares of the total


SHARES = {"total": "percent_of_grand_total", "column": "percent_of_col", "row": "percent_of_row"}


def _figure(records, name="sum", period=None):
    found = [row["sales"] for row in records if period in (None, row["period"]) and row["sales"] is not None]
    return {"sum": sum, "avg": statistics.fmean}[name](found) if found else None


def _shares_of(records, whole, columns):
    """What a report shows for ``records`` of its ``whole`` under ``columns``: the prefix and the period of each."""
    shown = {}
    for name in "sum", "avg":
        for prefix, period in columns.items():
            of = {"total": _figure(whole, name), "column": _figure(whole, name, period), "row": _figure(records, name)}
            value = _figure(records, name, period)
            for share, total in of.items():
                shown[f"{prefix}{name}_{share}"] = None if value is None or not total else value / total
    return shown


@pytest.mark.parametrize("show_col_totals", [True, False], ids=["", "total hidden"])
@pytest.mark.parametrize("columns", [
    {"": None}, {"Q1_": "Q1", "Q2_": "Q2", "__RowTotal__": None}, {"Q1_": "Q1", "Q2_": "Q2"},
], ids=["flat", "period", "period without row totals"])
@pytest.mark.parametrize("sign", [1, -1, 0], ids=["", "negative total", "no total"])
@pytest.mark.parametrize("sort_by", ["sum_total", "sum_row"])
def test_each_row_of_a_report_has_its_share_of_the_whole(sort_by, sign, columns, show_col_totals):
    """Nested rows and what a branch leaves out too (REQ-AGG-011), in the order of the shares (REQ-SORT-007)."""
    pick = random.Random(4)
    rows = [{"region": pick.choice(["North", "South", "East", "West", "Centre"]), "account": pick.choice("abcdef"),
             "period": pick.choice(["Q1", "Q2"]), "sales": pick.choice([None, *range(-10, 50)])} for _ in range(150)]
    rows = [{**row, "sales": row["sales"] and row["sales"] * (sign or 1)} for row in rows]
    if not sign:
        rows += [{"region": "East", "account": "a", "period": period, "sales": -_figure(rows, period=period)}
                 for period in ("Q1", "Q2")]
    whole, expected = _figure(rows), []

    def expect(records, fields, path=()):
        """The three regions, and in each of them the two accounts, that come first; then what is left of them."""
        groups = {}
        for row in sorted(records, key=lambda row: row[fields[0]]):
            groups.setdefault(row[fields[0]], []).append(row)
        weights = {member: _figure(found) for member, found in groups.items()}
        if sort_by == "sum_total":
            weights = {member: weight / whole if whole else 0 for member, weight in weights.items()}
        ordered = sorted(groups, key=weights.get, reverse=True)
        for member in ordered[:len(fields) + 1]:
            expected.append(("|||".join([*path, member]), groups[member]))
            if fields[1:]:
                expect(groups[member], fields[1:], (*path, member))
        others = [row for member in ordered[len(fields) + 1:] for row in groups[member]]
        if others:
            expected.append(("|||".join([*path, "__other__"]), others))

    expect(rows, ("region", "account"))
    if show_col_totals:
        expected.append(("__grand_total__", rows))
    response = _report(
        rows, col_fields=["period"] if len(columns) > 1 else [], show_row_totals="__RowTotal__" in columns,
        show_col_totals=show_col_totals, sort_by=sort_by, measures=[
            {"field": "sales", "agg": name, "alias": f"{name}_{share}", "windowFn": SHARES[share]}
            for name in ("sum", "avg") for share in SHARES],
        root_changes={"topN": 3, "defaultChild": {"field": "account", "sortBy": sort_by, "sortDir": "desc", "topN": 2}})
    assert [row["_path"] for row in response.data] == [path for path, _ in expected]
    for row, (path, records) in zip(response.data, expected):
        shown = {name: value for name, value in row.items() if name.endswith(tuple(SHARES))}
        assert shown == pytest.approx(_shares_of(records, rows, columns)), path


def test_a_report_filters_and_computes_with_the_shares_that_it_shows():
    user = SimpleNamespace(id="viewer-A", role="viewer", attributes={"tenant": "A"})
    scope = RuntimeDatasetAuthorizer({"report_metrics": {
        "roles": {"viewer"}, "operations": {"read"},
        "rowSecurity": {"mode": "claims", "claims": {"tenant": "tenant"}},
    }}).authorize(principal=user, table="report_metrics", operation="read")
    response = _report([
        {"tenant": tenant, "region": region, "sales": sales} for tenant, region, sales in [
            ("A", "North", 60), ("A", "South", 30), ("A", "East", 10), ("B", "North", 900), ("B", "West", 900)]
    ], col_fields=[], show_row_totals=False, principal=user, row_scope=scope, sort_by="part", measures=[
        {"field": "sales", "agg": "sum", "alias": "part", "windowFn": "percent_of_grand_total"},
        {"field": "percent", "agg": "formula", "formula": "[part] * 100", "formulaScope": "columns"},
        {"field": "twice", "agg": "formula", "formula": "sales * 2"},  # of the value itself
    ], root_changes={"topN": None, "filters": {
        "op": "AND", "clauses": [{"field": "part", "operator": "gte", "value": "0.2"}]}})
    assert [(row["_id"], row["part"], row["percent"], row["twice"]) for row in response.data] == [
        ("North", 0.6, 60, 120), ("South", 0.3, 30, 60), ("Other", 0.1, 10, 20), ("Grand Total", 1, 100, 200)]
    assert response.color_scale_stats["byCol"] == {  # of the regions that are shown
        "part": {"min": 0.3, "max": 0.6}, "percent": {"min": 30, "max": 60}, "twice": {"min": 60, "max": 120}}


def test_a_level_that_is_read_in_parts_has_the_largest_shares_first(monkeypatch):
    monkeypatch.setattr(report_rows, "_PART", 2)
    monkeypatch.setattr(report_rows, "_MOST", 2)
    sales, calls = {"Centre": 20, "West": 5, "East": -10, "South": -30, "North": -50}, []
    response = _report(
        [{"region": region, "sales": value} for region, value in sales.items()], col_fields=[], show_row_totals=False,
        sort_by="part", root_changes={"topN": None}, calls=calls,
        measures=[{"field": "sales", "agg": "sum", "alias": "part", "windowFn": "percent_of_grand_total"}])
    assert [(row["_id"], row["part"]) for row in response.data[:-1]] == [
        (region, pytest.approx(-value / 65)) for region, value in reversed(sales.items())]
    assert len(calls) == 1 + 3  # the total of the report, and the parts


def test_only_the_figures_of_a_report_are_shares():
    """The members of its rows are not, whatever their column is called. The answer says which columns are."""
    response = _report(
        [{"year_part": year, "sales": sales} for year, sales in ((2024, 30), (2025, 50), (2026, 20))],
        col_fields=[], show_row_totals=False, sort_by="part", root_changes={"field": "year_part", "topN": 2},
        measures=[{"field": "sales", "agg": "sum", "alias": "part", "windowFn": "percent_of_grand_total"}])
    assert [(row["year_part"], row["part"]) for row in response.data[:3]] == [
        (2025, 0.5), (2024, 0.3), ("Other", 0.2)]
    assert {column["id"]: column.get("windowFn") for column in response.columns} == {
        "year_part": None, "part": "percent_of_grand_total"}
