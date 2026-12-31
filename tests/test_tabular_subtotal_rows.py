"""The subtotal rows of the tabular layout carry a mark. The mark is no column of the view and no figure of it."""

from __future__ import annotations

import asyncio
import uuid
from types import SimpleNamespace

import pyarrow as pa
import pytest

from pivot_engine import PivotRuntimeService, RuntimeDatasetAuthorizer, RuntimeHttpGateway, create_tanstack_adapter

VIEWER = SimpleNamespace(id="ann", role="viewer", attributes={})
SUM = {"field": "amount", "agg": "sum"}


@pytest.fixture
def ask():
    """``ask(layout, **view)``: the answer to a first read of ``view`` of the table ``sales`` in ``layout``."""
    adapter = create_tanstack_adapter(f":memory:{uuid.uuid4().hex}")
    adapter.controller.load_data_from_arrow("sales", pa.table({
        "region": ["North", "North", "North", "South", "South", "East"],
        "product": ["apple", "pear", "pear", "apple", "plum", "plum"],
        "year": [2024, 2024, 2025, 2024, 2025, 2025],
        "amount": [10.0, 20.0, 30.0, 40.0, 50.0, 60.0],
    }))
    service = PivotRuntimeService(adapter_getter=lambda: adapter)
    policy = RuntimeDatasetAuthorizer({
        "sales": {"roles": {"viewer"}, "operations": {"read"}, "rowSecurity": {"mode": "global"}}})
    gateway = RuntimeHttpGateway(lambda: service, dataset_authorizer=policy)
    sent = iter(range(2, 1000))

    def read(layout, **view):
        state = {"rowFields": ["region", "product"], "colFields": [], "valConfigs": [SUM], "filters": {},
                 "sorting": [], "expanded": True, "showColTotals": True, "showSubtotals": True, **view}
        number = next(sent)
        answer = asyncio.run(gateway.process({
            "schemaVersion": 1, "kind": "data", "requestId": f"r{number}", "table": "sales", "windowSeq": number,
            "state": state,
            "payload": {"start": 0, "end": 50, "intent": "structural", "needs_col_schema": True, "layout_mode": layout},
        }, principal=VIEWER))
        assert answer["status"] == "data", answer
        return answer["payload"]

    yield read
    gateway.close()
    adapter.controller.close()


def figures(payload):
    return [row for row in payload["data"] if not row.get("_isTotal")]


def test_the_tabular_layout_marks_its_subtotal_rows(ask):
    rows = figures(ask("tabular"))
    marked = [row["_path"] for row in rows if row.get("_isTabularSubtotal")]
    assert sorted(marked) == ["East", "North", "South"]
    assert all(row.get("_isTabularSubtotal") in (None, True) for row in rows)


@pytest.mark.parametrize("view", [{}, {"colFields": ["year"]}, {"showColTotals": False}],
                         ids=["rows", "rows and columns", "no grand total"])
def test_the_mark_of_a_subtotal_row_is_no_column(ask, view):
    tabular, hierarchy = ask("tabular", **view), ask("hierarchy", **view)
    columns = [column["id"] for column in tabular["colSchema"]["columns"]]
    assert columns == [column["id"] for column in hierarchy["colSchema"]["columns"]]
    assert "_isTabularSubtotal" not in columns
    assert tabular["colSchema"]["total_center_cols"] == len(columns)


@pytest.mark.parametrize("view", [{}, {"colFields": ["year"]}], ids=["rows", "rows and columns"])
def test_the_colour_scale_counts_the_figures_only(ask, view):
    payload = ask("tabular", **view)
    stats = payload["colorScaleStats"]
    measures = {key for row in figures(payload) for key in row if key.endswith("amount_sum")}
    assert set(stats["byCol"]) == measures
    values = [row[key] for row in figures(payload) for key in measures if row.get(key) is not None]
    assert (stats["table"]["min"], stats["table"]["max"]) == (min(values), max(values))
    assert all(type(bound) is float for bound in stats["table"].values())
