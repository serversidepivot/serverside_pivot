"""A Dash pivot that is registered for development answers for the tables that the application's server code gave it."""

from __future__ import annotations

import json
import logging
import time
import uuid
from types import SimpleNamespace

import dash
import pyarrow as pa
import pytest
from dash import MATCH, Dash, html
from serverside_pivot import DashTanstackPivot

from pivot_engine import (
    DashPivotInstanceConfig,
    PivotRuntimeService,
    RuntimeDatasetAuthorizer,
    create_tanstack_adapter,
    register_dash_callbacks_for_instances,
    register_dash_pivot_transport_callback,
    register_pivot_app,
)

VIEWS = {
    "sales": {"rowFields": ["region"], "colFields": [], "valConfigs": [{"field": "amount", "agg": "sum"}], "filters": {}},
    "salaries": {"rowFields": ["person"], "colFields": [], "valConfigs": [{"field": "salary", "agg": "sum"}], "filters": {}},
}
FIRST_ROW = {"sales": "North", "salaries": "ann"}
SALARIES = ("ann", "bob", "70000", "90000", "160000")
WINDOW = {"start": 0, "end": 20, "intent": "structural", "needs_col_schema": True}
REQUESTS = {
    "the rows": lambda table: ("data", WINDOW),
    "the values of a filter": lambda table: ("filter_options", {"columnId": VIEWS[table]["rowFields"][0]}),
    "a chart": lambda table: ("chart", {**WINDOW, "intent": "chart", "chartType": "bar"}),
    "the rows of a detail": lambda table: ("detail", {
        "rowPath": FIRST_ROW[table], "rowFields": VIEWS[table]["rowFields"], "page": 0, "pageSize": 10}),
    "the rows behind a cell": lambda table: ("drill", {
        "row_path": FIRST_ROW[table], "row_fields": VIEWS[table]["rowFields"], "page": 0, "page_size": 10}),
    "an export": lambda table: ("export", {"format": "csv"}),
    "the start of an export": lambda table: ("export", {"action": "start", "format": "csv"}),
    "the state of an export": lambda table: ("export", {"action": "status", "jobId": "0" * 32}),
    "the end of an export": lambda table: ("export", {"action": "cancel", "jobId": "0" * 32}),
}
OF_ITS_OWN_TABLE = {
    "the rows": "data", "the values of a filter": "ok", "a chart": "chart_data", "the rows of a detail": "detail_data",
    "the rows behind a cell": "drillthrough", "an export": "ok", "the start of an export": "export_job",
    "the state of an export": "export_job_not_found", "the end of an export": "export_job_not_found",
}
STATES = ("rowFields", "colFields", "valConfigs", "filters", "customDimensions", "measureAxis", "sorting", "expanded",
          "immersiveMode", "showRowTotals", "showColTotals", "showSubtotals", "viewMode", "detailMode", "treeConfig",
          "detailConfig", "reportDef", "table", "sortOptions")


def view_of(table):
    return VIEWS["salaries" if table == "salaries" else "sales"]


class Page:
    """A Dash application, and what a browser can send to the pivot ``pivot`` of it."""

    def __init__(self, app, pivot="pivot"):
        self.app, self.pivot, self.client = app, pivot, app.server.test_client()

    def ask(self, kind, payload, table="sales"):
        """The answer of the pivot's callback to a request that names ``table``, in the component and in itself."""
        request = {"schemaVersion": 1, "kind": kind, "requestId": uuid.uuid4().hex, "table": table,
                   "state": view_of(table), "payload": payload}
        inputs = {"runtimeRequest": request, "cellUpdate": None, "cellUpdates": None}
        answer = self.client.post("/_dash-update-component", json={
            "output": f"{self.pivot}.runtimeResponse",
            "outputs": {"id": self.pivot, "property": "runtimeResponse"},
            "inputs": [{"id": self.pivot, "property": name, "value": value} for name, value in inputs.items()],
            "changedPropIds": [f"{self.pivot}.runtimeRequest"],
            "state": [{"id": self.pivot, "property": name, "value": {**view_of(table), "table": table}.get(name)}
                      for name in STATES],
        })
        assert answer.status_code == 200, answer.get_data(as_text=True)
        return answer.get_json()["response"][self.pivot]["runtimeResponse"]

    def shows(self, table="sales"):
        """What the pivot answers to a read of ``table``: its status, or its refusal."""
        answer = self.ask("data", WINDOW, table)
        return answer["status"] if answer["status"] != "error" else answer["message"]

    def live(self, table="sales", **pivot):
        answer = self.client.post("/_serverside_pivot/subscription", json={
            **pivot, "table": table, "action": "subscribe", "payload": {"start": 0, "end": 20}, "state": view_of(table)})
        return answer.status_code, answer.get_json()

    def drill(self, table="sales"):
        answer = self.client.get("/api/drill-through", query_string={"table": table})
        return answer.status_code, answer.get_json()

    def file_of_an_export(self):
        """The address of the file of an export of ``sales`` that ran in the background."""
        job = self.ask("export", {"action": "start", "format": "csv"})["payload"]
        deadline = time.monotonic() + 20
        while job["phase"] != "completed" and time.monotonic() < deadline:
            time.sleep(0.02)
            job = self.ask("export", {"action": "status", "jobId": job["jobId"]})["payload"]
        return job["payloadRef"]["url"]


@pytest.fixture
def adapter(monkeypatch):
    monkeypatch.delenv("PIVOT_DEV_UNAUTHENTICATED", raising=False)
    adapter = create_tanstack_adapter(f":memory:{uuid.uuid4().hex}")
    adapter.controller.load_data_from_arrow("sales", pa.table({
        "id": [1, 2, 3], "region": ["North", "South", "North"], "amount": [10.0, 20.0, 30.0]}))
    adapter.controller.load_data_from_arrow("salaries", pa.table({
        "id": [1, 2], "person": ["ann", "bob"], "salary": [70000.0, 90000.0]}))
    yield adapter
    adapter.controller.close()


@pytest.fixture
def page(adapter):
    """``page(layout, **registration)``: a page whose pivot is registered for development. Without a layout, the
    page shows one pivot of ``sales``, as the first example of the README does."""
    apps = []

    def build(layout=None, **registration):
        app = Dash(__name__)
        app.server.secret_key = "test"
        app.layout = html.Div([DashTanstackPivot(id="pivot", table="sales")]) if layout is None else layout
        register_pivot_app(app, lambda: adapter, "pivot", **{"dev_unauthenticated": True, **registration})
        apps.append(app)
        return Page(app)

    yield build
    for app in apps:
        app._pivot_runtime_close_export_jobs()


def under_a_policy_for_sales():
    """The registration of a pivot whose signed-in user may read and export ``sales``."""
    viewer = SimpleNamespace(id="ann", role="viewer", attributes={})
    policy = RuntimeDatasetAuthorizer({
        "sales": {"roles": {"viewer"}, "operations": {"read", "export"}, "rowSecurity": {"mode": "global"}}})
    return {"dev_unauthenticated": False, "runtime_dataset_authorizer": policy,
            "runtime_principal_getter": lambda _request: viewer}


def without_its_id(answer):
    return {name: value for name, value in answer.items() if name != "requestId"}


def named(text, *words):
    return [word for word in words if word in json.dumps(text, default=str)]


# --------------------------------------------------------------------- every way to the pivot


@pytest.mark.parametrize("request_for", REQUESTS)
def test_the_callback_of_a_pivot_answers_for_its_own_table(page, request_for):
    development, signed_in = page(), page(**under_a_policy_for_sales())

    own = development.ask(*REQUESTS[request_for]("sales"))
    assert (own["payload"].get("code") or own["status"]) == OF_ITS_OWN_TABLE[request_for]

    other = development.ask(*REQUESTS[request_for]("salaries"), table="salaries")
    assert other["status"] == "error" and other["message"] == "Dataset access is not authorized."
    assert named(other, *SALARIES) == []
    refused_by_the_policy = signed_in.ask(*REQUESTS[request_for]("salaries"), table="salaries")
    assert without_its_id(other) == without_its_id(refused_by_the_policy)


def test_a_live_view_opens_on_the_table_of_its_pivot(page):
    development, signed_in = page(), page(**under_a_policy_for_sales())

    status, snapshot = development.live("sales")
    assert status == 200 and snapshot["grandTotal"]["amount_sum"] == 60.0

    refusal = development.live("salaries")
    assert refusal[0] == 403 and named(refusal, *SALARIES) == []
    assert refusal == signed_in.live("salaries")


def test_the_drill_through_route_reads_the_table_of_a_pivot(page):
    development, signed_in = page(), page(**under_a_policy_for_sales())

    status, rows = development.drill("sales")
    assert status == 200 and rows["total_rows"] == 3

    refusal = development.drill("salaries")
    assert refusal == (403, {"error": "Forbidden"})
    assert refusal == signed_in.drill("salaries")


def test_a_file_is_given_for_a_table_of_its_pivot(page):
    development = page()
    address = development.file_of_an_export()
    assert "North" in development.client.get(address).get_data(as_text=True)

    # The same file, as if it held the rows of another table of the connection.
    store = development.app._pivot_runtime_payload_store
    made = dict(store.get(address.rsplit("/", 1)[-1]).metadata)
    for table, found in (("sales", 200), ("salaries", 404)):
        grant = RuntimeDatasetAuthorizer({table: {"rowSecurity": {"mode": "global"}}}).authorize(
            principal=SimpleNamespace(role="viewer"), table=table)
        copy = store.put_bytes(b"rows", metadata={**made, "table": table, "right": grant.right})
        assert development.client.get(copy["url"]).status_code == found, table


# --------------------------------------------------------------------- how server code gives a table


def a_pivot(table="sales", **props):
    return DashTanstackPivot(**{"id": "pivot", "table": table, **props})


@pytest.mark.parametrize("layout", [
    lambda: html.Div([html.Div([a_pivot()])]),
    lambda: [html.Div(), a_pivot()],
    lambda: (lambda: html.Div([a_pivot()])),
], ids=["a component of the layout", "a layout that is a list", "a layout that is a function"])
def test_a_pivot_answers_for_the_table_of_its_component(page, layout):
    shown = page(layout())
    assert shown.shows("sales") == "data"
    assert shown.shows("salaries") == "Dataset access is not authorized."


def test_a_layout_is_read_when_a_request_comes(page):
    """An application can register its pivots first and set its layout after."""
    shown = page(html.Div())
    shown.app.layout = html.Div([a_pivot()])
    assert (shown.shows("sales"), shown.shows("salaries")) == ("data", "Dataset access is not authorized.")

    shown.app.layout = html.Div([a_pivot("salaries")])
    assert shown.shows("salaries") == "data"


def test_a_pivot_answers_for_a_table_of_the_layout_that_validates_the_callbacks(page):
    """``app.validation_layout`` holds the components that callbacks create."""
    shown = page(html.Div())
    shown.app.validation_layout = html.Div([shown.app.layout, a_pivot()])
    assert shown.shows("sales") == "data"
    assert shown.shows("salaries") == "Dataset access is not authorized."


def test_a_pivot_answers_for_the_table_of_its_component_in_a_page(adapter, monkeypatch):
    monkeypatch.setattr(dash._pages, "PAGE_REGISTRY", type(dash.page_registry)())
    monkeypatch.setattr(dash, "page_registry", dash._pages.PAGE_REGISTRY)
    app = Dash(__name__, use_pages=True, pages_folder="")
    dash.register_page("sales", layout=html.Div([a_pivot()]))
    dash.register_page("payroll", layout=lambda **parameters: html.Div([a_pivot("salaries", id="payroll")]))
    app.layout = html.Div([dash.page_container])
    for pivot in ("pivot", "payroll"):
        register_pivot_app(app, lambda: adapter, pivot, dev_unauthenticated=True)

    assert Page(app).shows("sales") == Page(app, "payroll").shows("salaries") == "data"
    assert Page(app).shows("salaries") == Page(app, "payroll").shows("sales") == "Dataset access is not authorized."


@pytest.mark.parametrize("registration", [
    {"tables": ["sales"]}, {"tables": "sales"}, {"tables": ("inventory", "sales")}, {"allowed_drill_tables": ["sales"]},
], ids=["tables", "one name", "several tables", "allowed_drill_tables"])
def test_a_pivot_answers_for_the_tables_that_its_registration_names(page, registration):
    shown = page(html.Div(), **registration)
    assert shown.shows("sales") == "data"
    assert shown.shows("salaries") == "Dataset access is not authorized."
    assert shown.drill("sales")[0] == 200
    assert shown.drill("salaries")[0] == (404 if "allowed_drill_tables" in registration else 403)


def test_a_named_table_adds_to_the_table_of_the_component(page):
    shown = page(html.Div([a_pivot()]), tables=["salaries"])
    assert shown.shows("sales") == shown.shows("salaries") == "data"


def test_tables_that_a_generator_names_are_given(page):
    shown = page(html.Div(), tables=(name for name in ("inventory", "sales")))
    assert shown.shows("sales") == "data"
    assert shown.shows("salaries") == "Dataset access is not authorized."


@pytest.mark.parametrize("register", [
    lambda app, service: register_pivot_app(app, lambda: None, "pivot", dev_unauthenticated=True, tables=["*"]),
    lambda app, service: register_pivot_app(app, lambda: None, "pivot", dev_unauthenticated=True, tables="*"),
    lambda app, service: register_pivot_app(
        app, lambda: None, "pivot", dev_unauthenticated=True, tables=["sales", " * "]),
    lambda app, service: register_pivot_app(app, lambda: None, "pivot", tables=["*"], **under_a_policy_for_sales()),
    lambda app, service: register_dash_pivot_transport_callback(app, lambda: service, pivot_id="pivot", tables=["*"]),
    lambda app, service: register_dash_callbacks_for_instances(
        app, lambda: service, [DashPivotInstanceConfig(pivot_id="pivot", tables=["sales", "*"])]),
], ids=["a pivot", "one name", "beside a table", "a pivot under a policy", "the callback of a pivot",
        "the callbacks of several pivots"])
def test_a_registration_names_its_tables_one_by_one(adapter, monkeypatch, register):
    """The rule of every table, ``"*"``, belongs to a dataset policy."""
    monkeypatch.setenv("PIVOT_DEV_UNAUTHENTICATED", "1")
    app = Dash(__name__)
    app.layout = html.Div([a_pivot()])
    with pytest.raises(ValueError, match="one by one"):
        register(app, PivotRuntimeService(adapter_getter=lambda: adapter))


def test_a_drill_table_is_a_name_like_before(page):
    """``allowed_drill_tables`` names tables as it always did: the pivot is registered, and answers for the table
    of its component."""
    shown = page(html.Div([a_pivot()]), allowed_drill_tables=["*"])
    assert shown.shows("sales") == "data"
    assert shown.shows("salaries") == "Dataset access is not authorized."


@pytest.mark.parametrize("register", [
    lambda app, service: register_dash_pivot_transport_callback(app, lambda: service, pivot_id="pivot"),
    lambda app, service: register_dash_pivot_transport_callback(
        app, lambda: service, pivot_id="other", tables=["sales"]),
    lambda app, service: register_dash_callbacks_for_instances(
        app, lambda: service, [DashPivotInstanceConfig(pivot_id="pivot"),
                               DashPivotInstanceConfig(pivot_id="other", tables=["sales"])]),
], ids=["the callback of a pivot", "the callback of a pivot with tables", "the callbacks of several pivots"])
def test_a_pivot_that_registers_its_callback_alone_has_the_same_rule(adapter, monkeypatch, register):
    monkeypatch.setenv("PIVOT_DEV_UNAUTHENTICATED", "1")
    app = Dash(__name__)
    app.layout = html.Div([a_pivot(), a_pivot("orders", id="other")])
    register(app, PivotRuntimeService(adapter_getter=lambda: adapter))

    for pivot in {"pivot", "other"} & {output.split(".")[0] for output in app.callback_map}:
        assert Page(app, pivot).shows("sales") == "data"
        assert Page(app, pivot).shows("salaries") == "Dataset access is not authorized."


def test_a_pivot_created_on_demand_answers_for_the_table_of_a_component_that_fits_its_pattern(adapter, monkeypatch):
    monkeypatch.delenv("PIVOT_DEV_UNAUTHENTICATED", raising=False)
    app = Dash(__name__)
    app.layout = html.Div([a_pivot(id={"type": "pivot", "index": 1}), a_pivot("salaries", id={"type": "chart", "index": 1})])
    register_pivot_app(app, lambda: adapter, {"type": "pivot", "index": MATCH}, dev_unauthenticated=True)
    live = Page(app).live

    assert live("sales", pivotId={"type": "pivot", "index": 1})[0] == 200
    assert live("sales", pivotId={"type": "pivot", "index": 7})[0] == 200
    assert live("salaries", pivotId={"type": "pivot", "index": 1})[0] == 403


@pytest.mark.parametrize("spelling", ["Sales", "SALES", "main.sales", '"sales"', "memory.main.sales"])
def test_a_request_names_a_table_as_server_code_does(page, spelling):
    shown = page()
    assert shown.shows("sales") == "data"
    assert shown.shows(spelling) == "Dataset access is not authorized."
    assert shown.live(spelling)[0] == 403 and shown.drill(spelling)[0] == 403


# --------------------------------------------------------------------- several pivots, and none


def test_each_pivot_answers_for_its_own_tables(adapter, monkeypatch):
    monkeypatch.delenv("PIVOT_DEV_UNAUTHENTICATED", raising=False)
    app = Dash(__name__)
    app.layout = html.Div([a_pivot(), a_pivot("salaries", id="payroll")])
    for pivot in ("pivot", "payroll"):
        register_pivot_app(app, lambda: adapter, pivot, dev_unauthenticated=True)
    sales, payroll = Page(app), Page(app, "payroll")

    assert (sales.shows("sales"), sales.shows("salaries")) == ("data", "Dataset access is not authorized.")
    assert (payroll.shows("salaries"), payroll.shows("sales")) == ("data", "Dataset access is not authorized.")
    assert sales.live("sales", pivotId="pivot")[0] == payroll.live("salaries", pivotId="payroll")[0] == 200
    assert sales.live("salaries", pivotId="pivot")[0] == payroll.live("sales", pivotId="payroll")[0] == 403
    # The drill-through route names a table only: the pivot that has this table answers.
    assert sales.drill("sales")[1]["total_rows"] == 3 and sales.drill("salaries")[1]["total_rows"] == 2
    assert sales.drill("orders") == (403, {"error": "Forbidden"})


def test_a_pivot_without_a_table_tells_its_developer_how_to_give_it_one(page, caplog):
    shown = page(html.Div([a_pivot(id="another")]))
    with caplog.at_level(logging.WARNING):
        answers = [shown.ask("data", WINDOW), shown.ask("filter_options", {"columnId": "region"}),
                   shown.ask("export", {"action": "start", "format": "csv"})]

    for answer in answers:
        assert answer["status"] == "error" and "has no table" in answer["message"] and "tables=[...]" in answer["message"]
    assert shown.live("sales")[0] == 403 and shown.drill("sales")[0] == 403
    advice = [record.getMessage() for record in caplog.records if "tables=[...]" in record.getMessage()]
    assert len(advice) == 1 and "Pivot pivot" in advice[0] and "has no table" in advice[0]


def test_a_request_for_another_table_is_explained_once_in_the_server_log(page, caplog):
    shown = page()
    with caplog.at_level(logging.WARNING):
        assert shown.shows("salaries") == shown.shows("orders") == "Dataset access is not authorized."

    advice = [record.getMessage() for record in caplog.records if "tables=[...]" in record.getMessage()]
    assert len(advice) == 1 and "Pivot pivot" in advice[0] and "(sales)" in advice[0]
    assert caplog.text.count("event=authorization_denied") == 2


def test_the_tables_of_a_pivot_do_not_open_it_in_production(page, monkeypatch):
    monkeypatch.setattr("pivot_engine.runtime.dash_callbacks._is_production_environment", lambda: True)
    shown = page(tables=["sales"])
    assert shown.shows("sales") == "Dataset access is not authorized."
    assert shown.live("sales")[0] == 403
