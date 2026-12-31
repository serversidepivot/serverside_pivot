"""A Dash application answers a live request for the pivot that sends it, with that pivot's data and rule."""

from __future__ import annotations

import uuid
from types import SimpleNamespace

import pyarrow as pa
import pytest
from dash import MATCH, Dash, html

from pivot_engine import RuntimeDatasetAuthorizer, create_tanstack_adapter, register_pivot_app

STATE = {"rowFields": ["desk"], "valConfigs": [{"field": "pnl", "agg": "sum", "alias": "pnl_sum"}]}
VIEWER = SimpleNamespace(id="ann", role="viewer", attributes={})
SECOND = {"index": 2, "type": "pivot"}


@pytest.fixture
def dashboard(monkeypatch):
    """``open(pivot_id=rule, ...)``: a dashboard, and a function that sends one of its live requests."""
    monkeypatch.delenv("PIVOT_DEV_UNAUTHENTICATED", raising=False)
    adapters = []

    def build(*pivots):
        app = Dash(__name__)
        app.layout = html.Div([])
        for number, (name, rule) in enumerate(pivots, 1):
            adapter = create_tanstack_adapter(f":memory:{uuid.uuid4().hex}")
            adapter.controller.load_data_from_arrow("trades", pa.table({"desk": ["A"], "pnl": [float(number)]}))
            adapters.append(adapter)
            register_pivot_app(app, lambda adapter=adapter: adapter, name, **rule)
        client = app.server.test_client()

        def live(**pivot):
            answer = client.post("/_serverside_pivot/subscription", json={
                **pivot, "table": "trades", "action": "subscribe", "payload": {}, "state": STATE})
            body = answer.get_json()
            live.said = body.get("message")
            return answer.status_code, body.get("code") or body["grandTotal"]["pnl_sum"]

        return live

    yield build
    for adapter in adapters:
        adapter.controller.close()


def allowed_to(role):
    policy = RuntimeDatasetAuthorizer({"trades": {"roles": {role}, "rowSecurity": {"mode": "global"}}})
    return {"runtime_dataset_authorizer": policy, "runtime_principal_getter": lambda _request: VIEWER}


def test_each_pivot_has_its_own_data_and_rule(dashboard):
    live = dashboard(("first", allowed_to("viewer")), (SECOND, allowed_to("viewer")), ("third", allowed_to("administrator")))
    assert live(pivotId="first") == (200, 1.0)
    assert live(pivotId=SECOND) == (200, 2.0)
    assert live(pivotId="third") == (403, "authorization_denied")
    assert live(pivotId="fourth") == (404, "unknown_pivot")
    assert live() == (404, "unknown_pivot"), "one of several must name itself"
    assert "Send the id of the pivot component as pivotId" in live.said


def test_a_pivot_created_on_demand_is_found_by_the_pattern_of_its_id(dashboard):
    live = dashboard(("first", allowed_to("viewer")), ({"index": MATCH, "type": "pivot"}, allowed_to("viewer")))
    assert live(pivotId=SECOND) == live(pivotId={"index": 7, "type": "pivot"}) == (200, 2.0)
    assert live(pivotId={"index": 2, "type": "chart"}) == (404, "unknown_pivot")
    assert live(pivotId={"type": "pivot"}) == (404, "unknown_pivot")


def test_the_only_pivot_of_an_application_need_not_name_itself(dashboard):
    assert dashboard(("only", allowed_to("viewer")))() == (200, 1.0)


def test_live_updates_follow_the_development_choice_of_the_application(dashboard):
    """``dev_unauthenticated=True``, the first example of the README, covers the live view of that pivot too."""
    live = dashboard(("open", {"dev_unauthenticated": True, "tables": ["trades"]}), ("closed", {}))
    assert live(pivotId="open") == (200, 1.0)
    assert live(pivotId="closed") == (403, "authorization_denied")


def test_the_development_choice_is_not_honoured_in_production(dashboard, monkeypatch):
    monkeypatch.setattr("pivot_engine.runtime.dash_callbacks._is_production_environment", lambda: True)
    assert dashboard(("open", {"dev_unauthenticated": True}))() == (403, "authorization_denied")
