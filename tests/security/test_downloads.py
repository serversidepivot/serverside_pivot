"""A file is given to the user it was made for, as long as this user has the right that its rows were read under."""

from __future__ import annotations

import time
import uuid
from types import SimpleNamespace

import pyarrow as pa
import pytest
from dash import Dash, html
from fastapi import FastAPI
from fastapi.testclient import TestClient
from serverside_pivot import DashTanstackPivot

from pivot_engine import (
    PivotRuntimeService,
    RuntimeDatasetAuthorizer,
    create_tanstack_adapter,
    register_pivot_app,
    register_runtime_http_transport,
)

from ..test_runtime_http_transport import _dash_job_post

STATE = {"viewMode": "table", "rowFields": ["desk"], "colFields": [], "valConfigs": [{"field": "pnl", "agg": "sum"}]}
POLICY = {"trades": {"roles": {"viewer"}, "operations": {"read", "export"},
                     "rowSecurity": {"mode": "claims", "claims": {"desk": "desk"}}}}
ANN = SimpleNamespace(id="ann", role="viewer", attributes={"desk": "A"})
CHANGED = {
    "another desk": SimpleNamespace(id="ann", role="viewer", attributes={"desk": "B"}),
    "one more desk": SimpleNamespace(id="ann", role="viewer", attributes={"desk": ["A", "B"]}),
    "no desk": SimpleNamespace(id="ann", role="viewer", attributes={}),
    "another role": SimpleNamespace(id="ann", role="guest", attributes={"desk": "A"}),
    "another user": SimpleNamespace(id="bob", role="viewer", attributes={"desk": "A"}),
}


@pytest.fixture
def adapter():
    adapter = create_tanstack_adapter(f":memory:{uuid.uuid4().hex}")
    adapter.controller.load_data_from_arrow("trades", pa.table({"desk": ["A", "A", "B"], "pnl": [1.0, 2.0, 40.0]}))
    yield adapter
    adapter.controller.close()


def _finished(ask):
    """The address of the file of an export that runs in the background."""
    job = ask("export", {"action": "start", "format": "csv"})["payload"]
    deadline = time.monotonic() + 20
    while job["phase"] != "completed" and time.monotonic() < deadline:
        time.sleep(0.02)
        job = ask("export", {"action": "status", "jobId": job["jobId"]})["payload"]
    return job["payloadRef"]["url"]


def _fastapi(adapter, signed_in):
    service, app = PivotRuntimeService(adapter_getter=lambda: adapter), FastAPI()
    register_runtime_http_transport(
        app, lambda: service, current_user_dependency=lambda: signed_in["user"], inline_payload_bytes=1,
        dataset_authorizer=RuntimeDatasetAuthorizer(POLICY))
    client = TestClient(app)

    def ask(kind, payload):
        answer = client.post("/v1/runtime", json={
            "schemaVersion": 1, "kind": kind, "requestId": uuid.uuid4().hex, "table": "trades", "payload": payload, "state": STATE})
        assert answer.status_code == 200, answer.text
        return answer.json()

    return client, ask


def _dash(adapter, signed_in, **access):
    app = Dash(__name__)
    app.server.secret_key = "test"
    app.layout = html.Div([DashTanstackPivot(id="pivot", table="trades")])
    access = access or {"runtime_dataset_authorizer": RuntimeDatasetAuthorizer(POLICY),
                        "runtime_principal_getter": lambda _request: signed_in["user"]}
    register_pivot_app(app, lambda: adapter, "pivot", **access)
    client = app.server.test_client()

    def ask(kind, payload):
        return _dash_job_post(app, client, "pivot", {
            "schemaVersion": 1, "kind": kind, "requestId": uuid.uuid4().hex, "table": "trades", "payload": payload, "state": STATE},
            table="trades")

    return client, ask


@pytest.mark.parametrize("host", [_fastapi, _dash])
@pytest.mark.parametrize("change", CHANGED)
def test_a_file_follows_the_right_of_its_user(adapter, host, change):
    signed_in = {"user": ANN}
    client, ask = host(adapter, signed_in)
    addresses = [_finished(ask)]
    if host is _fastapi:
        addresses.append(ask("export", {"format": "csv"})["payload"]["payloadRef"]["url"])
        addresses.append(ask("data", {"intent": "structural", "start": 0, "end": 50})["payload"]["payloadRef"]["url"])
    for address in addresses:
        signed_in["user"] = ANN
        assert client.get(address).status_code == 200
        signed_in["user"] = CHANGED[change]
        assert client.get(address).status_code == 404
        signed_in["user"] = ANN
        assert client.get(address).status_code == 200


def test_an_export_runs_with_the_development_choice_of_a_dash_application(adapter, monkeypatch):
    """``dev_unauthenticated=True``, the first example of the README."""
    monkeypatch.delenv("PIVOT_DEV_UNAUTHENTICATED", raising=False)
    client, ask = _dash(adapter, {}, dev_unauthenticated=True)
    assert "43.0" in client.get(_finished(ask)).get_data(as_text=True)
    _, ask = _dash(adapter, {}, dev_unauthenticated=False)
    assert ask("export", {"action": "start", "format": "csv"})["message"] == "Dataset access is not authorized."
