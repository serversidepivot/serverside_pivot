"""Live-stack tenant isolation: subscriptions, SSE, snapshots, baselines (REQ-SEC-001, REQ-LIVE-SEC)."""

from __future__ import annotations

import json
import uuid
from dataclasses import dataclass, field
from typing import Any, Dict

import pytest
from fastapi import FastAPI
from fastapi.testclient import TestClient

from pivot_engine.runtime import PivotRuntimeService, RuntimeDatasetAuthorizer, RuntimeMutationAuthorizer
from pivot_engine.runtime.http_transport import register_runtime_http_transport
from pivot_engine.tanstack_adapter import create_tanstack_adapter

from .isolation_fixtures import TABLE, claims_authorizer, leaks, live_endpoints, tenant_table
from .test_tenant_isolation_matrix import _rows_from


@dataclass(frozen=True)
class _P:
    id: str
    role: str = "viewer"
    attributes: Dict[str, Any] = field(default_factory=dict)


ALICE = _P("tenant-a-user", attributes={"tenant": "A"})
BOB = _P("tenant-b-user", attributes={"tenant": "B"})

STATE = {
    "rowFields": ["region"],
    "valConfigs": [{"field": "amount", "agg": "sum", "alias": "amount_sum"}],
    "filters": {},
    "expanded": True,
}

# Every subscription action must be classified here (coverage guard below).
SUBSCRIPTION_ACTIONS = {
    "subscribe", "poll", "sync", "stream_sync", "ack", "modify_viewport", "set_baseline",
    "update_options", "pause", "resume", "unfreeze", "set_pause_mode", "freeze",
    "unsubscribe", "capture_baseline", "capture_snapshot", "delete_baseline",
    "clear_baseline", "list_baselines", "set_cadence", "explain",
}


class _Env:
    def __init__(self):
        self.adapter = create_tanstack_adapter(backend_uri=":memory:")
        self.adapter.controller.load_data_from_arrow(TABLE, tenant_table())
        service = PivotRuntimeService(adapter_getter=lambda: self.adapter)
        self.current = ALICE
        app = FastAPI()
        register_runtime_http_transport(
            app,
            lambda: service,
            current_user_dependency=lambda: self.current,
            dataset_authorizer=claims_authorizer(),
        )
        self.client = TestClient(app, raise_server_exceptions=False)

    def cmd(self, principal, action, payload=None, state=None):
        self.current = principal
        return self.client.post(
            "/v1/runtime/subscription",
            json={"table": TABLE, "action": action, "state": state or STATE, "payload": payload or {}},
        )


def _assert_clean(label, response, principal_tenant="A"):
    if response.status_code >= 400:
        assert not leaks(response.text), f"{label}: error body leaks"
        return
    body = response.json()
    found = leaks(json.dumps(body, default=str), _rows_from(body))
    assert not found, f"{label}: {found}"


def test_subscription_action_registry_is_covered():
    import inspect

    from pivot_engine.runtime.subscription_service import RuntimeSubscriptionService

    body = inspect.getsource(RuntimeSubscriptionService._dispatch_command)
    import re

    actions = set(re.findall(r'act == "([a-z_]+)"', body))
    for group in re.findall(r"act in \{([^}]*)\}", body):
        actions |= set(re.findall(r'"([a-z_]+)"', group))
    assert actions == SUBSCRIPTION_ACTIONS, f"to classify or to remove: {sorted(actions ^ SUBSCRIPTION_ACTIONS)}"


def test_subscribe_snapshot_is_scoped():
    env = _Env()
    _assert_clean("subscribe", env.cmd(ALICE, "subscribe", {"start": 0, "end": 50}))


def test_poll_after_foreign_tenant_change_stays_scoped():
    env = _Env()
    snap = env.cmd(ALICE, "subscribe", {"start": 0, "end": 50}).json()
    env.adapter.push_stream_changes(TABLE, [{"id": "n5", "amount": 77777}], mode="update", key_fields=["id"])
    env.adapter.push_stream_changes(TABLE, [{"id": "n0", "amount": 2}], mode="update", key_fields=["id"])
    poll = env.cmd(ALICE, "poll", {"subscriptionId": snap["subscriptionId"], "ackSeq": snap.get("seq")})
    _assert_clean("poll", poll)
    assert "77777" not in poll.text


@pytest.mark.parametrize("action", ["poll", "ack", "modify_viewport", "pause", "unsubscribe", "set_cadence"])
def test_foreign_principal_cannot_drive_anothers_subscription(action):  # REQ-LIVE-SEC-001
    env = _Env()
    snap = env.cmd(ALICE, "subscribe", {"start": 0, "end": 50}).json()
    hijack = env.cmd(BOB, action, {"subscriptionId": snap["subscriptionId"], "ackSeq": 0, "start": 0, "end": 50})
    if hijack.status_code < 400:
        body = hijack.json()
        assert body.get("type") in {"ERROR", "AUTH_REVOKED"} or body.get("closed") is False or body.get("ok") is False, (
            f"{action}: tenant B drove tenant A's subscription -> {str(body)[:200]}"
        )
        assert "A-secret" not in hijack.text


def test_baseline_capture_compare_and_list_are_scoped():  # REQ-LIVE-SEC-001
    env = _Env()
    cap = env.cmd(ALICE, "capture_baseline", {"label": "eod"})
    _assert_clean("capture_baseline", cap)
    snap_id = cap.json()["snapshot"]["snapshotId"]
    env.adapter.push_stream_changes(TABLE, [{"id": "n0", "amount": 0}], mode="update", key_fields=["id"])
    sub = env.cmd(ALICE, "subscribe", {"start": 0, "end": 50, "baselineId": snap_id})
    _assert_clean("subscribe+baseline", sub)
    _assert_clean("list_baselines", env.cmd(ALICE, "list_baselines"))
    # Tenant B must not see or acquire tenant A's baseline.
    listed = env.cmd(BOB, "list_baselines")
    assert snap_id not in listed.text
    stolen = env.cmd(BOB, "subscribe", {"start": 0, "end": 50, "baselineId": snap_id})
    assert stolen.status_code >= 400 or "A-secret" not in stolen.text
    deleted = env.cmd(BOB, "delete_baseline", {"baselineId": snap_id})
    assert deleted.status_code >= 400 or deleted.json().get("deleted") is False, "tenant B deleted tenant A's baseline"


@pytest.mark.parametrize("elsewhere", [{"externalTable": "salaries"}, {"timeTravelToken": "yesterday"}])
def test_the_baseline_of_a_viewer_is_the_pivots_own_table(elsewhere):  # REQ-LIVE-SEC-001
    env = _Env()
    env.adapter.controller.load_data_from_arrow("salaries", tenant_table())
    refused = env.cmd(ALICE, "capture_baseline", elsewhere)
    assert 400 <= refused.status_code < 500 and "capture_baseline(..., external_table=...)" in refused.text
    assert env.cmd(ALICE, "list_baselines").json()["snapshots"] == []


ANN = _P("ann", attributes={"tenant": "A"})  # another viewer with the rights of ALICE


@pytest.fixture
def shared():
    """Two tables with the same columns; everyone may read ``sales``, only an administrator ``salaries``."""
    adapter = create_tanstack_adapter(f":memory:{uuid.uuid4().hex}")
    for table in (TABLE, "salaries"):
        adapter.controller.load_data_from_arrow(table, tenant_table())
    everyone = {"roles": {"viewer"}, "operations": {"read"}, "rowSecurity": {"mode": "global"}}
    signed_in = {"user": ALICE}
    hosts = live_endpoints(adapter, RuntimeDatasetAuthorizer({
        TABLE: everyone, "salaries": {**everyone, "roles": {"administrator"}}}), lambda: signed_in["user"])

    def send(host, user, action, payload=None):
        signed_in["user"] = user
        return hosts[host](TABLE, action, payload, STATE)

    yield adapter, send
    adapter.controller.close()


HOSTS = pytest.mark.parametrize("host", ["fastapi", "dash"])


@HOSTS
def test_a_baseline_stays_with_its_table(shared, host):  # REQ-LIVE-SEC-001
    """Named in a request about another table, it does not exist: the screen drops it and goes on without one."""
    adapter, send = shared
    other = adapter.capture_baseline("salaries", label="end of month").snapshot_id
    live = send(host, ALICE, "subscribe")[1]["subscriptionId"]
    for action, payload in (("subscribe", {}), ("set_baseline", {"subscriptionId": live}), ("delete_baseline", {})):
        status, answer = send(host, ALICE, action, {**payload, "baselineId": other})
        assert (status, answer["type"]) == (410, "ERROR"), action
    assert [kept.snapshot_id for kept in adapter.get_streaming_stack()["snapshot_provider"].list_snapshots("salaries")] == [other]


@HOSTS
def test_a_baseline_is_deleted_by_the_user_who_captured_it(shared, host):  # REQ-LIVE-SEC-001
    adapter, send = shared
    of_the_application = adapter.capture_baseline(TABLE, label="close").snapshot_id
    of_alice = send(host, ALICE, "capture_baseline", {"label": "mine"})[1]["snapshot"]["snapshotId"]
    kept = {of_the_application, of_alice}
    for baseline in kept:  # everyone with the same rights compares with it
        status, answer = send(host, ANN, "subscribe", {"baselineId": baseline})
        assert (status, answer["baselineId"]) == (200, baseline)
        assert send(host, ANN, "unsubscribe", {"subscriptionId": answer["subscriptionId"]})[0] == 200
        status, answer = send(host, ANN, "delete_baseline", {"baselineId": baseline})
        assert (status, answer["type"], answer["code"]) == (422, "ERROR", "snapshot_not_owned")
    assert {shown["snapshotId"] for shown in send(host, ANN, "list_baselines")[1]["snapshots"]} == kept

    assert send(host, ALICE, "delete_baseline", {"baselineId": of_alice})[1]["deleted"] is True
    assert adapter.get_streaming_stack()["snapshot_provider"].delete_snapshot(of_the_application)
    assert send(host, ANN, "list_baselines")[1]["snapshots"] == []


@HOSTS
@pytest.mark.parametrize("mode", ["insert", "upsert", "update", "delete", "replace"])
def test_rows_are_pushed_by_server_code_only(host, mode):
    """A viewer edits through the update and transaction requests, which check the rows, the columns and the operation."""
    adapter = create_tanstack_adapter(f":memory:{uuid.uuid4().hex}")
    adapter.controller.load_data_from_arrow(TABLE, tenant_table())
    policy = RuntimeDatasetAuthorizer({TABLE: {
        "roles": {"viewer"}, "operations": {"read", "mutate"}, "rowSecurity": {"mode": "claims", "claims": {"tenant": "tenant"}}}})
    edits = RuntimeMutationAuthorizer({TABLE: {"roles": {"viewer"}}})
    send = live_endpoints(adapter, policy, lambda: ALICE, mutations=edits)[host]
    payload = {"mode": mode, "keyFields": ["id"], "rows": [{"id": "n0", "tenant": "A", "amount": 5}]}
    assert send(TABLE, "push_changes", payload, STATE)[0] == 422
    assert adapter.controller.con.con.cursor().execute(f"SELECT * FROM {TABLE}").to_arrow_table().equals(tenant_table())
    adapter.controller.close()


def test_sse_stream_initial_frame_is_scoped(monkeypatch):
    env = _Env()
    env.current = ALICE
    from pivot_engine.streaming.subscription_broker import SubscriptionBroker

    async def _no_more_events(self, *_args, **_kwargs):  # end the stream after the snapshot
        return
        yield  # pragma: no cover

    monkeypatch.setattr(SubscriptionBroker, "stream_events", _no_more_events)
    with env.client.stream(
        "POST", "/v1/runtime/stream",
        json={"table": TABLE, "state": STATE, "payload": {"start": 0, "end": 50, "maxFrames": 1}},
    ) as response:
        first = b""
        for chunk in response.iter_bytes():
            first += chunk
            if b"\n\n" in first:
                break
    text = first.decode("utf-8", "replace")
    data = [line[5:].strip() for line in text.splitlines() if line.startswith("data:")]
    assert data, text[:200]
    body = json.loads(data[0])
    found = leaks(json.dumps(body), _rows_from(body))
    assert not found, f"sse: {found}"
