"""Who a signed-in user is, the same everywhere: live views, baselines, exports, downloads, edits, audit."""

from __future__ import annotations

import threading
import time
import uuid
from types import SimpleNamespace

import pyarrow as pa
import pytest
from fastapi import FastAPI
from fastapi.testclient import TestClient

from pivot_engine import PivotRuntimeService, RuntimeDatasetAuthorizer, create_tanstack_adapter, register_ssrm_api, security_events
from pivot_engine.runtime.http_transport import register_runtime_http_transport
from pivot_engine.runtime.mutation_authorization import RuntimeMutationAuthorizer
from pivot_engine.security_events import UNNAMED, is_owner, principal_subject

from .isolation_fixtures import live_endpoints


@pytest.mark.parametrize(("principal", "subject"), [
    (SimpleNamespace(id="ann", username="Ann P."), "ann"),
    (SimpleNamespace(id=0), "0"),
    (SimpleNamespace(id=" ann "), "ann"),
    (SimpleNamespace(id=None, username="ann"), "ann"),
    (SimpleNamespace(name="Ann P.", email="ann@example.com"), "ann@example.com"),
    ({"id": "ann"}, "ann"),
    ({"sub": "ann"}, "ann"),
    (None, "anonymous"),
])
def test_a_user_has_one_name(principal, subject):
    assert principal_subject(principal) == subject


@pytest.mark.parametrize("principal", [SimpleNamespace(role="viewer"), SimpleNamespace(id=" "), {}, {"id": None}])
def test_a_user_without_an_id_owns_nothing(principal, caplog, monkeypatch):
    monkeypatch.setattr(security_events, "_ADVISED", threading.Lock())
    assert principal_subject(principal) == principal_subject(principal) == UNNAMED
    assert caplog.text.count("Give the object that your authentication returns an id") == 1, "one advice per process"
    assert not is_owner(principal, UNNAMED) and not is_owner(principal, None)


USERS = {name: {name: "ann"} for name in ("id", "user_id", "subject", "username", "sub", "email")}
NAMED = pytest.mark.parametrize(("name", "named"), [
    *((name, True) for name in USERS), ("name", False), ("nothing", False)])
STATE = {"viewMode": "table", "rowFields": ["desk"], "colFields": [], "valConfigs": [{"field": "pnl", "agg": "sum"}]}


@pytest.fixture
def hosts():
    """``hosts(user)`` signs a user in. ``hosts.v1``, ``hosts.grid`` and ``hosts.live[host]`` send a request."""
    adapter, signed_in = create_tanstack_adapter(f":memory:{uuid.uuid4().hex}"), {}
    adapter.controller.load_data_from_arrow(
        "trades", pa.table({"id": [1, 2, 3], "desk": ["A", "A", "B"], "pnl": [1.0, 2.0, 40.0]}))
    policy = RuntimeDatasetAuthorizer({"trades": {
        "roles": {"viewer"}, "operations": {"read", "export", "mutate"},
        "rowSecurity": {"mode": "claims", "claims": {"desk": "desk"}}}})
    edits = RuntimeMutationAuthorizer({"trades": {"roles": {"viewer"}, "operations": {"update", "history"}}})
    service, api = PivotRuntimeService(adapter_getter=lambda: adapter), FastAPI()
    register_runtime_http_transport(api, lambda: service, current_user_dependency=lambda: signed_in["user"],
                                    dataset_authorizer=policy, mutation_authorizer=edits)
    register_ssrm_api(api, lambda: service, current_user_dependency=lambda: signed_in["user"], dataset_authorizer=policy)
    client = TestClient(api)

    class Hosts:
        live = live_endpoints(adapter, policy, lambda: signed_in["user"])

        def __call__(self, user):
            signed_in["user"] = user

        def v1(self, kind, payload, **more):
            answer = client.post("/v1/runtime", json={
                "schemaVersion": 1, "kind": kind, "requestId": uuid.uuid4().hex, "table": "trades", "payload": payload,
                "state": STATE, **more})
            return answer.status_code, answer.json()

        def grid(self):
            answer = client.post("/v1/ssrm/trades/rows", json={"startRow": 0, "endRow": 9})
            return answer.status_code, answer.json()

        def edit(self, value, tab, **more):
            status, answer = self.v1("transaction", {
                "keyFields": ["id"], "update": [{"keys": {"id": 1, "desk": "A"}, "values": {"pnl": value}}],
                "refreshMode": "none", **more}, **tab)
            assert status == 200, answer
            return answer["payload"]["transaction"]["eventId"]

        def undo(self, tab, **more):
            return self.v1("transaction", {"eventAction": "undo", "refreshMode": "none", **more}, **tab)

        def pnl(self):
            return adapter.controller.con.con.cursor().execute("SELECT pnl FROM trades WHERE id = 1").fetchone()[0]

    yield Hosts()
    adapter.controller.close()


@NAMED
def test_a_user_reads_and_edits_whatever_names_them(hosts, name, named):
    user = viewer("A", **USERS.get(name, {"name": "Ann"} if name == "name" else {}))
    hosts(user)
    for kind, payload in (("data", {"start": 0, "end": 20, "intent": "structural"}), ("filter_options", {"columnId": "desk"}),
                          ("chart", {"start": 0, "end": 20})):
        status, answer = hosts.v1(kind, payload)
        assert status == 200 and answer["status"] != "error", kind
    assert hosts.grid()[0] == 200
    for host, send in hosts.live.items():
        status, opened = send("trades", "subscribe", {}, STATE)
        assert (status, [row["pnl_sum"] for row in opened["rows"]]) == (200, [3.0]), host
        assert send("trades", "poll", {"subscriptionId": opened["subscriptionId"]})[0] == 200
        status, captured = send("trades", "capture_baseline", {"label": "close"})
        baseline = {"baselineId": captured["snapshot"]["snapshotId"]}
        assert send("trades", "set_baseline", {"subscriptionId": opened["subscriptionId"], **baseline})[0] == 200
        status, answer = send("trades", "delete_baseline", baseline)
        assert (status, answer["type"]) == ((200, "BASELINE_DELETED") if named else (422, "ERROR")), host
        assert named or answer["code"] == "snapshot_not_owned" and "user who captured it" in answer["message"]
    tab = {"clientInstance": "tab-1"}
    first = hosts.edit(5.0, tab)
    hosts.edit(6.0, tab, eventAction="replace", eventIds=[first])
    assert hosts.pnl() == 6.0
    assert hosts.undo(tab)[0] == 200


def test_the_edit_of_a_user_without_an_id_is_undone_in_their_own_tab(hosts):
    hosts(viewer("A"))
    edit = hosts.edit(5.0, {"clientInstance": "tab-1"})
    status, answer = hosts.undo({"clientInstance": "tab-2"}, eventId=edit)
    assert (status, answer["message"]) == (403, "Edit history is not authorized for this session.")
    hosts.edit(6.0, {})  # a client that does not say which tab it is
    status, answer = hosts.undo({})
    assert status == 403 and "the signed-in user has no id" in answer["message"]
    assert hosts.pnl() == 6.0


@pytest.mark.parametrize("user", [{"id": "ann"}, {"email": "ann"}, {}])
def test_a_user_given_as_a_dictionary_gets_one_answer(hosts, user):
    """A policy reads the role and the attributes of an object."""
    hosts({"role": "viewer", "attributes": {"desk": "A"}, **user})
    answers = {"table": hosts.v1("data", {"start": 0, "end": 20})[0], "grid": hosts.grid()[0]}
    answers.update((host, send("trades", "subscribe", {}, STATE)[0]) for host, send in hosts.live.items())
    assert answers == dict.fromkeys(answers, 403)


@pytest.fixture
def export():
    """``export(user, request)``: the text of the file a user gets for an export request, and its address."""
    adapter = create_tanstack_adapter(f":memory:{uuid.uuid4().hex}")
    adapter.controller.load_data_from_arrow(
        "trades", pa.table({"id": [1, 2, 3], "desk": ["A", "A", "B"], "pnl": [1.0, 2.0, 40.0]}))
    service, signed_in, api = PivotRuntimeService(adapter_getter=lambda: adapter), {}, FastAPI()
    register_runtime_http_transport(
        api, lambda: service, current_user_dependency=lambda: signed_in["user"],
        dataset_authorizer=RuntimeDatasetAuthorizer({"trades": {
            "roles": {"viewer"}, "operations": {"read", "export"},
            "rowSecurity": {"mode": "claims", "claims": {"desk": "desk"}}}}))
    client = TestClient(api)
    state = {"viewMode": "table", "rowFields": ["desk"], "colFields": [], "valConfigs": [{"field": "pnl", "agg": "sum"}]}

    def ask(payload, request):
        answer = client.post("/v1/runtime", json={
            "schemaVersion": 1, "kind": "export", "requestId": request, "table": "trades", "payload": payload, "state": state})
        assert answer.status_code == 200, answer.text
        return answer.json()["payload"]

    def run(user, request):
        signed_in["user"] = user
        job = ask({"action": "start", "format": "csv"}, request)
        deadline = time.monotonic() + 20
        while job["phase"] not in ("completed", "failed") and time.monotonic() < deadline:
            time.sleep(0.02)
            job = ask({"action": "status", "jobId": job["jobId"]}, f"status {uuid.uuid4().hex}")
        address = job["payloadRef"]["url"]
        return client.get(address).text, address

    def download(user, address):
        signed_in["user"] = user
        return client.get(address).status_code

    yield SimpleNamespace(run=run, download=download)
    adapter.controller.close()


def viewer(desk, **name):
    return SimpleNamespace(role="viewer", attributes={"desk": desk}, **name)


@pytest.mark.parametrize("name", ["id", "username"])
def test_an_export_holds_the_rows_of_the_user_who_asked_for_it(export, name):
    """Two requests with the same number are two exports."""
    ann, bob = (viewer(desk, **{name: user}) for user, desk in (("ann", "A"), ("bob", "B")))
    of_ann, address = export.run(ann, "first")
    of_bob, _ = export.run(bob, "first")
    assert "3.0" in of_ann and "40.0" not in of_ann
    assert "40.0" in of_bob and "3.0" not in of_bob
    assert export.run(ann, "first") == (of_ann, address), "asked again, it is the same export"
    assert export.download(bob, address) == 404
