"""A table has one access rule, however a request spells its name."""

from __future__ import annotations

import logging
import os
import uuid
from types import SimpleNamespace

import pyarrow as pa
import pytest
from fastapi import FastAPI
from fastapi.testclient import TestClient

from pivot_engine import PivotRuntimeService, RuntimeDatasetAuthorizer, create_tanstack_adapter, register_ssrm_api
from pivot_engine.runtime import RuntimeMutationAuthorizer
from pivot_engine.runtime.dataset_authorization import RuntimeDatasetAuthorizationError
from pivot_engine.runtime.http_transport import register_runtime_http_transport
from pivot_engine.runtime.mutation_authorization import RuntimeMutationAuthorizationError

from .isolation_fixtures import live_endpoints

VIEWER = SimpleNamespace(id="ann", role="viewer", attributes={})
FOR_ADMINISTRATORS = {"roles": {"administrator"}, "rowSecurity": {"mode": "global"}}
FOR_EVERYONE = {"roles": {"viewer"}, "rowSecurity": {"mode": "global"}}


def may_edit(listed, asked, scope):
    editors = RuntimeMutationAuthorizer({listed: {"roles": {"administrator"}}, "*": {"roles": {"viewer"}}})
    try:
        editors.authorize(principal=VIEWER, table=asked, kind="update", payload={}, row_scope=scope)
    except RuntimeMutationAuthorizationError:
        return False
    return True


@pytest.mark.parametrize(("listed", "asked"), [
    ("salaries", "salaries"), ("salaries", "SALARIES"), ("salaries", " Salaries "), ("salaries", "main.salaries"),
    ("salaries", '"salaries"'), ("salaries", 'memory."Main".Salaries'), ("salaries", "[salaries]"),
    ("salaries", "\uff53alaries"), ("Salaries", "salaries"), ("hr.salaries", "salaries"), ("hr.salaries", "HR.Salaries"),
])
def test_a_listed_table_keeps_its_rule(listed, asked, caplog):
    policy = RuntimeDatasetAuthorizer({listed: FOR_ADMINISTRATORS, "*": FOR_EVERYONE})
    with caplog.at_level(logging.WARNING), pytest.raises(RuntimeDatasetAuthorizationError):
        policy.authorize(principal=VIEWER, table=asked)
    assert ("role_not_permitted" if asked == listed else "listed_under_another_name") in caplog.text
    assert not may_edit(listed, asked, SimpleNamespace(table=asked.strip(), subject="ann", field_values={}))


@pytest.mark.parametrize(("listed", "asked"), [
    ("salaries", "trades"), ("salaries", "main.trades"), ("salaries", "salaries_of_2024"), ("hr.salaries", "sales.salaries"),
])
def test_every_other_table_has_the_common_rule(listed, asked):
    policy = RuntimeDatasetAuthorizer({listed: FOR_ADMINISTRATORS, "*": FOR_EVERYONE})
    grant = policy.authorize(principal=VIEWER, table=asked)
    assert grant.table == asked and may_edit(listed, asked, grant)


def test_the_hosts_apply_the_rule_of_the_table():
    adapter = create_tanstack_adapter(f":memory:{uuid.uuid4().hex}")
    for table in ("salaries", "trades"):
        adapter.controller.load_data_from_arrow(table, pa.table({"desk": ["A", "B"], "pnl": [1.0, 2.0]}))
    policy = RuntimeDatasetAuthorizer({"salaries": FOR_ADMINISTRATORS, "*": FOR_EVERYONE})
    service, api = PivotRuntimeService(adapter_getter=lambda: adapter), FastAPI()
    for register in (register_runtime_http_transport, register_ssrm_api):
        register(api, lambda: service, current_user_dependency=lambda: VIEWER, dataset_authorizer=policy)
    client = TestClient(api)
    state = {"rowFields": ["desk"], "colFields": [], "valConfigs": [{"field": "pnl", "agg": "sum"}]}
    request = {"schemaVersion": 1, "kind": "data", "requestId": "1", "payload": {"start": 0, "end": 9, "count": 9}, "state": state}
    live = live_endpoints(adapter, policy, lambda: VIEWER)

    def answers(table):
        return {
            client.post("/v1/runtime", json={**request, "table": table}).status_code,
            client.post(f"/v1/ssrm/{table}/rows", json={"startRow": 0, "endRow": 9}).status_code,
            *(send(table, "subscribe", {}, state)[0] for send in live.values()),
        }

    assert answers("trades") == answers("TRADES") == answers("main.trades") == {200}
    assert answers("salaries") == answers("SALARIES") == answers("main.salaries") == {403}
    adapter.controller.close()


@pytest.mark.skipif(not os.environ.get("PIVOT_TEST_POSTGRES_URI"), reason="needs PIVOT_TEST_POSTGRES_URI")
def test_a_listed_table_keeps_its_rule_on_postgresql():
    """The rows of desk B are never read, whatever the name: the rule of the table answers, or nothing does."""
    psycopg = pytest.importorskip("psycopg")
    uri, table = os.environ["PIVOT_TEST_POSTGRES_URI"], f"rules_{uuid.uuid4().hex[:12]}"
    of_desk = {"roles": {"viewer"}, "rowSecurity": {"mode": "claims", "claims": {"desk": "desk"}}}
    policy = RuntimeDatasetAuthorizer({table: of_desk, "*": FOR_EVERYONE})
    viewer = SimpleNamespace(id="ann", role="viewer", attributes={"desk": "A"})
    schemas = ("public", '"public"', "PUBLIC", "", "pg_temp", "postgres.public", '"postgres"."public"', ".public", "a.b.c")
    spelled = {table, f'"{table}"', table.upper(), f" {table} ", f"{table};", f"[{table}]", f"{table}.", f"{table}\0",
               *(f"{schema}.{name}" for schema in schemas for name in (table, f'"{table}"', table.upper()))}
    with psycopg.connect(uri, autocommit=True) as admin:
        admin.execute(f"CREATE TABLE {table} (desk text, pnl double precision)")
        admin.execute(f"INSERT INTO {table} VALUES ('A', 1), ('B', 100)")
        adapter = create_tanstack_adapter(uri)
        try:
            service, api = PivotRuntimeService(adapter_getter=lambda: adapter), FastAPI()
            register_runtime_http_transport(api, lambda: service, current_user_dependency=lambda: viewer, dataset_authorizer=policy)
            client = TestClient(api)
            state = {"rowFields": ["desk"], "colFields": [], "valConfigs": [{"field": "pnl", "agg": "sum"}]}
            answered = {}
            for number, name in enumerate(sorted(spelled)):
                answer = client.post("/v1/runtime", json={
                    "schemaVersion": 1, "kind": "data", "requestId": str(number), "table": name, "state": state,
                    "payload": {"intent": "structural", "start": 0, "end": 9}})
                rows = (answer.json().get("payload") or {}).get("data")
                if rows:
                    answered[name] = {row["_id"]: row["pnl_sum"] for row in rows}
            assert answered == {name: {"A": 1.0, "Grand Total": 1.0} for name in (table, f" {table} ")}
        finally:
            adapter.controller.close()
            admin.execute(f"DROP TABLE {table}")
