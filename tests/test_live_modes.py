"""How a live view is kept up to date: the settings, the decision and its explanation."""

from __future__ import annotations

from dataclasses import replace
import functools
import pickle
import uuid

import ibis
import pyarrow as pa
import pyarrow.parquet as pq
import pytest

from pivot_engine import RuntimeDatasetAuthorizer, create_tanstack_adapter
from pivot_engine.backends.table_identity import Sources
from pivot_engine.live import ExactLiveUnavailable, LivePolicy
from pivot_engine.live.collation import TextOrders
from pivot_engine.live.consistency import consistency_gap
from pivot_engine.live.eligibility import SourceFacts, ViewFacts, decide, too_many_groups
from pivot_engine.live.policy import ChangeTokenError
from pivot_engine.live.tables import LiveTable
from pivot_engine.runtime.subscription_service import RuntimeSubscriptionService
from pivot_engine.streaming.subscription_broker import ViewportWindow
from pivot_engine.types.pivot_spec import Measure, PivotSpec

from .live_support import caught_up
from .security.isolation_fixtures import live_endpoints

ROWS = pa.table({
    "id": [1, 2, 3, 4], "desk": ["A", "A", "B", "B"], "book": ["x", "y", "x", "y"],
    "pnl": [1.0, 2.0, 3.0, 4.0], "clock": pa.array([1, 2, 3, 4], pa.time64("us")),
    "second": pa.array([1, 2, 3, 4], pa.timestamp("s")),
})


class User:
    def __init__(self, desk):
        self.id, self.role, self.attributes = f"user of {desk}", "trader", {"desk": desk}


@pytest.fixture
def adapter():
    made = create_tanstack_adapter(f":memory:{uuid.uuid4().hex}")  # a plain ":memory:" is shared by the process
    made.controller.load_data_from_arrow("trades", ROWS)
    yield made
    made.controller.close()


def view(*measures, rows=("desk",), **more):
    return PivotSpec(table="trades", rows=list(rows), measures=list(measures) or [Measure("pnl", "sum", "pnl_sum")], **more)


def codes(explained):
    return [reason["code"] for reason in explained["reasons"]]


def desk_grant(desk):
    policy = {"trades": {"roles": {"trader"}, "operations": {"read"},
                         "rowSecurity": {"mode": "claims", "claims": {"desk": "desk"}}}}
    return RuntimeDatasetAuthorizer(policy).authorize(principal=User(desk), table="trades", operation="read")


# --------------------------------------------------------------------- settings


@pytest.mark.parametrize(("settings", "says"), [
    ({"mode": "fast"}, "mode must be"),
    ({"refresh_interval": 0}, "refresh_interval must be at least"),
    ({"refresh_interval": float("nan")}, "refresh_interval must be a number of seconds"),
    ({"refresh_interval": True}, "refresh_interval must be a number of seconds"),
    ({"max_staleness": "60"}, "max_staleness must be a number of seconds"),
    ({"refresh_interval": 10, "max_staleness": 5}, "must not be shorter than refresh_interval"),
    ({"max_concurrent_reads": 0}, "max_concurrent_reads must be a whole number"),
    ({"max_concurrent_reads": 1.5}, "max_concurrent_reads must be a whole number"),
    ({"max_reads_per_minute": -1}, "max_reads_per_minute must be a whole number"),
    ({"max_reads_per_minute": 1, "max_staleness": 30}, "cannot keep max_staleness=30 s"),
    ({"change_token": 12}, "change_token must be a function"),
    ({"mode": "exact", "change_token": lambda: 1}, "no effect with mode='exact'"),
])
def test_settings_that_make_no_sense_are_refused(adapter, settings, says):
    with pytest.raises(ValueError, match=says):
        adapter.configure_live("trades", **settings)


async def later():
    return 1


class Later:
    async def __call__(self):
        return 1


@pytest.mark.parametrize(("change_token", "says"), [
    (later, "plain function"),
    (Later(), "plain function"),
    (functools.partial(later), "plain function"),
    (lambda connection, table: 1, "must take no argument, or one"),
    (lambda *, table: 1, "must take no argument, or one"),
])
def test_a_change_token_that_cannot_be_called_is_refused(adapter, change_token, says):
    with pytest.raises(ValueError, match=says):
        adapter.configure_live("trades", change_token=change_token)


@pytest.mark.parametrize(("change_token", "answer"), [
    (lambda: "no name", "no name"),
    (lambda table: table, "trades"),
    (lambda connection="mine": connection, "mine"),
    (lambda *tables, **more: (tables, more), ((), {})),
    (functools.partial(lambda connection, table: (connection, table), "mine"), ("mine", "trades")),
])
def test_a_change_token_is_given_the_table_only_if_it_requires_it(change_token, answer):
    assert LivePolicy(change_token=change_token, table="trades").read_change_token() == pickle.dumps(answer, protocol=4)


@pytest.mark.parametrize(("change_token", "says"), [
    (lambda: later(), "returned an awaitable"),
    (lambda: None, "returned None"),
    (lambda: (row for row in ()), "a plain value such as a number or a text, not generator"),
])
def test_an_answer_that_cannot_be_compared_is_refused(change_token, says):
    with pytest.raises(ChangeTokenError, match=says):
        LivePolicy(change_token=change_token, table="trades").read_change_token()


def test_every_other_answer_is_another_version():
    seen = [LivePolicy(change_token=lambda value=value: value).read_change_token()
            for value in (1, True, 1.0, "1", b"1", 0, -1, [1])]
    assert len(set(seen)) == len(seen)
    rows = [1]
    policy = LivePolicy(change_token=lambda: rows)
    before = policy.read_change_token()
    assert policy.read_change_token() == before
    rows.append(2)
    assert policy.read_change_token() != before


def test_limits_depend_on_the_database_until_they_are_given():
    policy = LivePolicy()
    assert (policy.concurrent_reads(local=False), policy.reads_per_minute(local=False)) == (2, 60)
    assert (policy.concurrent_reads(local=True), policy.reads_per_minute(local=True)) == (1, None)
    assert LivePolicy(refresh_interval=0.5).reads_per_minute(local=False) == 120
    given = LivePolicy(max_concurrent_reads=3, max_reads_per_minute=30)
    assert (given.concurrent_reads(local=True), given.reads_per_minute(local=True)) == (3, 30)


# --------------------------------------------------------------------- one table of DuckDB


def test_sums_of_a_duckdb_table_are_exact(adapter):
    explained = adapter.explain_live("trades", view())
    assert explained["mode"] == "exact_incremental" and explained["requested_mode"] == "auto"
    assert explained["incremental_eligible"] is True
    assert explained["reasons"] == explained["to_become_exact"] == []
    assert explained["measures"] == [{"id": "pnl_sum", "kept": "in_memory"}]
    assert explained["consistency"] == "single_statement" and explained["change_token"] == "built_in"
    assert (explained["refresh_interval_ms"], explained["max_staleness_ms"]) == (5000, 60000)


@pytest.mark.parametrize(("table", "settings", "says"), [
    ("trades", {}, "until a check of the table finds it: within about 6 s, or 60 s if the table takes long to check"),
    ("trades", {"mode": "exact", "refresh_interval": 0.5, "max_staleness": 20}, "within about 1.5 s, or 20 s if the"),
    ("trades", {"change_token": lambda: 1, "refresh_interval": 2}, "change_token is asked every 2 s, and less often"),
    ("a_view", {}, "the table is read every 5 s, and less often while nothing changes. A change can stay unseen for up "
                   "to 60 s"),
])
def test_an_explanation_says_what_stays_unseen_and_for_how_long(adapter, table, settings, says):
    adapter.controller.con.raw_sql("CREATE VIEW a_view AS SELECT * FROM trades")
    adapter.configure_live(table, **settings)
    note, = [note for note in adapter.explain_live(table, view())["notes"] if "unseen" in note]
    assert says in note and "notify_changed()" in note


def test_each_measure_says_where_its_value_comes_from(adapter):
    spec = view(
        Measure("pnl", "sum", "pnl_sum"), Measure("pnl", "max", "pnl_max"), Measure("pnl", "median", "mid"),
        Measure(None, "formula", "gap", expression="[pnl_sum] - [mid]"),
        Measure(None, "formula", "double", expression="[pnl_sum] * 2"),
        Measure("pnl", "sum", "only_x", filter_condition={"field": "book", "op": "=", "value": "x"}),
        Measure(None, "formula", "shown_gap", expression="[pnl_sum] - [mid]", formula_scope="columns"),
        Measure(None, "formula", "shown_double", expression="[pnl_sum] * 2", formula_scope="columns"),
    )
    explained = adapter.explain_live("trades", spec)
    kept = {m["id"]: m.get("reason", {}).get("code", m["kept"]) for m in explained["measures"]}
    assert explained["mode"] == "exact_incremental", "a median does not take the sums out of memory"
    assert kept == {
        "pnl_sum": "in_memory", "pnl_max": "in_memory", "mid": "measure_needs_sql", "gap": "uses_sql_measure",
        "double": "in_memory", "only_x": "measure_condition", "shown_gap": "uses_sql_measure",
        "shown_double": "in_memory",
    }
    assert "Remove the MEDIAN measure" in explained["to_become_exact"]


def test_exact_refuses_a_measure_that_needs_sql(adapter):
    adapter.configure_live("trades", mode="exact")
    spec = view(Measure("pnl", "median", "mid"), Measure("pnl", "sum", "pnl_sum"))
    explained = adapter.explain_live("trades", spec)
    assert explained["mode"] == "unavailable" and codes(explained) == ["measure_needs_sql"]
    with pytest.raises(ExactLiveUnavailable, match="MEDIAN requires SQL evaluation .Remove the MEDIAN measure"):
        adapter.get_streaming_stack()["coordinator"].acquire_live_query(spec)
    assert adapter.get_streaming_stack()["coordinator"].active_live_query_count() == 0
    assert adapter.explain_live("trades", view())["mode"] == "exact_incremental"


@pytest.mark.parametrize(("spec", "code", "named"), [
    (view(filters=[{"field": "clock", "op": "is_not_null"}]), "filter_needs_sql", "'clock'"),
    (view(Measure("second", "max", "last")), "column_needs_sql", "'second'"),
    (view(rows=("second",)), "column_needs_sql", "'second'"),
    (view(filters=[{"field": "pnl_sum", "op": ">", "value": 3}]), "filter_on_value", "'pnl_sum'"),
    (view(custom_dimensions=[{"field": "bucket", "source": "desk"}]), "custom_dimensions", "Custom categories"),
])
def test_a_view_that_only_sql_can_select_is_refreshed(adapter, spec, code, named):
    explained = adapter.explain_live("trades", spec)
    assert explained["mode"] == "consistent_refresh" and codes(explained) == [code]
    assert named in explained["reasons"][0]["detail"] and explained["to_become_exact"]
    assert {m["kept"] for m in explained["measures"]} == {"read_again"}


def test_refresh_is_what_was_asked_for(adapter):
    adapter.configure_live("trades", mode="refresh", refresh_interval=2, max_staleness=20, change_token=lambda: 1)
    explained = adapter.explain_live("trades", view())
    assert explained["mode"] == "consistent_refresh" and codes(explained) == ["configured_refresh", "change_token"]
    assert explained["change_token"] == "custom"
    assert (explained["refresh_interval_ms"], explained["max_staleness_ms"]) == (2000, 20000)


@pytest.mark.parametrize("name", ["a_view", "a_file", "a_query", "other_database", "temporary"])
def test_what_is_not_a_table_of_the_database_is_refreshed(adapter, name, tmp_path):
    con = adapter.controller.con
    con.raw_sql("CREATE VIEW a_view AS SELECT * FROM trades")
    con.raw_sql("ATTACH ':memory:' AS elsewhere")
    con.raw_sql("CREATE TABLE elsewhere.main.other_database AS SELECT * FROM trades")
    pq.write_table(ROWS, tmp_path / "rows.parquet")
    if name == "a_file":
        adapter.controller.register_ibis_table(name, con.read_parquet(tmp_path / "rows.parquet"))
    elif name == "a_query":
        adapter.controller.register_ibis_table(name, con.table("trades").filter(ibis._.pnl > 1))
    elif name == "other_database":
        adapter.controller.register_ibis_table(name, con.table(name, database="elsewhere.main"))
    elif name == "temporary":
        con.raw_sql("CREATE TEMP TABLE temporary AS SELECT * FROM trades")
    explained = adapter.explain_live(name, view())
    files = ["statement_not_consistent"] if name == "a_file" else []  # a file can change while it is read
    assert explained["mode"] == "consistent_refresh" and codes(explained) == ["not_a_table", *files]
    assert explained["consistency"] == ("not_guaranteed" if files else "single_statement")


def test_a_collation_leaves_the_comparison_to_the_database(adapter):
    adapter.controller.con.raw_sql("CREATE TABLE collated (desk VARCHAR COLLATE NOCASE, book VARCHAR, pnl DOUBLE)")
    by_desk = adapter.explain_live("collated", view())
    assert (by_desk["mode"], codes(by_desk)) == ("visible_reload", ["collated_text", "collated_text"])
    books = PivotSpec("collated", rows=["book"], measures=[Measure("pnl", "sum", "total")])
    by_book = adapter.explain_live("collated", books)
    assert (by_book["mode"], codes(by_book)) == ("consistent_refresh", ["collated_text"])


def test_several_server_processes_cannot_share_pushed_changes(adapter):
    adapter.controller.distributed_runtime = object()
    explained = adapter.explain_live("trades", view())
    assert explained["mode"] == "consistent_refresh" and codes(explained) == ["several_processes"]


# --------------------------------------------------------------------- other databases


def test_sqlite_has_no_change_position(adapter):
    con = ibis.sqlite.connect()
    con.create_table("trades", ROWS.drop(["clock", "second"]))
    adapter.controller.register_ibis_table("trades", con.table("trades"))
    explained = adapter.explain_live("trades", view(Measure("book", "count_distinct", "books")))
    assert explained["mode"] == "consistent_refresh" and explained["consistency"] == "single_statement"
    assert codes(explained) == ["measure_needs_sql", "no_checkpoint"]


def test_a_billed_database_is_read_only_when_asked():
    warehouse = SourceFacts("snowflake", billed=True)
    waiting = decide(LivePolicy(mode="refresh"), ViewFacts(), warehouse)
    assert waiting.automatic is False and waiting.reasons[-1].code == "automatic_refresh_off"
    assert decide(LivePolicy(mode="refresh", configured=True), ViewFacts(), warehouse).automatic is True


def test_an_explanation_asks_a_billed_database_nothing(adapter, monkeypatch):
    facts, asked = LiveTable.facts, []
    monkeypatch.setattr(TextOrders, "of", lambda *_: asked.append("how it orders texts") or {})
    for billed in False, True:
        monkeypatch.setattr(LiveTable, "facts", lambda self: replace(facts(self), billed=billed, texts=TextOrders()))
        explained = adapter.explain_live("trades", view())
        assert len(asked) == 1
        assert any("orders texts is asked when the view is opened" in note for note in explained["notes"]) == billed


def test_a_view_too_large_for_memory_is_reloaded_by_the_screen():
    decision = decide(LivePolicy(), ViewFacts(not_held=(too_many_groups(1000),)), SourceFacts("duckdb"))
    assert decision.mode == "visible_reload" and decision.reasons[0].code == "too_many_groups"


class Answers:
    """A database that we do not run: its driver answers the engine's questions about it."""

    autocommit = True

    def __init__(self, name, *rows):
        self.name, self.con, self._rows = name, self, rows
        self.asked = []

    def cursor(self):
        return self

    def execute(self, sql, parameters=()):
        self.asked.append(sql)
        self._left = [(0,)] if "@@TRANCOUNT" in sql else [] if sql.startswith("SET ") else list(self._rows)
        if None in self._left:
            raise PermissionError("no right to read this")
        return self

    def fetchone(self):
        return self._left.pop(0) if self._left else None

    def fetchall(self):
        return self._left

    def close(self):
        pass


@pytest.mark.parametrize(("settings", "coherent"), [
    ((1, 2), True), ((0, 2), False), ((0, 5), True), ((0, 4), True), ((1, 3), False), ((1, 1), False), (None, False)])
def test_sql_server_needs_row_versioning_or_an_isolation_that_gives_one_state(settings, coherent):
    gap = consistency_gap(ibis.table(ROWS.schema, "trades"), Answers("mssql", settings), "mssql")
    assert (gap is None) == coherent
    assert coherent or settings is None or "READ_COMMITTED_SNAPSHOT ON" in gap.remedy


@pytest.mark.parametrize(("name", "engines", "coherent"), [
    ("mysql", [("trades", 0)], True), ("mariadb", [("trades", 0)], True),
    ("mysql", [("trades", 1)], False), ("mysql", [], False), ("mysql", [None], False)])
def test_mysql_reads_one_state_of_innodb_tables_only(monkeypatch, name, engines, coherent):
    backend = Answers(name, *engines)
    monkeypatch.setattr("pivot_engine.live.consistency.sources_of", lambda _relation: Sources(["trades"]))
    assert (consistency_gap(None, backend, name) is None) == coherent
    monkeypatch.setattr("pivot_engine.live.consistency.sources_of", lambda _relation: None)
    assert consistency_gap(None, backend, name) is not None, "nothing is claimed for tables that are not known"


def test_nothing_is_claimed_for_other_databases():
    for name in ("databricks", "clickhouse", "trino"):
        assert "not known" in consistency_gap(None, Answers(name), name).detail
    for name in ("postgres", "sqlite", "oracle", "snowflake", "bigquery"):
        assert consistency_gap(None, None, name) is None


def test_the_settings_of_the_database_are_read_again_by_configure_live(adapter, monkeypatch):
    server = Answers("mssql", (0, 2))
    monkeypatch.setattr("pivot_engine.live.sources.detect_ibis_backend_name", lambda _con: "mssql")
    monkeypatch.setattr("pivot_engine.live.sources.consistency_gap", lambda relation, _con, name: consistency_gap(relation, server, name))
    for _ in range(2):
        assert adapter.explain_live("trades", view())["consistency"] == "not_guaranteed"
    assert len([sql for sql in server.asked if "sys.databases" in sql]) == 1, "the settings are kept"
    server._rows = [(1, 2)]
    adapter.configure_live("trades")
    assert adapter.explain_live("trades", view())["consistency"] == "single_statement"
    server._rows = [(0, 2)]
    adapter.configure_live("trades")  # the same settings as before
    assert adapter.explain_live("trades", view())["consistency"] == "not_guaranteed"


# --------------------------------------------------------------------- who may see what


def test_no_row_is_read_to_explain(adapter, monkeypatch):
    adapter.explain_live("trades", view())
    from pivot_engine.core import connection

    monkeypatch.setattr(connection, "_run", lambda *_a: pytest.fail("a query ran"))
    adapter.explain_live("trades", view(Measure("pnl", "median", "mid"), filters=[{"field": "desk", "op": "=", "value": "A"}]))


def test_a_viewer_sees_only_their_own_view(adapter):
    service = RuntimeSubscriptionService(lambda: adapter)
    state = {"rowFields": ["desk"], "valConfigs": [{"field": "pnl", "agg": "sum", "alias": "pnl_sum"}]}
    own = service.handle_command(table="trades", action="explain", payload={}, state=state,
                                 principal=User("A"), row_scope=desk_grant("A"))
    assert own["type"] == "EXPLANATION" and own["mode"] == "exact_incremental"
    assert "administrator" not in own
    assert adapter.explain_live("trades", state)["administrator"]["viewers"] == 0


@pytest.mark.parametrize(("mode", "seen"), [("auto", "consistent_refresh"), ("refresh", "consistent_refresh"), ("exact", "unavailable")])
def test_how_the_server_is_installed_is_for_its_developer(adapter, caplog, mode, seen):
    """A viewer gets the reasons that come from their own view, and one sentence for all the others."""
    adapter.controller.distributed_runtime = object()
    adapter.controller.con.raw_sql("CREATE VIEW a_view AS SELECT * FROM trades")
    adapter.configure_live("a_view", mode=mode, change_token=None if mode == "exact" else lambda: 1)
    state = {"rowFields": ["desk"], "valConfigs": [{"field": "pnl", "agg": agg} for agg in ("median", "sum")],
             "filters": {"clock": {"type": "is_not_null"}}}
    reasons = ["filter_needs_sql", "measure_needs_sql"]
    full = adapter.explain_live("a_view", state)
    assert full["mode"] == seen
    assert codes(full) == [*["configured_refresh"] * (mode == "refresh"), *reasons, "not_a_table",
                           *["change_token"] * (mode != "exact"), "several_processes"]
    assert len(full["to_become_exact"]) == len(full["reasons"]) and len(full["notes"]) == 3
    for send in _hosts(adapter):
        status, own = send("a_view", "explain", state=state)
        assert (status, own.pop("type"), own.pop("table"), own.pop("protocolVersion")) == (200, "EXPLANATION", "a_view", 2)
        assert (own.pop("mode"), codes(own)) == (seen, [*reasons, "server"])
        assert own.pop("reasons")[-1]["detail"] == "The server does not follow every change of this table one by one"
        assert [(m["id"], m["kept"]) for m in own.pop("measures")] == [("pnl_median", "read_again"), ("pnl_sum", "read_again")]
        assert own == {"automatic": True, "refresh_interval_ms": 5000, "max_staleness_ms": 60000,
                       "current_interval_ms": None, "data_age_ms": None, "last_refresh_ms": None}
        if mode == "exact":
            caplog.clear()
            status, answer = send("a_view", "subscribe", state=state)
            assert (status, answer["type"], answer["code"]) == (409, "ERROR", "exact_unavailable")
            assert answer["message"] == (
                "This table cannot be kept exact: Only the database can apply the filter on 'clock'; "
                "MEDIAN requires SQL evaluation; The server does not follow every change of this table one by one")
            assert "Run one server process" in caplog.text, "the developer finds the rest in the log of the server"


def _hosts(adapter):
    """The live endpoints of a FastAPI host and of a Dash host, for a trader who may read every row."""
    policy = {"*": {"roles": {"trader"}, "operations": {"read"}, "rowSecurity": {"mode": "global"}}}
    return live_endpoints(adapter, RuntimeDatasetAuthorizer(policy), lambda: User("A")).values()


def test_the_screen_is_told_why_exact_is_refused(adapter):
    adapter.configure_live("trades", mode="exact")
    state = {"rowFields": ["desk"], "valConfigs": [{"field": "pnl", "agg": "median", "alias": "mid"}]}
    for send in _hosts(adapter):
        status, answer = send("trades", "subscribe", state=state)
        assert (status, answer["code"]) == (409, "exact_unavailable")
        assert answer["message"] == "This table cannot be kept exact: MEDIAN requires SQL evaluation"
        status, answer = send("trades", "explain", state=state)
        assert (status, answer["mode"], codes(answer)) == (200, "unavailable", ["measure_needs_sql"])


def test_a_browser_cannot_say_that_the_table_changed(adapter):
    state = {"rowFields": ["desk"], "valConfigs": [{"field": "pnl", "agg": "sum", "alias": "pnl_sum"}]}
    before = adapter.get_streaming_stack()["source_adapter"].read_coherent_revision("trades")
    for send in _hosts(adapter):
        for action in ("notify_changed", "notify", "changed", "configure_live"):
            assert send("trades", action, state=state)[0] == 422, action
    assert adapter.get_streaming_stack()["source_adapter"].read_coherent_revision("trades") == before


def test_notify_changed_reads_the_open_views_again(adapter):
    broker = adapter.get_streaming_stack()["broker"]
    sub, snapshot = broker.subscribe(spec=view(), viewport=ViewportWindow(0, 50))
    assert snapshot["grandTotal"]["pnl_sum"] == 10.0
    adapter.controller.con.raw_sql("UPDATE trades SET pnl = 100 WHERE id = 1")
    assert broker.poll_updates(sub.subscription_id)["type"] == "HEARTBEAT", "nobody said that the table changed"
    adapter.notify_changed("trades")
    caught_up(sub.live_query)
    assert broker.poll_updates(sub.subscription_id)["grandTotalPatch"]["pnl_sum"]["value"] == 109.0


def test_an_access_rule_that_needs_sql_is_not_described(adapter):
    adapter.controller.con.raw_sql("CREATE TABLE secrets AS SELECT TIMESTAMPTZ '2026-01-01' AS seen_by, 1.0 AS pnl")

    class Grant:
        table, scope_fingerprint = "secrets", "one"
        field_values = {"seen_by": ("2026-01-01T00:00:00+00:00",)}

    spec = PivotSpec(table="secrets", measures=[Measure("pnl", "sum", "pnl_sum")])
    explained = adapter.explain_live("secrets", spec, row_scope=Grant())
    assert codes(explained) == ["access_rule_needs_sql"] and explained["to_become_exact"] == []
    assert "seen_by" not in str(explained)
    own = adapter.get_streaming_stack()["coordinator"].explain(spec, row_scope=Grant())
    assert codes(own) == ["server"], "a viewer is not told about the rule at all"


def test_the_engine_and_the_explanation_agree(adapter):
    """One function decides. What it says about the filter is what the engine does with the next change."""
    coordinator = adapter.get_streaming_stack()["coordinator"]
    for spec in (view(), view(filters=[{"field": "clock", "op": "is_not_null"}])):
        live = coordinator.acquire_live_query(spec)
        batch = adapter.push_stream_changes("trades", [{"id": 1, "pnl": 5.0}], mode="update", key_fields=["id"])
        used = live.apply_batch(batch).strategy_used
        exact = adapter.explain_live("trades", spec)["mode"] == "exact_incremental"
        assert exact == (used == "tier_a_incremental")
