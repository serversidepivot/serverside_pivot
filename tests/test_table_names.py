"""One table under several names: its settings, its changes, its cached results and its baselines."""

from __future__ import annotations

import gc
import logging
import os
import uuid

import ibis
import pyarrow as pa
import pytest

from pivot_engine import create_tanstack_adapter
from pivot_engine.backends.table_catalog import DatasetNotRegisteredError
from pivot_engine.diff.baseline_comparison_service import BaselineComparisonService
from pivot_engine.streaming.subscription_broker import ViewportWindow
from pivot_engine.streaming.versioned_source_adapter import SourceMutationError
from pivot_engine.types.pivot_spec import Measure, PivotSpec

from .live_support import caught_up

SPELLINGS = ("trades", "TRADES", "main.trades")
spelled = pytest.mark.parametrize("name", SPELLINGS)
seen_as = pytest.mark.parametrize("seen", SPELLINGS)


@pytest.fixture
def adapter():
    made = create_tanstack_adapter(f":memory:{uuid.uuid4().hex}")
    made.controller.load_data_from_arrow(
        "trades", pa.table({"id": [1, 2, 3], "desk": ["A", "B", "C"], "pnl": [1.0, 2.0, 4.0]}))
    yield made
    made.controller.close()


def by_desk(table):
    return PivotSpec(table=table, rows=["desk"], measures=[Measure("pnl", "sum", "pnl_sum")])


class Screen:
    """What an open live pivot shows."""

    def __init__(self, adapter, table, **more):
        self.broker = adapter.get_streaming_stack()["broker"]
        subscription, frame = self.broker.subscribe(spec=by_desk(table), viewport=ViewportWindow(0, 50), **more)
        self.id, self.total = subscription.subscription_id, frame["grandTotal"]["pnl_sum"]

    def poll(self):
        caught_up(self.broker.get_subscription(self.id).live_query)
        frame = self.broker.poll_updates(self.id)
        if frame["type"] == "SNAPSHOT":
            self.total = frame["grandTotal"]["pnl_sum"]
        elif frame.get("grandTotalPatch"):
            self.total = frame["grandTotalPatch"]["pnl_sum"]["value"]
        return self.total


def sql(adapter, statement):
    """A statement of the application, which the engine does not see."""
    adapter.controller.con.con.cursor().execute(statement)


def ask(adapter, table):
    result = adapter.controller.run_pivot(by_desk(table).to_dict(), return_format="dict")
    return {row[0]: row[1] for row in result["rows"]}


def push(adapter, table, pnl, key=1):
    return adapter.push_stream_changes(table, [{"id": key, "pnl": pnl}], mode="update", key_fields=["id"])


# --------------------------------------------------------------------- live views


@spelled
@seen_as
def test_a_change_reaches_the_views_of_every_name(adapter, name, seen):
    screen = Screen(adapter, seen)
    push(adapter, name, 10.0)
    assert screen.poll() == 16.0
    sql(adapter, "UPDATE trades SET pnl = 100 WHERE id = 1")
    adapter.notify_changed(name)
    assert screen.poll() == 106.0


@spelled
@seen_as
def test_the_settings_of_a_table_hold_for_every_name(adapter, name, seen):
    assert adapter.explain_live(seen, by_desk(seen))["configured"] is False
    adapter.configure_live(name, mode="refresh", refresh_interval=2)
    explained = adapter.explain_live(seen, by_desk(seen))
    assert (explained["requested_mode"], explained["configured"]) == ("refresh", True)
    adapter.configure_live(seen, refresh_interval=3)  # the last call counts
    assert adapter.explain_live(name, by_desk(name))["refresh_interval_ms"] == 3000


def test_pushes_under_several_names_are_one_history(adapter):
    screen, source = Screen(adapter, "trades"), adapter.get_streaming_stack()["source_adapter"]
    revisions = [push(adapter, name, 10.0 * (key + 1), key + 1).source_revision for key, name in enumerate(SPELLINGS)]
    assert revisions == [revisions[0], revisions[0] + 1, revisions[0] + 2]
    assert {source.read_coherent_revision(name)[0] for name in SPELLINGS} == {revisions[-1]}
    assert screen.poll() == 60.0


def test_a_name_that_finds_nothing_is_an_error(adapter):
    adapter.notify_changed("trades")  # nobody watches it
    for name in ("trade", "other.trades", ""):
        with pytest.raises(DatasetNotRegisteredError):
            adapter.notify_changed(name)


@pytest.mark.parametrize("created_by", ["the engine", "the application"])
def test_a_table_may_be_configured_before_it_exists(adapter, caplog, created_by):
    with caplog.at_level(logging.WARNING):
        adapter.configure_live("main.LATER", mode="refresh")
    assert "There is no table 'main.LATER' yet" in caplog.text
    rows = pa.table({"desk": ["A"], "pnl": [1.0]})
    if created_by == "the engine":
        adapter.controller.load_data_from_arrow("later", rows)
    else:
        sql(adapter, "CREATE TABLE later AS SELECT 'A' AS desk, 1.0 AS pnl")
    explained = adapter.explain_live("later", by_desk("later"))
    assert (explained["requested_mode"], explained["configured"]) == ("refresh", True)


# --------------------------------------------------------------------- queries, views and other names


def test_a_table_registered_under_another_name_is_that_table(adapter):
    adapter.controller.register_ibis_table("deals", adapter.controller.con.table("trades"))
    adapter.configure_live("trades", mode="exact")
    explained = adapter.explain_live("deals", by_desk("deals"))
    assert (explained["mode"], explained["requested_mode"]) == ("exact_incremental", "exact")
    deals, trades = Screen(adapter, "deals"), Screen(adapter, "trades")
    push(adapter, "deals", 10.0)
    assert (deals.poll(), trades.poll()) == (16.0, 16.0)
    push(adapter, "trades", 20.0)
    assert (deals.poll(), trades.poll()) == (26.0, 26.0)


@pytest.fixture
def readers(adapter):
    """Names under which other datasets show the rows of ``trades`` with a pnl of 2 or more."""
    con = adapter.controller.con
    large = con.table("trades").filter(ibis._.pnl >= 2)
    adapter.controller.register_ibis_table("a query", large)
    adapter.controller.register_ibis_table("some SQL", con.sql("WITH t AS (SELECT * FROM trades) SELECT * FROM t WHERE pnl >= 2"))
    sql(adapter, "CREATE VIEW a_view AS SELECT * FROM trades WHERE pnl >= 2")
    sql(adapter, "CREATE VIEW a_view_of_a_view AS SELECT * FROM a_view")
    sql(adapter, "CREATE MACRO large(least) AS TABLE SELECT * FROM trades WHERE pnl >= least")
    sql(adapter, "CREATE VIEW by_macro AS SELECT * FROM large(2)")
    return ["a query", "some SQL", "a_view", "a_view_of_a_view", "by_macro"]


def test_what_shows_the_rows_of_a_table_changes_with_it(adapter, readers):
    screens = [Screen(adapter, name) for name in readers]
    assert [screen.total for screen in screens] == [6.0] * len(readers)
    push(adapter, "TRADES", 10.0)
    assert [screen.poll() for screen in screens] == [16.0] * len(readers)
    sql(adapter, "UPDATE trades SET pnl = 100 WHERE id = 1")
    adapter.notify_changed("main.trades")
    assert [screen.poll() for screen in screens] == [106.0] * len(readers)


def test_a_change_of_another_table_reads_nothing_again(adapter, readers, monkeypatch):
    adapter.controller.load_data_from_arrow("quotes", pa.table({"id": [1], "desk": ["A"], "pnl": [1.0]}))
    known = [Screen(adapter, name) for name in ("trades", "a query", "some SQL", "a_view_of_a_view")]
    monkeypatch.setattr(BaselineComparisonService, "aggregate_relation_hierarchy", None)  # to read a view fails now
    push(adapter, "quotes", 5.0)
    adapter.notify_changed("quotes")
    assert [screen.poll() for screen in known] == [7.0, 6.0, 6.0, 6.0]


def test_a_query_registered_under_the_name_of_its_table(adapter):
    """Its views show the rows of the query. A push goes to the table, and the views are read again."""
    adapter.controller.register_ibis_table("trades", adapter.controller.con.table("trades").filter(ibis._.pnl >= 2))
    screen, table = Screen(adapter, "trades"), Screen(adapter, "main.trades")
    assert (screen.total, table.total) == (6.0, 7.0)
    assert adapter.explain_live("trades", by_desk("trades"))["mode"] == "consistent_refresh"
    push(adapter, "trades", 1.5)
    assert (screen.poll(), table.poll()) == (6.0, 7.5)
    push(adapter, "trades", 3.0)
    assert (screen.poll(), table.poll()) == (9.0, 9.0)


def test_a_table_of_an_attached_database_is_written_there(adapter):
    adapter.controller.con.raw_sql("ATTACH ':memory:' AS elsewhere; CREATE TABLE elsewhere.main.trades AS SELECT * FROM trades")
    screens = Screen(adapter, "elsewhere.trades"), Screen(adapter, "trades")
    push(adapter, "elsewhere.trades", 10.0)
    assert [screen.poll() for screen in screens] == [16.0, 7.0]
    assert ask(adapter, "elsewhere.trades") == {"A": 10.0, "B": 2.0, "C": 4.0}
    assert ask(adapter, "trades") == {"A": 1.0, "B": 2.0, "C": 4.0}


@pytest.mark.parametrize("name", ["positive", "a_view", "temporary"])
def test_only_a_table_of_the_database_is_written(adapter, name):
    con = adapter.controller.con
    con.raw_sql("CREATE VIEW a_view AS SELECT * FROM trades; CREATE TEMP TABLE temporary AS SELECT * FROM trades")
    adapter.controller.register_ibis_table("positive", con.table("trades").filter(ibis._.pnl > 0))
    with pytest.raises(SourceMutationError):
        push(adapter, name, 10.0)
    assert ask(adapter, "trades") == {"A": 1.0, "B": 2.0, "C": 4.0}


def test_the_table_of_another_connection_is_not_followed(adapter):
    """A push reaches the engine's own database only."""
    other = ibis.duckdb.connect()
    other.create_table("deals", pa.table({"id": [1], "desk": ["A"], "pnl": [1.0]}))
    own = adapter.controller.con
    adapter.controller.register_ibis_table("deals", other.table("deals"))
    adapter.controller.register_ibis_table("trades", own.table("trades"))  # the engine's connection is this one again
    explained = adapter.explain_live("deals", by_desk("deals"))
    assert "not_a_table" in [reason["code"] for reason in explained["reasons"]]


def test_the_tables_of_two_connections_are_served(adapter):
    other = ibis.duckdb.connect()
    other.create_table("deals", pa.table({"id": [1], "desk": ["A"], "pnl": [8.0]}))
    own = adapter.controller.con
    for _ in range(2):
        adapter.controller.register_ibis_table("deals", other.table("deals"))
        gc.collect()  # what the engine does not need any more is gone, and closes nothing that is still in use
        adapter.controller.register_ibis_table("trades", own.table("trades"))
        gc.collect()
        assert ask(adapter, "deals") == {"A": 8.0}
        assert ask(adapter, "trades") == {"A": 1.0, "B": 2.0, "C": 4.0}
    assert Screen(adapter, "deals").total == 8.0 and Screen(adapter, "trades").total == 7.0


# --------------------------------------------------------------------- results kept in memory


@pytest.mark.parametrize("write", ["a push", "a notification", "a load"])
def test_no_name_keeps_an_old_result(adapter, readers, write):
    names = [*SPELLINGS, *readers]
    before = {name: ask(adapter, name) for name in names}
    if write == "a push":
        push(adapter, "trades", 10.0)
    elif write == "a notification":
        sql(adapter, "UPDATE trades SET pnl = 10 WHERE id = 1")
        adapter.notify_changed("TRADES")
    else:
        adapter.controller.load_data_from_arrow(
            "trades", pa.table({"id": [1, 2, 3], "desk": ["A", "B", "C"], "pnl": [10.0, 2.0, 4.0]}))
    assert [name for name in names if ask(adapter, name) != {"A": 10.0, "B": 2.0, "C": 4.0}] == []
    assert all(before[name].get("A") != 10.0 for name in names)


# --------------------------------------------------------------------- baselines


def test_a_baseline_holds_what_the_view_shows(adapter):
    adapter.controller.register_ibis_table("trades", adapter.controller.con.table("trades").filter(ibis._.pnl >= 2))
    baseline = adapter.capture_baseline("trades", label="close")
    assert baseline.row_count == 2
    push(adapter, "trades", 1.5, key=2)
    frame = adapter.get_streaming_stack()["broker"].subscribe(
        spec=by_desk("trades"), viewport=ViewportWindow(0, 50), baseline_id=baseline.snapshot_id)[1]
    assert {row["desk"] for row in frame["rows"]} == {"B", "C"}, "B left the view, A was never in it"


def test_a_baseline_is_found_under_every_name(adapter):
    kept = adapter.capture_baseline("trades", label="close").snapshot_id
    provider = adapter.get_streaming_stack()["snapshot_provider"]
    for name in SPELLINGS:
        assert [found.snapshot_id for found in provider.list_snapshots(name)] == [kept]
        assert provider.get_descriptor(kept, table=name).snapshot_id == kept


# --------------------------------------------------------------------- other databases


def test_a_sqlite_table_has_one_identity():
    adapter = create_tanstack_adapter(f":memory:{uuid.uuid4().hex}")
    con = ibis.sqlite.connect()
    con.create_table("trades", pa.table({"id": [1]}))
    adapter.controller.register_ibis_table("deals", con.table("trades"))
    catalog = adapter.controller.catalog
    assert catalog.identify("deals") == catalog.identify("trades") == catalog.identify("TRADES")
    adapter.controller.close()


@pytest.mark.skipif(not os.environ.get("PIVOT_TEST_POSTGRES_URI"), reason="needs PIVOT_TEST_POSTGRES_URI")
def test_postgresql_names():
    pytest.importorskip("psycopg")
    adapter = create_tanstack_adapter(os.environ["PIVOT_TEST_POSTGRES_URI"])
    name, catalog = f"names_{uuid.uuid4().hex}", adapter.controller.catalog
    con = adapter.controller.con
    con.raw_sql(f'CREATE TABLE {name} (id int); CREATE TABLE "{name.upper()}" (id int)')
    try:
        assert catalog.identify(name) == catalog.identify(f"public.{name}")
        assert catalog.identify(name).name == name
        assert catalog.identify(name.upper()) != catalog.identify(name), "a quoted name keeps its letter case"
    finally:
        con.raw_sql(f'DROP TABLE {name}; DROP TABLE "{name.upper()}"')
        adapter.controller.close()
