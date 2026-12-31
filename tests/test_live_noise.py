"""Two reads of the same doubles can add up to sums that differ in their last digits: a live view shows one figure for the
same values, and every change of them, however small."""

from __future__ import annotations

import os
import uuid

import ibis
import pytest

from pivot_engine import create_tanstack_adapter
from pivot_engine.core import connection
from pivot_engine.runtime.subscription_service import (
    build_pivot_spec_from_subscription_state,
    build_viewport_window_from_payload,
)

from .live_support import caught_up, settled

ALL = ("sum", "avg", "count", "min", "max", "median", "stddev", "variance")
READS = int(os.environ.get("PIVOT_TEST_NOISE_READS", "10"))


@pytest.fixture
def adapter():
    instance = create_tanstack_adapter(f":memory:{uuid.uuid4().hex}")
    stack = instance.get_streaming_stack()
    yield instance
    stack["broker"].close()
    stack["coordinator"].close()
    stack["snapshot_provider"].close()
    instance.controller.close()


class Numbers:
    """A table of doubles, and one live view of it."""

    def __init__(self, adapter, select: str, measures) -> None:
        self.adapter = adapter
        self.con = self.adapter.controller.backend.con.con
        self.con.execute(f"CREATE TABLE numbers AS {select}")
        self.broker = self.adapter.get_streaming_stack()["broker"]
        state = {"rowFields": ["desk"], "colFields": [], "filters": {}, "sorting": [], "expanded": {},
                 "valConfigs": [{"field": "pnl", "agg": agg} for agg in measures]
                 + [{"field": "pnl", "agg": "weighted_avg", "weightField": "size", "alias": "weighted"},
                    {"field": "pnl", "agg": "sum", "windowFn": "percent_of_grand_total", "alias": "share"}]}
        self.view, _ = self.broker.subscribe(
            spec=build_pivot_spec_from_subscription_state("numbers", state),
            viewport=build_viewport_window_from_payload({"startRow": 0, "endRow": 50}, state))
        self.settle()

    def settle(self) -> None:
        self.poll()
        settled(self.view.live_query)
        self.poll()

    def poll(self) -> dict:
        caught_up(self.view.live_query)
        return self.broker.poll_updates(self.view.subscription_id, ack_seq=self.view.event_seq)

    def shown(self) -> dict:
        return {row["desk"]: row for row in self.view.last_emitted_rows}


MIXED = """SELECT range AS id, chr(65 + (range % 4)::INT) AS desk, 1.0 + range % 7 AS size,
                  (hash(range) % 2000000)::BIGINT / 997.0 - 1003.0 AS pnl FROM range(5000000)"""


def test_an_unchanged_table_changes_nothing_on_the_screen(adapter):
    """5 million doubles of both signs, added up by several threads, again and again."""
    numbers = Numbers(adapter, MIXED, ("sum", "avg", "count", "min", "max"))
    sums = {numbers.con.cursor().execute("SELECT sum(pnl) FROM numbers").fetchone() for _ in range(READS)}
    if len(sums) == 1:
        pytest.skip("this machine adds the numbers up in one order")
    before, changed = numbers.shown(), numbers.view.live_query.changed_revision
    for _ in range(READS):
        numbers.adapter.notify_changed("numbers")
        frame = numbers.poll()
        assert frame["type"] == "HEARTBEAT", frame.get("cellPatches") or frame.get("grandTotalPatch")
    assert numbers.view.live_query.last_applied_revision >= READS, "it was read again each time"
    assert (numbers.shown(), numbers.view.live_query.changed_revision) == (before, changed)


def test_the_measures_that_the_database_computes_do_not_flash_either(adapter):
    numbers = Numbers(adapter, MIXED.replace("5000000", "1000000"), ALL)
    before = numbers.shown()
    for _ in range(10):
        numbers.adapter.notify_changed("numbers")
        numbers.settle()
        assert numbers.shown() == before


def test_a_copy_of_the_same_rows_has_no_differences(adapter):
    numbers = Numbers(adapter, MIXED.replace("5000000", "1000000"), ALL)
    snapshot = adapter.get_streaming_stack()["snapshot_provider"].capture_snapshot("numbers")
    frame = numbers.broker.modify_viewport(
        numbers.view.subscription_id, numbers.view.viewport, baseline_id=snapshot.snapshot_id, update_baseline=True)
    for row in [*frame["rows"], frame["grandTotal"]]:
        assert row["_diffStatus"] == "unchanged", row["_delta"]
        assert all(delta in (0, None) for delta in row["_delta"].values())
    adapter.push_stream_changes("numbers", [{"id": key, "size": 50} for key in range(4)], mode="update", key_fields=["id"])
    numbers.settle()
    for row in [*numbers.view.last_emitted_rows, numbers.view.last_emitted_grand_total]:
        assert row["_delta"]["weighted"], "the weights are others"
        assert all(row["_delta"][f"pnl_{agg}"] in (0, None) for agg in ALL), row["_delta"]


def test_what_tells_the_same_doubles_costs_little(adapter, monkeypatch):
    """It is the hash of DuckDB as it is, and not one that is written down digit by digit."""
    statements, run = [], connection._run

    def noted(backend, expr, method):
        statements.append(ibis.to_sql(expr, dialect="duckdb"))
        return run(backend, expr, method)

    monkeypatch.setattr(connection, "_run", noted)
    Numbers(adapter, "SELECT 'A' AS desk, 1.0 AS size, range / 7.0 AS pnl FROM range(10)", ("sum", "stddev"))
    hashing = [sql for sql in statements if "HASH(" in sql]
    assert hashing and not [sql for sql in hashing if "BIT" in sql]


@pytest.mark.parametrize("value", ["0.0", "NULL", "-0.0", "5.0"])
def test_one_value_more_changes_what_depends_on_their_number(adapter, value):
    """Zero adds nothing to a sum. It is a value all the same."""
    numbers = Numbers(adapter, "SELECT i AS id, 'A' AS desk, 1.0 AS size, (i * 3 + 1)::DOUBLE AS pnl FROM range(4) t(i)", ALL)
    numbers.con.cursor().execute(f"INSERT INTO numbers VALUES (9, 'A', 1.0, {value})")
    numbers.adapter.notify_changed("numbers")
    numbers.settle()
    names = [f"pnl_{agg}" for agg in ALL]
    calls = ", ".join(f"{agg.replace('stddev', 'stddev_samp').replace('variance', 'var_samp')}(pnl)" for agg in ALL)
    expected = numbers.con.cursor().execute(f"SELECT {calls} FROM numbers").fetchone()
    assert [numbers.shown()["A"][name] for name in names] == pytest.approx(list(expected))


@pytest.mark.parametrize("agg", ["sum", "avg", "stddev", "variance"])
def test_a_small_change_of_a_large_figure_arrives(adapter, agg):
    """One cent in a trillion, by a push that is counted in memory and by a write that is read again."""
    numbers = Numbers(adapter, "SELECT i AS id, 'A' AS desk, 1.0 AS size, 1e12 / 4 + i AS pnl FROM range(4) t(i)", (agg,))
    column = f"pnl_{agg}"
    select = f"SELECT {agg.replace('stddev', 'stddev_samp').replace('variance', 'var_samp')}(pnl) FROM numbers"
    first = numbers.shown()["A"][column]
    numbers.adapter.push_stream_changes("numbers", [{"id": 0, "pnl": 1e12 / 4 + 0.01}], mode="update", key_fields=["id"])
    numbers.settle()
    second = numbers.shown()["A"][column]
    assert second != first
    assert second == pytest.approx(numbers.con.cursor().execute(select).fetchone()[0], rel=1e-15)
    numbers.con.cursor().execute("UPDATE numbers SET pnl = pnl + 0.01 WHERE id = 1")
    numbers.adapter.notify_changed("numbers")
    numbers.settle()
    third = numbers.shown()["A"][column]
    assert third != second
    assert third == pytest.approx(numbers.con.cursor().execute(select).fetchone()[0], rel=1e-15)
