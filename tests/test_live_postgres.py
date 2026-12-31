"""Exact live views on PostgreSQL: the server tells every committed change of a table that is set up for that.

Each test has a database of its own on the server of ``PIVOT_TEST_POSTGRES_URI``, which needs ``wal_level = logical``.
If several run at the same time, it needs more than the usual 10 for ``max_replication_slots`` and ``max_wal_senders``.
"""

from __future__ import annotations

import json
import os
from pathlib import Path
import subprocess
import sys
import threading
import time
from urllib.parse import urlsplit

import ibis
import pytest

pytest.importorskip("psycopg")

from pivot_engine.core import postgres as core_postgres  # noqa: E402
from pivot_engine.live import postgres, replication, view as live_view  # noqa: E402
from pivot_engine.live.eligibility import ExactLiveUnavailable  # noqa: E402
from pivot_engine.types.pivot_spec import Measure, PivotSpec  # noqa: E402

from .live_support import Published, Watcher, around_next_read, until  # noqa: E402

EXACT, REFRESH = "exact_incremental", "consistent_refresh"


@pytest.fixture
def db():
    database = Published()
    yield database
    database.close()


@pytest.fixture
def writers(db):
    """Starts threads that write until the test is over, each on its own connection. What fails there fails here."""
    threads, stopped, failures = [], threading.Event(), []

    def start(write, uri: str = "") -> threading.Event:
        def run() -> None:
            try:
                with db.connect(uri) as sql:
                    while not (stopped.is_set() or own.is_set()):
                        write(sql)
            except Exception as exc:  # noqa: BLE001 - told below
                failures.append(exc)

        own = threading.Event()
        threads.append(threading.Thread(target=run, daemon=True))
        threads[-1].start()
        return own

    yield start
    stopped.set()
    for thread in threads:
        thread.join(20)
    assert not failures, failures


def feed_of(watcher) -> postgres.PostgresTable:
    return watcher.query._follower.log.feed


# --------------------------------------------------------------------- when a view is exact


def test_a_view_is_exact_once_what_is_missing_is_added(db):
    """Every command that explain_live() gives can be run as it is."""
    db.sql.execute("CREATE TABLE trades (id integer, desk text, pnl integer)")
    db.add("trades", 3)
    adapter = db.adapter(trades={})
    watcher = Watcher(adapter, "trades")
    assert watcher.frame["mode"] == REFRESH and watcher.reasons == ["replica_identity", "publication"]
    assert db.slots() == 0

    told = adapter.explain_live("trades", watcher.spec)
    assert [reason["code"] for reason in told["reasons"]] == watcher.reasons and not told["incremental_eligible"]
    for command in told["to_become_exact"]:
        db.sql.execute(command)
    watcher.until_exact(3)
    db.add("trades", 5)
    db.sql.execute("DELETE FROM trades WHERE id = 8")
    watcher.until_exact(7)
    assert db.slots() == 1

    told = adapter.explain_live("trades", watcher.spec)
    assert told["mode"] == EXACT and told["incremental_eligible"] and not told["reasons"]
    watcher.leave()
    until(lambda: db.slots() == 0)


def test_the_explanation_of_a_view_that_nobody_opened_is_what_it_becomes(db):
    db.make("trades")
    adapter = db.adapter(trades={})
    spec = PivotSpec(table="trades", rows=["desk"], measures=[Measure("pnl", "sum", "sum")])
    told = adapter.explain_live("trades", spec)
    assert told["mode"] == EXACT and not told["reasons"]
    assert any('"pivot_live"' in note and "replication slot" in note for note in told["notes"])
    assert db.slots() == 0  # nothing is opened to tell that


def test_only_a_view_that_is_read_again_can_miss_a_change_for_a_moment(db):
    db.make("trades")
    adapter = db.adapter(trades={})
    spec = PivotSpec(table="trades", rows=["desk"], measures=[Measure("pnl", "sum", "sum")])

    def unseen(mode):
        adapter.configure_live("trades", mode=mode, refresh_interval=3)
        told = adapter.explain_live("trades", spec)
        return told["mode"], [note for note in told["notes"] if "unseen" in note]

    assert unseen("auto") == (EXACT, [])
    mode, (note,) = unseen("refresh")
    assert mode == REFRESH and "asked every 3 s" in note and "stays unseen until then" in note


def _rights(db, right: str) -> str:
    """The address of the database for a role that may read its tables, and has this ``right``."""
    role = f"{db.name}_role"
    db.sql.execute(f"CREATE ROLE {role} LOGIN PASSWORD 'pivot' {right}")
    db.sql.execute(f"GRANT SELECT, INSERT ON ALL TABLES IN SCHEMA public TO {role}")
    host = urlsplit(db.uri).netloc.rpartition("@")[2]
    return urlsplit(db.uri)._replace(netloc=f"{role}:pivot@{host}").geturl()


def _drop_role(db) -> None:
    db.sql.execute(f"DROP OWNED BY {db.name}_role")
    db.sql.execute(f"DROP ROLE {db.name}_role")


@pytest.mark.parametrize("change, code", [
    ("ALTER TABLE trades REPLICA IDENTITY DEFAULT", "replica_identity"),
    ("DROP PUBLICATION pivot_live", "publication"),
    ("ALTER PUBLICATION pivot_live DROP TABLE trades", "publication"),
    ("ALTER PUBLICATION pivot_live SET (publish = 'insert, update, delete')", "publication"),
    ("ALTER TABLE trades ENABLE ROW LEVEL SECURITY", "row_security"),
    ("CREATE TABLE child () INHERITS (trades)", "has_children"),
])
def test_an_exact_view_is_refreshed_as_soon_as_a_condition_is_missing(db, change, code):
    db.make("trades")
    db.add("trades", 3)
    adapter = db.adapter(trades={})
    watcher = Watcher(adapter, "trades").until_exact(3)

    db.sql.execute(change)
    watcher.until(lambda self: self.frame["mode"] == REFRESH)
    assert watcher.reasons == [code]
    db.add("trades")
    watcher.until(lambda self: self.count == 4)
    until(lambda: db.slots() == 0)

    commands = adapter.explain_live("trades", watcher.spec)["to_become_exact"]
    if code in ("replica_identity", "publication"):
        for command in commands:
            db.sql.execute(command)
        watcher.until_exact(4)
        db.add("trades")
        watcher.until_exact(5)
    else:
        assert len(commands) == 1


@pytest.mark.parametrize("make, code", [
    ("CREATE VIEW trades AS SELECT 1 AS id, 'A'::text AS desk, 1 AS pnl", "not_a_table"),
    ("CREATE MATERIALIZED VIEW trades AS SELECT 1 AS id, 'A'::text AS desk, 1 AS pnl", "not_a_table"),
    ("CREATE UNLOGGED TABLE trades (id integer, desk text, pnl integer); INSERT INTO trades VALUES (1, 'A', 1)",
     "not_a_table"),
    ("CREATE TABLE trades (id integer, desk text, pnl integer) PARTITION BY LIST (desk); "
     "CREATE TABLE part PARTITION OF trades DEFAULT; INSERT INTO trades VALUES (1, 'A', 1)", "has_children"),
], ids=["view", "materialized view", "unlogged table", "partitioned table"])
def test_what_has_no_change_stream_is_refreshed(db, make, code):
    db.sql.execute(make)
    adapter = db.adapter(trades={})
    watcher = Watcher(adapter, "trades")
    assert watcher.frame["mode"] == REFRESH and watcher.reasons[0] == code and watcher.count == 1
    adapter.configure_live("trades", mode="exact")
    with pytest.raises(ExactLiveUnavailable) as refused:
        Watcher(adapter, "trades")
    assert code in [reason.code for reason in refused.value.reasons]


def test_a_partition_is_exact_by_itself(db):
    db.sql.execute("CREATE TABLE every_trade (id integer, desk text, pnl integer) PARTITION BY LIST (desk)")
    db.sql.execute("CREATE TABLE trades PARTITION OF every_trade FOR VALUES IN ('A')")
    db.sql.execute("ALTER TABLE trades REPLICA IDENTITY FULL")
    db.sql.execute("CREATE PUBLICATION pivot_live FOR TABLE every_trade WITH (publish_via_partition_root)")
    adapter = db.adapter(trades={})
    watcher = Watcher(adapter, "trades")
    assert watcher.reasons == ["publication"]  # that one tells its changes as those of the whole table
    for command in adapter.explain_live("trades", watcher.spec)["to_become_exact"]:
        db.sql.execute(command)
    db.add("every_trade", 2)
    watcher.until_exact(2)


def test_only_some_rows_or_columns_of_a_table_are_not_enough(db):
    if db.server.info.server_version < 150000:
        pytest.skip("a publication has whole tables before PostgreSQL 15")
    db.make("trades", publication="")
    adapter = db.adapter(trades={})
    watcher = Watcher(adapter, "trades")

    def command():
        return "".join(adapter.explain_live("trades", watcher.spec)["to_become_exact"])

    for part in "(id, desk, pnl)", "WHERE (id > 0)":
        db.sql.execute(f"CREATE PUBLICATION pivot_live FOR TABLE trades {part}")
        watcher.until(lambda self: "pivot_live_trades" in command())  # there is one of the first name now
        assert watcher.reasons == ["publication"]
        db.sql.execute(command())
        watcher.until(lambda self: self.is_exact)
        db.sql.execute("DROP PUBLICATION pivot_live; DROP PUBLICATION pivot_live_trades")
        watcher.until(lambda self: self.reasons == ["publication"])
    db.sql.execute("CREATE PUBLICATION everything FOR TABLES IN SCHEMA public")
    db.add("trades", 2)
    watcher.until_exact(2)
    db.sql.execute("DROP PUBLICATION everything; CREATE PUBLICATION everything FOR ALL TABLES")
    db.add("trades")
    watcher.until_exact(3)


def test_a_role_without_the_right_to_replicate_is_refreshed(db):
    db.make("trades")
    db.add("trades", 2)
    address = _rights(db, "NOREPLICATION")
    try:
        adapter = db.adapter(address, trades={})
        watcher = Watcher(adapter, "trades")
        assert watcher.frame["mode"] == REFRESH and watcher.reasons == ["replication_right"]
        adapter.configure_live("trades", mode="exact")
        with pytest.raises(ExactLiveUnavailable, match="may not open a change stream"):
            Watcher(adapter, "trades")
        command, = adapter.explain_live("trades", watcher.spec)["to_become_exact"]
        db.sql.execute(command)
        adapter.configure_live("trades", refresh_interval=0.2, max_staleness=5)
        watcher.until_exact(2)
        adapter.controller.close()
        until(lambda: not db.slots())
    finally:
        _drop_role(db)


def test_a_stream_needs_a_session_like_a_new_one(db):
    db.make("trades")
    db.add("trades", 2)
    adapter = db.adapter(trades={})
    adapter.controller.con.raw_sql("SET work_mem = '8MB'").close()
    watcher = Watcher(adapter, "trades")
    assert watcher.frame["mode"] == REFRESH and watcher.reasons == ["session_changed"]


def test_a_stream_needs_a_connection_that_the_engine_opens(db):
    db.make("trades")
    db.add("trades", 2)
    supplied, given = db.adapter(":memory:"), ibis.connect(db.uri)
    supplied.controller.register_ibis_table("trades", given.table("trades"))
    watcher = Watcher(supplied, "trades")
    assert watcher.frame["mode"] == REFRESH and watcher.reasons == ["connection_supplied"]
    supplied.controller.close()
    given.disconnect()


@pytest.mark.parametrize("server, code", [
    ({"wal_level": "replica"}, "wal_level"), ({"standbys": "*"}, "every_standby_waits"),
    ({"standbys": "ANY 1 (a, b)"}, None), ({"replica": True}, "replica"), ({"sharded": True}, "sharded"),
    ({"may_replicate": False, "rds": True}, "replication_right"),
])
def test_a_server_that_cannot_tell_every_change_is_told_apart(db, server, code):
    db.make("trades")
    log = Watcher(db.adapter(trades={}), "trades").query._follower.log
    told = json.loads(log.feed.known.facts.told)
    facts = postgres._facts_of(json.dumps({**told, **server}), "trades", None)
    assert [gap.code for gap in facts.gaps] == [code] * (code is not None)
    if server.get("rds"):
        assert facts.gaps[0].remedy.startswith("GRANT rds_replication TO")


def test_settings_decide_whether_a_stream_is_opened(db):
    db.make("trades")
    db.add("trades", 2)
    adapter = db.adapter(trades={"mode": "refresh"})
    watcher = Watcher(adapter, "trades")
    median = Watcher(db.adapter(trades={}), "trades", Measure("pnl", "median", "median"))
    assert watcher.reasons == ["configured_refresh"]
    adapter.configure_live("trades", change_token=lambda: 1)
    watcher.until(lambda self: self.reasons == ["change_token"])
    adapter.configure_live("trades", mode="refresh")
    median.leave()
    until(lambda: not db.slots())
    db.add("trades")
    watcher.until(lambda self: self.count == 3)
    assert not db.slots()


# --------------------------------------------------------------------- mode="exact"


def test_a_view_that_has_to_be_exact_opens_once_it_is(db):
    db.make("trades")
    db.add("trades", 4)
    adapter = db.adapter(trades={"mode": "exact"})
    watcher = Watcher(adapter, "trades")
    assert watcher.frame["mode"] == "exact_incremental" and watcher.count == 4
    watcher.until_exact(4)
    db.add("trades")
    watcher.until_exact(5)


def test_a_view_that_has_to_be_exact_stops_while_nothing_tells_the_changes(db, monkeypatch):
    monkeypatch.setattr(postgres, "_KNOWN_FOR", 0.0)  # whoever opens a view looks at the table
    db.make("trades")
    db.add("trades", 4)
    adapter = db.adapter(trades={"mode": "exact"})
    watcher = Watcher(adapter, "trades")
    db.sql.execute("ALTER PUBLICATION pivot_live DROP TABLE trades")
    watcher.until(lambda self: self.frame["mode"] == "unavailable")
    assert watcher.reasons == ["publication"] and watcher.frame["freshness"]["state"] == "stopped"
    assert "cannot be kept exact" in watcher.frame["message"]
    db.add("trades")
    time.sleep(0.5)
    assert watcher.look().count == 4  # the state that it ended on
    with pytest.raises(ExactLiveUnavailable):
        Watcher(adapter, "trades")

    db.sql.execute("ALTER PUBLICATION pivot_live ADD TABLE trades")
    again = Watcher(adapter, "trades")
    assert again.frame["mode"] == "exact_incremental" and again.count == 5
    again.until_exact(5)


# --------------------------------------------------------------------- one stream for the tables of a publication


def test_the_tables_of_a_publication_share_one_stream(db):
    db.make("trades", "orders")
    db.make("fills", publication="others")
    db.add("trades", 2)
    adapter, second = db.adapter(trades={}, orders={}, fills={}), db.adapter(trades={})
    watchers = [Watcher(adapter, "trades"), Watcher(adapter, "orders"), Watcher(second, "trades"),
                Watcher(adapter, "trades", Measure("pnl", "max", "max"))]
    for watcher in watchers:
        watcher.until(lambda self: self.is_exact)
    assert db.slots() == 1
    fills = Watcher(adapter, "fills").until(lambda self: self.is_exact)
    assert db.slots() == 2
    fills.leave()
    until(lambda: db.slots() == 1)
    for watcher in watchers[:-1]:
        watcher.leave()
    db.add("trades")
    watchers[-1].until_exact(3)
    assert db.slots() == 1
    watchers[-1].leave()
    until(lambda: not db.slots())


def test_a_table_joins_a_stream_that_is_under_way(db, writers):
    """Transactions of both tables are open whenever the second one joins. None may be missing or counted twice: a
    Watcher checks that in everything that it is shown."""
    db.make("trades", "orders")
    adapter = db.adapter(trades={}, orders={})
    trades = Watcher(adapter, "trades")
    pause = {"A": 0.0, "B": 0.004, "C": 0.03}

    def write(desk):
        def one(sql) -> None:
            sql.execute("BEGIN")
            db.add("orders", desk=desk, sql=sql)
            if desk == "A":
                db.add("trades", sql=sql)
            time.sleep(pause[desk])
            sql.execute("COMMIT")
        return one

    for desk in pause:
        writers(write(desk))
    trades.until(lambda self: self.is_exact)
    for _ in range(8):
        orders = Watcher(adapter, "orders")
        orders.until(lambda self: self.is_exact)
        reached = orders.shown
        orders.until(lambda self: self.is_exact and all(
            self.shown[desk] >= reached.get(desk, 0) + more for desk, more in (("A", 20), ("B", 10), ("C", 3))))
        trades.look()
        feed = feed_of(orders)
        orders.leave()
        until(lambda: not feed.is_followed)
    assert db.slots() == 1
    trades.until(lambda self: self.is_exact and self.count > 100)


def test_a_slow_table_does_not_hold_back_the_others(db, writers, monkeypatch):
    """One whose definition may have changed is told nothing until somebody could look at it again."""
    monkeypatch.setattr(postgres, "_MOST_HELD", 40)
    db.make("trades", "orders")
    adapter = db.adapter(trades={}, orders={})
    trades, orders = Watcher(adapter, "trades").until(lambda self: self.is_exact), Watcher(adapter, "orders")
    orders.until(lambda self: self.is_exact)
    slow, answered, ask = feed_of(trades), threading.Event(), postgres.PostgresTable._ask

    def asked(self, backend):
        assert self is not slow or answered.wait(60)
        return ask(self, backend)

    monkeypatch.setattr(postgres.PostgresTable, "_ask", asked)
    db.sql.execute("ALTER TABLE trades ADD COLUMN note text")
    db.add("trades")
    trades.until(lambda self: not self.is_exact)
    kept = []
    for number in range(1, 101):
        db.add("trades")
        db.add("orders")
        orders.until_exact(number, seconds=5)
        kept.append(len(slow._held))
        trades.look()
        assert not trades.is_exact or trades.count == number + 1
    assert max(kept) == 40 and kept[-1] == 0
    answered.set()
    trades.until_exact(101)
    assert db.slots() == 1


# --------------------------------------------------------------------- a stream that is lost


def test_every_table_leaves_live_when_its_stream_is_lost_and_comes_back(db, writers):
    db.make("trades", "orders")
    adapter = db.adapter(trades={}, orders={})
    watchers = [Watcher(adapter, table).until(lambda self: self.is_exact) for table in ("trades", "orders")]
    committed, why = [], set()

    def write(sql) -> None:
        for table in "trades", "orders":
            db.add(table, sql=sql)
        committed.append(time.monotonic())
        time.sleep(0.01)

    stop = writers(write)
    for _ in range(3):
        lost = time.monotonic()
        assert db.end_streams() == 1
        for watcher in watchers:
            watcher.until(lambda self: not self.is_exact, seconds=5)
            why.update(watcher.reasons)
        for watcher in watchers:
            watcher.until(lambda self: self.is_exact)
            assert any(at > lost and state == "refreshed" for at, _, state, _ in watcher.frames)
        assert db.slots() == 1
    assert why & {"stream_lost", "stream_opening"}
    stop.set()
    time.sleep(0.1)
    for watcher in watchers:
        watcher.until_exact(len(committed))
        for at, _, state, count in watcher.frames:  # what is called live is not old
            assert state != "live" or count >= sum(moment < at - 2 for moment in committed), (at, count)


def test_a_database_that_is_away_leaves_the_last_state_with_its_age(db):
    db.make("trades")
    db.add("trades", 2)
    address = _rights(db, "REPLICATION")
    role = f"{db.name}_role"
    try:
        adapter = db.adapter(address, trades={"max_staleness": 1})
        watcher = Watcher(adapter, "trades").until_exact(2)
        db.sql.execute(f"ALTER ROLE {role} NOLOGIN")
        db.server.execute("SELECT pg_terminate_backend(pid) FROM pg_stat_activity WHERE usename = %s", (role,))
        until(lambda: db.server.execute(  # which takes the server a moment
            "SELECT count(*) FROM pg_stat_activity WHERE usename = %s", (role,)).fetchone() == (0,))
        db.add("trades")
        watcher.until(lambda self: self.frame["freshness"]["state"] == "late")
        assert watcher.count == 2 and watcher.frame["freshness"]["ageMs"] >= 1000 and not db.slots()
        db.sql.execute(f"ALTER ROLE {role} LOGIN")
        watcher.until_exact(3)
        db.add("trades")
        watcher.until_exact(4)
        adapter.controller.close()
        until(lambda: not db.slots())
    finally:
        _drop_role(db)


def test_a_view_is_exact_again_once_the_server_gives_the_engine_a_connection(db, monkeypatch):
    """Until then nothing tells which changes a read has. The view is refreshed, and says why."""
    db.make("trades")
    db.add("trades", 2)
    adapter = db.adapter(trades={})
    watcher = Watcher(adapter, "trades").until_exact(2)
    with monkeypatch.context() as patched:
        patched.setattr(core_postgres, "_another", lambda backend: 1 / 0)
        patched.setattr(core_postgres, "_REFUSED_SECONDS", 0.2)
        db.end_streams()
        db.server.execute("SELECT pg_terminate_backend(pid) FROM pg_stat_activity WHERE datname = %s AND pid <> %s",
                          (db.name, db.sql.info.backend_pid))
        watcher.until(lambda self: self.reasons == ["no_connection"])
        told = adapter.explain_live("trades", watcher.spec)
        assert (told["mode"], [reason["code"] for reason in told["reasons"]]) == (REFRESH, ["no_connection"])
        db.add("trades")
        watcher.until(lambda self: self.count == 3)
        assert watcher.frame["mode"] == REFRESH and db.slots() == 1
    watcher.until_exact(3)  # though nothing changes in the table
    assert adapter.explain_live("trades", watcher.spec)["mode"] == EXACT


def test_the_slot_goes_when_nobody_looks_any_more(db, monkeypatch):
    monkeypatch.setattr(live_view, "_WATCHED_SECONDS", 0.5)
    db.make("trades")
    db.add("trades", 2)
    watcher = Watcher(db.adapter(trades={}), "trades").until_exact(2)
    assert db.slots() == 1
    until(lambda: not db.slots())
    db.add("trades")
    watcher.look()
    assert not watcher.is_exact
    watcher.until_exact(3)
    assert db.slots() == 1


def test_the_slot_goes_with_the_process(db):
    db.make("trades")
    db.add("trades", 2)
    program = """
import sys, time
from tests.live_support import Watcher
from pivot_engine import create_tanstack_adapter
adapter = create_tanstack_adapter(sys.argv[1])
watcher = Watcher(adapter, "trades").until_exact(2)
print("exact", flush=True)
while True:
    watcher.look()
    time.sleep(0.01)
"""
    root = Path(__file__).resolve().parents[1]
    paths = os.pathsep.join([str(root), str(root / "serverside_pivot" / "pivot_engine")])
    with subprocess.Popen([sys.executable, "-c", program, db.uri], stdout=subprocess.PIPE, text=True, cwd=root,
                          env={**os.environ, "PYTHONPATH": paths}) as other:
        try:
            assert other.stdout.readline().strip() == "exact"
            here = Watcher(db.adapter(trades={}), "trades").until_exact(2)
            assert db.slots() == 2  # every process has its own
        finally:
            other.kill()
    until(lambda: db.slots() == 1)
    db.add("trades")
    here.until_exact(3)
    assert db.slots() == 1


def test_a_server_without_a_free_slot_is_asked_again_later(db, monkeypatch):
    """The server answers with the SQLSTATE of a setting that is too low."""
    db.make("trades")
    db.add("trades", 2)
    ask, full = replication._Server.ask, [True]

    def asked(self, sql, still_wanted):
        if full and "CREATE_REPLICATION_SLOT" in sql:
            sql = "ROLLBACK; DO $$ BEGIN RAISE EXCEPTION 'all slots are in use' USING ERRCODE = '53400'; END $$"
        return ask(self, sql, still_wanted)

    monkeypatch.setattr(replication._Server, "ask", asked)
    adapter = db.adapter(trades={})
    watcher = Watcher(adapter, "trades")
    watcher.until(lambda self: self.reasons == ["no_free_slot"])
    told = adapter.explain_live("trades", watcher.spec)
    assert [reason["code"] for reason in told["reasons"]] == ["no_free_slot"]
    assert "max_replication_slots" in told["to_become_exact"][0]
    db.add("trades")
    watcher.until(lambda self: self.count == 3)
    assert watcher.frame["mode"] == REFRESH
    adapter.configure_live("trades", mode="exact")
    with pytest.raises(ExactLiveUnavailable, match="no free replication slot"):
        Watcher(adapter, "trades")
    adapter.configure_live("trades", refresh_interval=0.2, max_staleness=5)
    full.clear()
    watcher.until_exact(3)


def test_a_view_is_refreshed_at_its_interval_while_there_is_no_stream_for_it(db, monkeypatch):
    """The next try for a stream can be far away."""
    refuse = "ROLLBACK; DO $$ BEGIN RAISE EXCEPTION 'all slots are in use' USING ERRCODE = '53400'; END $$"
    ask = replication._Server.ask
    monkeypatch.setattr(replication._Server, "ask", lambda self, sql, still_wanted: ask(
        self, refuse if "CREATE_REPLICATION_SLOT" in sql else sql, still_wanted))
    db.make("trades")
    db.add("trades", 2)
    watcher = Watcher(db.adapter(trades={}), "trades").until(lambda self: self.reasons == ["no_free_slot"])
    feed_of(watcher)._streams._publications["pivot_live"].pace.free += 1000
    for count in (3, 4, 5):
        db.add("trades")
        watcher.until(lambda self: self.count == count, seconds=3)


def _programs(monkeypatch, spare: int) -> None:
    """So many places have to stay free for other programs."""
    monkeypatch.setattr(replication, "SPARE", spare)


def test_a_stream_leaves_places_to_other_programs(db, monkeypatch):
    """One that nobody asked for. If the application asks for exact views, it takes the last place."""
    db.make("trades", "other")
    db.add("trades", 2)
    db.add("other", 2)
    _programs(monkeypatch, 1000)
    adapter = db.adapter(trades={}, other={})
    spec = PivotSpec(table="trades", rows=["desk"], measures=[Measure("pnl", "sum", "sum")])
    told = adapter.explain_live("trades", spec)  # before anybody opens it
    assert (told["mode"], [reason["code"] for reason in told["reasons"]]) == (REFRESH, ["no_spare_slot"])
    remedy, = told["to_become_exact"]
    assert remedy.startswith("Raise max_replication_slots and max_wal_senders,") and "mode='exact'" in remedy
    watcher = Watcher(adapter, "trades")
    assert watcher.reasons == ["no_spare_slot"]
    for count in (3, 4):
        db.add("trades")
        watcher.until(lambda self: self.count == count, seconds=3)
    assert watcher.frame["mode"] == REFRESH and db.slots() == 0 and not feed_of(watcher).is_followed

    adapter.configure_live("trades", mode="exact")
    assert adapter.explain_live("trades", spec)["mode"] == EXACT
    watcher.until_exact(4)
    beside = Watcher(adapter, "other").until_exact(2)  # it takes no place of its own
    assert db.slots() == 1
    adapter.configure_live("trades", refresh_interval=0.2, max_staleness=5)
    db.add("trades")
    watcher.until_exact(5)
    beside.leave()
    watcher.leave()
    until(lambda: db.slots() == 0)

    watcher = Watcher(adapter, "trades")
    assert watcher.reasons == ["no_spare_slot"]
    _programs(monkeypatch, 2)
    watcher.until_exact(5)  # as soon as there is room again


def test_two_places_of_each_kind_stay_free(db):
    db.make("trades")
    adapter = db.adapter(trades={})
    spec = PivotSpec(table="trades", rows=["desk"], measures=[Measure("pnl", "sum", "sum")])
    assert adapter.explain_live("trades", spec)["mode"] == EXACT  # the server has enough
    feed = adapter.get_streaming_stack()["source_adapter"].log_of("trades").feed
    for free, short in (((3, 3), ""), ((2, 9), "max_replication_slots"), ((9, 2), "max_wal_senders"),
                        ((0, 0), "max_replication_slots and max_wal_senders")):
        feed._places = free
        why = feed.no_room(takes_the_last=False)
        assert (why.remedy.split(",")[0] if why is not None else "") == (f"Raise {short}" if short else "")
        assert feed.no_room(takes_the_last=True) is None
    note = next(note for note in adapter.explain_live("trades", spec)["notes"] if "replication slot" in note)
    assert "2 of each stay free" in note


def test_a_stream_gives_its_place_back_if_others_were_faster(db, monkeypatch):
    """Several processes can start at the same moment, and each finds enough places before it takes one."""
    db.make("trades")
    db.add("trades", 2)
    look, looked = postgres.no_room, []
    monkeypatch.setattr(postgres, "no_room", lambda slots, senders: looked.append((slots, senders)))
    _programs(monkeypatch, 1000)
    adapter = db.adapter(trades={})
    watcher = Watcher(adapter, "trades")
    assert watcher.reasons == ["stream_opening"]
    watcher.until(lambda self: self.reasons == ["no_spare_slot"] and not feed_of(self).is_followed)
    assert looked and db.slots() == 0
    monkeypatch.setattr(postgres, "no_room", look)

    adapter.configure_live("trades", mode="exact")  # it does not have to wait until there are more
    feed_of(watcher)._streams._publications["pivot_live"].pace.free += 1000
    watcher.until_exact(2)


def test_of_the_streams_that_are_opened_together_the_first_ones_go_on(db):
    """Each counts those that came before it. One that has its slot counts for everybody."""
    from psycopg import pq
    from pivot_engine.core.postgres import replication_dsn

    senders = []

    def free(sender) -> list:
        result = sender.exec_(replication.PLACES.encode())
        assert result.status == pq.ExecStatus.TUPLES_OK, sender.error_message
        return [int(result.get_value(0, column)) for column in range(2)]

    def places() -> list:
        """How many slots and senders each of them finds free, compared with an ordinary connection."""
        found = [free(sender) for sender in senders]
        slots, connections = db.sql.execute(replication.PLACES).fetchone()
        return [(each[0] - slots, each[1] - connections) for each in found]

    adapter = db.adapter()
    adapter.controller.con.con.execute("SELECT 1")
    try:
        for _ in range(3):
            senders.append(pq.PGconn.connect(
                replication_dsn(adapter.controller.con, replication.NAME, replication.SETTINGS).encode()))
        until(lambda: places() == [(2, 2), (1, 1), (0, 0)])  # other tests can take some at any moment
        senders[1].exec_(b'CREATE_REPLICATION_SLOT "pivot_test_%s" TEMPORARY LOGICAL pgoutput' % db.name.encode())
        until(lambda: places() == [(1, 1), (1, 1), (0, 0)])
        senders.pop(1).finish()
        until(lambda: places() == [(1, 1), (0, 0)])
        all_of_them = db.sql.execute(
            "SELECT current_setting('max_replication_slots')::int - count(*) FROM pg_replication_slots").fetchone()[0]
        assert free(senders[0])[0] <= all_of_them - 1
    finally:
        for sender in senders:
            sender.finish()


def test_a_transaction_that_stays_open_keeps_a_stream_from_starting(db, monkeypatch):
    monkeypatch.setattr(postgres, "SETTINGS", postgres.SETTINGS.replace("lock_timeout=30s", "lock_timeout=300ms"))
    db.make("trades")
    db.add("trades", 2)
    with db.connect() as other:
        other.execute("BEGIN")
        db.add("trades", desk="B", sql=other)
        adapter = db.adapter(trades={})
        watcher = Watcher(adapter, "trades")
        assert watcher.reasons == ["stream_opening"]
        watcher.until(lambda self: self.reasons == ["open_transaction"])
        assert "pg_stat_activity" in adapter.explain_live("trades", watcher.spec)["to_become_exact"][0]
        db.add("trades")
        watcher.until(lambda self: self.shown == {"A": 3})
        other.execute("COMMIT")
    watcher.until_exact(4)
    db.add("trades", desk="B")
    watcher.until_exact(5)


# --------------------------------------------------------------------- a table that changes while it streams


def test_the_columns_of_a_table_change_while_it_is_followed(db):
    db.make("trades", columns=", note text, price numeric(10, 2)")
    db.add("trades", 3)
    adapter = db.adapter(trades={})
    watcher, count = Watcher(adapter, "trades").until_exact(3), 3
    for change in (
        "ADD COLUMN extra integer DEFAULT 7", "DROP COLUMN note", "RENAME COLUMN price TO cost",
        "ALTER COLUMN cost TYPE double precision", "ALTER COLUMN pnl TYPE bigint",
        "ALTER COLUMN pnl TYPE numeric(20, 4)", "ALTER COLUMN desk TYPE varchar(20)",
    ):
        db.sql.execute(f"ALTER TABLE trades {change}")
        db.add("trades", 2)
        count += 2
        watcher.until_exact(count)
        db.add("trades")
        count += 1
        watcher.until_exact(count)

    db.sql.execute("ALTER TABLE trades RENAME COLUMN pnl TO gain")
    watcher.until(lambda self: self.frame["mode"] == "unavailable")
    assert "pnl" in watcher.frame["message"] and watcher.count == count
    db.sql.execute("ALTER TABLE trades RENAME COLUMN gain TO pnl")
    watcher.until_exact(count)
    db.add("trades")
    watcher.until_exact(count + 1)
    assert db.slots() == 1


def test_a_table_that_is_described_again_is_not_read_again(db, monkeypatch):
    """The stream describes a table before its first change, and again after the server has counted its rows."""
    db.make("trades")
    db.add("trades", 2)
    watcher, reads = Watcher(db.adapter(trades={"refresh_interval": 4}), "trades").until_exact(2), []
    around_next_read(monkeypatch, watcher.query, before=lambda: reads.append(watcher.frame), of="_read_whole")
    described, brought, ask = [], feed_of(watcher).brought, postgres.PostgresTable._ask
    monkeypatch.setattr(feed_of(watcher), "brought", lambda *told: (described.append(told[-1]), brought(*told)))
    monkeypatch.setattr(postgres.PostgresTable, "_ask", lambda *given: (time.sleep(0.3), ask(*given))[1])
    for count in 3, 4:
        watcher.query._whole.started -= 60  # its last read was long ago
        db.add("trades")
        watcher.until_exact(count)
        db.sql.execute("ANALYZE trades")
    assert described == [True, True] and not reads


def test_a_table_leaves_its_publication_and_comes_back(db):
    db.make("trades", "orders")
    adapter = db.adapter(trades={}, orders={})
    trades = Watcher(adapter, "trades").until(lambda self: self.is_exact)
    orders = Watcher(adapter, "orders").until(lambda self: self.is_exact)
    for number in range(1, 4):
        db.sql.execute("ALTER PUBLICATION pivot_live DROP TABLE trades")
        db.add("trades")
        db.add("orders")
        trades.until(lambda self: self.reasons == ["publication"] and self.count == 2 * number - 1)
        orders.until_exact(2 * number - 1)
        db.sql.execute("ALTER PUBLICATION pivot_live ADD TABLE trades")
        db.add("trades")
        db.add("orders")
        trades.until_exact(2 * number)
        orders.until_exact(2 * number)
    db.sql.execute("ALTER PUBLICATION pivot_live DROP TABLE trades; ALTER PUBLICATION pivot_live ADD TABLE trades")
    db.add("trades")
    trades.until_exact(7)
    orders.until_exact(6)
    until(lambda: db.slots() == 1)


def test_another_table_takes_the_name_of_one_that_is_followed(db):
    db.make("trades")
    db.add("trades", 3)
    watcher = Watcher(db.adapter(trades={}), "trades").until_exact(3)
    db.sql.execute("ALTER TABLE trades RENAME TO old_trades")
    db.make("trades", publication="")
    db.add("trades", 5)
    db.add("old_trades", 1)
    watcher.until(lambda self: self.reasons == ["publication"] and self.count == 5)
    db.sql.execute("ALTER PUBLICATION pivot_live ADD TABLE trades")
    db.add("trades")
    db.add("old_trades", 1)
    watcher.until_exact(6)
    db.sql.execute("DROP TABLE trades")
    watcher.until(lambda self: not self.is_exact)
    db.make("trades", publication="")
    db.sql.execute("ALTER PUBLICATION pivot_live ADD TABLE trades")
    db.add("trades", 2)
    watcher.until_exact(2)


def test_a_table_that_is_emptied_or_filled_at_once_is_read_again(db):
    db.make("trades")
    db.add("trades", 3)
    watcher = Watcher(db.adapter(trades={}), "trades").until_exact(3)
    db.sql.execute("TRUNCATE trades")
    watcher.until_exact(0)
    most = replication._MOST_ROWS
    db.sql.execute("INSERT INTO trades SELECT i, 'A', i FROM generate_series(1, %s) i", (most + 1,))
    watcher.until_exact(most + 1)
    db.sql.execute("BEGIN; TRUNCATE trades; INSERT INTO trades SELECT i, 'A', i FROM generate_series(1, 5) i; COMMIT")
    watcher.until_exact(5)
