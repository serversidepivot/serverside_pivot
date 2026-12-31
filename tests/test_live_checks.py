"""What tells that a table changed, so that its live views are read only then."""

from __future__ import annotations

import os
import threading
import time
from types import SimpleNamespace
import uuid

import ibis
import pyarrow as pa
import pytest

from pivot_engine.backends.table_identity import TableIdentity
from pivot_engine.diff.snapshot_provider import SnapshotError
from pivot_engine.live import checks, scheduler, tokens
from pivot_engine.live.audit import Audit
from pivot_engine.live.checks import Checks, TokenCheck
from pivot_engine.live.freshness import now
from pivot_engine.live.policy import LivePolicy
from pivot_engine.live.scheduler import NEVER
from pivot_engine.streaming.subscription_broker import PauseMode

from .live_support import Elsewhere, until
from .test_live_recomputed_measures import Desk, _trades, state, value
from .test_live_scheduler import everyone, follows, outside, query_of

SUM = value("sum")


@pytest.fixture
def clock(monkeypatch):
    built = SimpleNamespace(time=1000.0)
    for module in (scheduler, checks):
        monkeypatch.setattr(module, "now", lambda: built.time)
    return built


class Token:
    """A token that a test sets by hand."""

    in_own_thread = False

    def __init__(self, value=1, is_free=False):
        self.value, self.is_free, self.asked, self.closed = value, is_free, 0, False

    def read(self):
        self.asked += 1
        if isinstance(self.value, Exception):
            raise self.value
        return self.value

    def close(self):
        self.closed = True


class View:
    def __init__(self, interval=5.0, staleness=60.0):
        self.policy = LivePolicy(refresh_interval=interval, max_staleness=staleness)

    def looked_after(self):
        return self.policy


# --------------------------------------------------------------------- one check


def by_hand() -> Checks:
    """Checks that run only when a test says so."""
    return Checks(SimpleNamespace(add=lambda job: None, remove=lambda job: None, wake=lambda: None))


def asking(token, view=None, shared=None, key="token") -> TokenCheck:
    shared = shared or by_hand()
    return shared.join(view or View(), key, lambda: TokenCheck(token, shared))


def look(check, clock):
    """Let the check run when it is due, and return how long that took."""
    before = clock.time
    clock.time = max(before, check.due())
    check.run()
    return clock.time - before


def test_the_mark_of_a_table_moves_with_each_other_token(clock):
    """Also with one that is smaller, or that was there before."""
    token, marks, as_of = Token(), [], []
    check = asking(token)
    assert (check.mark, check.as_of) == (0, -float("inf"))
    for token.value in (5, 5, 6, 5, 5, "5", 0):
        look(check, clock)
        marks.append(check.mark)
        as_of.append(check.as_of == clock.time)
    assert marks == [1, 1, 2, 3, 3, 4, 5]
    assert as_of == [False, True, False, False, True, False, False]


def test_a_table_that_does_not_change_is_asked_less_often(clock):
    token = Token()
    check = asking(token, View(interval=5.0, staleness=20.0))
    assert [look(check, clock) for _ in range(6)] == [0.0, 5.0, 7.5, 11.25, 16.875, 20.0]
    token.value = 2
    assert [look(check, clock), look(check, clock)] == [20.0, 5.0]


def test_a_question_that_costs_nothing_is_asked_as_often(clock):
    check = asking(Token(is_free=True), View(interval=5.0, staleness=20.0))
    assert [look(check, clock) for _ in range(6)] == [0.0, 5.0, 5.0, 5.0, 5.0, 5.0]


def test_the_views_of_a_table_share_the_check_and_the_hastiest_sets_the_pace(clock):
    token, views, shared = Token(), [View(interval=5.0), View(interval=2.0), View(interval=9.0)], by_hand()
    found = [asking(token, view, shared) for view in views]
    assert set(found) == {found[0]}
    assert found[0].interval == 2.0  # it is known before the first question
    look(found[0], clock)
    assert found[0].due() == clock.time + 2.0
    views[1].policy = None  # nobody looks at it any more
    assert found[0].due() == clock.time + 5.0
    views[0].policy = views[2].policy = None
    assert found[0].due() == NEVER
    for view in views:
        assert not token.closed
        found[0].leave(view)
    assert token.closed and asking(token, views[0], shared) is not found[0]


def test_tokens_that_tell_other_things_are_other_checks():
    shared = by_hand()
    assert asking(Token(), shared=shared, key="one") is not asking(Token(), shared=shared, key="other")


@pytest.mark.parametrize("failure", [RuntimeError("no such table"), TimeoutError()])
def test_a_token_that_cannot_be_read_says_nothing_until_it_can(clock, caplog, failure):
    token, waits = Token(), []
    check = asking(token, View(interval=0.5))
    look(check, clock)
    token.value = failure
    look(check, clock)
    assert check.failure == f"{type(failure).__name__}: {failure}" and check.mark == 1
    for _ in range(3):
        waits.append(look(check, clock))
    assert waits == [2.0, 4.0, 8.0]
    assert len([record for record in caplog.records if "change token" in record.message]) == 1
    token.value = 1  # as before
    look(check, clock)
    assert (check.failure, check.mark, check.as_of) == (None, 1, clock.time)


def test_an_answer_that_takes_too_long_is_not_waited_for(clock):
    """It counts when it comes, and the token is not asked again before."""
    token, calls, answer = Token(), [], threading.Event()
    token.in_own_thread = True
    read = token.read
    token.read = lambda: calls.append(threading.current_thread()) or answer.wait(20) and read()
    check = asking(token)
    look(check, clock)
    until(lambda: calls)
    assert check.due() == clock.time + 10.0
    clock.time += 10.0
    check.run()
    assert check.failure == "it did not return within 10 s" and check.due() == NEVER
    clock.time += 100.0
    assert check.due() == NEVER and len(calls) == 1 and calls[0] is not threading.current_thread()
    answer.set()
    until(lambda: check.failure is None)
    assert (check.mark, len(calls)) == (1, 1) and check.due() < NEVER


# --------------------------------------------------------------------- the views that rely on it


@pytest.fixture
def desk():
    built = Desk(_trades(400))
    yield built
    built.close()


def reads_of(monkeypatch, *services) -> list:
    """Each read of a whole view, by the text of its filters."""
    seen = []

    def recorded(read):
        def reading(records, spec, **options):
            seen.append(str(spec.filters))
            return read(records, spec, **options)

        return reading

    for service in services:
        monkeypatch.setattr(service, "aggregate_relation_hierarchy", recorded(service.aggregate_relation_hierarchy))
    return seen


@pytest.fixture
def reads(desk, monkeypatch):
    return reads_of(monkeypatch, desk.live.broker._coordinator._comparison_service)


class Version:
    """A change token of the application: it is changed by hand, and knows how often it was asked."""

    def __init__(self, value=1) -> None:
        self.value, self.asked = value, 0

    def __call__(self):
        self.asked += 1
        if isinstance(self.value, Exception):
            raise self.value
        return self.value


def relying(desk, version, **settings) -> None:
    desk.adapter.configure_live("trades", **{"mode": "refresh", "refresh_interval": 0.1, "change_token": version, **settings})


def rests(view, query) -> None:
    """The view knows that its table is as it was read."""
    until(lambda: view.poll() and query._is_unchanged() and query._check.mark > 0)


def test_a_view_is_read_when_the_token_of_its_table_changes_and_only_then(desk, reads):
    version = Version()
    relying(desk, version)
    view = desk.open(everyone(desk), state([SUM]))
    query = query_of(desk, view)
    rests(view, query)
    for changed in (2, 1, "1"):
        del reads[:]
        asked = version.asked
        until(lambda: view.poll() and version.asked > asked + 2)
        assert not reads and query.freshness().state == "refreshed"
        assert query.freshness().age < now() - query._read_at - 0.1, "it was found unchanged since"
        outside(desk, "UPDATE trades SET pnl = pnl + 1 WHERE id < 50")
        version.value = changed
        follows(desk, view)
        rests(view, query)
        assert len(reads) == 1


def test_a_hundred_pivots_on_a_table_ask_for_one_token(desk, reads):
    version, interval = Version(), 0.5
    relying(desk, version, refresh_interval=interval, max_staleness=interval)
    views = [desk.open(everyone(desk), state([SUM], rowFields=["desk"], filters={"id": {"op": "!=", "value": number}}))
             for number in range(100)]
    queries = [query_of(desk, view) for view in views]
    assert len({id(query) for query in queries}) == 100 and len({id(query._check) for query in queries}) == 1

    def look() -> bool:
        for view in views:
            view.apply(view.send("poll", {"subscriptionId": view.id}))
        return all(query._is_unchanged() for query in queries)

    until(look, 60)
    asked, started = version.asked, time.monotonic()
    del reads[:]
    while time.monotonic() < started + 4 * interval:
        look()
    assert version.asked - asked <= (time.monotonic() - started) / interval + 1 and not reads

    outside(desk, "UPDATE trades SET pnl = pnl + 1000 WHERE id = 399")
    version.value = 2
    until(lambda: look() and queries[0]._mark == 2, 60)
    look()
    assert len(reads) == len(set(reads)) == 100, "each of them is read once"
    for view in views[::20]:
        view.assert_equals(desk.table(view.user, view.state))


def test_a_commit_during_the_read_of_a_view_is_not_missed(desk, monkeypatch):
    """The token is older than the data that goes with it, and never newer."""
    version = Version()
    relying(desk, version)
    view = desk.open(everyone(desk), state([SUM]))
    query = query_of(desk, view)
    rests(view, query)
    read, first = query._state_of, [True]

    def and_then(*args):
        found = read(*args)
        if first:
            first.pop()
            outside(desk, "UPDATE trades SET pnl = pnl + 1000 WHERE id = 7")
            version.value, mark = 3, query._check.mark
            until(lambda: query.seen() or query._check.mark > mark)
        return found

    monkeypatch.setattr(query, "_state_of", and_then)
    outside(desk, "UPDATE trades SET pnl = pnl + 1000 WHERE id = 5")
    version.value = 2
    until(lambda: view.poll() and not first)
    follows(desk, view)


@pytest.mark.parametrize(("answer", "says"), [
    (RuntimeError("the version table is locked"), "RuntimeError: the version table is locked"),
    (None, "change_token returned None"),
])
def test_a_token_that_fails_leaves_the_views_to_their_interval(desk, reads, answer, says):
    version = Version()
    relying(desk, version)
    view = desk.open(everyone(desk), state([SUM]))
    query = query_of(desk, view)
    rests(view, query)
    version.value = answer
    until(lambda: view.poll() and query._check.failure)
    outside(desk, "UPDATE trades SET pnl = pnl + 1000 WHERE id = 3")
    follows(desk, view)
    told = desk.adapter.explain_live("trades", query.spec, row_scope=view.scope)
    reason, = [reason for reason in told["reasons"] if reason["code"] == "change_token_failed"]
    assert says in reason["detail"] and told["mode"] == "consistent_refresh"
    assert "change_token_failed" not in str(view.send("explain", {})) and "locked" not in str(view.send("explain", {}))

    version.value = 5
    rests(view, query)
    del reads[:]
    asked = version.asked
    until(lambda: view.poll() and version.asked > asked + 2)
    assert not reads
    told = desk.adapter.explain_live("trades", query.spec, row_scope=view.scope)
    assert "change_token_failed" not in str(told)


def test_a_token_that_takes_long_holds_nobody_up(desk, monkeypatch):
    monkeypatch.setattr(checks, "_LONGEST_ANSWER", 0.2)
    threads, answer = [], threading.Event()

    def version():
        threads.append(threading.current_thread())
        return answer.wait(20) and 1

    relying(desk, version)
    view = desk.open(everyone(desk), state([SUM]))
    query = query_of(desk, view)
    until(lambda: view.poll() and query._check.failure)
    for number in range(3):
        outside(desk, f"UPDATE trades SET pnl = pnl + 1000 WHERE id = {number}")
        started = time.monotonic()
        follows(desk, view)
        assert time.monotonic() - started < 15, "it waited for the answer"
    assert len(threads) == 1 and threads[0] is not threading.current_thread(), "it is not asked again meanwhile"
    answer.set()
    rests(view, query)


def test_other_settings_ask_for_another_token(desk):
    first, second = Version(), Version()
    relying(desk, first)
    view = desk.open(everyone(desk), state([SUM]))
    query = query_of(desk, view)
    rests(view, query)
    relying(desk, second)
    until(lambda: view.poll() and second.asked)
    asked = first.asked
    until(lambda: view.poll() and second.asked > 3)
    assert first.asked == asked
    log = query._source_adapter.log_of("trades")
    assert len(log.checks._checks) == 1
    desk.adapter.configure_live("trades")  # DuckDB has none
    until(lambda: view.poll() and isinstance(query._check, Audit))
    assert len(log.checks._checks) == 1
    relying(desk, second)
    until(lambda: view.poll() and query._check)
    view.send("unsubscribe", {"subscriptionId": view.id})
    assert not log.checks._checks
    until(lambda: not query._scheduler._jobs)


# --------------------------------------------------------------------- what databases tell


@pytest.fixture
def elsewhere(request, tmp_path):
    built = Elsewhere(request.param, tmp_path)
    yield built
    built.close()


SERVERS = pytest.mark.parametrize("elsewhere", ["sqlite", "postgres", "postgres by uri"], indirect=True)


@SERVERS
def test_a_table_of_a_database_that_tells_its_changes_is_read_only_then(elsewhere, monkeypatch):
    table, reads = elsewhere, reads_of(monkeypatch, elsewhere.adapter.get_streaming_stack()["comparison_service"])
    table.adapter.configure_live("t", refresh_interval=0.1)
    query = table.open()
    until(lambda: table.poll() and query._is_unchanged() and query._check.mark > 0)
    del reads[:]
    seen = query._check.as_of
    until(lambda: table.poll() and query._check.as_of > seen + 0.5)
    if table.kind == "sqlite":  # another test can write to the server
        assert not reads
    assert table.adapter.explain_live("t", query.spec)["change_token"] == "built_in"
    for number in range(5):
        table.write(f"UPDATE {table.name} SET pnl = {number} WHERE id = 1")
        until(lambda: table.poll() and table.shown() == table.expected())


@SERVERS
def test_the_viewer_is_told_in_advance_that_a_table_cannot_be_kept(elsewhere):
    """The server copies a table by itself only in DuckDB. What it refuses then is what each frame says."""
    table, source = elsewhere, elsewhere.adapter.get_streaming_stack()["source_adapter"]

    def freeze():
        return table.broker.set_pause_mode(table.viewer.subscription_id, PauseMode.FREEZE_SNAPSHOT)

    table.open()
    frame = table.broker.subscribe(spec=table.viewer.spec, viewport=table.viewer.viewport)[1]
    assert frame["type"] == "SNAPSHOT" and frame["noCopy"] == table.poll()["noCopy"]
    for refused in freeze, lambda: table.adapter.capture_baseline("t"):
        with pytest.raises(SnapshotError) as told:
            refused()
        assert str(told.value) == frame["noCopy"]
    assert table.adapter.capture_baseline("t", external_table="t").snapshot_id, "a table that server code names"

    names, amounts = ["A", "A", "a", "B", None], [1, 2, 3, 4, 5]
    source.register_immutable_arrow_source("t", pa.table({"id": range(5), "desk": names, "pnl": amounts}))
    assert "noCopy" not in table.poll(), "the rows are still in memory as they were loaded"
    assert freeze()["type"] == "SNAPSHOT" and table.shown() == table.expected()
    table.broker.set_pause_mode(table.viewer.subscription_id, PauseMode.ACTIVE)
    table.adapter.notify_changed("t")
    assert table.poll()["noCopy"] == frame["noCopy"]


def test_a_duckdb_table_can_be_kept(desk):
    view = desk.open(everyone(desk), state([SUM]))
    assert "noCopy" not in view.poll()
    assert view.send("freeze", {"subscriptionId": view.id})["frozenSnapshotId"]


@pytest.mark.parametrize("elsewhere", ["postgres by uri"], indirect=True)
@pytest.mark.parametrize("away, back", [
    ("ALTER TABLE {0} RENAME TO {0}_kept", "ALTER TABLE {0}_kept RENAME TO {0}"),
    ("ALTER TABLE {0} RENAME COLUMN pnl TO result", "ALTER TABLE {0} RENAME COLUMN result TO pnl"),
], ids=["table", "column"])
def test_a_view_goes_on_when_its_table_is_whole_again(elsewhere, away, back):
    """The program that changes it tells nobody."""
    table = elsewhere
    table.adapter.configure_live(table.name, refresh_interval=0.1, max_staleness=2)
    table.open(table.name)
    before = table.shown()
    table.write(away.format(table.name))
    until(lambda: table.poll()["mode"] == "unavailable")
    time.sleep(0.5)  # several intervals: what knew the table does not any more
    assert table.poll()["mode"] == "unavailable" and table.shown() == before
    table.write(back.format(table.name))
    table.write(f"UPDATE {table.name} SET pnl = 100 WHERE id = 1")
    until(lambda: table.poll()["mode"] == "consistent_refresh" and table.shown() == table.expected())


@pytest.mark.parametrize("elsewhere", ["postgres"], indirect=True)
def test_writes_to_other_tables_of_the_server_make_the_reads_rarer(elsewhere):
    """The token is the one of the whole server. A view that finds nothing new looks less often."""
    table, stop = elsewhere, threading.Event()
    table.adapter.configure_live("t", refresh_interval=0.1, max_staleness=2)
    query = table.open()
    other = f"other_{uuid.uuid4().hex[:12]}"
    table.write(f"CREATE TABLE {other} (id INTEGER)")
    writer = threading.Thread(target=lambda: [table.write(f"INSERT INTO {other} VALUES (1)")
                                              for _ in iter(lambda: stop.wait(0.01), True)])
    writer.start()
    try:
        until(lambda: table.poll() and (query._whole.interval or 0) > 1)
    finally:
        stop.set()
        writer.join()
        table.write(f"DROP TABLE {other}")


def test_a_sqlite_file_tells_the_changes_of_its_plain_tables_only(tmp_path):
    names = "plain", "shown", "searched"
    for path, told in (tmp_path / "a.db", ["plain"]), (None, []):
        con = ibis.sqlite.connect(path)
        con.con.executescript("""
            CREATE TABLE plain (desk TEXT, pnl INTEGER);
            CREATE VIEW shown AS SELECT * FROM plain;
            CREATE VIRTUAL TABLE searched USING fts5(desk, pnl)""")
        assert [name for name in names
                if tokens.built_in_token(con, TableIdentity(name, ("", "main", name))) is not None] == told
        assert tokens.built_in_token(con, TableIdentity("a query")) is None
        con.disconnect()


def test_a_file_that_was_replaced_is_another_version(tmp_path, monkeypatch):
    path = tmp_path / "a.db"
    con = ibis.sqlite.connect(path)
    con.con.executescript("CREATE TABLE plain (desk TEXT); INSERT INTO plain VALUES ('A')")
    token = tokens.SqliteToken(con, "main")
    first = token.read()
    assert token.read() == first
    monkeypatch.setattr(tokens.os, "stat", lambda _path: SimpleNamespace(st_dev=1, st_ino=2))
    second = token.read()
    assert second != first and token.read() == second
    token.close()
    con.disconnect()


def test_postgres_tells_the_changes_of_its_plain_tables_only():
    uri = os.environ.get("PIVOT_TEST_POSTGRES_URI")
    if not uri:
        pytest.skip("PIVOT_TEST_POSTGRES_URI is not set")
    schema = f"tells_{uuid.uuid4().hex[:12]}"
    with pytest.importorskip("psycopg").connect(uri, autocommit=True) as writer:
        columns = "(desk TEXT, pnl INTEGER)"
        for sql in (
            f"CREATE SCHEMA {schema}", f"SET search_path = {schema}", f"CREATE TABLE plain {columns}",
            "CREATE VIEW shown AS SELECT * FROM plain", "CREATE MATERIALIZED VIEW kept AS SELECT * FROM plain",
            f"CREATE TABLE guarded {columns}", "ALTER TABLE guarded ENABLE ROW LEVEL SECURITY",
            f"CREATE TABLE parts {columns} PARTITION BY LIST (desk)",
            "CREATE TABLE parts_a PARTITION OF parts FOR VALUES IN ('A')",
            f"CREATE TABLE mixed {columns} PARTITION BY LIST (desk)",
            "CREATE TABLE mixed_a PARTITION OF mixed FOR VALUES IN ('A')",
        ):
            writer.execute(sql)
        names = ["plain", "shown", "kept", "guarded", "parts", "mixed"]
        try:
            writer.execute("CREATE EXTENSION IF NOT EXISTS postgres_fdw SCHEMA public")
            writer.execute(f"CREATE SERVER {schema} FOREIGN DATA WRAPPER postgres_fdw OPTIONS (dbname 'postgres')")
            writer.execute(f"CREATE FOREIGN TABLE mixed_b PARTITION OF mixed FOR VALUES IN ('B') SERVER {schema}")
        except Exception:  # noqa: BLE001 - this server has no other servers
            names.remove("mixed")
        try:
            from pivot_engine.live.postgres import is_plain

            con = ibis.connect(uri)
            told = [name for name in names if is_plain(con, TableIdentity(name, ("postgres", schema, name)))]
            con.disconnect()
            assert told == ["plain", "kept", "parts"]
        finally:
            writer.execute(f"DROP SCHEMA {schema} CASCADE")
            writer.execute(f"DROP SERVER IF EXISTS {schema} CASCADE")
