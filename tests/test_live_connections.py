"""The connections to PostgreSQL that the engine opens for its live views, beside the one of the application."""

from __future__ import annotations

import threading
import uuid

import ibis
import ibis.expr.types as ir
import pytest

psycopg = pytest.importorskip("psycopg")

from pivot_engine.core import postgres  # noqa: E402
from pivot_engine.core.authority.scope import UnscopedAccessError, connection_guard, install_scope_guard  # noqa: E402
from pivot_engine.core.connection import coherent_reads, exclusive, first_row  # noqa: E402
from pivot_engine.live import postgres as live_postgres  # noqa: E402

from .live_support import Elsewhere, caught_up, postgres_uri, until  # noqa: E402


@pytest.fixture
def application():
    """The name under which the server lists the connections of this test."""
    return f"pivot_{uuid.uuid4().hex[:12]}"


@pytest.fixture
def table(tmp_path, application):
    built = Elsewhere("postgres by uri", tmp_path, postgres_uri(application_name=application))
    built.sessions = lambda: built.rows(
        f"SELECT pid, state FROM pg_stat_activity WHERE application_name = '{application}' ORDER BY backend_start")
    yield built
    built.close()


@pytest.fixture
def kept(table):
    """Somebody needs the connections of the table to stay open."""
    postgres.keep_beside(table.con, table, True)
    return table


@pytest.fixture
def function(table):
    """``function(text, volatility, name)`` makes a function of the application, and returns its name."""
    made = []

    def make(body: str = "set_config('app.tenant', name, false)", kind: str = "", name: str = "enter_{}") -> str:
        made.append(name.format(uuid.uuid4().hex[:12]))
        table.write(f"CREATE FUNCTION {made[-1]}(name text) RETURNS text LANGUAGE sql {kind} AS $$ SELECT {body} $$")
        return made[-1]

    yield make
    for name in made:
        table.write(f"DROP FUNCTION {name}")


def total(relation):
    return relation.pnl.sum()


def is_given(table) -> bool:
    with postgres.beside(table.con) as own:
        return own is not None


def is_alone(table) -> None:
    """Only the connection of the application is open. The server lists one that was closed for a moment longer."""
    until(lambda: len(table.sessions()) == 1)


def end(table, number: int) -> None:
    """The server closes one of the connections, which takes it a moment."""
    ended = table.sessions()[number][0]
    table.rows(f"SELECT pg_terminate_backend({ended})")
    until(lambda: ended not in [pid for pid, _ in table.sessions()])


def test_all_reads_of_a_view_see_one_state(table):
    trades = table.con.table(table.name)
    before, = table.rows(f"SELECT sum(pnl) FROM {table.name}")[0]
    with coherent_reads(table.con) as (own, read):
        assert own is not table.con.con
        seen = [read(total(trades)).as_py()]
        table.write(f"UPDATE {table.name} SET pnl = pnl + 100")
        seen.append(read(total(trades)).as_py())
    assert seen == [before, before]
    with coherent_reads(table.con) as (_, read):
        assert read(total(trades)).as_py() == before + 500


REPLACED = {
    "the table": "{table}",
    "a query of it": "SELECT * FROM {table}",
    "a query with a part of its own": "WITH trades AS (SELECT * FROM {table} AS t) SELECT * FROM trades",
    "a view of it": "{table}_view",
}


@pytest.mark.parametrize("shown", REPLACED)
def test_a_table_that_is_replaced_in_one_transaction_is_never_seen_empty(table, shown):
    """Its rows of before are gone at the commit. A read that waited for that sees the new ones."""
    table.write(f"CREATE VIEW {table.name}_view AS SELECT * FROM {table.name}")
    try:
        written, con = REPLACED[shown].format(table=table.name), table.con
        relation = con.sql(written) if " " in written else con.table(written)
        table.adapter.controller.register_ibis_table("shown", relation)
        source, seen = table.adapter.get_streaming_stack()["source_adapter"], []

        def read():
            with source.committed_state("shown") as state:
                seen.append(state.read(total(relation)).as_py())

        read()
        reading = threading.Thread(target=read)
        with table.writer.transaction():
            table.write(f"TRUNCATE {table.name}")
            table.write(f"INSERT INTO {table.name} VALUES (1, 'A', 40), (2, 'B', 2)")
            reading.start()
            waiting = f"SELECT count(*) FROM pg_locks WHERE NOT granted AND relation = '{table.name}'::regclass"
            until(lambda: table.rows(waiting) == [(1,)])
        reading.join()
        assert seen == [15, 42]
    finally:
        table.write(f"DROP VIEW {table.name}_view")


def test_what_cannot_be_locked_is_read_all_the_same(table):
    name = f"{table.name}_stored"
    table.write(f"CREATE MATERIALIZED VIEW {name} AS SELECT * FROM {table.name}")
    try:
        with coherent_reads(table.con, [name, "no_such_table", table.name]) as (_, read):
            assert read(total(table.con.table(name))).as_py() == 15
            assert read(total(table.con.table(table.name))).as_py() == 15
    finally:
        table.write(f"DROP MATERIALIZED VIEW {name}")


@pytest.mark.parametrize("autocommit", [True, False])
def test_what_is_committed_before_the_first_read_is_in_it(kept, autocommit):
    """The number of a read is taken once the connection is there, and before the state is."""
    kept.con.con.autocommit = autocommit
    kept.con.raw_sql("SELECT now()").close()  # a function is looked up
    kept.con.con.rollback()
    for value in 0, 1:
        with coherent_reads(kept.con) as (_, read):
            kept.write(f"UPDATE {kept.name} SET pnl = {value}")
            assert read(total(kept.con.table(kept.name))).as_py() == 5 * value
        kept.con.con.rollback()


def test_a_request_of_the_application_does_not_wait_for_a_live_read(table):
    slow = f"SELECT desk, pnl FROM {table.name}, (SELECT pg_sleep(3)) AS nap"
    table.adapter.controller.register_ibis_table("slow", table.con.sql(slow))
    table.adapter.configure_live("slow", mode="refresh", refresh_interval=0.1)
    reading = threading.Thread(target=table.open, args=("slow",))
    reading.start()
    until(lambda: any(state == "active" for _, state in table.sessions()))
    with exclusive(table.con):
        assert table.con.con.execute("SELECT 1").fetchone() == (1,)
    assert reading.is_alive()
    reading.join()
    assert table.shown() == table.expected()


def test_a_live_view_does_not_wait_for_the_connection_of_the_application(table):
    table.adapter.configure_live("t", refresh_interval=0.1)
    table.open()
    with exclusive(table.con):
        table.write(f"UPDATE {table.name} SET pnl = 9")
        until(lambda: table.poll() and table.shown() == table.expected())


def test_a_connection_that_the_server_closed_is_replaced(table):
    table.adapter.configure_live("t", refresh_interval=0.1)
    query = table.open()
    for number in range(3):
        for pid, _ in table.sessions()[1:]:
            table.rows(f"SELECT pg_terminate_backend({pid})")
        table.write(f"UPDATE {table.name} SET pnl = {number} WHERE id = 1")
        until(lambda: table.poll() and table.shown() == table.expected())
    assert query.last_error is None


def test_they_stay_open_as_long_as_somebody_looks_at_a_live_view(table):
    assert is_given(table)
    is_alone(table)
    table.open()
    first = table.viewer
    table.open()
    assert len(table.sessions()) > 1
    table.broker.unsubscribe(first.subscription_id)
    assert len(table.sessions()) > 1
    table.broker.unsubscribe(table.viewer.subscription_id)
    is_alone(table)
    table.open()
    assert len(table.sessions()) > 1
    table.adapter.controller.before_close()
    is_alone(table)


def test_there_are_only_a_few_of_them(kept):
    inside, leave, given = threading.Semaphore(0), threading.Event(), []

    def reads():
        with postgres.beside(kept.con) as own:
            given.append(own)
            inside.release()
            leave.wait(20)

    threads = [threading.Thread(target=reads) for _ in range(7)]
    for thread in threads:
        thread.start()
    for _ in threads:
        assert inside.acquire(timeout=20)
    leave.set()
    for thread in threads:
        thread.join()
    assert sorted(own is None for own in given) == [False] * 4 + [True] * 3
    assert len(kept.sessions()) == 1 + 4
    postgres.keep_beside(kept.con, kept, False)
    is_alone(kept)


def test_one_that_was_idle_for_long_is_not_used(kept, monkeypatch):
    with postgres.beside(kept.con) as first:
        pass
    with postgres.beside(kept.con) as own:
        assert own is first
    monkeypatch.setattr(postgres, "_IDLE_SECONDS", 0.0)
    with postgres.beside(kept.con) as own:
        assert own is not first and first.con.closed


def test_an_idle_one_that_the_server_closed_is_not_given(kept):
    with postgres.beside(kept.con) as first:
        pass
    end(kept, 1)
    with postgres.beside(kept.con) as own:
        assert own is not first and own.con.execute("SELECT 1").fetchone() == (1,)


def test_a_server_that_is_back_is_asked_for_connections_at_once(kept, monkeypatch):
    with monkeypatch.context() as patched:
        patched.setattr(postgres, "_another", lambda backend: 1 / 0)
        assert not is_given(kept)
    assert not is_given(kept)  # for a while
    end(kept, 0)
    assert first_row(kept.con, "SELECT 1") == (1,)  # on a new connection
    assert is_given(kept)


@pytest.mark.parametrize("server", ["new", "old"])
def test_transactions_that_have_the_numbers_of_others_are_noticed(table, monkeypatch, server):
    """After a crash the server can be without the last commits, and it gives their numbers again."""
    questions = [each.replace("txid_current_snapshot()", "'700:700:'") for each in live_postgres._QUESTIONS]
    monkeypatch.setattr(live_postgres, "_LOOK", questions[0])
    monkeypatch.setattr(live_postgres, "_QUESTIONS", tuple(questions[server == "old":]))
    table.adapter.configure_live("t", refresh_interval=0.1)
    query = table.open()
    until(lambda: table.poll() and query._check.mark > 0 and query._is_unchanged())
    table.write(f"UPDATE {table.name} SET pnl = pnl + 1")
    until(lambda: table.poll() and table.shown() == table.expected())


# --------------------------------------------------------------------- a session that is not a new one


@pytest.mark.parametrize("before", [False, True])
@pytest.mark.parametrize("change", ["SET statement_timeout = '5s'", "SET ROLE pg_read_all_data",
                                    "CREATE TEMP TABLE x (y int)", "SELECT {function}('x')", "SELECT {quoted} ('x')"])
def test_there_are_none_once_sql_changed_the_session(kept, function, change, before):
    """A role or a setting can decide which rows are seen."""
    change = change.format(function=function(), quoted=function(name='"Enter the {}"'))
    assert not before or is_given(kept)
    kept.con.raw_sql(change).close()
    assert not is_given(kept)
    is_alone(kept)
    kept.con.raw_sql("RESET ROLE").close()
    query = kept.open()
    assert kept.shown() == kept.expected()
    is_alone(kept)
    kept.write(f"UPDATE {kept.name} SET pnl = 9")
    kept.adapter.notify_changed("t")
    caught_up(query)
    kept.poll()
    assert kept.shown() == kept.expected()


@pytest.mark.parametrize(("body", "kind", "harmless"), [
    ("name || '!'", "IMMUTABLE", True), ("name || '!'", "", False),
    ("set_config('app.tenant', name, false)", "STABLE", False)])
def test_a_function_that_is_declared_without_side_effects_changes_nothing(kept, function, body, kind, harmless):
    called = f"SELECT {function(body, kind)}('x') AS y"
    assert kept.con.sql(called).to_pyarrow().num_rows == 1
    assert is_given(kept) is harmless


@pytest.mark.parametrize("read", [ir.Table.to_pyarrow, lambda rows: rows.to_pyarrow_batches().read_all()])
def test_a_function_in_an_expression_counts_like_one_in_sql(kept, function, read):
    @ibis.udf.scalar.builtin(name=function())
    def enter(name: str) -> str: ...

    trades = kept.con.table(kept.name)
    assert read(trades.select(entered=enter(trades.desk))).num_rows == 5
    assert not is_given(kept)


def test_the_functions_of_the_database_and_the_names_of_tables_change_nothing(kept, function):
    name = function()
    kept.write(f"CREATE TABLE {name} (a text)")
    try:
        for statement in (
                "SELECT now(), version(), random(), pg_sleep(0), count(*) FROM pg_class WHERE EXISTS (SELECT 1)",
                f"INSERT INTO {name} (a) VALUES ('{name}(')", f'INSERT INTO "public"."{name}" (a) VALUES (1)',
                f"CREATE TABLE IF NOT EXISTS {name} (a int)"):
            kept.con.raw_sql(statement).close()
        assert is_given(kept)
    finally:
        kept.write(f"DROP TABLE {name}")


def test_what_a_viewer_types_into_a_filter_changes_nothing(kept, function):
    trades = kept.con.table(kept.name)
    for typed in (f"{function()}('x')", "'; SET ROLE reader; --", "\\'; SET ROLE reader; --"):
        assert kept.con.to_pyarrow(trades.filter(trades.desk == typed).count()).as_py() == 0
        assert is_given(kept)


def test_a_function_can_be_replaced_by_one_that_enters_the_session(kept, function):
    name = function("name || '!'", "IMMUTABLE")
    kept.con.raw_sql(f"SELECT {name}('x')").close()
    assert is_given(kept)
    kept.write(f"""CREATE OR REPLACE FUNCTION {name}(name text) RETURNS text LANGUAGE sql VOLATILE
                   AS $$ SELECT set_config('app.tenant', name, false) $$""")
    kept.con.raw_sql(f"SELECT {name}('x')").close()
    assert not is_given(kept)


def test_a_role_that_may_not_look_into_the_catalog_has_none(kept, monkeypatch):
    kept.con.raw_sql("SELECT now()").close()
    monkeypatch.setattr(postgres, "_CAN_CHANGE_THE_SESSION", "SELECT %s FROM pg_authid_that_is_hidden")
    assert not is_given(kept)
    kept.open()
    assert kept.shown() == kept.expected()


def test_a_connection_that_is_lost_is_opened_again_whatever_function_was_called(kept, function):
    kept.con.raw_sql(f"SELECT {function(kind='VOLATILE')}('x')").close()
    assert not is_given(kept)
    end(kept, 0)
    kept.open()
    assert kept.shown() == kept.expected()


def test_there_are_none_beside_a_connection_that_the_application_opened(application):
    con = ibis.connect(postgres_uri(application_name=application))
    with postgres.beside(con) as own:
        assert own is None
    con.disconnect()


def test_the_settings_of_the_connection_carry_over(application, tmp_path):
    uri = postgres_uri(
        application_name=application, options="-c statement_timeout=4321 -c default_transaction_read_only=on")
    table = Elsewhere("postgres by uri", tmp_path, uri)
    try:
        with postgres.beside(table.con) as own:
            shown = [own.con.execute(f"SHOW {name}").fetchone()[0] for name in (
                "statement_timeout", "default_transaction_read_only", "TimeZone", "transaction_isolation")]
        assert shown == ["4321ms", "on", "UTC", "repeatable read"]
        table.open()
        assert table.shown() == table.expected()
    finally:
        table.close()


def test_raw_sql_on_them_is_held_to_the_same_rule(kept):
    install_scope_guard(kept.con)
    connection_guard(kept.con).protected.add(kept.name)
    for _ in range(2):
        with coherent_reads(kept.con) as (own, _read):
            assert own is not None
        with postgres.beside(kept.con) as other, pytest.raises(UnscopedAccessError):
            other.raw_sql(f"SELECT * FROM {kept.name}")


def test_a_server_without_free_connections_is_read_on_the_one_that_is_open(tmp_path, caplog, monkeypatch):
    monkeypatch.setattr(postgres, "_REFUSED_SECONDS", 0.0)
    role, admin = f"role_{uuid.uuid4().hex[:12]}", psycopg.connect(postgres_uri(), autocommit=True)
    admin.execute(f"CREATE ROLE {role} LOGIN PASSWORD '{role}' CONNECTION LIMIT 1")
    admin.execute(f"GRANT pg_read_all_data TO {role}")
    try:
        host, port, database = admin.info.host, admin.info.port, admin.info.dbname
        table = Elsewhere("postgres by uri", tmp_path, f"postgresql://{role}:{role}@{host}:{port}/{database}")
        table.adapter.configure_live("t", refresh_interval=0.1)
        table.open()
        table.write(f"UPDATE {table.name} SET pnl = 9")
        until(lambda: table.poll() and table.shown() == table.expected())
        table.close()
        assert len([one for one in caplog.records if "take turns with the application" in one.message]) == 1
    finally:
        admin.execute(f"DROP OWNED BY {role}")
        admin.execute(f"DROP ROLE {role}")
        admin.close()
