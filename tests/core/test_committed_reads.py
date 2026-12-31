"""A live read sees what is committed when it runs, whatever the connection was doing before.

The tests on PostgreSQL need PIVOT_TEST_POSTGRES_URI (see test_postgres_database.py).
"""

from __future__ import annotations

import os
import sqlite3
import threading
import uuid
from concurrent.futures import ThreadPoolExecutor
from types import SimpleNamespace

import ibis
import pyarrow as pa
import pytest

from pivot_engine import create_tanstack_adapter
from pivot_engine.core import connection
from pivot_engine.core.authority.scope import UnscopedAccessError, install_scope_guard
from pivot_engine.core.sqlite import elsewhere
from pivot_engine.core.transactions import OpenTransactionError, newest_state
from pivot_engine.types.pivot_spec import Measure, PivotSpec

URI = os.environ.get("PIVOT_TEST_POSTGRES_URI", "")


def total(backend, table):
    """``table`` is a name, or a relation that was looked up before (a lookup of Ibis commits what is open in SQLite)."""
    numbers = connection.lookup(backend, table) if isinstance(table, str) else table
    with connection.coherent_reads(backend) as (_, read):
        return read(numbers.v.sum()).as_py()


def in_thread(call):
    with ThreadPoolExecutor(1) as pool:
        return pool.submit(call).result(30)


# --------------------------------------------------------------------- PostgreSQL


@pytest.fixture
def table():
    if not URI:
        pytest.skip("Set PIVOT_TEST_POSTGRES_URI to run against a live PostgreSQL")
    psycopg = pytest.importorskip("psycopg")
    name = f"pivot_{uuid.uuid4().hex}"
    with psycopg.connect(URI, autocommit=True) as admin:
        admin.execute(f"CREATE TABLE {name} (v integer)")
        admin.execute(f"INSERT INTO {name} VALUES (1)")
        opened = []

        def connect(**settings):
            opened.append(psycopg.connect(URI, **settings))
            return ibis.postgres.from_connection(opened[-1])

        yield SimpleNamespace(name=name, connect=connect, add=lambda v: admin.execute(f"INSERT INTO {name} VALUES ({v})"))
        for each in opened:
            each.close()
        admin.execute(f"DROP TABLE {name}")


@pytest.mark.parametrize("isolation", ["read committed", "repeatable read", "serializable"])
def test_each_read_has_its_own_transaction(table, isolation):
    backend = table.connect(autocommit=True, options=f"-c default_transaction_isolation={isolation.replace(' ', chr(92) + ' ')}")
    assert backend.con.execute("SHOW transaction_isolation").fetchone() == (isolation,)
    assert total(backend, table.name) == 1
    table.add(10)
    assert total(backend, table.name) == 11
    assert backend.con.info.transaction_status.name == "IDLE", "nothing is left open"


@pytest.mark.parametrize("isolation", ["repeatable read", "serializable"])
def test_a_transaction_that_keeps_an_old_state_is_refused(table, isolation):
    backend = table.connect(options=f"-c default_transaction_isolation={isolation.replace(' ', chr(92) + ' ')}")
    backend.con.execute(f"SELECT * FROM {table.name}")  # without autocommit it opens a transaction
    table.add(10)
    assert connection.read(backend.table(table.name).v.sum()).as_py() == 1, "the application's own state, which is old"
    with pytest.raises(OpenTransactionError, match="End the transaction"):
        total(backend, table.name)
    assert backend.con.info.transaction_status.name == "INTRANS", "the application's transaction is left alone"
    backend.con.rollback()
    assert total(backend, table.name) == 11


def test_a_transaction_that_sees_the_newest_state_is_no_obstacle(table):
    backend = table.connect()
    backend.con.execute(f"SELECT * FROM {table.name}")
    table.add(10)
    assert total(backend, table.name) == 11
    backend.con.execute(f"INSERT INTO {table.name} VALUES (100)")
    with pytest.raises(OpenTransactionError):  # it would show a row that nobody committed
        total(backend, table.name)


def test_a_live_view_on_such_a_connection_says_so(table):
    from pivot_engine.runtime.subscription_service import subscription_failure

    backend = table.connect(options=r"-c default_transaction_isolation=repeatable\ read")
    adapter = create_tanstack_adapter(f":memory:{uuid.uuid4().hex}")
    adapter.controller.register_ibis_table("numbers", backend.table(table.name))
    backend.con.rollback()
    coordinator = adapter.get_streaming_stack()["coordinator"]
    backend.con.execute(f"SELECT * FROM {table.name}")
    with pytest.raises(OpenTransactionError) as refused:
        coordinator.acquire_live_query(PivotSpec("numbers", rows=[], measures=[Measure("v", "sum", "s")]))
    status, answer = subscription_failure(refused.value)
    assert (status, answer["code"], answer["message"]) == (503, "backend_unavailable", "The database cannot be read now.")
    assert coordinator.active_live_query_count() == 0


# --------------------------------------------------------------------- SQLite


@pytest.fixture
def file(tmp_path):
    path = tmp_path / "with space & 100%.db"
    writer = sqlite3.connect(path)
    writer.execute("CREATE TABLE numbers (v INTEGER)")
    writer.execute("INSERT INTO numbers VALUES (1)")
    writer.commit()
    backend = ibis.sqlite.connect(path)
    yield SimpleNamespace(path=path, backend=backend, writer=writer)
    backend.disconnect()
    writer.close()


def test_every_thread_reads_a_file(file):
    backend = file.backend
    assert not elsewhere(backend) and in_thread(lambda: elsewhere(backend))
    for run in (in_thread, lambda call: call()):
        numbers = run(lambda: connection.lookup(backend, "numbers"))
        assert run(lambda: connection.read(numbers.v.sum()).as_py()) == 1
        assert run(lambda: connection.read(numbers, "execute").v.tolist()) == [1]
        assert run(lambda: total(backend, "numbers")) == 1

        def stream(relation=numbers):
            with connection.read_batches(backend, relation, 10) as reader:
                return reader.read_all().num_rows

        assert run(stream) == 1


def test_only_what_is_committed_is_read(file):
    numbers = connection.lookup(file.backend, "numbers")
    file.writer.execute("INSERT INTO numbers VALUES (10)")
    assert total(file.backend, numbers) == 1
    file.writer.commit()
    assert total(file.backend, numbers) == 11
    file.backend.con.execute("INSERT INTO numbers VALUES (100)")  # on the engine's own connection, not committed
    assert total(file.backend, numbers) == 11 == in_thread(lambda: total(file.backend, numbers))
    file.backend.con.commit()
    assert total(file.backend, numbers) == 111


def test_the_files_that_are_attached_are_read_too(file, tmp_path):
    with sqlite3.connect(tmp_path / "other.db") as other:
        other.execute("CREATE TABLE more (v INTEGER)")
        other.execute("INSERT INTO more VALUES (7)")
    other.close()
    file.backend.attach("other", tmp_path / "other.db")
    more = connection.lookup(file.backend, "more", database="other")
    assert in_thread(lambda: connection.read(more.v.sum()).as_py()) == 7


def test_a_row_rule_holds_on_every_connection_to_the_file(file):
    install_scope_guard(file.backend).protected.add("numbers")
    for run in (in_thread, lambda call: call()):
        with pytest.raises(UnscopedAccessError):
            run(lambda: connection.lookup(file.backend, "numbers"))


def test_a_file_that_is_gone_is_not_made_again(file):
    file.backend.disconnect()
    file.writer.close()
    numbers = ibis.sqlite.connect(file.path)
    try:
        assert not elsewhere(numbers)
        relation = numbers.table("numbers")
    finally:
        moved = file.path.with_suffix(".moved")
        numbers.con.close()
        file.path.rename(moved)
    with pytest.raises(sqlite3.Error):
        in_thread(lambda: connection.read(relation.v.sum()))
    assert not file.path.exists()


def test_a_database_in_memory_belongs_to_its_thread():
    backend = ibis.sqlite.connect()
    backend.create_table("numbers", pa.table({"v": [1, 2]}))
    numbers = connection.lookup(backend, "numbers")
    assert total(backend, numbers) == 3
    with pytest.raises(sqlite3.ProgrammingError, match="Use a file"):
        in_thread(lambda: total(backend, numbers))
    backend.con.execute("INSERT INTO numbers VALUES (4)")
    with pytest.raises(OpenTransactionError):
        total(backend, numbers)


def test_an_adapter_on_a_file_answers_every_thread(file):
    adapter = create_tanstack_adapter(f"sqlite:///{file.path.as_posix()}")
    spec = PivotSpec("numbers", rows=[], measures=[Measure("v", "sum", "s")]).to_dict()
    answers, errors = [], []

    def ask():
        try:
            for _ in range(5):
                answers.append(adapter.controller.run_pivot(spec, return_format="dict", force_refresh=True)["rows"])
        except Exception as exc:
            errors.append(exc)

    threads = [threading.Thread(target=ask) for _ in range(6)]
    for thread in threads:
        thread.start()
    for thread in threads:
        thread.join(60)
    assert not errors and len(answers) == 30 and all(rows == answers[0] for rows in answers)
    adapter.controller.close()


# --------------------------------------------------------------------- databases that we do not run


class Driver:
    """What the drivers of other databases answer about a transaction."""

    def __init__(self, open_transactions=0, isolation=2, autocommit=False, refusal=None):
        self.autocommit, self.transaction_in_progress = autocommit, bool(open_transactions)
        self._state, self._isolation, self._refusal = (open_transactions,), (isolation,), refusal
        self.did = []

    def cursor(self):
        return self

    def execute(self, sql):
        self.did.append(sql.split()[0])
        if self._refusal is not None:
            raise self._refusal
        self._answer = self._state if "@@TRANCOUNT" in sql else self._isolation
        return self

    def fetchone(self):
        return self._answer

    def close(self):
        pass

    def rollback(self):
        self.did.append("rollback")


def around(name, driver):
    with newest_state(SimpleNamespace(name=name, con=driver)):
        driver.did.append("read")
    return driver.did


def test_sql_server_ends_the_transaction_that_a_read_opens():
    assert around("mssql", Driver()) == ["SELECT", "read", "rollback"]
    assert around("mssql", Driver(autocommit=True)) == ["SELECT", "read"]


@pytest.mark.parametrize(("isolation", "refused"), [(1, True), (2, False), (3, True), (4, True), (5, True)])
def test_sql_server_reads_inside_a_transaction_only_at_read_committed(isolation, refused):
    driver = Driver(open_transactions=1, isolation=isolation)
    if refused:
        with pytest.raises(OpenTransactionError):
            around("mssql", driver)
    else:
        around("mssql", driver)
    assert "rollback" not in driver.did, "the application's transaction is left alone"


def test_mysql_refuses_a_new_isolation_inside_a_transaction():
    assert around("mysql", Driver()) == ["SET", "read"]
    with pytest.raises(OpenTransactionError):
        around("mysql", Driver(refusal=RuntimeError(1568, "Transaction characteristics can't be changed")))
    with pytest.raises(RuntimeError, match="gone away"):
        around("mysql", Driver(refusal=RuntimeError(2006, "MySQL server has gone away")))


def test_oracle_ends_the_transaction_of_a_read():
    assert around("oracle", Driver()) == ["read", "rollback"]
    with pytest.raises(OpenTransactionError):
        around("oracle", Driver(open_transactions=1))
