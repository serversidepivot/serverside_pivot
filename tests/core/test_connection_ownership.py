"""The native DuckDB connection has one user at a time (``pivot_engine.core.connection``)."""
import ast
import os
import subprocess
import sys
import threading
import time
from pathlib import Path

import duckdb
import ibis
import pyarrow as pa
import pytest

import pivot_engine
from pivot_engine.backends.ibis_backend import IbisBackend
from pivot_engine.core import connection
from pivot_engine.core.authority.scope import UnscopedAccessError, install_scope_guard

PACKAGE = Path(pivot_engine.__file__).parent


@pytest.mark.parametrize("other", ["lookups", "loads"])
def test_edits_lookups_and_loads_do_not_freeze_or_lose_writes(other):
    env = {**os.environ, "PYTHONPATH": os.pathsep.join([str(PACKAGE.parent), os.environ.get("PYTHONPATH", "")])}
    script = Path(__file__).with_name("connection_workload.py")
    try:
        done = subprocess.run([sys.executable, str(script), other], env=env, capture_output=True, text=True, timeout=120)
    except subprocess.TimeoutExpired:
        pytest.fail(f"the process froze while edits ran beside {other}")
    assert done.returncode == 0 and "finished" in done.stdout, done.stderr[-3000:]


@pytest.fixture
def backend():
    b = IbisBackend(connection=ibis.duckdb.connect())
    b.con.create_table("t", pa.table({"v": [1, 2]}))
    yield b
    b.close()


def in_thread(work):
    out = []
    thread = threading.Thread(target=lambda: out.append(work()), daemon=True)
    thread.start()
    thread.join(10)
    assert out, "waited for the connection's owner"
    return out[0]


def test_reads_do_not_wait_for_a_transaction_and_do_not_see_it(backend):
    table = connection.lookup(backend.con, "t")
    with pytest.raises(RuntimeError, match="undo"), backend.transaction():
        backend.con.raw_sql("INSERT INTO t VALUES (3)")
        assert connection.read(table).num_rows == 3  # the owner sees its own write
        assert in_thread(lambda: connection.read(connection.lookup(backend.con, "t")).num_rows) == 2
        raise RuntimeError("undo")
    assert connection.read(table).num_rows == 2


def test_a_second_transaction_waits_for_the_first(backend):
    started, order = threading.Event(), []

    def second():
        started.set()
        with backend.transaction():
            order.append("second")

    with backend.transaction():
        thread = threading.Thread(target=second)
        thread.start()
        started.wait(5)
        thread.join(.1)
        order.append("first")
    thread.join(10)
    assert order == ["first", "second"]


def test_temporary_tables_are_read_on_the_connection_that_has_them(backend):
    backend.con.create_table("only_here", pa.table({"v": [7]}), temp=True)
    assert in_thread(lambda: connection.read(connection.lookup(backend.con, "only_here")).to_pylist()) == [{"v": 7}]


def test_streams_see_temporary_tables_and_the_owners_transaction(backend):
    def rows(name):
        table = connection.lookup(backend.con, name)
        return [row for batch in backend.execute_record_batches({"ibis_expr": table}, max_batch_rows=1)
                for row in batch.to_pylist()]

    backend.con.create_table("temp_rows", pa.table({"v": [7]}), temp=True)
    assert rows("temp_rows") == [{"v": 7}]
    with backend.transaction():
        backend.con.raw_sql("INSERT INTO t VALUES (3)")
        assert rows("t") == [{"v": 1}, {"v": 2}, {"v": 3}]
        assert in_thread(lambda: rows("t")) == [{"v": 1}, {"v": 2}]


def test_raw_sql_consumes_results_before_returning_the_connection(backend):
    result = backend.execute("SELECT 7 AS v", return_arrow=False)
    backend.execute("SELECT 8 AS v")
    assert result == [{"v": 7}]


def test_lookups_and_batches_keep_the_row_guard(backend):
    table = connection.lookup(backend.con, "t")
    guard = install_scope_guard(backend.con)
    guard.protected.add("t")
    with pytest.raises(UnscopedAccessError):
        connection.lookup(backend.con, "t")
    with pytest.raises(UnscopedAccessError):
        list(backend.execute_record_batches({"ibis_expr": table}))


def slow(backend):
    """A statement that ends only if it is interrupted."""
    return backend.con.sql("SELECT sum(sqrt(a.range + b.range)) AS v FROM range(4000000) a, range(4000000) b")


def beside(work):
    """``work(started)`` in a thread of its own, once it has begun, and what comes of it."""
    started, out = threading.Event(), []

    def run():
        try:
            out.append(work(started))
        except Exception as exc:  # noqa: BLE001 - the test looks at it
            out.append(exc)

    thread = threading.Thread(target=run, daemon=True)
    thread.start()
    assert started.wait(10)

    def outcome():
        thread.join(10)
        assert out, "it still runs"
        return out[0]

    return outcome


@pytest.mark.parametrize("way", ["read", "coherent", "batches", "lease"])
def test_a_read_is_stopped_before_its_connection_is_closed(backend, way):
    expr = slow(backend)

    def work(started):
        threading.Timer(.1, started.set).start()  # the statement runs then
        if way == "read":
            return connection.read(expr)
        if way == "coherent":
            with connection.coherent_reads(backend.con) as (_, read):
                return read(expr)
        if way == "batches":
            return list(backend.execute_record_batches({"ibis_expr": expr}))
        return backend.execute({"ibis_expr": expr})

    outcome = beside(work)
    began = time.monotonic()
    backend.close()
    assert time.monotonic() - began < 3
    assert "Interrupted" in str(outcome())


def test_a_write_is_waited_for_before_its_connection_is_closed(tmp_path):
    backend = IbisBackend(connection=ibis.duckdb.connect(tmp_path / "t.duckdb"))
    backend.con.create_table("t", pa.table({"v": [1, 2]}))

    def write(started):
        with connection.session(backend.con, writes=True) as view:
            view.con.execute("BEGIN TRANSACTION")
            view.con.execute("INSERT INTO t VALUES (3)")
            started.set()
            time.sleep(.3)
            view.con.execute("COMMIT")
        return "written"

    outcome = beside(write)
    backend.close()
    assert outcome() == "written"
    again = ibis.duckdb.connect(tmp_path / "t.duckdb")
    assert again.table("t").count().execute() == 3
    again.disconnect()


def test_a_connection_that_is_still_used_is_left_to_who_uses_it(backend, monkeypatch, caplog):
    monkeypatch.setattr(connection, "_LAST_STATEMENTS", .1)
    closed = threading.Event()

    def held(started):
        with connection.session(backend.con) as view:
            started.set()
            closed.wait(10)
            return view.con.execute("SELECT count(*) FROM t").fetchone()

    outcome = beside(held)
    native = backend.con
    backend.close()
    with pytest.raises(duckdb.ConnectionException):
        connection.read(native.table("t"))
    closed.set()
    assert outcome() == (2,)
    assert "still runs" in caplog.text


def test_who_closes_a_connection_does_not_wait_for_itself(backend):
    batches = backend.execute_record_batches({"ibis_expr": connection.lookup(backend.con, "t")}, max_batch_rows=1)
    next(batches)
    began = time.monotonic()
    backend.close()
    assert time.monotonic() - began < 1


def test_a_session_is_waited_for_in_the_thread_that_took_it_over(backend, monkeypatch):
    monkeypatch.setattr(connection, "_LAST_STATEMENTS", 1.0)
    with connection.session(backend.con) as view:
        def work(started):
            connection.take_over(backend.con, view.con)
            threading.Timer(.1, started.set).start()
            return view.con.execute("SELECT sum(sqrt(a.range + b.range)) FROM range(4000000) a, range(4000000) b")

        outcome = beside(work)
        with connection.closing(backend.con) as is_at_rest:
            assert not is_at_rest  # the session is open as long as this thread keeps it
        assert isinstance(outcome(), duckdb.InterruptException)


# Calls that reach a native connection when made on an Ibis backend or expression.
NATIVE = {"create_table", "drop_table", "list_tables", "raw_sql", "_run_pre_execute_hooks"}
ALLOWED = {
    ("backends/ibis_backend.py", "__init__"),  # the pool's cursor factory
    ("backends/ibis_backend.py", "run"),  # Oracle statements
    ("backends/ibis_backend.py", "execute_record_batches"),  # other backends
    ("core/connection.py", "prepare"),
    # Run inside exclusive() by their only callers.
    ("core/connection.py", "_run"), ("core/postgres.py", "to_arrow"), ("core/physical/fetch.py", "sqlite_to_pyarrow"),
    ("editing/mutation_executor.py", "_fetchone"), ("editing/mutation_executor.py", "_fetchall"),
    ("editing/mutation_executor.py", "_mutate"), ("backends/ibis_backend.py", "_execute_transaction_sql"),
}


class _Calls(ast.NodeVisitor):
    def __init__(self):
        self.functions, self.owned, self.found = [], 0, []

    def visit_FunctionDef(self, node):
        self.functions.append(node.name)
        self.generic_visit(node)
        self.functions.pop()

    visit_AsyncFunctionDef = visit_FunctionDef

    def visit_With(self, node):
        owns = any(ast.unparse(item.context_expr).startswith("exclusive(") for item in node.items)
        self.owned += owns
        self.generic_visit(node)
        self.owned -= owns

    def visit_Call(self, node):
        if isinstance(node.func, ast.Attribute) and not self.owned:
            if node.func.attr in NATIVE or ".con.con." in ast.unparse(node.func):
                self.found.append((self.functions[-1] if self.functions else "", node.lineno))
        self.generic_visit(node)


def test_nothing_else_in_the_package_uses_the_native_connection():
    stray = []
    for path in PACKAGE.rglob("*.py"):
        name = path.relative_to(PACKAGE).as_posix()
        calls = _Calls()
        calls.visit(ast.parse(path.read_text(encoding="utf-8")))
        stray += [f"{name}:{line} {function}" for function, line in calls.found if (name, function) not in ALLOWED]
    assert not stray, "use core.connection (exclusive, read or lookup): " + ", ".join(stray)
