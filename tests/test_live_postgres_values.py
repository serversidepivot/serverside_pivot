"""What PostgreSQL tells of a changed row is what a query returns of it, and leads to the same rows of a view."""

from __future__ import annotations

from datetime import date, datetime
from decimal import Decimal
from types import SimpleNamespace

import pytest

pytest.importorskip("psycopg")

from pivot_engine.live.pgoutput import UNREAD  # noqa: E402
from pivot_engine.streaming.record_reader import Undecided, record_rules  # noqa: E402
from pivot_engine.transport.core_bridge import view_query, view_records  # noqa: E402
from pivot_engine.types.pivot_spec import Measure, PivotSpec  # noqa: E402

from .live_support import Browser, Published, Watcher, until  # noqa: E402
from .test_live_exactness import _conditions  # noqa: E402
from .test_live_recomputed_measures import Desk, state, value  # noqa: E402

ICU = "TEMPLATE template0 LOCALE_PROVIDER icu ICU_LOCALE 'en-US'"
# Of each type: values as they are written in SQL. One that is READ comes with the change of its row, unless Python has
# no such value. For the others the view is read again.
READ = {
    "boolean": ["true", "false"],
    "smallint": ["-32768", "0", "7"],
    "integer": ["-2147483648", "0", "42"],
    "bigint": ["-9223372036854775808", "0", "9223372036854775807"],
    "text": ["", " ", "a", "A", "\u00c9t\u00e9", "\u0130", "a\\b\n\t'\"", "\U0001f600", "x" * 9000],
    "varchar(20)": ["", "a", "a  ", "\u00c9"],
    "double precision": ["0", "-0", "0.1", "0.30000000000000004", "1e150", "5e-324", "Infinity", "-Infinity", "NaN"],
    "numeric": ["0", "1.10", "1.1", "-12345678901234567890.123456789", "NaN"],
    "numeric(10,2)": ["0", "1.10", "-3.5", "NaN"],
    "date": ["2026-02-28", "0001-01-01", "9999-12-31", "infinity", "0044-03-15 BC"],
    "timestamp": ["2026-02-28 13:05:01", "2026-02-28 13:05:01.5", "2026-02-28 13:05:01.000123", "-infinity"],
    "uuid": ["a0eebc99-9c0b-4ef8-bb6d-6bb9bd380a11", "00000000-0000-0000-0000-000000000000"],
}
OTHERS = {
    "char(8)": ["", "a", "A", "a b"],
    "real": ["0", "0.1", "1.5", "16777217"],
    "timestamp(3)": ["2026-02-28 13:05:01.123", "2026-02-28 13:05:01"],
    "timestamptz": ["2026-02-28 13:05:01+00", "2026-02-28 13:05:01+05"],
    "bytea": ["\\x00ff", "\\x"],
}

NUMBERS = {"smallint", "integer", "bigint", "double precision", "numeric", "numeric(10,2)", "real"}


@pytest.fixture
def db():
    database = Published(ICU)
    yield database
    database.close()


def is_odd(kind: str, text) -> bool:
    """Whether Python has no such value."""
    return text in ("infinity", "-infinity", "0044-03-15 BC") or text == "NaN" and kind.startswith("numeric")


def images_of(watcher: Watcher, write) -> list:
    """The rows before and after each change, as the stream tells them, of what ``write()`` commits as one."""
    number = watcher.until(lambda self: self.is_exact).query.state.revision
    write()
    log = watcher.query._follower.log
    until(lambda: log.since(number))
    batch, = log.since(number)
    return [row for pair in batch.transitions for row in pair if row is not None]


@pytest.mark.parametrize("kind", READ)
def test_the_stream_tells_a_value_as_a_query_returns_it(db, kind):
    db.make("trades", columns=f", it {kind}")
    adapter = db.adapter(trades={})
    watcher = Watcher(adapter, "trades")

    def write():
        with db.sql.transaction():
            for id, text in enumerate([*READ[kind], None]):
                db.sql.execute("INSERT INTO trades VALUES (%s, 'A', %s, %s)", (id, id + 1, text))
            db.sql.execute("UPDATE trades SET pnl = pnl")

    images, written = images_of(watcher, write), [*READ[kind], None]
    known = [id for id, text in enumerate(written) if not is_odd(kind, text)]
    table = adapter.controller.con.table("trades")
    if kind != "uuid":  # Ibis does not return any
        found = table.filter(table.id.isin(known)).to_pyarrow().to_pylist()
    else:
        found = [{"id": id, "it": code} for id, code in db.sql.execute("SELECT id, it FROM trades").fetchall()]
    found = {row["id"]: row["it"] for row in found}
    assert len(images) == 3 * len(written) and len(found) == len(known) > 1
    for image in images:
        told, expected = image["it"], found.get(image["id"], UNREAD)
        if written[image["id"]] == "NaN" and expected is not UNREAD:
            assert told != told and expected != expected
        else:
            assert (told, type(told)) == (expected, type(expected))
        if kind == "numeric(10,2)":  # a group has the number as it is written
            assert str(told) == str(expected)


@pytest.mark.parametrize("kind", [kind for kind in (*READ, *OTHERS) if kind != "uuid"])  # the table has none by those
def test_a_view_by_a_column_of_any_type_follows_its_table(db, kind):
    texts = [None, *(text for text in (READ | OTHERS)[kind] if not is_odd(kind, text))]
    db.make("trades", columns=f", it {kind}")
    desk = Desk([], {"mode": "global"}, db.adapter(trades={}))
    measures = [value("sum"), value("count")]
    if kind in NUMBERS:
        measures += [value(agg, "it", alias=agg) for agg in ("min", "max", "sum", "avg")]
    screen = Browser(desk, desk.user("a"), state(measures, rowFields=["it"]), 0, 100)
    mode = "consistent_refresh" if kind == "numeric" or kind in OTHERS else "exact_incremental"
    until(lambda: screen.look()["mode"] == mode)
    total = 0

    def check(change: int) -> None:
        nonlocal total
        total += change
        until(lambda: is_told() or screen.look() is None)
        assert screen.wrong() == [] and screen.frame["mode"] == mode

    def is_told() -> bool:
        return (screen.live["[]"]["pnl_sum"] or 0) == total and not screen.syncing

    for id, text in enumerate(texts):
        db.sql.execute("INSERT INTO trades VALUES (%s, 'A', %s, %s)", (id, 2**id, text))
        check(2**id)
    for id, text in enumerate(reversed(texts)):
        db.sql.execute("UPDATE trades SET it = %s, pnl = pnl + 1 WHERE id = %s", (text, id))
        check(1)
    for id in range(len(texts)):
        db.sql.execute("DELETE FROM trades WHERE id = %s", (id,))
        check(-2**id - 1)


@pytest.mark.parametrize("agg", ["sum", "avg"])
def test_numbers_in_single_precision_are_added_up_by_the_database(db, agg):
    """What it finds for all of them is not what its sums of their parts give."""
    db.make("trades", columns=", it real")
    db.sql.execute("INSERT INTO trades VALUES (0, 'A', 0, 16777216), (1, 'B', 0, 1)")
    desk = Desk([], {"mode": "global"}, db.adapter(trades={}))
    screen = Browser(desk, desk.user("a"), state([value(agg, "it", alias="figure")], rowFields=["desk"]), 0, 100)
    for id, name in enumerate("CDE", 2):
        db.sql.execute("INSERT INTO trades VALUES (%s, %s, 0, 1)", (id, name))
        until(lambda: screen.look() is None or len(screen.live) == id + 2)
        assert screen.wrong() == []
        if agg == "sum":
            assert screen.live["[]"]["figure"] == 16777216


# --------------------------------------------------------------------- which rows a filter selects

# Of each type: the values of the rows, and what they are compared with.
FILTERED = {
    "text": (["", " ", "\t", "a", "A", "Test", "test 1", "my TEST", "%", "_", "\u00c9", "\u00e9", "\u00df", "\u0130",
              "\u03a3", "\u65e5\u672c", "a|b", "10", "9", "TITLE", "title", "i", "\u0131"],
             ["", " ", "a", "Test", "\u00c9", "\u0130", "%", "\u65e5", "10", 10, "TITLE", "i"]),
    "integer": (["-1", "0", "1", "2", "10"], [0, 1, "1", "01", 2.5, Decimal("1.0"), 2**40, None]),
    "double precision": (["NaN", "0", "-0", "0.1", "0.10000000000000002", "1", "Infinity"],
                         [0, 0.1, "0.1", "0.10000000000000001", Decimal("0.1"), 1, None]),
    "numeric(12,2)": (["1.00", "1.01", "-3.50"], [1, "1.01", 1.01, Decimal("1.005"), -3.5]),
    "date": (["2026-01-05", "2025-12-31"], ["2026-01-05", date(2025, 12, 31)]),
    "timestamp": (["2026-01-05 10:00:00", "2026-01-05"],
                  ["2026-01-05", "2026-01-05 10:00:00", datetime(2026, 1, 5, 10)]),
    "boolean": (["true", "false"], [True, "false", 1]),
    "uuid": (["a0eebc99-9c0b-4ef8-bb6d-6bb9bd380a11"],
             ["a0eebc99-9c0b-4ef8-bb6d-6bb9bd380a11", "A0EEBC99-9C0B-4EF8-BB6D-6BB9BD380A11", "a0eebc99"]),
}
TURKISH = 'text COLLATE "tr-x-icu"'  # there I is not the capital of i
FILTERED[TURKISH] = FILTERED["text"]


@pytest.mark.parametrize("kind", FILTERED)
def test_every_filter_selects_the_rows_that_sql_selects(db, kind):
    """Each operator on each type, for the rows as the stream tells them."""
    texts, targets = FILTERED[kind]
    db.make("trades", columns=f", it {kind}")
    adapter = db.adapter(trades={})
    watcher = Watcher(adapter, "trades")

    def write():
        with db.sql.transaction():
            for id, text in enumerate([None, *texts]):
                db.sql.execute("INSERT INTO trades VALUES (%s, 'A', %s, %s)", (id, id + 1, text))

    images = images_of(watcher, write)
    relation = adapter.controller.con.table("trades")
    comparing = watcher.query._settings[1].comparing
    checked = decided = 0
    for condition in _conditions("it", targets):
        spec = PivotSpec(table="trades", measures=[Measure("id", "count", "rows")], filters=[condition])
        try:
            predicates = view_query(spec, relation.schema()).filters
            expected = set(view_records(relation, spec).id.to_pyarrow().to_pylist())
        except Exception:  # noqa: BLE001 - refused by every read of the engine
            continue
        read = record_rules(relation.schema(), predicates, None, [], comparing).read
        checked += 1
        for image in images if read is not None else ():
            try:
                selected = read(image) is not None
            except Undecided:
                continue
            decided += 1
            assert selected == (image["id"] in expected), (condition, image)
    assert checked > 5 and decided > 5 * len(images)


def test_users_whose_rights_differ_in_letter_case_see_their_own_rows(db):
    db.make("trades", columns=", owner text")
    desk = Desk([], {"mode": "claims", "claims": {"owners": "owner"}}, db.adapter(trades={}))
    screens = {owner: Browser(desk, SimpleNamespace(id=owner, role="trader", attributes={"owners": [owner]}),
                              state([value("sum")], rowFields=["desk"]), 0, 100)
               for owner in ("north", "North", "NORTH")}
    for screen in screens.values():
        until(lambda: screen.look()["mode"] == "exact_incremental")
    sums = dict.fromkeys(screens, 0)
    for id, owner in enumerate(["north", "North", None, "NORTH", "north ", "North", "NORTH", "", "north"]):
        db.sql.execute("INSERT INTO trades VALUES (%s, 'A', %s, %s)", (id, 2**id, owner))
        if owner in sums:
            sums[owner] += 2**id
        for each, screen in screens.items():
            until(lambda: screen.look() and (screen.live["[]"]["pnl_sum"] or 0) == sums[each])
    assert all(screen.wrong() == [] for screen in screens.values()) and len(set(sums.values())) == 3
