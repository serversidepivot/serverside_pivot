"""Every way of reading a live view gives the groups that an independent computation finds in its rows."""

from __future__ import annotations

import math
import random
import uuid
from collections import defaultdict
from datetime import date, datetime
from decimal import Decimal
from fractions import Fraction

import ibis
import pytest

from pivot_engine.core.connection import read
from pivot_engine.live.refresh import NotHeld, read_groups
from pivot_engine.streaming.exact_measure_engine import (
    ROW_TOTAL_COL_KEY,
    ExactMeasureEngine,
    GroupValues,
    PivotColumns,
    shows_row_totals,
)
from pivot_engine.transport.core_bridge import view_records
from pivot_engine.types.pivot_spec import Measure, PivotConfig, PivotSpec

COLUMNS = {
    "id": "BIGINT", "desk": "TEXT", "book": "TEXT", "quarter": "TEXT", "size": "BIGINT", "day": "DATE", "made": "TIMESTAMP",
    "price": "DOUBLE PRECISION", "amount": "DECIMAL(18,2)", "weight": "DOUBLE PRECISION", "flag": "BOOLEAN",
}
KEPT = [
    Measure("*", "count", "rows"), Measure("price", "count", "n"), Measure("size", "sum", "sum_size"),
    Measure("price", "sum", "sum_price"), Measure("amount", "sum", "sum_amount"), Measure("size", "avg", "mean_size"),
    Measure("price", "avg", "mean"), Measure("amount", "avg", "mean_amount"), Measure("price", "min", "low"),
    Measure("amount", "max", "high"), Measure("desk", "min", "first_desk"), Measure("made", "max", "latest"),
    Measure("price", "weighted_avg", "vwap", weighted_field="weight"),
]
ONLY_SQL = [
    Measure("price", "median", "median"), Measure("size", "count_distinct", "sizes"),
    Measure("price", "sum", "large", filter_condition={"field": "size", "op": ">", "value": 3}),
]


def rows_of(seed: int, count: int = 220):
    rng = random.Random(seed)
    pick = lambda *values: rng.choice([None, *values])  # noqa: E731
    return [{
        "id": number, "desk": pick("Bonds", "bonds", "FX", "", "É", 'a"b'), "book": pick("x", "X", "y|z"),
        "quarter": pick("Q1", "Q2", "q2"), "size": pick(-3, 0, 1, 5, 9_000_000_000), "day": pick(date(2026, 1, 1), date(1999, 12, 31)),
        "made": pick(datetime(2026, 1, 1, 9, 30), datetime(2026, 1, 1, 9, 30, 0, 250000)),
        "price": pick(-1.5, -0.0, 0.0, 0.1, 0.2, 1e6, -1e6, 3.0), "amount": pick(Decimal("0.01"), Decimal("-7.25"), Decimal("1000000.10")),
        "weight": pick(0.0, 0.5, 2.0), "flag": pick(True, False),
    } for number in range(count)]


# --------------------------------------------------------------------- the databases


def _fill(cursor, table, rows, mark, text="TEXT"):
    kinds = {name: text if kind == "TEXT" else kind for name, kind in COLUMNS.items()}
    cursor.execute(f"CREATE TABLE {table} ({', '.join(f'{name} {kind}' for name, kind in kinds.items())})")
    if rows:
        cursor.executemany(f"INSERT INTO {table} VALUES ({', '.join([mark] * len(COLUMNS))})",
                           [tuple(row.values()) for row in rows])


def _duckdb(rows, tmp_path):
    con = ibis.duckdb.connect()
    _fill(con.con, "trades", rows, "?")
    return con.table("trades")


def _sqlite(rows, tmp_path):
    import sqlite3

    native = sqlite3.connect(tmp_path / "trades.db")
    plain = [{name: float(value) if isinstance(value, Decimal) else str(value) if isinstance(value, date) else value
              for name, value in row.items()} for row in rows]
    _fill(native, "trades", plain, "?")
    native.commit()
    native.close()
    return ibis.sqlite.connect(tmp_path / "trades.db").table("trades")


def _postgres(rows, tmp_path):
    import os

    uri = os.environ.get("PIVOT_TEST_POSTGRES_URI")
    if not uri:
        pytest.skip("PIVOT_TEST_POSTGRES_URI is not set")
    pytest.importorskip("psycopg")
    con, table = ibis.connect(uri), f"live_read_{uuid.uuid4().hex}"
    with con.con.cursor() as cursor:
        # The texts are in the order of Python, whatever the server has: test_live_text_order.py has the other orders.
        _fill(cursor, table, rows, "%s", text='TEXT COLLATE "C"')
    return con.table(table)


@pytest.fixture(params=["duckdb", "sqlite", "postgres"])
def database(request, tmp_path):
    opened = []

    def make(rows):
        relation = {"duckdb": _duckdb, "sqlite": _sqlite, "postgres": _postgres}[request.param](rows, tmp_path)
        opened.append(relation)
        return relation

    make.name = request.param
    yield make
    for relation in opened:
        if request.param == "postgres":
            relation._find_backend().raw_sql(f'DROP TABLE "{relation.get_name()}"').close()


# --------------------------------------------------------------------- the independent computation


def _expected(rows, spec):
    """``{path: {(pivot column, measure): value}}``: each group is computed from its own rows."""
    members = defaultdict(list)
    columns = PivotColumns(spec.columns)
    names = set()
    for row in rows:
        name = columns.key(row)
        names.add(name)
        for level in range(len(spec.rows) + 1):
            path = tuple(row[field] for field in spec.rows[:level])
            members[path, name].append(row)
            if shows_row_totals(spec):
                members[path, ROW_TOTAL_COL_KEY].append(row)
    found = defaultdict(dict)
    for (path, name), group in members.items():
        for measure in spec.measures:
            found[path][name, measure.alias] = _figure(measure, group)
    found.setdefault((), {})
    if not spec.columns and not rows:
        found[()] = {("", m.alias): _figure(m, []) for m in spec.measures}
    return found, names


def _figure(measure, rows):
    """The value over ``rows``: exact numbers stay exact, as fractions."""
    if measure.filter_condition:
        rows = [row for row in rows if row["size"] is not None and row["size"] > 3]
    values = rows if measure.field == "*" else [row[measure.field] for row in rows if row[measure.field] is not None]
    agg = measure.agg
    if agg == "count":
        return len(values)
    if agg == "count_distinct":
        return len(set(values))
    if agg == "weighted_avg":
        pairs = [(row["price"], row["weight"]) for row in rows if None not in (row["price"], row["weight"])]
        weight = math.fsum(w for _, w in pairs)
        return math.fsum(p * w for p, w in pairs) / weight if weight else None
    if not values:
        return None
    if agg in {"min", "max"}:
        return {"min": min, "max": max}[agg](values)
    if agg == "median":
        ordered, half = sorted(values), len(values) // 2
        return ordered[half] if len(values) % 2 else (ordered[half - 1] + ordered[half]) / 2
    exact = all(isinstance(value, (int, Decimal)) for value in values)
    total = sum(map(Fraction, values)) if exact else math.fsum(values)
    return total if agg == "sum" else total / len(values)


def _same(found, wanted):
    if found is None or wanted is None:
        return found is wanted
    if isinstance(wanted, (str, date)):
        return str(found).split(".")[0] == str(wanted).split(".")[0] if not isinstance(found, type(wanted)) else found == wanted
    if isinstance(found, Decimal):  # rounded half away from zero to the digits that it has, which are enough
        digits = 10 ** -found.as_tuple().exponent
        scaled = abs(Fraction(wanted)) * digits
        return digits >= 100 and abs(Fraction(found)) * digits == (2 * scaled + 1) // 2 and (found < 0) == (wanted < 0 and found != 0)
    if isinstance(found, int):
        return found == wanted
    return math.isclose(float(found), float(wanted), rel_tol=1e-12, abs_tol=1e-6)


def _check(relation, rows, spec, **how):
    columns = PivotColumns(spec.columns)
    groups = read_groups(view_records(relation, spec), spec, read=read, columns=columns, **how)
    engine = ExactMeasureEngine(spec.measures, row_totals=shows_row_totals(spec))
    wanted, names = _expected(rows, spec)
    assert {group.path_values for group in groups.values()} == wanted.keys()
    assert set(columns.members) == {name for name in names if name}
    figures = GroupValues(engine, groups, sorted(names) or [""])
    for path, group in groups.items():
        shown = figures.raw(path)
        for (name, alias), value in wanted[group.path_values].items():
            assert _same(shown[name][alias], value), (how, group.path_values, name, alias, shown[name][alias], value)
        assert group.row_count == sum(1 for row in rows if tuple(row[f] for f in spec.rows)[:len(group.path_values)] == group.path_values)
    return groups


SHAPES = [
    ((), ()), (("desk",), ()), (("desk", "book"), ()), ((), ("quarter",)), (("desk", "book"), ("quarter",)),
    (("size", "day", "flag"), ("desk", "quarter")), (("made",), ()), (("price", "amount"), ()),
]
WAYS = [
    dict(together=True, followed=True), dict(together=True, followed=False), dict(together=False, followed=False),
]


@pytest.mark.parametrize("measures", [KEPT, [*KEPT, *ONLY_SQL]], ids=["kept", "with_sql"])
@pytest.mark.parametrize("shape", SHAPES, ids=lambda shape: "-".join((*shape[0], "by", *shape[1])))
def test_every_way_of_reading_gives_the_same_groups(database, shape, measures):  # REQ-LIVE-002
    fields, across = shape
    rows = rows_of(7)
    relation = database(rows)
    if database.name == "sqlite":  # it holds no decimals and compares dates as texts
        if {"day", "made", "amount", "flag"} & set(fields):
            pytest.skip("not a type of SQLite")
        measures = [m for m in measures if m.field not in {"made", "amount"} and m.agg != "median"]
    for totals in (False, True) if across else (False,):
        spec = PivotSpec("trades", rows=list(fields), columns=list(across), measures=list(measures),
                         pivot_config=PivotConfig(include_totals_column=totals))
        for how in WAYS:
            _check(relation, rows, spec, **how)


def test_an_empty_view_has_a_total_without_rows(database):
    relation = database([])
    for spec in (PivotSpec("trades", rows=["desk"], measures=KEPT[:4]),
                 PivotSpec("trades", rows=["desk"], columns=["quarter"], measures=[*KEPT[:4], ONLY_SQL[1]])):
        for how in WAYS:
            groups = read_groups(view_records(relation, spec), spec, read=read, **how)
            assert [(group.path_values, group.row_count) for group in groups.values()] == [((), 0)]
            shown = GroupValues(ExactMeasureEngine(spec.measures), groups, [""]).raw("[]")[""]
            assert (shown["rows"], shown["n"], shown["sum_price"]) == (0, 0, None)


# --------------------------------------------------------------------- what cannot be held


@pytest.mark.parametrize("measures", [KEPT[:3], [*KEPT[:3], ONLY_SQL[1]]], ids=["kept", "with_sql"])
@pytest.mark.parametrize("totals", [False, True])
def test_a_view_over_the_limit_is_refused_and_never_cut(database, measures, totals):
    rows = rows_of(3)
    relation = database(rows)
    spec = PivotSpec("trades", rows=["desk", "book"], columns=["quarter"], measures=measures,
                     pivot_config=PivotConfig(include_totals_column=totals))
    cells = len({(tuple(row[f] for f in spec.rows[:level]), row["quarter"]) for row in rows for level in range(3)})
    for how in WAYS:
        assert _check(relation, rows, spec, limit=cells, **how)
        for limit in (cells - 1, cells // 2, 1):
            with pytest.raises(NotHeld) as refused:
                read_groups(view_records(relation, spec), spec, read=read, limit=limit, **how)
            assert refused.value.reason.code == "too_many_groups"


@pytest.mark.parametrize("how", WAYS[1:], ids=["together", "one_statement"])
@pytest.mark.parametrize("measures", [KEPT[:3], [*KEPT[:3], ONLY_SQL[1]]], ids=["kept", "with_sql"])
def test_texts_that_the_database_counts_as_one_never_give_wrong_totals(how, measures):
    con = ibis.duckdb.connect()
    con.con.execute("CREATE TABLE trades (desk TEXT, book TEXT COLLATE NOCASE, price DOUBLE, size BIGINT)")
    con.con.execute("INSERT INTO trades VALUES ('A', 'x', 1, 1), ('A', 'X', 2, 2), ('B', 'X', 4, 3)")
    spec = PivotSpec("trades", rows=["desk", "book"], measures=measures)
    try:
        groups = read_groups(view_records(con.table("trades"), spec), spec, read=read, **how)
    except NotHeld as refused:
        assert refused.reason.code == "collated_text"
        return
    counted = {level: sum(g.row_count for g in groups.values() if len(g.path_values) == level) for level in range(3)}
    assert counted == {0: 3, 1: 3, 2: 3}


# --------------------------------------------------------------------- the same figures as the main table

NUMBERS = ["INTEGER", "BIGINT", "HUGEINT", "FLOAT", "DOUBLE", "DECIMAL(12,2)", "DECIMAL(38,6)"]


def _table_and_live(adapter, spec):
    table = adapter.controller.run_pivot(spec, return_format="dict")
    found = {tuple(row[:1]): row[1:] for row in table["rows"]}
    live = adapter.get_streaming_stack()["coordinator"].acquire_live_query(spec)
    rows, _ = live.materialize_hierarchy_rows()
    aliases = [measure.alias for measure in spec.measures]
    return found, {(row["desk"],): [row[alias] for alias in aliases] for row in rows}


@pytest.fixture
def adapter():
    from pivot_engine import create_tanstack_adapter

    return create_tanstack_adapter(f":memory:{uuid.uuid4().hex}")


def test_averages_of_every_number_type_are_those_of_the_main_table(adapter):
    con = adapter.controller.con.con
    columns = ", ".join(f'"n{index}" {kind}' for index, kind in enumerate(NUMBERS))
    con.execute(f"CREATE TABLE trades (desk TEXT, {columns})")
    rng = random.Random(5)
    for number in range(60):
        con.execute(f"INSERT INTO trades VALUES (?{', ?' * len(NUMBERS)})", [
            "AB"[number % 2], *(None if rng.random() < 0.1 else rng.randint(1, 900) if "INT" in kind
                                else Decimal(rng.randint(1, 90_000)) / 100 for kind in NUMBERS)])
    measures = [Measure(f"n{index}", agg, f"{agg}{index}") for index in range(len(NUMBERS)) for agg in ("avg", "sum")]
    measures += [Measure(f"n{index}", "weighted_avg", f"w{index}_{by}", weighted_field=f"n{by}")
                 for index in range(len(NUMBERS)) for by in range(len(NUMBERS))]
    table, live = _table_and_live(adapter, PivotSpec("trades", rows=["desk"], measures=measures))
    assert table.keys() == live.keys() == {("A",), ("B",)}
    for desk, figures in table.items():
        for measure, wanted, shown in zip(measures, figures, live[desk]):
            assert math.isclose(float(shown), float(wanted), rel_tol=1e-14), (desk, measure, wanted, shown)


def test_a_count_of_all_rows_is_written_as_in_the_main_table(adapter):
    adapter.controller.con.con.execute("CREATE TABLE trades AS SELECT * FROM (VALUES ('A', 1.5), ('A', NULL), ('B', 2)) AS t(desk, price)")
    for star in ("*", None):
        table, live = _table_and_live(adapter, PivotSpec("trades", rows=["desk"], measures=[Measure(star, "count", "rows")]))
        assert table == live == {("A",): [2], ("B",): [1]}


# --------------------------------------------------------------------- sums that the database adds up in doubles


def test_two_reads_of_the_same_rows_have_the_same_fingerprint():
    con = ibis.duckdb.connect()
    con.con.execute("CREATE TABLE trades AS SELECT CASE WHEN i % 2 = 0 THEN 'A' ELSE 'B' END AS desk, i, "
                    "((hash(i) % 2000001)::BIGINT - 1000000) / 7.0 AS price, (hash(i + 1) % 100) / 3.0 AS weight FROM range(300000) AS t(i)")
    spec = PivotSpec("trades", rows=["desk"], measures=[
        Measure("price", "sum", "total"), Measure("price", "avg", "mean"), Measure("price", "stddev", "spread"),
        Measure("price", "weighted_avg", "vwap", weighted_field="weight")])

    def fingerprints(**how):
        groups = read_groups(view_records(con.table("trades"), spec), spec, read=read, **how)
        return {(group.path_values, alias): cell.inputs for group in groups.values() for (_, alias), cell in group.cells.items()}

    first = fingerprints(together=True)
    assert len(set(first.values())) == 6 and None not in first.values(), "in each group, only the weights add to the values"
    assert fingerprints(together=True) == fingerprints(together=False) == first
    con.con.execute("UPDATE trades SET price = price + 0.0001 WHERE i = 7")
    changed = {key for key, mark in fingerprints(together=True).items() if mark != first[key]}
    assert changed == {(path, measure.alias) for path in ((), ("B",)) for measure in spec.measures}
