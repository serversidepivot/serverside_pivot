"""What a PostgreSQL change stream says, read from its messages, and which transactions a read sees."""

from __future__ import annotations

from datetime import date, datetime
from decimal import Decimal
import random
from struct import pack
from uuid import UUID

import pytest

from pivot_engine.live.pgoutput import READ_AS, UNREAD, Decoder, Snapshot, UnknownMessage

TRADES, BOOKS = 501, 502
INTEGER, TEXT, NUMERIC, DOUBLE = 23, 25, 1700, 701
UNCHANGED = object()  # a long text that an update left as it was


def begin(transaction: int) -> bytes:
    return b"B" + pack("!QQI", 9, 0, transaction)


def commit(end: int = 100) -> bytes:
    return b"C" + pack("!BQQQ", 0, end - 1, end, 0)


def described(table: int, columns: dict) -> bytes:
    said = b"R" + pack("!I", table) + b"public\0trades\0f" + pack("!h", len(columns))
    return said + b"".join(b"\1" + name.encode() + b"\0" + pack("!Ii", kind, -1) for name, kind in columns.items())


def row(*values) -> bytes:
    def one(value) -> bytes:
        if value is None or value is UNCHANGED:
            return b"n" if value is None else b"u"
        text = value.encode()
        return b"t" + pack("!i", len(text)) + text

    return pack("!h", len(values)) + b"".join(map(one, values))


def insert(table: int, *values) -> bytes:
    return b"I" + pack("!I", table) + b"N" + row(*values)


def update(table: int, before: tuple, after: tuple) -> bytes:
    return b"U" + pack("!I", table) + b"O" + row(*before) + b"N" + row(*after)


def delete(table: int, *values) -> bytes:
    return b"D" + pack("!I", table) + b"O" + row(*values)


def truncate(*tables: int) -> bytes:
    return b"T" + pack(f"!iB{len(tables)}I", len(tables), 0, *tables)


def decoder(*followed: int, most_rows: int = 100) -> Decoder:
    reads = Decoder(most_rows)
    reads.followed = set(followed or (TRADES, BOOKS))
    return reads


def said(reads: Decoder, *messages: bytes) -> list:
    return [found for found in map(reads.read, messages) if found is not None]


SHAPE = described(TRADES, {"id": INTEGER, "desk": TEXT})


def test_a_transaction_is_told_with_its_rows_before_and_after():
    reads = decoder()
    found, = said(reads, begin(7), SHAPE, insert(TRADES, "1", "A"), update(TRADES, ("1", "A"), ("1", None)),
                  delete(TRADES, "2", "é"), commit(end=250))
    assert found.transaction == 7 and found.described == {TRADES} and reads.end == 250
    assert found.changes == {TRADES: (
        (None, {"id": 1, "desk": "A"}), ({"id": 1, "desk": "A"}, {"id": 1, "desk": None}),
        ({"id": 2, "desk": "é"}, None))}


def test_a_transaction_is_told_only_once_it_is_whole():
    reads = decoder()
    assert reads.is_between
    assert not said(reads, begin(7), SHAPE, insert(TRADES, "1", "A"))
    assert not reads.is_between
    assert said(reads, commit()) and reads.is_between


def test_a_long_text_that_an_update_left_is_the_one_of_before():
    reads = decoder()
    found, = said(reads, begin(1), SHAPE, update(TRADES, ("1", "long"), ("2", UNCHANGED)), commit())
    assert found.changes[TRADES] == (({"id": 1, "desk": "long"}, {"id": 2, "desk": "long"}),)


@pytest.mark.parametrize("change", [
    truncate(BOOKS, TRADES),
    b"U" + pack("!I", TRADES) + b"N" + row("1", "B"),  # its key did not change, and nothing else is told
    b"U" + pack("!I", TRADES) + b"K" + row("1", None) + b"N" + row("2", "B"),
    b"D" + pack("!I", TRADES) + b"K" + row("1", None),
], ids=["emptied", "update without the old row", "update with the old key", "delete with the old key"])
def test_a_table_that_changed_in_an_unknown_way_is_told_as_such(change):
    found, = said(
        decoder(TRADES), begin(1), SHAPE, insert(TRADES, "1", "A"), change, insert(TRADES, "2", "B"), commit())
    assert found.changes == {TRADES: None}


def test_a_table_with_too_many_rows_is_told_without_them_and_the_others_with_theirs():
    reads = decoder(most_rows=3)
    for rows, known in (3, True), (4, False), (3, True):
        found, = said(reads, begin(1), SHAPE, described(BOOKS, {"id": INTEGER}), insert(BOOKS, "9"),
                      *[insert(TRADES, str(each), "A") for each in range(rows)], commit())
        assert (found.changes[TRADES] is not None) == known
        assert found.changes[BOOKS] == ((None, {"id": 9}),)


def test_a_change_of_a_table_that_nobody_follows_is_told_without_its_rows():
    """Whoever begins to follow it later has to know which transactions were on their way."""
    reads = decoder(BOOKS)
    found, = said(reads, begin(5), SHAPE, insert(TRADES, "1", "A"), commit())
    assert (found.transaction, found.changes, found.described) == (5, {}, frozenset())
    reads.followed = {TRADES}
    found, = said(reads, begin(6), insert(TRADES, "2", "B"), commit())  # its columns are known all the same
    assert found.changes == {TRADES: ((None, {"id": 2, "desk": "B"}),)}


def test_a_row_of_a_table_that_was_not_described_is_not_known():
    found, = said(decoder(), begin(4), insert(TRADES, "1", "A"), commit())
    assert found.changes == {TRADES: None}


def test_a_transaction_that_only_empties_a_table_is_told():
    found, = said(decoder(), begin(4), truncate(BOOKS), commit())
    assert found.changes == {BOOKS: None}


def test_a_table_that_is_only_described_is_told_as_such():
    """Something about it can be other than before."""
    found, = said(decoder(), begin(4), SHAPE, commit())
    assert (found.changes, found.described) == ({}, {TRADES})


def test_a_transaction_that_changed_nothing_is_not_told():
    reads = decoder()
    assert not said(reads, begin(1), commit(end=300))
    assert reads.end == 300


def test_a_table_is_read_by_its_newest_description():
    found = said(decoder(), begin(1), SHAPE, insert(TRADES, "1", "A"), commit(),
                 begin(2), insert(TRADES, "2", "A"), commit(),
                 begin(3), described(TRADES, {"desk": TEXT, "price": NUMERIC}), insert(TRADES, "A", "2.50"), commit())
    assert [each.described for each in found] == [{TRADES}, frozenset(), {TRADES}]
    assert found[2].changes[TRADES] == ((None, {"desk": "A", "price": Decimal("2.50")}),)


def test_a_message_that_is_not_known_ends_everything():
    with pytest.raises(UnknownMessage):
        decoder().read(b"M" + b"\0" * 30)
    with pytest.raises(UnknownMessage):
        decoder().read(commit())
    assert decoder().read(b"O" + b"\0" * 8 + b"elsewhere\0") is None
    assert decoder().read(b"Y" + pack("!I", 77) + b"public\0mood\0") is None


@pytest.mark.parametrize("kind, text, value", [
    (16, "t", True), (16, "f", False), (20, "9223372036854775807", 2**63 - 1), (21, "-5", -5), (INTEGER, "42", 42),
    (TEXT, "", ""), (1043, "É ", "É "), (DOUBLE, "0.1", 0.1), (DOUBLE, "1e+300", 1e300), (DOUBLE, "-0", 0.0),
    (DOUBLE, "-Infinity", float("-inf")), (NUMERIC, "1.10", Decimal("1.10")), (NUMERIC, "NaN", UNREAD),
    (NUMERIC, "Infinity", UNREAD), (1082, "2026-02-28", date(2026, 2, 28)), (1082, "infinity", UNREAD),
    (1082, "0044-03-15 BC", UNREAD), (1082, "12026-01-01", UNREAD),
    (1114, "2026-02-28 13:05:01", datetime(2026, 2, 28, 13, 5, 1)),
    (1114, "2026-02-28 13:05:01.5", datetime(2026, 2, 28, 13, 5, 1, 500_000)),
    (1114, "2026-02-28 13:05:01.000123", datetime(2026, 2, 28, 13, 5, 1, 123)), (1114, "-infinity", UNREAD),
    (2950, "a0eebc99-9c0b-4ef8-bb6d-6bb9bd380a11", UUID("a0eebc99-9c0b-4ef8-bb6d-6bb9bd380a11")),
    (1042, "A   ", UNREAD), (700, "1.5", UNREAD), (1184, "2026-02-28 13:05:01+00", UNREAD), (77, "happy", UNREAD),
])
def test_a_value_is_read_as_a_query_returns_it_or_not_at_all(kind, text, value):
    found, = said(decoder(), begin(1), described(TRADES, {"it": kind}), insert(TRADES, text), commit())
    read = found.changes[TRADES][0][1]["it"]
    assert read is value if value is UNREAD else (read, type(read)) == (value, type(value))
    assert (kind in READ_AS) or read is UNREAD


# --------------------------------------------------------------------- which transactions a read sees


def test_a_snapshot_sees_what_was_over_when_it_was_made():
    snapshot = Snapshot.parse("10:15:10,12")
    assert [each for each in range(8, 17) if snapshot.sees(each)] == [8, 9, 11, 13, 14]
    assert [each for each in range(8, 17) if Snapshot.parse("10:10:").sees(each)] == [8, 9]


def test_whether_a_snapshot_sees_all_that_another_one_sees():
    pick, both = random.Random(5), set()
    for _ in range(3000):
        made = []
        for _ in range(2):
            oldest = pick.randint(1, 6)
            after = pick.randint(oldest, 8)
            others = pick.sample(range(oldest, after), pick.randint(0, after - oldest))
            running = {oldest, *others} if after > oldest else ()
            made.append(Snapshot(oldest, after, frozenset(running)))
        first, second = made
        seen = [{each for each in range(10) if snapshot.sees(each)} for snapshot in made]
        assert first.sees_all_of(second) == (seen[0] >= seen[1]), made
        both.add(first.sees_all_of(second))
    assert both == {True, False}


@pytest.mark.parametrize("after", [5, 2**31, 2**32 - 3, 2**32 + 5, 7 * 2**32 + 2**31])
def test_a_transaction_number_is_made_whole_from_a_snapshot_close_to_it(after):
    snapshot = Snapshot(after, after, frozenset())
    for whole in (after - 4, after - 1, after, after + 1, after + 10_000, after + 2**31 - 1, after - 2**31):
        if whole >= 0:
            assert snapshot.whole(whole % 2**32) == whole
