"""Write the rows of a push to a DuckDB table, and learn what the table held before and holds after.

A live view adds up what a push removes and adds. So these are the values that the table returns, not those that were
sent: a date can be sent as text, or a number with more digits than its column keeps. A column that a row does not
mention is not written, and keeps its value.
"""

from __future__ import annotations

# Security note (bandit): every ``# nosec B608`` in this module formats only identifiers that went through quote_ident,
# the column types that DESCRIBE returns, and ``?``. All values are bound parameters.

import datetime as dt
import hashlib
import json
import re
import uuid
from typing import Any, Dict, Iterable, Iterator, List, Mapping, NamedTuple, Optional, Sequence, Tuple

from ..backends.table_identity import TableIdentity
from ..util.sql_builder import quote_ident
from .changes import Transition
from .tally import Checksum, Columns, checksums, hash_of

__all__ = ["PUSH_MODES", "RowWriter", "SourceMutationError", "WrittenRows", "columns_of", "schema_version_of"]

Row = Mapping[str, Any]
Key = Tuple[Any, ...]
Hashes = Tuple[int, ...]  # of one row, for each of the checksums that are counted

PUSH_MODES = frozenset({"insert", "upsert", "update", "delete", "replace"})

_KEY_COLUMN = re.compile(r"^[A-Za-z_][A-Za-z0-9_]*$")
_VALUES_IN_A_STATEMENT = 2_000
# A view that has more rows than this to replay is read again instead, which is faster.
_MAX_TRANSITIONS = 100_000

_RETURNED_AS: Dict[str, type] = {
    "VARCHAR": str, "BOOLEAN": bool, "DATE": dt.date, "TIMESTAMP": dt.datetime, "UUID": uuid.UUID, "DOUBLE": float,
    **dict.fromkeys(("TINYINT", "SMALLINT", "INTEGER", "BIGINT", "HUGEINT"), int),
    **dict.fromkeys(("UTINYINT", "USMALLINT", "UINTEGER", "UBIGINT", "UHUGEINT"), int),
}


class SourceMutationError(RuntimeError):
    """The rows of a push cannot be written. None of them is."""


class WrittenRows(NamedTuple):
    transitions: Tuple[Transition, ...]
    complete: bool = True  # False: there are too many of them to be worth keeping


def schema_version_of(columns: Iterable[Tuple[str, str]]) -> str:
    listed = [[str(name), str(dtype)] for name, dtype in columns]
    canonical = json.dumps(listed, ensure_ascii=False, separators=(",", ":"))
    return hashlib.sha256(canonical.encode("utf-8")).hexdigest()[:24]


def columns_of(cursor: Any, table: TableIdentity) -> Dict[str, str]:
    """The columns of a DuckDB table with their types, as ``cursor`` sees them."""
    return {str(row[0]): str(row[1]) for row in cursor.execute(f"DESCRIBE {table.sql}").fetchall()}


def _is_returned_as_sent(value: Any, dtype: str) -> bool:
    if type(value) is dt.datetime and value.tzinfo is not None:
        return False
    return type(value) is _RETURNED_AS.get(dtype)


def _is_compared(dtype: str) -> bool:
    """Whether a live view can compare or add up the values of such a column in memory (``record_reader``)."""
    return dtype in _RETURNED_AS or dtype == "FLOAT" or dtype.startswith(("DECIMAL(", "ENUM("))


def _fetched(expression: str, dtype: str) -> str:
    """The expression that gives a value to Python. DuckDB returns a time with a zone only if ``pytz`` is installed."""
    return f"CAST({expression} AS VARCHAR)" if "TIME ZONE" in dtype else expression


def _chunks(items: Sequence[Any], values_of_one: int) -> Iterator[Sequence[Any]]:
    size = max(1, _VALUES_IN_A_STATEMENT // values_of_one)
    return (items[start:start + size] for start in range(0, len(items), size))


class RowWriter:
    """The rows of one push, written in the open transaction of ``cursor``. The caller knows the table as ``name``.

    :attr:`changed` is what the push changes in each of the checksums ``counted`` (``live.tally``).
    """

    def __init__(self, cursor: Any, table: TableIdentity, name: str, counted: Sequence[Columns] = ()) -> None:
        self._cursor = cursor
        self._table = table.sql
        self._name = name
        self._types = columns_of(cursor, table)
        self._exactly = False  # a key column has a collation: other texts than the given one are equal to it
        self.schema_version = schema_version_of(self._types.items())
        self._counted = [columns for columns in counted if self._types.keys() >= set(columns)]
        self._hashes = [hash_of(columns) for columns in self._counted]
        self._returning = f" RETURNING {', '.join(self._hashes)}" if self._hashes else ""
        self.changed = dict.fromkeys(self._counted, Checksum())

    def write(self, rows: Sequence[Row], *, mode: str, key_fields: Optional[Sequence[str]]) -> WrittenRows:
        keys = self._keys(mode, key_fields)
        sent = [self._checked(row) for row in rows]
        if mode == "insert":
            return self._insert_all(sent, replaced=())
        if mode == "replace":
            return self._replace_all(sent)
        return self._write_by_key([{**dict.fromkeys(keys), **row} for row in sent], keys, mode)

    # ------------------------------------------------------------- what may be written

    def _checked(self, row: Any) -> Dict[str, Any]:
        if not isinstance(row, Mapping):
            raise SourceMutationError("Stream mutation rows must be mappings.")
        for name in row:
            if str(name) not in self._types:
                raise SourceMutationError(f"Unknown column '{name}' in mutation row for table '{self._name}'.")
        return {str(name): value for name, value in row.items()}

    def _keys(self, mode: str, key_fields: Optional[Sequence[str]]) -> List[str]:
        if not key_fields:
            if mode in {"insert", "replace"} or "id" in self._types:
                return ["id"]
            raise SourceMutationError(
                f"Mode '{mode}' requires explicit key_fields when table '{self._name}' has no 'id' column.")
        keys = [str(field or "").strip() for field in key_fields]
        for key in keys:
            if key not in self._types:
                raise SourceMutationError(f"Column '{key}' is not in table allow-list.")
            if not _KEY_COLUMN.match(key):
                raise SourceMutationError(f"Unsafe column identifier '{key}'.")
        return keys

    # ------------------------------------------------------------- whole rows

    def _insert_all(self, sent: Sequence[Row], *, replaced: Sequence[Row]) -> WrittenRows:
        self._insert(sent)
        if len(replaced) + len(sent) > _MAX_TRANSITIONS:
            return WrittenRows((), complete=False)
        return WrittenRows((*((old, None) for old in replaced), *self._added(self._images(sent))))

    def _replace_all(self, sent: Sequence[Row]) -> WrittenRows:
        held, = self._cursor.execute(f"SELECT count(*) FROM {self._table}").fetchone()  # nosec B608
        if held <= _MAX_TRANSITIONS:
            deleted = self._read(f"DELETE FROM {self._table} RETURNING", "", [])  # nosec B608
            self._count(-1, [hashes for _, hashes in deleted])
            return self._insert_all(sent, replaced=[old for old, _ in deleted])
        for columns, checksum in zip(self._counted, checksums(self._cursor, self._table, self._counted)):
            self.changed[columns] = Checksum().without(checksum)
        self._cursor.execute(f"DELETE FROM {self._table}")  # nosec B608
        self._insert(sent)
        return WrittenRows((), complete=False)

    def _added(self, images: Iterable[Row]) -> List[Transition]:
        """Rows that were not there before. A column that was not sent is NULL."""
        return [(None, {name: image.get(name) for name in self._types}) for image in images]

    def _insert(self, rows: Sequence[Row]) -> None:
        columns = list(self._types)
        for chunk in _chunks(rows, len(columns)):
            marks, given = self._marks(columns, [[row.get(name) for name in columns] for row in chunk])
            inserted = self._cursor.execute(
                f"INSERT INTO {self._table} ({_listed(columns)}) "  # nosec B608
                f"VALUES {', '.join(marks)}{self._returning}", given)
            if self._counted:
                self._count(1, inserted.fetchall())

    # ------------------------------------------------------------- rows found by their key

    def _write_by_key(self, sent: Sequence[Row], keys: List[str], mode: str) -> WrittenRows:
        # Of two rows with one key, the last one counts.
        last = {tuple(image[key] for key in keys): (row, image) for row, image in zip(sent, self._images(sent, keys))}
        held = self._find(keys, last)
        transitions: List[Transition] = [
            (old, None if mode == "delete" else {**old, **last[key][1]})
            for key, rows in held.items() for old, _ in rows]
        self._count(-1, [hashes for rows in held.values() for _, hashes in rows])
        if mode == "delete":
            self._delete(keys, held)
            return WrittenRows(tuple(transitions))
        found = [last[key][0] for key in held]
        matched, hashes = self._update(keys, found)
        if matched != len(transitions):  # two of the given keys are one text to the database
            self._exactly = True
            _, hashes = self._update(keys, found)
        self._count(1, hashes)
        if mode == "upsert":
            new = [pair for key, pair in last.items() if key not in held]
            self._insert([row for row, _ in new])
            transitions += self._added(image for _, image in new)
        return WrittenRows(tuple(transitions))

    def _find(self, keys: List[str], wanted: Iterable[Key]) -> Dict[Key, List[Tuple[Row, Hashes]]]:
        """The stored rows that have exactly one of the keys, in the order of the keys."""
        found: Dict[Key, List[Tuple[Row, Hashes]]] = {key: [] for key in wanted}
        for where, given in self._having(keys, list(found)):
            for row, hashes in self._read("SELECT", f"FROM {self._table} AS stored WHERE {where}", given):
                key = tuple(row[name] for name in keys)
                if key in found:
                    found[key].append((row, hashes))
                else:
                    self._exactly = True
        return {key: rows for key, rows in found.items() if rows}

    def _delete(self, keys: List[str], wanted: Iterable[Key]) -> None:
        for where, given in self._having(keys, list(wanted)):
            self._cursor.execute(f"DELETE FROM {self._table} AS stored WHERE {where}", given)  # nosec B608

    def _update(self, keys: List[str], rows: Sequence[Row]) -> Tuple[int, List[Hashes]]:
        """Write the columns that each row was sent with, and return how many stored rows were found for them, with
        their new hashes. The rows that were sent with the same columns share a statement."""
        alike: Dict[Tuple[str, ...], List[Row]] = {}
        for row in rows:
            alike.setdefault(tuple(name for name in self._types if name in row), []).append(row)
        matched, hashes = 0, []
        for columns, group in alike.items():
            written = [name for name in columns if name not in keys] or keys
            assigned = ", ".join(f"{quote_ident(name)} = pushed.{quote_ident(name)}" for name in written)
            for chunk in _chunks(group, len(columns)):
                marks, given = self._marks(columns, [[row[name] for name in columns] for row in chunk])
                same = self._same(keys, [[row[key] for key in keys] for row in chunk])
                answer = self._cursor.execute(
                    f"UPDATE {self._table} AS stored SET {assigned} "  # nosec B608
                    f"FROM (VALUES {', '.join(marks)}) AS pushed({_listed(columns)}) WHERE {same}{self._returning}",
                    given).fetchall()
                if self._counted:
                    hashes += answer
                matched += len(answer) if self._counted else answer[0][0]
        return matched, hashes

    def _having(self, keys: List[str], wanted: Sequence[Key]) -> Iterator[Tuple[str, List[Any]]]:
        """Conditions, with their parameters, that together find the rows with one of the keys. NULL is a value in a key
        of several columns; as the only one it finds nothing."""
        if len(keys) == 1:
            wanted = [key for key in wanted if key[0] is not None]
        for chunk in _chunks(wanted, len(keys)):
            marks, given = self._marks(keys, chunk)
            if len(keys) == 1 and not self._exactly:  # this form can use the index of a primary key
                yield f"stored.{quote_ident(keys[0])} IN ({', '.join(marks)})", given
            else:
                yield (f"EXISTS (SELECT 1 FROM (VALUES {', '.join(marks)}) AS pushed({_listed(keys)}) "  # nosec B608
                       f"WHERE {self._same(keys, chunk)})"), given

    def _same(self, keys: List[str], given: Sequence[Sequence[Any]]) -> str:
        """The condition that a stored row has the key of a pushed one. ``given`` are the keys that it is used for."""
        parts = []
        for index, key in enumerate(keys):
            stored, pushed = f"stored.{quote_ident(key)}", f"pushed.{quote_ident(key)}"
            equals = "IS NOT DISTINCT FROM" if any(one[index] is None for one in given) else "="  # '=' is much faster
            parts.append(f"{stored} {equals} {pushed}")
            if self._exactly and self._types[key] == "VARCHAR":
                parts.append(f"encode({stored}) IS NOT DISTINCT FROM encode({pushed})")
        return " AND ".join(parts)

    # ------------------------------------------------------------- values

    def _count(self, sign: int, rows: Sequence[Hashes]) -> None:
        """``rows`` are in the table from now on, or not any more."""
        for index, columns in enumerate(self._counted):
            self.changed[columns] = self.changed[columns].plus(
                Checksum(sign * len(rows), sign * sum(hashes[index] for hashes in rows)))

    def _marks(self, columns: Sequence[str], rows: Sequence[Sequence[Any]]) -> Tuple[List[str], List[Any]]:
        """``(?, …)`` for each row, and all the parameters. A value is cast to the type of its column on its own: in a
        list of rows it would first take a type that suits the values of the others."""
        types = [self._types[name] for name in columns]
        row_marks = ", ".join(
            "?" if all(_is_returned_as_sent(row[index], dtype) for row in rows) else f"CAST(? AS {dtype})"
            for index, dtype in enumerate(types))
        return [f"({row_marks})"] * len(rows), [value for row in rows for value in row]

    def _images(self, rows: Sequence[Row], keys: Sequence[str] = ()) -> List[Dict[str, Any]]:
        """``rows`` with the values that the table returns for them, as far as a key or a live view compares them."""
        images = [dict(row) for row in rows]
        pending = [
            (image, name, value) for image in images for name, value in image.items()
            if value is not None and not _is_returned_as_sent(value, self._types[name])
            and (name in keys or _is_compared(self._types[name]))
        ]
        for chunk in _chunks(pending, 1):
            casts = [_fetched(f"CAST(? AS {self._types[name]})", self._types[name]) for _, name, _ in chunk]
            stored = self._cursor.execute(f"SELECT {', '.join(casts)}", [value for *_, value in chunk]).fetchone()
            for (image, name, _), value in zip(chunk, stored):
                image[name] = value
        return images

    def _read(self, before: str, after: str, given: List[Any]) -> List[Tuple[Row, Hashes]]:
        values = [_fetched(quote_ident(name), dtype) for name, dtype in self._types.items()]
        rows = self._cursor.execute(f"{before} {', '.join([*values, *self._hashes])} {after}", given).fetchall()
        return [(dict(zip(self._types, row)), row[len(self._types):]) for row in rows]


def _listed(columns: Iterable[str]) -> str:
    return ", ".join(map(quote_ident, columns))
