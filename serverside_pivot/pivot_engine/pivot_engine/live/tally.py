"""What the announced changes of a DuckDB table add to its checksum.

The checksum of some columns is the number of rows, and the sum of the hashes of what each row has in them. The order of
the rows plays no part, nothing is rounded, and each change of a row takes something from it or adds something to it. So
the checksum without the announced changes stays the same as long as nobody else writes to the table (``live.audit``).
"""

from __future__ import annotations

# Security note (bandit): the ``# nosec B608`` below formats only identifiers that went through quote_ident.

from typing import Any, Dict, Iterable, List, Mapping, NamedTuple, Optional, Sequence, Tuple

from ..util.sql_builder import quote_ident

__all__ = ["Checksum", "Columns", "Tallies", "Tally", "checksums", "hash_of"]

Columns = Tuple[str, ...]


class Checksum(NamedTuple):
    rows: int = 0
    hashes: int = 0

    def plus(self, other: "Checksum") -> "Checksum":
        return Checksum(self.rows + other.rows, self.hashes + other.hashes)

    def without(self, other: "Checksum") -> "Checksum":
        return Checksum(self.rows - other.rows, self.hashes - other.hashes)


def hash_of(columns: Columns) -> str:
    """The hash of what a row has in ``columns``, in SQL."""
    return f"hash({', '.join(map(quote_ident, columns))})" if columns else "0"


def checksums(cursor: Any, table: str, counted: Sequence[Columns]) -> List[Checksum]:
    """The checksums of ``table`` as ``cursor`` sees it, in one read of it."""
    sums = "".join(f", sum({hash_of(columns)})" for columns in counted)
    rows, *hashes = cursor.execute(f"SELECT count(*){sums} FROM {table}").fetchone()  # nosec B608
    return [Checksum(rows, int(each or 0)) for each in hashes]


class Tally:
    """The announced changes in some columns, since it was opened."""

    def __init__(self, columns: Columns) -> None:
        self.columns = columns
        self.added = Checksum()
        self.rest: Optional[Checksum] = None  # the checksum of the table without them, once it was measured


class Tallies:
    """The open tallies of a table. Its announced changes are committed under the lock of its log, and whoever uses
    these holds that lock."""

    def __init__(self) -> None:
        self._open: Dict[Columns, Tally] = {}  # each one has the columns of those before it. It is never changed itself

    def __bool__(self) -> bool:
        return bool(self._open)

    def __iter__(self) -> Any:
        return iter(self._open.values())

    def __contains__(self, tally: Tally) -> bool:
        return self._open.get(tally.columns) is tally

    @property
    def columns(self) -> Tuple[Columns, ...]:
        """What a writer has to hash of each row that it changes. It can be read without the lock."""
        return tuple(self._open)

    def count(self, columns: Iterable[str]) -> bool:
        """Whether the changes in ``columns`` are counted."""
        return bool(self._open) and set(columns) <= set(next(reversed(self._open)))

    def open(self, columns: Iterable[str]) -> Tally:
        """Count the changes in ``columns`` too, from now on."""
        wanted = tuple(sorted({*columns, *(name for known in self._open for name in known)}))
        tally = Tally(wanted)
        self._open = {**self._open, wanted: tally}
        return tally

    def drop(self, tally: Tally) -> None:
        self._open = {columns: each for columns, each in self._open.items() if each is not tally}

    def add(self, changed: Optional[Mapping[Columns, Checksum]]) -> bool:
        """Count a change that is committed now. If it is not known what it changes in each of them, nothing is counted
        any more, and the answer is False: whatever was read before has to be read again."""
        if not self._open:
            return True
        if changed is None or self._open.keys() - changed.keys():
            self._open = {}
            return False
        for columns, tally in self._open.items():
            tally.added = tally.added.plus(changed[columns])
        return True

    def close(self) -> None:
        self._open = {}
