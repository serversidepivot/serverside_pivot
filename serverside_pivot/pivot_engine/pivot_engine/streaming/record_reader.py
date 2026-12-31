"""Decide in memory which committed rows a live view may see, exactly as its SQL decides it.

A live view starts from SQL and is then kept up to date from row images. Both have to select the same records,
or the totals are wrong. So this module takes the predicates from where SQL takes them (the core's fitted filters, and
the grant's coerced values), and evaluates only the operators, column types and values whose result in Python is
known to be the one of the database. For anything else there is no reader (:class:`RecordRules` says why), or the
reader raises :class:`Undecided`, and the view is read again with SQL. An unknown case is never a match.

Row images must hold values as the database returns them (``VersionedSourceAdapter`` publishes them so, and
``live.pgoutput`` reads them so). How the database compares them is DuckDB's way, unless :class:`Comparing` says more.
"""

from __future__ import annotations

from dataclasses import dataclass
from datetime import date, datetime
from decimal import Decimal
import operator
from typing import Any, Callable, Dict, FrozenSet, Iterable, List, Mapping, NamedTuple, Optional, Sequence, Set, Tuple
from uuid import UUID

from ..core.authority.scope import scope_values
from ..core.ir import CASE_FOLDING_OPS, STRING_OPS, PredicateGroup

__all__ = ["Comparing", "RecordReader", "RecordRules", "Undecided", "record_rules"]

Row = Mapping[str, Any]
RecordReader = Callable[[Row], Optional[Row]]
_Test = Callable[[Row], bool]

_ORDER = {"<": operator.lt, "<=": operator.le, ">": operator.gt, ">=": operator.ge}
_COMPARE = {"=": operator.eq, "!=": operator.ne, **_ORDER}
# What the database removes from both ends of a text to see whether it is empty.
_SPACES = " \t\n\r\v\f"


class Undecided(Exception):
    """Only SQL can tell whether the row belongs to the view."""


@dataclass(frozen=True)
class RecordRules:
    """How a view selects row images. ``read`` is None if only SQL can, for the reasons beside it."""

    read: Optional[RecordReader]
    columns: Tuple[str, ...] = ()  # the view groups by them or aggregates them, and only SQL compares their values
    filters: Tuple[str, ...] = ()  # fields whose filter only SQL can apply
    grant: bool = False  # only SQL can apply the row grant


class Comparing(NamedTuple):
    """How a database compares the values of a table, where that is not DuckDB's way."""

    by_sql: FrozenSet[str] = frozenset()  # columns whose values only the database compares
    unfolded: FrozenSet[str] = frozenset()  # columns whose lower case only the database knows
    by_collation: bool = False  # it puts texts in the order of a collation, whose letters beyond ASCII have other rules


def _python_type(dtype: Any) -> Optional[type]:
    """The type of the column's values in a row image, if Python compares them as the database does."""
    if dtype.is_string():
        return str
    if dtype.is_boolean():
        return bool
    if dtype.is_integer():
        return int
    if dtype.is_floating():
        return float
    if dtype.is_decimal():
        return Decimal
    if dtype.is_date():
        return date
    if dtype.is_timestamp() and dtype.timezone is None and dtype.scale in (None, 6):
        return datetime
    if dtype.is_uuid():
        return UUID
    return None


def _comparable(kind: type, value: Any) -> bool:
    if kind in (float, Decimal):  # exact numbers: Python compares them without rounding
        return type(value) in (int, float, Decimal) and value == value
    return type(value) is kind


def _lower(text: str) -> str:
    """``lower(text)`` as DuckDB computes it. Beyond these letters the two follow different Unicode tables."""
    if text.isascii():
        return text.lower()
    if any(ch >= "\u0370" or ch == "\u0130" for ch in text):
        raise Undecided
    return text.lower()


def _lower_ascii(text: str) -> str:
    if not text.isascii():
        raise Undecided
    return text.lower()


def _leaf(predicate: Any, schema: Any, comparing: Comparing) -> Optional[_Test]:
    """The test of one fitted core predicate (``core/physical/union_all.py``), or None if only SQL can tell."""
    name, op, target = predicate.field, predicate.op, predicate.value
    kind = _python_type(schema[name])
    if kind is None or name in comparing.by_sql:
        return None
    if kind is str and comparing.by_collation and (op == "between" or op in _ORDER):
        return None

    def value_of(row: Row) -> Any:
        value = row[name]
        if value is not None and type(value) is not kind:
            raise Undecided
        return value

    if op in {"is_null", "is_not_null"} or (op in {"is_empty", "is_not_empty"} and kind is not str):
        wanted = op in {"is_null", "is_empty"}
        return lambda row: (value_of(row) is None) == wanted
    if op in {"is_empty", "is_not_empty"}:
        wanted = op == "is_empty"
        return lambda row: (not (value_of(row) or "").strip(_SPACES)) == wanted

    if op in {"in", "not_in"}:
        listed = [v for v in target if v is not None]
        with_null, inside = len(listed) != len(target), op == "in"
        if not all(_comparable(kind, v) for v in listed):
            return None

        def member(row: Row) -> bool:
            value = value_of(row)
            return (with_null if value is None else value in listed) == inside

        return member

    if op in STRING_OPS:
        if kind is not str or not isinstance(target, str):
            return None
    elif op == "between":
        if any(v is None for v in target):
            return lambda _row: False
        if kind in (bool, UUID) or not all(_comparable(kind, v) for v in target):
            return None
        low, high = target
        return lambda row: (value := value_of(row)) is not None and low <= value <= high
    elif op not in _COMPARE:
        return None
    elif target is None:
        return lambda _row: False
    elif not _comparable(kind, target) or (op in _ORDER and kind in (bool, UUID)):
        return None

    fold = kind is str and not predicate.case_sensitive and op in CASE_FOLDING_OPS
    lower = _lower_ascii if comparing.by_collation else _lower
    if fold:
        if name in comparing.unfolded:
            return None
        try:
            target = lower(target)
        except Undecided:
            return None
    compare: Callable[[Any, Any], bool]
    if op in _COMPARE:
        compare = _COMPARE[op]
    elif op == "starts_with":
        compare = str.startswith
    elif op == "ends_with":
        compare = str.endswith
    elif op == "contains":
        compare = operator.contains
    else:
        compare = lambda text, needle: needle not in text  # noqa: E731

    def test(row: Row) -> bool:
        value = value_of(row)
        return value is not None and compare(lower(value) if fold else value, target)

    return test


def _test(predicate: Any, schema: Any, comparing: Comparing) -> Optional[_Test]:
    if not isinstance(predicate, PredicateGroup):
        return _leaf(predicate, schema, comparing)
    parts: List[_Test] = []
    for item in predicate.items:
        part = _test(item, schema, comparing)
        if part is None:
            return None
        parts.append(part)
    decide = all if predicate.op == "and" else any
    return lambda row: decide(part(row) for part in parts)


def _grant_tests(grant: Any, schema: Any, comparing: Comparing) -> Optional[List[_Test]]:
    """The tests of ``compile_scope_predicate``: equality with the grant's values, coerced by the same code."""
    tests: List[_Test] = []
    for name, values in scope_values(schema, grant).items():
        kind = _python_type(schema[name])
        listed = [v for v in values if v is not None]
        if kind is None or name in comparing.by_sql or not all(_comparable(kind, v) for v in listed):
            return None

        def allowed(row: Row, name: str = name, kind: type = kind, listed: Sequence[Any] = listed,
                    with_null: bool = len(listed) != len(values)) -> bool:
            value = row[name]
            if value is None:
                return with_null
            if type(value) is not kind:
                raise Undecided
            return value in listed

        tests.append(allowed)
    return tests


def _fields(predicate: Any) -> Set[str]:
    if isinstance(predicate, PredicateGroup):
        return {name for item in predicate.items for name in _fields(item)}
    return {predicate.field}


def record_rules(
    schema: Any, predicates: Sequence[Any], grant: Any, used: Iterable[str], comparing: Comparing = Comparing()
) -> RecordRules:
    """How to read a row image as the view's SQL sees it (None for a row outside the view).

    There is no reader if one of the predicates needs SQL, or a column in ``used`` (the view groups by it, or
    aggregates it) has values that Python does not hold as the database does. ``schema`` is the Ibis schema
    of the table, and ``comparing`` how its database compares.
    """
    kinds = [(name, None if name in comparing.by_sql else _python_type(schema[name])) for name in sorted(used)]
    columns = tuple(name for name, kind in kinds if kind is None)
    granted = _grant_tests(grant, schema, comparing)
    tests: List[_Test] = list(granted or ())
    unknown: Set[str] = set()
    for predicate in predicates:
        test = _test(predicate, schema, comparing)
        if test is None:
            unknown |= _fields(predicate)
        else:
            tests.append(test)
    if columns or unknown or granted is None:
        return RecordRules(None, columns, tuple(sorted(unknown)), granted is None)
    floats = [name for name, dtype in schema.items() if dtype.is_floating()]
    # DuckDB's HUGEINT: a row gives an int where a query gives a decimal.
    huge = [name for name, dtype in schema.items() if dtype.is_decimal() and dtype.scale == 0]

    def read(row: Row) -> Optional[Row]:
        changed: Dict[str, Any] = {}
        for name in floats:  # NaN is a missing value for every read (REQ-NULL-005)
            value = row.get(name)
            if value is not None and value != value:
                changed[name] = None
        for name in huge:
            value = row.get(name)
            if type(value) is int:
                changed[name] = Decimal(value)
        if changed:
            row = {**row, **changed}
        try:
            if not all(test(row) for test in tests):
                return None
            for name, kind in kinds:
                if row[name] is not None and type(row[name]) is not kind:
                    raise Undecided
            return row
        except (KeyError, TypeError) as exc:
            raise Undecided from exc

    return RecordRules(read)
