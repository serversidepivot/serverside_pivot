"""In which order the database puts texts: the rows of a live view are arranged here, and the table beside it has them
in that order.

A database compares texts by a *collation*. The simplest one goes by code points, as Python does. That of a language
puts 'b' before 'C', and some count different texts as equal, such as 'a' and 'A'. A view is held in memory only if its
database tells all texts apart and their order is known here: it goes by code points, or the database was asked where
each text goes (:class:`LearnedOrder`). Of any other view, each screen reads its own rows.
"""

from __future__ import annotations

from collections import defaultdict
from math import isqrt
import threading
from typing import (
    TYPE_CHECKING, AbstractSet, Any, Callable, Dict, Iterable, List, Mapping, Optional, Sequence, Set, Tuple,
)

import ibis

from ..streaming.exact_measure_engine import ExactMeasureEngine, field_of
from .eligibility import Reason
from .refresh import NotHeld

if TYPE_CHECKING:
    from ..streaming.versioned_source_adapter import CommittedState

__all__ = ["Ask", "LearnedOrder", "TextOrders", "Unplaced"]

Ask = Callable[..., Any]  # runs a statement of PostgreSQL, with its parameters, and returns its one row

# In the order of their code points. Other collations put some of them elsewhere, or count some as equal.
_SAMPLES = ("A", "B", "_", "a", "a ", "\u00e1", "\uffee", "\U0001f600")
_AT_ONCE = 500  # texts that are sorted together with a new one
_MOST_TEXTS = 200_000  # that one order keeps, unless a view has more

# The collation of each text, as it is written in SQL: empty if it goes by code points, NULL if it counts different
# texts as equal. That of the database itself has another provider and locale in every database.
_COLLATIONS = """
SELECT array_agg(CASE
    WHEN asked.type NOT IN ('text', 'character', 'character varying') OR NOT c.collisdeterministic THEN NULL
    WHEN getdatabaseencoding() = 'UTF8' AND CASE c.collprovider
      WHEN 'd' THEN coalesce(to_jsonb(d) ->> 'datlocprovider', 'c') = 'c' AND d.datcollate IN ('C', 'POSIX')
      ELSE c.collprovider = 'c' AND c.collcollate IN ('C', 'POSIX') END THEN ''
    ELSE quote_ident(s.nspname) || '.' || quote_ident(c.collname) END ORDER BY asked.place)
FROM (SELECT ARRAY[{names}] AS names, ARRAY[{types}] AS types FROM ({records}) AS r WHERE false) AS found
CROSS JOIN LATERAL unnest(found.names, found.types) WITH ORDINALITY AS asked(name, type, place)
LEFT JOIN pg_collation c ON c.oid = asked.name::regcollation
LEFT JOIN pg_namespace s ON s.oid = c.collnamespace
JOIN pg_database d ON d.datname = current_database()
"""
_SORTED = "SELECT array_agg(v ORDER BY v COLLATE {}) FROM unnest(%s::text[]) AS t(v)"


class LearnedOrder:
    """The order of texts in a collation of PostgreSQL that tells all of them apart, as far as it was asked for."""

    def __init__(self, collation: str) -> None:
        self._sorted = _SORTED.format(collation.replace("%", "%%"))
        self._lock = threading.Lock()  # never held while the database is asked
        # Every text that is known, in order, with its place. Another mapping takes the place of this one when more are:
        # who arranges rows with it goes on seeing one order.
        self.places: Mapping[str, int] = {}

    @property
    def is_full(self) -> bool:
        return len(self.places) >= _MOST_TEXTS

    def learn(self, texts: Iterable[str], ask: Ask) -> None:
        """Have the database put ``texts`` in their places among those that are known."""
        wanted = set(texts)
        while new := wanted.difference(known := self.places):
            found = self._with(list(known), new, ask)
            with self._lock:
                if self.places is known:  # nobody else learned something meanwhile
                    self.places = {text: place for place, text in enumerate(found)}

    def _with(self, known: List[str], new: AbstractSet[str], ask: Ask) -> List[str]:
        """``known`` with the texts ``new`` in their places."""
        after: Dict[Optional[str], List[str]] = defaultdict(list)  # the new ones, by the known one before them
        last: Optional[str] = None
        near = known if len(known) <= _AT_ONCE else self._near(known, new, ask)
        for text in self._in_order([*near, *new], ask):
            if text in new:
                after[last].append(text)
            else:
                last = text
        return [*after[None], *(each for text in known for each in (text, *after.get(text, ())))]

    def _near(self, known: List[str], new: AbstractSet[str], ask: Ask) -> List[str]:
        """The parts of ``known`` that the texts ``new`` fall in."""
        step = isqrt(len(known))
        parts = {text: index for index, text in enumerate(known[::step])}  # by the text that each one starts with
        found: Set[int] = set()
        part: Optional[int] = None  # before all of them
        for text in self._in_order([*parts, *new], ask):
            if text not in new:
                part = parts[text]
            elif part is not None:
                found.add(part)
        return [text for part in sorted(found) for text in known[part * step:(part + 1) * step]]

    def _in_order(self, texts: List[str], ask: Ask) -> List[str]:
        found: List[str] = ask(self._sorted, (texts,))[0]
        return found


class Unplaced(Exception):
    """A change brings texts that the database was not asked about."""

    def __init__(self, texts: Mapping[LearnedOrder, Set[str]]) -> None:
        super().__init__("the order of some texts is not known yet")
        self.texts = texts


class TextOrders:
    """How the database of a table orders texts, as far as a view had to know it.

    It goes with the other facts about the table: when they change, another one takes its place.
    """

    def __init__(self, *, by_code_points: bool = False) -> None:
        self.by_code_points = by_code_points  # every text of the table: nothing has to be asked
        self._collations: Dict[str, Optional[str]] = {}  # of the columns of the table, as in ``_COLLATIONS``
        self._learned: Dict[str, LearnedOrder] = {}  # by collation

    def of(self, relation: Any, spec: Any, read: "CommittedState") -> Dict[str, LearnedOrder]:
        """The orders of the texts that the view ``spec`` over ``relation`` shows, by row field and by measure. One that
        is missing goes by code points.

        :raises NotHeld: the database counts different texts as equal, or orders them in a way that is not known here.
        """
        from ..transport.core_bridge import view_records

        if self.by_code_points:
            return {}
        records = view_records(relation, spec)  # with the categories of the view
        shown, pivoted = _texts_of(records, spec)
        columns = list(dict.fromkeys([*shown.values(), *pivoted]))
        known = {column: self._collations[column] for column in columns if column in self._collations}
        known.update(_collations_of(records, [column for column in columns if column not in known], read))
        self._collations.update({column: known[column] for column in columns if column in relation.columns})
        unknown = ", ".join(f"'{column}'" for column in columns if known[column] is None)
        if unknown:
            raise NotHeld(Reason(
                "collated_text", f"The database orders the texts of {unknown} in a way of its own, or counts different "
                "ones as equal", "Give the column a collation that goes by code points, such as \"C\" or BINARY",
                of_the_view=True))
        return {name: self._order_of(collation) for name, column in shown.items() if (collation := known[column])}

    def _order_of(self, collation: str) -> LearnedOrder:
        order = self._learned.get(collation)
        if order is None or order.is_full:  # a new one does not have the texts that no view needs any more
            order = self._learned[collation] = LearnedOrder(collation)
        return order


def _texts_of(records: Any, spec: Any) -> Tuple[Dict[str, str], List[str]]:
    """The columns whose texts a view shows, by row field and by measure, and those of its pivot columns."""
    from ..transport.core_bridge import core_measure_expr

    texts = {name for name, dtype in records.schema().items() if dtype.is_string()}
    shown = {name: name for name in spec.rows or [] if name in texts}
    for measure in ExactMeasureEngine(list(spec.measures or [])).base_measures:
        column = field_of(measure)
        if column in texts and core_measure_expr(records, measure).type().is_string():
            shown.setdefault(measure.alias, column)
    return shown, [name for name in spec.columns or [] if name in texts]


def _collations_of(records: Any, columns: Sequence[str], read: "CommittedState") -> Dict[str, Optional[str]]:
    """How the database compares the texts of ``columns``. It is asked, and reads no row."""
    if columns and read.ask is not None:
        names = [f"text_{index}" for index in range(len(columns))]
        texts = records.select(**{name: records[column] for name, column in zip(names, columns)})
        sql = _COLLATIONS.format(  # nosec B608
            names=", ".join(f"COLLATION FOR (max(r.{name}))" for name in names),
            types=", ".join(f"pg_typeof(max(r.{name}))::text" for name in names),
            records=records._find_backend(use_default=False).compile(texts))
        try:
            return dict(zip(columns, read.ask(sql)[0]))
        except Exception as exc:  # noqa: BLE001 - an old server, or another database that speaks its language
            if str(getattr(exc, "sqlstate", None) or "")[:2] not in {"0A", "42"}:
                raise
    return {column: _compared(records.select(text=records[column]), read) for column in columns}


def _compared(texts: Any, read: "CommittedState") -> Optional[str]:
    """Whether the database groups and orders the samples by code points, if they are among ``texts``."""
    none = texts.filter(ibis.literal(False))
    samples = [ibis.literal(text, type=texts["text"].type()).name("text").as_table() for text in _SAMPLES]
    try:
        # The column comes first: for SQLite it is the first part of a union that decides how it is compared.
        found = read.read(none.union(ibis.union(*samples)).distinct().order_by("text"))
    except Exception:  # noqa: BLE001 - whatever it reports: it cannot be asked, or does not answer at all
        read.read(none)
        return None
    return "" if found["text"].to_pylist() == list(_SAMPLES) else None
