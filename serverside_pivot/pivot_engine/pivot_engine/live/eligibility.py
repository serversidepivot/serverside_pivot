"""How a live view follows its table, and why. The engine and ``explain_live()`` both ask :func:`decide`.

``exact_incremental``   every committed change is applied to totals held in memory; a measure that only SQL can
                        compute is read again beside them
``consistent_refresh``  one statement reads the whole view again, and the differences are sent
``visible_reload``      the screen reads its visible rows again, as when the user scrolls
``unavailable``         ``mode="exact"`` was asked for and a condition is missing
"""

from __future__ import annotations

from dataclasses import dataclass, field, replace
from typing import TYPE_CHECKING, Any, Callable, Dict, FrozenSet, Iterable, List, Optional, Tuple

from ..streaming.exact_measure_engine import (
    HIDDEN_MEASURE_PREFIX,
    MeasureAlgebraClass,
    classify_measure,
    field_of,
    formula_references,
    split_live_measures,
)
from ..streaming.record_reader import Comparing, RecordRules, record_rules
from .policy import LivePolicy

if TYPE_CHECKING:
    from .collation import TextOrders

__all__ = ["EXACT", "REFRESH", "RELOAD", "UNAVAILABLE", "ExactLiveUnavailable", "LiveDecision", "MeasureFact",
           "Reason", "SourceFacts", "ViewFacts", "decide", "token_failed", "too_many_groups", "view_facts"]

EXACT = "exact_incremental"
REFRESH = "consistent_refresh"
RELOAD = "visible_reload"
UNAVAILABLE = "unavailable"


@dataclass(frozen=True)
class Reason:
    """Why something is not kept exact in memory. ``remedy`` is what to do about it, if something can be done.

    A reason ``of_the_view`` comes from what the viewer asked for, so it may be shown to them. The others tell how
    the server is installed: they are for its developer.
    """

    code: str
    detail: str
    remedy: Optional[str] = None
    of_the_view: bool = False

    def to_dict(self) -> Dict[str, str]:
        return {"code": self.code, "detail": self.detail}


_OF_THE_SERVER = Reason("server", "The server does not follow every change of this table one by one")


def _for_viewer(reasons: Iterable[Reason]) -> Tuple[Reason, ...]:
    """The reasons that come from the view, and one sentence for all the others."""
    listed = tuple(reasons)
    shown = tuple(reason for reason in listed if reason.of_the_view)
    return shown if len(shown) == len(listed) else (*shown, _OF_THE_SERVER)


@dataclass(frozen=True)
class MeasureFact:
    """One measure of a view. ``needs_sql`` is why row changes cannot maintain it; None if they can."""

    alias: str
    needs_sql: Optional[Reason] = None


@dataclass(frozen=True)
class ViewFacts:
    """What is known about a view, whatever its source."""

    needs_sql: Tuple[Reason, ...] = ()  # why row changes cannot maintain any of it
    not_held: Tuple[Reason, ...] = ()  # why the server does not hold it in memory
    measures: Tuple[MeasureFact, ...] = ()
    rules: Optional[RecordRules] = None


@dataclass(frozen=True)
class SourceFacts:
    """What is known about the database behind a table."""

    name: str
    # Why its committed changes cannot be followed one by one, now.
    exact_gaps: Tuple[Reason, ...] = ()
    # Why one statement may not read one committed state. None if it does.
    consistency_gap: Optional[Reason] = None
    billed: bool = False  # the customer pays for each read
    local: bool = False  # in this process: a read costs nobody else, and uses every core
    one_thread: bool = False  # only the thread that opened its connection can read it
    change_token: str = "none"  # "custom" | "built_in": what tells that the table changed, without reading the view
    check: Optional[Callable[[Any], Any]] = field(default=None, compare=False)  # makes it for a log (``live.checks``)
    audited: bool = False  # an exact view relies on it too, since only the changes made here are announced to it
    streamed: bool = False  # the database can tell every change, and the check has it do that for an exact view
    pending: Optional[Reason] = None  # why it does not now, though nothing else is missing: that comes by itself
    sleeps: bool = False  # only because no view needed that until now
    comparing: Comparing = Comparing()  # how it compares values
    texts: Optional["TextOrders"] = None  # and in which order it puts texts, as far as a view had to know
    # What a developer has to know, in plain words.
    notes: Tuple[str, ...] = ()
    unseen: str = ""  # and which change does not show at once, in a view that is not told every change

    def notes_for(self, mode: str) -> Tuple[str, ...]:
        """What a developer has to know about a view in this ``mode``."""
        misses_none = self.streamed and mode == EXACT
        return self.notes if misses_none or not self.unseen else (*self.notes, self.unseen)

    def awake(self) -> "SourceFacts":
        """The same, a moment after somebody opened a view."""
        return replace(self, pending=None) if self.sleeps else self

    @property
    def consistency(self) -> str:
        return "single_statement" if self.consistency_gap is None else "not_guaranteed"


@dataclass(frozen=True)
class LiveDecision:
    mode: str
    requested: str
    reasons: Tuple[Reason, ...]
    consistency: str
    measures: Tuple[MeasureFact, ...] = ()
    automatic: bool = True  # False: read only when notify_changed() asks for it
    waits: bool = False  # it becomes exact by itself, as soon as the changes of the table are told

    def _kept(self, measure: MeasureFact) -> Dict[str, Any]:
        if measure.needs_sql is not None:
            return {"id": measure.alias, "kept": "read_again", "reason": measure.needs_sql.to_dict()}
        return {"id": measure.alias, "kept": "in_memory" if self.mode == EXACT else "read_again"}

    def for_viewer(self) -> Dict[str, Any]:
        """What the viewer of the pivot may know: nothing about the server, only that it plays a part."""
        return {
            "mode": self.mode,
            "reasons": [reason.to_dict() for reason in _for_viewer(self.reasons)],
            "measures": [self._kept(measure) for measure in self.measures],
            "automatic": self.automatic,
        }

    def to_dict(self) -> Dict[str, Any]:
        """The whole decision, for the developer of the application."""
        remedies = [reason.remedy for reason in self.reasons]
        if self.mode == EXACT:
            remedies = [measure.needs_sql.remedy for measure in self.measures if measure.needs_sql is not None]
        return {
            **self.for_viewer(),
            "requested_mode": self.requested,
            "incremental_eligible": self.mode == EXACT or self.waits,
            "reasons": [reason.to_dict() for reason in self.reasons],
            "to_become_exact": list(dict.fromkeys(remedy for remedy in remedies if remedy)),
            "consistency": self.consistency,
        }


class ExactLiveUnavailable(RuntimeError):
    """``mode="exact"`` was asked for, and a condition is missing or was lost. The text is for the developer."""

    code = "exact_unavailable"

    def __init__(self, table: str, reasons: Iterable[Reason]) -> None:
        self.table = table
        self.reasons = tuple(reasons)
        super().__init__(f"Table '{table}' cannot be kept exact: " + "; ".join(
            f"{reason.detail} ({reason.remedy})" if reason.remedy else reason.detail for reason in self.reasons))

    def for_viewer(self) -> str:
        return "This table cannot be kept exact: " + "; ".join(reason.detail for reason in _for_viewer(self.reasons))


_REFRESH_ASKED = Reason(
    "configured_refresh", "configure_live() asks for refresh mode",
    "Call configure_live() with mode='auto' or mode='exact'")
_NOT_AUTOMATIC = Reason(
    "automatic_refresh_off",
    "Each read of this database is billed, so the view is read again only when notify_changed() is called. "
    "Call configure_live() to have it read at an interval")


def decide(policy: LivePolicy, view: ViewFacts, source: SourceFacts) -> LiveDecision:
    """The mode of one view, and every reason that keeps it from being exact."""
    whole_view = [*view.not_held, *view.needs_sql, *source.exact_gaps]
    if policy.mode == "refresh":
        whole_view.insert(0, _REFRESH_ASKED)
    by_sql = list(dict.fromkeys(m.needs_sql for m in view.measures if m.needs_sql is not None))
    can_be = not whole_view and (policy.mode == "auto" or not by_sql)
    if can_be and source.pending is None:
        return LiveDecision(EXACT, policy.mode, (), source.consistency, view.measures)
    if can_be and source.pending is not None:
        reasons = [source.pending]
    else:
        own = len(whole_view) - len(source.exact_gaps)
        reasons = [*whole_view[:own], *by_sql, *whole_view[own:]]
    if policy.mode == "exact":
        return LiveDecision(UNAVAILABLE, policy.mode, tuple(reasons), source.consistency, view.measures, waits=can_be)
    automatic = policy.configured or not source.billed
    if not automatic:
        reasons.append(_NOT_AUTOMATIC)
    if source.consistency_gap is not None:
        reasons.append(source.consistency_gap)
    return LiveDecision(RELOAD if view.not_held else REFRESH, policy.mode, tuple(reasons), source.consistency,
                        view.measures, automatic, waits=can_be)


def token_failed(why: str) -> Reason:
    return Reason(
        "change_token_failed", f"The change token failed, so the view is read at an interval: {why}",
        "Let change_token return a value that is different after each change of the table")


def _of_the_view(code: str, detail: str, remedy: str) -> Reason:
    return Reason(code, detail, remedy, of_the_view=True)


def too_many_groups(limit: int) -> Reason:
    return _of_the_view(
        "too_many_groups", f"The view has more than {limit} cells, so the server does not hold it in memory",
        "Group by fewer or shorter fields, or filter the view")


def _names(names: Iterable[str]) -> str:
    return ", ".join(f"'{name}'" for name in names)


def _measure_facts(measures: Iterable[Any]) -> Tuple[MeasureFact, ...]:
    listed = list(measures)
    _, _, by_sql = split_live_measures(listed)
    facts = []
    for measure in listed:
        if measure.alias.startswith(HIDDEN_MEASURE_PREFIX):
            continue
        reason = None
        if measure.alias in by_sql:
            aggregate = str(measure.agg or "sum").strip().upper().replace("_", " ")
            if classify_measure(measure)[0] == MeasureAlgebraClass.POST_AGG_FORMULA:
                used = sorted(formula_references(measure, listed) & by_sql)
                reason = _of_the_view("uses_sql_measure", f"'{measure.alias}' uses {_names(used)}",
                                      f"Remove {_names(used)} from the formula '{measure.alias}'")
            elif measure.filter_condition:
                reason = _of_the_view("measure_condition", "A measure with its own filter requires SQL evaluation",
                                      "Filter the view, not the measure")
            else:
                reason = _of_the_view("measure_needs_sql", f"{aggregate} requires SQL evaluation",
                                      f"Remove the {aggregate} measure")
        facts.append(MeasureFact(measure.alias, reason))
    return tuple(facts)


def _held(dtype: Any) -> bool:
    """Whether a group can be named by a value of this type (``CanonicalScalarCodec``)."""
    return bool(dtype.is_string() or dtype.is_numeric() or dtype.is_boolean() or dtype.is_date()
                or dtype.is_timestamp() or dtype.is_binary())


def _by_collation(spec: Any, schema: Any, by_sql: Iterable[str], comparing: Comparing) -> FrozenSet[str]:
    """The columns of which this view needs something that the collation of a text decides, or how its number was
    written: their smallest or largest text, or the group of a decimal without a declared scale."""
    if not comparing.by_collation:
        return frozenset()
    extrema = {field_of(m) for m in spec.measures or []
               if m.alias not in by_sql and str(m.agg).strip().lower() in ("min", "max")}
    return frozenset(name for name, dtype in schema.items() if (
        dtype.is_string() and name in extrema
        or dtype.is_decimal() and dtype.scale is None and name in (*(spec.rows or []), *(spec.columns or []))))


def view_facts(spec: Any, schema: Any, grant: Any, comparing: Comparing = Comparing()) -> ViewFacts:
    """What the view's definition alone tells. ``schema`` is the table's Ibis schema, and ``comparing`` how its database
    compares values.

    A view that the main table refuses is refused here, for the same reasons.
    """
    from ..transport.core_bridge import view_query

    if spec.own_rows:
        return ViewFacts(not_held=(_of_the_view(
            "own_rows", f"The server does not hold the rows of a {spec.own_rows} in memory",
            "Show the view as a pivot"),))
    query, measures = view_query(spec, schema), _measure_facts(spec.measures or [])
    grouped = [*(spec.rows or []), *(spec.columns or [])]
    unheld = [name for name in grouped if name in schema and not _held(schema[name])]
    not_held: List[Reason] = []
    if unheld:
        not_held.append(_of_the_view("group_type", f"The server does not hold groups by {_names(unheld)} in memory",
                                     "Group by columns of text, numbers, dates or booleans"))
    if query.unpivot is not None:
        not_held.append(_of_the_view("measure_axis", "The server does not hold measures on an axis in memory",
                                     "Show the measures as columns"))
    if query.ragged is not None:
        not_held.append(_of_the_view("unbalanced_groups", "The server does not hold unbalanced groups in memory",
                                     "Turn off unbalanced groups"))
    if not_held:
        return ViewFacts(not_held=tuple(not_held), measures=measures)
    gaps: List[Reason] = []
    if query.categories:
        gaps.append(_of_the_view("custom_dimensions", "Custom categories are computed by the database",
                                 "Remove the custom categories"))
    if query.measure_filters:
        totals = _names(dict.fromkeys(f.measure for f in query.measure_filters))
        gaps.append(_of_the_view("filter_on_value", f"Only the database can apply a filter on the values of {totals}",
                                 f"Remove the filter on {totals}"))
    if gaps:
        return ViewFacts(tuple(gaps), measures=measures)
    by_sql = {fact.alias for fact in measures if fact.needs_sql is not None}
    used = set(grouped)
    used.update(name for m in spec.measures or [] if m.alias not in by_sql and str(m.agg or "sum").lower() != "formula"
                for name in (field_of(m), m.weighted_field) if name)
    comparing = comparing._replace(by_sql=comparing.by_sql | _by_collation(spec, schema, by_sql, comparing))
    rules = record_rules(schema, query.filters, grant, used, comparing)
    if rules.columns:
        gaps.append(_of_the_view("column_needs_sql",
                                 f"Only the database compares the values of {_names(rules.columns)}",
                                 "Use columns of text, numbers, dates or booleans"))
    if rules.filters:
        gaps.append(_of_the_view("filter_needs_sql",
                                 f"Only the database can apply the filter on {_names(rules.filters)}",
                                 f"Remove or simplify the filter on {_names(rules.filters)}"))
    if rules.grant:
        gaps.append(Reason("access_rule_needs_sql", "Only the database can apply this viewer's row access rule"))
    return ViewFacts(tuple(gaps), measures=measures, rules=rules)
