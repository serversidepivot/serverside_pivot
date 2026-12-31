"""The figures of a live view, from the statistics of its groups.

``SufficientStatCell``   what one measure needs in one (group, pivot column) to count one more row, or one less
``ExactMeasureEngine``   the figures of a group: its measures, its formulas and, among its siblings, running figures
``GroupValues``          those of many groups, with their percentages
``compute_measure_diff`` the difference between two figures, by the rules of their measure
"""

from __future__ import annotations

from dataclasses import dataclass, field
from decimal import Context, Decimal, Inexact, InvalidOperation
import math
import re
from typing import Any, Dict, Iterable, List, Mapping, Optional, Sequence, Set, Tuple

try:
    from enum import StrEnum
except ImportError:  # Python 3.10
    from enum import Enum

    class StrEnum(str, Enum):
        __str__ = str.__str__
        __format__ = str.__format__

from ..core.identity import GRAND_TOTAL_CANONICAL_PATH, CanonicalPathCodec  # noqa: E402
from ..core.rejection import RequestRejected  # noqa: E402
from ..core.shares import share_of, whole  # noqa: E402
from ..planner.expression_parser import SafeExpressionParser  # noqa: E402
from ..types.pivot_spec import Measure, PivotSpec, sort_rules  # noqa: E402

ROW_TOTAL_COL_KEY = "__RowTotal__"

_BRACKET_REF_RE = re.compile(r"\[([^\]]+)\]")
_IDENTIFIER_RE = re.compile(r"[A-Za-z_][A-Za-z0-9_]*")
# Measures that only feed a formula. They are computed and never shown.
HIDDEN_MEASURE_PREFIX = "__live_ref__"
_EXTENSIVE_AGGS = frozenset({"sum", "count"})
_ALGEBRAIC_AGGS = frozenset({"sum", "count", "avg", "weighted_avg", "wavg", "weighted_mean"})
_EXTREMA_AGGS = frozenset({"min", "max"})
_WAVG_AGGS = frozenset({"weighted_avg", "wavg", "weighted_mean"})
_FORMULA_AGGS = frozenset({"formula"})

# Window measures over the children of one node. ``running_avg`` is the average from the first sibling on.
_SIBLING_WINDOWS = {
    "rank": "rank", "dense_rank": "dense_rank", "cumulative": "sum", "cumulative_sum": "sum", "running_sum": "sum",
    "running_avg": "avg", "moving_avg": "avg",
}


class MeasureAlgebraClass(StrEnum):
    ADDITIVE_ALGEBRAIC = "additive_algebraic"
    EXTREMA_MONOTONIC = "extrema_monotonic"
    POST_AGG_FORMULA = "post_agg_formula"
    HOLISTIC_SQL_ONLY = "holistic_sql_only"


class AmbiguousColumn(RequestRejected):
    """Two pivot columns have one name (values that contain ``|``), so their cells cannot be told apart."""


# The key of the pivot column whose value is an empty text. "" is the key of a view without pivot columns.
EMPTY_TEXT_COLUMN = "\0"


def column_prefix(col_key: str) -> str:
    """What precedes a measure's name in the output columns of ``col_key``."""
    if col_key == EMPTY_TEXT_COLUMN:
        return "_"
    return col_key if col_key in ("", ROW_TOTAL_COL_KEY) else f"{col_key}_"


class PivotColumns:
    """The names of the pivot columns, which are those of the main table: ``str`` of each value, joined by ``|``."""

    def __init__(self, fields: Sequence[str]) -> None:
        self._fields = list(fields)
        self.members: Dict[str, Tuple[Any, ...]] = {}
        self._names: Dict[Tuple[Any, ...], str] = {(): ""}

    def key(self, row: Mapping[str, Any]) -> str:
        """The name of the row's column."""
        return self.name(tuple(row.get(name) for name in self._fields))

    def name(self, member: Tuple[Any, ...]) -> str:
        """The name of the column of ``member``. Two columns with one name are refused, as in the main table."""
        name = self._names.get(member)
        if name is None:
            from ..transport.core_bridge import legacy_column_key

            name = legacy_column_key(member) or EMPTY_TEXT_COLUMN
            if self.members.setdefault(name, member) != member:
                raise AmbiguousColumn(f"core does not support: ambiguous pivot column key {name!r}")
            self._names[member] = name
        return name


class DependencyScope(StrEnum):
    SCOPE_SELF = "scope_self"
    SCOPE_ROW_TOTAL = "scope_row_total"
    SCOPE_GRAND_TOTAL = "scope_grand_total"
    SCOPE_PARENT = "scope_parent"
    SCOPE_GLOBAL_RANK = "scope_global_rank"


# These are divided by another figure.
_PERCENTAGES = {DependencyScope.SCOPE_ROW_TOTAL, DependencyScope.SCOPE_GRAND_TOTAL, DependencyScope.SCOPE_PARENT}


def normalize_numeric(value: Any) -> Any:
    """Normalize NaN -> None and -0.0 -> 0.0 while preserving exact Decimal/int."""
    if value is None or isinstance(value, bool):
        return value
    if isinstance(value, Decimal):
        if value.is_nan() or value.is_infinite():
            return None
        return Decimal(0) if value == 0 else value
    if isinstance(value, float):
        if not math.isfinite(value):
            return None
        return 0.0 if value == 0.0 else value
    return value


def _decimal_scale(value: Decimal) -> int:
    exp = value.as_tuple().exponent
    if isinstance(exp, int) and exp < 0:
        return abs(exp)
    return 0


def encode_wire_value(value: Any) -> Any:
    """Encode scalar for JSON wire transport preserving authoritative Decimal exactness.

    Decimals serialize as `{"__decimal__": "<exact string>", "scale": <int>}`.
    No float is emitted as an authoritative decimal value.
    """
    normalized = normalize_numeric(value)
    if normalized is None:
        return None
    if isinstance(normalized, Decimal):
        return {
            "__decimal__": format(normalized, "f"),
            "scale": _decimal_scale(normalized),
        }
    return normalized


def decode_wire_value(value: Any) -> Any:
    """Decode wire value back into exact Python Decimal / int / float / str / None."""
    if isinstance(value, Mapping) and "__decimal__" in value:
        return Decimal(str(value["__decimal__"]))
    return normalize_numeric(value)


def values_equal(left: Any, right: Any, *, float_tol: float = 1e-12) -> bool:
    """Exact equality for None/Decimal/int/str and tolerance-aware check for floats."""
    a = normalize_numeric(left)
    b = normalize_numeric(right)
    if a is None and b is None:
        return True
    if a is None or b is None:
        return False
    if isinstance(a, Decimal) or isinstance(b, Decimal):
        try:
            da = a if isinstance(a, Decimal) else Decimal(str(a))
            db = b if isinstance(b, Decimal) else Decimal(str(b))
            return da == db
        except (InvalidOperation, ValueError):
            return False
    if isinstance(a, float) and isinstance(b, float):
        return math.isclose(a, b, rel_tol=float_tol, abs_tol=float_tol)
    return a == b


# It adds decimals up without losing a digit, or raises. Infinity minus infinity is no number.
_NO_DIGIT_LOST = Context(prec=100, traps=[Inexact])


def _decimal_add(a: Any, b: Any, *, subtract: bool = False) -> Decimal:
    da = a if isinstance(a, Decimal) else Decimal(str(a))
    db = b if isinstance(b, Decimal) else Decimal(str(b))
    try:
        return _NO_DIGIT_LOST.subtract(da, db) if subtract else _NO_DIGIT_LOST.add(da, db)
    except Inexact:  # they are very far apart
        exponent = min(int(da.as_tuple().exponent), int(db.as_tuple().exponent))
        context = Context(prec=max(da.adjusted(), db.adjusted()) - exponent + 2)
        return context.subtract(da, db) if subtract else context.add(da, db)


def _add_exact(a: Any, b: Any) -> Any:
    if isinstance(a, Decimal) or isinstance(b, Decimal):
        return _decimal_add(a, b)
    return a + b


def _sub_exact(a: Any, b: Any) -> Any:
    if isinstance(a, Decimal) or isinstance(b, Decimal):
        return _decimal_add(a, b, subtract=True)
    return a - b


def _div_exact(a: Any, b: Any) -> Any:
    if isinstance(a, Decimal) or isinstance(b, Decimal):
        da = a if isinstance(a, Decimal) else Decimal(str(a))
        db = b if isinstance(b, Decimal) else Decimal(str(b))
        if db == 0:
            return None
        return da / db
    if b == 0:
        return None
    return a / b


def numeric_magnitude(value: Any) -> Any:
    """The absolute value, keeping all the digits of a decimal."""
    return value.copy_abs() if isinstance(value, Decimal) else abs(value)


def numeric_opposite(value: Any) -> Any:
    """The value with the other sign, keeping all the digits of a decimal."""
    return value.copy_negate() if isinstance(value, Decimal) else -value


def numeric_change(current: Any, previous: Any) -> Tuple[Any, Optional[float]]:
    """The difference of two numbers and its fraction of the magnitude of the earlier one."""
    delta = _sub_exact(current, previous)
    ratio = _div_exact(delta, numeric_magnitude(previous))
    return delta, None if ratio is None else float(ratio)


def _is_zero(value: Any) -> bool:
    v = normalize_numeric(value)
    if v is None or isinstance(v, bool):
        return False
    if isinstance(v, Decimal):
        return v == 0
    if isinstance(v, (int, float)):
        return v == 0
    return False


def _zero_like(reference: Any) -> Any:
    if isinstance(reference, Decimal):
        return Decimal(0)
    if isinstance(reference, int) and not isinstance(reference, bool):
        return 0
    return 0.0


@dataclass(frozen=True)
class MeasureDiffResult:
    """Authoritative variance tuple for one cell under measure-specific diff rules."""

    current: Any
    baseline: Any
    delta: Any
    pct_delta: Optional[float]
    delta_unit: str = "abs"  # "abs" | "pp"
    changed: bool = False

    def to_wire_dict(self) -> Dict[str, Any]:
        return {
            "current": encode_wire_value(self.current),
            "baseline": encode_wire_value(self.baseline),
            "delta": encode_wire_value(self.delta),
            "pctDelta": self.pct_delta,
            "deltaUnit": self.delta_unit,
            "changed": self.changed,
        }


def compute_measure_diff(
    current: Any,
    baseline: Any,
    *,
    agg: str,
    diff_status: str = "modified",
    value_format: Optional[str] = None,
) -> MeasureDiffResult:
    """Compute exact variance obeying extensive vs. intensive removed-group rules.

    Contract:
    - Removed group (`diff_status == "removed"`):
      - SUM / COUNT: current=0, delta=-baseline, pctDelta=-1.0 (if baseline != 0 else None)
      - AVG / WAVG / MIN / MAX / Formula: current=None, delta=None, pctDelta=None
    - Added group (`diff_status == "added"`):
      - SUM / COUNT: baseline=0 (display None), delta=current, pctDelta=None
      - AVG / WAVG / MIN / MAX / Formula: baseline=None, delta=None, pctDelta=None
    - 0 -> 0: delta=0, pctDelta=None (undefined denominator; never fake 0.0%)
    - 0 -> X (X != 0): delta=X, pctDelta=None
    - Percent-formatted measure: delta_unit="pp"
    """
    norm_agg = str(agg or "sum").strip().lower()
    is_extensive = norm_agg in _EXTENSIVE_AGGS
    delta_unit = "pp" if str(value_format or "").strip().lower() == "percent" else "abs"
    cur = normalize_numeric(current)
    base = normalize_numeric(baseline)

    if diff_status == "removed":
        if is_extensive:
            effective_cur = _zero_like(base) if base is not None else 0
            if base is None:
                return MeasureDiffResult(
                    current=effective_cur,
                    baseline=None,
                    delta=None,
                    pct_delta=None,
                    delta_unit=delta_unit,
                    changed=False,
                )
            delta = _sub_exact(effective_cur, base)
            pct = -1.0 if not _is_zero(base) else None
            return MeasureDiffResult(
                current=effective_cur,
                baseline=base,
                delta=delta,
                pct_delta=pct,
                delta_unit=delta_unit,
                changed=not _is_zero(base),
            )
        return MeasureDiffResult(
            current=None,
            baseline=base,
            delta=None,
            pct_delta=None,
            delta_unit=delta_unit,
            changed=base is not None,
        )

    if diff_status == "added":
        if is_extensive:
            return MeasureDiffResult(
                current=cur,
                baseline=None,
                delta=cur,
                pct_delta=None,
                delta_unit=delta_unit,
                changed=cur is not None and not _is_zero(cur),
            )
        return MeasureDiffResult(
            current=cur,
            baseline=None,
            delta=None,
            pct_delta=None,
            delta_unit=delta_unit,
            changed=cur is not None,
        )

    if cur is None or base is None:
        return MeasureDiffResult(
            current=cur,
            baseline=base,
            delta=None,
            pct_delta=None,
            delta_unit=delta_unit,
            changed=not values_equal(cur, base),
        )

    if not isinstance(cur, (int, float, Decimal)) or not isinstance(base, (int, float, Decimal)):
        return MeasureDiffResult(
            current=cur,
            baseline=base,
            delta=None,
            pct_delta=None,
            delta_unit=delta_unit,
            changed=not values_equal(cur, base),
        )

    delta, pct_delta = numeric_change(cur, base)
    return MeasureDiffResult(
        current=cur,
        baseline=base,
        delta=delta,
        pct_delta=pct_delta,
        delta_unit=delta_unit,
        changed=not _is_zero(delta),
    )


def classify_measure(measure: Measure) -> Tuple[MeasureAlgebraClass, DependencyScope]:
    """Classify a Measure into its algebraic class and cross-node dependency scope."""
    agg = str(getattr(measure, "agg", None) or "sum").strip().lower()
    window_fn = str(getattr(measure, "window_func", None) or "").strip().lower()
    formula_expr = getattr(measure, "formula", None) or getattr(measure, "expression", None)

    scope = DependencyScope.SCOPE_SELF
    if agg in _FORMULA_AGGS or formula_expr:
        # Formulas read values before windows, and take no window of their own, as in the main table.
        return MeasureAlgebraClass.POST_AGG_FORMULA, scope
    if measure.share is not None:
        scope = DependencyScope.SCOPE_ROW_TOTAL if measure.share == "row" else DependencyScope.SCOPE_GRAND_TOTAL
    elif window_fn == "percent_of_parent":
        scope = DependencyScope.SCOPE_PARENT
    elif window_fn in _SIBLING_WINDOWS:
        scope = DependencyScope.SCOPE_GLOBAL_RANK

    if getattr(measure, "filter_condition", None):
        # Row deltas are not tested against a measure's own condition; SQL applies it exactly.
        return MeasureAlgebraClass.HOLISTIC_SQL_ONLY, scope
    if agg in _ALGEBRAIC_AGGS:
        return MeasureAlgebraClass.ADDITIVE_ALGEBRAIC, scope
    if agg in _EXTREMA_AGGS:
        return MeasureAlgebraClass.EXTREMA_MONOTONIC, scope
    return MeasureAlgebraClass.HOLISTIC_SQL_ONLY, scope


def value_of_no_rows(measure: Measure) -> Optional[int]:
    """A pivot cell without rows: a count is 0 and anything else is NULL, as in the main table."""
    return 0 if str(measure.agg or "sum").strip().lower() in {"count", "count_distinct", "distinct_count"} else None


def formula_references(measure: Measure, measures: Sequence[Measure]) -> Set[str]:
    """Aliases of the measures that a formula reads: ``[alias]``, ``alias`` or the name of a measured field.

    A formula over displayed columns reads ``[column id]``, which ends with the alias of its measure.
    """
    expression = str(getattr(measure, "formula", None) or getattr(measure, "expression", None) or "")
    tokens = [token.strip() for token in _BRACKET_REF_RE.findall(expression)]
    if measure.formula_scope == "columns":
        return {m.alias for m in measures if any(
            token == m.alias or token.endswith(f"_{m.alias}") for token in tokens)} - {measure.alias}
    tokens += _IDENTIFIER_RE.findall(_BRACKET_REF_RE.sub(" ", expression))
    by_name: Dict[str, str] = {}
    for m in measures:
        by_name.setdefault(m.alias.lower(), m.alias)
        by_name.setdefault(_formula_identifier(m.alias).lower(), m.alias)
    for m in measures:
        if m.field:
            by_name.setdefault(m.field.lower(), m.alias)
            by_name.setdefault(_formula_identifier(m.field).lower(), m.alias)
    return {by_name[token.lower()] for token in tokens if token.lower() in by_name} - {measure.alias}


def _is_running(measure: Measure) -> bool:
    """Whether the figure of a row is made from the rows before it, so that it depends on their order."""
    return _SIBLING_WINDOWS.get(str(measure.window_func or "").strip().lower()) in {"sum", "avg"}


def split_live_measures(measures: Sequence[Measure]) -> Tuple[List[Measure], List[Measure], Set[str]]:
    """Separate what row deltas can maintain from what needs SQL.

    Returns ``(incremental, deferred, deferred_aliases)``. ``deferred`` also has the measures that the
    deferred formulas read, so that a formula and its inputs are evaluated over the same rows, and every
    measure beside a running figure: the rows that it runs over can be in the order of any of them.
    """
    by_alias = {m.alias: m for m in measures}
    refs = {
        m.alias: formula_references(m, measures) for m in measures
        if classify_measure(m)[0] == MeasureAlgebraClass.POST_AGG_FORMULA
    }
    aliases = {m.alias for m in measures if classify_measure(m)[0] == MeasureAlgebraClass.HOLISTIC_SQL_ONLY}
    while True:
        dependents = {alias for alias, used in refs.items() if used & aliases} - aliases
        if not dependents:
            break
        aliases |= dependents
    needed = set(by_alias) if any(_is_running(by_alias[alias]) for alias in aliases) else set(aliases)
    pending = list(needed)
    while pending:
        for used in refs.get(pending.pop(), ()):
            if used in by_alias and used not in needed:
                needed.add(used)
                pending.append(used)
    return (
        [m for m in measures if m.alias not in aliases],
        [m for m in measures if m.alias in needed],
        aliases,
    )


def shows_row_totals(spec: PivotSpec) -> bool:
    """Whether the view has a total column beside its pivot columns."""
    config = getattr(spec, "pivot_config", None)
    return bool(spec.columns) and bool(getattr(config, "include_totals_column", False))


def reads_row_totals(spec: PivotSpec) -> bool:
    """Whether the values over all pivot columns are read: to show them, or because only the database can compute one
    that the rows are ordered by or that a cell is a share of."""
    if shows_row_totals(spec) or not spec.columns:
        return shows_row_totals(spec)
    by_database = split_live_measures(spec.measures or [])[2]
    totals = {f"{ROW_TOTAL_COL_KEY}{alias}" for alias in by_database}
    return any(m.alias in by_database and m.share in ("total", "row") for m in spec.measures or []) or any(
        rule.get("field", rule.get("id")) in totals for rule in sort_rules(spec))


def aggregation_of(measure: Measure) -> str:
    """The measure's aggregation under one name."""
    agg = str(measure.agg or "sum").strip().lower()
    return "weighted_avg" if agg in _WAVG_AGGS else agg


def field_of(measure: Measure) -> Optional[str]:
    """The column that the measure reads; None if it counts the rows."""
    return None if measure.field in (None, "*") else measure.field


def average_scale(measure: Measure, schema: Any) -> Optional[int]:
    """How many digits the main table gives an average of decimals; None for other measures."""
    dtype = schema[measure.field] if aggregation_of(measure) == "avg" else None
    if dtype is None or not dtype.is_decimal() or dtype.scale is None:
        return None
    from ..core.physical.lowering import widened_decimal_scale

    return widened_decimal_scale(dtype.precision, int(dtype.scale))


# An addition of doubles loses up to 2**-53 of the result. The first nine digits of a sum are to be right.
_LOST_BY_ONE = 2.0**-53 / 1e-9
_LOST_AT_MOST = 2.0**-10  # by many: the losses go both ways
_ROUNDED_DOWN = 1 - 2.0**-52


@dataclass(slots=True)
class RunningSum:
    """A sum that values can be taken out of again. It is exact for whole numbers and decimals.

    A sum of doubles loses digits. ``carry`` keeps those that are lost here, so a value that comes and goes leaves no
    trace. Those that the database lost, when it added up what it read, stay lost. Neither can be seen, unless there
    were much larger values than those that are left: then only the database can tell the sum.
    """

    amount: Any = 0
    carry: float = 0.0
    size: float = field(default=0.0, compare=False)  # of the doubles without their signs, or a little less
    least: float = field(default=0.0, compare=False)  # with a smaller size, only the database can tell the sum
    others: Optional[int] = field(default=0, compare=False)  # how many doubles are not zero; None if it is not known

    def was_read(self, size: Optional[float], count: int) -> None:
        """The database added the amount up, from ``count`` doubles of this ``size``."""
        self.size = size or 0.0
        self.least = self.size * min(_LOST_AT_MOST, count * _LOST_BY_ONE)
        self.others = None if self.size else 0

    @property
    def is_known(self) -> bool:
        return not self.size < self.least

    @property
    def total(self) -> Any:
        return self.amount + self.carry if isinstance(self.amount, float) else self.amount

    def plus(self, value: Any) -> None:
        if not isinstance(value, float) and not isinstance(self.amount, float):
            self.amount = _add_exact(self.amount, value)
            return
        value = float(value)
        if value and self.others is not None:
            self.others += 1
        self._add_double(value, abs(value))

    def minus(self, value: Any) -> None:
        if not isinstance(value, float) and not isinstance(self.amount, float):
            self.amount = _sub_exact(self.amount, value)
            return
        value = float(value)
        if value and self.others is not None:
            self.others -= 1
        if self.others == 0:  # only zeros are left
            self.clear(0.0)
            return
        self._add_double(-value, -abs(value))
        if not math.isfinite(self.amount) or not math.isfinite(self.size):
            # Infinity minus infinity does not tell what the other values add up to.
            self.size, self.least = 0.0, math.inf

    def join(self, other: "RunningSum") -> None:
        """Add up what ``other`` adds up too."""
        if not isinstance(other.amount, float) and not isinstance(self.amount, float):
            self.amount = _add_exact(self.amount, other.amount)
            return
        self._add_double(float(other.amount), other.size)
        self.carry += other.carry
        self.least += other.least
        self.others = None if self.others is None or other.others is None else self.others + other.others

    def clear(self, amount: Any = 0) -> None:
        self.amount, self.carry, self.size, self.least, self.others = amount, 0.0, 0.0, 0.0, 0

    def _add_double(self, value: float, size: float) -> None:
        self.size = (self.size + size) * _ROUNDED_DOWN
        before = float(self.amount)
        self.amount = added = before + value
        if math.isfinite(added):
            back = added - before
            self.carry += (before - (added - back)) + (value - back)
        else:
            self.carry = 0.0


@dataclass(slots=True)
class SufficientStatCell(RunningSum):
    """The statistics of one measure in one (group, pivot column): what it takes to add and to remove values.

    It is itself the sum of the values, or of the values times their weights: a view has thousands of cells, and one
    object each is enough.
    """

    agg: str = "sum"
    nn_count: int = 0  # how many values
    weights: Optional[RunningSum] = None
    extremum: Any = None
    is_bound: bool = False  # the extremum was taken out: no other value is beyond it, but which one is next is unknown
    scale: Optional[int] = None  # digits after the point in an average of decimals
    inputs: Any = None  # the fingerprint of the values, as long as they are those that the database read

    @classmethod
    def empty(cls, agg: str, scale: Optional[int] = None) -> "SufficientStatCell":
        return cls(agg=agg, scale=scale, weights=RunningSum() if agg == "weighted_avg" else None)

    def clone(self) -> "SufficientStatCell":
        weights = self.weights
        return SufficientStatCell(
            self.amount, self.carry, self.size, self.least, self.others, self.agg, self.nn_count,
            None if weights is None else RunningSum(
                weights.amount, weights.carry, weights.size, weights.least, weights.others),
            self.extremum, self.is_bound, self.scale, self.inputs)

    @property
    def lost(self) -> bool:
        """Whether only the database can tell the value now."""
        return self.is_bound or not self.is_known or (self.weights is not None and not self.weights.is_known)

    def add(self, value: Any, weight: Any = None) -> None:
        """One more row. NULL is no value, and neither is a value without its weight."""
        if value is None or (weight is None and self.agg == "weighted_avg"):
            return
        self.nn_count += 1
        self.inputs = None
        if self.agg in _EXTREMA_AGGS:
            if self.extremum is None or (value <= self.extremum if self.agg == "min" else value >= self.extremum):
                self.extremum, self.is_bound = value, False  # beyond the bound of all others
        elif self.weights is not None:  # in doubles, as the database computes it
            self.plus(float(value) * float(weight))
            self.weights.plus(float(weight))
        elif self.agg != "count":
            self.plus(value)

    def remove(self, value: Any, weight: Any = None) -> None:
        """One row less, which was counted before."""
        if value is None or (weight is None and self.agg == "weighted_avg"):
            return
        self.nn_count -= 1
        self.inputs = None
        if self.nn_count <= 0:  # nothing is left, so nothing is unknown
            self.nn_count, self.extremum, self.is_bound = 0, None, False
            self.clear()
            if self.weights is not None:
                self.weights.clear()
        elif self.agg in _EXTREMA_AGGS:
            if value <= self.extremum if self.agg == "min" else value >= self.extremum:
                self.is_bound = True
        elif self.weights is not None:
            self.minus(float(value) * float(weight))
            self.weights.minus(float(weight))
        elif self.agg != "count":
            self.minus(value)

    def absorb(self, other: "SufficientStatCell") -> None:
        """Count the values of ``other`` too."""
        if other.nn_count <= 0:
            return
        if self.agg in _EXTREMA_AGGS:
            pick = min if self.agg == "min" else max
            self.extremum = other.extremum if self.extremum is None else pick(self.extremum, other.extremum)
            self.is_bound = self.is_bound or other.is_bound
        elif self.agg != "count":
            self.join(other)
            if self.weights is not None and other.weights is not None:
                self.weights.join(other.weights)
        if self.nn_count == 0:
            self.inputs = other.inputs
        elif self.inputs is not None:
            self.inputs = None if other.inputs is None else self.inputs + other.inputs
        self.nn_count += other.nn_count

    def value(self) -> Any:
        if self.agg == "count":
            return self.nn_count
        if self.nn_count <= 0 or self.lost:
            return None
        if self.agg in _EXTREMA_AGGS:
            return normalize_numeric(self.extremum)
        if self.agg == "sum":
            return normalize_numeric(self.total)
        if self.weights is None:
            return normalize_numeric(_average(self.total, self.nn_count, self.scale))
        weight = self.weights.total
        return normalize_numeric(self.total / weight) if weight else None


def _average(total: Any, count: int, scale: Optional[int]) -> Any:
    """``total / count`` as the main table computes it: decimals keep ``scale`` digits, half away from zero."""
    if not isinstance(total, Decimal) or not total.is_finite():
        return float(total) / count
    if scale is None:
        return total / count
    numerator, divisor = total.as_integer_ratio()
    divisor *= count
    units = (2 * abs(numerator) * 10**scale + divisor) // (2 * divisor)
    return Decimal((int(numerator < 0), tuple(map(int, str(units))), -scale))


@dataclass(slots=True)
class DatabaseValue:
    """The value of a measure that only the database can compute. Row changes cannot maintain it."""

    amount: Any
    nn_count: int = 1  # of the values that it is made from, if it has a fingerprint of them
    inputs: Any = None

    def value(self) -> Any:
        return normalize_numeric(self.amount)


@dataclass(slots=True)
class GroupSufficientStats:
    """One group of a view, over all its levels, with the cells of its measures."""

    canonical_path: str
    path_values: Tuple[Any, ...]
    row_count: int = 0
    # Keyed by (pivot column, measure alias). The pivot column is "" in a view without column fields.
    cells: Dict[Tuple[str, str], Any] = field(default_factory=dict)
    parent_path: Optional[str] = None  # None for the grand total
    column_rows: Optional[Dict[str, int]] = None  # rows per pivot column: only the grand total has them

    def child(self, value: Any) -> "GroupSufficientStats":
        """The group of ``value`` below this one, still without rows."""
        return GroupSufficientStats(
            CanonicalPathCodec.child(self.canonical_path, value), (*self.path_values, value),
            parent_path=self.canonical_path)

    def display_path(self) -> str:
        return CanonicalPathCodec.display_path(self.path_values)


def _formula_identifier(raw_name: str) -> str:
    return re.sub(r"[^A-Za-z0-9_]", "_", str(raw_name).strip())


class CrossNodeDependencyGraph:
    """Classifies formulas and window functions to propagate cross-node invalidations."""

    def __init__(self, measures: Sequence[Measure]) -> None:
        self.measures: List[Measure] = list(measures)
        self.by_alias: Dict[str, Measure] = {m.alias: m for m in self.measures}
        self.algebra_class: Dict[str, MeasureAlgebraClass] = {}
        self.scope: Dict[str, DependencyScope] = {}
        self.formula_deps: Dict[str, Set[str]] = {}
        self.formula_order: List[str] = []
        # The formulas that read a measure, by themselves or through another formula.
        self.readers: Dict[str, Set[str]] = {m.alias: set() for m in self.measures}
        self._parser = SafeExpressionParser()

        for m in self.measures:
            alg_cls, dep_scope = classify_measure(m)
            self.algebra_class[m.alias] = alg_cls
            self.scope[m.alias] = dep_scope
            if alg_cls == MeasureAlgebraClass.POST_AGG_FORMULA:
                self.formula_deps[m.alias] = formula_references(m, self.measures)

        # Topological sort of formulas.
        visited: Set[str] = set()
        visiting: Set[str] = set()

        def visit(alias: str) -> None:
            if alias in visited or alias in visiting:
                return
            visiting.add(alias)
            for dep in self.formula_deps.get(alias, ()):
                if dep in self.formula_deps:
                    visit(dep)
            visiting.discard(alias)
            visited.add(alias)
            if alias in self.formula_deps:
                self.formula_order.append(alias)

        for m in self.measures:
            if m.alias in self.formula_deps:
                visit(m.alias)

        inputs: Dict[str, Set[str]] = {}
        for alias in self.formula_order:  # what a formula reads comes before it
            inputs[alias] = {*self.formula_deps[alias]}.union(
                *(inputs.get(used, ()) for used in self.formula_deps[alias]))
            for used in inputs[alias]:
                self.readers[used].add(alias)

    def evaluate_formula(self, alias: str, scalar_map: Mapping[str, Any]) -> Any:
        measure = self.by_alias.get(alias)
        if measure is None:
            return None
        raw_expr = str(getattr(measure, "formula", None) or getattr(measure, "expression", None) or "").strip()
        if not raw_expr:
            return None

        context: Dict[str, Any] = {}
        for key, val in scalar_map.items():
            safe_key = _formula_identifier(key)
            context[safe_key] = val
            # Also bind by underlying field name if unambiguous.
            m = self.by_alias.get(key)
            if m is not None and m.field:
                context.setdefault(_formula_identifier(m.field), val)

        def _replace_ref(match: re.Match[str]) -> str:
            token = match.group(1).strip()
            safe = _formula_identifier(token)
            if safe not in context:
                # Try matching measure alias or field case-insensitively.
                lowered = token.lower()
                for m in self.measures:
                    if m.alias.lower() == lowered or (m.field and m.field.lower() == lowered):
                        context[safe] = scalar_map.get(m.alias)
                        break
            return safe

        compiled = _BRACKET_REF_RE.sub(_replace_ref, raw_expr)
        # If any referenced variable is None (SQL NULL propagation), return None.
        for ref in _BRACKET_REF_RE.findall(raw_expr):
            if context.get(_formula_identifier(ref)) is None:
                return None
        try:
            return normalize_numeric(self._parser.evaluate(compiled, context))
        except (ValueError, ArithmeticError):
            if not any(isinstance(value, Decimal) for value in context.values()):
                return None
        try:  # a Decimal takes no binary-float operand, such as the 0.5 of ``[amount] * 0.5``
            return normalize_numeric(self._parser.evaluate(
                compiled, {k: float(v) if isinstance(v, Decimal) else v for k, v in context.items()}))
        except (ValueError, ArithmeticError):
            return None


class ExactMeasureEngine:
    """Component 3A: Initializes, updates, and evaluates sufficient-stats group states."""

    def __init__(self, measures: Sequence[Measure], *, row_totals: bool = False) -> None:
        column_formulas = [m for m in measures if getattr(m, "formula_scope", "measures") == "columns"]
        self.column_formulas = CrossNodeDependencyGraph(column_formulas)
        self.measures: List[Measure] = [m for m in measures if m not in column_formulas]
        self.row_totals = bool(row_totals)  # the view shows a total column beside its pivot columns
        self.graph = CrossNodeDependencyGraph(self.measures)
        self.base_measures: List[Measure] = [
            m
            for m in self.measures
            if self.graph.algebra_class[m.alias] != MeasureAlgebraClass.POST_AGG_FORMULA
        ]

    @property
    def needs_row_total_query(self) -> bool:
        """A median of the pivot columns' medians is not the row's median: SQL has to read the rows."""
        return self.row_totals and any(
            self.graph.algebra_class[m.alias] == MeasureAlgebraClass.HOLISTIC_SQL_ONLY for m in self.base_measures
        )

    def raw_values(
        self, group: Optional[GroupSufficientStats], col_keys: Sequence[str]
    ) -> Dict[str, Dict[str, Any]]:
        """Values before any window, per pivot column and measure."""
        if group is None:
            return {}
        keys = list(col_keys) or [""]
        if self.row_totals and keys != [""]:
            keys.append(ROW_TOTAL_COL_KEY)
        return {key: self.column_values(group, key) for key in keys}

    def column_values(self, group: GroupSufficientStats, col_key: str) -> Dict[str, Any]:
        """The values of one pivot column, or over all of them (``ROW_TOTAL_COL_KEY``): base measures, then the
        formulas over them. What only the database computes over all columns has to be read."""
        values: Dict[str, Any] = {}
        for m in self.base_measures:
            cell = group.cells.get((col_key, m.alias))
            if (cell is None and col_key == ROW_TOTAL_COL_KEY
                    and self.graph.algebra_class[m.alias] != MeasureAlgebraClass.HOLISTIC_SQL_ONLY):
                cell = self._merged_cell(group, m)
            values[m.alias] = cell.value() if cell is not None else value_of_no_rows(m)
        for alias in self.graph.formula_order:
            values[alias] = self.graph.evaluate_formula(alias, values)
        return values

    @staticmethod
    def _merged_cell(group: GroupSufficientStats, measure: Measure) -> Optional[SufficientStatCell]:
        """The statistics of all of a group's rows, from those of its pivot columns."""
        merged: Optional[SufficientStatCell] = None
        for (_, alias), cell in group.cells.items():
            if alias == measure.alias and cell.nn_count > 0:
                merged = merged or SufficientStatCell.empty(cell.agg, cell.scale)
                merged.absorb(cell)
        return merged

    def apply_sibling_windows(self, siblings: Sequence[Dict[str, Any]]) -> None:
        """Rank, running sum and moving average over one node's children, in display order.

        As in the main table, NULLs are ignored, the largest value ranks first, ties share a rank, and the
        frame runs from the first sibling to the row unless the measure declares one. These measures have
        no meaning per pivot column, so only a view without column fields has them.
        """
        for m in self.base_measures:
            if self.graph.scope[m.alias] != DependencyScope.SCOPE_GLOBAL_RANK:
                continue
            rows = [row for row in siblings if m.alias in row]
            values = [row[m.alias] for row in rows]
            window = str(m.window_func or "").strip().lower()
            kind = _SIBLING_WINDOWS[window]
            if kind in {"rank", "dense_rank"}:
                present = sorted((v for v in values if v is not None), reverse=True)
                ranks: Dict[Any, int] = {}
                for position, value in enumerate(present, start=1):
                    ranks.setdefault(value, position if kind == "rank" else len(ranks) + 1)
                for row, value in zip(rows, values):
                    row[m.alias] = None if value is None else ranks[value]
                continue
            framed = window == "moving_avg" and (
                m.window_frame_start is not None or m.window_frame_end is not None)
            if framed:
                first, last = m.window_frame_start, m.window_frame_end or 0
                for index, row in enumerate(rows):
                    low = 0 if first is None else max(0, index + first)
                    frame = [v for v in values[low:max(low, index + last + 1)] if v is not None]
                    row[m.alias] = float(sum(frame)) / len(frame) if frame else None
                continue
            total, count = None, 0
            for row, value in zip(rows, values):
                if value is not None:
                    total, count = value if total is None else _add_exact(total, value), count + 1
                row[m.alias] = total if kind == "sum" or total is None else float(total) / count

    @property
    def has_sibling_windows(self) -> bool:
        """Whether a figure of a row depends on its siblings and on their order."""
        return any(self.graph.scope[m.alias] == DependencyScope.SCOPE_GLOBAL_RANK for m in self.base_measures)

    @property
    def finishes_rows(self) -> bool:
        """Whether :meth:`finish_rows` changes anything."""
        return bool(self.column_formulas.formula_order) or self.has_sibling_windows

    def finish_rows(
        self, siblings: Sequence[Dict[str, Any]], syncing: Sequence[Set[str]] = (),
        members: Sequence[Mapping[str, Any]] = (), *, ordered: bool = True,
    ) -> None:
        """What needs the displayed rows: sibling windows, then the formulas over displayed columns.

        ``siblings`` are one node's children in display order. ``syncing`` has, per row, the columns that
        are still being recomputed; a formula over one of them is syncing too. ``members`` has the row fields
        of each row, which such a formula can read. ``ordered=False``: the order that the rows had is not known.
        It does not matter to a rank; running figures are left out, as syncing.
        """
        if not self.finishes_rows:
            return
        if not ordered:
            syncing = syncing or [set() for _ in siblings]
            for alias in [m.alias for m in self.base_measures if _is_running(m)]:
                for row, pending in zip(siblings, syncing):
                    row.pop(alias, None)
                    pending.add(alias)
        self.apply_sibling_windows(siblings)
        for index, row in enumerate(siblings):
            pending = syncing[index] if syncing else set()
            fields = members[index] if members else {}
            for alias in self.column_formulas.formula_order:
                m = self.column_formulas.by_alias[alias]
                refs = [ref.strip() for ref in _BRACKET_REF_RE.findall(str(m.expression or ""))]
                if pending.intersection(refs):
                    pending.add(alias)
                if not any(ref in pending and ref not in row for ref in refs):
                    row[alias] = self.column_formulas.evaluate_formula(
                        alias, {ref: row[ref] if ref in row else fields.get(ref) for ref in refs})


class GroupValues:
    """Output values of a set of groups at one revision. Each group's raw values are computed once."""

    def __init__(
        self, engine: ExactMeasureEngine, groups: Mapping[str, GroupSufficientStats], col_keys: Sequence[str],
        subtotals: bool = True,
    ) -> None:
        """``subtotals``: False if only the deepest groups and the grand total have a row. Nothing is a percentage of a
        group without one."""
        self.col_keys = tuple(col_keys)
        self._engine = engine
        self._groups = groups
        self._subtotals = subtotals
        self._raw: Dict[str, Dict[str, Dict[str, Any]]] = {}
        self._over_columns: Dict[str, Dict[str, Any]] = {}

    def forget(self, paths: Iterable[str]) -> None:
        """These groups were replaced."""
        for path in paths:
            self._raw.pop(path, None)
            self._over_columns.pop(path, None)

    def raw(self, path: str) -> Dict[str, Dict[str, Any]]:
        """Values before percentages, per pivot column and measure."""
        values = self._raw.get(path)
        if values is None:
            values = self._raw[path] = self._engine.raw_values(self._groups.get(path), self.col_keys)
        return values

    def over_columns(self, path: str) -> Dict[str, Any]:
        """Values before percentages over all pivot columns, whether the view shows them or not."""
        values = self._over_columns.get(path)
        if values is None:
            raw, group = self.raw(path), self._groups.get(path)
            values = raw.get(ROW_TOTAL_COL_KEY, raw.get(""))
            if values is None:
                values = {} if group is None else self._engine.column_values(group, ROW_TOTAL_COL_KEY)
            self._over_columns[path] = values
        return values

    def shown(self, path: str) -> Dict[str, Dict[str, Any]]:
        """Values as displayed, per pivot column and output column id. Ranks and running figures are still missing:
        they need the siblings."""
        graph = self._engine.graph
        shown: Dict[str, Dict[str, Any]] = {}
        for key, values in self.raw(path).items():
            prefix = column_prefix(key)
            shown[key] = {
                f"{prefix}{alias}": value if graph.scope[alias] not in _PERCENTAGES
                else share_of(value, whole(self._of(path, key, alias)))
                for alias, value in values.items() if not alias.startswith(HIDDEN_MEASURE_PREFIX)}
        return shown

    def _of(self, path: str, key: str, alias: str) -> Any:
        """What the percentage of a measure in one pivot column is taken of."""
        scope = self._engine.graph.scope[alias]
        if scope == DependencyScope.SCOPE_ROW_TOTAL:
            return self.over_columns(path).get(alias)
        if scope == DependencyScope.SCOPE_GRAND_TOTAL:
            if self._engine.graph.by_alias[alias].share == "total":
                return self.over_columns(GRAND_TOTAL_CANONICAL_PATH).get(alias)
            above: Optional[str] = GRAND_TOTAL_CANONICAL_PATH
        else:
            group = self._groups.get(path)
            above = group.parent_path if group is not None else None
            if not self._subtotals and above != GRAND_TOTAL_CANONICAL_PATH:
                return None
        return None if above is None else self.raw(above).get(key, {}).get(alias)

    def row(self, path: str) -> Dict[str, Any]:
        return {col_id: value for values in self.shown(path).values() for col_id, value in values.items()}
