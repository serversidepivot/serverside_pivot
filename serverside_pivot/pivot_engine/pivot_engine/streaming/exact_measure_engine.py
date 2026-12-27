"""Exact sufficient-statistics measure engine, canonical path codec, and diff math.

This module owns Component 3A of the streaming and analytical diff architecture:
- `CanonicalPathCodec`: typed canonical JSON-array row identities (immune to
  embedded `|||`, NULL vs "null", and int vs str collisions)
- `CanonicalDecimalWire`: exact authoritative Decimal wire representation
  (`{"__decimal__": "...", "scale": N}`) with zero float coercion for decimals
- `SufficientStatsProjector`: single-pass grouped Ibis projections for
  `__ss_row_count`, `sum`, `count`, `avg`, valid-masked `wavg` (both numerator
  AND denominator gated on `x IS NOT NULL AND w IS NOT NULL`), and `min`/`max`
- `ExactMeasureEngine`: sufficient-statistics transitions, `CrossNodeDependencyGraph`
  for `% of Grand Total` / `% of Row` invalidation, and exact extensive vs.
  intensive removed-group variance rules
"""

from __future__ import annotations

from dataclasses import dataclass, field
from decimal import Decimal, InvalidOperation, localcontext
from functools import cached_property
import json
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

import ibis
from ibis.expr.api import Table as IbisTable

from ..planner.expression_parser import SafeExpressionParser
from ..types.pivot_spec import Measure
from .exact_state import CanonicalScalarCodec

from ..core.rejection import RequestRejected
from ..core.identity import GRAND_TOTAL_CANONICAL_PATH, GRAND_TOTAL_DISPLAY_PATH  # noqa: E402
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
_HOLISTIC_AGGS = frozenset(
    {"count_distinct", "distinct_count", "median", "percentile", "stddev", "variance", "string_agg", "array_agg", "first", "last"}
)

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

    code = "unsupported_query"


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

    def key(self, row: Mapping[str, Any]) -> str:
        """The name of the row's column. Two columns with one name are refused, as in the main table."""
        if not self._fields:
            return ""
        from ..transport.core_bridge import legacy_column_key

        member = tuple(row.get(name) for name in self._fields)
        name = legacy_column_key(member) or EMPTY_TEXT_COLUMN
        if self.members.setdefault(name, member) != member:
            raise AmbiguousColumn(f"core does not support: ambiguous pivot column key {name!r}")
        return name


class DependencyScope(StrEnum):
    SCOPE_SELF = "scope_self"
    SCOPE_ROW_TOTAL = "scope_row_total"
    SCOPE_GRAND_TOTAL = "scope_grand_total"
    SCOPE_PARENT = "scope_parent"
    SCOPE_GLOBAL_RANK = "scope_global_rank"


from ..core.identity import CanonicalPathCodec  # noqa: E402  (moved to the core)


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


def _decimal_add(a: Any, b: Any, *, subtract: bool = False) -> Decimal:
    da = a if isinstance(a, Decimal) else Decimal(str(a))
    db = b if isinstance(b, Decimal) else Decimal(str(b))
    with localcontext() as context:
        if da.is_finite() and db.is_finite():
            exponent = min(int(da.as_tuple().exponent), int(db.as_tuple().exponent))
            context.prec = max(da.adjusted(), db.adjusted()) - exponent + 2
        else:
            context.traps[InvalidOperation] = False
        return da - db if subtract else da + db


def _add_exact(a: Any, b: Any) -> Any:
    if isinstance(a, Decimal) or isinstance(b, Decimal):
        return _decimal_add(a, b)
    return a + b


def _sub_exact(a: Any, b: Any) -> Any:
    if isinstance(a, Decimal) or isinstance(b, Decimal):
        return _decimal_add(a, b, subtract=True)
    return a - b


def _mul_exact(a: Any, b: Any) -> Any:
    if isinstance(a, Decimal) or isinstance(b, Decimal):
        da = a if isinstance(a, Decimal) else Decimal(str(a))
        db = b if isinstance(b, Decimal) else Decimal(str(b))
        with localcontext() as context:
            if da.is_finite() and db.is_finite():
                context.prec = len(da.as_tuple().digits) + len(db.as_tuple().digits)
            else:
                context.traps[InvalidOperation] = False
            return da * db
    return a * b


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


def _percent_ratio(numerator: Any, denominator: Any) -> float | None:
    """Use the core SQL DOUBLE division rule for derived percentages."""
    if numerator is None or denominator is None:
        return None
    divisor = float(denominator)
    if divisor == 0:
        return None
    return normalize_numeric(float(numerator) / divisor)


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
            delta = -base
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

    delta = _sub_exact(cur, base)
    if _is_zero(base):
        # 0 -> 0 and 0 -> X both have undefined relative denominator.
        pct_delta = None
    else:
        pct_raw = _div_exact(delta, abs(base))
        pct_delta = None if pct_raw is None else float(pct_raw)

    return MeasureDiffResult(
        current=cur,
        baseline=base,
        delta=delta,
        pct_delta=pct_delta,
        delta_unit=delta_unit,
        changed=not values_equal(cur, base),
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
    if window_fn in {"percent_of_total", "percent_of_grand_total", "percent_of_col"}:
        scope = DependencyScope.SCOPE_GRAND_TOTAL
    elif window_fn == "percent_of_parent":
        scope = DependencyScope.SCOPE_PARENT
    elif window_fn == "percent_of_row":
        scope = DependencyScope.SCOPE_ROW_TOTAL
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
    """Aliases of the measures that a formula reads: ``[alias]``, ``alias`` or the name of a measured field."""
    expression = str(getattr(measure, "formula", None) or getattr(measure, "expression", None) or "")
    tokens = [token.strip() for token in _BRACKET_REF_RE.findall(expression)]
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


def split_live_measures(measures: Sequence[Measure]) -> Tuple[List[Measure], List[Measure], Set[str]]:
    """Separate what row deltas can maintain from what needs SQL.

    Returns ``(incremental, deferred, deferred_aliases)``. ``deferred`` also has the measures that the
    deferred formulas read, so that a formula and its inputs are evaluated over the same rows.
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
    needed, pending = set(aliases), list(aliases)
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


class SufficientStatsProjector:
    """Projects single-pass grouped SQL columns required to initialize exact state."""

    ROW_COUNT_COL = "__ss_row_count"

    @staticmethod
    def nn_col(alias: str) -> str:
        return f"__ss_nn__{alias}"

    @staticmethod
    def sum_col(alias: str) -> str:
        return f"__ss_sum__{alias}"

    @staticmethod
    def wsum_col(alias: str) -> str:
        return f"__ss_wsum__{alias}"

    @staticmethod
    def weight_col(alias: str) -> str:
        return f"__ss_weight__{alias}"

    @classmethod
    def build_projections(
        cls,
        table: IbisTable,
        measures: Sequence[Measure],
    ) -> List[Any]:
        """Return single-pass Ibis aggregate expressions including sufficient stats.

        Conditions and the aggregations without sufficient statistics lower through the semantic core;
        what the core cannot express is an error, never a silently unconditional value.
        """
        from ..transport.core_bridge import core_measure_expr, core_record_filter

        projections: List[Any] = [table.count().name(cls.ROW_COUNT_COL)]
        for measure in measures:
            alias = measure.alias
            agg = str(measure.agg or "sum").strip().lower()
            if agg in _FORMULA_AGGS:
                continue
            col = table[measure.field] if measure.field and measure.field in table.columns else None
            condition = core_record_filter(table, measure.filter_condition) if measure.filter_condition else None
            if condition is not None and col is not None:
                col = ibis.ifelse(condition, col, ibis.null())

            if agg == "count":
                expr = col.count() if col is not None else table.count(where=condition)
                projections.append(expr.name(alias))
            elif agg == "sum":
                if col is None:
                    raise RuntimeError("invariant violated: col is not None")
                projections.append(col.sum().name(alias))
                projections.append(col.count().name(cls.nn_col(alias)))
            elif agg == "avg":
                if col is None:
                    raise RuntimeError("invariant violated: col is not None")
                projections.append(col.mean().name(alias))
                projections.append(col.sum().name(cls.sum_col(alias)))
                projections.append(col.count().name(cls.nn_col(alias)))
            elif agg in _WAVG_AGGS:
                if not (col is not None and measure.weighted_field):
                    raise RuntimeError("invariant violated: col is not None and measure.weighted_field")
                w_col = table[measure.weighted_field]
                if condition is not None:
                    w_col = ibis.ifelse(condition, w_col, ibis.null())
                # Correction 1A: BOTH numerator AND denominator MUST share valid_mask!
                valid_mask = col.notnull() & w_col.notnull()
                prod_expr = col * w_col
                col_dtype = col.type()
                w_dtype = w_col.type()
                if (hasattr(col_dtype, "is_decimal") and col_dtype.is_decimal()) or (
                    hasattr(w_dtype, "is_decimal") and w_dtype.is_decimal()
                ):
                    s1 = int(getattr(col_dtype, "scale", 0) or 0)
                    s2 = int(getattr(w_dtype, "scale", 0) or 0)
                    target_scale = min(18, s1 + s2)
                    prod_expr = prod_expr.cast(ibis.dtype(f"decimal(38, {target_scale})"))
                masked_xw = ibis.ifelse(valid_mask, prod_expr, ibis.null())
                masked_w = ibis.ifelse(valid_mask, w_col, ibis.null())
                masked_nn = ibis.ifelse(valid_mask, ibis.literal(1), ibis.literal(0))
                wsum_expr = masked_xw.sum()
                weight_expr = masked_w.sum()
                projections.append((wsum_expr / weight_expr.nullif(0)).name(alias))
                projections.append(wsum_expr.name(cls.wsum_col(alias)))
                projections.append(weight_expr.name(cls.weight_col(alias)))
                projections.append(masked_nn.sum().name(cls.nn_col(alias)))
            elif agg == "min":
                # Correction 2.7: Single-pass grouped SQL (no nested aggregate).
                if col is None:
                    raise RuntimeError("invariant violated: col is not None")
                projections.append(col.min().name(alias))
                projections.append(col.count().name(cls.nn_col(alias)))
            elif agg == "max":
                if col is None:
                    raise RuntimeError("invariant violated: col is not None")
                projections.append(col.max().name(alias))
                projections.append(col.count().name(cls.nn_col(alias)))
            else:
                projections.append(core_measure_expr(table, measure))
        return projections


@dataclass
class SufficientStatCell:
    """Exact mutable sufficient-statistics state for one (group, col_key, measure)."""

    agg: str
    total: Any = 0
    nn_count: int = 0
    weight_sum: Any = 0
    extremum: Any = None
    initialized: bool = True

    def clone(self) -> "SufficientStatCell":
        return SufficientStatCell(
            agg=self.agg,
            total=self.total,
            nn_count=self.nn_count,
            weight_sum=self.weight_sum,
            extremum=self.extremum,
            initialized=self.initialized,
        )

    def value(self) -> Any:
        if not self.initialized:
            return None
        if self.agg == "count":
            return self.nn_count
        if self.agg == "sum":
            return normalize_numeric(self.total) if self.nn_count > 0 else None
        if self.agg == "avg":
            if self.nn_count <= 0:
                return None
            return normalize_numeric(_div_exact(self.total, self.nn_count))
        if self.agg in _WAVG_AGGS:
            if self.nn_count <= 0 or _is_zero(self.weight_sum):
                return None
            return normalize_numeric(_div_exact(self.total, self.weight_sum))
        if self.agg in _EXTREMA_AGGS:
            return normalize_numeric(self.extremum) if self.nn_count > 0 else None
        return normalize_numeric(self.total)  # computed by SQL; row deltas cannot change it

    def apply_row_delta(
        self,
        *,
        old_val: Any = None,
        new_val: Any = None,
        old_weight: Any = None,
        new_weight: Any = None,
        has_old: bool = False,
        has_new: bool = False,
        count_all_rows: bool = False,
    ) -> bool:
        """Apply one row transition. Returns True if Tier B SQL requery is needed."""
        if not self.initialized:
            return True

        old_v = normalize_numeric(old_val) if has_old else None
        new_v = normalize_numeric(new_val) if has_new else None

        if self.agg == "count":
            if has_old and (count_all_rows or old_v is not None):
                self.nn_count = max(0, self.nn_count - 1)
            if has_new and (count_all_rows or new_v is not None):
                self.nn_count += 1
            return False

        if self.agg in {"sum", "avg"}:
            if has_old and old_v is not None:
                self.total = _sub_exact(self.total, old_v) if self.nn_count > 1 else _zero_like(old_v)
                self.nn_count = max(0, self.nn_count - 1)
            if has_new and new_v is not None:
                self.total = new_v if self.nn_count == 0 else _add_exact(self.total, new_v)
                self.nn_count += 1
            return False

        if self.agg in _WAVG_AGGS:
            old_w = normalize_numeric(old_weight) if has_old else None
            new_w = normalize_numeric(new_weight) if has_new else None
            # Correction 1A: Exact same validity predicate (x IS NOT NULL AND w IS NOT NULL).
            old_valid = has_old and old_v is not None and old_w is not None
            new_valid = has_new and new_v is not None and new_w is not None
            if old_valid:
                contrib = _mul_exact(old_v, old_w)
                if self.nn_count <= 1:
                    self.total = _zero_like(contrib)
                    self.weight_sum = _zero_like(old_w)
                    self.nn_count = 0
                else:
                    self.total = _sub_exact(self.total, contrib)
                    self.weight_sum = _sub_exact(self.weight_sum, old_w)
                    self.nn_count -= 1
            if new_valid:
                contrib = _mul_exact(new_v, new_w)
                if self.nn_count == 0:
                    self.total = contrib
                    self.weight_sum = new_w
                    self.nn_count = 1
                else:
                    self.total = _add_exact(self.total, contrib)
                    self.weight_sum = _add_exact(self.weight_sum, new_w)
                    self.nn_count += 1
            return False

        if self.agg == "min":
            if has_old and old_v is not None:
                self.nn_count = max(0, self.nn_count - 1)
                if self.extremum is not None and values_equal(old_v, self.extremum):
                    # Extremum removed or modified: must trigger Tier B SQL unless replaced by <= value.
                    if not (has_new and new_v is not None and new_v <= self.extremum):
                        self.initialized = False
                        return True
            if has_new and new_v is not None:
                self.nn_count += 1
                if self.extremum is None or new_v < self.extremum:
                    self.extremum = new_v
            if self.nn_count == 0:
                self.extremum = None
            return False

        if self.agg == "max":
            if has_old and old_v is not None:
                self.nn_count = max(0, self.nn_count - 1)
                if self.extremum is not None and values_equal(old_v, self.extremum):
                    if not (has_new and new_v is not None and new_v >= self.extremum):
                        self.initialized = False
                        return True
            if has_new and new_v is not None:
                self.nn_count += 1
                if self.extremum is None or new_v > self.extremum:
                    self.extremum = new_v
            if self.nn_count == 0:
                self.extremum = None
            return False

        return True


@dataclass
class GroupSufficientStats:
    """Complete sufficient-statistics record for one logical hierarchy group node."""

    canonical_path: str
    path_values: Tuple[Any, ...]
    applied_revision: int
    row_count: int = 0
    # Keyed by (col_key, measure_alias) where col_key == "" for unpivoted measures.
    cells: Dict[Tuple[str, str], SufficientStatCell] = field(default_factory=dict)
    initialized: bool = True
    # Rows per pivot column when the group was read. Only the grand total has them.
    col_row_counts: Dict[str, int] = field(default_factory=dict)

    @cached_property
    def parent_path(self) -> Optional[str]:
        """The canonical path of the group above, or None for the grand total."""
        return CanonicalPathCodec.encode(self.path_values[:-1]) if self.path_values else None

    def display_path(self) -> str:
        return CanonicalPathCodec.display_path(self.path_values)

    def clone(self) -> "GroupSufficientStats":
        return GroupSufficientStats(
            canonical_path=self.canonical_path,
            path_values=self.path_values,
            applied_revision=self.applied_revision,
            row_count=self.row_count,
            cells={k: v.clone() for k, v in self.cells.items()},
            initialized=self.initialized,
            col_row_counts=dict(self.col_row_counts),
        )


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
        self.has_grand_total_dependents: bool = False
        self.has_row_total_dependents: bool = False
        self.has_global_rank_dependents: bool = False
        self._parser = SafeExpressionParser()

        for m in self.measures:
            alg_cls, dep_scope = classify_measure(m)
            self.algebra_class[m.alias] = alg_cls
            self.scope[m.alias] = dep_scope
            if dep_scope == DependencyScope.SCOPE_GRAND_TOTAL:
                self.has_grand_total_dependents = True
            elif dep_scope == DependencyScope.SCOPE_ROW_TOTAL:
                self.has_row_total_dependents = True
            elif dep_scope == DependencyScope.SCOPE_GLOBAL_RANK:
                self.has_global_rank_dependents = True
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
        self.supports_incremental: bool = all(
            self.graph.algebra_class[m.alias] != MeasureAlgebraClass.HOLISTIC_SQL_ONLY
            for m in self.measures
        )

    def init_group_from_projected_row(
        self,
        row: Mapping[str, Any],
        *,
        path_values: Tuple[Any, ...],
        source_revision: int,
        col_key: str = "",
        existing: Optional[GroupSufficientStats] = None,
    ) -> GroupSufficientStats:
        """Initialize a group strictly from SufficientStatsProjector output columns."""
        canonical_path = CanonicalPathCodec.encode(path_values)
        group = existing or GroupSufficientStats(
            canonical_path=canonical_path,
            path_values=path_values,
            applied_revision=source_revision,
            row_count=0,
            initialized=True,
        )
        if SufficientStatsProjector.ROW_COUNT_COL not in row:
            # Never initialize from display scalars without sufficient stats!
            group.initialized = False
            return group

        row_cnt = int(row.get(SufficientStatsProjector.ROW_COUNT_COL) or 0)
        if col_key == "":
            group.row_count = row_cnt
        elif col_key != ROW_TOTAL_COL_KEY:
            group.row_count += row_cnt
            if not path_values:
                group.col_row_counts[col_key] = row_cnt

        for measure in self.base_measures:
            alias = measure.alias
            agg = str(measure.agg or "sum").strip().lower()
            if agg == "count":
                cell = SufficientStatCell(
                    agg="count",
                    nn_count=int(row.get(alias) or 0),
                    initialized=True,
                )
            elif agg == "sum":
                nn_col = SufficientStatsProjector.nn_col(alias)
                if nn_col not in row:
                    cell = SufficientStatCell(agg="sum", initialized=False)
                else:
                    nn = int(row.get(nn_col) or 0)
                    tot = normalize_numeric(row.get(alias))
                    cell = SufficientStatCell(
                        agg="sum",
                        total=0 if tot is None else tot,
                        nn_count=nn,
                        initialized=True,
                    )
            elif agg == "avg":
                sum_col = SufficientStatsProjector.sum_col(alias)
                nn_col = SufficientStatsProjector.nn_col(alias)
                if sum_col not in row or nn_col not in row:
                    cell = SufficientStatCell(agg="avg", initialized=False)
                else:
                    nn = int(row.get(nn_col) or 0)
                    tot = normalize_numeric(row.get(sum_col))
                    cell = SufficientStatCell(
                        agg="avg",
                        total=0 if tot is None else tot,
                        nn_count=nn,
                        initialized=True,
                    )
            elif agg in _WAVG_AGGS:
                wsum_col = SufficientStatsProjector.wsum_col(alias)
                w_col = SufficientStatsProjector.weight_col(alias)
                nn_col = SufficientStatsProjector.nn_col(alias)
                if wsum_col not in row or w_col not in row or nn_col not in row:
                    cell = SufficientStatCell(agg=agg, initialized=False)
                else:
                    nn = int(row.get(nn_col) or 0)
                    wsum = normalize_numeric(row.get(wsum_col))
                    w = normalize_numeric(row.get(w_col))
                    cell = SufficientStatCell(
                        agg=agg,
                        total=0 if wsum is None else wsum,
                        weight_sum=0 if w is None else w,
                        nn_count=nn,
                        initialized=True,
                    )
            elif agg in _EXTREMA_AGGS:
                nn_col = SufficientStatsProjector.nn_col(alias)
                if nn_col not in row:
                    cell = SufficientStatCell(agg=agg, initialized=False)
                else:
                    cell = SufficientStatCell(
                        agg=agg,
                        extremum=normalize_numeric(row.get(alias)),
                        nn_count=int(row.get(nn_col) or 0),
                        initialized=True,
                    )
            else:
                cell = SufficientStatCell(agg=agg, total=row.get(alias))
            group.cells[(col_key, alias)] = cell
        group.applied_revision = source_revision
        return group

    def apply_row_transition(
        self,
        group: GroupSufficientStats,
        *,
        col_key: str,
        old_row: Optional[Mapping[str, Any]],
        new_row: Optional[Mapping[str, Any]],
        source_revision: int,
    ) -> Tuple[bool, Set[Tuple[str, str]]]:
        """Apply one row transition to `group`.

        Returns `(needs_tier_b_requery, dirty_cell_keys)`.
        Enforces Blocker 1A: if `source_revision <= group.applied_revision`,
        the transition is idempotently skipped!
        """
        if source_revision <= group.applied_revision:
            return False, set()
        if not group.initialized:
            return True, set()

        has_old = old_row is not None
        has_new = new_row is not None
        if has_old and not has_new:
            group.row_count = max(0, group.row_count - 1)
        elif has_new and not has_old:
            group.row_count += 1

        needs_tier_b = False
        dirty_cells: Set[Tuple[str, str]] = set()

        for measure in self.base_measures:
            alias = measure.alias
            agg = str(measure.agg or "sum").strip().lower()
            key = (col_key, alias)
            cell = group.cells.get(key)
            if cell is None:
                cell = SufficientStatCell(agg=agg, initialized=True)
                group.cells[key] = cell

            prev_val = cell.value()
            old_val = old_row.get(measure.field) if (has_old and measure.field) else None
            new_val = new_row.get(measure.field) if (has_new and measure.field) else None
            old_w = (
                old_row.get(measure.weighted_field)
                if (has_old and measure.weighted_field)
                else None
            )
            new_w = (
                new_row.get(measure.weighted_field)
                if (has_new and measure.weighted_field)
                else None
            )
            invalidated = cell.apply_row_delta(
                old_val=old_val,
                new_val=new_val,
                old_weight=old_w,
                new_weight=new_w,
                has_old=has_old,
                has_new=has_new,
                count_all_rows=(measure.field is None or measure.field == ""),
            )
            if invalidated:
                needs_tier_b = True
                dirty_cells.add(key)
            elif not values_equal(prev_val, cell.value()):
                dirty_cells.add(key)

        return needs_tier_b, dirty_cells

    @property
    def needs_row_total_query(self) -> bool:
        """A median of the pivot columns' medians is not the row's median: SQL has to read the rows."""
        return self.row_totals and any(
            self.graph.algebra_class[m.alias] == MeasureAlgebraClass.HOLISTIC_SQL_ONLY for m in self.base_measures
        )

    def raw_values(
        self, group: Optional[GroupSufficientStats], col_keys: Sequence[str]
    ) -> Dict[str, Dict[str, Any]]:
        """Values before any window, per pivot column: base measures, then the formulas over them."""
        if group is None:
            return {}
        keys = list(col_keys) or [""]
        if self.row_totals and keys != [""]:
            keys.append(ROW_TOTAL_COL_KEY)
        out: Dict[str, Dict[str, Any]] = {}
        for ck in keys:
            values: Dict[str, Any] = {}
            for m in self.base_measures:
                cell = group.cells.get((ck, m.alias))
                if cell is None and ck == ROW_TOTAL_COL_KEY:
                    cell = self._merged_cell(group, m)
                values[m.alias] = cell.value() if cell is not None else value_of_no_rows(m)
            for alias in self.graph.formula_order:
                values[alias] = self.graph.evaluate_formula(alias, values)
            out[ck] = values
        return out

    @staticmethod
    def _merged_cell(group: GroupSufficientStats, measure: Measure) -> SufficientStatCell:
        """The statistics of all of a group's rows, from those of its pivot columns."""
        agg = str(measure.agg or "sum").strip().lower()
        merged = SufficientStatCell(agg=agg)
        for (_, alias), cell in group.cells.items():
            if alias != measure.alias or cell.nn_count <= 0:
                continue
            if agg in _EXTREMA_AGGS:
                pick = min if agg == "min" else max
                merged.extremum = (
                    cell.extremum if merged.extremum is None else pick(merged.extremum, cell.extremum)
                )
            else:
                merged.total = _add_exact(merged.total, cell.total)
                merged.weight_sum = _add_exact(merged.weight_sum, cell.weight_sum)
            merged.nn_count += cell.nn_count
        return merged

    def windowed_values(
        self,
        raw: Mapping[str, Mapping[str, Any]],
        *,
        grand_total: Mapping[str, Mapping[str, Any]],
        parent: Mapping[str, Mapping[str, Any]],
    ) -> Dict[str, Dict[str, Any]]:
        """``raw_values`` with percentages applied, per pivot column and keyed by output column id."""

        def across_columns(values: Mapping[str, Mapping[str, Any]], alias: str) -> Any:
            """The value over all pivot columns: the shown row total, or else the sum of the cells."""
            if ROW_TOTAL_COL_KEY in values:
                return values[ROW_TOTAL_COL_KEY].get(alias)
            cells = [v.get(alias) for v in values.values()]
            present = [v for v in cells if v is not None]
            total = present[0] if present else None
            for value in present[1:]:
                total = _add_exact(total, value)
            return total

        out: Dict[str, Dict[str, Any]] = {}
        for ck, values in raw.items():
            prefix = column_prefix(ck)
            shown: Dict[str, Any] = {}
            for alias, value in values.items():
                if alias.startswith(HIDDEN_MEASURE_PREFIX):
                    continue
                scope = self.graph.scope[alias]
                if scope == DependencyScope.SCOPE_ROW_TOTAL:
                    value = _percent_ratio(value, across_columns(raw, alias))
                elif scope == DependencyScope.SCOPE_PARENT:
                    value = _percent_ratio(value, parent.get(ck, {}).get(alias))
                elif scope == DependencyScope.SCOPE_GRAND_TOTAL:
                    window = str(self.graph.by_alias[alias].window_func or "").strip().lower()
                    value = _percent_ratio(
                        value,
                        grand_total.get(ck, {}).get(alias) if window == "percent_of_col"
                        else across_columns(grand_total, alias),
                    )
                shown[f"{prefix}{alias}"] = value
            out[ck] = shown
        return out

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
    def finishes_rows(self) -> bool:
        """Whether :meth:`finish_rows` changes anything."""
        return bool(self.column_formulas.formula_order) or any(
            self.graph.scope[m.alias] == DependencyScope.SCOPE_GLOBAL_RANK for m in self.base_measures
        )

    def finish_rows(self, siblings: Sequence[Dict[str, Any]], syncing: Sequence[Set[str]] = ()) -> None:
        """What needs the displayed rows: sibling windows, then the formulas over displayed columns.

        ``siblings`` are one node's children in display order. ``syncing`` has, per row, the columns that
        are still being recomputed; a formula over one of them is syncing too.
        """
        if not self.finishes_rows:
            return
        self.apply_sibling_windows(siblings)
        for index, row in enumerate(siblings):
            pending = syncing[index] if syncing else set()
            for alias in self.column_formulas.formula_order:
                m = self.column_formulas.by_alias[alias]
                refs = [ref.strip() for ref in _BRACKET_REF_RE.findall(str(m.expression or ""))]
                if pending.intersection(refs):
                    pending.add(alias)
                if not any(ref in pending and ref not in row for ref in refs):
                    row[alias] = self.column_formulas.evaluate_formula(alias, {ref: row.get(ref) for ref in refs})

    def materialize_row_scalars(
        self,
        group: GroupSufficientStats,
        *,
        col_keys: Sequence[str],
        grand_total_group: Optional[GroupSufficientStats] = None,
        parent_group: Optional[GroupSufficientStats] = None,
    ) -> Dict[str, Any]:
        """One group's output columns: base measures, formulas and percentages (no sibling windows)."""
        shown = self.windowed_values(
            self.raw_values(group, col_keys),
            grand_total=self.raw_values(grand_total_group, col_keys),
            parent=self.raw_values(parent_group, col_keys),
        )
        return {col_id: value for values in shown.values() for col_id, value in values.items()}


class GroupValues:
    """Output values of a set of groups at one revision. Each group's raw values are computed once."""

    def __init__(
        self, engine: ExactMeasureEngine, groups: Mapping[str, GroupSufficientStats], col_keys: Sequence[str]
    ) -> None:
        self._engine = engine
        self._groups = groups
        self._col_keys = list(col_keys)
        self._raw: Dict[str, Dict[str, Dict[str, Any]]] = {}

    def raw(self, path: str) -> Dict[str, Dict[str, Any]]:
        """Values before percentages, per pivot column and measure."""
        values = self._raw.get(path)
        if values is None:
            values = self._raw[path] = self._engine.raw_values(self._groups.get(path), self._col_keys)
        return values

    def shown(self, path: str) -> Dict[str, Dict[str, Any]]:
        """Values as displayed, per pivot column and output column id."""
        group = self._groups.get(path)
        parent = group.parent_path if group is not None else None
        return self._engine.windowed_values(
            self.raw(path),
            grand_total=self.raw(GRAND_TOTAL_CANONICAL_PATH),
            parent=self.raw(parent) if parent is not None else {},
        )

    def row(self, path: str) -> Dict[str, Any]:
        return {col_id: value for values in self.shown(path).values() for col_id, value in values.items()}
