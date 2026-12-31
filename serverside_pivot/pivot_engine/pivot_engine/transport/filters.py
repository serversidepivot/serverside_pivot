"""The filters of a view, from the form that a browser sends to the form of a specification.

Every request of a view reads its filters here (its table, its live updates, its filter menus, its drill-through, its
exports), so all of them select the same records.
"""

from __future__ import annotations

from typing import Any, Dict, List, Mapping, Optional, Sequence

__all__ = ["OPERATORS", "operator_of", "view_filters"]

# The operators of the core, under each name that a browser or a specification gives them.
OPERATORS = {
    "=": "=", "!=": "!=", "<": "<", "<=": "<=", ">": ">", ">=": ">=", "in": "in", "not in": "not_in",
    "not_in": "not_in", "between": "between", "contains": "contains", "not_contains": "not_contains",
    "starts_with": "starts_with", "ends_with": "ends_with", "is_null": "is_null", "is_not_null": "is_not_null",
    "is_empty": "is_empty", "is_not_empty": "is_not_empty",
    "==": "=", "eq": "=", "equals": "=", "ne": "!=", "neq": "!=", "not_equals": "!=", "<>": "!=",
    "lt": "<", "lte": "<=", "gt": ">", "gte": ">=", "startswith": "starts_with", "endswith": "ends_with",
    "notcontains": "not_contains", "notin": "not_in", "empty": "is_empty",
}
_SEARCH = "global"  # the entry of the grid's search box
_NOT_DATA = ("__row_number__", "hierarchy")  # columns that the grid adds


def _core_name(name: Any) -> Optional[str]:
    text = str(name).strip()
    return OPERATORS.get(text) or OPERATORS.get(text.lower())


def operator_of(condition: Mapping[str, Any]) -> Optional[str]:
    """The core operator of a condition of a specification, None if there is none of that name."""
    return _core_name(condition.get("op") or condition.get("operator") or "=")


def view_filters(filters: Any, *, search_in: Sequence[str] = (), without: Optional[str] = None) -> List[Dict[str, Any]]:
    """``filters`` as conditions that must all hold.

    ``filters`` gives each column its filter: a condition (``{"type": "gt", "value": 5}``), a group
    (``{"operator": "OR", "conditions": [...]}``), a list of conditions that must all hold, or a text to find in the
    column. The entry ``global`` is the search of the grid, a text to find in one of the row fields (``search_in``).
    ``without`` leaves one column out: its menu offers every value that the other filters allow.
    """
    if not isinstance(filters, Mapping):  # already conditions
        return [dict(item) for item in filters or [] if isinstance(item, Mapping)]
    conditions = [
        _search(value, search_in) if column == _SEARCH else _condition(str(column), value)
        for column, value in filters.items()
        if column and column not in _NOT_DATA and column != without
    ]
    return [condition for condition in conditions if condition is not None]


def _search(value: Any, fields: Sequence[str]) -> Optional[Dict[str, Any]]:
    text = value.get("value") if isinstance(value, Mapping) else value
    if text is None or not str(text).strip():
        return None
    return _group("OR", [_found_in(field, str(text)) for field in fields])


def _condition(column: str, value: Any) -> Optional[Dict[str, Any]]:
    if value is None:
        return None
    if isinstance(value, str):
        return _found_in(column, value) if value.strip() else None
    if isinstance(value, (list, tuple, set, frozenset)):
        items = list(value)
        if not any(isinstance(item, Mapping) for item in items):
            return {"field": column, "op": "in", "value": items} if items else None
        given = [_condition(column, item) for item in items
                 if isinstance(item, Mapping) and item.get("value") not in (None, "")]
        return given[0] if len(given) == 1 else _group("AND", given)
    if not isinstance(value, Mapping):
        return {"field": column, "op": "=", "value": value}
    column = str(value.get("field") or column)
    if isinstance(value.get("conditions"), (list, tuple)):
        connective = str(value.get("operator") or value.get("op") or "AND").upper()
        return _group(connective, [_condition(column, item) for item in value["conditions"]])
    given = [value[key] for key in ("op", "operator", "type") if value.get(key)] or ["eq"]  # a type can be "text"
    operator = next((known for known in map(_core_name, given) if known), None)
    operand = value.get("value")
    if operator == "between" and not isinstance(operand, (list, tuple)):  # a range menu names its two ends
        operand = [operand, value.get("value2")]
    return {"field": column, "op": operator or str(given[0]), "value": operand,  # an unknown name is refused later
            "caseSensitive": bool(value.get("caseSensitive", False))}


def _found_in(column: str, text: str) -> Dict[str, Any]:
    return {"field": column, "op": "contains", "value": text, "caseSensitive": False}


def _group(connective: str, conditions: Sequence[Optional[Dict[str, Any]]]) -> Optional[Dict[str, Any]]:
    held = [condition for condition in conditions if condition is not None]
    return {"op": connective, "conditions": held} if held else None
