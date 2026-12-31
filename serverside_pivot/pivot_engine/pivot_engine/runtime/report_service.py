"""What the definition of a report says: its levels, conditions, formats and labels."""

from __future__ import annotations

from typing import Any, Dict, List, Optional, Sequence

from ..transport.core_bridge import spells


class RuntimeReportService:
    """Own report tree semantics independently from runtime routing."""

    @classmethod
    def report_root(cls, report_def: Any, row_fields: Optional[Sequence[str]] = None) -> Optional[Dict[str, Any]]:
        """The first level of a report, None if its definition has none: the report is the ordinary table then.

        A definition has a tree of levels (``root``), or a list of ``levels`` that stands for one. The page turns such
        a list into the same tree (``src/lib/hooks/normalization/reports.ts``). A level of the list without a field has
        that of the rows at its place, and the fields of the rows that no level names follow the list."""
        definition = report_def if isinstance(report_def, dict) else {}
        root = cls._normalize_branching_report_node(definition.get("root"))
        levels = definition.get("levels")
        if root or not isinstance(levels, list):
            return root
        nodes = cls._levels_as_trees(levels, row_fields or ())
        named = cls.report_fields(*filter(None, nodes))
        rest = [{"field": field} for field in row_fields or () if field not in named]
        return next(iter(cls._levels_as_trees([*levels, *rest], row_fields or ()) if nodes and rest else nodes), None)

    @classmethod
    def _levels_as_trees(cls, levels: List[Any], row_fields: Sequence[str]) -> List[Optional[Dict[str, Any]]]:
        """Each of ``levels`` with those below it: the next one, but where ``conditionalChildren`` has a rule for the
        value of a row, or one for every other value (``*``)."""
        nodes: Dict[int, Optional[Dict[str, Any]]] = {}

        def level(rule: Any, depth: int) -> Optional[Dict[str, Any]]:
            if not isinstance(rule, dict):
                return None
            node = cls._normalize_branching_report_node({
                **rule, "field": rule.get("field") or (row_fields[depth] if depth < len(row_fields) else None),
                "defaultChild": None, "childrenByValue": None, "conditionalChildren": None})
            if node is None:
                return None
            rules = rule.get("conditionalChildren")
            children = {str(value): level(child, depth + 1) for value, child in (
                rules.items() if isinstance(rules, dict) else ())}
            default = children.pop("*", None) or nodes.get(depth + 1)
            if default:
                node["defaultChild"] = default
            if any(children.values()):
                node["childrenByValue"] = {value: child for value, child in children.items() if child}
            return node

        for depth in reversed(range(len(levels))):  # the last one first: each is built once, whoever opens it
            nodes[depth] = level(levels[depth], depth)
        return [nodes[depth] for depth in range(len(levels))]

    @classmethod
    def report_fields(cls, *nodes: Dict[str, Any]) -> List[str]:
        """The fields of some levels and of those below them, each one once."""
        fields: Dict[str, None] = {}
        seen, waiting = set(), [*nodes]
        while waiting:
            node = waiting.pop()
            if id(node) in seen:  # a level can stand below several others
                continue
            seen.add(id(node))
            fields[node["field"]] = None
            waiting.extend(child for child in (
                node.get("defaultChild"), *node.get("childrenByValue", {}).values(),
                *(branch["child"] for branch in node.get("branches", ()))) if child)
        return list(fields)

    @staticmethod
    def _normalize_report_condition(condition: Any) -> Dict[str, Any]:
        if not isinstance(condition, dict):
            return {"op": "AND", "clauses": []}
        op = "OR" if condition.get("op") == "OR" else "AND"
        clauses = []
        for clause in condition.get("clauses") or []:
            if (
                not isinstance(clause, dict)
                or not isinstance(clause.get("field"), str)
                or not clause["field"]
            ):
                continue
            clauses.append(
                {
                    "field": clause["field"],
                    "operator": str(clause.get("operator") or "eq"),
                    "value": str(clause.get("value", "")),
                    "values": [
                        "" if v is None else str(v) for v in (clause.get("values") or [])
                    ],
                }
            )
        return {"op": op, "clauses": clauses}

    @staticmethod
    def _normalize_report_format(format_value: Any) -> Dict[str, Any]:
        source = format_value if isinstance(format_value, dict) else {}

        def _str(key: str) -> str:
            value = source.get(key)
            return value if isinstance(value, str) else ""

        indent_raw = source.get("indent")
        try:
            indent = int(indent_raw)
            if indent < 0:
                indent = None
        except (TypeError, ValueError):
            indent = None

        border_width_raw = source.get("borderWidth")
        try:
            border_width = int(border_width_raw)
            if border_width <= 0:
                border_width = None
        except (TypeError, ValueError):
            border_width = None

        border_style = _str("borderStyle")
        if border_style not in {"", "solid", "dashed", "dotted", "double"}:
            border_style = ""

        normalized: Dict[str, Any] = {
            "bold": source.get("bold") is True,
            "showSubtotal": False if source.get("showSubtotal") is False else True,
            "rowColor": _str("rowColor"),
            "labelPrefix": _str("labelPrefix"),
            "labelSuffix": _str("labelSuffix"),
            "numberFormat": _str("numberFormat"),
            "borderStyle": border_style,
            "borderColor": _str("borderColor"),
        }
        if indent is not None:
            normalized["indent"] = indent
        if border_width is not None:
            normalized["borderWidth"] = border_width
        return normalized

    @staticmethod
    def _report_condition_summary(condition: Optional[Dict[str, Any]]) -> str:
        if not isinstance(condition, dict) or not condition.get("clauses"):
            return ""
        parts = []
        for clause in condition.get("clauses") or []:
            if not isinstance(clause, dict):
                continue
            field = str(clause.get("field") or "")
            operator = str(clause.get("operator") or "eq")
            if operator in {"in", "not_in"}:
                values = clause.get("values") or []
                parts.append(
                    f"{field} {operator} [{', '.join(str(v) for v in values[:3])}]"
                )
            else:
                parts.append(f"{field} {operator} {clause.get('value', '')}")
        return f" {condition.get('op') or 'AND'} ".join(parts)

    @staticmethod
    def _report_display_label(
        base_label: Any, report_format: Optional[Dict[str, Any]]
    ) -> str:
        text = "" if base_label is None else str(base_label)
        fmt = report_format if isinstance(report_format, dict) else {}
        return f"{fmt.get('labelPrefix') or ''}{text}{fmt.get('labelSuffix') or ''}"

    @staticmethod
    def _decorate_report_row_metadata(
        row_out: Dict[str, Any],
        *,
        node: Dict[str, Any],
        depth: int,
        row_path: str,
        row_path_values: List[str],
        row_path_fields: List[str],
        base_label: Any,
        branch_match: Optional[Dict[str, Any]] = None,
        children_source: str = "Default children",
    ) -> Dict[str, Any]:
        node_format = RuntimeReportService._normalize_report_format(node.get("format"))
        report_format = dict(node_format)
        row_out["_reportFormat"] = report_format
        row_out["_reportDisplayLabel"] = RuntimeReportService._report_display_label(
            base_label, report_format
        )
        row_out["_reportDebug"] = {
            "matchedLevel": node.get("label") or node.get("field") or "",
            "levelLabel": node.get("label") or node.get("field") or "",
            "levelField": node.get("field") or "",
            "depth": depth,
            "rowPath": row_path,
            "pathValues": list(row_path_values or []),
            "pathFields": list(row_path_fields or []),
            "childrenSource": children_source,
            "overrideApplied": isinstance(branch_match, dict),
            "matchedCondition": RuntimeReportService._report_condition_summary(
                branch_match.get("condition")
                if isinstance(branch_match, dict)
                else None
            ),
        }
        return row_out

    @staticmethod
    def _means(text: str, value: Any) -> bool:
        """Whether ``text`` in a definition stands for ``value``, however it writes a number, a flag or a date. An
        empty text stands for the group without a name and for a figure without a value."""
        return text == "" if value is None else spells(text, value)

    @classmethod
    def _evaluate_report_clause(cls, clause: Dict[str, Any], row: Dict[str, Any]) -> bool:
        field = clause.get("field", "")
        operator = clause.get("operator", "eq")
        raw_value = row.get(field)
        str_value = "" if raw_value is None else str(raw_value)
        clause_value = str(clause.get("value", ""))
        if operator in {"eq", "not_eq"}:
            return cls._means(clause_value, raw_value) == (operator == "eq")
        if operator in {"in", "not_in"}:
            return any(cls._means(text, raw_value) for text in clause.get("values") or []) == (operator == "in")
        if operator == "contains":
            return clause_value.lower() in str_value.lower()
        if operator == "not_contains":
            return clause_value.lower() not in str_value.lower()
        try:
            num_value = float(str_value)
            num_clause = float(clause_value)
        except (ValueError, TypeError):
            return False
        if operator == "gt":
            return num_value > num_clause
        if operator == "gte":
            return num_value >= num_clause
        if operator == "lt":
            return num_value < num_clause
        if operator == "lte":
            return num_value <= num_clause
        return False

    @staticmethod
    def _evaluate_report_condition(
        condition: Dict[str, Any], row: Dict[str, Any]
    ) -> bool:
        clauses = condition.get("clauses") or []
        if not clauses:
            return True
        if condition.get("op") == "OR":
            return any(
                RuntimeReportService._evaluate_report_clause(c, row) for c in clauses
            )
        return all(
            RuntimeReportService._evaluate_report_clause(c, row) for c in clauses
        )

    @staticmethod
    def _normalize_branching_report_node(
        node: Optional[Dict[str, Any]],
    ) -> Optional[Dict[str, Any]]:
        if not isinstance(node, dict):
            return None
        field = node.get("field")
        if not isinstance(field, str) or not field:
            return None

        normalized = {
            "field": field,
            "label": node.get("label") if isinstance(node.get("label"), str) else "",
            "topN": (
                int(node.get("topN"))
                if isinstance(node.get("topN"), (int, float))
                and node.get("topN", 0) > 0
                else None
            ),
            "sortBy": (
                node.get("sortBy")
                if isinstance(node.get("sortBy"), str) and node.get("sortBy")
                else None
            ),
            "sortDir": "asc" if node.get("sortDir") == "asc" else "desc",
            "sortAbs": node.get("sortAbs") is True,
            "format": RuntimeReportService._normalize_report_format(node.get("format")),
        }

        node_filters_raw = node.get("filters")
        if (
            isinstance(node_filters_raw, dict)
            and isinstance(node_filters_raw.get("clauses"), list)
            and node_filters_raw["clauses"]
        ):
            normalized["filters"] = RuntimeReportService._normalize_report_condition(
                node_filters_raw
            )

        children_source = node.get("childrenByValue")
        if not isinstance(children_source, dict):
            children_source = node.get("conditionalChildren")
        if not isinstance(children_source, dict):
            children_source = {}
        default_child = RuntimeReportService._normalize_branching_report_node(
            node.get("defaultChild") or children_source.get("*")
        )
        if default_child:
            normalized["defaultChild"] = default_child

        branches_source = node.get("branches")
        if isinstance(branches_source, list) and branches_source:
            normalized_branches = []
            for branch in branches_source:
                if not isinstance(branch, dict):
                    continue
                norm_child = RuntimeReportService._normalize_branching_report_node(
                    branch.get("child")
                )
                normalized_branches.append(
                    {
                        "label": (
                            branch.get("label", "")
                            if isinstance(branch.get("label"), str)
                            else ""
                        ),
                        "condition": RuntimeReportService._normalize_report_condition(
                            branch.get("condition")
                        ),
                        "sourceRowPath": (
                            [str(v) for v in (branch.get("sourceRowPath") or [])]
                            if isinstance(branch.get("sourceRowPath"), list)
                            else []
                        ),
                        "sourcePathFields": (
                            [str(v) for v in (branch.get("sourcePathFields") or [])]
                            if isinstance(branch.get("sourcePathFields"), list)
                            else []
                        ),
                        "child": norm_child,
                    }
                )
            if normalized_branches:
                normalized["branches"] = normalized_branches
        else:
            children_by_value = {}
            for key, child_node in children_source.items():
                normalized_child = RuntimeReportService._normalize_branching_report_node(
                    child_node
                )
                if normalized_child and key != "*":
                    children_by_value[str(key)] = normalized_child
            if children_by_value:
                normalized["childrenByValue"] = children_by_value

        return normalized

    @staticmethod
    def _get_branching_report_branch(
        node: Dict[str, Any], row: Optional[Dict[str, Any]] = None
    ) -> Optional[Dict[str, Any]]:
        if not isinstance(node, dict) or row is None:
            return None
        branches = node.get("branches")
        if not isinstance(branches, list) or not branches:
            return None
        for branch in branches:
            if not isinstance(branch, dict):
                continue
            condition = branch.get("condition")
            if isinstance(
                condition, dict
            ) and RuntimeReportService._evaluate_report_condition(condition, row):
                return branch
        return None

    @staticmethod
    def _get_branching_report_child(
        node: Dict[str, Any], raw_value: Any, row: Optional[Dict[str, Any]] = None
    ) -> Optional[Dict[str, Any]]:
        if not isinstance(node, dict):
            return None
        branch = RuntimeReportService._get_branching_report_branch(node, row)
        if isinstance(branch, dict):
            child = branch.get("child")
            if isinstance(child, dict) and child.get("field"):
                return child
        children_by_value = node.get("childrenByValue")
        if isinstance(children_by_value, dict):
            exact_child = next((child for text, child in children_by_value.items()
                                if RuntimeReportService._means(text, raw_value)), None)
            if isinstance(exact_child, dict) and exact_child.get("field"):
                return exact_child
        default_child = node.get("defaultChild")
        if isinstance(default_child, dict) and default_child.get("field"):
            return default_child
        return None
