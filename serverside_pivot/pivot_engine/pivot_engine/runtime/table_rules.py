"""The access rule of the table that a request names, for reads and for edits."""

from __future__ import annotations

import unicodedata
from typing import Any, Callable, Dict, Generic, List, Mapping, Optional, Tuple, TypeVar

Access = TypeVar("Access")

_OTHER_TABLES = "*"


def _parts(table: str) -> Tuple[str, ...]:
    """``Main."Sales"`` as ``("main", "sales")``."""
    name = unicodedata.normalize("NFKC", table).casefold()
    return tuple(part.strip(" \"'`[]") for part in name.split("."))


class TableRules(Generic[Access]):
    """Access rules by table name, as the server wrote them. ``"*"`` is the rule of the tables without one.

    A table has one rule, however a request spells its name: databases find ``sales`` under ``Sales`` and
    ``main.sales`` too. A name that is not in the rules, but may be a table that is, has no rule: not that of ``"*"``.
    """

    def __init__(self, rules: Optional[Mapping[str, Any]], parse: Callable[[Any], Access]) -> None:
        self._rules: Dict[str, Access] = {
            str(table).strip(): parse(access) for table, access in (rules or {}).items() if str(table).strip()}
        self._listed: Dict[str, List[Tuple[str, ...]]] = {}
        for table in self._rules:
            if table != _OTHER_TABLES:
                self._listed.setdefault(_parts(table)[-1], []).append(_parts(table))

    def of(self, table: Any) -> Optional[Access]:
        name = str(table or "").strip()
        if name in self._rules or self.may_be_listed(name):
            return self._rules.get(name)
        return self._rules.get(_OTHER_TABLES)

    def may_be_listed(self, table: str) -> bool:
        """Whether a table of the rules can be found under this name: one name is the end of the other."""
        parts = _parts(table)
        return any(
            parts[-shared:] == listed[-shared:]
            for listed in self._listed.get(parts[-1], ())
            for shared in (min(len(parts), len(listed)),)
        )
