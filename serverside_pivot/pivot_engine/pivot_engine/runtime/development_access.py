"""The tables that a Dash pivot answers for when it is registered for development, without a dataset policy."""

from __future__ import annotations

import logging
import threading
from typing import Any, FrozenSet, Iterable, Optional, Tuple

from ..security_events import log_authorization_denied
from .dash_layout import component_props, id_covers, layouts_of, normalize_id
from .dataset_authorization import (
    DatasetTableAccess,
    RowScopeGrant,
    RuntimeDatasetAuthorizationError,
    RuntimeDatasetAuthorizer,
)
from .table_rules import TableRules

__all__ = ["DevelopmentAccess", "NoTableGiven", "development_access", "named_tables"]

_LOGGER = logging.getLogger(__name__)
_ROLE = "developer"
_EVERY_ROW = {"roles": {_ROLE}, "rowSecurity": {"mode": "global"}}
_HOW_TO_GIVE = ("Give it a table as the table of its component in the layout of the application, or by name in "
                "its registration: tables=[...].")


class NoTableGiven(RuntimeDatasetAuthorizationError):
    """A pivot that is registered for development has no table to answer for."""

    def __init__(self) -> None:
        super().__init__(f"This pivot is registered for development and has no table. {_HOW_TO_GIVE}")


class DevelopmentAccess(RuntimeDatasetAuthorizer):
    """The rule of a Dash pivot that is registered for development, without a dataset policy: every row of the
    tables that the application's server code gave this pivot.

    Server code gives a pivot a table by name in its registration (``tables``, ``allowed_drill_tables``), or as
    the ``table`` of its component in a layout of the application. A request names a table as server code does,
    like under a dataset policy. A name is one table: the rule of every table, ``"*"``, belongs to a policy.
    """

    def __init__(self, app: Any, pivot_id: Any) -> None:
        super().__init__()
        self._app = app
        self._pivot_id = pivot_id
        self._tables: FrozenSet[str] = frozenset()
        self._lock = threading.Lock()
        self._advised = False

    def give(self, tables: Optional[Iterable[Any]]) -> None:
        """Add ``tables`` to those that this pivot answers for."""
        if isinstance(tables, str):
            tables = [tables]
        names = frozenset(str(table).strip() for table in tables or ()) - {"", "*"}
        with self._lock:
            if not names <= self._tables:
                self._tables |= names
                self._rules = TableRules(dict.fromkeys(self._tables, _EVERY_ROW), DatasetTableAccess.from_value)

    def answers_for(self, table: Any) -> bool:
        """Whether server code gave this pivot ``table``. A layout can be set, or changed, after the registration:
        the layouts are read again for a table that they did not show so far."""
        if self._rules.of(table) is None:
            self.give(
                props["table"]
                for layout in layouts_of(self._app)
                for props in component_props(layout)
                if isinstance(props.get("table"), str) and id_covers(self._pivot_id, props.get("id"))
            )
        return self._rules.of(table) is not None

    def authorize(self, *, principal: Any, table: str, operation: str = "read") -> RowScopeGrant:
        if not self.answers_for(table):
            self._advise()
            if not self._tables:
                log_authorization_denied(principal=principal, table=table, operation=operation, reason="no_table_given")
                raise NoTableGiven()
        return super().authorize(principal=principal, table=table, operation=operation)

    @staticmethod
    def _role(principal: Any) -> str:
        return _ROLE

    def _advise(self) -> None:
        """Tell the developer, once, which tables this pivot answers for and how to give it one."""
        with self._lock:
            advised, self._advised = self._advised, True
        if advised:
            return
        pivot = normalize_id(self._pivot_id)
        if self._tables:
            _LOGGER.warning(
                "Pivot %s is registered for development (dev_unauthenticated): it answers for the tables that the "
                "application's server code gave it (%s), and a request named another one. To add a table, name it "
                "in the registration of the pivot: tables=[...].", pivot, ", ".join(sorted(self._tables)))
        else:
            _LOGGER.warning(
                "Pivot %s is registered for development (dev_unauthenticated) and has no table, so it answers "
                "for none. %s", pivot, _HOW_TO_GIVE)


def named_tables(tables: Optional[Iterable[Any]]) -> Tuple[str, ...]:
    """The names of ``tables``, the parameter of a registration.

    A name is one table. A registration that names ``"*"`` is refused: a dataset policy answers for every table.
    """
    names = tuple(str(table).strip() for table in ([tables] if isinstance(tables, str) else tables or ()))
    if "*" in names:
        raise ValueError(
            'tables names the tables of a pivot one by one, and "*" is not the name of a table. '
            "A dataset policy can answer for every table.")
    return names


def development_access(app: Any, pivot_id: Any, tables: Optional[Iterable[Any]] = None) -> DevelopmentAccess:
    """The development rule of one pivot of ``app``, with ``tables`` among those that it answers for.

    A pivot has one rule, whichever registration function names it.
    """
    rules = getattr(app, "_pivot_development_access", None)
    if rules is None:
        rules = {}
        setattr(app, "_pivot_development_access", rules)
    access = rules.setdefault(normalize_id(pivot_id), DevelopmentAccess(app, pivot_id))
    access.give(tables)
    return access
