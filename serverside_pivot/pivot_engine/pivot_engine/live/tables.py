"""The tables that live views follow: their settings, and the database behind them."""

from __future__ import annotations

import logging
import threading
from typing import Any, Dict, Optional, Tuple

from ..backends.table_catalog import DatasetNotRegisteredError
from ..backends.table_identity import TableIdentity
from .changes import TableLog, changes_of
from .eligibility import SourceFacts
from .policy import LivePolicy
from .sources import look, source_facts

__all__ = ["LiveTable", "LiveTables"]

_LOGGER = logging.getLogger(__name__)


class LiveTable:
    """One table, whatever the number of views on it and the names that they use for it."""

    def __init__(self, name: str, identity: TableIdentity, tables: "LiveTables", controller: Any) -> None:
        self.name = name
        self.identity = identity
        self._tables = tables
        self._controller = controller
        self._known: Optional[Tuple[Any, LivePolicy, Any, SourceFacts]] = None

    @property
    def policy(self) -> LivePolicy:
        return self._tables.policy_of(self.identity)

    @property
    def log(self) -> TableLog:
        """Its changes."""
        return self._tables.log_of(self.identity)

    @property
    def version(self) -> Any:
        """It changes when the table can have other settings, or its name stand for something else, or when something
        else is found out about it (:attr:`TableLog.known`). Nothing is asked."""
        return self._tables.version, self.log.known

    def relation(self) -> Any:
        """The table without any row rule: for its metadata, never for its rows."""
        return self._controller.catalog.base_table(self.name)

    @property
    def backend(self) -> Any:
        """The connection of its database, as it was when the :meth:`facts` were asked for. Nothing is looked up."""
        relation = self._known[0] if self._known is not None else self.relation()
        return relation._find_backend(use_default=False)

    def look(self) -> None:
        """Ask the database again for what it tells about the table, if it does, and unless that was a moment ago."""
        look(self.relation(), self.identity, self.policy, self.log)

    def facts(self) -> SourceFacts:
        """What is known about its database. Read again when the table changed, and by each ``configure()``."""
        self.look()
        relation, policy, log = self.relation(), self.policy, self.log
        known, told = self._known, log.known
        if known is None or known[0] is not relation or known[1] is not policy or known[2] != told:
            facts = source_facts(relation, self.identity, policy, log,
                                 several_processes=getattr(self._controller, "distributed_runtime", None) is not None)
            known = self._known = (relation, policy, told, facts)
        return known[3]


class LiveTables:
    """Every table that has a live view or settings. All the names of a table lead to one :class:`LiveTable`."""

    def __init__(self, controller: Any) -> None:
        self._controller = controller
        self._lock = threading.Lock()
        self._tables: Dict[str, LiveTable] = {}  # by the key of the identity
        self._configured: Dict[str, LivePolicy] = {}  # by the name that the developer gave, in the order of the calls
        self._changes = 0
        self._default = LivePolicy()
        self._policies: Tuple[Any, Dict[str, LivePolicy]] = (None, {})

    @property
    def version(self) -> Tuple[int, int]:
        return self._changes, self._controller.catalog.generation

    def log_of(self, identity: TableIdentity) -> TableLog:
        return changes_of(self._controller.con).of(identity, self._controller.catalog)

    def of(self, name: str) -> LiveTable:
        """The table that ``name`` stands for. A name that finds nothing raises."""
        identity = self._controller.catalog.identify(name)
        with self._lock:
            table = self._tables.get(identity.key)
            if table is None:
                table = self._tables[identity.key] = LiveTable(name, identity, self, self._controller)
                self._changes += 1  # it may be the table that a configured name was waiting for
            return table

    def configure(self, name: str, **settings: Any) -> None:
        """Give a table its settings. The last call counts, whatever the spelling. The table may come later."""
        if not isinstance(name, str) or not name.strip():
            raise ValueError("table must be the name of a table")
        policy = LivePolicy(**settings, configured=True, table=name)
        with self._lock:
            self._configured.pop(name, None)
            self._configured[name] = policy
            self._changes += 1
        try:
            self.log_of(self._controller.catalog.identify(name)).configured(policy)
        except DatasetNotRegisteredError:
            _LOGGER.warning("There is no table %r yet: its live settings apply as soon as there is one.", name)
        except Exception:  # noqa: BLE001 - the database is away; the name is looked up when a view needs it
            _LOGGER.debug("could not look up %r", name, exc_info=True)

    def policy_of(self, identity: TableIdentity) -> LivePolicy:
        """The settings given for one of the table's names, or the default ones."""
        with self._lock:
            state = self.version
            known, policies = self._policies
            configured = None if state == known else list(self._configured.items())
        if configured is not None:
            before, policies, complete = policies, {}, True
            for name, policy in configured:
                try:
                    policies[self._controller.catalog.identify(name).key] = policy
                except DatasetNotRegisteredError:
                    continue
                except Exception:  # noqa: BLE001 - the database is away: ask again the next time
                    complete = False
                    _LOGGER.debug("could not look up %r", name, exc_info=True)
            if complete:
                with self._lock:
                    self._policies = (state, policies)
            else:
                policies = {**before, **policies}
        return policies.get(identity.key, self._default)
