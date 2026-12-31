"""Whether somebody else than this process writes to a DuckDB table.

DuckDB does not tell that a table changed. What this process writes to it is announced to its live views, and counted
(``live.tally``). So now and then the table is measured: if its checksum is not what the announced changes made of it,
it was written with other SQL. All of its views are then read again, and from then on at an interval, because "exact"
would promise more than is true (``TableLog.written_elsewhere``).

A measure has to be compared with an earlier one. The first of them shows the table as it was just before a view was
read, but no viewer waits for it: a transaction keeps that moment until there is time to measure it.
"""

from __future__ import annotations

from contextlib import ExitStack
import logging
from typing import Any, Dict, List, Optional, Tuple
import weakref

from ..core.connection import session, take_over
from .changes import TableLog
from .checks import Check, Viewed
from .eligibility import EXACT
from .freshness import now
from .push import columns_of, schema_version_of
from .scheduler import NEVER, Limits
from .tally import Checksum, Tallies, Tally, checksums

__all__ = ["LATE_NOTICE", "Audit"]

_LOGGER = logging.getLogger(__name__)

_CHEAP = 1 / 20  # of the time: what the measures of a table may take as long as they find nothing
_AFTER_OPENING = 0.25  # seconds: a page that opens reads what it shows first
LATE_NOTICE = 1.0  # seconds: an application that writes with its own SQL calls notify_changed() right after it


class _Snapshot:
    """A table at one moment, which an open transaction keeps until it is measured."""

    def __init__(self, backend: Any, log: TableLog) -> None:
        """The caller holds the lock of the log: every announced change is in the table, or comes after ``number``."""
        self.backend, self.as_of, self.number = backend, now(), log.now()
        with ExitStack() as opened:
            self.cursor = opened.enter_context(session(backend)).con
            self.cursor.execute("BEGIN TRANSACTION")
            self.columns = columns_of(self.cursor, log.table)  # the first statement decides what the others see
            self.close = opened.pop_all().close
        self.tally: Optional[Tally] = None  # was opened at this moment
        self.added: Dict[Tally, Checksum] = {}  # what the announced changes had added to each open tally
        self.is_measured = False  # now, by the scheduler


class Audit(Check):
    """Measures a DuckDB table now and then, as long as somebody looks at one of its views."""

    limits = Limits(rests=True)

    def __init__(self, log: TableLog) -> None:
        super().__init__(log.checks)
        self.gate = log.changes.gate
        self._log = log
        # Everything below is changed only under the lock of the log.
        self._tallies = Tallies()
        self._columns: Tuple[str, ...] = ()  # of the table
        self._counted: "weakref.WeakSet[Any]" = weakref.WeakSet()  # the views whose columns are all in the tallies
        self._snapshots: Tuple[_Snapshot, ...] = ()  # to be measured, the oldest first
        self._suspected: Optional[Tuple[float, int]] = None  # when a notice would be too late, and the mark

    @property
    def tells(self) -> bool:
        return bool(self._tallies)

    # ------------------------------------------------------------- what is counted

    def before_read(self, view: Viewed) -> int:
        """No change can stay unseen that is made after this, in a column that ``view`` mentions."""
        with self._log.lock:
            # Once the last view has left, another audit may count the changes of the table.
            if view in self.views and not (self._tallies and view in self._counted) and self._is_worth_it():
                self._log.tallies = self._tallies
                self._cover(list(self.views), view.backend)
            return self.mark

    def _cover(self, views: List[Viewed], backend: Any) -> None:
        """Count the changes in every column that one of the views mentions."""
        latest = self._snapshots[-1] if self._tallies and self._snapshots else None
        if not self._tallies or not self._tallies.count(self._mentioned(views)):
            if latest is None or latest.is_measured or latest.number < self._log.changed_at:
                latest = self._snapshot(backend)
            if latest.tally is not None:  # the new one has its columns, and starts at the same moment
                self._tallies.drop(latest.tally)
            latest.tally = self._tallies.open(self._mentioned(views))
            latest.added = {tally: tally.added for tally in self._tallies}
        self._counted = weakref.WeakSet(views)

    def _snapshot(self, backend: Any) -> _Snapshot:
        """The table as it is now. If it has other columns than before, nothing is counted any more."""
        taken = _Snapshot(backend, self._log)
        self._log.define(schema_version_of(taken.columns.items()))
        if not self._tallies:  # whatever is there from before cannot be compared with this
            self._discard()
            self.mark += 1
        self._columns = tuple(taken.columns)
        self._snapshots += (taken,)
        return taken

    def _mentioned(self, views: List[Viewed]) -> List[str]:
        return [name for name in self._columns if any(view.mentions(name) for view in views)]

    def _discard(self) -> None:
        for snapshot in self._snapshots:
            if not snapshot.is_measured:  # or else run() closes it
                snapshot.close()
        self._snapshots = ()

    def _is_worth_it(self) -> bool:
        """Whether a measure takes less than the reads that it makes needless."""
        return self._pace.seconds is None or self._pace.seconds <= sum(view.cost for view in list(self.views))

    def close(self) -> None:
        with self._log.lock:
            self._tallies.close()
            self._discard()

    # ------------------------------------------------------------- the measures

    def due(self) -> float:
        looked_after, snapshots, suspected = self._is_looked_after(), self._snapshots, self._suspected
        if suspected is not None:
            return suspected[0]
        if snapshots:
            return max(self._pace.free, snapshots[0].as_of + _AFTER_OPENING)
        return self._pace.next_look(self._shortest) if looked_after and self._tallies else NEVER

    def run(self) -> None:
        if self._suspected is not None:
            return self._after_the_notice()
        started, snapshot = now(), None
        try:
            with self._log.lock:
                views = list(self.views)
                if not self._tallies or not views:
                    return self._discard()
                snapshot = self._snapshots[0] if self._snapshots else self._snapshot(views[0].backend)
                if not self._tallies:  # it has other columns
                    return self._discard()
                snapshot.added = snapshot.added or {tally: tally.added for tally in self._tallies}
                snapshot.is_measured = True
                take_over(snapshot.backend, snapshot.cursor)  # a viewer opened it
                counted = [tally for tally in snapshot.added if tally in self._tallies]
            found = checksums(snapshot.cursor, self._log.table.sql, [tally.columns for tally in counted])
        except Exception as exc:  # noqa: BLE001 - whatever the database reports, it cannot be told what changed
            self._pace.failed(started, now())
            self._cannot_tell(exc)
        else:
            self._pace.worked(started, now())
            self._compare(snapshot, dict(zip(counted, found)))
        finally:
            if snapshot is not None and snapshot.is_measured:
                snapshot.close()

    def _compare(self, snapshot: _Snapshot, measured: Dict[Tally, Checksum]) -> None:
        with self._log.lock:
            self._snapshots = tuple(each for each in self._snapshots if each is not snapshot)
            known = [tally for tally in measured if tally in self._tallies]
            if not known:  # a change that could not be counted came between
                return
            changed = False
            for tally in known:
                rest = measured[tally].without(snapshot.added[tally])
                changed, tally.rest = changed or tally.rest not in (None, rest), rest
            for tally in known[:-1]:  # the last one has their columns too
                self._tallies.drop(tally)
            self._pace.interval = None if changed else self._until_the_next()
            if not changed:
                self.as_of = snapshot.as_of
                if not self._is_worth_it():
                    self._tallies.close()
                    self._discard()
                return
            if not self._log.written_elsewhere and any(view.mode == EXACT for view in list(self.views)):
                self._suspected = now() + LATE_NOTICE, self.mark
                return
        self._tell_the_views()

    def _until_the_next(self) -> float:
        """From the start of the last measure, which found nothing, to the next one. A write that comes between is on
        the screens within ``max_staleness``."""
        seconds = self._pace.seconds or 0.0
        return min(seconds / _CHEAP, self._longest - seconds - LATE_NOTICE)

    def _after_the_notice(self) -> None:
        """If the change was announced meanwhile, the tallies were closed, and the views are read again anyway."""
        with self._log.lock:
            suspected, self._suspected = self._suspected, None
            if suspected is None or not self._tallies or self.mark != suspected[1]:
                return
        self._tell_the_views()

    def _tell_the_views(self) -> None:
        log = self._log
        with log.lock:
            # What is measured now is what the next measures are compared with, so nothing is added to the tallies.
            log.add(row_deltas_complete=False, source="elsewhere",
                    checksums=dict.fromkeys(self._tallies.columns, Checksum()))
            known, log.written_elsewhere = log.written_elsewhere, True  # after the entry: a view stops with it
        if not known:
            _LOGGER.warning(
                "The table %s was written with other SQL than push_stream_changes(), without notify_changed(). From "
                "now on its live views are read again at an interval, until the application restarts.", log.table.name)
        log.changes.tell(log.table.names, but=log)

    def _cannot_tell(self, why: Exception) -> None:
        with self._log.lock:
            self._discard()
            if not self.views:
                return
            if self._tallies:
                self._log.add(row_deltas_complete=False)  # which closes them
        _LOGGER.log(logging.WARNING if self._pace.failures == 1 else logging.DEBUG,
                    "The table %s could not be measured, so its live views are read again: %s: %s",
                    self._log.table.name, type(why).__name__, why)
