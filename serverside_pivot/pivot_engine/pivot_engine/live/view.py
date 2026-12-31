"""One live view in memory, for all the viewers who see the same rows and measures.

Its *mode* says how it follows its table (``live.eligibility``). Exact: the rows that changed are counted in its
groups, and what only the database computes is read again beside them. Refresh: the whole view is read again. Reload:
the view is not held here, it only tells that something changed, and each screen reads its own rows.

A viewer waits for the database when a view is opened. After that the scheduler of the database reads in the background,
one read at a time for a view, and a viewer waits for a read only if it is known to take a moment. Until it is done they
see the last state, which says how old it is.

A frame names the way in which a change reached the view:

- ``tier_a_incremental``: the rows that changed are counted in the groups
- ``tier_b_targeted_sql``: the same, and the database has to tell a figure that no group knows any more, such as the
  next smallest value when the smallest one is removed
- ``tier_c_authoritative``: the whole view is read again, from one committed state
"""

from __future__ import annotations

from concurrent.futures import CancelledError, Future, TimeoutError as FutureTimeoutError
from contextlib import contextmanager
from dataclasses import dataclass, replace
from functools import partial
import logging
import math
import threading
from typing import (
    Any,
    Callable,
    Collection,
    Dict,
    FrozenSet,
    Iterator,
    List,
    Mapping,
    NamedTuple,
    Optional,
    Sequence,
    Set,
    Tuple,
    Union,
)

from ..core import postgres
from ..core.authority.scope import compile_scope_predicate, connections_of, is_protecting, scoped_execution
from ..core.connection import first_row
from ..core.rejection import RequestRejected
from ..resource_governor import (
    SYSTEM_ACCOUNT,
    ResourceExhaustedError,
    ResourceGovernor,
    ResourceKind,
    ResourceLease,
    WorkloadAccount,
)
from ..streaming.exact_measure_engine import (
    AmbiguousColumn,
    ExactMeasureEngine,
    GroupSufficientStats,
    PivotColumns,
    shows_row_totals,
    split_live_measures,
)
from ..streaming.record_reader import Comparing, Undecided
from ..transport.core_bridge import ViewOrder, view_order, view_records
from ..types.pivot_spec import Measure, PivotSpec
from .changes import CommittedChangeBatch, Follower, TableLog
from .checks import Check
from .collation import LearnedOrder, Unplaced
from .eligibility import (
    EXACT,
    REFRESH,
    RELOAD,
    UNAVAILABLE,
    ExactLiveUnavailable,
    LiveDecision,
    Reason,
    SourceFacts,
    ViewFacts,
    decide,
    token_failed,
    too_many_groups,
    view_facts,
)
from .freshness import Freshness, freshness, now
from .policy import LivePolicy
from .refresh import NotHeld
from .rows import Arrangement, Figures, FromDatabase, ShownRows
from .scheduler import NEVER, Gate, Limits, Pace
from .state import ViewState
from .tables import LiveTable

__all__ = ["LiveQueryDelta", "SharedLiveQuery", "Timing", "record_rules_of"]

_LOGGER = logging.getLogger(__name__)

_WATCHED_SECONDS = 15.0  # after a viewer has last asked for the view
_FOLLOWED_WITHIN = 10.0  # a viewer waits so long for the database to tell the changes of the table, if they have to
_PLACED_WITHIN = 1.0  # the database tells within that where a new text goes. If not, the view is known to be behind


class _Patience(NamedTuple):
    """A viewer waits up to ``seconds`` for a read that took less than ``short`` the last time."""

    short: float
    seconds: float


_FOR_THE_VIEW = _Patience(short=0.25, seconds=0.5)
_FOR_ITS_LAST_FIGURES = _Patience(short=0.025, seconds=0.05)  # the others are up to date

_BYTES_PER_CELL = 96  # of one measure in one group and pivot column
_SMALLEST_LEASE = 4096
_NO_MEMORY = Reason(
    "server_memory", "The server has no memory left for this view",
    "Give the live views more memory, or close some of them")


@dataclass(frozen=True)
class LiveQueryDelta:
    """How a change reached a live view, which has every change up to ``source_revision`` now."""

    source_revision: int
    strategy_used: str  # "tier_a_incremental" | "tier_b_targeted_sql" | "tier_c_authoritative"


class Timing(NamedTuple):
    """Of a view that is open, in seconds. None is not known, or does not happen."""

    interval: Optional[float] = None  # between two looks at its table
    age: Optional[float] = None
    read: Optional[float] = None

    def to_dict(self) -> Dict[str, Optional[int]]:
        names = "current_interval_ms", "data_age_ms", "last_refresh_ms"
        return {name: None if seconds is None else round(seconds * 1000) for name, seconds in zip(names, self)}


class _Plan(NamedTuple):
    """What a read of the whole view gives in one mode, and what is read beside it."""

    mode: str
    engine: ExactMeasureEngine
    beside: ExactMeasureEngine
    aliases: FrozenSet[str]  # the measures that the view takes from the reads beside it


def _plan_of(mode: str, spec: PivotSpec) -> _Plan:
    whole: List[Measure] = [] if mode == RELOAD else list(spec.measures or [])
    beside: List[Measure] = []
    aliases: Set[str] = set()
    if mode == EXACT:
        whole, beside, aliases = split_live_measures(whole)
    totals = shows_row_totals(spec)
    return _Plan(mode, ExactMeasureEngine(whole, row_totals=totals), ExactMeasureEngine(beside, row_totals=totals),
                 frozenset(aliases))


def record_rules_of(spec: PivotSpec, row_scope: Any) -> Tuple[PivotSpec, Any]:
    """``(spec, grant)`` that select the view's rows. A protecting grant is applied to the table itself, with the
    predicate of every other read; any other scope only adds filters."""
    if is_protecting(row_scope):
        return spec, row_scope
    selected = spec.copy()
    selected.filters = [*(spec.filters or []), *_filters_of(row_scope)]
    return selected, None


def _filters_of(row_scope: Any) -> List[Dict[str, Any]]:
    """The filters that a right adds to a view."""
    apply_to = getattr(row_scope, "apply_to_filters", None)
    applied = apply_to({}) if callable(apply_to) else {}
    out: List[Dict[str, Any]] = []
    for field_name, spec in (applied.items() if isinstance(applied, Mapping) else ()):
        if isinstance(spec, Mapping):
            if "field" in spec or "conditions" in spec:
                out.append(dict(spec))
            else:
                out.append({"field": field_name, "op": spec.get("op") or spec.get("type") or "=",
                            "value": spec.get("value"), "caseSensitive": True})
        elif isinstance(spec, (list, tuple, set)):
            out.append({"field": field_name, "op": "in", "value": list(spec), "caseSensitive": True})
        else:
            out.append({"field": field_name, "op": "=", "value": spec, "caseSensitive": True})
    return out


def _texts_in(value: Any) -> Iterator[str]:
    """Every text in plain data."""
    if isinstance(value, str):
        yield value
    elif isinstance(value, Mapping):
        yield from _texts_in([*value.keys(), *value.values()])
    elif isinstance(value, (list, tuple, set, frozenset)):
        for each in value:
            yield from _texts_in(each)


class SharedLiveQuery:
    """One live view in memory, for all the viewers who see the same rows and measures (a ``scheduler.Job``)."""

    def __init__(
        self,
        *,
        live_key: Any,
        spec: PivotSpec,
        table: LiveTable,
        controller: Any,
        source_adapter: Any,
        comparison_service: Any,
        resource_governor: ResourceGovernor,
        account: WorkloadAccount = SYSTEM_ACCOUNT,
        row_scope: Any = None,
        max_bytes: int = 16 * 1024 * 1024,
    ) -> None:
        self.live_key = live_key
        self.spec = spec
        self._table = table
        self._controller = controller
        self._source_adapter = source_adapter
        self._comparison_service = comparison_service
        self._governor = resource_governor
        self._account = account
        self._max_cells = max(0, int(max_bytes)) // _BYTES_PER_CELL
        self._lease: Optional[ResourceLease] = None

        self._row_scope = row_scope
        self._record_spec, self._grant = record_rules_of(spec, row_scope)
        # A baseline has no grant on it, so it gets the right as filters.
        self._effective_filters: List[Dict[str, Any]] = [*(spec.filters or []), *_filters_of(row_scope)]
        self._asked_for = "\n".join(_texts_in(self._effective_spec().to_dict())).casefold()

        # How the view is to be kept up to date, and the settings and the facts that say so. None before the first read.
        self.decision: Optional[LiveDecision] = None
        self._settings: Optional[Tuple[LivePolicy, SourceFacts]] = None
        self._followed: Any = None  # the version of the table's settings when they were followed
        # The columns of the table, how their values are compared, and what the view needs of them.
        self._defined: Optional[Tuple[Any, Comparing, ViewFacts]] = None
        # Why the table cannot be shown like this any more, and the number of its last change then.
        self._refused: Optional[Tuple[RequestRejected, int]] = None
        # Why the view cannot be held, as a read found out under these settings.
        self._forgone: Tuple[Optional[LivePolicy], Tuple[Reason, ...]] = (None, ())

        self._plans: Dict[str, _Plan] = {}
        self._shown = self._plan_in(EXACT)  # of the state
        self.state = ViewState(self._shown.engine, {})
        # Why the server does not have the figures of the view, which Compare and Freeze need. None if it has them.
        self.not_held: Optional[NotHeld] = None
        # What only the database computes, as it was in the last background read of it: see refresh_deferred().
        self._deferred: Optional[ViewState] = None
        self._alongside: Optional[ViewState] = None  # the figures in memory as they were in that same state
        # The view shows the last state that it can have as a whole, until it is read again.
        self._ended = False
        self._closed = False
        # The last revision that touched each group, per pivot column, and the last that touched any of them.
        self._touched: Dict[str, Dict[str, int]] = {}
        self._touched_everywhere = 0
        self._last_touch = 0
        self.version = 0  # grows with each change that a viewer may see
        self._strategies: Dict[str, int] = {}  # the last version that came about in each of these ways
        # These grow when any group of this view changed, and when one was added or removed.
        # A chart beside the table reads its rows again when they concern it.
        self.changed_revision = 0
        self.structure_revision = 0
        self._opened_with = -1  # the first of them after the first read
        self._highest = 0  # the last revision of the states before this one: a read can have a lower one
        self._lock = threading.RLock()  # never held while the database reads
        self.ref_count: int = 0
        self.query_epoch: int = 1
        self.schema_version: str = live_key.schema_version
        # True until the state has been read, and after a change that could not be counted in it.
        self._behind = True
        self._unplaced_since = math.inf  # a change waits: the database has to say where its texts go
        self._follower: Optional[Follower] = None  # of the table, since before the last read of the whole view

        # The reads. The scheduler runs them, or the viewer who opens the view.
        self._scheduler = source_adapter.changes.scheduler
        self.gate: Gate = source_adapter.changes.gate
        self.limits = Limits()
        self._told = NEVER  # what the scheduler knows of when the next read is due
        self._reading = threading.RLock()  # by whoever reads the whole view
        self._whole, self._beside = Pace(share=1 / 3), Pace(share=1 / 2)
        self._read_at = -math.inf  # the last read of the whole view
        self._reached_at = -math.inf  # when the database last answered, or was written to by this process
        self._check: Optional[Check] = None  # what tells that the table changed, if something does
        self._mark = -1  # of the check, just before that read
        self.last_error: Optional[str] = None  # of the database, since the last read that worked
        # The next background read, once a viewer has asked for it.
        self._recompute: Optional["Future[None]"] = None
        self._asked_at = 0.0
        self._seen_at = -math.inf  # by a viewer
        self._listeners: Set[Callable[[], None]] = set()  # the open streams

    @property
    def groups(self) -> Mapping[str, GroupSufficientStats]:
        """The groups of the view by canonical path, for the measures that are kept in memory."""
        return self.state.groups

    @property
    def col_keys(self) -> Tuple[str, ...]:
        return self.state.col_keys

    @property
    def closed(self) -> bool:
        return self._closed

    @property
    def last_applied_revision(self) -> int:
        """The last change of the table that the view has."""
        return self.state.revision

    @property
    def shown_revision(self) -> int:
        """A number that grows with each change of what the view shows, also with those that nobody announced."""
        return max(self.state.revision, self.changed_revision, self._highest)

    # ------------------------------------------------------------- how it is kept up to date

    @property
    def mode(self) -> str:
        """How the state that is shown is kept up to date."""
        return UNAVAILABLE if self.stopped is not None else self._shown.mode

    @property
    def stopped(self) -> Union[None, ExactLiveUnavailable, RequestRejected]:
        """Why the view does not follow its table any more, and keeps its last state: it was to be exact and cannot be,
        or the table cannot be shown like this since it changed."""
        if self._refused is not None:
            return self._refused[0]
        if self.decision is None or self.decision.mode != UNAVAILABLE:
            return None
        return ExactLiveUnavailable(self.spec.table, self.decision.reasons)

    def decide(self) -> LiveDecision:
        """How the view is kept up to date under the settings of now, and why. It reads metadata, never a row."""
        schema, settings = self.state.schema, (self._table.policy, self._table.facts())
        if schema is None:
            schema, _ = self._controller.table_schema(self.spec.table)
        decision, check = self.decision, self._check
        if decision is None or not self._was_blind or self._has_new_settings:
            decision = self._decide(schema, *settings)
        if check is not None and check.failure is not None and decision.mode in (REFRESH, RELOAD):
            decision = replace(decision, reasons=(*decision.reasons, token_failed(check.failure)))
        return decision

    def _decide(self, schema: Any, policy: LivePolicy, source: SourceFacts) -> LiveDecision:
        return decide(policy, self._facts_with(schema, policy, source.comparing), source)

    @property
    def _comparing(self) -> Comparing:
        """How the database of the table compares values."""
        return self._settings[1].comparing if self._settings is not None else Comparing()

    def _facts_with(self, schema: Any, policy: Optional[LivePolicy], comparing: Comparing) -> ViewFacts:
        """What the view needs, if its table has the columns ``schema``, and what reads found out under ``policy``."""
        if self._defined is None or self._defined[:2] != (schema, comparing):
            self._defined = schema, comparing, view_facts(self._record_spec, schema, self._grant, comparing)
        view, (found_with, found) = self._defined[2], self._forgone
        return replace(view, not_held=(*view.not_held, *found)) if found and found_with is policy else view

    def most_groups(self, measures: int) -> int:
        """How many groups, once per pivot column, a state with so many measures may have."""
        return self._max_cells // max(1, measures)

    @property
    def _has_new_settings(self) -> bool:
        return self._settings is None or self._followed != self._table.version

    def _follow_settings(self) -> Tuple[LivePolicy, SourceFacts]:
        """Decide again if the table has other settings than before, or its database, which may be asked for them."""
        self._controller.follow_changes()  # one that redefines the table gives it another version
        version = self._table.version
        if self._settings is not None and self._followed == version:
            return self._settings
        try:
            self._table.look()
            version = self._table.version
            policy, source = self._table.policy, self._table.facts()
        except RequestRejected:  # its name leads nowhere, until it is given to something
            self._followed = version
            raise
        log = self._source_adapter.log_of(self.spec.table)
        self._rely_on(log, policy, source)
        self.advance()  # so that a view that stops now is known to miss what was committed before
        with self._lock:
            self._followed, known = version, self._settings
            if self._refused is not None:  # it may be possible by now
                self._refused, self._behind = None, True
            # A developer who gives the same settings again wants the view to try again.
            if known is None or known[0] is not policy or known[1] != source:
                known = self._settings = policy, source
                self.gate = (self._source_adapter.changes if source.local else log).gate
                self.limits = Limits(policy.concurrent_reads(local=source.local),
                                     policy.reads_per_minute(local=source.local), rests=source.local)
                self._whole.interval = None
                self._decide_locked()
            return known

    def _rely_on(self, log: TableLog, policy: LivePolicy, source: SourceFacts) -> None:
        """Take the check that tells whether the table changed. The views of a table share it."""
        check, make = None, source.check
        if make is not None:
            key = source.change_token if policy.change_token is None else id(policy.change_token)
            check = log.checks.join(self, key, lambda: make(log))
        with self._lock:
            if self._closed:
                left = check
            elif check is self._check:
                left = None
            else:
                left, self._check, self._mark = self._check, check, -1
        if left is not None:  # without the lock: this can wait for the database
            left.leave(self)

    def _decide_locked(self) -> None:
        """Take the settings of now for the state that is shown. If it needs another mode, it is read again."""
        if self.state.schema is not None and self._settings is not None:
            self.decision = self._decide(self.state.schema, *self._settings)
            self._behind = self._behind or self.decision.mode not in (UNAVAILABLE, self._shown.mode)
            self._ended = self._ended and (self._behind or self.decision.mode == UNAVAILABLE)

    def _plan_in(self, mode: str) -> _Plan:
        if mode not in self._plans:
            self._plans[mode] = _plan_of(mode, self.spec)
        return self._plans[mode]

    # ------------------------------------------------------------- when it is read

    def _lacks(self) -> Optional[Pace]:
        """The pace of the read that it takes to show the view as it is now. None if there is nothing to read."""
        if self._has_new_settings:
            return self._whole
        if self.stopped is not None:
            return self._whole if self._lacks_its_end or self._refused is None and self._was_blind else None
        return self._whole if self._behind else self._beside if self.syncing else None

    @property
    def _lacks_its_end(self) -> bool:
        """Whether a view that is to stop is read once more, so that it ends on one state."""
        return not self._ended and (self._behind or self.syncing)

    @property
    def _was_blind(self) -> bool:
        """Whether the view is not exact only because its last read could not tell which changes it had."""
        return (self.decision is not None and self.decision.waits
                and self._settings is not None and self._settings[1].pending is None)

    @property
    def _is_told(self) -> bool:
        """Whether the view is exact and is to stay so, and no change of its table stays unseen."""
        if self._settings is None or self.decision is None or not self.decision.mode == self._shown.mode == EXACT:
            return False
        return not self._settings[1].streamed or (
            self._follower is not None and self._follower.log.tells_every_change)

    # What a check of the table asks (``live.checks.Viewed``).

    def looked_after(self) -> Optional[LivePolicy]:
        """The settings of its table, as long as a change of it could stay unseen by somebody who looks at the view."""
        decision = self.decision
        if (self._settings is None or decision is None or not decision.automatic
                or decision.mode == UNAVAILABLE and not decision.waits
                or now() - self._seen_at > _WATCHED_SECONDS):
            return None
        policy, source = self._settings
        return policy if decision.mode != EXACT or source.audited or source.streamed else None

    @property
    def needs_every_change(self) -> bool:
        """Whether somebody looks at it, and it has to be told each change of the table: it is exact, or waits only for
        that."""
        decision = self.decision
        return decision is not None and (decision.mode == EXACT or decision.waits) and self.looked_after() is not None

    def mentions(self, column: str) -> bool:
        """Whether the view can show something of ``column``: only if its name is in what was asked for, or in the
        right of its viewers."""
        return column.casefold() in self._asked_for

    @property
    def backend(self) -> Any:
        """The connection through which it reads its table. It is not looked up."""
        return self._table.backend

    @property
    def cost(self) -> float:
        """What it takes to read the view just to know whether it changed, in seconds."""
        if self.decision is None or self.decision.mode in (EXACT, RELOAD):  # no read of it here would tell that
            return math.inf
        return self._whole.seconds or 0.0

    def _next_look(self) -> float:
        """When the whole view is read because a change of its table can stay unseen: at an interval, or as soon as
        something tells that the table can have changed."""
        policy, decision = self.looked_after(), self.decision
        if (policy is None or decision is None or decision.mode == UNAVAILABLE or self._is_told
                or self._is_unchanged() and not self._was_blind):
            return NEVER
        shortest = self._shortest(policy)
        told = self.state.as_of if self._shown.mode == EXACT else -math.inf  # it had every change until then
        return max(self._whole.next_look(shortest), told + shortest)

    def disagrees_with_the_table(self) -> None:
        """A screen got other rows from the table than this view has in their place. As long as nothing changed since
        the view was opened they can be older than it, from a cache: that is dropped, and the screens read their rows
        again. Or the table changed and nobody told: look at it again as soon as its settings allow."""
        if self.changed_revision == self._opened_with:
            self._source_adapter.found_changed(self.spec.table)
            with self._lock:
                self.changed_revision = self.structure_revision = self.shown_revision + 1
        self._whole.interval = None
        check = self._check
        if check is not None:
            check.look_sooner()
        self._scheduler.wake()

    def _shortest(self, policy: LivePolicy) -> float:
        """Between two looks, in seconds."""
        return max(policy.refresh_interval, self._time_for_the_screens())

    def _time_for_the_screens(self) -> float:
        """How long the budget of the table lasts, in seconds, if every screen reads its own rows once."""
        if self._shown.mode != RELOAD or not self.limits.per_minute:
            return 0.0
        return 60.0 * self.ref_count / self.limits.per_minute

    def _is_unchanged(self) -> bool:
        """Whether something tells that the table is as it was when the view was read, or that every change since then
        was announced."""
        check = self._check
        return check is not None and check.tells and check.mark == self._mark

    def _due(self) -> float:
        lacking = self._lacks() if self._recompute is not None and not self._recompute.done() else None
        return self._next_look() if lacking is None else max(self._asked_at, lacking.free)

    def due(self) -> float:
        """When the scheduler has to read: soon if a viewer asked for something that the view does not know, and now and
        then if a change of the table can stay unseen."""
        self._told = NEVER  # until it is told: whatever comes in between is earlier
        self._told = self._due()
        return self._told

    def run(self) -> None:
        """Read what the view does not know, under the right of its viewers and no other one."""
        asked, pace, started = self._recompute, self._whole, now()
        try:
            with self._until_refused(), scoped_execution(
                    self._row_scope, connections=connections_of(self._controller) if self._grant is not None else ()):
                self._follow_settings()
                with self._reading:  # a viewer who opens the view may have read it just now
                    self.advance()
                    whole = self._lacks() is self._whole or self._next_look() <= now()
                    if whole:
                        self.initialize()
                if not whole and self.stopped is None and self.syncing:
                    pace = self._beside
                    self._complete()
                    pace.worked(started, now())
            self._reached_at = now()
        except RequestRejected:
            pace.worked(started, now())
        except Exception as exc:  # noqa: BLE001 - whatever the database reports, the view keeps its last state
            pace.failed(started, now())
            self.last_error = f"{type(exc).__name__}: {exc}"
            self._give_up_after(pace)
            if not self._closed:
                _LOGGER.log(
                    logging.WARNING if pace.failures == 1 else logging.DEBUG,
                    "The live view of %s could not be read. It shows its last state, and is read again in %.0f s",
                    self.spec.table, max(0.0, pace.free - now()), exc_info=True)
        finally:
            self._answer(asked)
            self._tell()

    def _give_up_after(self, failed: Pace) -> None:
        """The database has not answered for longer than the view may be old: show one state of it, the last one that
        knew every figure. If a read beside the view failed, the whole view is tried first."""
        with self._lock:
            if self._settings is None or now() - self._reached_at <= self._settings[0].max_staleness:
                return
            if failed is self._whole:
                self._end_locked()
            else:
                self._behind = True

    @contextmanager
    def _until_refused(self) -> Iterator[None]:
        """Around the reads of the view. If the table cannot be shown like this any more, the view stops until the table
        changes again."""
        known = self._source_adapter.changes.number
        try:
            yield
        except RequestRejected as exc:
            with self._lock:
                self._refused = exc, known
                self._end_locked()
            raise

    def _complete(self) -> None:
        """Read the figures that the view does not know, beside those that it knows."""
        if self._settings is not None and self._settings[1].streamed:
            # The read can have a change that nobody told yet: all the figures of the view have to come from it.
            self._read_whole(complete=True)
            return
        try:
            if self.state.lost:
                self._recover_lost(self._read_beside(self._shown.engine))
            else:
                with self._lock:
                    alongside = self.state.copy()
                self._install_deferred(self._read_deferred(), alongside)
        except NotHeld as found:  # there are too many of them
            with self._lock:
                self._outgrown_locked(found.reason)

    def _answer(self, asked: Optional["Future[None]"] = None) -> None:
        """Nobody waits any longer for a read that has ended, or that is not needed any more."""
        with self._lock:
            for waiting in (asked, None if self._lacks() is not None else self._recompute):
                if waiting is not None and not waiting.done():
                    waiting.set_result(None)

    def refresh_deferred(self, *, wait: bool = True) -> None:
        """Ask for what the view does not know since its table changed: figures that only the database computes, or the
        whole view if a change could not be counted in it.

        One read runs at a time and has the newest state, so the commits made meanwhile are covered together by the next
        one. The caller holds up no commit and no other view, and waits only for a read that is known to take a moment;
        for one of the whole view only if they ``wait``.
        """
        with self._lock:
            lacking = None if self._closed else self._lacks()
            if lacking is None and self._next_look() > now():
                return
            asked = self._recompute
            if asked is None or asked.done():
                asked, self._asked_at = Future(), now()
                self._recompute = asked
            pace, patience, wait = (
                (self._beside, _FOR_ITS_LAST_FIGURES, True) if lacking is self._beside
                else (self._whole, _FOR_THE_VIEW, wait))
            short = not pace.failures and (pace.seconds is None or pace.seconds < patience.short)
            left = self._asked_at + patience.seconds - now() if wait and short else 0.0
            due = self._due()
        if self.one_thread:
            if due <= now():
                self.run()
            return
        if due < self._told:
            self._scheduler.wake()
        if left > 0:
            try:
                asked.result(timeout=left)
            except (FutureTimeoutError, CancelledError):
                pass

    def seen(self) -> None:
        """A viewer looks at the view. For a while from now on it is read now and then, if it needs that."""
        slept, self._seen_at = now() - self._seen_at > _WATCHED_SECONDS, now()
        if slept:
            self._scheduler.wake()

    def _as_of(self) -> float:
        """The last moment at which the database is known to have held what is shown."""
        if self._ended or self.stopped is not None:
            return self.state.as_of
        checked = self._check.as_of if self._check is not None else -math.inf  # before the mark that it goes with
        streamed = self._settings is not None and self._settings[1].streamed
        known = max(self._read_at, self.state.as_of) if streamed else self._read_at
        return max(known, checked) if self._is_unchanged() and not self._behind else known

    def freshness(self) -> Freshness:
        """How old what is shown is, and how old it may be."""
        limit = None
        if self._settings is not None and self.decision is not None and self.decision.automatic:
            limit = self._settings[0].max_staleness
        return freshness(
            age=max(0.0, now() - self._as_of()), limit=limit,
            fed=(self._shown.mode == EXACT and self._follower is not None
                 and self._follower.log.tells_every_change),
            behind=self._behind or now() - self._unplaced_since > _PLACED_WITHIN, stopped=self.stopped is not None)

    def timing(self) -> Timing:
        """How often its table is looked at now, how old the view is and how long the last read of it took."""
        policy, check, interval = self.looked_after(), self._check, None
        if policy is not None and check is not None and check.tells:
            interval = check.interval
        elif policy is not None:
            interval = self._whole.between(self._shortest(policy))
        return Timing(interval, self.freshness().age, self._whole.seconds)

    @property
    def one_thread(self) -> bool:
        """Whether only the thread that opened its database can read it: then the viewers who ask for it do."""
        return self._settings is not None and self._settings[1].one_thread

    def listen(self, call: Callable[[], None]) -> None:
        """Have ``call`` called when there may be something new to see. It may not wait, and it may not raise."""
        with self._lock:
            self._listeners.add(call)

    def unlisten(self, call: Callable[[], None]) -> None:
        with self._lock:
            self._listeners.discard(call)

    def _tell(self) -> None:
        for call in list(self._listeners):
            call()

    # ------------------------------------------------------------- reads

    def _effective_spec(self, measures: Optional[Sequence[Measure]] = None) -> PivotSpec:
        """The view with the filters of its right, for ``measures`` in place of all of them."""
        copied = self.spec.copy()
        copied.filters = list(self._effective_filters)
        if measures is not None:
            copied.measures = list(measures)
        return copied

    def _relation(self) -> Any:
        """The source table, limited to the rows that the view's grant allows."""
        relation = self._controller.resolve_table(self.spec.table)
        return relation if self._grant is None else relation.filter(compile_scope_predicate(relation, self._grant))

    def _follow_table(self) -> bool:
        """Keep the changes of the table from now on: of what its name stands for today. False if the view is closed."""
        log, known = self._source_adapter.log_of(self.spec.table), self._follower
        if known is not None and known.log is log and not known.moved:
            return not self._closed
        follower = self._source_adapter.follow(self.spec.table, self._tell)
        with self._lock:
            if not self._closed:
                known, self._follower, self._behind = self._follower, follower, True
            else:
                known = follower
        if known is not None:
            known.close()
        return not self._closed

    def _state_of(self, relation: Any, read: Any, mode: str, engine: ExactMeasureEngine,
                  orders: Mapping[str, LearnedOrder]) -> ViewState:
        """The groups of the view for the measures of ``engine``, as ``read`` sees them, with their texts in the
        ``orders`` of the table."""
        schema, columns = relation.schema(), PivotColumns(self.spec.columns or [])
        groups: Dict[str, GroupSufficientStats] = {}
        if mode != RELOAD:
            groups, _ = self._comparison_service.aggregate_relation_hierarchy(
                view_records(relation, self._record_spec), self._effective_spec([*engine.measures]),
                reader=read.read, together=read.together, followed=mode == EXACT,
                limit=self.most_groups(len(engine.base_measures)), columns=columns)
        rules = self._facts_with(schema, None, self._comparing).rules
        state = ViewState(
            engine, groups, columns=columns, fields=self.spec.rows or [], revision=read.revision,
            schema_version=read.schema_version, schema=schema, read_record=rules.read if rules is not None else None,
            as_of=read.as_of, sight=read.sight)
        if orders:
            state.put_in_order(orders, read.ask)
        return state

    def initialize(self) -> None:
        """Read the whole view from one committed state, in the mode that its table and its settings give it now."""
        with self._reading:
            started, before = now(), self.changed_revision
            while not self._read_whole():
                pass
            self._whole.worked(started, now())
            if self._settings is not None:
                policy = self._settings[0]
                self._whole.saw(self.changed_revision != before, policy.refresh_interval, policy.max_staleness)

    def _read_whole(self, complete: bool = False) -> bool:
        """``complete``: with the figures that only the database computes, in the same state. Return False if the
        settings changed meanwhile."""
        settings, is_first = self._follow_settings(), self.state.schema is None
        policy, source = settings
        if not self._follow_table():  # before the read, so the log has every change that the read does not see
            return True
        mark = self._check.before_read(self) if self._check is not None else -1
        orders: Mapping[str, LearnedOrder] = {}
        with self._source_adapter.committed_state(self.spec.table) as read:
            relation = self._relation()
            if source.streamed and read.sight is None:
                source = replace(source, pending=source.pending or read.gap)
            while True:
                decision = self._decide(relation.schema(), policy, source)
                last = decision.mode == UNAVAILABLE and self.state.schema is not None and self._lacks_its_end
                mode = decision.mode if not last else RELOAD if self._shown.mode == RELOAD else REFRESH
                try:
                    state, beside, changed = None, None, False
                    if mode != UNAVAILABLE:
                        plan = self._plan_in(mode)
                        if mode != RELOAD and source.texts is not None:
                            orders = source.texts.of(relation, self._record_spec, read)
                        state = self._state_of(relation, read, mode, plan.engine, orders)
                        # A screen that reads its own rows is told each time that they can have changed.
                        changed = state.keep_figures_of(self.state) or mode == RELOAD
                        if complete and plan.aliases:
                            beside = self._state_of(relation, read, mode, plan.beside, orders)
                            changed = self._deferred is None or beside.keep_figures_of(self._deferred) or changed
                    if changed and (mode == RELOAD or not is_first):
                        # Before a viewer sees it, and asks for the rows that go with it. What was announced is not
                        # cached any more, but the read can have found more than that. For the first read of a view that
                        # is held see disagrees_with_the_table().
                        self._source_adapter.found_changed(self.spec.table)
                    with self._lock:
                        if state is not None and self._is_outdated(state):
                            return True  # what is still missing is read again
                        return self._show_locked(settings, decision, mode, state, beside, changed, mark)
                except NotHeld as found:
                    with self._lock:
                        if last:
                            self._end_locked()
                            return True
                        self._forgo_locked(policy, found.reason)

    def _read_beside(self, engine: ExactMeasureEngine) -> ViewState:
        """The figures of ``engine`` alone, for a view that is shown already. Writes go on beside it: the log has
        them."""
        with self._source_adapter.committed_state(self.spec.table) as read:
            return self._state_of(self._relation(), read, self._shown.mode, engine, self.state.orders)

    # ------------------------------------------------------------- memory

    def _hold_locked(self, *states: Optional[ViewState]) -> None:
        """Take the memory that ``states`` need.

        :raises NotHeld: a view may not have so much, or the server has none left.
        """
        cells = sum(state.size for state in states if state is not None)
        if cells > self._max_cells:
            raise NotHeld(too_many_groups(self._max_cells))
        if not cells:
            return self._release_lease_locked()
        needed = max(_SMALLEST_LEASE, cells * _BYTES_PER_CELL)
        try:
            if self._lease is None:
                self._lease = self._governor.reserve(ResourceKind.CDC, needed, account=self._account)
            elif needed > self._lease.reserved_bytes:
                self._lease.grow(needed - self._lease.reserved_bytes)
        except ResourceExhaustedError:
            raise NotHeld(_NO_MEMORY) from None

    def _fits_locked(self) -> bool:
        """Whether the view can still be held as it is now. If not, the next read is in another mode."""
        try:
            self._hold_locked(self.state, self._deferred)
        except NotHeld as found:
            self._outgrown_locked(found.reason)
        return not self._behind

    def _outgrown_locked(self, reason: Reason) -> None:
        """The view as it is shown cannot be held any more."""
        self._forgo_locked(self._settings[0] if self._settings is not None else None, reason)
        self._decide_locked()

    def _forgo_locked(self, policy: Optional[LivePolicy], reason: Reason) -> None:
        """The view cannot be held as long as it has these settings."""
        found_with, found = self._forgone
        self._forgone = policy, (*(found if found_with is policy else ()), reason)
        self._behind = True

    def _release_lease_locked(self) -> None:
        if self._lease is not None:
            self._lease.release()
            self._lease = None

    # ------------------------------------------------------------- the state and its changes

    def _show_locked(
        self, settings: Tuple[LivePolicy, SourceFacts], decision: LiveDecision, mode: str,
        state: Optional[ViewState], beside: Optional[ViewState], changed: bool, mark: int,
    ) -> bool:
        """Show ``state``, which was read in ``mode``, from now on. ``beside``: the figures that only the database
        computes, if they were read with it. ``changed``: there are other figures than before, and which ones is not
        known. ``mark``: of the check of the table, before the read. Return False if it was read for other settings than
        those of now.

        :raises NotHeld: there is no room for it.
        """
        if self._closed:
            return True
        if self._settings is not settings:
            return False
        if state is None:
            self.decision = decision
            return True
        plan, previous = self._plan_in(mode), self.state
        self._hold_locked(state, beside or (self._deferred if plan is self._shown else None))
        self.decision, self.state = decision, state
        self._refused = self.last_error = None
        self._read_at, self._mark = state.as_of, mark
        self._behind, self._ended = False, decision.mode == UNAVAILABLE
        reloaded = plan.mode == RELOAD
        self.not_held = NotHeld(
            self._facts_with(state.schema, settings[0], settings[1].comparing).not_held[0]) if reloaded else None
        structure = reloaded or previous.groups.keys() != state.groups.keys() or previous.col_keys != state.col_keys
        if state.schema_version != self.schema_version:
            self.schema_version, self._alongside = state.schema_version, None
            self.query_epoch += 1
        if plan is not self._shown:
            self._shown, self._deferred, self._alongside, changed = plan, None, None, True
        if beside is not None:
            self._deferred, self._alongside = beside, state.copy()
        self._touched.clear()
        self._touched_everywhere = self._last_touch = state.revision
        if changed or previous.lost or plan.aliases:
            self._changed_locked("tier_c_authoritative")
        if changed:
            self.changed_revision = max(self.changed_revision + 1, state.revision)
        self._highest = max(self._highest, previous.revision)
        if structure:
            self.structure_revision = max(self.structure_revision + 1, state.revision)
        if previous.schema is None:
            self._opened_with = self.changed_revision
        self._count_changes()
        return True

    def _is_outdated(self, state: ViewState) -> bool:
        """Whether what is shown has something that ``state`` lacks, and that cannot be counted in it. Two reads of a
        table whose changes are told can overlap."""
        shown = self.state
        if state.sight is None or shown.sight is None:
            return False
        if state.sight.is_before(shown.sight):
            return True
        return self._shown.mode == EXACT and not self._behind and not self._replay(state.copy(), shown.revision)

    def _end_locked(self) -> None:
        """Nothing reads the figures that are syncing any more, or it has been tried for too long: show the last state
        that knew every figure. One that no state knew is left empty."""
        if not self.syncing:
            self._ended = True
            return
        previous, revision = self.state, self.shown_revision + 1
        if self._alongside is not None:
            self.state = self._alongside
        else:
            self.state, self._deferred = previous.held or previous, None
        self._ended = self._behind = True
        self._changed_locked("tier_c_authoritative")
        self.changed_revision = revision
        if previous.groups.keys() != self.state.groups.keys() or previous.col_keys != self.state.col_keys:
            self.structure_revision = revision

    def ensure_ready(self) -> None:
        """A viewer opens the view: wait for a state that is not older than they may expect. Of several who come at the
        same time, one reads for all.

        :raises ExactLiveUnavailable: the view was to be exact, and cannot be.
        """
        self.seen()
        self._make_ready()
        if self.stopped is not None and self.needs_every_change:
            self._wait_for_the_changes()
        if self.stopped is not None:
            raise self.stopped
        with self._lock:
            if not self._closed and not self.one_thread:
                self._scheduler.add(self)
        self._tell()

    def _make_ready(self) -> None:
        with self._reading, self._until_refused():
            if self.stopped is not None:  # it may be possible by now
                self._forgone, self._refused, self._followed, self._behind = (None, ()), None, None, True
            self._follow_settings()
            self.advance()
            if self.stopped is not None or self._behind or self._is_old():
                with self._scheduler.reading(self.gate):
                    self.initialize()
                self._reached_at = now()
                self._answer()

    def _wait_for_the_changes(self) -> None:
        """The view is to be exact, and only its table's changes are not told yet: the check of the table asks for them
        now, which takes the database a moment."""
        told, until = threading.Event(), now() + _FOLLOWED_WITHIN
        self.listen(told.set)
        try:
            while self.stopped is not None and self.needs_every_change and now() < until:
                self._scheduler.wake()
                if not self._has_new_settings:
                    told.wait(max(0.0, until - now()))
                told.clear()
                self._make_ready()
        finally:
            self.unlisten(told.set)

    def _is_old(self) -> bool:
        """Whether a change of the table can be missing that is older than one interval."""
        if self._settings is None or self._is_told:
            return False
        return now() - self._as_of() > self._settings[0].refresh_interval

    def _changed_locked(self, strategy: str) -> None:
        self.version += 1
        self._strategies[strategy] = self.version

    def strategy_since(self, version: int) -> str:
        """The way in which what changed since ``version`` reached the view: the most work that any change took."""
        # The names are in the order of the work that they stand for.
        return max((name for name, last in self._strategies.items() if last > version), default="tier_a_incremental")

    @property
    def behind(self) -> bool:
        """Whether the table has a change, or a setting, that the view follows only once the database has answered."""
        return self._behind or self._unplaced_since < math.inf or self._has_new_settings

    @property
    def changes_made(self) -> int:
        """How many changes of the table are known so far."""
        follower = self._follower
        return follower.log.changes_made if follower is not None else 0

    def advance(self) -> None:
        """Count every change of the table that is known in the state, as far as its rows tell what it changes. If one
        brings a text that the view never had, the database says first where that goes: so what is shown is in the order
        of the table at any moment."""
        while True:
            with self._lock:
                waits = self._count_changes()
            if waits is None or not self._ask_where(waits):
                return

    def _count_changes(self) -> Optional[Unplaced]:
        """Count the changes up to one that brings texts whose place is not known, and return those. The caller has
        the lock."""
        waited_since, self._unplaced_since = self._unplaced_since, math.inf
        if self._closed or self._follower is None:
            return None
        if self._refused is not None and self._follower.log.since(self._refused[1]) != []:
            self._refused, self._behind = None, True
        if self._behind or self.stopped is not None:
            return None
        moment, known = self._follower.log.as_of, self._follower.since(self.state.revision)
        if known is None or self._can_miss_a_change():
            self._behind = True
            return None
        for batch in known:
            if self._shown.mode == EXACT:
                try:
                    self.apply_batch(batch)
                except Unplaced as waits:
                    self._unplaced_since = min(waited_since, now())
                    return waits
            elif not batch.streamed:  # one that is refreshed finds out about those at its own pace
                self._behind = self._concerns(batch)
            if self._behind or self.stopped is not None:
                return None
            self.state.revision = max(self.state.revision, batch.source_revision)
        if self._shown.mode == EXACT:
            self.state.as_of = max(self.state.as_of, moment)
            if known:
                self._reached_at = max(self._reached_at, moment)
        return None

    def _ask_where(self, waits: Unplaced) -> bool:
        """Have the database say where some texts go, beside everything else that it does. False if it does not answer
        now: whoever looks at the view next asks again."""
        if any(order.is_full for order in waits.texts):
            with self._lock:
                self._behind = True  # a read of the whole view starts another one
            return True
        try:
            with postgres.beside(self.backend, _PLACED_WITHIN) as own:
                if own is None:
                    return False
                for order, texts in waits.texts.items():
                    order.learn(texts, lambda sql, parameters: own.con.execute(sql, parameters).fetchone())
        except Exception:  # noqa: BLE001 - the database is away, and so are the changes that it tells
            _LOGGER.debug("the place of a new text in %s is not known yet", self.spec.table, exc_info=True)
            return False
        return True

    def whole_state(self) -> Optional[ViewState]:
        """The last state whose every figure is known, which stays as it is, like this view over a copy of its table.
        None: the server does not have the figures, or not all of them yet."""
        with self._lock:
            if self._closed or self.not_held is not None or self.state.schema is None:
                return None
            if not self._shown.aliases:
                known = self.state.held if self.state.lost else self.state
                return known.copy() if known is not None else None
            known, beside = self._alongside, self._deferred
            if self._deferred_is_current() and not self.state.lost:
                known = self.state
            if known is None or beside is None:
                return None
            whole = known.copy()
        # Nobody waits while they are put together: no group that a view has shown ever changes.
        whole.engine = ExactMeasureEngine(list(self.spec.measures or []), row_totals=shows_row_totals(self.spec))
        for path, group in whole.groups.items():
            if path in beside.groups:
                whole.groups[path] = replace(group, cells={**beside.groups[path].cells, **group.cells})
        whole.size = sum(len(group.cells) for group in whole.groups.values())
        return whole

    def put_in_order(self, copy: ViewState) -> None:
        """Arrange the texts of ``copy``, this view over a copy of its table, as the table has them."""
        orders = self.state.orders
        if copy.orders is not orders:
            copy.put_in_order(orders, partial(first_row, self.backend))

    def _can_miss_a_change(self) -> bool:
        """Whether nothing vouches for the changes that an exact view was not told of."""
        audited = self._settings is not None and self._settings[1].audited
        return audited and self._shown.mode == EXACT and not self._is_unchanged()

    def _tells_its_rows(self, batch: CommittedChangeBatch) -> bool:
        return (batch.row_deltas_complete and not batch.redefined and batch.schema_version == self.schema_version
                and batch.mode != "replace")

    def _can_replay(self, state: ViewState, batch: CommittedChangeBatch) -> bool:
        """Whether ``state`` has ``batch``, or its rows say what it changes there. If not, the view is read again."""
        return state.has(batch) or self._shown.mode == EXACT and self._tells_its_rows(batch)

    def _concerns(self, batch: CommittedChangeBatch) -> bool:
        """Whether ``batch`` may change what the view shows. False only if its rows tell that none is of this view."""
        read = self.state.read_record
        if read is None or not self._tells_its_rows(batch):
            return True
        try:
            return any(read(row) is not None for pair in batch.transitions for row in pair if row is not None)
        except Undecided:
            return True

    def _read_again_locked(self) -> LiveQueryDelta:
        self._behind = True
        return LiveQueryDelta(self.state.revision, "tier_c_authoritative")

    def apply_batch(self, batch: CommittedChangeBatch) -> LiveQueryDelta:
        """Bring the state up to ``batch``, the change that follows it."""
        with self._lock:
            state = self.state
            if self._behind or not self._can_replay(state, batch):
                return self._read_again_locked()
            try:
                change = state.apply(batch)
            except (Undecided, AmbiguousColumn):
                return self._read_again_locked()
            strategy = "tier_b_targeted_sql" if state.lost else "tier_a_incremental"
            if change.touched:
                self._changed_locked(strategy)
                self.changed_revision = max(self.changed_revision + 1, state.revision)
                if self._shown.aliases:
                    self._last_touch = state.revision
                    for path, columns in change.touched.items():
                        self._touched.setdefault(path, {}).update(dict.fromkeys(columns, state.revision))
            if change.structure:
                self.structure_revision = max(self.structure_revision + 1, state.revision)
            if not self._fits_locked():
                return self._read_again_locked()
            return LiveQueryDelta(state.revision, strategy)

    # ------------------------------------------------------------- what only the database can tell

    @property
    def deferred_revision(self) -> int:
        """The revision of the values that SQL recomputes; 0 before the first ones."""
        deferred = self._deferred
        return deferred.revision if deferred is not None else 0

    @property
    def _deferred_is_older(self) -> bool:
        """Whether the last read of the whole view can have something that those values lack, wherever it is."""
        deferred = self._deferred
        return (deferred is None or deferred.revision < self._touched_everywhere
                or not deferred.has_all_of(self.state))

    def _deferred_is_current(self) -> bool:
        return not self._shown.aliases or self._ended or (
            not self._deferred_is_older and self.deferred_revision >= self._last_touch)

    @property
    def syncing(self) -> bool:
        """Whether some figures are older than the others, until the database is read again."""
        return bool(self.state.lost) or not self._deferred_is_current()

    def _read_deferred(self) -> ViewState:
        return self._read_beside(self._shown.beside)

    def _is_part(self, read: ViewState) -> bool:
        """Whether a read that was started beside the view still belongs to it."""
        return (not self._closed and self.stopped is None
                and (read.engine is self._shown.engine or read.engine is self._shown.beside))

    def _replay(self, state: ViewState, revision: int) -> bool:
        """Count the changes up to ``revision`` in ``state``, which nobody sees yet. False if their rows do not tell
        what they change."""
        later = self._follower.since(state.revision) if self._follower is not None else None
        if later is None:
            return False
        later = [batch for batch in later if batch.source_revision <= revision]
        if not all(self._can_replay(state, batch) for batch in later):
            return False
        try:
            for batch in later:
                state.apply(batch)
        except (Undecided, AmbiguousColumn, Unplaced):
            return False
        return True

    def _install_deferred(self, read: ViewState, alongside: Optional[ViewState] = None) -> None:
        """Show the figures that only the database computes as they are in ``read``. ``alongside``: the state in memory
        just before it, to know every figure in that one state."""
        self.advance()  # nothing on a screen is newer than the figures in memory
        with self._lock:
            self.last_error = None
            if (not self._is_part(read) or read.revision < self.deferred_revision
                    or read.revision > self.state.revision and self.behind):
                return
            if self._deferred is None or read.keep_figures_of(self._deferred):
                # A full read can change just the measures that SQL computes. A read of an earlier
                # revision can also finish after another batch has already advanced the view.
                self.changed_revision = max(self.changed_revision, min(read.revision, self.state.revision))
            complete = alongside is not None and self._replay(alongside, read.revision) and not alongside.lost
            self._deferred, self._alongside = read, alongside if complete else None
            self._touched = {
                path: newer for path, columns in self._touched.items()
                if (newer := {ck: rev for ck, rev in columns.items() if rev > read.revision})
            }
            self._changed_locked("tier_b_targeted_sql")
            self._fits_locked()

    def _recover_lost(self, read: ViewState) -> None:
        """Take the figures that a change made unknown from ``read``. The others stay as they are."""
        self.advance()
        with self._lock:
            self.last_error = None
            if not self._is_part(read) or self._behind or not self.state.lost:
                return
            if read.schema_version != self.schema_version or not self._replay(read, self.state.revision):
                return  # it is too old already: the next one will do
            self.state.adopt(read)
            self._changed_locked("tier_b_targeted_sql")

    # ------------------------------------------------------------- rows

    def _changed_columns(self, path: str) -> Optional[Collection[str]]:
        """The pivot columns of a group whose rows changed since the last read of the deferred measures; None: any."""
        if self._deferred_is_older:
            return None
        since = self.deferred_revision
        return [column for column, revision in self._touched.get(path, {}).items() if revision > since]

    def figures(
        self, col_keys: Sequence[str] = (), *, baseline: Optional[ViewState] = None, subtotals: bool = True,
    ) -> Figures:
        """The figures of the view as it is now, for the caller who has its lock and as long as they have it."""
        state, deferred = self.state, self._deferred
        if baseline is not None:
            state = state.compared_with(baseline)
            deferred = deferred.compared_with(baseline) if deferred is not None else None
        return Figures(state, col_keys=col_keys, subtotals=subtotals, database=FromDatabase(
            self._shown.beside, self._shown.aliases, deferred, self._deferred_is_current(), self._changed_columns))

    def order(self, sort: Sequence[Mapping[str, Any]] = (), expanded: Optional[Sequence[str]] = None,
              collapsed: Sequence[str] = (), subtotals: str = "before") -> ViewOrder:
        """How the main table arranges the rows of this view for ``sort`` and the ``expanded`` groups."""
        if self.state.schema is None:  # the view is closed
            return ViewOrder()
        return view_order(self.spec, self.state.schema, sort=sort, expanded=expanded, collapsed=collapsed,
                          subtotals=subtotals)

    def materialize_hierarchy_rows(
        self,
        *,
        sort_specs: Sequence[Mapping[str, Any]] = (),
        expanded_paths: Optional[Sequence[str]] = None,
        frozen_row_order: Optional[Sequence[str]] = None,
    ) -> Tuple[List[Dict[str, Any]], Optional[Dict[str, Any]]]:
        """Every row of the open groups in order, and the grand total.

        A row's ``_syncing`` names its columns whose value is older than the row's revision.
        """
        with self._lock:
            figures = self.figures()
            rows = ShownRows(figures, Arrangement(
                self.order(sort_specs, expanded_paths), figures, locked=frozen_row_order))
            return rows.window(), rows.total()

    def close(self) -> None:
        self._scheduler.remove(self)
        with self._lock:
            self._closed = True
            if self._recompute is not None:
                self._recompute.cancel()
            self._deferred = self._alongside = None
            self._touched.clear()
            self._listeners.clear()
            check, self._check = self._check, None
            self.state = ViewState(self._shown.engine, {})
            self._release_lease_locked()
            if self._follower is not None:
                self._follower.close()
                self._follower = None
        if check is not None:
            check.leave(self)
