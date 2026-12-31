"""The viewers of the live views: what each of them was sent, and the next frame.

- A frame has a `sourceRevision` (the change of the table that it includes), a `seq` that follows its `baseSeq`,
  a `queryEpoch` and a `serverEpochId`
- Frames that the viewer has not acknowledged are merged into the next one, or replaced by a complete `SNAPSHOT`
- `Pause Live` holds what is shown; `Freeze Snapshot` shows a copy of the table that is kept
- A viewer can compare the view with a baseline, or with its `start`: the figures that it had when they opened it
- The rights of the viewer are checked again before each frame, which ends with `AUTH_REVOKED` if they changed
"""

from __future__ import annotations

import asyncio
from collections import deque
import contextlib
from dataclasses import dataclass
from decimal import Decimal
from functools import partial
import inspect
import json
import math
import threading
import time
import uuid
from typing import Any, AsyncIterator, Callable, Deque, Dict, List, Mapping, NamedTuple, Optional, Sequence, Tuple, Union

try:
    from enum import StrEnum
except ImportError:  # Python 3.10
    from enum import Enum

    class StrEnum(str, Enum):
        __str__ = str.__str__
        __format__ = str.__format__

from ..core.identity import GRAND_TOTAL_CANONICAL_PATH
from ..diff.snapshot_provider import SnapshotDescriptor, SnapshotProvider
from ..live.eligibility import EXACT, ExactLiveUnavailable
from ..live.freshness import LIVE, now
from ..live.rows import Arrangement, ShownRows
from ..live.scheduler import Limits, Scheduler
from ..resource_governor import ResourceExhaustedError
from ..transport.core_bridge import ViewOrder
from ..types.pivot_spec import PivotSpec, sort_rules
from .exact_measure_engine import EMPTY_TEXT_COLUMN, encode_wire_value, normalize_numeric, numeric_change
from .reactive_query_coordinator import ReactiveQueryCoordinator, SharedLiveQuery
from .versioned_source_adapter import VersionedSourceAdapter

PROTOCOL_VERSION_V2 = 2
_DEFAULT_MAX_UNACKED_BYTES = 2 * 1024 * 1024  # 2 MiB
_DEFAULT_MAX_UNACKED_AGE_SECONDS = 15.0
_DEFAULT_SUBSCRIPTION_TTL_SECONDS = 300.0  # a browser wakes a tab in the background up once a minute
_CLEANED_EVERY_SECONDS = 30.0
START = "start"  # in place of the id of a baseline
_STREAM_NAP_SECONDS = 0.1  # between two frames: the viewer can ask for another cadence, or leave
_STREAM_LOOK_SECONDS = 1.0  # without news: the viewer can have lost their right, or left


class PauseMode(StrEnum):
    ACTIVE = "active"
    PAUSE_LIVE = "pause_live"
    FREEZE_SNAPSHOT = "freeze_snapshot"


class RowsOnScreen(NamedTuple):
    """The rows of a screen that reads them from the table, and takes only their figures from the frames."""

    paths: Tuple[str, ...]  # canonical, in their order; the first one is at ``ViewportWindow.start_row``
    row_count: Optional[int] = None  # of all the rows, as the table told it
    # The last ``changedRevision`` that the screen had when it asked for the oldest of them. None: it had no frame yet.
    asked_at: Optional[int] = None
    in_one: bool = False  # one answer had them all, so they were neighbours at one moment

    def stand_in(self, paths: Sequence[str], start: int) -> bool:
        """Whether the view has them where the screen has them, if ``paths`` are all of its rows."""
        return self.row_count in (None, len(paths)) and list(paths[start:start + len(self.paths)]) == [*self.paths]

    def within(self, paths: Sequence[str], start: int) -> List[str]:
        """All the rows of the view, with these where the screen has them, in its order."""
        there = set(paths)
        own = [path for path in dict.fromkeys(self.paths) if path in there]
        others = [path for path in paths if path not in set(own)]
        return [*others[:start], *own, *others[start:]]


@dataclass
class ViewportWindow:
    start_row: int = 0
    end_row: int = 47
    col_start: Optional[int] = None
    col_end: Optional[int] = None
    expanded_paths: Optional[Tuple[str, ...]] = None  # None: every group is open
    sort_specs: Tuple[Dict[str, Any], ...] = ()
    sort_mode: str = "in_place"  # "in_place" | "live_sort"
    changed_only: bool = False
    sort_by_variance: Optional[Tuple[str, str, bool]] = None  # (col_id, metric, desc)
    collapsed_paths: Tuple[str, ...] = ()  # exceptions when all groups are open
    subtotals: str = "before"  # where the row of a group stands (``TanStackRequest.subtotal_position``)
    on_screen: Optional[RowsOnScreen] = None  # None: the screen has the rows of the frames

    @property
    def is_locked(self) -> bool:
        """Whether a row stays where the viewer saw it while values change."""
        return self.sort_mode == "in_place" and not self.sort_by_variance

    def arrangement(self) -> Tuple[Any, ...]:
        """What decides which rows there are, and in which order."""
        return (self.expanded_paths, self.collapsed_paths, self.subtotals, self.sort_specs, self.changed_only,
                self.sort_by_variance)


@dataclass
class _UnackedFrameRecord:
    seq: int
    byte_size: int
    sent_at: float
    had_structural_ops: bool


class _Rows(NamedTuple):
    """What a viewer sees. A view that the server does not hold has no rows here."""

    window: Sequence[Dict[str, Any]]  # the rows of the viewer's window
    grand_total: Optional[Dict[str, Any]]
    revision: int
    col_keys: Tuple[str, ...]
    paths: List[str]  # of all the rows, in order
    in_order: bool  # False while they are to be sorted by a value that was never read


def _wire_row(row: Mapping[str, Any]) -> Dict[str, Any]:
    out: Dict[str, Any] = {}
    for k, v in row.items():
        if k == "_syncing":
            out[k] = sorted(v)
            continue
        if isinstance(v, dict):
            out[k] = {sk: encode_wire_value(sv) for sk, sv in v.items()}
        elif isinstance(v, list):
            out[k] = v
        else:
            out[k] = encode_wire_value(v)
    return out


def _same(left: Any, right: Any) -> bool:
    """Whether two figures are equal: to the last digit, since every read of the same values gives the same figure."""
    a, b = normalize_numeric(left), normalize_numeric(right)
    return a is b or (a is not None and b is not None and a == b)


def _reference(
    column: str, new: Mapping[str, Any], acked: Mapping[str, Any], sent: Mapping[str, Any]
) -> Optional[Mapping[str, Any]]:
    """The earlier row that ``column`` changed from, or None when the client already shows its value.

    That is the row the client confirmed, unless the value is back to what it was there: the client may
    show the value sent in between.
    """
    for earlier in (acked,) if sent is acked else (acked, sent):
        if not _same(new.get(column), earlier.get(column)) or (
            (column in new.get("_syncing", ())) != (column in earlier.get("_syncing", ()))
        ):
            return earlier
        if isinstance(new.get("_baseline"), dict):
            if new.get("_varianceDrivers", {}).get(column) != earlier.get("_varianceDrivers", {}).get(column):
                return earlier
            status, previous = new["_diffStatus"], earlier.get("_diffStatus")
            if status != previous and (status in ("added", "removed") or previous in ("added", "removed")):
                return earlier
    return None


def _numeric_delta(new_val: Any, old_val: Any) -> Tuple[Any, Optional[float], Optional[str]]:
    nv = normalize_numeric(new_val)
    ov = normalize_numeric(old_val)
    if (
        isinstance(nv, (int, float, Decimal))
        and isinstance(ov, (int, float, Decimal))
        and not isinstance(nv, bool)
        and not isinstance(ov, bool)
    ):
        diff, pct = numeric_change(nv, ov)
        direction = "up" if diff > 0 else ("down" if diff < 0 else None)
        return diff, pct, direction
    return None, None, None


def _cell_patch(
    column: str, row: Mapping[str, Any], acked: Mapping[str, Any], sent: Mapping[str, Any]
) -> Optional[Dict[str, Any]]:
    """The change of a figure and its explanation, in a row or the grand total."""
    earlier = _reference(column, row, acked, sent)
    if earlier is None:
        return None
    value, previous = row[column], earlier.get(column)
    delta, pct, direction = _numeric_delta(value, previous)
    patch = {
        "value": encode_wire_value(value),
        "prevValue": encode_wire_value(previous),
        "tickDelta": encode_wire_value(delta),
        "tickPct": pct,
        "tickDir": direction,
        "syncing": column in row.get("_syncing", ()),
    }
    if isinstance(row.get("_baseline"), dict):
        patch.update({
            "baselineValue": row["_baseline"].get(column),
            "baselineDelta": row["_delta"].get(column),
            "baselinePct": row["_pctDelta"].get(column),
            "deltaUnit": row["_deltaUnit"].get(column, "abs"),
            # An empty list clears the earlier breakdown on the viewer's screen.
            "varianceDrivers": row.get("_varianceDrivers", {}).get(column, []),
        })
    return patch


class ClientViewportSubscription:
    """One viewer of a live view: their window, what they were sent, and what they confirmed."""

    def __init__(
        self,
        *,
        subscription_id: str,
        table: str,
        spec: PivotSpec,
        viewport: ViewportWindow,
        principal: Any,
        row_scope: Any,
        live_query: SharedLiveQuery,
        baseline_id: Optional[str] = None,
        max_unacked_bytes: int = _DEFAULT_MAX_UNACKED_BYTES,
        max_unacked_age_seconds: float = _DEFAULT_MAX_UNACKED_AGE_SECONDS,
    ) -> None:
        self.subscription_id = subscription_id
        self.table = table
        self.spec = spec
        self.viewport = viewport
        self.principal = principal
        self.row_scope = row_scope
        self.live_query = live_query
        self.baseline_id = baseline_id  # or START
        self.wants_start = False
        self.start: Optional[SnapshotDescriptor] = None  # as soon as every figure of the view is known

        self.pause_mode: PauseMode = PauseMode.ACTIVE
        self.frozen_snapshot_id: Optional[str] = None
        self._changes_at_pause: int = 0

        self.order: Optional[ViewOrder] = None  # of the viewport; None until it is asked for
        self.query_epoch: int = live_query.query_epoch
        self.live_epoch: int = live_query.query_epoch  # of the live query: other columns since then need a new frame
        self.window_seq: int = 1
        self.event_seq: int = 0
        self.last_ack_seq: int = 0
        self.last_delivered_revision: int = 0
        self.last_version: int = -1  # of the live query, when the viewer's rows were made
        self.reads_itself = live_query.not_held is not None  # the screen has its rows from the table, as it was told
        self.cadence_seconds: Optional[float] = None  # the least time between two frames of an event stream

        # Reference frames for exact cell & structural diffing
        self.last_emitted_rows: List[Dict[str, Any]] = []
        self.last_emitted_by_path: Dict[str, Dict[str, Any]] = {}
        self.last_emitted_grand_total: Optional[Dict[str, Any]] = None
        self.last_emitted_col_keys: Tuple[str, ...] = ()
        self.last_emitted_row_count = 0
        self.frozen_row_order: Optional[List[str]] = None
        self.rows_in_place = False  # the view has the rows on the screen where the screen has them

        # Acknowledged baseline for safe conflation when lastAckSeq < eventSeq
        self.acked_rows_by_path: Dict[str, Dict[str, Any]] = {}
        self.acked_grand_total: Optional[Dict[str, Any]] = None
        self._unacked_frames: Deque[_UnackedFrameRecord] = deque()
        self._unacked_bytes: int = 0
        self._max_unacked_bytes = max(4096, int(max_unacked_bytes))
        self._max_unacked_age_seconds = max(0.5, float(max_unacked_age_seconds))

        self.last_activity_at: float = now()
        self._lock = threading.RLock()

    def pause(self) -> None:
        self.pause_mode = PauseMode.PAUSE_LIVE
        self._changes_at_pause = self.live_query.changes_made

    @property
    def buffered_updates_while_paused(self) -> int:
        """How many changes of the table a paused viewer has not been shown."""
        paused = self.pause_mode == PauseMode.PAUSE_LIVE
        return max(0, self.live_query.changes_made - self._changes_at_pause) if paused else 0

    @property
    def compared_with(self) -> Optional[str]:
        """The snapshot that the view is compared with now."""
        if self.baseline_id == START:
            return self.start.snapshot_id if self.start is not None else None
        return self.baseline_id

    def _are_current(self, screen: RowsOnScreen) -> bool:
        """Whether the rows on the screen are those that the table has now, as far as the view knows. If not, the screen
        reads them again. That comes to an end: what is cached of a table is dropped before a viewer is told of a
        change, so an answer that was asked for after a frame has every change that the frame had."""
        query, asked = self.live_query, -1 if screen.asked_at is None else screen.asked_at
        if asked >= query.changed_revision:
            return True
        if query.not_held is not None:
            return False
        same_groups = asked >= query.structure_revision
        if same_groups and self.viewport.is_locked and screen.in_one:
            return True
        # A new pivot column is on no screen until its rows are read again.
        return self.rows_in_place and (same_groups or not self.spec.columns)

    def standing(self) -> Dict[str, Any]:
        """How the view is kept up to date, for every frame. Its age, the last revisions that changed the view and its
        set of rows or columns, and whether the rows on the screen are still right, are left out while the viewer holds
        it."""
        query, screen, message = self.live_query, self.viewport.on_screen, None
        self.reads_itself = query.not_held is not None
        stopped = query.stopped
        if stopped is not None:
            message = stopped.for_viewer() if isinstance(stopped, ExactLiveUnavailable) else str(stopped)
        elif query.not_held is not None and self.baseline_id not in (None, START):
            message = str(query.not_held)
        return {
            "mode": query.mode,
            "freshnessMode": "exact_cdc" if query.mode == EXACT else "periodic_refresh",
            **({"message": message} if message else {}),
            **({"start": {"createdAt": self.start.created_at, "id": self.start.snapshot_id,
                          "sourceRevision": self.start.source_revision}} if self.start is not None else {}),
            **({"changedRevision": query.changed_revision, "structureRevision": query.structure_revision,
                "freshness": query.freshness().to_wire(),
                **({"rowsCurrent": self._are_current(screen)} if screen is not None else {}),
                } if self.pause_mode == PauseMode.ACTIVE else {}),
        }

    def show(self, shown: "_Rows") -> None:
        """``shown`` is what the viewer sees from now on."""
        self.event_seq += 1
        self.last_delivered_revision = shown.revision
        self.last_emitted_rows = list(shown.window)
        self.last_emitted_by_path = {str(row["_canonicalPath"]): row for row in shown.window}
        self.last_emitted_grand_total = shown.grand_total
        self.last_emitted_col_keys = shown.col_keys
        self.last_emitted_row_count = len(shown.paths)
        if self.viewport.sort_mode == "in_place" and shown.in_order:
            self.frozen_row_order = shown.paths

    def record_sent_frame(self, frame: Dict[str, Any], *, had_structural_ops: bool = False) -> None:
        seq = int(frame.get("seq") or 0)
        encoded = json.dumps(frame, default=str, separators=(",", ":")).encode("utf-8")
        byte_size = len(encoded)
        self._unacked_frames.append(
            _UnackedFrameRecord(
                seq=seq,
                byte_size=byte_size,
                sent_at=time.time(),
                had_structural_ops=had_structural_ops,
            )
        )
        self._unacked_bytes += byte_size

    def acknowledge(self, ack_seq: int) -> None:
        with self._lock:
            self.last_activity_at = now()
            if ack_seq <= self.last_ack_seq:
                return
            self.last_ack_seq = min(int(ack_seq), self.event_seq)
            while self._unacked_frames and self._unacked_frames[0].seq <= self.last_ack_seq:
                rec = self._unacked_frames.popleft()
                self._unacked_bytes = max(0, self._unacked_bytes - rec.byte_size)
            if self.last_ack_seq == self.event_seq:
                self.acked_rows_by_path = self.last_emitted_by_path
                self.acked_grand_total = self.last_emitted_grand_total

    def requires_snapshot_due_to_unacked(self, *, incoming_structural: bool) -> bool:
        if not self._unacked_frames:
            return False
        if incoming_structural:
            return True
        if any(rec.had_structural_ops for rec in self._unacked_frames):
            return True
        if self._unacked_bytes >= self._max_unacked_bytes:
            return True
        oldest_age = time.time() - self._unacked_frames[0].sent_at
        if oldest_age >= self._max_unacked_age_seconds:
            return True
        return False


async def _is_true(question: Optional[Callable[[], Any]]) -> bool:
    answer = question() if question is not None else False
    return bool(await answer if inspect.isawaitable(answer) else answer)


class _Said:
    """What the screen at the end of an event stream was told last of how old it is, and of its rows."""

    def __init__(self) -> None:
        self._at = -math.inf
        self._state: Optional[str] = None
        self._as_of = -math.inf
        self._rows: Tuple[int, Any] = 0, None

    @staticmethod
    def _freshness(frame: Mapping[str, Any]) -> Tuple[Optional[str], float]:
        fresh = frame.get("freshness") or {}
        return fresh.get("state"), now() - (fresh.get("ageMs") or 0) / 1000

    def note(self, frame: Mapping[str, Any], window: int) -> None:
        self._at, (self._state, self._as_of) = now(), self._freshness(frame)
        self._rows = window, frame.get("rowsCurrent")

    def is_news(self, frame: Mapping[str, Any], window: int, seconds: float) -> bool:
        """Whether to send a heartbeat. The screen counts its age itself, but not that its table was looked at again.
        ``window``: the number of the one that the screen shows. A new one can have other rows."""
        state, as_of = self._freshness(frame)
        return (now() - self._at >= seconds or state != self._state
                or state not in (None, LIVE) and as_of > self._as_of + 0.5
                or (window, frame.get("rowsCurrent")) != self._rows)


class _Cleaner:
    """Closes what viewers left open without saying so, now and then (a ``scheduler.Job``)."""

    gate = None
    limits = Limits()

    def __init__(self, clean: Callable[[], Any]) -> None:
        self._clean = clean
        self._next = now() + _CLEANED_EVERY_SECONDS

    def due(self) -> float:
        return self._next

    def run(self) -> None:
        self._next = now() + _CLEANED_EVERY_SECONDS
        self._clean()


class SubscriptionBroker:
    """Opens and closes the viewers of the live views, and makes their frames."""

    def __init__(
        self,
        *,
        source_adapter: VersionedSourceAdapter,
        snapshot_provider: SnapshotProvider,
        coordinator: ReactiveQueryCoordinator,
        authorizer: Optional[Callable[[Any, str], Any]] = None,
        subscription_ttl_seconds: float = _DEFAULT_SUBSCRIPTION_TTL_SECONDS,
        max_unacked_bytes: int = _DEFAULT_MAX_UNACKED_BYTES,
        max_unacked_age_seconds: float = _DEFAULT_MAX_UNACKED_AGE_SECONDS,
    ) -> None:
        self._source_adapter = source_adapter
        self._snapshot_provider = snapshot_provider
        self._coordinator = coordinator
        self._authorizer = authorizer
        self._subscription_ttl_seconds = max(5.0, float(subscription_ttl_seconds))
        self._max_unacked_bytes = max_unacked_bytes
        self._max_unacked_age_seconds = max_unacked_age_seconds
        self._lock = threading.RLock()
        self._subscriptions: Dict[str, ClientViewportSubscription] = {}
        self._cleaning: Optional[Tuple[Scheduler, _Cleaner]] = None  # as long as there are viewers

    def _revalidate_authorization(self, sub: ClientViewportSubscription) -> Tuple[bool, Optional[str]]:
        if self._authorizer is None:
            return True, None
        try:
            new_scope = self._authorizer(sub.principal, sub.table)
            old_fp = getattr(sub.row_scope, "scope_fingerprint", None) or "global"
            new_fp = getattr(new_scope, "scope_fingerprint", None) or "global"
            if old_fp != new_fp:
                return False, "authorization_scope_changed"
            return True, None
        except Exception:
            return False, "authorization_revoked"

    @staticmethod
    def _bring_up_to_date(query: SharedLiveQuery, *, wait: bool = True) -> None:
        """Somebody looks at the view: count what is known of its table, and ask for what has to be read."""
        query.seen()
        query.advance()
        query.refresh_deferred(wait=wait)
        stopped = query.stopped
        if isinstance(stopped, PermissionError):  # the right cannot be applied to the table as it is now
            raise stopped

    def _rows_of(self, sub: ClientViewportSubscription) -> _Rows:
        """What the viewer sees now. A figure that is not known any more, until the database is read again, keeps the
        value that they have, which is marked as syncing."""
        shown = self._current_rows(sub)
        sent = {**sub.last_emitted_by_path, GRAND_TOTAL_CANONICAL_PATH: sub.last_emitted_grand_total}
        for row in [*shown.window, *filter(None, [shown.grand_total])]:
            earlier = sent.get(str(row["_canonicalPath"])) or {}
            row.update({column: earlier[column] for column in row.get("_syncing", ())
                        if column not in row and column in earlier})
        return shown

    def _current_rows(self, sub: ClientViewportSubscription) -> _Rows:
        """The rows of the viewer's view as it is now. If their order is locked, they stay where the viewer saw them for
        as long as they are the same rows: when one is added or removed, the screen reads its rows again, and has them
        in the order that the table gives them then."""
        viewport, screen, start = sub.viewport, sub.viewport.on_screen, max(0, int(sub.viewport.start_row))
        if viewport.is_locked and sub.frozen_row_order is not None:
            shown = self._arranged_rows(sub, sub.frozen_row_order)
            if shown.paths == sub.frozen_row_order:
                return shown
        shown = self._arranged_rows(sub, None)
        if screen is not None:
            sub.rows_in_place = screen.stand_in(shown.paths, start)
            # If it has fewer rows than there are, or more, nobody can say between which others these ones stand.
            if viewport.is_locked and not sub.rows_in_place and screen.row_count in (None, len(shown.paths)):
                own = screen.within(shown.paths, start)
                return shown if own == shown.paths else self._arranged_rows(sub, own)
        return shown

    def _arranged_rows(self, sub: ClientViewportSubscription, locked: Optional[List[str]]) -> _Rows:
        """The rows of the viewer's view: live, compared with a baseline, or frozen. ``locked``: in this order."""
        query, viewport, screen = sub.live_query, sub.viewport, sub.viewport.on_screen
        start, stop = max(0, int(viewport.start_row)), max(int(viewport.start_row), int(viewport.end_row), 0) + 1
        on_screen = [*dict.fromkeys(screen.paths)] if screen is not None else None  # two answers can have the same row
        frozen = sub.frozen_snapshot_id if sub.pause_mode == PauseMode.FREEZE_SNAPSHOT else None
        if query.not_held is not None and not frozen:
            sub.last_version = query.version
            return _Rows([], None, query.shown_revision, (), [], True)
        if sub.order is None:
            sub.order = query.order(viewport.sort_specs or sort_rules(sub.spec), viewport.expanded_paths,
                                    viewport.collapsed_paths, viewport.subtotals)

        def cut(rows: ShownRows, arrangement: Arrangement, revision: int, col_keys: Tuple[str, ...]) -> _Rows:
            window = rows.window(start, stop) if on_screen is None else rows.at(on_screen)
            return _Rows(window, rows.total(), revision, col_keys, rows.paths, arrangement.is_known)

        if frozen:
            figures, copy = self._coordinator.frozen_figures(
                query, frozen, row_scope=sub.row_scope, subtotals=sub.order.has_subtotals)
            arrangement = Arrangement(sub.order, figures, locked=locked)
            return cut(ShownRows(figures, arrangement), arrangement, copy.source_revision, figures.col_keys)

        compared_with = sub.compared_with
        if compared_with:
            # Before the rows are made: what arrives in between is sent by the next poll.
            sub.last_version = query.version
            comp = self._coordinator.compute_comparison_for_live_query(
                query,
                baseline_id=compared_with,
                order=sub.order,
                row_scope=sub.row_scope,
                changed_only=viewport.changed_only,
                sort_by_variance=viewport.sort_by_variance,
                locked=locked,
                on_screen=on_screen,
                start=start,
                stop=stop,
            )
            fields = list(sub.spec.rows or [])
            return _Rows(
                [row.to_row_dict(fields) for row in comp.rows],
                comp.grand_total.to_row_dict(fields) if comp.grand_total is not None else None,
                comp.current_revision, comp.col_keys, comp.paths, comp.in_order)

        with query._lock:  # another viewer's poll may advance the shared query
            sub.last_version = query.version
            figures = query.figures(subtotals=sub.order.has_subtotals)
            arrangement = Arrangement(sub.order, figures, locked=locked)
            return cut(ShownRows(figures, arrangement), arrangement, query.shown_revision, query.col_keys)

    def _snapshot_of(self, sub: ClientViewportSubscription, strategy_used: str) -> Dict[str, Any]:
        """A complete frame of what the viewer sees."""
        shown, query = self._rows_of(sub), sub.live_query
        if sub.pause_mode == PauseMode.ACTIVE and query.not_held is None and not sub.rows_in_place and (
                sub.viewport.on_screen is not None):
            query.disagrees_with_the_table()
        return self._build_snapshot_frame(sub, shown, strategy_used)

    def _standing(self, sub: ClientViewportSubscription) -> Dict[str, Any]:
        """How the view is kept up to date, and why its table cannot be frozen or captured as a baseline, if so."""
        refused = self._snapshot_provider.no_copy_of(sub.table, sub.row_scope)
        return {**sub.standing(), **({"noCopy": refused} if refused else {})}

    def _frame(self, sub: ClientViewportSubscription, kind: str, shown: "_Rows", **fields: Any) -> Dict[str, Any]:
        """What the frames with rows or changes have in common, and ``fields``."""
        return {
            "type": kind,
            "protocolVersion": PROTOCOL_VERSION_V2,
            "subscriptionId": sub.subscription_id,
            "serverEpochId": self._source_adapter.server_epoch_id,
            "table": sub.table,
            "queryEpoch": sub.query_epoch,
            "windowSeq": sub.window_seq,
            "seq": sub.event_seq,
            "sourceRevision": shown.revision,
            "dataRevision": shown.revision,
            **self._standing(sub),
            "schemaVersion": sub.live_query.schema_version,
            "baselineId": sub.baseline_id if sub.compared_with else None,
            "timestamp": time.time(),
            "dataOffset": max(0, int(sub.viewport.start_row)),
            "rowCount": len(shown.paths),
            **fields,
        }

    def _build_snapshot_frame(
        self, sub: ClientViewportSubscription, shown: "_Rows", strategy_used: str
    ) -> Dict[str, Any]:
        grand_total = shown.grand_total
        sub.show(shown)
        if sub.last_ack_seq == 0:
            sub.acked_rows_by_path = sub.last_emitted_by_path
            sub.acked_grand_total = grand_total

        frame = self._frame(
            sub, "SNAPSHOT", shown,
            frozenSnapshotId=sub.frozen_snapshot_id,
            pauseMode=sub.pause_mode.value,
            colKeys=["" if key == EMPTY_TEXT_COLUMN else key for key in shown.col_keys],
            rows=[_wire_row(r) for r in shown.window],
            grandTotal=_wire_row(grand_total) if grand_total is not None else None,
            summary={"strategy": strategy_used, "changedCells": 0, "addedRows": 0, "removedRows": 0},
        )
        if sub.live_query.not_held is not None and not sub.frozen_snapshot_id:
            frame["rowCount"] = None  # only the screen reads its rows
        sub.record_sent_frame(frame, had_structural_ops=False)
        return frame

    def _diff_of(
        self, sub: ClientViewportSubscription, strategy_used: str, *, complete: bool = False
    ) -> Optional[Dict[str, Any]]:
        """What changed on the viewer's screen since the last frame, or None. ``complete``: send everything again."""
        shown = self._rows_of(sub)
        if complete or shown.col_keys != sub.last_emitted_col_keys:
            return self._build_snapshot_frame(sub, shown, strategy_used)

        start = max(0, int(sub.viewport.start_row))
        next_window, grand_total = shown.window, shown.grand_total
        next_by_path = {str(r["_canonicalPath"]): r for r in next_window}

        prev_paths = [str(r["_canonicalPath"]) for r in sub.last_emitted_rows]
        next_paths = [str(r["_canonicalPath"]) for r in next_window]
        prev_set = set(prev_paths)
        next_set = set(next_paths)

        added_paths = [p for p in next_paths if p not in prev_set]
        removed_paths = [p for p in prev_paths if p not in next_set]
        structural_change = prev_paths != next_paths
        count_changed = len(shown.paths) != sub.last_emitted_row_count

        # Adaptive threshold: >20% structural churn or unacked structural state -> SNAPSHOT
        window_len = max(1, len(next_window), len(sub.last_emitted_rows))
        moved_or_changed_rows = len(added_paths) + len(removed_paths)
        if structural_change and not added_paths and not removed_paths:
            moved_or_changed_rows = sum(1 for a, b in zip(prev_paths, next_paths) if a != b)

        if (
            (structural_change and (moved_or_changed_rows / window_len) > 0.20)
            or sub.requires_snapshot_due_to_unacked(incoming_structural=structural_change or count_changed)
        ):
            return self._build_snapshot_frame(sub, shown, strategy_used)

        # Reference map for prevValue/tickDelta (use acked frame when unacked frames exist)
        ref_by_path = (
            sub.acked_rows_by_path
            if sub.last_ack_seq < sub.event_seq and sub.acked_rows_by_path
            else sub.last_emitted_by_path
        )
        ref_gt = (
            sub.acked_grand_total
            if sub.last_ack_seq < sub.event_seq and sub.acked_grand_total is not None
            else sub.last_emitted_grand_total
        )

        reserved_keys = {
            "_canonicalPath",
            "_path",
            "_id",
            "_isTotal",
            "depth",
            "_has_children",
            "_diffStatus",
            "_baseline",
            "_delta",
            "_pctDelta",
            "_deltaUnit",
            "_varianceDrivers",
            "_syncing",
        }
        row_dim_set = set(sub.spec.rows or [])

        cell_patches: List[Dict[str, Any]] = []
        for row in next_window:
            cpath = str(row["_canonicalPath"])
            if cpath not in prev_set:
                continue
            acked_row, sent_row = ref_by_path.get(cpath) or {}, sub.last_emitted_by_path.get(cpath) or {}
            for col_id in row:
                if col_id in reserved_keys or col_id in row_dim_set:
                    continue
                patch = _cell_patch(col_id, row, acked_row, sent_row)
                if patch is None:
                    continue
                cell_patches.append({
                    "kind": "cell",
                    "rowId": row["_path"],
                    "canonicalPath": cpath,
                    "colId": col_id,
                    "columnId": col_id,
                    "diffStatus": row.get("_diffStatus"),
                    **patch,
                })

        # Build rowOps if small structural update (<= 20% of window)
        row_ops: List[Dict[str, Any]] = []
        if structural_change:
            prev_idx = {p: i for i, p in enumerate(prev_paths)}
            for rp in removed_paths:
                prev_r = sub.last_emitted_by_path.get(rp)
                row_ops.append(
                    {
                        "op": "remove",
                        "canonicalPath": rp,
                        "rowId": prev_r["_path"] if prev_r else rp,
                        "fromIndex": start + prev_idx.get(rp, 0),
                    }
                )
            for idx, np in enumerate(next_paths):
                if np in added_paths:
                    row_ops.append(
                        {
                            "op": "insert",
                            "canonicalPath": np,
                            "rowId": next_by_path[np]["_path"],
                            "toIndex": start + idx,
                            "rowData": _wire_row(next_by_path[np]),
                        }
                    )
                elif prev_idx.get(np) != idx:
                    row_ops.append(
                        {
                            "op": "move",
                            "canonicalPath": np,
                            "rowId": next_by_path[np]["_path"],
                            "fromIndex": start + prev_idx[np],
                            "toIndex": start + idx,
                            "rankShift": prev_idx[np] - idx,
                        }
                    )

        # The grand total can change even when all the rows in the window stay the same.
        gt_patch: Dict[str, Any] = {}
        if grand_total is not None:
            acked_gt, sent_gt = ref_gt or {}, sub.last_emitted_grand_total or {}
            for col_id in grand_total:
                if col_id in reserved_keys or col_id in row_dim_set:
                    continue
                patch = _cell_patch(col_id, grand_total, acked_gt, sent_gt)
                if patch is not None:
                    gt_patch[col_id] = patch

        # A change outside the window can affect just the number of rows.
        if not cell_patches and not row_ops and not gt_patch and not count_changed:
            sub.last_delivered_revision = shown.revision
            return None

        base_seq = sub.event_seq
        sub.show(shown)

        frame = self._frame(
            sub, "PATCH", shown,
            baseSeq=base_seq,
            cellPatches=cell_patches,
            rowOps=row_ops,
            grandTotalPatch=gt_patch or None,
            summary={"strategy": strategy_used, "changedCells": len(cell_patches), "addedRows": len(added_paths),
                     "removedRows": len(removed_paths)},
        )
        sub.record_sent_frame(frame, had_structural_ops=bool(row_ops) or count_changed)
        return frame

    def subscribe(
        self,
        *,
        spec: PivotSpec,
        viewport: ViewportWindow,
        principal: Any = None,
        row_scope: Any = None,
        baseline_id: Optional[str] = None,
        start: Union[bool, str] = False,
    ) -> Tuple[ClientViewportSubscription, Dict[str, Any]]:
        """Open a viewer of ``spec``, and return it with its first frame: the state of the last known change.

        ``start``: keep the figures of now, so that ``baseline_id=START`` compares the view with them. A viewer who
        comes back gives the id of the start that they had.
        """
        table = spec.table
        if self._authorizer is not None:
            row_scope = self._authorizer(principal, table)
        if baseline_id and baseline_id != START:
            self._snapshot_provider.acquire_snapshot(baseline_id, table=table, row_scope=row_scope)
        live_query: Optional[SharedLiveQuery] = None
        sub: Optional[ClientViewportSubscription] = None
        try:
            live_query = self._coordinator.acquire_live_query(spec, principal=principal, row_scope=row_scope)
            sub = ClientViewportSubscription(
                subscription_id=f"sub_{uuid.uuid4().hex[:16]}",
                table=table,
                spec=spec,
                viewport=viewport,
                principal=principal,
                row_scope=row_scope,
                live_query=live_query,
                baseline_id=baseline_id,
                max_unacked_bytes=self._max_unacked_bytes,
                max_unacked_age_seconds=self._max_unacked_age_seconds,
            )
            self._bring_up_to_date(live_query)
            sub.query_epoch = sub.live_epoch = live_query.query_epoch
            sub.wants_start = bool(start)
            self._keep_start(sub, start if isinstance(start, str) else None)
            frame = self._snapshot_of(sub, "authoritative_snapshot")
        except BaseException:
            if live_query is not None:
                self._coordinator.release_live_query(live_query.live_key)
            if baseline_id and baseline_id != START:
                self._snapshot_provider.release_snapshot(baseline_id)
            if sub is not None and sub.start is not None:
                self._snapshot_provider.release_snapshot(sub.start.snapshot_id)
            raise
        with self._lock:
            self._subscriptions[sub.subscription_id] = sub
            if self._cleaning is None:
                self._cleaning = self._source_adapter.changes.scheduler, _Cleaner(self.cleanup_expired_subscriptions)
                self._cleaning[0].add(self._cleaning[1])
        return sub, frame

    def _keep_start(self, sub: ClientViewportSubscription, known: Optional[str] = None) -> None:
        """Keep the start of the view for a viewer who wants it, once all of its figures are known. If there is no room
        for it then, the viewer has none."""
        if sub.wants_start and sub.start is None:
            try:
                sub.start = self._coordinator.keep_start(
                    sub.live_query, known, principal=sub.principal, row_scope=sub.row_scope)
            except ResourceExhaustedError:
                sub.wants_start = False

    def _control_frame(self, kind: str, subscription_id: str, **fields: Any) -> Dict[str, Any]:
        """A frame without rows."""
        return {
            "type": kind,
            "protocolVersion": PROTOCOL_VERSION_V2,
            "subscriptionId": subscription_id,
            "serverEpochId": self._source_adapter.server_epoch_id,
            **fields,
            "timestamp": time.time(),
        }

    def _heartbeat(self, sub: ClientViewportSubscription, **fields: Any) -> Dict[str, Any]:
        return self._control_frame(
            "HEARTBEAT", sub.subscription_id, queryEpoch=sub.query_epoch, seq=sub.event_seq,
            sourceRevision=sub.last_delivered_revision, **self._standing(sub), **fields)

    def _paused(self, sub: ClientViewportSubscription) -> Dict[str, Any]:
        return self._heartbeat(
            sub, pauseMode=sub.pause_mode.value, paused=True, frozenSnapshotId=None,
            bufferedUpdates=sub.buffered_updates_while_paused)

    def _viewer(
        self, subscription_id: str
    ) -> Tuple[Optional[ClientViewportSubscription], Dict[str, Any]]:
        """``(viewer, {})``, or ``(None, the frame that says why there is none any more)``."""
        sub = self.get_subscription(subscription_id)
        if sub is not None and sub.live_query.closed:  # the adapter was closed
            self.unsubscribe(subscription_id)
            sub = None
        if sub is None:
            return None, self._control_frame("INVALIDATE", subscription_id, reason="unknown_subscription")
        authorized, reason = self._revalidate_authorization(sub)
        if not authorized:
            self.unsubscribe(subscription_id)
            return None, self._control_frame("AUTH_REVOKED", subscription_id, code=reason or "authorization_revoked")
        sub.last_activity_at = now()
        return sub, {}

    def poll_updates(
        self,
        subscription_id: str,
        *,
        ack_seq: Optional[int] = None,
        client_server_epoch_id: Optional[str] = None,
        wait: bool = True,
    ) -> Dict[str, Any]:
        """The next frame of a viewer: what changed on their screen since the last one, or a heartbeat. ``wait``: up to
        half a second for a view that is being read, as there is nobody to tell the viewer when that is done."""
        if client_server_epoch_id is not None and client_server_epoch_id != self._source_adapter.server_epoch_id:
            return self._control_frame("INVALIDATE", subscription_id, reason="server_epoch_changed")
        sub, refused = self._viewer(subscription_id)
        if sub is None:
            return refused
        if ack_seq is not None:
            sub.acknowledge(ack_seq)

        with sub._lock:
            if sub.pause_mode == PauseMode.PAUSE_LIVE:
                return self._paused(sub)
            if sub.pause_mode == PauseMode.FREEZE_SNAPSHOT:
                if sub.frozen_snapshot_id:
                    # Raises SnapshotExpiredError if the copy is not kept any more.
                    self._snapshot_provider.get_descriptor(sub.frozen_snapshot_id, row_scope=sub.row_scope)
                return self._heartbeat(
                    sub, pauseMode=sub.pause_mode.value, paused=False, frozenSnapshotId=sub.frozen_snapshot_id)

            query, compared_with = sub.live_query, sub.compared_with
            self._bring_up_to_date(query, wait=wait)
            self._keep_start(sub)
            other_columns = query.query_epoch != sub.live_epoch
            reads_itself = query.not_held is not None  # there is nothing to send a difference of
            other_rows = reads_itself != sub.reads_itself or compared_with != sub.compared_with
            if not other_columns and not other_rows and query.version == sub.last_version:
                sub.last_delivered_revision = query.shown_revision  # which changed nothing in this view
                return self._heartbeat(sub)
            if other_columns:
                sub.live_epoch, sub.order = query.query_epoch, None
                sub.query_epoch += 1
            frame = self._diff_of(sub, query.strategy_since(sub.last_version),
                                  complete=other_columns or other_rows or reads_itself)
            return frame if frame is not None else self._heartbeat(sub)

    def modify_viewport(
        self,
        subscription_id: str,
        viewport: ViewportWindow,
        *,
        baseline_id: Optional[str] = None,
        update_baseline: bool = False,
    ) -> Dict[str, Any]:
        """Show another window, order or baseline, and return it as a complete frame. A paused viewer goes on."""
        sub, refused = self._viewer(subscription_id)
        if sub is None:
            return refused
        with sub._lock:
            if update_baseline and baseline_id != sub.baseline_id:
                if baseline_id and baseline_id != START:
                    self._require_held(sub)
                    self._snapshot_provider.acquire_snapshot(
                        baseline_id, table=sub.table, row_scope=sub.row_scope)
                    try:
                        self._coordinator.copy_state(sub.live_query, baseline_id, row_scope=sub.row_scope)
                    except BaseException:
                        self._snapshot_provider.release_snapshot(baseline_id)
                        raise
                if sub.baseline_id and sub.baseline_id != START:
                    self._snapshot_provider.release_snapshot(sub.baseline_id)
                sub.baseline_id = baseline_id
                sub.query_epoch += 1

            before, sub.viewport = sub.viewport, viewport
            if viewport.arrangement() != before.arrangement():
                sub.frozen_row_order = sub.order = None
            elif viewport.on_screen is not None:
                sub.rows_in_place = sub.frozen_row_order is not None and viewport.on_screen.stand_in(
                    sub.frozen_row_order, max(0, int(viewport.start_row)))
                if not sub.rows_in_place:
                    sub.frozen_row_order = None
            elif (viewport.start_row, viewport.end_row) != (before.start_row, before.end_row):
                sub.frozen_row_order = None  # the screen reads the rows that it did not show yet
            sub.window_seq += 1
            if sub.pause_mode == PauseMode.PAUSE_LIVE:
                sub.pause_mode = PauseMode.ACTIVE
            if sub.pause_mode == PauseMode.ACTIVE:
                self._bring_up_to_date(sub.live_query)
            return self._snapshot_of(sub, "viewport_change_snapshot")

    @staticmethod
    def _require_held(sub: ClientViewportSubscription) -> None:
        """Compare and Freeze need the figures of the view. They are refused before anything changes for the viewer.

        :raises NotHeld: the server does not have them.
        """
        refused = sub.live_query.not_held
        if refused is not None:
            raise refused

    def _discard_frozen_snapshot(self, snapshot_id: str) -> None:
        """Drop a subscription's private freeze snapshot as soon as it is released.

        A freeze snapshot belongs to exactly one subscription, so once released nothing can
        reference it again; keeping it until its TTL only holds a table copy and lists it as a
        comparison baseline.
        """
        self._snapshot_provider.release_snapshot(snapshot_id)
        self._snapshot_provider.delete_snapshot(snapshot_id)

    def set_pause_mode(
        self,
        subscription_id: str,
        mode: str,
        *,
        ttl_seconds: Optional[float] = None,
    ) -> Dict[str, Any]:
        """Switch between active, pause_live (what is shown stays), and freeze_snapshot (a copy of the table)."""
        sub, refused = self._viewer(subscription_id)
        if sub is None:
            return refused

        target_mode = PauseMode(str(mode or "active").strip().lower())
        with sub._lock:
            released, frozen = sub.frozen_snapshot_id, None
            if target_mode == PauseMode.FREEZE_SNAPSHOT:
                self._require_held(sub)
                desc = self._snapshot_provider.capture_snapshot(
                    sub.table,
                    principal=sub.principal,
                    row_scope=sub.row_scope,
                    kind="freeze_snapshot",
                    ttl_seconds=ttl_seconds,
                )
                frozen = desc.snapshot_id
                self._snapshot_provider.acquire_snapshot(frozen, row_scope=sub.row_scope)
                try:
                    self._coordinator.copy_state(sub.live_query, frozen, row_scope=sub.row_scope)
                except BaseException:
                    self._discard_frozen_snapshot(frozen)
                    raise
            sub.frozen_snapshot_id = frozen
            if released:
                self._discard_frozen_snapshot(released)

            if target_mode == PauseMode.PAUSE_LIVE:
                sub.pause()
                return self._paused(sub)
            sub.pause_mode = target_mode
            if frozen:
                return self._snapshot_of(sub, "freeze_snapshot_pinned")
            self._bring_up_to_date(sub.live_query)
            return self._snapshot_of(sub, "resume_resync_snapshot")

    def set_cadence(self, subscription_id: str, seconds: float) -> bool:
        """Change the least time between two frames of an event stream, also of one that is open."""
        sub = self.get_subscription(subscription_id)
        if sub is None:
            return False
        sub.cadence_seconds = max(0.02, float(seconds))
        return True

    def acknowledge(self, subscription_id: str, ack_seq: int) -> bool:
        with self._lock:
            sub = self._subscriptions.get(subscription_id)
        if sub is None:
            return False
        sub.acknowledge(ack_seq)
        return True

    def unsubscribe(self, subscription_id: str) -> bool:
        with self._lock:
            sub = self._subscriptions.pop(subscription_id, None)
            if not self._subscriptions and self._cleaning is not None:
                scheduler, cleaner = self._cleaning
                scheduler.remove(cleaner)
                self._cleaning = None
        if sub is None:
            return False
        with sub._lock:
            if sub.baseline_id and sub.baseline_id != START:
                self._snapshot_provider.release_snapshot(sub.baseline_id)
            if sub.start is not None:
                self._snapshot_provider.release_snapshot(sub.start.snapshot_id)
            sub.baseline_id = sub.start = None
            sub.wants_start = False  # a poll that waited for this would keep one that nobody releases
            if sub.frozen_snapshot_id:
                self._discard_frozen_snapshot(sub.frozen_snapshot_id)
                sub.frozen_snapshot_id = None
            self._coordinator.release_live_query(sub.live_query.live_key)
        return True

    def get_subscription(self, subscription_id: str) -> Optional[ClientViewportSubscription]:
        with self._lock:
            return self._subscriptions.get(subscription_id)

    def cleanup_expired_subscriptions(self) -> int:
        """Close the viewers that have not been heard of for a while: their browser is gone, or its computer sleeps.
        Also those whose view ended with its adapter."""
        latest = now() - self._subscription_ttl_seconds
        with self._lock:
            expired_ids = [sub_id for sub_id, sub in self._subscriptions.items()
                           if sub.last_activity_at < latest or sub.live_query.closed]
        for sub_id in expired_ids:
            self.unsubscribe(sub_id)
        return len(expired_ids)

    async def stream_events(
        self,
        subscription_id: str,
        *,
        poll_interval_seconds: float = 0.1,
        heartbeat_interval_seconds: float = 5.0,
        is_disconnected: Optional[Callable[[], Any]] = None,
    ) -> AsyncIterator[Dict[str, Any]]:
        """The frames of a viewer as they come, for server-sent events or a WebSocket. The subscription ends with them.

        The view says when there may be something new, so nothing is asked in between except whether the viewer is still
        there and may still see it. Two frames are at least one cadence apart: the one set with ``set_cadence()``, or
        ``poll_interval_seconds``. Changes made in between are merged into the next frame. A heartbeat tells how old the
        screen is, whenever it is younger than it can know, and at least every ``heartbeat_interval_seconds``.
        """
        loop, news = asyncio.get_running_loop(), asyncio.Event()

        def tell() -> None:  # in the thread of whoever made the change
            try:
                loop.call_soon_threadsafe(news.set)
            except RuntimeError:  # the loop is closed: nobody reads the stream any more
                pass

        def beside_the_loop(work: Callable[..., Any], *args: Any, **options: Any) -> Any:
            """A frame can take a while to make, and other requests are answered in the loop."""
            return loop.run_in_executor(None, partial(work, *args, **options))

        viewer, sent, said = self.get_subscription(subscription_id), -math.inf, _Said()
        here = viewer is not None and viewer.live_query.one_thread
        if viewer is not None:
            viewer.live_query.listen(tell)
        try:
            while not await _is_true(is_disconnected):
                cadence = (viewer.cadence_seconds if viewer is not None else None) or poll_interval_seconds
                left = sent + max(0.02, cadence) - loop.time()
                if left > 0:
                    await asyncio.sleep(min(left, _STREAM_NAP_SECONDS))
                    continue
                news.clear()
                frame = self.poll_updates(subscription_id) if here else (
                    await beside_the_loop(self.poll_updates, subscription_id, wait=False))
                window = viewer.window_seq if viewer is not None else 0
                if frame["type"] in {"SNAPSHOT", "PATCH"}:
                    sent = loop.time()
                elif not said.is_news(frame, window, heartbeat_interval_seconds):
                    with contextlib.suppress(asyncio.TimeoutError):
                        await asyncio.wait_for(news.wait(), _STREAM_LOOK_SECONDS)
                    continue
                said.note(frame, window)
                yield frame
                if frame["type"] in {"AUTH_REVOKED", "INVALIDATE"}:
                    break
        finally:
            if viewer is not None:
                viewer.live_query.unlisten(tell)
            try:  # to close a view can wait for its database. Nobody waits for that: the request may be over
                beside_the_loop(self.unsubscribe, subscription_id)
            except RuntimeError:  # the application is closing
                self.unsubscribe(subscription_id)

    def close(self) -> None:
        with self._lock:
            sub_ids = list(self._subscriptions.keys())
        for sub_id in sub_ids:
            self.unsubscribe(sub_id)
