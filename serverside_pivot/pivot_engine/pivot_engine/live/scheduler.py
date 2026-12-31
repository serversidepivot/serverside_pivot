"""When the background reads of a database run, and how many of them at once.

A :class:`Job` says when it is due: a live view that has to be read again, or a check whether a table changed. The
scheduler starts the one that waits longest, as soon as the :class:`Gate` of its source lets it through. There is one
scheduler for a database in a process, shared by its adapters, and one thread of it that looks at the jobs. That thread
and the workers exist only while there are jobs.
"""

from __future__ import annotations

from collections import deque
from concurrent.futures import ThreadPoolExecutor
from contextlib import contextmanager
from dataclasses import dataclass
import logging
import math
import threading
from typing import Deque, Dict, Iterator, List, Optional, Protocol, Tuple

from .freshness import now

__all__ = ["NEVER", "Gate", "Job", "Limits", "Pace", "Scheduler"]

_LOGGER = logging.getLogger(__name__)

NEVER = math.inf
_WORKERS = 8  # of one database. Its gates let fewer reads through; checks that cost nothing have none
_MINUTE = 60.0
_LONGEST_RETRY = 30.0
_LONGEST_NAP = 5.0  # a computer that slept wakes the thread up late


class Pace:
    """How often one thing is read again. A read may take up to ``share`` of the time, so that its database has the
    rest for everybody else, and one that failed is tried again after a while."""

    def __init__(self, share: float) -> None:
        self._share = share
        self.started = -math.inf  # the last read
        self.seconds: Optional[float] = None  # that it took
        self.failures = 0  # since the last read that worked
        self.free = -math.inf  # when the next one may start
        self.interval: Optional[float] = None  # to the next look at something that may have changed unseen

    def worked(self, started: float, ended: float) -> None:
        self.started, self.seconds, self.failures = started, ended - started, 0
        self.free = started + self.seconds / self._share

    def failed(self, started: float, ended: float) -> None:
        self.started, self.seconds = started, ended - started
        self.failures += 1
        self.free = ended + min(_LONGEST_RETRY, 2.0 ** self.failures)

    def saw(self, changed: bool, shortest: float, longest: float) -> None:
        """What a look found. Without a change the next one comes later, but not later than ``longest``."""
        after = shortest if changed or self.interval is None else max(shortest, self.interval) * 1.5
        self.interval = max(shortest, min(after, longest - (self.seconds or 0.0)))

    def between(self, shortest: float) -> float:
        """From the start of the last read to the next look, in seconds."""
        rest = 0.0 if self.seconds is None else self.free - self.started
        return max(shortest, self.interval or 0.0, rest)

    def next_look(self, shortest: float) -> float:
        return self.started + self.between(shortest)


@dataclass(frozen=True)
class Limits:
    """What the background reads of a source may take from it."""

    concurrent: int = 1
    per_minute: Optional[int] = None  # None: as many as fit
    rests: bool = False  # after each read, for as long as it took: it had every core of this machine


class Gate:
    """The reads of one source: those that run, and those of the last minute."""

    def __init__(self) -> None:
        self._lock = threading.Lock()
        self._running = 0
        self._started: Deque[float] = deque()  # when each read of the last minute started
        self._rests_until = -math.inf

    def opens(self, limits: Limits) -> float:
        """When the next background read may start: a time that is past, one to come, or never until a read ends."""
        moment = now()
        with self._lock:
            if self._running >= limits.concurrent:
                return NEVER
            opens = self._rests_until if limits.rests else -math.inf
            self._forget(moment)
            if limits.per_minute is not None and len(self._started) >= limits.per_minute:
                opens = max(opens, self._started[-limits.per_minute] + _MINUTE)
            return opens

    def enter(self) -> None:
        moment = now()
        with self._lock:
            self._running += 1
            self._forget(moment)
            self._started.append(moment)

    def leave(self, seconds: float) -> None:
        moment = now()
        with self._lock:
            self._running -= 1
            self._rests_until = max(self._rests_until, moment + seconds)

    def last_minute(self) -> int:
        """How many reads started in the last minute."""
        moment = now()
        with self._lock:
            self._forget(moment)
            return len(self._started)

    def _forget(self, moment: float) -> None:
        while self._started and self._started[0] <= moment - _MINUTE:
            self._started.popleft()


class Job(Protocol):
    """Something that is read now and then."""

    @property
    def gate(self) -> Optional[Gate]:
        """Of the source that it reads; None if the read costs nothing."""

    @property
    def limits(self) -> Limits: ...

    def due(self) -> float:
        """When it has to run (``freshness.now``), or ``NEVER``. It does not wait for anything."""

    def run(self) -> None:
        """Read. It is called in a worker, and not again before it has returned."""


class Scheduler:
    """Runs the jobs of one database."""

    def __init__(self) -> None:
        self._changed = threading.Condition()
        self._jobs: Dict[Job, bool] = {}  # and whether each of them runs now
        self._calls = 0
        self._thread: Optional[threading.Thread] = None
        self._workers: Optional[ThreadPoolExecutor] = None

    def add(self, job: Job) -> None:
        with self._changed:
            self._jobs.setdefault(job, False)
            if self._thread is None or not self._thread.is_alive():  # it does not survive a fork
                self._thread = threading.Thread(target=self._keep_looking, name="pivot-live", daemon=True)
                self._thread.start()
            self._wake()

    def remove(self, job: Job) -> None:
        """Do not start ``job`` any more. If it runs now, it ends on its own."""
        with self._changed:
            self._jobs.pop(job, None)
            self._wake()

    def wake(self) -> None:
        """A job can be due earlier than it said."""
        with self._changed:
            self._wake()

    def _wake(self) -> None:
        self._calls += 1
        self._changed.notify_all()

    @contextmanager
    def reading(self, gate: Gate) -> Iterator[None]:
        """Around a read that a viewer waits for, as when a view is opened. It is counted, never held up, and what comes
        after it does not have to wait longer for that."""
        gate.enter()
        try:
            yield
        finally:
            gate.leave(0.0)
            self.wake()

    # ------------------------------------------------------------- the thread that looks

    def _keep_looking(self) -> None:
        while True:
            with self._changed:
                if not self._jobs:
                    self._thread = None
                    workers, self._workers = self._workers, None
                    break
                calls, waiting = self._calls, [job for job, runs in self._jobs.items() if not runs]
            again = self.look(waiting)
            with self._changed:
                if self._calls == calls:
                    self._changed.wait(min(_LONGEST_NAP, max(0.0, again - now())))
        if workers is not None:
            workers.shutdown(wait=False)

    def look(self, waiting: List[Job]) -> float:
        """Start the jobs that are due, the one that waits longest first. Return when the next one can start."""
        due: List[Tuple[float, int, Job]] = []
        for job in waiting:
            try:
                due.append((job.due(), len(due), job))
            except Exception:  # noqa: BLE001 - the others go on
                _LOGGER.exception("a live view cannot tell when it has to be read")
        again = NEVER
        for when, _, job in sorted(due, key=lambda each: each[:2]):
            start = when if job.gate is None or when > now() else max(when, job.gate.opens(job.limits))
            if start <= now():
                self._start(job)
            else:
                again = min(again, start)
        return again

    def _start(self, job: Job) -> None:
        with self._changed:
            if self._jobs.get(job) is not False:  # it was removed meanwhile
                return
            if self._workers is None:
                self._workers = ThreadPoolExecutor(_WORKERS, thread_name_prefix="pivot-live-read")
            gate, self._jobs[job] = job.gate, True
            if gate is not None:
                gate.enter()
            try:
                self._workers.submit(self._run, job, gate)
            except RuntimeError:  # the application is closing
                self._jobs.clear()

    def _run(self, job: Job, gate: Optional[Gate]) -> None:
        started = now()
        try:
            job.run()
        except Exception:  # noqa: BLE001 - what its database says, a job reports itself
            _LOGGER.exception("a background read of a live view failed")
        finally:
            if gate is not None:
                gate.leave(now() - started)
            with self._changed:
                if job in self._jobs:
                    self._jobs[job] = False
                self._wake()
