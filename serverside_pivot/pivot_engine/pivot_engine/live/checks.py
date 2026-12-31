"""Whether a table changed, asked once for all of its views.

A view takes the mark of the :class:`Check` of its table before it reads the table. As long as the mark stays, the view
has nothing to read again. What tells that the table changed is a :class:`Token`: something that the database, or the
application, tells quickly, and that is different after each change. A DuckDB table has none (``live.audit``).

The token is always older than the data that is read with it. What is committed between the two is in the data, and
makes the next token another one, so the view is read once more for nothing. The other way around it would be missed.
"""

from __future__ import annotations

import logging
import math
import threading
from typing import Any, Callable, Dict, Optional, Protocol, Set

from .freshness import now
from .policy import ChangeTokenError, LivePolicy
from .scheduler import NEVER, Gate, Limits, Pace, Scheduler

__all__ = ["Check", "Checks", "Token", "TokenCheck", "Viewed"]

_LOGGER = logging.getLogger(__name__)

_LONGEST_ANSWER = 10.0  # seconds


class Token(Protocol):
    """What tells that a table changed."""

    in_own_thread: bool  # it is a function of the application, which can take long or never return
    is_free: bool  # it costs next to nothing, so it is asked as often while nothing changes

    def read(self) -> Any:
        """The token as it is now. It raises if there is none."""

    def close(self) -> None:
        """It is not asked any more."""


class Viewed(Protocol):
    """A live view that relies on a check."""

    @property
    def mode(self) -> str:
        """How it is kept up to date (``live.eligibility``)."""

    @property
    def backend(self) -> Any:
        """The connection through which it reads its table. It is not looked up."""

    @property
    def cost(self) -> float:
        """What it takes to read the view just to know whether it changed, in seconds."""

    def looked_after(self) -> Optional[LivePolicy]:
        """The settings of its table, as long as a change of it could stay unseen by somebody who looks at the view."""

    @property
    def needs_every_change(self) -> bool:
        """Whether somebody looks at it, and it has to be told each change of the table: it is exact, or waits only for
        that."""

    def mentions(self, column: str) -> bool:
        """Whether the view can show something of this column of the table."""


class Check:
    """What tells that a table changed, for the views that rely on it (a ``scheduler.Job``)."""

    gate: Optional[Gate] = None  # a question costs next to nothing
    limits = Limits()

    def __init__(self, checks: "Checks") -> None:
        self.views: Set[Viewed] = set()
        self.mark = 0  # another one whenever the table may have changed
        self.as_of = -math.inf  # nothing had changed since the mark when it was asked for the last time
        self.failure: Optional[str] = None  # of the last question
        self._checks = checks
        self._pace = Pace(share=1 / 3)
        self._shortest, self._longest = math.inf, math.inf

    @property
    def tells(self) -> bool:
        """Whether the mark says something now. If not, each view has to look for itself."""
        return self.failure is None

    @property
    def interval(self) -> float:
        """Between two questions, in seconds."""
        self._is_looked_after()  # somebody may have come since the last one
        return self._pace.between(self._shortest)

    def before_read(self, view: Viewed) -> int:
        """The mark that goes with what ``view`` reads from now on."""
        return self.mark

    def look_sooner(self) -> None:
        """Something tells that the table may have changed: do not wait longer than its settings ask for."""
        self._pace.interval = None

    def leave(self, view: Viewed) -> None:
        """``view`` does not rely on it any more."""
        self._checks.leave(view, self)

    def due(self) -> float:
        raise NotImplementedError

    def run(self) -> None:
        raise NotImplementedError

    def close(self) -> None:
        """No view relies on it any more."""

    def _is_looked_after(self) -> bool:
        """Whether somebody looks at one of the views. The hastiest of them sets the pace."""
        policies = [policy for view in list(self.views) if (policy := view.looked_after()) is not None]
        if policies:
            self._shortest = min(policy.refresh_interval for policy in policies)
            self._longest = min(policy.max_staleness for policy in policies)
        return bool(policies)


class TokenCheck(Check):
    """Asks for the token of a table."""

    def __init__(self, token: Token, checks: "Checks") -> None:
        super().__init__(checks)
        self.token = token
        self._lock = threading.Lock()  # an answer can come late
        self._known: Any = None
        self._asked: Optional[float] = None  # when the question was asked that has no answer yet
        self._overdue = False

    def due(self) -> float:
        looked_after = self._is_looked_after()
        with self._lock:
            if self._asked is not None:
                return NEVER if self._overdue else self._asked + _LONGEST_ANSWER
            return self._pace.next_look(self._shortest) if looked_after else NEVER

    def close(self) -> None:
        self.token.close()

    def run(self) -> None:
        with self._lock:
            if self._asked is not None:  # the answer still counts when it comes, but nobody waits for it any longer
                self._overdue = True
                return self._cannot_tell(f"it did not return within {_LONGEST_ANSWER:g} s")
            self._asked = now()
        if self.token.in_own_thread:
            threading.Thread(target=self._ask, args=(self._asked,), name="pivot-live-token", daemon=True).start()
        else:
            self._ask(self._asked)

    def _ask(self, started: float) -> None:
        token, failure = None, None
        try:
            token = self.token.read()
        except Exception as exc:  # noqa: BLE001 - whatever it is, there is no token
            failure = str(exc) if isinstance(exc, ChangeTokenError) else f"{type(exc).__name__}: {exc}"
        with self._lock:
            if failure is not None:
                self._pace.failed(started, now())
                self._cannot_tell(failure)
            else:
                changed = self.mark == 0 or token != self._known
                if changed:
                    self._known, self.mark = token, self.mark + 1
                else:
                    self.as_of = started
                self._pace.worked(started, now())
                if not self.token.is_free:
                    self._pace.saw(changed, self._shortest, self._longest)
                self.failure = None
            self._asked, self._overdue = None, False
        self._checks.scheduler.wake()

    def _cannot_tell(self, why: str) -> None:
        if self.failure is None:
            _LOGGER.warning("The change token of a table failed, so its live views are read at an interval: %s", why)
        self.failure = why


class Checks:
    """The checks of one table: one for each way to know that it changed, however many views rely on it."""

    def __init__(self, scheduler: Scheduler) -> None:
        self.scheduler = scheduler
        self._lock = threading.Lock()
        self._checks: Dict[Any, Check] = {}

    def join(self, view: Viewed, key: Any, make: Callable[[], Check]) -> Check:
        """The check that ``key`` stands for, on which ``view`` relies from now on."""
        with self._lock:
            check = self._checks.get(key)
            if check is None:
                check = self._checks[key] = make()
            check.views.add(view)
        self.scheduler.add(check)
        return check

    def leave(self, view: Viewed, check: Check) -> None:
        with self._lock:
            check.views.discard(view)
            if check.views:
                return
            self._checks = {key: each for key, each in self._checks.items() if each is not check}
        self.scheduler.remove(check)
        check.close()
