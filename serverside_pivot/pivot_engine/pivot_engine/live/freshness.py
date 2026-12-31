"""How old a live view is.

A view is as old as the moment for which its database was last known to hold what it shows: when its last read started,
or when a check found that nothing changed since. A message from the server says nothing about that, so every frame has
the age in it. Ages are durations: the clocks of the server and of the browser are never compared.
"""

from __future__ import annotations

import sys
import time
from typing import Any, Dict, NamedTuple, Optional

__all__ = ["LATE", "LIVE", "REBUILDING", "REFRESHED", "STOPPED", "Freshness", "now"]

LIVE = "live"  # every change of the table is in it
REFRESHED = "refreshed"  # it was right at that age
LATE = "late"  # it is older than the settings of the table allow
REBUILDING = "rebuilding"  # it is read again as a whole, and shows its last state until then
STOPPED = "stopped"  # it does not follow its table any more

# Linux stops time.monotonic() while it sleeps, and macOS too. These clocks go on, as the one of Windows does.
_CLOCK = getattr(time, {"linux": "CLOCK_BOOTTIME", "darwin": "CLOCK_MONOTONIC"}.get(sys.platform, ""), None)


def now() -> float:
    """Seconds on a clock of this process that never goes back, and that goes on while the computer sleeps."""
    if sys.platform == "win32" or _CLOCK is None:
        return time.perf_counter()
    return time.clock_gettime(_CLOCK)


class Freshness(NamedTuple):
    state: str
    age: float  # in seconds
    limit: Optional[float] = None  # how old it may be; None if nobody promised to read it again

    def to_wire(self) -> Dict[str, Any]:
        return {
            "state": self.state,
            "ageMs": round(self.age * 1000),
            "maxStalenessMs": None if self.limit is None else round(self.limit * 1000),
        }


def freshness(*, age: float, limit: Optional[float], fed: bool, behind: bool, stopped: bool) -> Freshness:
    """``fed``: every change of the table reaches the view by itself. ``behind``: one of them could not be counted."""
    if stopped:
        return Freshness(STOPPED, age)
    if fed and not behind:
        return Freshness(LIVE, 0.0, limit)
    if limit is not None and age > limit:
        return Freshness(LATE, age, limit)
    return Freshness(REBUILDING if fed else REFRESHED, age, limit)
