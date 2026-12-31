"""How a table is kept live: which mode, how often it may be read, and what tells that it changed."""

from __future__ import annotations

from dataclasses import dataclass, field
import inspect
import math
import pickle  # nosec B403  # only to write a value down, never to read one
from typing import Any, Callable, Optional

__all__ = ["MODES", "ChangeTokenError", "LivePolicy"]

MODES = ("auto", "exact", "refresh")
# For a database that other systems share or bill. A DuckDB in this process has no limit per minute, but runs one
# background read at a time: each one uses every core.
_CONCURRENT_READS, _LOCAL_CONCURRENT_READS = 2, 1
_READS_PER_MINUTE = 60
_SHORTEST_INTERVAL = 0.1


def _seconds(name: str, value: Any, minimum: float) -> float:
    if isinstance(value, bool) or not isinstance(value, (int, float)) or not math.isfinite(value):
        raise ValueError(f"{name} must be a number of seconds, not {value!r}")
    if value < minimum:
        raise ValueError(f"{name} must be at least {minimum:g} seconds, not {value!r}")
    return float(value)


def _count(name: str, value: Any) -> int:
    if isinstance(value, bool) or not isinstance(value, int) or value < 1:
        raise ValueError(f"{name} must be a whole number of at least 1, not {value!r}")
    return value


class ChangeTokenError(RuntimeError):
    """The developer's change_token gave nothing that can be compared with the token before it."""


def _takes_table_name(change_token: Callable[..., Any]) -> bool:
    """Whether the function has to be given the name of the table. It may not require anything else."""
    try:
        parameters = inspect.signature(change_token).parameters.values()
    except (TypeError, ValueError):  # a builtin without a signature
        return False
    required = [each for each in parameters
                if each.default is each.empty and each.kind not in (each.VAR_POSITIONAL, each.VAR_KEYWORD)]
    if len(required) > 1 or any(each.kind is each.KEYWORD_ONLY for each in required):
        raise ValueError("change_token must take no argument, or one: the name of the table")
    return bool(required)


def _is_async(function: Callable[..., Any]) -> bool:
    return any(check(each) for check in (inspect.iscoroutinefunction, inspect.isasyncgenfunction)
               for each in (function, getattr(function, "__call__", None)))


@dataclass(frozen=True)
class LivePolicy:
    """The settings of one table, checked when they are given.

    A limit is None when the developer set none: it then depends on the database (``concurrent_reads``,
    ``reads_per_minute``).
    """

    mode: str = "auto"
    refresh_interval: float = 5.0
    max_staleness: float = 60.0
    change_token: Optional[Callable[..., Any]] = None
    max_concurrent_reads: Optional[int] = None
    max_reads_per_minute: Optional[int] = None
    configured: bool = field(default=False, compare=False)
    table: str = field(default="", compare=False)  # as the developer calls it

    def __post_init__(self) -> None:
        if self.mode not in MODES:
            raise ValueError(f"mode must be 'auto', 'exact' or 'refresh', not {self.mode!r}")
        interval = _seconds("refresh_interval", self.refresh_interval, _SHORTEST_INTERVAL)
        staleness = _seconds("max_staleness", self.max_staleness, _SHORTEST_INTERVAL)
        if staleness < interval:
            raise ValueError(
                f"max_staleness ({staleness:g} s) must not be shorter than refresh_interval ({interval:g} s)")
        object.__setattr__(self, "refresh_interval", interval)
        object.__setattr__(self, "max_staleness", staleness)
        if self.max_concurrent_reads is not None:
            _count("max_concurrent_reads", self.max_concurrent_reads)
        if self.max_reads_per_minute is not None:
            budget = _count("max_reads_per_minute", self.max_reads_per_minute)
            if budget * staleness < 60:
                raise ValueError(
                    f"max_reads_per_minute={budget} allows one read every {60 / budget:g} s, "
                    f"which cannot keep max_staleness={staleness:g} s")
        if self.change_token is not None:
            if not callable(self.change_token):
                raise ValueError("change_token must be a function that returns the table's version")
            if _is_async(self.change_token):
                raise ValueError("change_token must be a plain function, not an async one")
            _takes_table_name(self.change_token)
            if self.mode == "exact":
                raise ValueError("change_token is used to refresh a table; it has no effect with mode='exact'")

    def concurrent_reads(self, *, local: bool) -> int:
        """Background reads that may run at the same time."""
        return self.max_concurrent_reads or (_LOCAL_CONCURRENT_READS if local else _CONCURRENT_READS)

    def reads_per_minute(self, *, local: bool) -> Optional[int]:
        """Background reads allowed in any minute, or None for no limit.

        A developer who asks for a shorter interval has asked for as many reads as one view needs.
        """
        if self.max_reads_per_minute is not None or local:
            return self.max_reads_per_minute
        return max(_READS_PER_MINUTE, math.ceil(60 / self.refresh_interval))

    def read_change_token(self) -> bytes:
        """Ask the developer's function for the version of the table. The caller gives it a thread and a time limit.

        Two answers are the same version only if they are of the same type and value, so an object that the function
        returns again after changing it is another version.
        """
        if self.change_token is None:
            raise RuntimeError("no change_token is set")
        token = self.change_token(self.table) if _takes_table_name(self.change_token) else self.change_token()
        if inspect.isawaitable(token):
            if inspect.iscoroutine(token):
                token.close()
            raise ChangeTokenError("change_token returned an awaitable. It must be a plain function, not an async one")
        if token is None:
            raise ChangeTokenError("change_token returned None")
        try:
            return pickle.dumps(token, protocol=4)
        except Exception as error:
            raise ChangeTokenError(
                "change_token must return a plain value such as a number or a text, "
                f"not {type(token).__name__}") from error
