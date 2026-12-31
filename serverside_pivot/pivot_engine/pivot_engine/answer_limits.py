"""The most rows that one answer carries.

Every route that answers a request with a window of rows asks here: the rows and the charts of the runtime
API and of a Dash page, a page of detail rows, a block of AG Grid rows, the window of a live view, and the
REST routes. A window that asks for more starts where it was asked to and ends at the maximum. The answer
still tells how many rows there are, so a grid asks for the next ones. A route that cannot be asked for them
refuses the request (:class:`AnswerTooLong`). The grand total is a row on top of the others.

An export has its own limits (``export_limits.py``).
"""

from __future__ import annotations

from typing import Optional

from .core.rejection import RequestRejected
from .export_limits import positive_env_int

__all__ = ["DEFAULT_ANSWER_MAX_ROWS", "AnswerTooLong", "answer_max_rows", "last_row", "row_count"]

DEFAULT_ANSWER_MAX_ROWS = 10_000


def answer_max_rows() -> int:
    """The maximum, from ``PIVOT_ANSWER_MAX_ROWS``."""
    return positive_env_int("PIVOT_ANSWER_MAX_ROWS", DEFAULT_ANSWER_MAX_ROWS)


class AnswerTooLong(RequestRejected):
    """There are more rows than one answer carries, and the client could not ask for the others."""

    code = "answer_too_long"

    def __init__(self) -> None:
        super().__init__(
            f"The answer has more than {answer_max_rows():,} rows, the most that one answer carries. Filter the "
            "request, or raise PIVOT_ANSWER_MAX_ROWS on the server.")


def last_row(first: int, last: Optional[int]) -> int:
    """The last row of a window that starts at row ``first`` and was asked up to row ``last``, both included.
    None asks for every row."""
    most = first + answer_max_rows() - 1
    return most if last is None else min(last, most)


def row_count(asked: Optional[int]) -> int:
    """How many rows a window of ``asked`` rows has. None asks for every row."""
    most = answer_max_rows()
    return most if asked is None else min(asked, most)
