"""Texts in a file that a spreadsheet opens."""

from __future__ import annotations

from typing import Any

_START_A_FORMULA = ("=", "+", "-", "@", "\t", "\r")


def spreadsheet_text(value: Any) -> Any:
    """``value`` as a CSV, TSV or Excel cell holds it: a text that a spreadsheet would run as a formula gets the
    apostrophe that marks a plain text. Numbers stay as they are, negative ones too."""
    if isinstance(value, str) and value.startswith(_START_A_FORMULA):
        return "'" + value
    return value
