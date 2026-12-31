"""Requests that edit, as a host with an edit policy sends them to the runtime service."""

from __future__ import annotations

from dataclasses import replace
from types import MappingProxyType
from typing import Any

from pivot_engine.runtime import PivotRequestContext
from pivot_engine.runtime.mutation_authorization import MutationGrant

EVERY_EDIT = frozenset({"add", "remove", "update", "upsert", "aggregate", "history"})


def editing(context: PivotRequestContext) -> PivotRequestContext:
    """``context`` under a grant for every edit of its table, on every column and row."""
    grant = MutationGrant(
        table=context.table, subject="anonymous", row_constraints=MappingProxyType({}),
        allowed_columns=None, allowed_operations=EVERY_EDIT)
    return replace(context, mutation_grant=grant)


def editing_request(**request: Any) -> PivotRequestContext:
    """The context of a request from a browser, under a grant for every edit of its table."""
    return editing(PivotRequestContext.from_frontend(**request))
