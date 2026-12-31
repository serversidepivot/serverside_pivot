"""Small, dependency-free audit events for security-sensitive denials.

These records deliberately contain only normalized control metadata.  They
must never serialize HTTP requests, JWTs, claims, row images, or exception
messages because logs have a broader audience than the protected data path.
"""

from __future__ import annotations

import logging
import threading
from collections.abc import Mapping
from typing import Any, Optional


UNNAMED = "unnamed"
_LOGGER = logging.getLogger(__name__)
_MAX_AUDIT_VALUE_LENGTH = 128
_ADVISED = threading.Lock()  # taken by the one warning of this process


def _audit_value(value: Any, *, fallback: str) -> str:
    normalized = str(value or "").strip()
    if not normalized:
        return fallback
    normalized = "".join(character for character in normalized if character.isprintable())
    return normalized[:_MAX_AUDIT_VALUE_LENGTH] or fallback


def principal_subject(principal: Any) -> str:
    """Who a signed-in user is, the same everywhere: live views, baselines, exports, downloads, edit history, audit.

    ``principal`` is what the host's authentication returned, None if the host has none. Users whom nothing names are
    all ``UNNAMED``. That name shows nothing (:func:`is_owner`): what one of them has is known by its random id.
    """
    if principal is None:
        return "anonymous"
    for name in ("id", "user_id", "subject", "username", "sub", "email"):
        value = principal.get(name) if isinstance(principal, Mapping) else getattr(principal, name, None)
        subject = "" if value is None else str(value).strip()
        if subject:
            return subject
    if _ADVISED.acquire(blocking=False):
        _LOGGER.warning(
            "A signed-in user has no id. Give the object that your authentication returns an id (user_id, subject, "
            "username, sub and email are read too). Until then a user cannot delete a baseline, and cannot undo an "
            "edit from a client that sends no clientInstance.")
    return UNNAMED


def is_owner(principal: Any, subject: Optional[str]) -> bool:
    """Whether ``subject`` names this user and nobody else."""
    return subject is not None and subject != UNNAMED and principal_subject(principal) == subject


def log_authorization_denied(
    *,
    principal: Any,
    table: Any,
    operation: Any,
    reason: str = "policy_denied",
) -> None:
    """Emit a stable, non-sensitive authorization denial event."""
    _LOGGER.warning(
        "pivot_security_event event=authorization_denied subject=%s table=%s operation=%s reason=%s",
        _audit_value(principal_subject(principal), fallback="anonymous"),
        _audit_value(table, fallback="unknown"),
        _audit_value(operation, fallback="unknown"),
        _audit_value(reason, fallback="policy_denied"),
    )


__all__ = ["UNNAMED", "is_owner", "log_authorization_denied", "principal_subject"]
