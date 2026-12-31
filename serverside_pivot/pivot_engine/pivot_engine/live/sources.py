"""What a live view may expect from the database behind its table."""

from __future__ import annotations

from typing import Any, Callable, Optional, Tuple

from ..backends.capabilities import _is_motherduck_uri, detect_ibis_backend_name
from ..backends.table_identity import TableIdentity
from ..core import sqlite
from ..core.postgres import is_postgres
from ..streaming.record_reader import Comparing
from . import duckdb
from .audit import LATE_NOTICE, Audit
from .changes import TableLog
from .checks import Check, Token, TokenCheck
from .collation import TextOrders
from .consistency import consistency_gap
from .eligibility import Reason, SourceFacts
from .policy import LivePolicy
from .tokens import ApplicationToken, built_in_token

__all__ = ["look", "source_facts"]

# The customer pays for each read.
_BILLED = frozenset({"snowflake", "bigquery", "databricks"})
_NO_CHECKPOINT = Reason(
    "no_checkpoint", "No coordinated change position for this source",
    "Use a DuckDB table fed by push_stream_changes(), or a PostgreSQL table")


def _asking(token: Callable[[], Token]) -> Callable[[TableLog], Check]:
    return lambda log: TokenCheck(token(), log.checks)


def _what_stays_unseen(policy: LivePolicy, kind: str, *, audited: bool) -> str:
    """For whoever develops the application: when a change shows that nobody announced, in plain words."""
    soon, late = policy.refresh_interval, f"{policy.max_staleness:g} s"
    if audited:
        return (
            "Changes made with push_stream_changes(), or by editing the table, show at once. A write made with other "
            "SQL stays unseen until notify_changed() is called, or until a check of the table finds it: within about "
            f"{soon + LATE_NOTICE:g} s, or {late} if the table takes long to check. Once a check found one, the live "
            "views of the table are read again at an interval, until the application restarts.")
    if kind == "built_in":
        return (f"While somebody looks at a view, its database is asked every {soon:g} s whether something was "
                "committed. A change stays unseen until then, unless notify_changed() is called after it.")
    asked = "change_token is asked" if kind == "custom" else "the table is read"
    return (f"While somebody looks at a view, {asked} every {soon:g} s, and less often while nothing changes. A change "
            f"can stay unseen for up to {late}, unless notify_changed() is called after it.")


def look(relation: Any, table: TableIdentity, policy: LivePolicy, log: TableLog) -> None:
    """Ask the database of ``relation`` again for what it tells about ``table``, if it does."""
    backend = relation._find_backend(use_default=False)
    if policy.change_token is None and table.location is not None and is_postgres(backend):
        from .postgres import table_of

        table_of(log).known_now(backend)


def source_facts(
    relation: Any, table: TableIdentity, policy: LivePolicy, log: TableLog, *, several_processes: bool
) -> SourceFacts:
    """The facts of the database that ``relation``, which was resolved from a name of ``table``, comes from. ``log`` has
    the changes of the table.

    It reads metadata at most, never a row.
    """
    backend = relation._find_backend(use_default=False)
    name = "motherduck" if _is_motherduck_uri(None, backend) else detect_ibis_backend_name(backend)
    gaps: Tuple[Reason, ...] = (_NO_CHECKPOINT,)
    pending: Optional[Reason] = None
    streamed, sleeps, comparing = False, False, Comparing()
    stored = duckdb.stored_table(backend, table) if name == "duckdb" else None  # it is always read in one state
    notes = ["Reads and limits are counted in this server process. Every process has its own."]
    kind, check = "none", None
    if policy.change_token is not None:
        kind, check = "custom", _asking(lambda: ApplicationToken(policy))
    elif token := built_in_token(backend, table):
        kind, check = "built_in", _asking(token)
    if name == "duckdb":
        gaps = duckdb.exact_gaps(
            table.name, stored, written_elsewhere=log.written_elsewhere, has_a_token=check is not None,
            several_processes=several_processes)
        if stored is not None and check is None:
            kind, check = "built_in", Audit
    elif is_postgres(backend):
        from . import postgres  # with its driver, which is there only for such a database

        known = postgres.known_of(
            backend, table, log, has_a_token=check is not None, takes_the_last=policy.mode == "exact")
        gaps, pending, sleeps, comparing = known.facts.gaps, known.pending, known.sleeps, known.facts.comparing
        if check is None and postgres.is_plain(backend, table):
            kind, check, streamed = "built_in", postgres.StreamCheck, True
        if not gaps:
            notes.append(postgres.note_of(known.facts))
    billed = name in _BILLED
    one_thread = sqlite.one_thread(backend)
    if one_thread:
        notes.append("Only the thread that opened a SQLite database in memory can read it, so the view is read when "
                     "its viewer asks for it, and not in the background. Use a SQLite file.")
    return SourceFacts(
        name=name, exact_gaps=gaps,
        consistency_gap=None if stored is not None else consistency_gap(relation, backend, name),
        billed=billed, local=name in {"duckdb", "sqlite"}, one_thread=one_thread, change_token=kind,
        check=check, audited=check is Audit, streamed=streamed, pending=pending, sleeps=sleeps, comparing=comparing,
        texts=TextOrders(by_code_points=stored is not None and not stored.collated), notes=tuple(notes),
        # Without settings, a table that costs money is not read again by itself.
        unseen=_what_stays_unseen(policy, kind, audited=check is Audit) if policy.configured or not billed else "")
