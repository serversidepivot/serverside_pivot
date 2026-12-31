"""An adapter or an app that nobody holds any more is closed, whatever the thread that finds out is doing."""

from __future__ import annotations

import gc
import threading
import uuid
import weakref

import pytest

from pivot_engine import create_tanstack_adapter
from pivot_engine.lifecycle import close_all, close_dropped
from pivot_engine.runtime import dash_callbacks

from . import test_change_log as announced
from .live_support import until


class Owner:
    """Anything that a weak reference can point to."""


class Resource:
    """It is closed under a lock, like a live view, which leaves the changes that all views of a database share."""

    def __init__(self, lock=None, failure=None):
        self.lock, self.failure, self.closed_by = lock or threading.Lock(), failure, None

    def close(self):
        with self.lock:
            self.closed_by = threading.current_thread()
        if self.failure is not None:
            raise self.failure


def goes_on(owners: list, lock) -> bool:
    """Drop what is in ``owners`` in a thread that holds ``lock``, and tell whether that thread goes on."""

    def drop():
        with lock:
            owners.clear()
            gc.collect()

    thread = threading.Thread(target=drop, daemon=True)
    thread.start()
    thread.join(10)
    went_on = not thread.is_alive()
    if not went_on:  # let it go, so that nothing else stands still
        lock.release()
        thread.join(10)
    return went_on


def test_closing_does_not_need_the_thread_that_dropped_the_owner():
    owner, held = Owner(), Resource()
    weakref.finalize(owner, close_dropped, held)
    owners = [owner]
    del owner
    assert goes_on(owners, held.lock)
    until(lambda: held.closed_by is not None)


def test_what_is_left_when_the_process_ends_is_closed_at_once(monkeypatch):
    main = threading.Thread(target=lambda: None)
    main.start()
    main.join()
    monkeypatch.setattr(threading, "main_thread", lambda: main)
    held = Resource()
    close_dropped(held)
    assert held.closed_by is threading.current_thread()


def test_one_that_cannot_be_closed_does_not_keep_the_others_open():
    held = [Resource(), Resource(failure=ValueError("it is stuck")), Resource()]
    with pytest.raises(ValueError, match="it is stuck"):
        close_all(*held)
    assert all(resource.closed_by is not None for resource in held)


def test_a_dash_app_is_closed_like_that():
    app, held = Owner(), Resource()
    dash_callbacks._dash_registrations(app)["pivot"] = held
    owners = [app]
    del app
    assert goes_on(owners, held.lock)
    until(lambda: held.closed_by is not None)


@pytest.mark.parametrize("lock", ["of the changes", "of the checks"])
def test_the_other_adapter_of_a_database_goes_on_when_one_is_dropped(lock):
    """The sessions of a Streamlit application share a database, and each has an adapter that goes away with it."""
    address = f":memory:{uuid.uuid4().hex}"
    kept, session = (create_tanstack_adapter(address) for _ in range(2))
    kept.controller.load_data_from_arrow("trades", announced.TRADES)
    screens = [announced.Screen(adapter) for adapter in (kept, session)]
    session.capture_baseline("trades")
    log = kept.get_streaming_stack()["source_adapter"].log_of("trades")
    copies = "SELECT count(*) FROM duckdb_tables() WHERE table_name LIKE '\\_\\_pivot\\_snap%' ESCAPE '\\'"
    reader = kept.controller.con.con.cursor()
    assert (len(log._followers), reader.execute(copies).fetchone()) == (2, (1,))
    owners = [session, screens.pop()]
    del session
    assert goes_on(owners, log.changes.lock if lock == "of the changes" else log.checks._lock)
    until(lambda: (len(log._followers), reader.execute(copies).fetchone()) == (1, (0,)))
    announced.push(kept)
    until(lambda: screens[0].poll() == announced.sql(kept))
    kept.controller.close()
