"""The example with live crypto trades, without its feed: the table follows what the feed says, and the page opens."""

import importlib
import json
import sys
from decimal import Decimal
from pathlib import Path

import pytest

pytest.importorskip("streamlit", minversion="1.57")
pytest.importorskip("websockets.sync.client")

from streamlit.testing.v1 import AppTest  # noqa: E402
from websockets.exceptions import ConnectionClosedOK  # noqa: E402

_ROOT = Path(__file__).resolve().parents[1]
_EXAMPLE = _ROOT / "examples" / "live_binance"
if str(_ROOT / "serverside_pivot") not in sys.path:
    sys.path.insert(0, str(_ROOT / "serverside_pivot"))

import streamlit_serverside_pivot as host  # noqa: E402
from streamlit_serverside_pivot import app_runtime  # noqa: E402


@pytest.fixture
def example(monkeypatch):
    """The module that reads the feed. Its folder is there for this test only: other examples have an ``app`` too."""
    monkeypatch.syspath_prepend(str(_EXAMPLE))
    for name in ("app", "trades"):
        monkeypatch.delitem(sys.modules, name, raising=False)
    yield importlib.import_module("trades")
    for name in ("app", "trades"):
        sys.modules.pop(name, None)


def trade(number, price="2.5", quantity="4", coin="BTCUSDT", sold=False):
    return {"e": "trade", "s": coin, "t": number, "p": price, "q": quantity, "T": 1_700_000_000_000 + number, "m": sold}


class Feed:
    """A connection that says ``events`` and then ends. None is a pause."""

    def __init__(self, *events):
        self._events = iter(events)

    def __enter__(self):
        return self

    def __exit__(self, *error):
        return None

    def recv(self, timeout):
        try:
            event = next(self._events)
        except StopIteration:
            raise ConnectionClosedOK(None, None) from None
        if event is None:
            raise TimeoutError
        return json.dumps({"stream": "a", "data": event})


class Over(Exception):
    """Ends a program that would go on for ever."""


def test_the_table_has_the_last_trades_of_the_feed(example, monkeypatch):
    feeds = iter([
        Feed(trade(1), {"e": "other"}, trade(2, "0.1", "0.2", sold=True), None, None, trade(3, coin="ETHUSDT"), None),
        OSError("no network"), OSError("no network"),
        Feed(trade(4), None),
    ])
    waits, said = [], []

    def connect(url):
        said.append(status["text"])
        feed = next(feeds, None)
        if feed is None:
            raise Over
        if isinstance(feed, OSError):
            raise feed
        return feed

    monkeypatch.setattr(example, "connect", connect)
    monkeypatch.setattr(example, "KEEP", 3)
    monkeypatch.setattr(example.time, "sleep", waits.append)
    follow, started = example.follow, []
    monkeypatch.setattr(example, "follow", lambda *of: started.append(of))
    adapter, status = example.start()
    assert status["text"] == "Connecting to Binance."
    with pytest.raises(Over):
        follow(adapter, status)

    rows = adapter.controller.catalog.base_table("trades").order_by("id").execute().to_dict("records")
    assert [(row["symbol"], row["id"], row["side"], row["amount"]) for row in rows] == [
        ("BTCUSDT", 2, "Sell", Decimal("0.02")), ("ETHUSDT", 3, "Buy", 10), ("BTCUSDT", 4, "Buy", 10)]
    assert {row["minute"] for row in rows} == {"22:13"}
    assert waits == [2, 4, 8, 2] and said[2].endswith("no network. The next try is in 4 s.")


def test_the_page_shows_a_live_pivot_of_the_table(example, monkeypatch):
    monkeypatch.setattr(example, "follow", lambda adapter, status: None)
    monkeypatch.setattr(app_runtime, "_is_connected", lambda session: True)
    monkeypatch.setattr(app_runtime, "_start_sweeper", lambda: None)
    assert importlib.import_module("app").app is not None  # it makes the routes of the pivot
    mounted = {}
    monkeypatch.setattr(host, "_mount_workspace", lambda options: mounted.update(options["data"]))
    monkeypatch.setattr(host, "_registered_presenter", lambda context, key: None)
    page = AppTest.from_file(str(_EXAMPLE / "dashboard.py")).run(timeout=120)
    app_runtime._views.clear()
    app_runtime._grants.clear()
    assert not page.exception and page.caption[0].value == "Connecting to Binance."
    options = mounted["configuration"]
    assert options["table"] == "trades" and options["streamingConfig"] == {"enabled": True}
    values = [value["field"] for value in options["valConfigs"]]
    assert {*options["rowFields"], *options["availableFieldList"], *values} <= {*example.COLUMNS.names}
