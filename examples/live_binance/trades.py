"""Binance's public trades in a DuckDB table, which the live pivot follows."""
import json
import threading
import time
from collections import deque
from datetime import datetime, timezone
from decimal import Decimal

import pyarrow as pa
from pivot_engine import create_tanstack_adapter
from websockets.exceptions import WebSocketException
from websockets.sync.client import connect

COINS = ["btcusdt", "ethusdt", "solusdt", "bnbusdt", "xrpusdt"]
URL = "wss://data-stream.binance.vision/stream?streams=" + "/".join(f"{coin}@trade" for coin in COINS)
EVERY = 0.5  # seconds between two writes to the table
KEEP = 100_000  # trades in the table; the oldest ones are deleted
KEY = ["symbol", "id"]
COLUMNS = pa.schema([
    ("symbol", pa.string()), ("id", pa.int64()), ("side", pa.string()), ("minute", pa.string()),
    ("price", pa.decimal128(18, 8)), ("quantity", pa.decimal128(18, 8)), ("amount", pa.decimal128(28, 8)),
])


def row(trade):
    price, quantity = Decimal(trade["p"]), Decimal(trade["q"])
    at = datetime.fromtimestamp(trade["T"] / 1000, timezone.utc)
    side = "Sell" if trade["m"] else "Buy"  # "m": the buyer's order was already in the book, so the seller came to it
    return {"symbol": trade["s"], "id": trade["t"], "side": side, "minute": f"{at:%H:%M}",
            "price": price, "quantity": quantity, "amount": price * quantity}


def batches(feed):
    """The trades of each half second."""
    while True:
        until, rows = time.monotonic() + EVERY, []
        while (left := until - time.monotonic()) > 0:
            try:
                event = json.loads(feed.recv(timeout=left))["data"]
            except TimeoutError:
                break
            if event["e"] == "trade":
                rows.append(row(event))
        if rows:
            yield rows


def follow(adapter, status):
    """Write the trades to the table, and connect again whenever the connection ends."""
    kept, wait = deque(), 2
    while True:
        try:
            with connect(URL) as feed:
                status["text"], wait = "Connected to Binance.", 2
                for rows in batches(feed):
                    adapter.push_stream_changes("trades", rows, mode="upsert", key_fields=KEY)
                    kept.extend({name: each[name] for name in KEY} for each in rows)
                    old = [kept.popleft() for _ in range(len(kept) - KEEP)]
                    if old:
                        adapter.push_stream_changes("trades", old, mode="delete", key_fields=KEY)
        except (OSError, WebSocketException) as error:
            status["text"] = f"No connection to Binance: {error}. The next try is in {wait} s."
            time.sleep(wait)
            wait = min(2 * wait, 60)


def start():
    adapter, status = create_tanstack_adapter(":memory:binance"), {"text": "Connecting to Binance."}
    adapter.load_data(COLUMNS.empty_table(), "trades")
    threading.Thread(target=follow, args=(adapter, status), name="binance", daemon=True).start()
    return adapter, status
