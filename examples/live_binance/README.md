# Live crypto trades in a pivot

Every trade in five Binance markets goes into a DuckDB table, and an open pivot in Streamlit follows it. The feed is public: you need no account and no key.

```bash
python -m venv .venv
.venv/bin/python -m pip install -r requirements.txt      # Windows: .venv\Scripts\python.exe
.venv/bin/python -m streamlit run app.py
```

Run it in this folder. Open a market to see its buys and sells, or drag `minute` to the columns.

| File | What it does |
| :--- | :--- |
| `trades.py` | Reads the trades from the WebSocket and writes them with `push_stream_changes()` twice a second. When the connection ends, it opens another one. |
| `dashboard.py` | The page. `streamingConfig={"enabled": True}` makes the pivot live. |
| `app.py` | Starts Streamlit with the routes of the pivot. |

The table is in memory and keeps the last 100,000 trades (`KEEP`), so the totals are those of these trades. Change `COINS` to follow other markets.

If the line under the title says that there is no connection, your network or your country may have no access to Binance.

The [live guide](../../docs/LIVE.md) explains how a pivot follows a table, also in PostgreSQL and other databases. This example uses [Binance's public market data](https://github.com/binance/binance-spot-api-docs/blob/master/web-socket-streams.md). It is not made or endorsed by Binance.
