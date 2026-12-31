# Live pivots

A live pivot follows its table: when rows change in the database, the figures on the screen change too, without a reload. It works with every database that the pivot can read. While nobody looks at a live pivot, nothing is read for it.

- [Turn it on](#turn-it-on)
- [Choose how a table is followed](#choose-how-a-table-is-followed)
- [Ask how a pivot is followed](#ask-how-a-pivot-is-followed)
- [What the label says](#what-the-label-says)
- [Databases](#databases)
- [Exact mode on PostgreSQL](#exact-mode-on-postgresql)
- [Limits](#limits)

## Turn it on

Add `streamingConfig` to the component. This is a complete Dash application:

```python
import pandas as pd
from dash import Dash, html
from pivot_engine import create_tanstack_adapter, register_pivot_app
from serverside_pivot import DashTanstackPivot

adapter = create_tanstack_adapter(":memory:")
adapter.load_data(pd.DataFrame({
    "order_id": [1, 2, 3], "region": ["Europe", "Europe", "Americas"], "amount": [120.0, 80.0, 200.0],
}), "orders")

app = Dash(__name__)
app.layout = html.Div(DashTanstackPivot(
    id="pivot", table="orders", serverSide=True,
    rowFields=["region"], valConfigs=[{"field": "amount", "agg": "sum"}],
    streamingConfig={"enabled": True},
    style={"height": "700px"},
))

# Local development only: use runtime_dataset_authorizer in production
register_pivot_app(app, adapter_getter=lambda: adapter, pivot_id="pivot", dev_unauthenticated=True)

if __name__ == "__main__":
    app.run()
```

| Host | Setting |
| :--- | :--- |
| Dash, Streamlit | `streamingConfig={"enabled": True}` |
| React | `streamingConfig={{ enabled: true, transport: 'sse' }}`. If the API is on another address, add `subscriptionEndpoint` and `streamEndpoint`. |

Then change the data:

- **PostgreSQL, SQLite and other databases.** Your programs write as they always do. The pivot finds the changes.
- **DuckDB.** Send the changed rows through the adapter. They are written to the table, and the open pivots show them at once:

```python
adapter.push_stream_changes("orders", [{"order_id": 4, "region": "Europe", "amount": 50.0}], key_fields=["order_id"])
```

`mode` says what to do with the rows: `"upsert"` (the default: change the rows that exist and add the others), `"insert"`, `"update"`, `"delete"`, or `"replace"` for a whole new table.

If you write to a DuckDB table with your own SQL, tell the pivots right after it:

```python
adapter.controller.con.raw_sql("UPDATE orders SET amount = 90 WHERE order_id = 2")
adapter.notify_changed("orders")
```

`notify_changed()` works with every database. Call it after a nightly load, for example, and the open pivots are read again at once.

[examples/live_binance](../examples/live_binance) is a small complete application: public crypto trades, a DuckDB table and a live pivot in Streamlit.

## Choose how a table is followed

You need no setting to start. To choose, call `configure_live()` once per table, before or while its pivots are open:

```python
adapter.configure_live("orders", mode="auto", refresh_interval=5, max_staleness=60)
```

| `mode` | What happens | Choose it when |
| :--- | :--- | :--- |
| `"auto"` (default) | Each pivot gets the best way that its table and its measures allow. | Almost always |
| `"exact"` | Every committed change is applied to the totals. A pivot that cannot be followed this way is refused, with the reason. | A figure that is a few seconds old would be wrong for you |
| `"refresh"` | The pivot is read again at an interval, and only the differences are sent. | You want no replication slot on PostgreSQL, or a fixed and small load |

| Setting | Default | What it does |
| :--- | :--- | :--- |
| `refresh_interval` | `5` | Seconds between two looks at a table that changes |
| `max_staleness` | `60` | The longest time, in seconds, between two looks at a table that does not change. An older figure is shown as late. |
| `change_token` | none | A function that returns a value which is different after every change, for example the time of the last load. The pivot is read again only when the value is different. |
| `max_concurrent_reads` | `2`, or `1` on DuckDB and SQLite | How many live reads of the database run at the same time |
| `max_reads_per_minute` | `60`, or no limit on DuckDB and SQLite | How many live reads run in one minute. An interval shorter than one second raises it. |

The two limits hold for each server process. People who look at the same pivot with the same rights share its reads.

```python
from pathlib import Path

# The program that loads the table writes the time of each load into this file
adapter.configure_live("sales", refresh_interval=10, change_token=lambda: Path("last_load.txt").read_text())
```

**Snowflake, BigQuery and Databricks** charge for reads. Their live pivots are read again when you call `notify_changed()`, and at an interval only after you called `configure_live()` for the table.

## Ask how a pivot is followed

`explain_live()` takes the table and the fields of the pivot. It reads no rows.

```python
answer = adapter.explain_live("orders", {
    "rowFields": ["region"],
    "valConfigs": [{"field": "amount", "agg": "sum"}, {"field": "amount", "agg": "median"}],
})
print(answer["mode"])             # exact_incremental
print(answer["measures"])         # amount_sum: in_memory, amount_median: read_again
print(answer["to_become_exact"])  # ['Remove the MEDIAN measure']
```

Read `mode` first:

| `mode` | Meaning |
| :--- | :--- |
| `exact_incremental` | Every committed change is applied to the totals. |
| `consistent_refresh` | The whole pivot is read again in one statement, and the differences are sent. |
| `visible_reload` | The server does not hold this pivot in memory. The page reads its visible rows again after a change. |
| `unavailable` | You asked for `mode="exact"`, and it is not possible. |

- `reasons` says why it is not a better one. Each reason has a `code` and a sentence in `detail`.
- `measures` says how each measure is kept. `in_memory`: sums, counts, averages, weighted averages, minimums, maximums and formulas over them. `read_again`: a measure that needs all the rows, such as a median, a percentile or a distinct count. The database computes it in the background, and it is dimmed until it is up to date.
- `to_become_exact` lists what to do so that every figure follows each change: a measure to remove, a statement to run, a setting to change.
- `data_age_ms`, `current_interval_ms` and `administrator` (viewers, reads in the last minute, last error) help you to watch it.

Call it in server code: the answer is for you. A viewer's page can ask for a shorter one.

## What the label says

The label in the live bar gives the age of the figures:

| Label | Meaning |
| :--- | :--- |
| **Live** | Each committed change is shown as it comes. |
| **Updated 4 s ago** | The figures are those that the table had 4 seconds ago. |
| **Late by 2 min** | The figures are older than `max_staleness`, by 2 minutes. The database is slow or cannot be reached. The next reads go on by themselves. |
| **Rebuilding** | The figures are being read as a whole. |
| **Offline**, updated 9 s ago | The page has lost its server. It connects again by itself. |
| **Stopped**, updated 2 min ago | The pivot cannot go on. It keeps its last figures, and a line under the bar says why. |
| **Live off** | This pivot cannot be followed, and a line under the bar says why. The table works as usual. |

On DuckDB the label becomes **Live** at the first `push_stream_changes()`. Until then it gives the age of the last look.

## Databases

| Database | Status | How it is followed |
| :--- | :--- | :--- |
| DuckDB | Tested | Exact, for tables that are written with `push_stream_changes()`. Views, files and queries are read again at an interval. |
| SQLite | Tested | Read again when the file has changed. A database in memory is read when a page asks. |
| PostgreSQL | Tested, on version 15 | Exact after [a short setup](#exact-mode-on-postgresql). Without it, read again when the table has changed. |
| Others, such as MySQL, SQL Server, ClickHouse and Trino | Served by the same path | Read again at an interval, or when your `change_token` or `notify_changed()` says so |
| Snowflake, BigQuery, Databricks | Served by the same path | Read again when you say so, because each read costs money |

**One state of the table.** A pivot is read in one statement. On SQL Server, turn on `READ_COMMITTED_SNAPSHOT`, and on MySQL, use InnoDB tables, so that this statement sees one committed state of the table. Otherwise a change during the read can be in one total and not yet in another. `consistency` in the answer of `explain_live()` says which one you have: `single_statement` or `not_guaranteed`.

## What changes are measured from

A live pivot remembers the figures that it had when it was opened. **Start 09:05** in the bar is that moment, on every database. The Δ, %Δ and Split buttons, **Changed only** and PnL Explain, with its main drivers, all show the change since then.

- Other fields or filters make another pivot, which has a start of its own. A lost connection does not move the start.
- To keep one moment while you change the fields, press **Baseline**. To compare with nothing, choose **No baseline**.
- The server works out the differences only while somebody looks at them.
- The server has room for the starts of many pivots, about half a million figures in all. When it is full, the next pivots open without a start. **Baseline** still works.
- `diffConfig={"compareWithStart": False}` opens a pivot without a baseline.

## Exact mode on PostgreSQL

The pivot then receives the changes of the table from the database itself, through logical replication. Your programs do not change. You need PostgreSQL 13 or newer and an adapter that opened the connection from a URI.

An administrator does this once:

```sql
-- 1. Keep the changes in the log. This needs a restart of the server.
ALTER SYSTEM SET wal_level = 'logical';

-- 2. Let the user of the adapter follow them.
ALTER ROLE pivot_reader REPLICATION;

-- 3. For each table: log the whole old row, and publish the table.
ALTER TABLE trades REPLICA IDENTITY FULL;
CREATE PUBLICATION pivot_live FOR TABLE trades;
```

On a hosted database, the first two steps are settings of the provider. The user of the adapter needs the right to read the table, and no right to write.

`explain_live()` lists the statements that are still missing in `to_become_exact`.

**What it uses.** While somebody looks at such a pivot, each server process holds one replication slot and one WAL sender for each publication. Both are free again when nobody looks. The slot is temporary, so it does not stay behind if the server process ends.

**What it leaves.** With `mode="auto"`, the pivot takes them only if two slots and two WAL senders stay free for your other programs. If not, it is read again at an interval, with the reason `no_spare_slot`; raise `max_replication_slots` and `max_wal_senders` to change that. With `mode="exact"` it takes the last ones too. With `mode="refresh"` it takes none.

**When it is read again instead.** A partitioned table, a table with row security, a view, a read replica, and a publication with a row filter, with a column list or without one of `insert`, `update`, `delete` and `truncate`.

## Limits

- **Your own SQL on a DuckDB table** is found after about the refresh interval plus one second if you do not call `notify_changed()`. The pivots of that table are then read again at an interval, until you restart the server or give `configure_live()` other settings. With `mode="exact"` they stop.
- **A changed table or publication on PostgreSQL** is noticed after about 5 seconds.
- **With `mode="exact"`, a pivot that stopped** because its table or publication no longer allows it does not start again by itself. Correct the cause, then open the pivot again. A lost connection to the database is different: the pivot comes back by itself.
- **Trees and reports with levels.** A live tree, or a live report that defines levels, reads its visible rows again after each change instead of receiving single changes, and Compare and Freeze are not offered there.
- **Large pivots.** A pivot of more than about 16 MB in memory reads its visible rows again too, also without Compare and Freeze. Filter it or use fewer fields to have it held in memory.
- **The Freeze and Baseline buttons need DuckDB.** Both keep a copy of the table, which the server makes only in DuckDB. On PostgreSQL, SQLite and other databases the two buttons are disabled, and changes are still measured from the start. Server code can offer another baseline from a table of its own there, with `capture_baseline(..., external_table=...)`.
- **Connections on PostgreSQL.** While live pivots are open, an adapter opens up to four connections beside its own, and one for each publication that it follows.
- **A connection that you opened yourself.** End each transaction that you begin on it, or use autocommit.
- **A page that is not heard of for five minutes** is no longer followed. It opens its live pivot again when it comes back.
- **Access rules** of the table hold for its live pivots too: each viewer gets only the rows that they may see.
