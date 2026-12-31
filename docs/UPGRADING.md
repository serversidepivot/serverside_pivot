# Upgrading

What an application has to change when it moves to a newer version. A version that is not listed needs no change.

## To 0.5.0

**Files and queries.** A request names a table of the database, or a name that server code gave. Give a file, a system
view or a query a name before a request uses it:

```python
con = adapter.controller.con
adapter.load_data(con.sql("SELECT * FROM read_parquet('sales.parquet')"), "sales")
```

**Access rules.** A request asks for a table by the name that has the rule in the dataset policy. A view over a table is
a table of its own, with its own rule.

**Refused requests.** A field, a measure, a filter operator or a filter value that a table does not have or cannot
compute is refused, with the code `unsupported_query` and the reasons. The REST routes answer 422. Correct the request.

**Texts in exports.** A text that starts with `=`, `+`, `-` or `@` gets an apostrophe before it in a CSV, TSV or Excel
file. Numbers have none. A program that reads such a file takes the apostrophe away.

**Dash without a dataset policy.** A pivot that is registered with `dev_unauthenticated=True` answers for the table of
its component and for the tables in its registration. Name each of them, as in `tables=["sales", "books"]`; `"*"` is not
the name of a table.

**Edits from a browser.** Give the HTTP host an edit policy, a `RuntimeMutationAuthorizer`. Dash pages take no edits.
Server code edits through the adapter as before. To undo an edit, send `clientInstance` or give the user an id.

**Long answers.** One answer has at most 10,000 rows, and the grid asks for more by itself. Another client of `/pivot`
goes on with `next_cursor`. `/pivot/tanstack` has no second page: filter the request, or raise `PIVOT_ANSWER_MAX_ROWS`
on the server.

**The order of a column.** A column is sorted by its values. The order of tenors (1M, 3M, 2Y, 10Y) is for a text column
with the word tenor, maturity or term in its name: for `swap_tenor`, but not for `maturity_date` or `term_years`. Ask
for it on any other text column, for example `pillar`:

```python
sortOptions={"columnOptions": {"pillar": {"semanticType": "tenor"}}}
```

**Shares of a total.** `percent_of_grand_total`, `percent_of_col` and `percent_of_row` are shares of the whole view
under its filters, on every page. A total of 0 gives an empty cell. The rows are sorted by the share, and a filter on
the measure compares its value. A value that is infinite or not a number gives an empty cell too.

**Reports.** Each level of a report shows the groups that a pivot over the same records shows: a group without a name is
a row, and groups without a value come last. "Other" computes each measure over the records of the groups that it stands
for. A level without `sortBy` has the order of the table. A filter on a measure chooses the rows of the first level. The
conditions and `childrenByValue` compare a number, a flag or a date by its value. With the value fields on rows, sort
the levels of a report by their own fields (`"sortBy": "__field__"`).

**Live pivots on every database.** `streamingConfig={"enabled": True}` works with every database. [The live
guide](LIVE.md) has the modes, the settings and the limits. `adapter.explain_live()` says how a pivot is followed, and
why.

**Live pivots on Snowflake, BigQuery and Databricks.** They are read again after `adapter.notify_changed("sales")`. To
have them read at an interval, call `adapter.configure_live("sales")`: each read costs money there.

**Live pivots on PostgreSQL.** When the server and the table are set up for logical replication, an open pivot uses a
temporary replication slot. Call `adapter.configure_live("sales", mode="refresh")` to use none. An adapter that opened
its connection from a URI opens up to four more while live pivots are open, and one for each publication: allow for them
in `max_connections`.

**Live pivots on DuckDB.** Write a table with `adapter.push_stream_changes()`, or call `adapter.notify_changed("sales")`
right after another write. Without it, the live pivots of the table are read again at an interval from then on, and stop
with `mode="exact"`. A `change_token` also means that the table is read again. A `CHECKPOINT` right after a write can
meet a live read: use `FORCE CHECKPOINT`, or try again.

**Trees, reports with levels and large pivots in live.** A live tree, or a live report that defines levels, reads its
visible rows again after each change instead of receiving single changes, and Compare and Freeze are not offered there.
The same holds for a pivot that is too large for the memory of the server, for groups by a time or a list, for
unbalanced groups and for value fields on rows. Use a pivot with fewer fields, or filter it, to compare or freeze it.

**Live pivots on a connection that you opened.** End each transaction that you begin on it, or use autocommit.

**Pushes from a browser.** The live action `push_changes` is gone. Call `adapter.push_stream_changes()` in server code.

**Changes since the start.** A live pivot is compared with the moment it was opened until the viewer chooses something
else, so the Δ buttons, Changed only and PnL Explain show changes from the first moment. To open it without a baseline,
as before, use `diffConfig={"compareWithStart": False}`.

**Baselines.** `capture_baseline()` has no `time_travel_token`. Keep the earlier rows in a table, and pass its name as
`external_table`. A user deletes the baselines that they captured themselves, so give each user an id.

**Closing.** `adapter.controller.close()` also ends the live pivots and drops the baselines. Call it when nobody needs
them.

**Own clients of the live routes.** On a Dash server, send the id of the pivot component as `pivotId` when an
application has several pivots. Ask with the action `explain` instead of `capabilities`. Poll at least once in five
minutes, or subscribe again. When a read fails, a poll answers the last figures' age in `freshness` and goes on. When
the view cannot go on, `mode` is `unavailable` and `message` says why, and an event stream ends with an `ERROR` frame.
[Public API](PUBLIC_API.md#http) lists the codes.

**Internal names.** `build_streamed_export` is gone: ask for an export with `POST /pivot/export`, or with a request of
the kind `export` to `/v1/runtime`. The result of `push_stream_changes()` has `old_rows`, `new_rows` and `redefined`. A
controller of your own for `DatabaseMutationExecutor` needs `mutation_transaction(table_name)` and
`mutation_statement(table_name)`.
