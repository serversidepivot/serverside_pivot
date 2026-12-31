"""Client mode and server mode answer the same Protocol v1 request identically (M3 gate).

The client path is the real TypeScript code: ``ClientSqlPlanner.compile`` then
``runClientCore`` (``src/lib/runtime/core/clientCoreRuntime.ts``), whose
DuckDB connection is this process's DuckDB (the engine DuckDB-Wasm embeds).
The server path is ``PivotRuntimeService``.  For the
same state over the same data both must return the same visible rows, in the
same order, with the same values and the same grand total.
"""

from __future__ import annotations

import asyncio
import base64
import csv
import io
import itertools
import json
import pathlib
import random
import shutil
import subprocess
from types import SimpleNamespace

import duckdb
import pyarrow as pa
import pytest
from hypothesis import HealthCheck, event, given, settings
from hypothesis import strategies as st

from pivot_engine.core.identity import CanonicalPathCodec
from pivot_engine.runtime import PivotRuntimeService
from pivot_engine.runtime.models import PivotRequestContext, PivotViewState
from pivot_engine.tanstack_adapter import create_tanstack_adapter

from .test_core_semantics import examples
from ..oracle.equivalence import equivalent as _same
from ..test_report_rows import (
    ALL, CLAUSES, COUNTS, DEFINITIONS, GROUPS, MEASURES, Report, Row, Walk, condition_of, definition, grid_id,
    names_of, path_of, plain, records, used,
)

ROOT = pathlib.Path(__file__).resolve().parents[2]
FRONTEND = ROOT / "serverside_pivot"
ESBUILD = FRONTEND / "node_modules" / ".bin" / ("esbuild.cmd" if shutil.which("cmd") else "esbuild")
TABLE = "client_t"

MEMBER = st.sampled_from(["A", "B", "a", "", "x|y"])
RECORD = st.fixed_dictionaries({
    "r": st.one_of(st.none(), MEMBER), "c": st.one_of(st.none(), MEMBER), "k": st.sampled_from(["K1", "K2", "k1"]),
    "v": st.one_of(st.none(), st.integers(-50, 50).map(float)), "n": st.one_of(st.none(), st.integers(-9, 9)),
})
AGGS = ["sum", "count", "avg", "min", "max", "count_distinct", "median"]
SHARES = ["percent_of_grand_total", "percent_of_total", "percent_of_col", "percent_of_row"]


@st.composite
def states(draw):
    rows = draw(st.sampled_from([["r"], ["r", "c"], ["c", "r"]]))
    cols = draw(st.sampled_from([[], [], ["k"]]))
    aggs = draw(st.lists(st.sampled_from(AGGS), min_size=1, max_size=3, unique=True))
    vals = [{"field": draw(st.sampled_from(["v", "n"])), "agg": a,
             "windowFn": draw(st.sampled_from([None, None, *SHARES]))} for a in aggs]
    vals = list({(v["field"], v["agg"]): v for v in vals}.values())
    sorting = []
    if draw(st.booleans()):
        sorting.append({"id": draw(st.sampled_from(rows)), "desc": draw(st.booleans())})
    if not cols and draw(st.booleans()):
        sorting.append({"id": f"{vals[0]['field']}_{vals[0]['agg']}", "desc": draw(st.booleans())})
    filters = {}
    if draw(st.booleans()):
        filters["n"] = {"operator": "AND", "conditions": [{"type": draw(st.sampled_from(["gt", "lte", "ne"])),
                                                            "value": draw(st.integers(-5, 5))}]}
    if draw(st.booleans()):
        filters["r"] = {"operator": "OR", "conditions": [{"type": "in", "value": draw(st.lists(MEMBER, min_size=1, max_size=2))}]}
    expanded = draw(st.one_of(st.just(True), st.just({}), st.sampled_from([{"A": True}, {"B": True}, {"": True}])))
    return {"rowFields": rows, "colFields": cols, "valConfigs": vals, "sorting": sorting, "filters": filters,
            "expanded": expanded}


@pytest.fixture(scope="module")
def client(tmp_path_factory):
    node = shutil.which("node")
    if node is None or not ESBUILD.exists():
        pytest.skip("node / esbuild unavailable")
    tmp = tmp_path_factory.mktemp("client_core")
    entry = tmp / "entry.ts"
    src = (FRONTEND / "src" / "lib" / "runtime").as_posix()
    entry.write_text(f'export {{ ClientSqlPlanner }} from "{src}/client/clientSqlPlanner";\n'
                     f'export {{ runClientCore, EmitterUnsupported }} from "{src}/core/clientCoreRuntime";\n')
    out = tmp / "client.mjs"
    subprocess.run([str(ESBUILD), str(entry), "--bundle", "--format=esm", "--platform=node", f"--outfile={out}"],
                   check=True, capture_output=True)
    proc = subprocess.Popen([node, str(pathlib.Path(__file__).with_name("client_core_runner.mjs")), str(out)],
                            stdin=subprocess.PIPE, stdout=subprocess.PIPE, text=True, encoding="utf-8")

    def run(state, table: pa.Table):
        con = duckdb.connect()
        con.register(TABLE, table)
        request = {"kind": "data", "state": state, "payload": {"start": 0, "end": 1000, "include_grand_total": True,
                                                                "includeGrandTotal": True}}
        proc.stdin.write(json.dumps({"request": request, "table": TABLE}) + "\n")
        proc.stdin.flush()
        while True:
            msg = json.loads(proc.stdout.readline())
            if "sql" not in msg:
                return msg
            try:
                rows = con.execute(msg["sql"]).fetch_arrow_table().to_pylist()
                rows = [{k: {"__testBigInt": str(v)} if type(v) is int and abs(v) > 2**53 - 1 else v
                         for k, v in row.items()} for row in rows]
                reply = {"rows": rows}
            except duckdb.Error as exc:
                reply = {"error": str(exc)}
            proc.stdin.write(json.dumps(reply, default=str) + "\n")
            proc.stdin.flush()

    yield run
    proc.stdin.close()
    proc.wait(timeout=10)


def test_unsafe_wasm_integer_cannot_fall_back_to_lossy_memory(client):
    table = pa.table({"r": ["A"], "n": pa.array([2**53 + 1], pa.int64())})
    reply = client({"rowFields": ["r"], "valConfigs": [{"field": "n", "agg": "sum"}]}, table)
    assert "integer result beyond 2^53" in reply["unsupported"]
    assert reply["fallbackAllowed"] is False


def _table(records):
    return pa.table({
        "r": pa.array([x["r"] for x in records], pa.string()), "c": pa.array([x["c"] for x in records], pa.string()),
        "k": pa.array([x["k"] for x in records], pa.string()), "v": pa.array([x["v"] for x in records], pa.float64()),
        "n": pa.array([x["n"] for x in records], pa.int64()),
    })


def _server(state, table: pa.Table):
    adapter = create_tanstack_adapter(backend_uri=":memory:")
    adapter.controller.load_data_from_arrow(TABLE, table)
    service = PivotRuntimeService(adapter_getter=lambda: adapter)
    view = PivotViewState(row_fields=state["rowFields"], col_fields=state["colFields"], val_configs=state["valConfigs"],
                          filters=state["filters"], sorting=state["sorting"], expanded=state["expanded"],
                          show_row_totals=state.get("showRowTotals", False))
    ctx = PivotRequestContext(table=TABLE, trigger_prop="pivot.viewport", start_row=0, end_row=1000,
                              viewport_active=True, needs_col_schema=True, include_grand_total=True)
    return asyncio.run(service.process_async(view, ctx))


def _split(rows):
    body = [r for r in rows if not str(r.get("_path", "")).startswith("__") and not r.get("_isTotal")]
    gt = next((r for r in rows if r.get("_path") == "__grand_total__"), None)
    return body, gt


@settings(max_examples=examples(60), deadline=None, suppress_health_check=[HealthCheck.too_slow])
@given(records=st.lists(RECORD, max_size=14), state=states())
def test_client_mode_equals_server_mode(client, records, state):
    table = _table(records)
    reply = client(state, table)
    assert "error" not in reply, reply.get("error")
    if "unsupported" in reply:  # a declared, exact fallback to the legacy client path
        event(f"unsupported: {reply['unsupported']}")
        return
    server = _server(state, table)
    s_body, s_gt = _split(server.data or [])
    c_body, c_gt = reply["result"]["rows"], reply["result"]["grandTotalRow"]
    assert [(r["_path"], r["depth"]) for r in c_body] == [(r["_path"], r["depth"]) for r in s_body]
    keys = [k for k in (s_body[0] if s_body else (s_gt or {})) if not k.startswith("_") and k not in ("depth", "uuid")
            and k not in state["rowFields"]]
    for c_row, s_row in zip(c_body, s_body, strict=True):
        bad = {k: (c_row.get(k), s_row.get(k)) for k in keys if not _same(c_row.get(k), s_row.get(k))}
        assert not bad, f"{s_row['_path']}: (client, server) {bad}"
    assert (c_gt is None) == (s_gt is None)
    if s_gt:
        bad = {k: (c_gt.get(k), s_gt.get(k)) for k in keys if not _same(c_gt.get(k), s_gt.get(k))}
        assert not bad, f"grand total: (client, server) {bad}"


def test_client_core_maps_the_common_request_without_fallback(client):
    """The everyday shapes (grouping, pivot, filters, sorts, expansion) are served by the core, not legacy JS."""
    table = _table([{"r": "A", "c": "x", "k": "K1", "v": 1.0, "n": 1}, {"r": None, "c": "y", "k": "K2", "v": 2.0, "n": 2}])
    for state in [
        {"rowFields": ["r", "c"], "colFields": [], "valConfigs": [{"field": "v", "agg": "sum"}], "sorting": [],
         "filters": {}, "expanded": True},
        {"rowFields": ["r"], "colFields": ["k"], "valConfigs": [{"field": "v", "agg": "avg"}], "sorting": [{"id": "r", "desc": True}],
         "filters": {"n": {"operator": "AND", "conditions": [{"type": "gt", "value": 0}]}}, "expanded": {}},
        {"rowFields": ["r", "c"], "colFields": [], "valConfigs": [{"field": "v", "agg": "sum"}],
         "sorting": [{"id": "v_sum", "desc": True}], "filters": {}, "expanded": {"A": True}},
    ]:
        reply = client(state, table)
        assert "result" in reply, reply


def test_only_a_number_is_shown_as_a_share(client):  # REQ-AGG-011
    table = _table([{"r": r, "c": c, "k": "K1", "v": v, "n": 1} for r, c, v in (("A", "x", 1.0), ("B", "y", 4.0))])
    state = {"rowFields": ["r"], "colFields": [], "sorting": [], "filters": {}, "expanded": {}, "valConfigs": [
        {"field": "c", "agg": "max", "alias": "text", "windowFn": "percent_of_row"},
        {"field": "v", "agg": "array_agg", "alias": "list", "windowFn": "percent_of_col"},
        {"field": "v", "agg": "max", "alias": "number", "windowFn": "Percent_Of_Grand_Total"}]}
    for rows in client(state, table)["result"]["rows"], _split(_server(state, table).data)[0]:
        assert [(row["text"], row["list"], row["number"]) for row in rows] == [("x", [1.0], 0.25), ("y", [4.0], 1.0)]


def test_client_core_keys_are_canonical(client):
    """Rows carry the canonical typed identity (REQ-ID-001) next to the display path."""
    table = _table([{"r": None, "c": "1", "k": "K1", "v": 1.0, "n": 3}, {"r": "", "c": "1", "k": "K1", "v": 1.0, "n": 3}])
    reply = client({"rowFields": ["r", "n"], "colFields": [], "valConfigs": [{"field": "v", "agg": "sum"}],
                    "sorting": [], "filters": {}, "expanded": True}, table)
    from pivot_engine.core.identity import CanonicalPathCodec

    keys = [(CanonicalPathCodec.decode(r["_rowKey"]), r["_path"]) for r in reply["result"]["rows"]]
    assert keys == [(("",), ""), (("", 3), "|||3"), ((None,), ""), ((None, 3), "|||3")]


def test_client_core_temporal_keys_and_paths_match_the_server(client):
    """Fractional seconds and zone offsets get the server's text in keys, paths and expansion."""
    import datetime as dt

    utc = dt.timezone.utc
    table = pa.table({
        "z": pa.array([dt.datetime(2024, 7, 1, 10, 0, 0, 500000, tzinfo=utc), dt.datetime(2024, 1, 1, tzinfo=utc),
                       dt.datetime(2024, 1, 1, tzinfo=utc)], pa.timestamp("us", tz="UTC")),
        "t": pa.array([dt.datetime(2024, 1, 1, 10, 0, 0, 500000), dt.datetime(2024, 1, 1, 10), None], pa.timestamp("us")),
        "v": pa.array([1.0, 2.0, 4.0]),
    })

    def compare(expanded):
        state = {"rowFields": ["z", "t"], "colFields": [], "valConfigs": [{"field": "v", "agg": "sum"}],
                 "sorting": [], "filters": {}, "expanded": expanded}
        reply = client(state, table)
        assert "result" in reply, reply
        server, _ = _split(_server(state, table).data or [])
        # _id differs for NULL members ('null' on the client, '' on the server), independently of time.
        pick = lambda rows: [(r["_rowKey"], r["_path"], r["_id"] if r["_path"].split("|||")[-1] else None, r["depth"])  # noqa: E731
                             for r in rows]
        assert pick(reply["result"]["rows"]) == pick(server)
        return server

    full = compare(True)
    assert any(".500000" in row["_rowKey"] for row in full)
    opened = next(row["_path"] for row in full if row["depth"] == 0 and ".5" in row["_path"])
    assert len(compare({opened: True})) == 3  # two groups, one opened with a single child


# --------------------------------------------------------------------------- the real transport


@pytest.fixture(scope="module")
def transport(tmp_path_factory):
    node = shutil.which("node")
    if node is None or not ESBUILD.exists():
        pytest.skip("node / esbuild unavailable")
    tmp = tmp_path_factory.mktemp("client_transport")
    out = tmp / "transport.mjs"
    src = FRONTEND / "src" / "lib" / "runtime" / "client" / "clientPivotTransport.ts"
    subprocess.run([str(ESBUILD), str(src), "--bundle", "--format=esm", "--platform=node", f"--outfile={out}"],
                   check=True, capture_output=True)
    proc = subprocess.Popen([node, str(pathlib.Path(__file__).with_name("client_transport_runner.mjs")), str(out)],
                            stdin=subprocess.PIPE, stdout=subprocess.PIPE, text=True, encoding="utf-8")
    files = tmp / "files"
    files.mkdir()

    def run(rows, request, config=None):
        con = duckdb.connect()
        con.execute(f"SET file_search_path = '{files.as_posix()}'")
        proc.stdin.write(json.dumps({"rows": rows, "request": request, "config": config or {}}) + "\n")
        proc.stdin.flush()
        while True:
            msg = json.loads(proc.stdout.readline())
            if "file" in msg:
                (files / msg["file"]).write_text(msg["text"], encoding="utf-8")
                reply = {"ok": True}
            elif "sql" in msg:
                try:
                    reply = {"rows": con.execute(msg["sql"]).fetch_arrow_table().to_pylist()}
                except duckdb.Error as exc:
                    reply = {"error": str(exc)}
            else:
                return msg
            proc.stdin.write(json.dumps(reply, default=str) + "\n")
            proc.stdin.flush()

    yield run
    proc.stdin.close()
    proc.wait(timeout=10)


def test_client_transport_serves_data_from_the_core(transport):
    rows = [{"r": "A", "c": "x", "v": 1.5}, {"r": "A", "c": "y", "v": 2.5}, {"r": None, "c": "x", "v": 4.0},
            {"r": "a", "c": "x", "v": 8.0}]
    request = {"kind": "data", "state": {"rowFields": ["r"], "colFields": [], "valConfigs": [{"field": "v", "agg": "sum"}],
                                         "expanded": True},
               "payload": {"start": 0, "end": 50, "include_grand_total": True}}
    reply = transport(rows, request)
    assert "response" in reply, reply.get("error")
    assert reply["telemetry"]["coreServed"] is True, reply["telemetry"]
    assert reply["telemetry"]["activeEngine"] == "duckdb-wasm"
    data = [r for r in reply["response"]["payload"]["data"] if r.get("_path") != "__color_scale_stats__"]
    body = [(r["_path"], r["v_sum"]) for r in data if not r.get("_isTotal")]
    assert body == [("A", 4.0), ("a", 8.0), ("", 4.0)]  # binary order, NULL last, case variants distinct
    gt = next(r for r in data if r.get("_path") == "__grand_total__")
    assert gt["v_sum"] == 16.0


def test_client_core_preserves_typed_time_members_and_slice_filters(transport):
    rows = [{"cob": "2026-12-02", "amount": 3}, {"cob": "2026-12-03", "amount": 8}]
    request = {
        "kind": "data",
        "state": {"rowFields": ["cob"], "valConfigs": [{"field": "amount", "agg": "sum", "alias": "net"}],
                  "filters": {"__pivot_query_filter_0": {"conditions": [{"field": "cob", "type": "eq", "value": "2026-12-02"}]}}},
        "payload": {"start": 0, "end": 20, "intent": "analysis"},
    }
    reply = transport(rows, request)
    assert reply["telemetry"]["coreServed"] is True, reply.get("telemetry")
    data, _ = _split(reply["response"]["payload"]["data"])
    assert [(row["cob"], row["net"]) for row in data] == [("2026-12-02", 3)]
    from pivot_engine.core.identity import CanonicalPathCodec
    from datetime import date

    assert CanonicalPathCodec.decode(data[0]["_rowKey"]) == (date(2026, 12, 2),)


def test_client_core_returns_source_rows_only_for_single_record_leaves(transport):
    rows = [{"r": "A", "v": 1, "note": "first"}, {"r": "A", "v": 2, "note": "second"},
            {"r": "B", "v": 3, "note": "single"}, {"r": "B", "v": 9, "note": "filtered"}]
    request = {
        "kind": "data",
        "state": {"rowFields": ["r"], "valConfigs": [{"field": "v", "agg": "sum"}],
                  "filters": {"v": {"type": "lt", "value": 8}}},
        "payload": {"start": 0, "end": 10, "includeSourceRows": True},
    }
    reply = transport(rows, request)
    assert reply["telemetry"]["coreServed"] is True
    body, _ = _split(reply["response"]["payload"]["data"])
    assert [(row["r"], row.get("_sourceRow")) for row in body] == [("A", None), ("B", rows[2])]


def test_client_core_reuses_tree_across_row_and_column_windows(transport):
    rows = [{"r": "a", "c": "x", "v": 2}, {"r": "b", "c": "y", "v": 8}]
    base = {"rowFields": ["r"], "colFields": ["c"], "valConfigs": [{"field": "v", "agg": "sum"}]}

    def step(row, col, changes=None, **kwargs):
        return dict(kwargs, request={
            "kind": "data", "state": {**base, **(changes or {})},
            "payload": {"start": row, "end": row, "col_start": col, "col_end": col},
        })

    reply = transport(rows, [
        step(0, 0), step(1, 1), step(0, 0, {"sorting": [{"id": "r", "desc": True}]}),
        step(0, 0, rows=[{"r": "new", "c": "x", "v": 21}]),
    ])
    assert "results" in reply, reply
    first, second, reordered, replaced = reply["results"]
    assert [entry["response"]["data"][0]["_path"] for entry in reply["results"]] == ["a", "b", "b", "new"]
    assert first["response"]["data"][0]["x_v_sum"] == 2
    assert second["response"]["data"][0]["y_v_sum"] == 8
    assert replaced["response"]["data"][0]["x_v_sum"] == 21
    assert first["statements"] > 0 and second["statements"] == 0
    assert reordered["statements"] > 0 and replaced["statements"] > 0


def test_client_core_opens_typed_member_and_collapses_an_individual_group(transport):
    rows = [{"r": None, "c": "x", "v": 2}, {"r": "", "c": "y", "v": 5}, {"r": "A", "c": "z", "v": 8}]

    def step(expanded):
        return {"request": {"kind": "data", "state": {
            "rowFields": ["r", "c"], "valConfigs": [{"field": "v", "agg": "sum"}], "expanded": expanded,
        }, "payload": {"start": 0, "end": 9, "include_grand_total": True}}}

    results = transport(rows, [step({"@pivot-path:%5Bnull%5D": True}),
                              step({"__ALL__": True, "@pivot-path:%5Bnull%5D": False})])["results"]
    assert results[0]["statements"] and results[1]["statements"]
    opened, closed = [result["response"]["data"] for result in results]
    assert [row["c"] for row in opened if row["depth"] == 1] == ["x"]
    assert [row["c"] for row in closed if row["depth"] == 1] == ["y", "z"]
    assert next(row["v_sum"] for row in closed if row.get("_isTotal")) == 15


@pytest.mark.parametrize("format", ["csv", "xlsx"])
def test_client_export_calculates_parent_shares_before_slicing(transport, format):
    rows = [
        {"r": "A", "c": "x", "v": 2, "scope": "keep"},
        {"r": "A", "c": "y", "v": 6, "scope": "keep"},
        {"r": "A", "c": "w", "v": 100, "scope": "drop"},
        {"r": "B", "c": "z", "v": 8, "scope": "keep"},
        {"r": "Z", "c": "z", "v": 0, "scope": "keep"},
    ]
    measure = {"field": "v", "agg": "sum", "id": "share"}
    if format == "xlsx":
        measure["show_as"] = "PERCENT_OF_PARENT"
    else:
        measure["windowFn"] = "percent_of_parent"
    request = {
        "kind": "export",
        "state": {
            "rowFields": ["r", "c"],
            "valConfigs": [measure],
            "expanded": {"__ALL__": True, "A": False},
            "filters": {"scope": {"operator": "AND", "conditions": [{"type": "equals", "value": "keep"}]}},
        },
        "payload": {
            "format": format, "allRows": True, "colIds": ["hierarchy", "share"],
            "start": 1, "end": 1, "styleOptions": {"headerLabels": {"hierarchy": "Group", "share": "Share"}},
        },
    }
    if format == "xlsx":
        request["payload"]["action"] = "start"
    reply = transport(rows, request)
    response = reply.get("response")
    assert response and response["status"] == ("ok" if format == "csv" else "export_job"), reply
    assert reply["telemetry"].get("coreServed") is True
    if format == "csv":
        parsed = list(csv.reader(io.StringIO(response["content"])))
        assert parsed == [["Group", "Share"], ["A", "0.5"], ["  x", "0.25"], ["  y", "0.75"],
                          ["B", "0.5"], ["  z", "1"], ["Z", "0"], ["  z", ""], ["Grand Total", ""]]
        request["state"]["expanded"] = {"A": True}
        request["payload"].update(allRows=False, partId="first-child", rowStart=1, rowEnd=2)
        part = transport(rows, request)["response"]
        assert part["status"] == "ok"
        assert part["content"] == "Group,Share\n  x,0.25"
        grid = transport(rows, {"kind": "data", "state": request["state"], "payload": {"start": 1, "end": 1}})
        assert grid["telemetry"]["coreServed"] is True
        assert [(row["_path"], row["share"]) for row in grid["response"]["payload"]["data"]
                if not row.get("_isTotal") and row["_path"] != "__color_scale_stats__"] == [("A|||x", 0.25)]
    else:
        from openpyxl import load_workbook

        assert response["payload"]["phase"] == "completed"
        workbook = load_workbook(io.BytesIO(base64.b64decode(reply["download"])), read_only=True, data_only=True)
        try:
            assert list(workbook.active.values) == [("Group", "Share"), ("A", 0.5), ("  x", 0.25), ("  y", 0.75),
                                                    ("B", 0.5), ("  z", 1), ("Z", 0), ("  z", None),
                                                    ("Grand Total", None)]
        finally:
            workbook.close()


def test_client_transport_falls_back_exactly_and_says_why(transport):
    rows = [{"r": "A", "v": 1.0}]
    request = {"kind": "data", "state": {"rowFields": ["r"], "colFields": [], "expanded": True,
                                         "valConfigs": [{"field": "v", "agg": "formula", "formula": "v * 2", "id": "f"}]},
               "payload": {"start": 0, "end": 50}}
    reply = transport(rows, request)
    assert "response" in reply, reply.get("error")
    assert reply["telemetry"]["coreServed"] is False
    assert "formula" in reply["telemetry"]["coreFallbackReason"]


@pytest.mark.parametrize("total", [40, -40, 0])
@pytest.mark.parametrize(("columns", "row_totals"), [([], False), (["k"], True), (["k"], False)])
@pytest.mark.parametrize("window", SHARES)
def test_fallback_path_has_the_shares_of_the_server_in_the_same_order(transport, window, columns, row_totals, total):
    """REQ-AGG-011, REQ-SORT-007: over the whole data, whatever rows are asked for."""
    rows = [{"r": r, "c": c, "k": k, "v": float(v), "n": 1} for r, c, k, v in [
        ("A", "x", "K1", 30), ("A", "y", "K2", -10), ("B", "x", "K1", 5), ("B", "y", "K1", 15), ("B", "y", "K2", -20),
        ("C", "z", "K1", 8), ("C", "z", "K2", -8), ("D", "z", "K2", total - 20)]]
    values = [{"field": "v", "agg": "sum", "alias": "share", "windowFn": window},
              {"field": "v", "agg": "max", "alias": "top", "windowFn": window},
              {"field": "f", "agg": "formula", "formula": "v + 1"}]  # not for the core in the browser
    sorts = [column for name in ("share", "top") for column in (
        [f"{prefix}_{name}" for prefix in ("K1", "K2")] + [f"__RowTotal__{name}"] if columns else [name])]
    for sort in sorts:
        for desc in (False, True):
            state = {"rowFields": ["r", "c"], "colFields": columns, "valConfigs": values, "filters": {},
                     "expanded": True, "sorting": [{"id": sort, "desc": desc}], "showRowTotals": row_totals}
            reply = transport(rows, {"kind": "data", "state": state,
                                     "payload": {"start": 0, "end": 50, "include_grand_total": True}})
            assert reply["telemetry"]["coreServed"] is False
            client, server = _split(reply["response"]["payload"]["data"]), _split(_server(state, _table(rows)).data)
            assert [row["_path"] for row in client[0]] == [row["_path"] for row in server[0]], state["sorting"]
            keys = [key for key in server[0][0] if key.endswith(("share", "top"))]
            assert len(keys) == (4 if columns and not row_totals else len(sorts))
            for ours, theirs in zip([*client[0], client[1]], [*server[0], server[1]], strict=True):
                both = {key: (ours.get(key), theirs.get(key)) for key in keys}
                bad = {key: pair for key, pair in both.items() if not _same(*pair)}
                assert not bad, f"{theirs['_path']}: (browser, server) {bad}"
                for name in ("share", "top"):  # the other name that the engine gives a row total
                    assert ours.get(f"__RowTotal____{name}") == ours.get(f"__RowTotal__{name}")
            hidden = transport(rows, {"kind": "data", "state": {**state, "showColTotals": False},
                                      "payload": {"start": 0, "end": 50}})
            assert _split(hidden["response"]["payload"]["data"]) == (client[0], None)


@pytest.mark.parametrize("engine", ["core", "memory"])
def test_a_column_has_the_order_of_the_server_whatever_its_name(transport, engine):  # REQ-SORT-005
    """That of tenors for texts whose column is named for them, or when it is asked for; else that of its values."""
    tenors = ["10Y", "1M", "soon", "2Y", "3m", "13 W", "0.5y", " 1 D", "7X", "later"]
    texts = ["delta", "alpha", "echo", "charlie", "bravo", "foxtrot"]
    dates = ["2030-01-01", "2027-06-01", "2029-01-01", "2028-01-01", "2027-05-31", "2031-01-01"]
    columns = {
        "tenor": tenors, "swapTenor": tenors, "terminal": texts, "payment_terms": texts, "term_years": texts,
        "Maturity": [*dates, "6M", "Jan 2028", "MARCH 2029", "sept 2030", "70Y", "Jam 2030", "2029-13-45"],
        "maturity_date": dates, "maturityDate": dates, "term": [4, 10, 3, 200, 1, 30], "pillar": tenors,
    }
    rows = [{**{name: held[i % len(held)] for name, held in columns.items()}, "side": side, "v": size * 2.0 ** i}
            for size, side in enumerate(("buy", "sell"), 1) for i in range(13)]
    values = [{"field": "v", "agg": "sum"}]
    if engine == "memory":
        values.append({"field": "f", "agg": "formula", "formula": "v + 1"})
    for name, desc in itertools.product([*columns, "pillar as tenors", "hierarchy"], (False, True)):
        if name == "pillar" and engine == "memory":
            continue  # there, texts are in the browser's natural order: 1M, 2Y, 10Y
        sort = {"id": name, "desc": desc}
        if name == "pillar as tenors":
            sort = {"id": "pillar", "desc": desc, "semanticType": "tenor"}
        fields = ["tenor" if name == "hierarchy" else sort["id"], "side"]  # the hierarchy column is the first field
        state = {"rowFields": fields, "colFields": [], "valConfigs": values, "filters": {}, "expanded": True,
                 "sorting": [sort]}
        reply = transport(rows, {"kind": "data", "state": state, "payload": {"start": 0, "end": 50}})
        assert reply["telemetry"]["coreServed"] is (engine == "core"), reply["telemetry"]
        ours, theirs = ([(row["_path"], row["v_sum"]) for row in _split(answer)[0]] for answer in (
            reply["response"]["payload"]["data"], _server(state, pa.Table.from_pylist(rows)).data))
        assert ours == theirs, sort


@pytest.mark.parametrize("view_mode", ["pivot", "table"])
def test_fallback_path_attaches_source_rows_only_on_request(transport, view_mode):
    """The in-memory fallback follows the server: no copy of each record unless asked, and the
    retained tree is not shared between requests that differ in the opt-in."""
    rows = [{"r": "A", "v": 1.0}, {"r": "B", "v": 2.0}, {"r": "B", "v": 3.0}]
    state = {"rowFields": ["r"], "colFields": [], "expanded": True, "viewMode": view_mode,
             "valConfigs": [{"field": "v", "agg": "formula", "formula": "v * 2", "id": "f"}]}

    def step(opt_in):
        payload = {"start": 0, "end": 50, **({"includeSourceRows": True} if opt_in else {})}
        return {"request": {"kind": "data", "state": state, "payload": payload}}

    reply = transport(rows, [step(False), step(True), step(False)])
    assert "results" in reply, reply.get("error")
    sources = []
    for result in reply["results"]:
        body, _ = _split(result["response"]["payload"]["data"])
        sources.append([row.get("_sourceRow") for row in body if "_sourceRow" in row])
    assert sources[0] == [] and sources[2] == []
    assert rows[0] in sources[1]


@pytest.mark.parametrize("values", [None, [], [None], ["One"], ["One", ""]])
def test_fallback_ragged_paths_end_where_the_servers_do(transport, values):
    """NULL always ends a path, an explicit list replaces "", and blanks are not trimmed (REQ-DIM-005)."""
    rows = [{"r": "A", "b": "One", "v": 1.0}, {"r": "C", "b": None, "v": 2.0}, {"r": "D", "b": "", "v": 4.0},
            {"r": "E", "b": " ", "v": 8.0}, {"r": "F", "b": "Two", "v": 16.0}]
    state = {"rowFields": ["r", "b"], "colFields": [], "expanded": True, "groupAllowUnbalanced": True,
             "valConfigs": [{"field": "v", "agg": "formula", "formula": "v * 2", "id": "f"}],
             **({} if values is None else {"unbalancedValues": values})}
    reply = transport(rows, {"kind": "data", "state": state, "payload": {"start": 0, "end": 50}})
    assert reply["telemetry"]["coreServed"] is False  # the in-memory fallback
    client, _ = _split(reply["response"]["payload"]["data"])

    adapter = create_tanstack_adapter(backend_uri=":memory:")
    adapter.controller.load_data_from_arrow(TABLE, pa.table({
        "r": [x["r"] for x in rows], "b": pa.array([x["b"] for x in rows], pa.string()), "v": [x["v"] for x in rows]}))
    view = PivotViewState(row_fields=["r", "b"], val_configs=[{"field": "v", "agg": "sum"}], expanded=True,
                          group_allow_unbalanced=True, unbalanced_values=values)
    ctx = PivotRequestContext(table=TABLE, viewport_active=True, start_row=0, end_row=50)
    server, _ = _split(asyncio.run(PivotRuntimeService(adapter_getter=lambda: adapter).process_async(view, ctx)).data)
    assert sorted(row["_path"] for row in client) == sorted(row["_path"] for row in server)


@pytest.mark.parametrize("reverse", [False, True])
def test_ragged_group_identity_uses_present_values_and_preserves_totals(transport, reverse):
    rows = [{"r": None, "b": "C", "v": 7}, {"r": "C", "b": None, "v": 3},
            {"r": None, "b": None, "v": 5}, {"r": "A", "b": "One", "v": 1}]
    if reverse:
        rows.reverse()
    state = {"rowFields": ["r", "b"], "expanded": True, "groupAllowUnbalanced": True,
             "unbalancedValues": ["One"], "valConfigs": [{"field": "v", "agg": "sum"}]}
    reply = transport(rows, {"kind": "data", "state": state,
                             "payload": {"start": 0, "end": 50, "includeSourceRows": True}})
    body, total = _split(reply["response"]["payload"]["data"])
    assert [(r["_path"], r["_pathFields"], r["_pivotPath"], r["v_sum"]) for r in body] == [
        ("A", ["r"], ["A"], 1), ("C", ["r"], ["C"], 10)]
    assert total["v_sum"] == 16
    assert body[0]["_sourceRow"]["v"] == 1
    assert "_sourceRow" not in body[1]


def test_client_transport_dispose_releases_and_reinitialises(transport):
    rows = [{"r": "A", "v": 1.0}, {"r": "B", "v": 2.0}]
    request = {"kind": "data", "state": {"rowFields": ["r"], "colFields": [], "expanded": True,
                                         "valConfigs": [{"field": "v", "agg": "sum"}]}, "payload": {"start": 0, "end": 50}}
    reply = transport(rows, request, {"disposeBetween": True})
    assert "response" in reply, reply.get("error")
    assert reply["telemetry"]["coreServed"] is True and reply["telemetry"]["wasmReady"] is True


def test_ambiguous_expansion_is_not_guessed(client):  # REQ-ID-001, F-EXPAND-EMPTY
    """A display path with an empty member cannot say NULL or "": neither mode guesses."""
    from pivot_engine.transport.core_bridge import CoreUnsupported, _expanded

    table = _table([{"r": "A", "c": None, "k": "K1", "v": 1.0, "n": 1}, {"r": "A", "c": "", "k": "K1", "v": 2.0, "n": 1}])
    for expanded in ({"A|||": True}, {"": True}, [["A", ""]]):
        reply = client({"rowFields": ["r", "c", "k"], "colFields": [], "valConfigs": [{"field": "v", "agg": "sum"}],
                        "sorting": [], "filters": {}, "expanded": expanded}, table)
        assert "empty or NULL member" in reply.get("unsupported", ""), reply
    with pytest.raises(CoreUnsupported, match="empty or NULL member"):
        _expanded([["A", ""]], ["r", "c", "k"], {"r": "string", "c": "string", "k": "string"})
    assert _expanded([["A"]], ["r", "c", "k"], {"r": "string", "c": "string", "k": "string"}) == frozenset({("A",)})


def test_a_comparison_with_null_is_never_answered_differently_on_the_client(client):  # REQ-NULL-003
    """The server never matches NULL in a comparison; the client cannot express FALSE, so it declines."""
    table = _table([{"r": "A", "c": "x", "k": "K1", "v": 1.0, "n": 1}, {"r": "B", "c": "y", "k": "K2", "v": 2.0, "n": None}])
    for clause in ({"type": "gt", "value": "__null__"}, {"type": "equals", "value": "__null__"}):
        reply = client({"rowFields": ["r"], "colFields": [], "valConfigs": [{"field": "v", "agg": "sum"}],
                        "sorting": [], "filters": {"n": {"operator": "AND", "conditions": [clause]}},
                        "expanded": {}}, table)
        assert "with NULL" in reply.get("unsupported", ""), reply


# ------------------------------------------------------------------------------------------------ reports (REQ-RPT)

# Names in one order for SQL and for the memory engine of the browser, which compares texts as people do.
_NAMES = {"": "Area", "west": "West", "A|||B": "a|||b"}


def _report_records(pick):
    return [{**row, **{field: _NAMES.get(row[field], row[field]) for field in ("region", "account")}}
            for row in records(pick)]


class _BrowserReport(Report):
    """A report of the browser engine, with its rows as the server writes them."""

    def __init__(self, transport, rows, root, *, measures=ALL, pivoted=False, row_totals=True, **state):
        self._transport, self._rows = transport, rows
        self.names = names_of(measures, pivoted, row_totals)
        self.request = {
            "viewMode": "report", "reportDef": {"root": root}, "rowFields": ["region", "desk", "account"],
            "colFields": ["period"] if pivoted else [], "showRowTotals": row_totals, "expanded": True, "filters": {},
            "sorting": [], "valConfigs": [{"alias": name, **MEASURES[name][1]} for name in measures], **state}

    def read(self, first=0, last=5000, with_total=True, **state):
        reply = self._transport(self._rows, {"kind": "data", "state": {**self.request, **state}, "payload": {
            "start": first, "end": last, "include_grand_total": with_total}})
        assert "response" in reply, reply.get("error")
        payload = reply["response"]["payload"]
        colours, *rows = payload["data"]
        for row in rows:  # the page makes the id of a row from its members (src/lib/runtime/rowIdentity.ts)
            if "_rowKey" not in row:
                row["_rowKey"] = "[]" if row.get("_isTotal") else CanonicalPathCodec.encode(row["_pivotPath"])
            row.update({name: self._figure(name, row[name]) for name in self.names if name in row})
            for name in [name for name in row if name.startswith("__RowTotal____")]:  # a second name of a row total
                del row[name]
            assert {name for name in row if name.startswith("__RowTotal__")} <= {*self.names}
        return SimpleNamespace(
            data=rows, total_rows=payload["rowCount"], color_scale_stats=colours["_colorScaleStats"])

    def show(self, row):
        return {name: self._figure(name, value) for name, value in super().show(row).items()}

    @staticmethod
    def _figure(name, value):
        """An empty pivot cell has no count there, and a formula over it is 0."""
        return value or 0 if name.endswith((*COUNTS, "ratio")) else value


@pytest.mark.parametrize("pivoted, row_totals", [(False, True), (True, True), (True, False)],
                         ids=["", "pivot columns", "pivot columns without row totals"])
@pytest.mark.parametrize("title", DEFINITIONS)
def test_a_report_of_the_browser_engine_shows_what_sql_says(transport, title, pivoted, row_totals):
    """REQ-RPT-001, REQ-RPT-002: the groups of a level, their figures and their order, and what is left of them."""
    rows, root = _report_records(random.Random(title)), DEFINITIONS[title]
    report = _BrowserReport(transport, rows, root, pivoted=pivoted, row_totals=row_totals)
    report.assert_shows(report.read(), Walk(rows, root, pivoted=pivoted))


@pytest.mark.parametrize("seed", range(24))
def test_random_reports_of_the_browser_engine_show_what_sql_says(transport, seed):
    """REQ-RPT-003, REQ-RPT-005: any definition, with any of its groups open, under a filter, page by page."""
    pick = random.Random(seed)
    rows, root, pivoted = _report_records(pick), definition(pick), pick.random() < .5
    where = pick.choice(["TRUE", "n >= 1"])
    wanted = {"total", "mean", "pieces", "weight", *pick.sample(ALL, 3), *used(root)}
    measures = [name for name in ALL if name in wanted]
    options = {"measures": measures, "pivoted": pivoted}
    everything = [row.path for row in Walk(rows, root, where=where, **options).rows() if row.left_out is None]
    opened = set(pick.sample(everything, len(everything) // 2))
    report = _BrowserReport(transport, rows, root, **options, row_totals=pick.random() < .5, filters={
        "n": {"type": "gte", "value": 1}} if where != "TRUE" else {})
    whole = report.read()
    report.assert_shows(whole, Walk(rows, root, where=where, **options))
    ids = {path_of(row): grid_id(row) for row in whole.data[:-1] if not row.get("_isOther")}
    some = {"expanded": {ids[path]: True for path in opened}}
    whole = report.read(**some)
    report.assert_shows(whole, Walk(rows, root, where=where, opened=opened, **options))
    closed = {"expanded": {"__ALL__": True, **{ids[path]: False for path in everything if path not in opened}}}
    assert report.read(**closed).data == whole.data
    first = pick.randrange(len(whole.data))
    page = report.read(first, first + 5, **some)  # the browser engine adds the total to every page
    assert (page.data, page.total_rows) == ([*whole.data[:-1][first:first + 6], whole.data[-1]], whole.total_rows)


def test_the_browser_engine_reads_a_condition_as_the_server_does(transport):
    """REQ-RPT-002"""
    rows = plain(GROUPS, "region", "v")
    for field, operator, wanted, shown in CLAUSES:
        root = {"field": "region", "filters": condition_of(field, operator, wanted)}
        report = _BrowserReport(transport, rows, root, measures=["mean"])
        found = {row["region"] for row in report.read().data[:-1] if not row.get("_isOther")}
        assert found == set(shown), (field, operator, wanted)
    rows = [{**row, "flag": row["region"] in ("Alpha", "")} for row in plain([*GROUPS, ("none", 0)], "region", "v")]
    for field, text, member in [("v", "5.0", 5), ("v", "", None), ("v", "0", 0), ("flag", "true", True),
                                ("flag", "False", False)]:
        for rules in {"filters": condition_of(field, "eq", text)}, {"childrenByValue": {text: {"field": "region"}}}:
            shown = _BrowserReport(transport, rows, {"field": field, **rules}, measures=["pieces"]).read().data
            assert [row[field] for row in shown if row["_has_children"] or (
                "filters" in rules and not row.get("_isOther") and not row.get("_isTotal"))] == [member], (field, rules)


@pytest.mark.parametrize("seed", range(12))
def test_shares_and_ranks_of_a_report_are_those_of_the_server(transport, seed):
    """REQ-RPT-001, REQ-RPT-002, REQ-AGG-011: also in the order and the conditions of a level."""
    pick = random.Random(seed)
    rows, root, pivoted = _report_records(pick), definition(pick), seed % 2 == 0
    windows = [*SHARES, *([] if pivoted else ["rank", "dense_rank", "cumulative", "moving_avg"])]
    plain_ones = {"total", "weight", "pieces", *used(root)}
    configs = [*({"alias": name, **MEASURES[name][1]} for name in ALL if name in plain_ones),
               *({"alias": name, "field": "v", "agg": "sum", "windowFn": name} for name in windows)]
    if seed % 3 == 0:
        root["sortBy"] = pick.choice(windows[:4])
    if seed % 6 == 3:  # the share of a total below zero is the largest where the value is the least
        rows = [{**row, "v": row["v"] and -row["v"]} for row in rows]
    if seed % 4 == 1:
        root["filters"] = condition_of(pick.choice(windows), "gte", "0.1")
    options = {"pivoted": pivoted, "row_totals": seed % 5 > 0}
    browser = _BrowserReport(transport, rows, root, **options, valConfigs=configs)
    browser.names = names_of([config["alias"] for config in configs], **options)
    with Report(rows, root, **options, val_configs=configs) as server:
        wanted, shown = server.read().data, browser.read().data
    assert [row["_rowKey"] for row in shown if not row.get("_isOther")] == [
        row["_rowKey"] for row in wanted if not row.get("_isOther")]
    assert [row["_reportDisplayLabel"] for row in shown[:-1]] == [row["_reportDisplayLabel"] for row in wanted[:-1]]
    for row, expected in zip(shown, wanted):
        assert {name: row[name] for name in browser.names} == pytest.approx(
            {name: browser._figure(name, expected[name]) for name in browser.names}), row["_path"]


def test_a_level_of_the_browser_engine_without_an_order_has_that_of_the_view(transport):
    """REQ-RPT-001"""
    rows = plain([("a", 1, 1, "3M"), ("a", 2, -7, "9D"), ("b", 1, 9, "1Y"), ("b", 2, 3, "2M"), ("c", 3, -30, "1W")],
                 "region", "desk", "v", "account")
    for root in ({"field": "region", "defaultChild": {"field": "desk"}}, {"field": "account"},
                 {"field": "region", "sortBy": "__field__", "sortDir": "asc", "defaultChild": {"field": "desk"}}):
        with Report(rows, root, measures=["total"]) as server:
            browser = _BrowserReport(transport, rows, root, measures=["total"])
            for sorting, desc, of_kinds in itertools.product(
                    [[], ["total"], ["desk"], ["region"], ["hierarchy"], ["account"], ["account", "total"]],
                    (True, False), (True, False)):
                if of_kinds and "account" in sorting and root["field"] != "account":
                    continue  # the server has no order of tenors for a field that no row shows
                asked = [{"id": name, "desc": desc} for name in sorting]
                options = {"columnOptions": {
                    "account": {"semanticType": "tenor"}, "total": {"absoluteSort": True}} if of_kinds else {}}
                wanted = server.read(state={"sorting": asked, "sort_options": options}).data
                shown = browser.read(sorting=asked, sortOptions=options).data
                assert [row["_path"] for row in shown] == [row["_path"] for row in wanted], (root, asked, options)


def test_a_report_of_the_browser_engine_names_a_measure_as_its_editor_does(transport):
    """REQ-RPT-001, REQ-RPT-002: by its field and aggregation, a formula by its field, or by its own name."""
    rows = plain([("a", 5), ("b", 7), ("c", 6)], "region", "v")
    configs = [{"alias": "total", "field": "v", "agg": "sum"},
               {"alias": "twice", "field": "double", "agg": "formula", "formula": "v * 2"}]
    for name, least in ("total", 6), ("v_sum", 6), ("twice", 12), ("double", 12):
        root = {"field": "region", "sortBy": name, "filters": condition_of(name, "gte", str(least))}
        shown = _BrowserReport(transport, rows, root, valConfigs=configs).read().data
        assert [row["_id"] for row in shown] == ["b", "c", "Other", "Grand Total"], name


@pytest.mark.parametrize("desc", [True, False])
def test_a_level_of_numbers_is_in_their_order_whatever_its_name(transport, desc):
    """REQ-SORT-005: a name can suggest tenors only for texts."""
    rows = [{"term": term, "v": 1} for term in (3, 10, None, 7)]
    root = {"field": "term", "sortBy": "__field__", "sortDir": "desc" if desc else "asc"}
    shown = _BrowserReport(transport, rows, root, measures=["total"], rowFields=["term"]).read().data
    assert [row["term"] for row in shown[:-1]] == [*sorted([3, 7, 10], reverse=desc), None]


def test_only_groups_colour_the_cells_of_a_report_of_the_browser_engine(transport):
    rows = plain([("a", 5), ("b", 3), ("c", 100), ("d", 200)], "region", "v")
    root = {"field": "region", "sortBy": "total", "sortDir": "asc", "topN": 2}
    answer = _BrowserReport(transport, rows, root, measures=["total"]).read()
    assert [row["total"] for row in answer.data] == [3, 5, 300, 308]
    assert (answer.color_scale_stats["tableMin"], answer.color_scale_stats["tableMax"]) == (3, 5)


def test_a_report_of_the_browser_engine_has_a_total_where_that_of_the_server_has_one(transport):
    """REQ-RPT-001: not if it is hidden, and also of no records."""
    rows, root = plain([("a", 5), ("b", 7)], "region", "v"), {"field": "region"}
    nothing = {"filters": {"region": {"type": "eq", "value": "c"}}}
    browser = _BrowserReport(transport, rows, root, measures=["total", "pieces"])
    with Report(rows, root, measures=["total", "pieces"]) as server:
        for shown, wanted, names in (
                (browser.read(), server.read(), ["a", "b", "Grand Total"]),
                (browser.read(with_total=False), server.read(state={"show_col_totals": False}), ["a", "b"]),
                (browser.read(**nothing), server.read(state=nothing), ["Grand Total"])):
            assert [row["_id"] for row in shown.data] == [row["_id"] for row in wanted.data] == names
            assert [(row["total"], row["pieces"]) for row in shown.data] == [
                (row["total"], row["pieces"]) for row in wanted.data]


@pytest.mark.parametrize("definition", [None, {}, {"levels": []}, {"root": {"field": ""}}])
def test_a_report_of_the_browser_engine_without_a_level_is_the_table(transport, definition):
    browser = _BrowserReport(transport, _report_records(random.Random(6)), None, measures=["total"],
                             reportDef=definition, expanded={"North": True})
    shown, table = browser.read(), browser.read(viewMode="pivot")
    assert len(table.data) > 10
    assert (shown.data, shown.total_rows) == (table.data, table.total_rows)


@pytest.mark.parametrize("format", ["csv", "xlsx"])
def test_a_report_of_the_browser_engine_is_exported_as_it_is_shown(transport, format):
    """REQ-RPT-006: all rows, whatever is open, with the labels of the report."""
    rows = _report_records(random.Random(19))
    root = {"field": "region", "sortBy": "total", "topN": 4, "format": {"labelPrefix": "<", "labelSuffix": ">"},
            "defaultChild": {"field": "desk", "sortBy": "mean", "topN": 2, "defaultChild": {"field": "account"}}}
    options = {"measures": ["total", "mean"], "pivoted": True}
    walk, report = Walk(rows, root, **options), _BrowserReport(transport, rows, root, expanded={}, **options)
    reply = transport(rows, {"kind": "export", "state": report.request, "payload": {
        "format": format, "allRows": True, "colIds": ["hierarchy", *report.names], "start": 0, "end": 10,
        **({"action": "start"} if format == "xlsx" else {})}})
    if format == "csv":
        lines = list(csv.reader(io.StringIO(reply["response"]["content"])))[1:]
    else:
        from openpyxl import load_workbook

        lines = list(load_workbook(io.BytesIO(base64.b64decode(reply["download"]))).active.values)[1:]
    wanted = [*((len(row.fields) - 1, row) for row in walk.rows()), (0, Row((), (), walk.total(), "Grand Total", ""))]
    assert [line[0] for line in lines] == ["  " * depth + row.label for depth, row in wanted]
    for line, (_, row) in zip(lines, wanted):
        assert [None if cell in ("", None) else float(cell) for cell in line[1:]] == pytest.approx(
            list(report.show(row).values())), row
