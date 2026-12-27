"""The chosen cadence of an event stream is applied on the server, also when it changes while the stream is open."""

from __future__ import annotations

import asyncio
import json
import time

import pyarrow as pa
import pytest
from fastapi import FastAPI

from pivot_engine import create_tanstack_adapter
from pivot_engine.runtime import PivotRuntimeService
from pivot_engine.runtime.dataset_authorization import RuntimeDatasetAuthorizer
from pivot_engine.runtime.http_transport import register_runtime_http_transport
from pivot_engine.security import User


ADA = User(id="ada", username="ada", role="trader")


class Stream:
    """An event stream read straight from the ASGI application, frame by frame, with arrival times."""

    def __init__(self, payload: dict) -> None:
        self.adapter = create_tanstack_adapter(backend_uri=":memory:")
        self.adapter.controller.load_data_from_arrow("t", pa.table({"id": [1], "g": ["a"], "v": [0.0]}))
        service = PivotRuntimeService(adapter_getter=lambda: self.adapter)
        self.app = FastAPI()
        self.gateway = register_runtime_http_transport(
            self.app, lambda: service, current_user_dependency=lambda: ADA,
            dataset_authorizer=RuntimeDatasetAuthorizer({"t": {
                "roles": {"trader"}, "operations": {"read"}, "rowSecurity": {"mode": "global"}}}))
        self.payload = {"startRow": 0, "endRow": 10, **payload}
        self.frames: list[tuple[float, dict]] = []
        self.closed = False
        self.total = 0

    async def _receive(self) -> dict:
        if not hasattr(self, "_sent_body"):
            self._sent_body = True
            return {"type": "http.request", "more_body": False, "body": json.dumps({
                "table": "t", "action": "subscribe", "payload": self.payload,
                "state": {"rowFields": ["g"], "colFields": [], "valConfigs": [{"field": "v", "agg": "sum"}]},
            }).encode()}
        while not self.closed:
            await asyncio.sleep(0.02)
        return {"type": "http.disconnect"}

    async def _send(self, message: dict) -> None:
        for line in message.get("body", b"").decode().splitlines():
            if line.startswith("data:"):
                self.frames.append((time.monotonic(), json.loads(line[5:])))

    async def __aenter__(self) -> "Stream":
        self._task = asyncio.create_task(self.app({
            "type": "http", "asgi": {"version": "3.0"}, "http_version": "1.1", "method": "POST", "scheme": "http",
            "path": "/v1/runtime/stream", "raw_path": b"/v1/runtime/stream", "query_string": b"", "root_path": "",
            "headers": [(b"content-type", b"application/json")], "client": ("test", 1), "server": ("test", 80),
        }, self._receive, self._send))
        while not self.frames:
            await asyncio.sleep(0.01)
            if self._task.done():
                self._task.result()
                pytest.fail("the stream was refused")
        return self

    async def __aexit__(self, *_exc) -> None:
        self.closed = True
        await asyncio.wait_for(self._task, 10)
        self.gateway.subscription_service.close()
        self.adapter.controller.close()

    async def tick(self, seconds: float) -> list[tuple[float, dict]]:
        """Commit a change every 20 ms; return the frames that arrived meanwhile."""
        already, end = len(self.frames), time.monotonic() + seconds
        while time.monotonic() < end:
            self.total += 1
            self.adapter.push_stream_changes("t", [{"id": 1, "v": float(self.total)}], mode="update", key_fields=["id"])
            await asyncio.sleep(0.02)
        return self.frames[already:]

    def control(self, action: str, **payload) -> dict:
        scope = self.gateway.dataset_authorizer.authorize(
            principal=ADA, table="t", operation="read")
        return self.gateway.subscription_service.handle_command(
            table="t", action=action, payload={"subscriptionId": self.frames[0][1]["subscriptionId"], **payload},
            state={}, principal=ADA, row_scope=scope)


def gaps(frames: list[tuple[float, dict]]) -> list[float]:
    times = [at for at, frame in frames if frame["type"] in {"PATCH", "SNAPSHOT"}]
    return [later - earlier for earlier, later in zip(times, times[1:])]


@pytest.mark.parametrize("name", ["cadenceMs", "intervalMs"])
def test_the_requested_cadence_is_applied(name):
    async def run():
        async with Stream({name: 600}) as stream:
            return gaps(await stream.tick(2.6))

    measured = asyncio.run(run())
    assert len(measured) >= 2
    assert min(measured) >= 0.58, measured


def test_a_new_cadence_applies_to_the_open_stream_and_no_change_is_lost():
    async def run():
        async with Stream({"cadenceMs": 2000}) as stream:
            await stream.tick(0.5)
            assert stream.control("set_cadence", cadenceMs=100)["ok"] is True
            fast = await stream.tick(1.0)
            stream.control("set_cadence", cadenceMs=700)
            await asyncio.sleep(0.15)
            slow = await stream.tick(2.0)
            await asyncio.sleep(0.9)
            return fast, gaps(slow), stream.frames, stream.total

    fast, slow, frames, total = asyncio.run(run())
    assert len(fast) >= 5, "the wait for the old cadence is cut short"
    assert min(slow) >= 0.68, slow
    assert frames[-1][1]["cellPatches"][0]["value"] == total, "the last change is shown although it was not sent alone"
    sequence = [(f["baseSeq"], f["seq"]) for _, f in frames[1:] if f["type"] == "PATCH"]
    assert all(base + 1 == seq for base, seq in sequence)
    assert [seq for _, seq in sequence] == list(range(2, len(sequence) + 2)), "no frame is missing"


@pytest.mark.parametrize(("requested", "applied"), [
    ({"cadenceMs": 1}, 25), ({"cadenceMs": 10**9}, 5000), ({"cadenceMs": 1e999}, 5000), ({"cadenceMs": 250}, 250),
    ({"cadenceMs": 500, "intervalMs": 100}, 500), ({"intervalMs": 300}, 300),
    ({}, 100), ({"cadenceMs": -5}, 100), ({"cadenceMs": "soon"}, 100), ({"cadenceMs": float("nan")}, 100), ({"cadenceMs": []}, 100),
])
def test_the_cadence_is_bounded_on_the_server(requested, applied):
    from pivot_engine.runtime.subscription_service import stream_cadence_ms

    assert stream_cadence_ms(requested) == applied
