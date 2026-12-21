from __future__ import annotations

import asyncio
import runpy
import sys
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import Mock

import pytest


@pytest.mark.asyncio
@pytest.mark.parametrize("stop_fails", [False, True])
@pytest.mark.parametrize("stage", ["starting", "running", "startup_failure"])
async def test_server_stops_rpcs_before_batcher_on_cancellation_or_startup_failure(
    monkeypatch, stop_fails, stage
):
    waiting = asyncio.Event()
    order = []

    class Server:
        def add_insecure_port(self, address):
            return 50051

        async def start(self):
            if stage == "startup_failure":
                raise RuntimeError("server startup failed")
            if stage == "starting":
                waiting.set()
                await asyncio.Event().wait()

        async def wait_for_termination(self):
            waiting.set()
            await asyncio.Event().wait()

        async def stop(self, grace):
            assert grace == 30
            order.append("server")
            await asyncio.sleep(0)
            if stop_fails:
                raise RuntimeError("server cleanup failed")

    class Batcher:
        async def stop(self):
            order.append("batcher")

    monkeypatch.setitem(sys.modules, "grpc", SimpleNamespace(aio=SimpleNamespace(server=Server)))
    monkeypatch.setitem(sys.modules, "predictor_pb2", SimpleNamespace())
    monkeypatch.setitem(
        sys.modules,
        "predictor_pb2_grpc",
        SimpleNamespace(KerasPredictorServicer=object, add_KerasPredictorServicer_to_server=Mock()),
    )
    monkeypatch.setitem(sys.modules, "keras", Mock())
    namespace = runpy.run_path(str(Path(__file__).parents[2] / "examples" / "keras_with_grpc" / "server.py"))
    serve = namespace["serve"]
    serve.__globals__["PredictorGRPC"] = lambda: SimpleNamespace(batcher=Batcher())

    if stage == "startup_failure":
        # Registration and binding can each fail before server.start() is reached.
        for target, method in (
            (sys.modules["predictor_pb2_grpc"], "add_KerasPredictorServicer_to_server"),
            (Server, "add_insecure_port"),
        ):
            with monkeypatch.context() as patch:
                patch.setattr(target, method, Mock(side_effect=RuntimeError("setup failed")))
                expected_message = "server cleanup failed" if stop_fails else "setup failed"
                with pytest.raises(RuntimeError, match=expected_message):
                    await asyncio.wait_for(serve(), 1)
            assert order == ["server", "batcher"]
            order.clear()

    serving = asyncio.create_task(serve())
    if stage != "startup_failure":
        await asyncio.wait_for(waiting.wait(), 1)
        serving.cancel()
    expected_error = RuntimeError if stop_fails or stage == "startup_failure" else asyncio.CancelledError
    with pytest.raises(expected_error):
        await asyncio.wait_for(serving, 1)
    assert order == ["server", "batcher"]
