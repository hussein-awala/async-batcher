from __future__ import annotations

import asyncio
import runpy
import sys
from contextlib import asynccontextmanager
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import AsyncMock, Mock

import pytest


def load_server(monkeypatch, grpc):
    monkeypatch.setitem(sys.modules, "grpc", grpc)
    monkeypatch.setitem(sys.modules, "predictor_pb2", SimpleNamespace(PredictionResult=SimpleNamespace))
    monkeypatch.setitem(
        sys.modules,
        "predictor_pb2_grpc",
        SimpleNamespace(KerasPredictorServicer=object, add_KerasPredictorServicer_to_server=Mock()),
    )
    monkeypatch.setitem(sys.modules, "keras", Mock())
    return runpy.run_path(str(Path(__file__).parents[2] / "examples" / "keras_with_grpc" / "server.py"))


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

    namespace = load_server(monkeypatch, SimpleNamespace(aio=SimpleNamespace(server=Server)))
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


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "data", [[], [1.0] * 9, [1.0] * 11, [float("inf")] * 10, [float("nan")] * 10, [1e100] * 10]
)
async def test_invalid_grpc_features_never_join_a_prediction_batch(monkeypatch, data):
    invalid_argument = object()
    grpc = SimpleNamespace(StatusCode=SimpleNamespace(INVALID_ARGUMENT=invalid_argument))
    predictor = load_server(monkeypatch, grpc)["PredictorGRPC"]()
    process = AsyncMock(return_value=[42.0])
    predictor.batcher = SimpleNamespace(process=process)
    context = SimpleNamespace(abort=AsyncMock(side_effect=RuntimeError("aborted")))

    with pytest.raises(RuntimeError, match="aborted"):
        await predictor.Predict(SimpleNamespace(data=data), context)
    assert context.abort.await_args.args[0] is invalid_argument
    process.assert_not_awaited()

    valid = [1.0] * 10
    result = await predictor.Predict(SimpleNamespace(data=valid), context)
    assert result.result == 42.0
    process.assert_awaited_once_with(item=valid)


@pytest.mark.asyncio
@pytest.mark.parametrize("fail", [False, True])
async def test_grpc_client_uses_one_channel_until_every_rpc_settles(monkeypatch, fail):
    calls = active = 0
    outstanding_at_close = []

    async def predict(request):
        nonlocal calls, active
        assert len(request.data) == 10
        calls += 1
        active += 1
        try:
            if fail:
                if calls == 1:
                    await asyncio.sleep(0)  # Let sibling RPCs start.
                    raise RuntimeError("RPC failed")
                await asyncio.Future()
            await asyncio.sleep(0)
            return SimpleNamespace(result=42.0)
        finally:
            active -= 1

    @asynccontextmanager
    async def channel(address):
        assert address == "localhost:50051"
        try:
            yield SimpleNamespace(Predict=predict)
        finally:
            outstanding_at_close.append(active)

    grpc = SimpleNamespace(aio=SimpleNamespace(insecure_channel=channel))
    monkeypatch.setitem(sys.modules, "grpc", grpc)
    monkeypatch.setitem(sys.modules, "predictor_pb2", SimpleNamespace(Vector=SimpleNamespace))
    monkeypatch.setitem(
        sys.modules, "predictor_pb2_grpc", SimpleNamespace(KerasPredictorStub=lambda channel: channel)
    )
    client = runpy.run_path(str(Path(__file__).parents[2] / "examples" / "keras_with_grpc" / "client.py"))
    if fail:
        with pytest.raises(ExceptionGroup) as error:
            await asyncio.wait_for(client["arun"](), 5)
        assert isinstance(error.value.exceptions[0], RuntimeError)
    else:
        await client["arun"]()
        assert calls == 1000
    assert outstanding_at_close == [0]
    if not fail:
        await client["random_predict"]()
        assert calls == 1001 and outstanding_at_close == [0, 0]
