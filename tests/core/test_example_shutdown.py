from __future__ import annotations

import asyncio
import runpy
import sys
from functools import partial
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import Mock

import pytest


class ExampleApp:
    def __init__(self, *, lifespan=None):
        self.lifespan = lifespan
        self.handlers = {}

    def on_event(self, name):
        def register(handler):
            self.handlers[name] = handler
            return handler

        return register

    def exception_handler(self, error):
        return lambda handler: handler

    def post(self, path):
        return lambda handler: handler


def load_example(monkeypatch, example):
    # Keep this lifecycle test independent of model backends and the web server.
    monkeypatch.setattr("gc.freeze", Mock())
    monkeypatch.setitem(sys.modules, "fastapi", Mock(FastAPI=ExampleApp, HTTPException=Exception))
    monkeypatch.setitem(sys.modules, "pydantic", SimpleNamespace(BaseModel=object))
    monkeypatch.setitem(sys.modules, "keras", Mock())
    monkeypatch.setitem(sys.modules, "aioboto3", Mock())
    monkeypatch.setitem(sys.modules, "async_batcher.aws.dynamodb.get", Mock())
    monkeypatch.setitem(sys.modules, "async_batcher.aws.dynamodb.write", Mock())
    return runpy.run_path(str(Path(__file__).parents[2] / "examples" / example / "main.py"))


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "example,batcher_names", [("keras", ["batcher"]), ("dynamodb", ["get_batcher", "write_batcher"])]
)
async def test_shutdown_awaits_batchers_on_serving_loop(monkeypatch, example, batcher_names):
    namespace = load_example(monkeypatch, example)
    app = namespace["app"]
    serving_loop = asyncio.get_running_loop()
    stopped = []

    async def stop(batcher):
        assert asyncio.get_running_loop() is serving_loop
        await asyncio.sleep(0)
        stopped.append(batcher)

    batchers = [namespace[name] for name in batcher_names]
    for batcher in batchers:
        monkeypatch.setattr(batcher, "stop", partial(stop, batcher))

    # Shutdown hooks run while the serving event loop is active.
    if example == "keras":
        async with app.lifespan(app):
            assert not stopped
    else:
        await app.handlers["shutdown"]()
    assert stopped == batchers


@pytest.mark.asyncio
@pytest.mark.parametrize("write_fails", [False, True])
async def test_dynamodb_shutdown_waits_for_both_batchers_before_reporting_errors(monkeypatch, write_fails):
    handler = load_example(monkeypatch, "dynamodb")["app"].handlers["shutdown"]
    read_error = RuntimeError("read cleanup failed")
    write_error = RuntimeError("write cleanup failed")
    started, release, finished = asyncio.Event(), asyncio.Event(), asyncio.Event()

    async def stop_reads():
        raise read_error

    async def stop_writes():
        started.set()
        await release.wait()
        finished.set()
        if write_fails:
            raise write_error

    handler.__globals__["get_batcher"] = SimpleNamespace(stop=stop_reads)
    handler.__globals__["write_batcher"] = SimpleNamespace(stop=stop_writes)
    shutdown = asyncio.create_task(handler())
    try:
        await asyncio.wait_for(started.wait(), 2)
        assert not shutdown.done()
    finally:
        release.set()
        with pytest.raises(ExceptionGroup) as error:
            await asyncio.wait_for(shutdown, 2)
    assert finished.is_set()
    assert error.value.exceptions == ((read_error, write_error) if write_fails else (read_error,))
