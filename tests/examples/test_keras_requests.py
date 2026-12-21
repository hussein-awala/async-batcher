from __future__ import annotations

import asyncio
import gc
import runpy
import sys
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import Mock

import httpx2
import pytest
from tests.core_helpers import wait_until


@pytest.fixture
def example(monkeypatch):
    keras = Mock()
    model = keras.models.load_model.return_value
    model.predict.return_value.tolist.return_value = [[42.0]]
    monkeypatch.setattr(gc, "freeze", Mock())
    monkeypatch.setitem(sys.modules, "keras", keras)
    monkeypatch.setitem(sys.modules, "numpy", SimpleNamespace(asarray=lambda rows, dtype: rows))
    return runpy.run_path(str(Path(__file__).parents[2] / "examples" / "keras" / "main.py"))


@pytest.mark.asyncio
@pytest.mark.parametrize("route", ["/predict", "/optimized_predict"])
async def test_bad_keras_rows_are_rejected_before_inference(example, route):
    app, batcher, model = example["app"], example["batcher"], example["model"]
    async with (
        app.router.lifespan_context(app),
        httpx2.AsyncClient(transport=httpx2.ASGITransport(app), base_url="http://recipe") as client,
    ):
        gc.freeze.assert_called_once_with()
        for invalid in ([], [1.0] * 9, [1.0] * 11, [1e100] * 10, ["NaN"] * 10):
            response = await client.post(route, json=invalid)
            assert response.status_code == 422
        # A lone surrogate in a Pydantic error cannot be echoed back as JSON.
        response = await client.post(
            route, content=b'["\\ud800"]', headers={"Content-Type": "application/json"}
        )
        assert response.status_code == 422
        assert response.json() == {"detail": "Expected ten finite float32 features"}
        model.predict.assert_not_called()
        assert batcher.stats().accepted == 0
        response = await client.post(route, json=[1.0] * 10)
        assert response.status_code == 200 and response.json() == 42.0
        model.predict.assert_called_once_with([[1.0] * 10], verbose=0)
    assert batcher.stats().state == "stopped"


@pytest.mark.asyncio
async def test_keras_lifespan_drains_a_partial_batch_on_exception(example):
    app, batcher = example["app"], example["batcher"]
    batcher.max_queue_time = 60  # Only shutdown should dispatch this request.
    request = None
    async with httpx2.AsyncClient(transport=httpx2.ASGITransport(app), base_url="http://recipe") as client:
        try:
            async with asyncio.timeout(2):
                with pytest.raises(RuntimeError, match="serving failed"):
                    async with app.router.lifespan_context(app):
                        request = asyncio.create_task(client.post("/optimized_predict", json=[1.0] * 10))
                        await wait_until(lambda: batcher.stats().accepted == 1)
                        assert batcher.stats().batches_dispatched == 0
                        raise RuntimeError("serving failed")
                assert batcher.stats().state == "stopped"
                assert (await request).json() == 42.0
        finally:
            if await batcher.is_running():
                await batcher.stop(force=True, timeout=2)
            if request is not None:
                await asyncio.gather(request, return_exceptions=True)
