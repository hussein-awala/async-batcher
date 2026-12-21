from __future__ import annotations

import runpy
import sys
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import Mock

import httpx2
import pytest


@pytest.mark.asyncio
@pytest.mark.parametrize("route", ["/predict", "/optimized_predict"])
async def test_bad_keras_rows_are_rejected_before_inference(monkeypatch, route):
    keras = Mock()
    model = keras.models.load_model.return_value
    model.predict.return_value.tolist.return_value = [[42.0]]
    monkeypatch.setitem(sys.modules, "keras", keras)
    monkeypatch.setitem(sys.modules, "numpy", SimpleNamespace(asarray=lambda rows, dtype: rows))
    example = runpy.run_path(str(Path(__file__).parents[2] / "examples" / "keras" / "main.py"))
    async with (
        example["batcher"] as batcher,
        httpx2.AsyncClient(
            transport=httpx2.ASGITransport(example["app"]), base_url="http://recipe"
        ) as client,
    ):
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
