from __future__ import annotations

import asyncio
from collections import namedtuple
from unittest.mock import AsyncMock, MagicMock

import pytest

np = pytest.importorskip("numpy")

from async_batcher.ml.keras.model import KerasAsyncBatcher  # noqa: E402


@pytest.mark.parametrize("structure", [list, tuple, dict])
def test_structured_outputs_are_routed_per_request(structure):
    doubled = np.asarray([[2.0], [8.0]])
    tripled = np.asarray([[3.0], [12.0]])
    output = {"double": doubled, "triple": tripled} if structure is dict else structure([doubled, tripled])
    model = MagicMock()
    model.predict.return_value = output
    results = KerasAsyncBatcher(model=model).process_batch([[1.0], [4.0]])
    assert len(results) == 2
    for result, value in zip(results, [1.0, 4.0], strict=True):
        assert isinstance(result, structure)
        if structure is dict:
            np.testing.assert_allclose(result["double"], [value * 2])
            np.testing.assert_allclose(result["triple"], [value * 3])
        else:
            np.testing.assert_allclose(result, [[value * 2], [value * 3]])


def test_empty_batch_skips_prediction():
    model = MagicMock()
    assert KerasAsyncBatcher(model=model).process_batch([]) == []
    model.predict.assert_not_called()


def test_mismatched_output_batch_dimensions_fail_before_routing():
    model = MagicMock()
    model.predict.return_value = {"valid": np.zeros((2, 1)), "short": np.zeros((1, 1))}
    with pytest.raises(ValueError, match="Expected 2 predictions in each Keras output, got 1"):
        KerasAsyncBatcher(model=model).process_batch([[1.0], [4.0]])


@pytest.mark.parametrize("dictionary_outputs", [False, True])
@pytest.mark.asyncio
async def test_two_output_keras_model_routes_both_heads_to_each_request(dictionary_outputs):
    keras = pytest.importorskip("keras")
    inputs = keras.Input(shape=(1,))
    doubled = keras.layers.Dense(1, use_bias=False, kernel_initializer=keras.initializers.Constant(2))(inputs)
    tripled = keras.layers.Dense(1, use_bias=False, kernel_initializer=keras.initializers.Constant(3))(inputs)
    outputs = {"double": doubled, "triple": tripled} if dictionary_outputs else [doubled, tripled]
    batcher = KerasAsyncBatcher(model=keras.Model(inputs, outputs), max_batch_size=2)
    try:
        results = await asyncio.wait_for(asyncio.gather(batcher.process([1.0]), batcher.process([4.0])), 10)
        for result, value in zip(results, [1.0, 4.0], strict=True):
            if dictionary_outputs:
                assert isinstance(result, dict)
                np.testing.assert_allclose(result["double"], [value * 2])
                np.testing.assert_allclose(result["triple"], [value * 3])
            else:
                np.testing.assert_allclose(result, [[value * 2], [value * 3]])
    finally:
        await batcher.stop()


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "output",
    [
        3.0,
        {"valid": np.ones((2, 1)), "scalar": np.asarray(3.0)},
        {"nested": ["ab"]},
        (b"ab",),
        {"bytes": bytearray(b"ab")},
    ],
)
async def test_missing_batch_axis_fails_all_callers_and_next_batch_recovers(output):
    model = MagicMock()
    model.predict.side_effect = [output, np.asarray([[6.0], [8.0]])]
    batcher = KerasAsyncBatcher(model=model, max_batch_size=2, max_queue_time=1)
    try:
        failures = await asyncio.wait_for(
            asyncio.gather(batcher.process([1.0]), batcher.process([2.0]), return_exceptions=True), 5
        )
        assert all(isinstance(error, ValueError) for error in failures)
        assert all("leading batch dimension" in str(error) for error in failures)
        results = await asyncio.wait_for(asyncio.gather(batcher.process([3.0]), batcher.process([4.0])), 5)
        np.testing.assert_array_equal(results, [[6.0], [8.0]])
        assert model.predict.call_count == 2
    finally:
        await batcher.stop(force=True, timeout=5)


def test_prediction_heads_retain_names_in_nested_keras_outputs():
    keras = pytest.importorskip("keras")
    Heads = namedtuple("Heads", ["double", "triple"])
    inputs = keras.Input(shape=(1,))
    outputs = Heads(keras.layers.Rescaling(2.0)(inputs), keras.layers.Rescaling(3.0)(inputs))
    model = keras.Model(inputs, {"scores": outputs})

    predictions = KerasAsyncBatcher(model=model).process_batch([[2.0], [4.0]])

    for result, value in zip(predictions, [2.0, 4.0], strict=True):
        assert isinstance(result["scores"], Heads)
        np.testing.assert_allclose(result["scores"].double, [2 * value])
        np.testing.assert_allclose(result["scores"].triple, [3 * value])


@pytest.mark.asyncio
async def test_async_predict_is_rejected_before_it_creates_a_coroutine_and_next_batch_recovers():
    model = MagicMock()
    model.predict = AsyncMock()
    async with KerasAsyncBatcher(model=model, max_batch_size=2, max_queue_time=1) as batcher:
        async with asyncio.timeout(5):
            errors = await asyncio.gather(
                batcher.process([1.0]), batcher.process([2.0]), return_exceptions=True
            )
            model.predict.assert_not_called()
            assert all(isinstance(error, ValueError) and "synchronous" in str(error) for error in errors)

            model.predict = MagicMock(return_value=np.asarray([[3.0], [4.0]]))
            predictions = await asyncio.gather(batcher.process([3.0]), batcher.process([4.0]))
            np.testing.assert_array_equal(predictions, [[3.0], [4.0]])


@pytest.mark.asyncio
@pytest.mark.parametrize("suspended", [False, True], ids=["scheduled", "suspended"])
async def test_sync_predict_returning_a_borrowed_coroutine_does_not_close_it(suspended):
    started = asyncio.Event()
    release = asyncio.Event()

    async def prediction():
        started.set()
        await release.wait()
        return "finished"

    model = MagicMock()
    coroutine = prediction()
    model.predict.return_value = coroutine
    batcher = KerasAsyncBatcher(model=model)
    owner = asyncio.create_task(coroutine)
    try:
        async with asyncio.timeout(5):
            if suspended:
                await started.wait()
            # Call directly so a newly scheduled owner cannot start before validation.
            with pytest.raises(ValueError, match="synchronous"):
                batcher.process_batch([[1.0]])
            release.set()
            assert await owner == "finished"
    finally:
        release.set()
        await asyncio.gather(owner, return_exceptions=True)
