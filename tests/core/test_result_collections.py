from __future__ import annotations

import asyncio
import inspect
from array import array

import pytest
from async_batcher.batcher import AsyncBatcher


class ResultBatcher(AsyncBatcher):
    def __init__(self, results, **kwargs):
        super().__init__(**kwargs)
        self.results = results

    async def process_batch(self, batch):
        return self.results


async def collect_results(harness, results):
    batcher = harness.create(ResultBatcher, results=results, max_batch_size=2)
    requests = harness.submit(batcher, 1, 2)
    outcomes = await asyncio.wait_for(asyncio.gather(*requests, return_exceptions=True), timeout=1)
    await asyncio.wait_for(batcher.stop(), timeout=1)
    return outcomes


@pytest.mark.asyncio
@pytest.mark.parametrize("results", [{1: 2, 2: 4}, {2, 4}, frozenset({2, 4}), "24", b"24", bytearray(b"24")])
async def test_ambiguous_result_containers_fail_the_entire_batch(harness, results):
    outcomes = await collect_results(harness, results)
    assert all(isinstance(result, TypeError) for result in outcomes)
    assert all("ordered" in str(result) for result in outcomes)


@pytest.mark.asyncio
@pytest.mark.parametrize("values", [[2], [2, 4, 6]])
async def test_inconsistent_result_length_cannot_partially_succeed(harness, values):
    class InconsistentResults:
        def __len__(self):
            return 2

        def __iter__(self):
            return iter(values)

    outcomes = await collect_results(harness, InconsistentResults())
    assert all(isinstance(result, ValueError) for result in outcomes)
    assert outcomes[0] is outcomes[1]


@pytest.mark.asyncio
async def test_result_iterator_failure_cannot_partially_succeed(harness):
    failure = ValueError("result iteration failed")

    class BrokenResults:
        def __len__(self):
            return 2

        def __iter__(self):
            yield 2
            raise failure

    assert await collect_results(harness, BrokenResults()) == [failure, failure]


@pytest.mark.asyncio
@pytest.mark.parametrize("results", [(2, 4), array("i", [2, 4]), range(2, 6, 2)])
async def test_ordered_result_iterables_preserve_request_alignment(harness, results):
    assert await collect_results(harness, results) == [2, 4]


@pytest.mark.asyncio
async def test_oversized_result_iterator_is_not_consumed_without_a_bound(harness):
    consumed = []

    class OversizedResults:
        def __len__(self):
            return 2

        def __iter__(self):
            for value in range(100):
                consumed.append(value)
                yield value

    outcomes = await collect_results(harness, OversizedResults())
    assert all(isinstance(result, ValueError) for result in outcomes)
    assert consumed == [0, 1, 2]


@pytest.mark.asyncio
async def test_scheduled_coroutine_returned_as_collection_stays_with_its_task(harness):
    async def compute():
        return [2]

    class Processor(AsyncBatcher):
        async def process_batch(self, batch):
            self.owner = harness.spawn(compute())
            # No suspension between scheduling the task and returning its coroutine.
            return self.owner.get_coro()

    batcher = harness.create(Processor, max_batch_size=1)
    with pytest.raises(TypeError, match="ordered result collection"):
        await batcher.process(1)
    assert await batcher.owner == [2]


@pytest.mark.asyncio
@pytest.mark.parametrize("source", ["cost", "observer", "late_callable"])
async def test_callback_cannot_close_a_scheduled_coroutine_before_its_first_step(harness, source):
    owner = None

    async def compute():
        return [2]

    def callback(_):
        nonlocal owner
        owner = harness.spawn(compute())
        return owner.get_coro()

    if source == "cost":
        batcher = harness.create(max_batch_cost=5, item_cost=callback)
        with pytest.raises(ValueError, match="item_cost"):
            await batcher.process(1)
    elif source == "observer":
        batcher = harness.create(max_batch_size=1, on_batch=callback)
        assert await batcher.process(1) == 2
        await batcher.flush()
    else:
        from async_batcher.callable import _discard_late_result

        future = asyncio.get_running_loop().create_future()
        future.set_result(callback(None))
        _discard_late_result(future)

    assert await owner == [2]


@pytest.mark.asyncio
async def test_unawaited_coroutine_returned_as_collection_is_closed_without_execution(harness):
    started = False

    async def compute():
        nonlocal started
        started = True
        return [2, 4]

    result = compute()
    try:
        outcomes = await collect_results(harness, result)
        assert all(isinstance(outcome, TypeError) for outcome in outcomes)
        assert outcomes[0] is outcomes[1]
        assert not started
        assert inspect.getcoroutinestate(result) == inspect.CORO_CLOSED
    finally:
        result.close()


@pytest.mark.asyncio
@pytest.mark.parametrize("source", ["collection", "cost", "observer", "late_callable"])
async def test_borrowed_suspended_coroutine_is_rejected_without_interrupting_owner(harness, source):
    started = asyncio.Event()
    release = asyncio.Event()

    async def compute():
        started.set()
        await release.wait()
        return [2, 4]

    result = compute()
    owner = harness.spawn(result)
    try:
        await asyncio.wait_for(started.wait(), 1)
        if source == "collection":
            outcomes = await collect_results(harness, result)
            assert all(isinstance(outcome, TypeError) for outcome in outcomes)
        elif source == "cost":
            batcher = harness.create(max_batch_cost=5, item_cost=lambda _: result)
            with pytest.raises(ValueError, match="item_cost"):
                await batcher.process(1)
        elif source == "observer":
            batcher = harness.create(max_batch_size=1, on_batch=lambda _: result)
            assert await batcher.process(1) == 2
            await batcher.flush()
        else:
            from async_batcher.callable import _discard_late_result

            future = asyncio.get_running_loop().create_future()
            future.set_result(result)
            _discard_late_result(future)
    finally:
        release.set()
    assert await asyncio.wait_for(owner, 1) == [2, 4]


async def return_future_from_sync_method(harness, result, *, force):
    import threading

    loop = asyncio.get_running_loop()
    started = asyncio.Event()
    release = threading.Event()

    class Processor(AsyncBatcher):
        def process_batch(self, batch):
            loop.call_soon_threadsafe(started.set)
            assert release.wait(5)
            return result

    batcher = harness.create(Processor, max_batch_size=1)
    request = harness.submit(batcher, 1)[0]
    try:
        await asyncio.wait_for(started.wait(), 1)
        if force:
            await asyncio.wait_for(batcher.stop(force=True), 1)
            with pytest.raises(asyncio.CancelledError):
                await request
    finally:
        release.set()
    if not force:
        with pytest.raises(TypeError, match="ordered result collection"):
            await request


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "source", ["collection", "late_callable", "interrupted_wait", "sync_method", "late_sync_method"]
)
async def test_unusable_borrowed_result_future_is_observed_without_cancelling(harness, source):
    observed = asyncio.Event()
    attached = asyncio.Event()

    class Borrowed(asyncio.Future):
        def add_done_callback(self, callback, **kwargs):
            assert asyncio.get_running_loop() is self.get_loop()
            super().add_done_callback(callback, **kwargs)
            attached.set()

        def exception(self):
            observed.set()
            return super().exception()

    result = Borrowed()
    if source == "interrupted_wait":
        batcher = AsyncBatcher.from_callable(lambda _: result, max_batch_size=1)
        harness.batchers.append(batcher)
        request = harness.submit(batcher, 1)[0]
        await asyncio.wait_for(attached.wait(), 1)
        await asyncio.wait_for(batcher.stop(force=True), 1)
        with pytest.raises(asyncio.CancelledError):
            await request
    elif source == "late_callable":
        from async_batcher.callable import _discard_late_result

        future = asyncio.get_running_loop().create_future()
        future.set_result(result)
        _discard_late_result(future)
    elif source in {"sync_method", "late_sync_method"}:
        await return_future_from_sync_method(harness, result, force=source == "late_sync_method")
        await asyncio.wait_for(attached.wait(), 1)
    else:
        first, second = await collect_results(harness, result)
        assert isinstance(first, TypeError)
        assert second is first

    assert not result.done()
    failure = ValueError("late backend failure")
    result.set_exception(failure)
    try:
        await asyncio.wait_for(observed.wait(), 1)
    finally:
        with pytest.raises(ValueError) as caught:
            await result
        assert caught.value is failure


@pytest.mark.asyncio
async def test_completed_result_future_with_a_closed_loop_still_fails_the_batch(harness):
    loop = asyncio.new_event_loop()
    try:
        result = loop.create_future()
        result.set_exception(ValueError("backend failed"))
    finally:
        loop.close()

    first, second = await collect_results(harness, result)
    assert isinstance(first, TypeError)
    assert second is first
    with pytest.raises(ValueError, match="backend failed"):
        await result
