from __future__ import annotations

import asyncio
import threading
from concurrent.futures import ThreadPoolExecutor
from contextvars import ContextVar
from functools import partial

import pytest
from async_batcher import AsyncBatcher

from tests.core_helpers import GatedBatcher, wait_until


@pytest.mark.asyncio
@pytest.mark.parametrize("kind", ["function", "partial", "object", "method"])
async def test_async_processors_accept_positional_input_and_preserve_results(kind):
    batches = []
    event_loop_thread = threading.get_ident()

    async def multiply(items, /, factor=2):
        assert threading.get_ident() == event_loop_thread
        batches.append(items)
        return tuple(value * factor for value in items)

    class Processor:
        async def __call__(self, items):
            return await multiply(items)

    processor = {
        "function": multiply,
        "partial": partial(multiply, factor=2),
        "object": Processor(),
        "method": Processor().__call__,
    }[kind]
    async with AsyncBatcher.from_callable(processor, max_batch_size=3, max_queue_time=1) as batcher:
        assert await asyncio.wait_for(asyncio.gather(*(batcher.process(i) for i in range(6))), 2) == [
            0,
            2,
            4,
            6,
            8,
            10,
        ]
    assert batches == [[0, 1, 2], [3, 4, 5]]
    assert not await batcher.is_running()


@pytest.mark.asyncio
async def test_sync_processor_uses_owned_executor_and_copied_context():
    context = ContextVar("callable_test", default="missing")
    context.set("caller")
    event_loop_thread = threading.get_ident()
    threads = []

    def multiply(items, /):
        threads.append(threading.get_ident())
        assert context.get() == "caller"
        context.set("worker")
        return [item * 2 for item in items]

    with ThreadPoolExecutor(max_workers=1) as executor:
        async with AsyncBatcher.from_callable(multiply, max_batch_size=1, executor=executor) as batcher:
            assert await batcher.process(3) == 6
        assert context.get() == "caller"
        assert threads[0] != event_loop_thread
        assert executor.submit(lambda: 42).result() == 42


@pytest.mark.asyncio
@pytest.mark.parametrize("asynchronous", [False, True])
async def test_none_and_per_item_errors_follow_existing_contract(asynchronous):
    def compute(items):
        return None if items == [0] else [ValueError("bad item"), 4]

    async def async_compute(items):
        return compute(items)

    async with AsyncBatcher.from_callable(async_compute if asynchronous else compute, max_queue_time=0) as b:
        assert await b.process(0) is None
        results = await asyncio.gather(b.process(1), b.process(2), return_exceptions=True)
        assert isinstance(results[0], ValueError)
        assert results[1] == 4


def test_invalid_callable_and_options_fail_at_construction():
    with pytest.raises(TypeError, match="must be callable"):
        AsyncBatcher.from_callable(None)
    with pytest.raises(ValueError, match="max_batch_size"):
        AsyncBatcher.from_callable(lambda items: items, max_batch_size=0)
    with pytest.raises(TypeError, match="Unexpected arguments"):
        AsyncBatcher.from_callable(lambda items: items, typo=True)


@pytest.mark.parametrize("callable_object", [False, True])
def test_async_generators_rejected(callable_object):
    async def generate(items):
        yield items

    class Processor:
        __call__ = staticmethod(generate)

    with pytest.raises(TypeError, match="async generator"):
        AsyncBatcher.from_callable(Processor() if callable_object else generate)


@pytest.mark.asyncio
async def test_regular_function_returning_awaitable_is_awaited_on_the_event_loop():
    event_loop_thread = threading.get_ident()

    async def compute(items):
        assert threading.get_ident() == event_loop_thread
        return items

    class Wrapped:
        def __init__(self, coroutine):
            self.coroutine = coroutine

        def __await__(self):
            return self.coroutine.__await__()

        def close(self):
            self.coroutine.close()

    for factory in (compute, lambda items: Wrapped(compute(items))):
        async with AsyncBatcher.from_callable(
            lambda items, factory=factory: factory(items), max_queue_time=0
        ) as batcher:
            assert await batcher.process(1) == 1


@pytest.mark.asyncio
@pytest.mark.parametrize("body_error", [ValueError("body failed"), asyncio.CancelledError()])
async def test_context_exit_drains_accepted_work_before_propagating_body_error(body_error, harness):
    batcher = harness.create(max_batch_size=10, max_queue_time=60)
    with pytest.raises(type(body_error)):
        async with batcher as entered:
            assert entered is batcher
            request = harness.submit(batcher, 4)[0]
            await wait_until(lambda: bool(batcher._pending_futures))
            raise body_error
    assert await request == 8
    assert not await batcher.is_running()
    assert not batcher._running_batches


@pytest.mark.asyncio
async def test_context_rejects_nested_entry_and_can_be_reused(harness):
    batcher = harness.create(max_batch_size=1)
    async with batcher:
        with pytest.raises(RuntimeError, match="already entered"):
            async with batcher:
                pytest.fail("nested context entered")
        assert await batcher.process(2) == 4
    async with batcher:
        assert await batcher.process(3) == 6


@pytest.mark.asyncio
async def test_enter_while_stopping_is_rejected(harness):
    batcher = harness.create(GatedBatcher, max_batch_size=1)
    request = harness.submit(batcher, 3)[0]
    await asyncio.wait_for(batcher.started.get(), 1)
    stopping = harness.spawn(batcher.stop())
    await wait_until(batcher._stop.is_set)
    with pytest.raises(RuntimeError, match="stopping"):
        async with batcher:
            pytest.fail("entered while stopping")
    batcher.release.set()
    await asyncio.wait_for(stopping, 1)
    assert await request == 6


@pytest.mark.asyncio
async def test_context_with_no_submissions_does_not_start_dispatcher(harness):
    batcher = harness.create()
    async with batcher:
        assert not await batcher.is_running()
    assert batcher._current_task is None


@pytest.mark.asyncio
@pytest.mark.parametrize("outcome", ["coroutine", "wrapped", "error", "value"])
async def test_forced_stop_disposes_late_thread_result_without_starting_awaitable(outcome, recwarn):
    import gc

    started = threading.Event()
    release = threading.Event()
    returned = threading.Event()
    ran = []

    async def compute():
        ran.append(True)
        return [1]

    class Wrapped:
        def __init__(self, coroutine):
            self.coroutine = coroutine

        def __await__(self):
            return self.coroutine.__await__()

        def close(self):
            self.coroutine.close()

    def processor(items):
        started.set()
        release.wait(2)
        returned.set()
        if outcome == "error":
            raise ValueError("late error")
        if outcome == "coroutine":
            return compute()
        if outcome == "wrapped":
            return Wrapped(compute())
        return items

    with ThreadPoolExecutor(max_workers=1) as executor:
        batcher = AsyncBatcher.from_callable(processor, executor=executor, max_queue_time=0)
        request = asyncio.create_task(batcher.process(1))
        try:
            await asyncio.wait_for(wait_until(started.is_set), 1)
            await batcher.stop(force=True)
            with pytest.raises(asyncio.CancelledError):
                await request
        finally:
            release.set()
        await asyncio.wait_for(wait_until(returned.is_set), 1)
    # Let the executor result and its disposal callback reach the loop.
    for _ in range(5):
        await asyncio.sleep(0)
    gc.collect()
    assert ran == []
    assert not [warning for warning in recwarn if "never awaited" in str(warning.message)]


@pytest.mark.asyncio
async def test_late_custom_awaitable_is_not_started_and_cleanup_failure_is_logged(caplog):
    from async_batcher.callable import _discard_late_result

    effects = []

    class Awaitable:
        def __await__(self):
            effects.append("started")
            raise ValueError("must never start")

    class BrokenCleanup(Awaitable):
        def close(self):
            effects.append("cleanup")
            raise ValueError("cleanup failed")

    class BorrowedResults(list):
        def close(self):
            effects.append("must not close ordinary results")

    for result in (Awaitable(), BrokenCleanup(), BorrowedResults([1])):
        future = asyncio.get_running_loop().create_future()
        future.set_result(result)
        _discard_late_result(future)
    assert effects == ["cleanup"]
    assert "Error closing a late callable result" in caplog.text


@pytest.mark.asyncio
async def test_callable_does_not_attach_a_shield_to_a_pending_future_on_another_loop():
    other = asyncio.new_event_loop()
    attached = []

    class ForeignResult(asyncio.Future):
        def add_done_callback(self, callback, **kwargs):
            attached.append(callback)
            super().add_done_callback(callback, **kwargs)

    result = ForeignResult(loop=other)
    try:
        async with AsyncBatcher.from_callable(lambda _: result, max_batch_size=1) as batcher:
            with pytest.raises(RuntimeError, match="different loop"):
                await asyncio.wait_for(batcher.process(1), 1)
            assert not result.done()
            assert not attached
            result.set_result([42])
            assert await asyncio.wait_for(batcher.process(2), 1) == 42
    finally:
        other.close()


@pytest.mark.asyncio
@pytest.mark.parametrize("source", ["thread", "future"])
async def test_force_stop_leaves_a_late_failure_without_a_loop_report(source):
    started = threading.Event()
    release = threading.Event()
    loop = asyncio.get_running_loop()
    shared = loop.create_future()
    waiting = asyncio.Event()
    errors = []

    def processor(items):
        if source == "future":
            loop.call_soon_threadsafe(waiting.set)
            return shared
        started.set()
        release.wait(5)
        raise ValueError("late failure")

    previous = loop.get_exception_handler()
    loop.set_exception_handler(lambda loop, context: errors.append(context))
    try:
        with ThreadPoolExecutor(max_workers=1) as executor:
            batcher = AsyncBatcher.from_callable(
                processor, executor=executor, max_batch_size=1, log_exceptions=False
            )
            request = asyncio.create_task(batcher.process(1))
            try:
                async with asyncio.timeout(5):
                    if source == "future":
                        await waiting.wait()
                        # The batcher observes the shared future once it starts waiting for it.
                        await wait_until(lambda: bool(shared._callbacks))
                    else:
                        await wait_until(started.is_set)
                    await batcher.stop(force=True)
                    with pytest.raises(asyncio.CancelledError):
                        await request
            finally:
                release.set()
        if source == "future":
            shared.set_exception(ValueError("late failure"))
        for _ in range(5):
            await asyncio.sleep(0)
        assert errors == []
    finally:
        shared.cancel()
        loop.set_exception_handler(previous)


@pytest.mark.asyncio
async def test_force_stop_detaches_from_a_future_borrowed_by_a_regular_function():
    attached = asyncio.Event()

    class SharedResult(asyncio.Future):
        def add_done_callback(self, callback, **kwargs):
            super().add_done_callback(callback, **kwargs)
            attached.set()

    result = SharedResult()
    batcher = AsyncBatcher.from_callable(lambda batch: result, max_batch_size=1)
    request = asyncio.create_task(batcher.process(1))
    try:
        async with asyncio.timeout(2):
            await attached.wait()
            await batcher.stop(force=True)
            with pytest.raises(asyncio.CancelledError):
                await request
            assert not result.done()
            result.set_result([42])
            assert await result == [42]
            assert await batcher.process(2) == 42
    finally:
        if not result.done():
            result.cancel()
        await batcher.stop(force=True)
        await asyncio.gather(request, return_exceptions=True)


@pytest.mark.asyncio
async def test_force_stop_preserves_submitted_callable_and_disposes_late_return_on_restart():
    import inspect

    submitted = asyncio.Event()
    release = threading.Event()
    calls = []

    class TrackingPool(ThreadPoolExecutor):
        def submit(self, *args, **kwargs):
            result = super().submit(*args, **kwargs)
            submitted.set()
            return result

    async def compute():
        raise AssertionError("late coroutine should never run")

    result = compute()

    def write(items):
        calls.append(items)
        return result if items == [1] else items

    with TrackingPool(max_workers=1) as executor:
        blocker = executor.submit(release.wait, 5)
        submitted.clear()
        batcher = AsyncBatcher.from_callable(write, executor=executor, max_batch_size=1)
        request = asyncio.create_task(batcher.process(1))
        try:
            async with asyncio.timeout(2):
                await submitted.wait()
                await batcher.stop(force=True)
                with pytest.raises(asyncio.CancelledError):
                    await request
                assert not blocker.done()
                release.set()
                # This restart is queued behind the cancelled call in the same pool.
                assert await batcher.process(2) == 2
                assert calls == [[1], [2]]
                await wait_until(lambda: inspect.getcoroutinestate(result) == inspect.CORO_CLOSED)
                assert batcher.stats().cancelled == 1
        finally:
            release.set()
            await batcher.stop(force=True)
            await asyncio.gather(request, return_exceptions=True)
            result.close()
