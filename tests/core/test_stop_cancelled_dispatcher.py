from __future__ import annotations

import asyncio

import pytest
from async_batcher import AsyncBatcher, GroupedBatcher

from tests.core_helpers import RecordingBatcher


@pytest.mark.asyncio
@pytest.mark.parametrize("force", [False, True])
async def test_stop_preserves_cleanup_after_public_dispatcher_is_cancelled(force):
    started = asyncio.Event()
    cleanup_started = asyncio.Event()
    release_cleanup = asyncio.Event()
    cleanup_finished = asyncio.Event()

    class GatedBatcher(AsyncBatcher):
        async def process_batch(self, batch):
            started.set()
            try:
                await asyncio.Event().wait()
            finally:
                cleanup_started.set()
                await release_cleanup.wait()
                cleanup_finished.set()

    batcher = GatedBatcher(max_batch_size=1)
    dispatcher = asyncio.create_task(batcher.run())
    await asyncio.sleep(0)
    request = asyncio.create_task(batcher.process(1))
    stopping = None
    try:
        await asyncio.wait_for(started.wait(), timeout=1)
        dispatcher.cancel()
        await asyncio.wait_for(cleanup_started.wait(), timeout=1)
        stopping = asyncio.create_task(batcher.stop(force=force))
        with pytest.raises(asyncio.TimeoutError):
            await asyncio.wait_for(asyncio.shield(stopping), timeout=0.02)
        assert not cleanup_finished.is_set()

        release_cleanup.set()
        await asyncio.wait_for(stopping, timeout=1)
        assert cleanup_finished.is_set()
        with pytest.raises(asyncio.CancelledError):
            await request
        assert not batcher._running_batches
        assert not await batcher.is_running()
    finally:
        release_cleanup.set()
        await asyncio.wait_for(batcher.stop(force=True), timeout=1)
        tasks = [dispatcher, request]
        if stopping is not None:
            tasks.append(stopping)
        await asyncio.wait_for(asyncio.gather(*tasks, return_exceptions=True), timeout=1)


@pytest.mark.asyncio
@pytest.mark.parametrize("grouped", [False, True])
async def test_timed_stop_propagates_cancellation_as_shutdown_finishes(grouped):
    if grouped:
        batcher = GroupedBatcher(lambda key: RecordingBatcher(max_batch_size=1), group_key=str)
    else:
        batcher = RecordingBatcher(max_batch_size=1)
    assert await batcher.process(1) == 2

    loop = asyncio.get_running_loop()
    stopping = asyncio.create_task(batcher.stop(timeout=5))
    try:
        # Let stop register its gather callback first. Schedule cancellation
        # after the shield becomes ready but before the stop waiter resumes.
        await asyncio.sleep(0)
        shutdown = batcher._shutdown if grouped else batcher._current_task
        shutdown.add_done_callback(lambda _: loop.call_soon(stopping.cancel))
        with pytest.raises(asyncio.CancelledError):
            await stopping
    finally:
        await asyncio.wait_for(batcher.stop(), timeout=1)


@pytest.mark.asyncio
async def test_repeated_run_cancellation_does_not_interrupt_worker_cleanup(harness):
    started = asyncio.Event()
    cleaning = asyncio.Event()
    release = asyncio.Event()
    cleaned = asyncio.Event()

    class Processor(RecordingBatcher):
        async def process_batch(self, batch):
            if batch == [1]:
                started.set()
                try:
                    await asyncio.Event().wait()
                finally:
                    cleaning.set()
                    await release.wait()
                    cleaned.set()
            return await super().process_batch(batch)

    batcher = harness.create(Processor, max_batch_size=1)
    owner = harness.spawn(batcher.run())
    try:
        await asyncio.wait_for(batcher._is_running.wait(), 1)
        request = harness.submit(batcher, 1)[0]
        await asyncio.wait_for(started.wait(), 1)
        owner.cancel()
        await asyncio.wait_for(cleaning.wait(), 1)
        owner.cancel()
    finally:
        release.set()
    with pytest.raises(asyncio.CancelledError):
        await asyncio.wait_for(asyncio.shield(owner), 1)
    assert cleaned.is_set()
    assert request.cancelled()
    assert batcher.stats().state == "stopped"
    assert await asyncio.wait_for(batcher.process(2), 1) == 4


@pytest.mark.asyncio
@pytest.mark.parametrize("grouped", [False, True])
async def test_invalid_stop_options_preserve_active_work_and_intake(grouped):
    from tests.core_helpers import GatedBatcher

    child = GatedBatcher(max_batch_size=1)
    batcher = GroupedBatcher(lambda _: child, group_key=lambda _: 0) if grouped else child
    request = asyncio.create_task(batcher.process(1))
    try:
        async with asyncio.timeout(2):
            assert await child.started.get() == [1]
            with pytest.raises(TypeError, match="force"):
                await batcher.stop(force="false")
            for timeout in (-1, True, float("inf"), float("nan"), "1", 10**1000):
                with pytest.raises(ValueError, match="timeout"):
                    await batcher.stop(force=True, timeout=timeout)
            assert child.stats().state == "running"
            child.release.set()
            assert await request == 2
            assert await batcher.process(2) == 4
    finally:
        child.release.set()
        await batcher.stop(force=True)
        await asyncio.gather(request, return_exceptions=True)
