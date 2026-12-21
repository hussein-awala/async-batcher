from __future__ import annotations

import asyncio

import pytest

from tests.core_helpers import RecordingBatcher, wait_until


@pytest.mark.asyncio
@pytest.mark.parametrize("force", [False, True])
@pytest.mark.parametrize(
    "eager",
    [
        False,
        pytest.param(
            True,
            marks=pytest.mark.skipif(
                not hasattr(asyncio, "eager_task_factory"), reason="Requires Python 3.12+"
            ),
        ),
    ],
)
async def test_direct_run_shutdown_does_not_wait_for_its_callers_remaining_work(force, eager):
    batcher = RecordingBatcher(max_batch_size=1)
    run_returned = asyncio.Event()
    allow_caller_finish = asyncio.Event()

    async def caller():
        try:
            await batcher.run()
        except asyncio.CancelledError:
            if not force:
                raise
        run_returned.set()
        await allow_caller_finish.wait()

    loop = asyncio.get_running_loop()
    previous_factory = loop.get_task_factory()
    if eager:
        loop.set_task_factory(asyncio.eager_task_factory)
    calling = asyncio.create_task(caller())
    stopping = None
    try:
        await wait_until(lambda: batcher._is_running.is_set())
        stopping = asyncio.create_task(batcher.stop(force=force))
        await asyncio.wait_for(run_returned.wait(), timeout=1)
        assert not calling.done()
        await asyncio.wait_for(asyncio.shield(stopping), timeout=1)
        assert not calling.done()
        assert not await batcher.is_running()
        assert await asyncio.wait_for(batcher.process(3), timeout=1) == 6
    finally:
        allow_caller_finish.set()
        tasks = [calling]
        if stopping is not None:
            tasks.append(stopping)
        try:
            await asyncio.wait_for(asyncio.gather(*tasks, return_exceptions=True), timeout=2)
            await asyncio.wait_for(batcher.stop(force=True), timeout=1)
        finally:
            loop.set_task_factory(previous_factory)


@pytest.mark.asyncio
async def test_cancelled_automatic_dispatcher_before_first_step_does_not_replay_requests():
    loop = asyncio.get_running_loop()
    previous = loop.get_task_factory()
    batcher = RecordingBatcher(max_batch_size=1)

    def cancel_dispatcher(loop, coroutine, **kwargs):
        task = asyncio.Task(coroutine, loop=loop, **kwargs)
        if coroutine.__name__ == "_run":
            task.cancel()
        return task

    try:
        loop.set_task_factory(cancel_dispatcher)
        request = asyncio.create_task(batcher.process(1))
        with pytest.raises(asyncio.CancelledError):
            await asyncio.wait_for(asyncio.shield(request), 1)
        loop.set_task_factory(previous)
        assert batcher.stats().state == "stopped"
        assert batcher.stats().pending_items == batcher.stats().queued_items == 0
        await asyncio.wait_for(batcher.stop(), 1)
        assert await asyncio.wait_for(batcher.process(2), 1) == 4
        assert batcher.batches == [[2]]
    finally:
        loop.set_task_factory(previous)
        await batcher.stop(force=True)
        await asyncio.gather(request, return_exceptions=True)


@pytest.mark.asyncio
async def test_cancelling_public_run_during_queue_wakeup_aborts_partial_batch(harness):
    batcher = harness.create(max_batch_size=3, max_queue_time=60)
    owner = harness.spawn(batcher.run())
    await wait_until(batcher._is_running.is_set)
    first = harness.submit(batcher, 1)[0]
    await wait_until(lambda: batcher.stats().accepted == 1 and batcher.stats().queued_items == 0)

    second = harness.submit(batcher, 2)[0]
    # Let the second submission wake the queue waiter, then cancel the owner
    # before a separate wait_for task can hand control back to the dispatcher.
    loop = asyncio.get_running_loop()
    loop.call_soon(loop.call_soon, owner.cancel)
    with pytest.raises(asyncio.CancelledError):
        await asyncio.wait_for(asyncio.shield(owner), 1)
    results = await asyncio.wait_for(asyncio.gather(first, second, return_exceptions=True), 1)
    assert all(isinstance(result, asyncio.CancelledError) for result in results)
    assert batcher.stats().state == "stopped"
    assert batcher.stats().pending_items == batcher.stats().queued_items == 0
    assert batcher.batches == []

    restarted = harness.submit(batcher, 3, 4, 5)
    assert await asyncio.wait_for(asyncio.gather(*restarted), 1) == [6, 8, 10]
    assert batcher.batches == [[3, 4, 5]]
