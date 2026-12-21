from __future__ import annotations

import asyncio
import logging
import threading

import pytest
from async_batcher import AsyncBatcher, GroupedBatcher

from tests.core_helpers import wait_until

SECRET = "synthetic-private-value"


@pytest.mark.asyncio
@pytest.mark.parametrize("details", [False, True])
async def test_processor_log_policy_keeps_caller_exception(caplog, details):
    original = RuntimeError(SECRET)
    original.__cause__ = ValueError("private chained cause")

    async def fail(batch):
        raise original

    async with AsyncBatcher.from_callable(fail, max_batch_size=1, log_exceptions=details) as batcher:
        with caplog.at_level(logging.ERROR, logger="async_batcher.batcher"):
            with pytest.raises(RuntimeError) as caught:
                await batcher.process(1)
    assert caught.value is original
    assert "Error processing batch" in caplog.text
    assert (SECRET in caplog.text) is details
    assert ("private chained cause" in caplog.text) is details
    assert bool(caplog.records[-1].exc_info) is details


@pytest.mark.asyncio
@pytest.mark.parametrize("details", [False, True])
async def test_observer_failure_log_policy_does_not_change_result(caplog, details):
    def observe(event):
        raise ValueError(SECRET)

    async with AsyncBatcher.from_callable(
        lambda batch: batch, max_batch_size=1, on_batch=observe, log_exceptions=details
    ) as batcher:
        with caplog.at_level(logging.ERROR, logger="async_batcher.batcher"):
            assert await batcher.process(7) == 7
            await batcher.stop()
    assert "Error in on_batch callback" in caplog.text
    assert (SECRET in caplog.text) is details


@pytest.mark.asyncio
@pytest.mark.parametrize("details", [False, True])
async def test_group_cleanup_failure_uses_manager_log_policy(caplog, details):
    class Child(AsyncBatcher):
        fail = True

        async def process_batch(self, batch):
            return batch

        async def stop(self, *args, **kwargs):
            if self.fail:
                raise RuntimeError(SECRET)
            await super().stop(*args, **kwargs)

    child = Child(max_batch_size=1, log_exceptions=False)
    manager = GroupedBatcher(
        lambda key: child, group_key=lambda item: item, idle_timeout=0, log_exceptions=details
    )
    try:
        with caplog.at_level(logging.ERROR, logger="async_batcher.grouped"):
            assert await manager.process(1) == 1
            await wait_until(lambda: "Error stopping an idle batch group" in caplog.text)
        assert (SECRET in caplog.text) is details
    finally:
        child.fail = False
        await asyncio.wait_for(manager.stop(), 1)


@pytest.mark.parametrize("value", [None, 0, "no"])
def test_invalid_logging_policy_is_rejected(value):
    with pytest.raises(TypeError, match="log_exceptions"):
        AsyncBatcher.from_callable(lambda batch: batch, log_exceptions=value)
    with pytest.raises(TypeError, match="log_exceptions"):
        GroupedBatcher(lambda key: None, group_key=lambda item: item, log_exceptions=value)


@pytest.mark.asyncio
@pytest.mark.parametrize("details", [False, True])
async def test_late_callable_cleanup_respects_log_policy(caplog, details):
    started = threading.Event()
    release = threading.Event()
    closed = asyncio.Event()

    class BrokenCleanup:
        def __await__(self):
            raise AssertionError("late result must not be started")

        def close(self):
            closed.set()
            raise ValueError(SECRET)

    def process(items):
        started.set()
        assert release.wait(5)
        return BrokenCleanup()

    batcher = AsyncBatcher.from_callable(process, max_batch_size=1, log_exceptions=details)
    request = asyncio.create_task(batcher.process(1))
    try:
        await wait_until(started.is_set)
        await asyncio.wait_for(batcher.stop(force=True), 1)
        with pytest.raises(asyncio.CancelledError):
            await request
    finally:
        release.set()
        await batcher.stop(force=True)
        await asyncio.gather(request, return_exceptions=True)

    await asyncio.wait_for(closed.wait(), 1)
    assert "Error closing a late callable result" in caplog.text
    assert (SECRET in caplog.text) is details
    assert bool(caplog.records[-1].exc_info) is details


@pytest.mark.asyncio
@pytest.mark.parametrize("details", [False, True])
async def test_refused_idle_cleanup_obeys_log_policy_and_remains_retryable(caplog, details):
    loop = asyncio.get_running_loop()
    previous_factory = loop.get_task_factory()
    previous_handler = loop.get_exception_handler()
    refused = asyncio.Event()
    unhandled = []

    def refuse_cleanup(loop, coroutine, **kwargs):
        if coroutine.__name__ == "_close_group":
            refused.set()
            raise RuntimeError(SECRET)
        return asyncio.Task(coroutine, loop=loop, **kwargs)

    async def echo(items):
        return items

    child = AsyncBatcher.from_callable(echo, max_batch_size=1)
    grouped = GroupedBatcher(lambda key: child, group_key=str, idle_timeout=0, log_exceptions=details)
    try:
        loop.set_exception_handler(lambda loop, context: unhandled.append(context))
        loop.set_task_factory(refuse_cleanup)
        assert await grouped.process(1) == 1
        await asyncio.wait_for(refused.wait(), 1)
        assert grouped.group_count == 1
        assert not unhandled
        assert "Error stopping an idle batch group" in caplog.text
        assert (SECRET in caplog.text) is details
    finally:
        loop.set_task_factory(previous_factory)
        loop.set_exception_handler(previous_handler)
        await asyncio.wait_for(grouped.stop(), 1)
    assert grouped.group_count == 0
    assert not await child.is_running()


@pytest.mark.asyncio
@pytest.mark.parametrize("details", [False, True])
async def test_failed_automatic_dispatcher_is_observed_before_restart(details, caplog):
    import gc

    loop = asyncio.get_running_loop()
    previous_factory = loop.get_task_factory()
    previous_handler = loop.get_exception_handler()
    unhandled = []

    def refuse_worker(loop, coroutine, **kwargs):
        if coroutine.__name__ == "_batch_run":
            raise RuntimeError(SECRET)
        return asyncio.Task(coroutine, loop=loop, **kwargs)

    async def echo(items):
        return items

    batcher = AsyncBatcher.from_callable(echo, max_batch_size=1, log_exceptions=details)
    try:
        loop.set_exception_handler(lambda loop, context: unhandled.append(context))
        loop.set_task_factory(refuse_worker)
        with pytest.raises(asyncio.CancelledError):
            await asyncio.wait_for(batcher.process(1), 1)
        loop.set_task_factory(previous_factory)
        assert await asyncio.wait_for(batcher.process(2), 1) == 2
        gc.collect()
        assert not unhandled
        assert "Error running batch dispatcher" in caplog.text
        assert (SECRET in caplog.text) is details
    finally:
        loop.set_task_factory(previous_factory)
        loop.set_exception_handler(previous_handler)
        await batcher.stop(force=True)
