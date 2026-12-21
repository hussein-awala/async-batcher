from __future__ import annotations

import asyncio
import inspect
from contextvars import Context

import pytest
from async_batcher import AsyncBatcher, CoalescingBatcher, GroupedBatcher

from tests.core_helpers import GatedBatcher


@pytest.mark.asyncio
@pytest.mark.parametrize("refused", ["_drain", "_stop_groups", "_close_group", "stop"])
async def test_refused_cleanup_closes_coroutine_and_allows_retry(harness, refused):
    loop = asyncio.get_running_loop()
    previous = loop.get_task_factory()
    rejected = []

    def factory(loop, coroutine, **kwargs):
        if coroutine.__name__ == refused:
            rejected.append(coroutine)
            raise RuntimeError("cleanup refused")
        return asyncio.Task(coroutine, loop=loop, **kwargs)

    def child(key):
        return AsyncBatcher.from_callable(lambda items: items, max_batch_size=1)

    grouped = GroupedBatcher(child, group_key=str)
    joined = CoalescingBatcher(harness.create(), key=str)
    assert await grouped.process(1) == 1
    try:
        loop.set_task_factory(factory)
        with pytest.raises(RuntimeError, match="cleanup refused"):
            if refused == "_drain":
                await joined.aclose()
            else:
                await grouped.stop(force=refused == "stop")
        assert len(rejected) == 1
        assert inspect.getcoroutinestate(rejected[0]) == inspect.CORO_CLOSED
    finally:
        loop.set_task_factory(previous)
        for coroutine in rejected:
            coroutine.close()
        await grouped.stop()
        await joined.aclose()
    assert grouped.group_count == 0


@pytest.mark.asyncio
async def test_cancelled_drain_before_first_step_can_be_retried(harness):
    loop = asyncio.get_running_loop()
    previous = loop.get_task_factory()
    child = harness.create(GatedBatcher, max_batch_size=1)
    joined = CoalescingBatcher(child, key=str)
    request = harness.spawn(joined.process(1))

    def factory(loop, coroutine, **kwargs):
        task = asyncio.Task(coroutine, loop=loop, **kwargs)
        if coroutine.__name__ == "_drain":
            task.cancel()
        return task

    try:
        await asyncio.wait_for(child.started.get(), 1)
        loop.set_task_factory(factory)
        with pytest.raises(asyncio.CancelledError):
            await joined.aclose()
        assert not request.done()
    finally:
        loop.set_task_factory(previous)
        child.release.set()
    await asyncio.wait_for(joined.aclose(), 1)
    assert await request == 2
    assert joined.in_flight_keys == 0


@pytest.mark.asyncio
async def test_refusing_one_group_close_still_drains_all_schedulable_siblings():
    loop = asyncio.get_running_loop()
    previous = loop.get_task_factory()
    failure = RuntimeError("second group cleanup refused")
    scheduled = 0

    def refuse_second_close(loop, coroutine, **kwargs):
        nonlocal scheduled
        if coroutine.__name__ == "_close_group":
            scheduled += 1
            if scheduled == 2:
                raise failure
        return asyncio.Task(coroutine, loop=loop, **kwargs)

    async def echo(items):
        return items

    children = [AsyncBatcher.from_callable(echo, max_batch_size=1) for _ in range(3)]
    manager = GroupedBatcher(children.__getitem__, group_key=int)
    try:
        for index in range(3):
            assert await manager.process(index) == index
        loop.set_task_factory(refuse_second_close)
        with pytest.raises(RuntimeError, match="second group cleanup refused") as caught:
            await asyncio.wait_for(manager.stop(), 1)
        assert caught.value is failure
        assert manager.group_count == 1
        assert [await child.is_running() for child in children] == [False, True, False]
    finally:
        loop.set_task_factory(previous)
        await asyncio.wait_for(manager.stop(), 1)
    assert manager.group_count == 0
    assert not await children[1].is_running()


@pytest.mark.asyncio
@pytest.mark.parametrize("operation", ["stop", "flush", "aclose"])
async def test_nested_wrappers_reject_waits_on_an_active_parent_with_isolated_contexts(operation):
    async def parent(items):
        return [await inner.process(items[0])]

    async def child(items):
        if items == [1]:
            await asyncio.create_task(getattr(outer, operation)())
        return items

    def make(processor):
        return AsyncBatcher.from_callable(processor, max_batch_size=1, processor_context=Context())

    # Swap the order so both wrappers can be the ancestor at risk of
    # waiting on a request that needs this child to return first.
    borrowed = make(parent if operation == "aclose" else child)
    shared = CoalescingBatcher(borrowed, key=int)
    grouped_child = make(child if operation == "aclose" else parent)
    grouped = GroupedBatcher(lambda _: grouped_child, group_key=lambda _: 0)
    outer, inner = (shared, grouped) if operation == "aclose" else (grouped, shared)
    try:
        # Start the inner dispatcher outside the parent processor's context.
        assert await asyncio.wait_for(inner.process(0), 1) == 0
        with pytest.raises(RuntimeError, match=rf"{operation}\(\).*processor"):
            await asyncio.wait_for(outer.process(1), 1)
        assert await asyncio.wait_for(outer.process(2), 1) == 2
        assert grouped.pending_items == shared.waiting_callers == shared.in_flight_keys == 0
    finally:
        async with asyncio.timeout(2):
            await asyncio.gather(borrowed.stop(force=True), grouped.stop(force=True))
            await shared.aclose()
