from __future__ import annotations

import asyncio
import gc
from contextvars import Context, ContextVar
from weakref import ref

import pytest
from async_batcher import AsyncBatcher, CoalescingBatcher, GroupedBatcher

from tests.core_helpers import wait_until


class Payload:
    pass


@pytest.mark.asyncio
@pytest.mark.parametrize("discard", [False, True])
async def test_idle_dispatcher_releases_completed_inputs_and_results(discard):
    async def process(batch):
        return [Payload() for _ in batch]

    async with AsyncBatcher.from_callable(process, max_batch_size=1, discard_cancelled=discard) as batcher:
        item = Payload()
        result = await batcher.process(item)
        submitted, returned = ref(item), ref(result)
        del item, result
        await asyncio.wait_for(batcher.flush(), 1)
        gc.collect()
        assert submitted() is None
        assert returned() is None
        assert await batcher.is_running()


@pytest.mark.asyncio
async def test_idle_collector_releases_last_skipped_queue_item():
    started = asyncio.Event()
    release = asyncio.Event()

    async def process(batch):
        started.set()
        await release.wait()

    async with AsyncBatcher.from_callable(process, max_batch_size=1, discard_cancelled=True) as batcher:
        first = asyncio.create_task(batcher.process(1))
        try:
            await asyncio.wait_for(started.wait(), 1)
            item = Payload()
            submitted = ref(item)
            skipped = asyncio.create_task(batcher.process(item))
            await wait_until(lambda: batcher.stats().queued_items == 1)
            skipped.cancel()
            await asyncio.gather(skipped, return_exceptions=True)
            del item, skipped
        finally:
            release.set()
        await asyncio.wait_for(first, 1)
        await asyncio.wait_for(batcher.flush(), 1)
        gc.collect()
        assert submitted() is None
        assert batcher.stats().cancelled == 1
        assert await batcher.is_running()


@pytest.mark.asyncio
@pytest.mark.parametrize("method", ["map", "map_outcomes"])
@pytest.mark.parametrize("ordered", [False, True])
async def test_slow_stream_does_not_keep_previously_yielded_payloads(method, ordered):
    reading = asyncio.Event()
    release = asyncio.Event()
    submitted = []

    async def source():
        yield Payload()
        reading.set()
        await release.wait()

    async def process(batch):
        submitted.append(ref(batch[0]))
        return [Payload()]

    async with AsyncBatcher.from_callable(process, max_batch_size=1) as batcher:
        stream = getattr(batcher, method)(source(), max_pending=1, ordered=ordered)
        first = await asyncio.wait_for(anext(stream), 1)
        returned = ref(first if method == "map" else first.result)
        del first
        next_item = asyncio.create_task(anext(stream))
        try:
            await asyncio.wait_for(reading.wait(), 1)
            await asyncio.wait_for(batcher.flush(), 1)
            gc.collect()
            assert submitted[0]() is None
            assert returned() is None
        finally:
            release.set()
            with pytest.raises(StopAsyncIteration):
                await asyncio.wait_for(next_item, 1)


@pytest.mark.asyncio
@pytest.mark.parametrize("grouped", [False, True])
async def test_service_context_releases_first_caller_metadata_while_idle(grouped):
    metadata = ContextVar("request_metadata", default=None)

    async def process(batch):
        assert metadata.get() is None
        return batch

    child = AsyncBatcher.from_callable(process, max_batch_size=1, processor_context=Context())
    batcher = GroupedBatcher(lambda _: child, group_key=str, idle_timeout=3600) if grouped else child
    async with batcher:
        token = metadata.set(Payload())
        try:
            caller_data = ref(metadata.get())
            assert await batcher.process(1) == 1
        finally:
            metadata.reset(token)
        await asyncio.wait_for(batcher.flush(), 1)
        gc.collect()
        assert caller_data() is None
        assert await child.is_running()


@pytest.mark.asyncio
@pytest.mark.parametrize("callback", ["item_cost", "group_key", "key"])
async def test_rejected_future_does_not_keep_caller_context_until_its_owner_finishes(harness, callback):
    metadata = ContextVar("rejected_metadata")
    borrowed = asyncio.get_running_loop().create_future()

    def invalid(_):
        return borrowed

    if callback == "item_cost":
        batcher = harness.create(max_batch_cost=1, item_cost=invalid)
    elif callback == "group_key":
        batcher = GroupedBatcher(lambda _: harness.create(), group_key=invalid)
    else:
        batcher = CoalescingBatcher(harness.create(), key=invalid)

    try:
        async with batcher:
            token = metadata.set(Payload())
            try:
                caller_data = ref(metadata.get())
                with pytest.raises(ValueError if callback == "item_cost" else TypeError):
                    await batcher.process(1)
            finally:
                metadata.reset(token)
        gc.collect()
        assert caller_data() is None
        assert not borrowed.done()
    finally:
        if not borrowed.done():
            borrowed.set_result(None)
