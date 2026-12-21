from __future__ import annotations

import asyncio
import gc
from weakref import ref

import pytest
from async_batcher import AsyncBatcher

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
