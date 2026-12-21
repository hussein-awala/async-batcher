from __future__ import annotations

import asyncio

import pytest

from tests.core_helpers import wait_until


@pytest.mark.asyncio
async def test_later_arrival_does_not_restart_queue_deadline(harness, monkeypatch):
    loop = asyncio.get_running_loop()
    clock = loop.time
    offset = 0
    # Keep the clock ticking so a broken dispatcher still hits the test timeout.
    monkeypatch.setattr(loop, "time", lambda: clock() + offset)
    batcher = harness.create(max_batch_size=10, max_queue_time=3600)

    def collected(count):
        stats = batcher.stats()
        return stats.accepted == count and stats.queued_items == 0

    first = harness.submit(batcher, 1)[0]
    await wait_until(lambda: collected(1))
    offset = 1800
    second = harness.submit(batcher, 2)[0]
    await wait_until(lambda: collected(2))
    assert batcher.stats().batches_dispatched == 0

    # Expire the original deadline while a restarted one would still be far away.
    offset = 3600
    assert await asyncio.wait_for(asyncio.gather(first, second), timeout=2) == [2, 4]
    assert batcher.batches == [[1, 2]]
