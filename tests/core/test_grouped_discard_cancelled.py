from __future__ import annotations

import asyncio

import pytest
from async_batcher import GroupedBatcher

from tests.core_helpers import GatedBatcher, wait_until


def grouped_children(discard=True, **options):
    children = {}

    def factory(key):
        children[key] = GatedBatcher(max_batch_size=1, concurrency=1, discard_cancelled=discard, **options)
        return children[key]

    return factory, children


@pytest.mark.asyncio
@pytest.mark.parametrize("discard", [False, True])
async def test_abandoned_queued_request_is_dropped_only_when_enabled(harness, discard):
    factory, children = grouped_children()
    grouped = GroupedBatcher(
        factory, group_key=lambda item: 0, max_pending_items=3, discard_cancelled=discard
    )
    running = harness.spawn(grouped.process(1))
    await wait_until(lambda: 0 in children)
    child = children[0]
    await child.started.get()
    abandoned, kept = (harness.spawn(grouped.process(item)) for item in (2, 3))
    await wait_until(lambda: child.stats().accepted == 3)
    abandoned.cancel()
    await asyncio.gather(abandoned, return_exceptions=True)
    await wait_until(lambda: grouped.pending_items == (2 if discard else 3))
    child.release.set()
    assert await asyncio.gather(running, kept) == [2, 6]
    await grouped.stop()
    assert child.batches == ([[1], [3]] if discard else [[1], [2], [3]])
    assert grouped.pending_items == 0


@pytest.mark.asyncio
async def test_dispatched_request_finishes_before_its_group_slot_is_reused(harness):
    factory, children = grouped_children()
    grouped = GroupedBatcher(factory, group_key=lambda item: item, max_groups=1, discard_cancelled=True)
    abandoned = harness.spawn(grouped.process(1))
    await wait_until(lambda: 1 in children)
    await children[1].started.get()
    abandoned.cancel()
    assert isinstance((await asyncio.gather(abandoned, return_exceptions=True))[0], asyncio.CancelledError)
    await wait_until(lambda: grouped.pending_items == 0)
    replacement = harness.spawn(grouped.process(2))
    await wait_until(lambda: children[1]._stop.is_set())
    assert 2 not in children and grouped.group_count == 1
    children[1].release.set()
    await wait_until(lambda: 2 in children)
    assert children[1].batches == [[1]]
    children[2].release.set()
    assert await replacement == 4
    await grouped.stop()


@pytest.mark.asyncio
async def test_abandoned_admission_wait_is_withdrawn(harness):
    factory, children = grouped_children(max_queue_size=1)
    grouped = GroupedBatcher(factory, group_key=lambda item: 0, discard_cancelled=True)
    running = harness.spawn(grouped.process(1))
    await wait_until(lambda: 0 in children)
    child = children[0]
    await child.started.get()
    queued = harness.spawn(grouped.process(2))
    await wait_until(lambda: child.stats().queued_items == 1)
    waiting = harness.spawn(grouped.process(3, wait_for_space=True))
    await wait_until(lambda: child.stats().admission_waiters == 1)
    waiting.cancel()
    await asyncio.gather(waiting, return_exceptions=True)
    await wait_until(lambda: child.stats().admission_waiters == 0 and grouped.pending_items == 2)
    child.release.set()
    assert await asyncio.gather(running, queued) == [2, 4]
    await grouped.stop()
    assert child.batches == [[1], [2]]


@pytest.mark.asyncio
async def test_cancellation_before_the_child_dispatches_never_runs_the_processor(harness):
    factory, children = grouped_children()
    grouped = GroupedBatcher(factory, group_key=lambda item: 0, discard_cancelled=True)
    caller = harness.spawn(grouped.process(1))
    await asyncio.sleep(0)  # The caller created its child task, which has not run yet.
    assert children[0].stats().accepted == 0
    caller.cancel()
    await asyncio.gather(caller, return_exceptions=True)
    await wait_until(lambda: grouped.pending_items == 0)
    await grouped.stop()
    assert children[0].batches == [] and children[0].stats().batches_dispatched == 0


@pytest.mark.asyncio
async def test_closing_a_grouped_stream_drops_its_queued_requests(harness):
    factory, children = grouped_children()
    grouped = GroupedBatcher(factory, group_key=lambda item: 0, discard_cancelled=True)
    stream = grouped.map([1, 2, 3], max_pending=3)
    consumer = harness.spawn(anext(stream))
    await wait_until(lambda: 0 in children and children[0].stats().accepted == 3)
    consumer.cancel()
    await asyncio.gather(consumer, return_exceptions=True)
    await stream.aclose()
    await wait_until(lambda: grouped.pending_items == 0)
    children[0].release.set()
    await grouped.stop()
    assert children[0].batches == [[1]]


@pytest.mark.asyncio
async def test_child_must_also_discard_cancelled_requests():
    factory, _ = grouped_children(discard=False)
    grouped = GroupedBatcher(factory, group_key=lambda item: 0, discard_cancelled=True)
    with pytest.raises(ValueError, match="discard_cancelled"):
        await grouped.process(1)
    assert grouped.group_count == grouped.pending_items == 0
    await grouped.stop()


def test_option_must_be_boolean():
    with pytest.raises(TypeError, match="discard_cancelled"):
        GroupedBatcher(grouped_children()[0], group_key=lambda item: 0, discard_cancelled=1)
