from __future__ import annotations

import asyncio
import threading
from concurrent.futures import ThreadPoolExecutor
from random import Random

import pytest
from async_batcher import AsyncBatcher, Capacity, CapacityShare, GroupedBatcher
from async_batcher.capacity import _CapacityLease
from async_batcher.replay.clock import run_virtual

from tests.core_helpers import GatedBatcher, wait_until


def now():
    return asyncio.get_running_loop().time()


def assert_idle(capacity):
    assert capacity.active == capacity.waiting == 0
    assert not capacity._waiting


@pytest.mark.parametrize(
    ("options", "message"),
    [
        ({"max_concurrent": 0}, "max_concurrent"),
        ({"max_concurrent": True}, "max_concurrent"),
        ({"requests_per_minute": 0}, "requests_per_minute"),
        ({"units_per_minute": float("inf")}, "units_per_minute"),
        ({"units_per_minute": "5"}, "units_per_minute"),
        ({"units_per_minute": 10**400}, "units_per_minute"),
        ({"burst_seconds": -1}, "burst_seconds"),
    ],
)
def test_invalid_limits(options, message):
    with pytest.raises(ValueError, match=message):
        Capacity(**options)
    if "burst_seconds" not in options:
        with pytest.raises(ValueError, match=message):
            Capacity().share(**options)


def test_invalid_share_and_batcher_options():
    with pytest.raises(TypeError, match="priority"):
        Capacity().share(priority=1.5)
    with pytest.raises(TypeError, match="CapacityShare"):
        AsyncBatcher.from_callable(list, capacity=Capacity())
    for share in (Capacity(units_per_minute=1).share(), Capacity().share(units_per_minute=1)):
        with pytest.raises(ValueError, match="item_cost"):
            AsyncBatcher.from_callable(list, capacity=share)


@pytest.mark.asyncio
@pytest.mark.parametrize("units", [-1, float("nan"), True, None])
async def test_invalid_units_reserve_nothing(units):
    capacity = Capacity(max_concurrent=1)
    with pytest.raises(ValueError, match="units"):
        async with capacity.share().slot(units):
            pass
    assert_idle(capacity)


@pytest.mark.asyncio
async def test_batchers_share_slots_and_waiting_batches_keep_filling(harness):
    capacity = Capacity(max_concurrent=1)
    first = harness.create(GatedBatcher, max_queue_time=0, capacity=capacity.share())
    second = harness.create(GatedBatcher, max_queue_time=0, max_batch_size=3, capacity=capacity.share())
    running = harness.submit(first, 1)
    await first.started.get()
    waiting = harness.submit(second, 1)
    await wait_until(lambda: capacity.waiting == 1)
    waiting += harness.submit(second, 2, 3, 4)
    await wait_until(lambda: second.stats().accepted == 4)
    assert second.started.empty() and capacity.active == 1
    second.release.set()
    first.release.set()
    await asyncio.gather(*running, *waiting)
    assert second.batches == [[1, 2, 3], [4]]
    await wait_until(lambda: capacity.active == 0)
    assert_idle(capacity)


@pytest.mark.asyncio
async def test_idle_batcher_holds_no_slot(harness):
    capacity = Capacity(max_concurrent=1)
    idle = harness.create(capacity=capacity.share())
    assert await idle.process(1) == 2
    await wait_until(lambda: capacity.active == 0)
    assert await idle.is_running()
    busy = harness.create(capacity=capacity.share())
    assert await asyncio.wait_for(busy.process(2), 1) == 4


@pytest.mark.asyncio
async def test_collection_window_holds_no_slot(harness):
    capacity = Capacity(max_concurrent=1)
    collecting = harness.create(max_queue_time=3600, capacity=capacity.share())
    partial = harness.submit(collecting, 1)
    await wait_until(lambda: collecting.stats().accepted == 1 and collecting.stats().queued_items == 0)
    assert capacity.active == capacity.waiting == 0
    await collecting.stop()
    assert await partial[0] == 2


@pytest.mark.asyncio
async def test_topping_up_respects_cost_and_flush_boundaries(harness):
    events = []
    capacity = Capacity(max_concurrent=1)
    holder = capacity.share()
    batcher = harness.create(
        max_queue_time=0,
        max_batch_cost=5,
        item_cost=lambda item: item,
        capacity=capacity.share(),
        on_batch=events.append,
    )
    async with holder.slot():
        requests = harness.submit(batcher, 2)
        await wait_until(lambda: capacity.waiting == 1)
        requests += harness.submit(batcher, 1)
        await wait_until(lambda: batcher.stats().accepted == 2)
        flushing = harness.spawn(batcher.flush())
        await wait_until(lambda: bool(batcher._flush_targets))
        requests += harness.submit(batcher, 1, 4, 1)
        await wait_until(lambda: batcher.stats().accepted == 5)
    await flushing
    await asyncio.gather(*requests)
    assert batcher.batches == [[2, 1], [1, 4], [1]]
    assert [(event.cost, event.dispatch_reason) for event in events[:2]] == [(3, "flush"), (5, "cost")]


@pytest.mark.asyncio
async def test_priority_goes_first_and_equal_shares_take_turns():
    capacity = Capacity(max_concurrent=1)
    order = []

    async def call(name, share):
        async with share.slot():
            order.append(name)

    first, second = capacity.share(priority=1), capacity.share(priority=1)
    urgent = capacity.share(priority=0)
    async with asyncio.TaskGroup() as group:
        async with first.slot():
            for name, share in (("a", first), ("a", first), ("a", first), ("b", second), ("urgent", urgent)):
                group.create_task(call(name, share))
            await wait_until(lambda: capacity.waiting == 5)
            assert (first.waiting, second.waiting, first.active) == (3, 1, 1)
    assert order == ["urgent", "b", "a", "a", "a"]
    assert_idle(capacity)


@pytest.mark.asyncio
async def test_background_limit_keeps_a_slot_free_for_urgent_work(harness):
    capacity = Capacity(max_concurrent=2)
    imports = harness.create(
        GatedBatcher,
        max_batch_size=1,
        concurrency=4,
        capacity=capacity.share(priority=1, max_concurrent=1),
    )
    queries = harness.create(max_queue_time=0, capacity=capacity.share())
    background = harness.submit(imports, 1, 2, 3)
    await imports.started.get()
    await wait_until(lambda: capacity.waiting >= 1)
    assert await asyncio.wait_for(queries.process(5), 1) == 10
    assert imports.max_active == 1
    imports.release.set()
    await asyncio.gather(*background)


@pytest.mark.asyncio
async def test_cancelled_waiters_and_granted_waiters_return_capacity():
    capacity = Capacity(max_concurrent=1)
    share = capacity.share()

    async def call():
        async with share.slot():
            pass

    async with share.slot():
        waiting, granted = (asyncio.create_task(call()) for _ in range(2))
        await wait_until(lambda: capacity.waiting == 2)
        waiting.cancel()
        await asyncio.gather(waiting, return_exceptions=True)
        assert capacity.waiting == 1
    # Leaving the slot granted it, but the task has not resumed yet.
    assert capacity.active == 1
    granted.cancel()
    await asyncio.gather(granted, return_exceptions=True)
    assert_idle(capacity)


@pytest.mark.asyncio
async def test_release_skips_a_waiter_cancelled_in_the_same_step():
    capacity = Capacity(max_concurrent=1)
    share = capacity.share()
    done = []

    async def call(name):
        async with share.slot():
            done.append(name)

    async with share.slot():
        cancelled, kept = asyncio.create_task(call("cancelled")), asyncio.create_task(call("kept"))
        await wait_until(lambda: capacity.waiting == 2)
        cancelled.cancel()
    await asyncio.gather(cancelled, kept, return_exceptions=True)
    assert done == ["kept"]
    assert_idle(capacity)


@pytest.mark.asyncio
@pytest.mark.parametrize("force", [False, True])
async def test_stop_while_waiting_drains_or_withdraws_and_restarts(harness, force):
    capacity = Capacity(max_concurrent=1)
    batcher = harness.create(max_queue_time=0, capacity=capacity.share())
    holder = capacity.share()
    async with holder.slot():
        request = harness.submit(batcher, 1)[0]
        await wait_until(lambda: capacity.waiting == 1)
        stopping = harness.spawn(batcher.stop(force=force))
        if force:
            await asyncio.wait_for(stopping, 1)
            assert capacity.waiting == 0
    await asyncio.wait_for(stopping, 1)
    result = (await asyncio.gather(request, return_exceptions=True))[0]
    assert isinstance(result, asyncio.CancelledError) if force else result == 2
    assert_idle(capacity)
    assert await batcher.process(2) == 4


@pytest.mark.asyncio
async def test_batch_abandoned_while_waiting_returns_its_slot_and_charge(harness):
    capacity = Capacity(max_concurrent=1, requests_per_minute=1, units_per_minute=1, burst_seconds=120)
    share = capacity.share()
    batcher = harness.create(
        max_queue_time=0,
        max_batch_cost=10,
        item_cost=lambda item: item,
        discard_cancelled=True,
        capacity=share,
    )
    async with capacity.share().slot():
        requests = harness.submit(batcher, 4, 5)
        await wait_until(lambda: capacity.waiting == 1)
        before = capacity._requests.ready_at, capacity._units.ready_at
        for request in requests:
            request.cancel()
        await asyncio.gather(*requests, return_exceptions=True)
    await asyncio.wait_for(batcher.flush(), 1)
    await wait_until(lambda: capacity.active == 0)
    assert batcher.batches == []
    assert capacity._requests.ready_at == pytest.approx(before[0], abs=0.5)
    assert share._units.ready_at == float("-inf")
    assert_idle(capacity)


class ThreadBatcher(AsyncBatcher[int, int]):
    def __init__(self, processor, **kwargs):
        super().__init__(**kwargs)
        self.processor = processor

    def process_batch(self, batch):
        return self.processor(batch)


@pytest.mark.asyncio
@pytest.mark.parametrize("create", [ThreadBatcher, AsyncBatcher.from_callable])
async def test_forced_stop_keeps_the_slot_until_its_thread_ends(create):
    capacity = Capacity(max_concurrent=1)
    started, release = threading.Event(), threading.Event()

    def processor(items):
        started.set()
        release.wait(5)
        return items

    with ThreadPoolExecutor(1) as executor:
        batcher = create(processor, executor=executor, capacity=capacity.share())
        request = asyncio.create_task(batcher.process(1))
        assert await asyncio.to_thread(started.wait, 5)
        await batcher.stop(force=True)
        assert capacity.active == 1
        release.set()
        await asyncio.to_thread(executor.submit(int).result, 5)
        await wait_until(lambda: capacity.active == 0)
    await asyncio.gather(request, return_exceptions=True)


@pytest.mark.asyncio
@pytest.mark.parametrize("create", [ThreadBatcher, AsyncBatcher.from_callable])
async def test_forced_stop_before_the_thread_starts_settles_the_slot(create):
    capacity = Capacity(max_concurrent=1)
    release = threading.Event()
    calls = []

    def processor(items):
        calls.append(items)
        # The slot must still be held if this thread runs at all.
        assert capacity.active == 1
        return items

    with ThreadPoolExecutor(1) as executor:
        blocker = executor.submit(release.wait, 5)
        batcher = create(processor, executor=executor, capacity=capacity.share())
        request = asyncio.create_task(batcher.process(1))
        await wait_until(lambda: batcher.stats().in_flight_items == 1 and executor._work_queue.qsize() == 1)
        await batcher.stop(force=True)
        release.set()
        assert await asyncio.to_thread(blocker.result, 5)
        await asyncio.to_thread(executor.submit(int).result, 5)
        await wait_until(lambda: capacity.active == 0)
    await asyncio.gather(request, return_exceptions=True)
    # A subclass method is withdrawn; from_callable() lets its function run later, as without capacity.
    assert calls == ([] if create is ThreadBatcher else [[1]])


@pytest.mark.asyncio
@pytest.mark.parametrize("stop_first", [False, True])
async def test_forced_stop_keeps_the_slot_until_a_returned_future_settles(stop_first):
    capacity = Capacity(max_concurrent=1)
    backend = asyncio.get_running_loop().create_future()
    started, release = threading.Event(), threading.Event()

    def processor(items):
        started.set()
        release.wait(5)
        return backend

    batcher = AsyncBatcher.from_callable(processor, capacity=capacity.share())
    request = asyncio.create_task(batcher.process(1))
    assert await asyncio.to_thread(started.wait, 5)
    if not stop_first:
        release.set()
        await wait_until_waiting_on(backend)
    await batcher.stop(force=True)
    release.set()
    await wait_until_waiting_on(backend)
    assert capacity.active == 1
    backend.set_result([1])
    await wait_until(lambda: capacity.active == 0)
    await asyncio.gather(request, return_exceptions=True)


async def wait_until_waiting_on(future):
    async with asyncio.timeout(5):
        while not future._callbacks:
            await asyncio.sleep(0.001)


@pytest.mark.asyncio
@pytest.mark.parametrize("create", [ThreadBatcher, AsyncBatcher.from_callable])
async def test_forced_stop_refunds_a_batch_that_never_reached_its_processor(create):
    capacity = Capacity(max_concurrent=1, requests_per_minute=1, units_per_minute=1, burst_seconds=0)
    calls = []
    batcher = create(
        calls.append,
        max_queue_time=0,
        max_batch_cost=100,
        item_cost=lambda item: item,
        capacity=capacity.share(),
    )
    request = asyncio.create_task(batcher.process(100))
    while not batcher._running_batches:
        await asyncio.sleep(0)
    # The worker is scheduled, but has not taken its first step.
    assert capacity.active == 1
    await batcher.stop(force=True)
    await asyncio.gather(request, return_exceptions=True)
    assert calls == []
    async with asyncio.timeout(1), capacity.share().slot(1):
        pass
    assert_idle(capacity)


@pytest.mark.asyncio
async def test_failed_batches_release_their_slot(harness):
    capacity = Capacity(max_concurrent=1)

    def fail(items):
        raise ValueError("backend")

    batcher = AsyncBatcher.from_callable(fail, capacity=capacity.share())
    for _ in range(2):
        with pytest.raises(ValueError, match="backend"):
            await asyncio.wait_for(batcher.process(1), 1)
    await batcher.stop()
    assert_idle(capacity)


@pytest.mark.asyncio
async def test_grouped_children_share_one_limit(harness):
    capacity = Capacity(max_concurrent=2)
    share = capacity.share()
    active = peak = 0

    async def processor(items):
        nonlocal active, peak
        active += 1
        peak = max(peak, active)
        await asyncio.sleep(0)
        active -= 1
        return items

    async with GroupedBatcher(
        lambda key: AsyncBatcher.from_callable(processor, max_queue_time=0, capacity=share),
        group_key=lambda item: item,
    ) as grouped:
        assert await asyncio.gather(*(grouped.process(item) for item in range(8))) == list(range(8))
    assert peak == 2
    assert_idle(capacity)


def test_capacity_belongs_to_one_loop():
    capacity = Capacity()
    share = capacity.share()

    async def use(batcher):
        try:
            return await batcher.process(1)
        finally:
            await batcher.stop()

    def batcher():
        return AsyncBatcher.from_callable(list, capacity=share)

    assert asyncio.run(use(batcher())) == 1
    other = batcher()
    with pytest.raises(RuntimeError, match="same event loop"):
        asyncio.run(other.process(1))
    assert other.stats().accepted == 0


def test_pause_needs_a_loop_before_first_use():
    with pytest.raises(RuntimeError, match="event loop"):
        Capacity().pause(1)


def test_request_rate_spaces_calls_and_allows_the_configured_burst():
    async def starts(burst):
        share = Capacity(requests_per_minute=60, burst_seconds=burst).share()
        times = []
        for _ in range(4):
            async with share.slot():
                times.append(now())
        return times

    assert run_virtual(starts(0)) == pytest.approx([0, 1, 2, 3])
    assert run_virtual(starts(2)) == pytest.approx([0, 0, 0, 1])


def test_units_are_owed_after_a_large_batch():
    async def main():
        capacity = Capacity(units_per_minute=60, burst_seconds=0)
        times = []

        async def processor(items):
            times.append((now(), items))
            return items

        async with AsyncBatcher.from_callable(
            processor,
            max_queue_time=0,
            max_batch_cost=10,
            item_cost=lambda item: item,
            concurrency=4,
            capacity=capacity.share(),
        ) as batcher:
            await asyncio.gather(*(batcher.process(item) for item in (6, 7, 1)))
        assert_idle(capacity)
        return times

    assert run_virtual(main()) == [(0, [6]), (pytest.approx(6), [7, 1])]


def test_items_added_while_waiting_are_charged():
    async def main():
        capacity = Capacity(units_per_minute=60, burst_seconds=0)
        share = capacity.share()
        async with share.slot(5):
            pass

        async def processor(items):
            return items

        async with AsyncBatcher.from_callable(
            processor, max_queue_time=0, max_batch_cost=10, item_cost=lambda item: item, capacity=share
        ) as batcher:
            first = asyncio.create_task(batcher.process(2))
            await wait_until(lambda: capacity.waiting == 1)
            await asyncio.gather(first, batcher.process(4))
        async with share.slot(1):
            return now()

    assert run_virtual(main()) == pytest.approx(5 + 2 + 4)


def test_refund_never_erases_the_debt_of_newer_calls():
    async def main():
        capacity = Capacity(units_per_minute=60, burst_seconds=0)
        share = capacity.share()

        async def lease(units):
            return _CapacityLease(share, asyncio.get_running_loop(), await share._acquire(units))

        # Spent entirely by waiting: a refund must not help anyone.
        expired = await lease(100)
        newer = await lease(100)
        assert now() == pytest.approx(100)
        expired.release()
        assert capacity._units.ready_at == pytest.approx(200)
        # Partly spent: only the remainder comes back, once.
        await asyncio.sleep(40)
        newer.release()
        assert capacity._units.ready_at == pytest.approx(now())
        # Two debts on top of each other, refunded at different times.
        capacity._units._burst = 1000
        first, second, third = await lease(100), await lease(100), await lease(100)
        end = now() + 300 - 1000
        first.release()
        assert capacity._units.ready_at == pytest.approx(end - 100)
        await asyncio.sleep(80)
        second.release()
        assert capacity._units.ready_at == pytest.approx(end - 120)
        third.start()
        third.release()
        assert_idle(capacity)

    run_virtual(main())


def test_share_rate_leaves_allowance_for_other_shares():
    async def main():
        capacity = Capacity(units_per_minute=600, burst_seconds=5)
        imports = capacity.share(priority=1, units_per_minute=480)
        queries = capacity.share()
        delays = []

        async def background():
            for _ in range(20):
                async with imports.slot(40):
                    pass

        running = asyncio.create_task(background())
        for _ in range(60):
            await asyncio.sleep(1)
            started = now()
            async with queries.slot(1):
                delays.append(now() - started)
        await running
        return max(delays), now()

    delay, finished = run_virtual(main())
    assert delay == 0
    # Twenty calls of 40 units at 480 per minute start five seconds apart.
    assert finished == pytest.approx(95)


def test_pause_delays_every_share_and_is_never_shortened():
    async def main():
        capacity = Capacity(max_concurrent=4)
        first, second = capacity.share(), capacity.share()
        times = []

        async def call(share):
            async with share.slot():
                times.append(now())

        async with first.slot():
            second.pause(10)
            waiting = [asyncio.create_task(call(share)) for share in (first, second)]
            await asyncio.sleep(1)
            capacity.pause(2)
            await asyncio.sleep(1)
            capacity.pause(20)
        await asyncio.gather(*waiting)
        return times

    assert run_virtual(main()) == pytest.approx([22, 22])


def test_retries_charge_without_a_second_slot_and_go_first():
    async def main():
        capacity = Capacity(max_concurrent=1, requests_per_minute=60, burst_seconds=0)
        share = capacity.share(priority=5)
        attempts = []

        async def processor(items):
            attempts.append((now(), items))
            if len(attempts) == 1:
                share.pause(3)
                await share.charge()
                attempts.append((now(), items))
            return items

        async with AsyncBatcher.from_callable(
            processor, max_batch_size=1, max_queue_time=0, concurrency=2, capacity=share
        ) as batcher:
            await asyncio.gather(batcher.process("a"), batcher.process("b"))
        assert_idle(capacity)
        return attempts

    assert run_virtual(main()) == [(0, ["a"]), (pytest.approx(3), ["a"]), (pytest.approx(4), ["b"])]


def test_cancelled_retry_wait_charges_nothing():
    async def main():
        capacity = Capacity(max_concurrent=1)
        share = capacity.share()
        async with share.slot():
            capacity.pause(5)
            with pytest.raises(TimeoutError):
                async with asyncio.timeout(1):
                    await share.charge()
            assert (capacity.active, capacity.waiting) == (1, 0)
        assert_idle(capacity)

    run_virtual(main())


@pytest.mark.asyncio
async def test_synchronous_processor_can_pause_from_its_thread():
    capacity = Capacity()
    share = capacity.share()

    def processor(items):
        capacity.pause(3600)
        return items

    async with AsyncBatcher.from_callable(processor, capacity=share) as batcher:
        assert await batcher.process(1) == 1
    with pytest.raises(TimeoutError):
        async with asyncio.timeout(0.01), share.slot():
            pass
    assert_idle(capacity)
    assert isinstance(share, CapacityShare)


@pytest.mark.parametrize("seed", range(20))
def test_random_cancellation_pauses_and_stops_never_leak_or_exceed_limits(seed):
    async def main():
        random = Random(seed)
        capacity = Capacity(max_concurrent=3, requests_per_minute=6000, units_per_minute=60_000)
        # Both background batchers use one share, so its limit spans them.
        shares = [capacity.share(), capacity.share(priority=1, max_concurrent=2)]
        running = {"all": 0, 0: 0, 1: 0}
        starts = []
        peaks = []

        def create(key):
            async def processor(items):
                starts.append((now(), sum(items)))
                for name in ("all", key):
                    running[name] += 1
                try:
                    peaks.append((running["all"], running[1]))
                    await asyncio.sleep(random.random() / 20)
                    if random.random() < 0.1:
                        capacity.pause(0.05)
                        await share.charge(1)
                        starts.append((now(), 1))
                    if random.random() < 0.1:
                        raise ValueError("backend")
                    return items
                finally:
                    for name in ("all", key):
                        running[name] -= 1

            share = shares[key]
            return AsyncBatcher.from_callable(
                processor,
                max_queue_time=0.005,
                max_batch_cost=20,
                item_cost=lambda item: item,
                concurrency=3,
                discard_cancelled=bool(seed % 2),
                capacity=share,
            )

        batchers = [create(0), create(1), create(1)]
        requests = []
        for _ in range(300):
            await asyncio.sleep(random.random() / 200)
            requests.append(asyncio.create_task(random.choice(batchers).process(random.randint(0, 9))))
            if random.random() < 0.2:
                random.choice(requests).cancel()
            if random.random() < 0.01:
                await random.choice(batchers).stop(force=random.random() < 0.5)
        for batcher in batchers:
            await asyncio.wait_for(batcher.stop(), 60)
        await asyncio.gather(*requests, return_exceptions=True)
        assert_idle(capacity)
        assert running == {"all": 0, 0: 0, 1: 0}
        assert max(total for total, _ in peaks) <= 3
        assert max(background for _, background in peaks) == 2
        # One second of burst, plus the calls that started before their cost was known.
        elapsed = starts[-1][0] - starts[0][0]
        assert len(starts) <= 100 * (elapsed + 1) + 3
        assert sum(units for _, units in starts) <= 1000 * (elapsed + 1) + 60

    run_virtual(main())
