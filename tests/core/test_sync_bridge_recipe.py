from __future__ import annotations

import asyncio
import threading
import time
from concurrent.futures import ThreadPoolExecutor
from contextlib import asynccontextmanager

import pytest
from async_batcher import AsyncBatcher, QueueFullException
from examples.recipes.sync_bridge import BatcherThread, main

WAIT = 5


def wait_for(condition):
    deadline = time.monotonic() + WAIT
    while not condition():
        assert time.monotonic() < deadline
        time.sleep(0.001)


def test_threads_share_batches_and_each_gets_its_own_result():
    threads, batches = 8, []
    together = threading.Barrier(threads)

    async def double(values):
        batches.append(len(values))
        return [ValueError(value) if value == 3 else value * 2 for value in values]

    def call(value):
        together.wait(WAIT)
        try:
            return batcher.call(value, timeout=WAIT)
        except ValueError as error:
            return error.args

    with (
        BatcherThread(
            lambda: AsyncBatcher.from_callable(double, max_batch_size=threads, max_queue_time=1)
        ) as batcher,
        ThreadPoolExecutor(threads) as pool,
    ):
        results = list(pool.map(call, range(threads)))
    assert results == [0, 2, 4, (3,), 8, 10, 12, 14]
    assert batches == [threads]


def test_exit_finishes_accepted_calls_and_refuses_new_ones():
    started, release = threading.Event(), threading.Event()

    def slow(values):
        started.set()
        assert release.wait(WAIT)
        return values

    bridge = BatcherThread(lambda: AsyncBatcher.from_callable(slow, max_batch_size=1, max_queue_time=0))
    with ThreadPoolExecutor(5) as pool:
        with bridge:
            calls = [pool.submit(bridge.call, value, timeout=WAIT) for value in range(4)]
            assert started.wait(WAIT)
            wait_for(lambda: len(bridge._calls) == 4)
            threading.Timer(0.05, release.set).start()
        assert [call.result(WAIT) for call in calls] == [0, 1, 2, 3]
    with pytest.raises(RuntimeError, match="not running"):
        bridge.call(1)


def test_timeout_drops_a_queued_item_and_keeps_the_batcher_usable():
    seen, started, release = [], threading.Event(), threading.Event()

    def record(values):
        seen.extend(values)
        started.set()
        assert release.wait(WAIT)
        return values

    def open_batcher():
        return AsyncBatcher.from_callable(record, max_batch_size=1, max_queue_time=0, discard_cancelled=True)

    with BatcherThread(open_batcher) as batcher, ThreadPoolExecutor(1) as pool:
        first = pool.submit(batcher.call, "first", timeout=WAIT)
        try:
            assert started.wait(WAIT)
            with pytest.raises(TimeoutError):
                batcher.call("late", timeout=0.05)
        finally:
            release.set()
        assert first.result(WAIT) == "first"
        assert batcher.call("next", timeout=WAIT) == "next"
    assert seen == ["first", "next"]


def test_full_queue_reaches_the_calling_thread():
    started, release = threading.Event(), threading.Event()

    def wait(values):
        started.set()
        assert release.wait(WAIT)
        return values

    def open_batcher():
        return AsyncBatcher.from_callable(wait, max_batch_size=1, max_queue_size=1, max_queue_time=0)

    with ThreadPoolExecutor(3) as pool, BatcherThread(open_batcher) as batcher:
        try:
            calls = [pool.submit(batcher.call, 0, timeout=WAIT)]
            assert started.wait(WAIT)
            outcomes = [pool.submit(batcher.call, value, timeout=WAIT) for value in (1, 2)]
            # One waits in the queue, so only the other can end.
            wait_for(lambda: any(call.done() for call in outcomes))
            refused = next(call for call in outcomes if call.done())
            with pytest.raises(QueueFullException):
                refused.result()
        finally:
            release.set()
        assert calls[0].result(WAIT) == 0


def test_clients_open_and_close_on_the_loop_that_uses_them():
    loops = []

    @asynccontextmanager
    async def open_batcher():
        loops.append(asyncio.get_running_loop())

        async def process(values):
            loops.append(asyncio.get_running_loop())
            return values

        async with AsyncBatcher.from_callable(process) as batcher:
            yield batcher
        loops.append(asyncio.get_running_loop())

    with BatcherThread(open_batcher) as batcher:
        assert batcher.call(1, timeout=WAIT) == 1
    assert len(loops) == 3
    assert len(set(loops)) == 1


@pytest.mark.parametrize("when", ["open", "close"])
def test_open_and_close_failures_reach_the_owner(when):
    @asynccontextmanager
    async def broken():
        if when == "open":
            raise ConnectionError(when)
        async with AsyncBatcher.from_callable(lambda values: values) as batcher:
            yield batcher
        raise ConnectionError(when)

    bridge = BatcherThread(broken)
    with pytest.raises(ConnectionError, match=when), bridge:
        pass
    assert not bridge._thread.is_alive()


def test_calling_from_the_batcher_thread_is_refused_instead_of_deadlocking():
    async def nested(values):
        return [batcher.call(value) for value in values]

    with (
        BatcherThread(lambda: AsyncBatcher.from_callable(nested, log_exceptions=False)) as batcher,
        pytest.raises(RuntimeError, match="own event loop"),
    ):
        batcher.call(1, timeout=WAIT)


def test_demo_runs(capsys):
    main()
    assert "64 calls from 16 threads" in capsys.readouterr().out
