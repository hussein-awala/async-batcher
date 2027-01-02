"""Three document imports and live searches share one simulated, limited provider.

All times are simulated on a virtual clock. They show scheduling, not provider speed.
"""

from __future__ import annotations

import asyncio

import pytest
from async_batcher import AsyncBatcher, Capacity
from async_batcher.replay.clock import run_virtual

from tests.core.test_capacity import now

DOCUMENT_TOKENS = 200
SLOTS = 4
TOKENS_PER_MINUTE = 600_000


def scenario(reserved: bool):
    """Return query latencies, import finish times, and every simulated provider call."""

    async def main():
        provider = Capacity(max_concurrent=SLOTS, units_per_minute=TOKENS_PER_MINUTE, burst_seconds=0.5)
        limits = {"max_concurrent": SLOTS - 1, "units_per_minute": 0.8 * TOKENS_PER_MINUTE}
        calls = []
        running = 0
        peak = 0

        async def embed(tokens):
            nonlocal running, peak
            running += 1
            peak = max(peak, running)
            calls.append((now(), sum(tokens)))
            # A fixed cost per request plus a little per token.
            await asyncio.sleep(0.03 + sum(tokens) / 10_000)
            running -= 1
            return tokens

        def batcher(share, **options):
            return AsyncBatcher.from_callable(
                embed, max_batch_cost=2_000, item_cost=lambda tokens: tokens, capacity=share, **options
            )

        queries = batcher(provider.share(), max_queue_time=0.002, concurrency=2)
        # The imports use one limited share together, or an equal share each.
        common = provider.share(priority=1, **limits) if reserved else None
        imports = [batcher(common or provider.share(), concurrency=2) for _ in range(3)]
        latencies = []
        finished = []

        async def run_import(batcher):
            await asyncio.gather(*(batcher.process(DOCUMENT_TOKENS) for _ in range(100)))
            finished.append(now())

        async def query():
            started = now()
            await queries.process(10)
            latencies.append(now() - started)

        async with asyncio.TaskGroup() as tasks:
            for importer in imports:
                tasks.create_task(run_import(importer))
            for _ in range(150):
                tasks.create_task(query())
                await asyncio.sleep(0.05)
        for running_batcher in (queries, *imports):
            await running_batcher.stop()
        assert (provider.active, provider.waiting) == (0, 0)
        assert peak <= SLOTS
        return sorted(latencies), finished, calls

    return run_virtual(main())


@pytest.mark.parametrize("reserved", [False, True])
def test_provider_limits_hold_and_imports_progress(reserved):
    _, finished, calls = scenario(reserved)
    assert len(finished) == 3
    # No import waits for another one to finish first.
    assert min(finished) > 0.6 * max(finished)
    for start, _ in calls:
        for end, _ in calls:
            if end > start:
                # Burst allowance plus the batch that was started on credit.
                spent = sum(tokens for at, tokens in calls if start <= at <= end)
                assert spent <= (end - start + 0.5) * TOKENS_PER_MINUTE / 60 + 2_000 + 1


def test_reserved_room_keeps_searches_fast_and_imports_moving():
    shared, _, _ = scenario(reserved=False)
    reserved, finished, _ = scenario(reserved=True)
    p95 = int(0.95 * len(shared))
    # A lone query takes 33 ms: 2 ms collecting, 30 ms per request and 1 ms for its tokens.
    assert reserved[p95] < 0.07
    assert shared[p95] > 2 * reserved[p95]
    # 60,000 tokens at 80% of the limit need at least 7.5 seconds.
    assert 7 < max(finished) < 9
