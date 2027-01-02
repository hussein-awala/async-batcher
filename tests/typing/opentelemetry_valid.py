"""Exercise the public metrics API from a wheel."""

from __future__ import annotations

from typing import TYPE_CHECKING, assert_type

from async_batcher import AsyncBatcher, GroupedBatcher
from async_batcher.opentelemetry import BatcherMetrics

if TYPE_CHECKING:
    from opentelemetry.metrics import MeterProvider


async def double(items: list[int]) -> list[int]:
    return [item * 2 for item in items]


async def monitor(provider: MeterProvider) -> None:
    async with BatcherMetrics("numbers", meter_provider=provider, interval=1) as metrics:
        assert_type(metrics, BatcherMetrics)

        def factory(key: str) -> AsyncBatcher[int, int]:
            return metrics.track(AsyncBatcher.from_callable(double, on_batch=metrics.on_batch))

        batcher = factory("fixed")
        assert_type(metrics.track(batcher), AsyncBatcher[int, int])
        assert_type(await batcher.process(1), int)
        groups = GroupedBatcher(factory, group_key=str)
        assert_type(await groups.process(1), int)
        metrics.sample()
