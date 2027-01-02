from __future__ import annotations

import asyncio
import math
import weakref
from numbers import Real
from typing import TYPE_CHECKING, Any, TypeVar, get_args

from async_batcher.observability import BatcherStats, DispatchReason
from opentelemetry.metrics import get_meter

if TYPE_CHECKING:
    from types import TracebackType
    from typing import Self

    from async_batcher.batcher import AsyncBatcher
    from async_batcher.capacity import CapacityShare
    from async_batcher.observability import BatchEvent
    from opentelemetry.metrics import MeterProvider

B = TypeVar("B", bound="AsyncBatcher[Any, Any]")

NAME = "async_batcher.name"
OUTCOME = "async_batcher.outcome"
DISPATCH_REASON = "async_batcher.dispatch_reason"
OUTCOMES = ("succeeded", "failed", "cancelled")

# The SDK's default buckets suit milliseconds. These are advice: a View replaces them.
SECONDS = (0.001, 0.0025, 0.005, 0.01, 0.025, 0.05, 0.1, 0.25, 0.5, 1, 2.5, 5, 10, 30, 60)
SIZES = (1, 2, 4, 8, 16, 32, 64, 128, 256, 512, 1024, 2048)

NO_STATS = BatcherStats(
    queued_items=0,
    pending_items=0,
    in_flight_items=0,
    active_batches=0,
    accepted=0,
    rejected=0,
    succeeded=0,
    failed=0,
    cancelled=0,
    batches_dispatched=0,
    batches_completed=0,
)


class _Tracked:
    """A batcher with the totals already exported for it.

    The strong reference lasts until a sample sees the batcher stopped, so an
    evicted group child still reports its last totals and is then released.
    """

    __slots__ = ("ref", "strong", "exported")

    def __init__(self, batcher: AsyncBatcher[Any, Any]) -> None:
        self.ref = weakref.ref(batcher)
        self.strong: AsyncBatcher[Any, Any] | None = batcher
        self.exported = NO_STATS


class BatcherMetrics:
    """Export one named batcher, or one group of alike batchers, to OpenTelemetry.

    Pass on_batch to each batcher and register it with track(). While this
    context is entered, statistics are sampled on the running event loop. Exit
    it after the batchers stop, so the last sample contains their final totals.

    Args:
        name: Value of the async_batcher.name attribute. Use a fixed name from
            your code, never a tenant, prompt or request value. Give each
            instance its own name, because gauges with equal names overwrite
            each other.
        meter_provider: Caller-owned provider. Defaults to the global one.
        interval: Seconds between samples of queue and capacity gauges.
    """

    def __init__(
        self, name: str, *, meter_provider: MeterProvider | None = None, interval: float = 5.0
    ) -> None:
        if not isinstance(name, str) or not name:
            raise ValueError("name must be a nonempty string")
        if (
            isinstance(interval, bool)
            or not isinstance(interval, Real)
            or not math.isfinite(interval)
            or interval <= 0
        ):
            raise ValueError("interval must be a finite, positive number of seconds")
        self.name = name
        self.interval = interval
        self._attributes = {NAME: name}
        self._tracked: list[_Tracked] = []
        self._timer: asyncio.TimerHandle | None = None
        self._uses_capacity = False

        meter = get_meter("async_batcher", meter_provider=meter_provider)
        self._batches = meter.create_counter(
            "async_batcher.batches.completed",
            unit="{batch}",
            description="Completed batches by dispatch reason",
        )
        self._cost = meter.create_counter(
            "async_batcher.batch.cost", unit="1", description="Summed item_cost of completed batches"
        )
        self._size = meter.create_histogram(
            "async_batcher.batch.size",
            unit="{item}",
            description="Items per completed batch",
            explicit_bucket_boundaries_advisory=SIZES,
        )
        self._queue_wait = meter.create_histogram(
            "async_batcher.batch.queue_wait",
            unit="s",
            description="Time the oldest item of each batch waited before processing",
            explicit_bucket_boundaries_advisory=SECONDS,
        )
        self._processing = meter.create_histogram(
            "async_batcher.batch.processing",
            unit="s",
            description="Processing time of each batch",
            explicit_bucket_boundaries_advisory=SECONDS,
        )
        self._accepted = meter.create_counter(
            "async_batcher.items.accepted", unit="{item}", description="Items admitted to the queue"
        )
        self._rejected = meter.create_counter(
            "async_batcher.items.rejected", unit="{item}", description="Items refused admission"
        )
        self._completed = meter.create_counter(
            "async_batcher.items.completed", unit="{item}", description="Accepted items by final outcome"
        )
        self._gauges = {
            field: meter.create_gauge(metric, unit=unit, description=description)
            for field, metric, unit, description in (
                ("queued_items", "async_batcher.items.queued", "{item}", "Items waiting for collection"),
                ("pending_items", "async_batcher.items.pending", "{item}", "Accepted items without a result"),
                ("in_flight_items", "async_batcher.items.in_flight", "{item}", "Items in running batches"),
                ("active_batches", "async_batcher.batches.active", "{batch}", "Running batches"),
                (
                    "admission_waiters",
                    "async_batcher.admission.waiters",
                    "{caller}",
                    "Callers waiting for queue space",
                ),
            )
        }
        self._oldest = meter.create_gauge(
            "async_batcher.items.oldest_pending",
            unit="s",
            description="Age of the oldest item without a result",
        )
        self._size_limit = meter.create_gauge(
            "async_batcher.batch.size_limit", unit="{item}", description="Configured max_batch_size"
        )
        self._cost_limit = meter.create_gauge(
            "async_batcher.batch.cost_limit", unit="1", description="Configured max_batch_cost"
        )

        self._capacity_active = meter.create_gauge(
            "async_batcher.capacity.active", unit="{call}", description="Calls holding a shared capacity slot"
        )
        self._capacity_waiting = meter.create_gauge(
            "async_batcher.capacity.waiting", unit="{call}", description="Calls waiting for shared capacity"
        )

    def on_batch(self, event: BatchEvent) -> None:
        """Record one completed batch. Pass this method as a batcher's on_batch."""
        self._batches.add(1, {**self._attributes, DISPATCH_REASON: event.dispatch_reason or "unknown"})
        self._size.record(event.size, self._attributes)
        self._queue_wait.record(event.queue_wait_seconds, self._attributes)
        if event.processing_seconds is not None:
            self._processing.record(event.processing_seconds, self._attributes)
        if event.cost is not None:
            self._cost.add(float(event.cost), self._attributes)

    def track(self, batcher: B) -> B:
        """Include a batcher's statistics in every sample, and return it.

        Gauges add up all tracked batchers. Tracking one twice does not double
        its values. A stopped batcher is released after a sample, so track it
        again before a restart if you may drop it before the next sample.
        """
        for tracked in self._tracked:
            if tracked.ref() is batcher:
                tracked.strong = batcher
                return batcher
        self._tracked.append(_Tracked(batcher))
        return batcher

    def sample(self) -> None:
        """Read and export statistics now, on the event loop that owns the batchers."""
        # Finish every read before changing any state. If one fails, the next
        # sample still sees all unexported differences.
        reads = [
            (tracked, batcher, batcher.stats())
            for tracked in self._tracked
            if (batcher := tracked.ref()) is not None
        ]
        totals = dict.fromkeys(("accepted", "rejected", *OUTCOMES), 0)
        gauges = dict.fromkeys(self._gauges, 0)
        oldest = 0.0
        shares: set[CapacityShare] = set()
        size_limits = []
        cost_limits = []
        for tracked, batcher, stats in reads:
            for field in totals:
                totals[field] += getattr(stats, field) - getattr(tracked.exported, field)
            for field in gauges:
                gauges[field] += getattr(stats, field)
            oldest = max(oldest, stats.oldest_pending_seconds or 0.0)
            if batcher.max_batch_size > 0:
                size_limits.append(batcher.max_batch_size)
            if batcher.max_batch_cost is not None:
                cost_limits.append(float(batcher.max_batch_cost))
            if batcher._capacity is not None:
                shares.add(batcher._capacity)
            tracked.exported = stats
            # A stopped batcher can restart, which takes the reference back.
            tracked.strong = None if stats.state == "stopped" else batcher
        self._tracked = [tracked for tracked, _, _ in reads]

        # Adding zero creates each series before its first event, so rates see the first increase.
        self._accepted.add(totals["accepted"], self._attributes)
        self._rejected.add(totals["rejected"], self._attributes)
        for outcome in OUTCOMES:
            self._completed.add(totals[outcome], {**self._attributes, OUTCOME: outcome})
        for reason in get_args(DispatchReason):
            self._batches.add(0, {**self._attributes, DISPATCH_REASON: reason})
        for field, gauge in self._gauges.items():
            gauge.set(gauges[field], self._attributes)
        self._oldest.set(oldest, self._attributes)
        if size_limits:
            self._size_limit.set(max(size_limits), self._attributes)
        if cost_limits:
            self._cost_limit.set(max(cost_limits), self._attributes)
        # Once used, keep reporting zero after the last batcher is released.
        self._uses_capacity = self._uses_capacity or bool(shares)
        if self._uses_capacity:
            self._capacity_active.set(sum(share.active for share in shares), self._attributes)
            self._capacity_waiting.set(sum(share.waiting for share in shares), self._attributes)

    def _schedule(self) -> None:
        self._timer = asyncio.get_running_loop().call_later(self.interval, self._tick)

    def _tick(self) -> None:
        # Schedule first: the loop logs a failed sample, and later ones still run.
        self._schedule()
        self.sample()

    async def __aenter__(self) -> Self:
        if self._timer is not None:
            raise RuntimeError("BatcherMetrics is already sampling")
        # Sample first: a failed entry must not leave a timer behind.
        self.sample()
        self._schedule()
        return self

    async def __aexit__(
        self,
        exc_type: type[BaseException] | None,
        exc: BaseException | None,
        traceback: TracebackType | None,
    ) -> None:
        if self._timer is not None:
            self._timer.cancel()
            self._timer = None
        self.sample()
