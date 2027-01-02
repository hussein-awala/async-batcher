from __future__ import annotations

import asyncio
import gc
import logging
import weakref
from fractions import Fraction

import pytest
from async_batcher import AsyncBatcher, BatchEvent, Capacity, GroupedBatcher, QueueFullException
from tests.core_helpers import GatedBatcher, RecordingBatcher, wait_until

pytest.importorskip("opentelemetry.sdk.metrics")

from async_batcher.opentelemetry import BatcherMetrics  # noqa: E402
from opentelemetry.sdk.metrics import MeterProvider  # noqa: E402
from opentelemetry.sdk.metrics.export import InMemoryMetricReader  # noqa: E402


class Exported:
    """Read exported values by metric name and attributes."""

    def __init__(self):
        self.reader = InMemoryMetricReader()
        self.provider = MeterProvider(metric_readers=[self.reader])

    def points(self):
        data = self.reader.get_metrics_data()
        return {
            metric.name.removeprefix("async_batcher."): {
                tuple(
                    value for key, value in sorted(point.attributes.items()) if key != "async_batcher.name"
                ): point
                for point in metric.data.data_points
            }
            for resource in (data.resource_metrics if data else [])
            for scope in resource.scope_metrics
            for metric in scope.metrics
        }

    def values(self, name):
        return {key: point.value for key, point in self.points()[name].items()}

    def value(self, name):
        return self.values(name)[()]


@pytest.fixture
def exported():
    exported = Exported()
    yield exported
    exported.provider.shutdown()


@pytest.mark.asyncio
async def test_exports_batches_outcomes_and_budget_without_payloads(exported):
    async def process(batch):
        return [ValueError("private") if item == "bad" else item for item in batch]

    async with BatcherMetrics("embed", meter_provider=exported.provider) as metrics:
        async with metrics.track(
            AsyncBatcher.from_callable(
                process,
                max_batch_size=8,
                max_batch_cost=10,
                item_cost=len,
                max_queue_time=60,
                on_batch=metrics.on_batch,
            )
        ) as batcher:
            results = await asyncio.gather(
                *(batcher.process(item) for item in ("secret", "bad", "x")), return_exceptions=True
            )
            assert isinstance(results[1], ValueError)

    points = exported.points()
    assert exported.value("items.accepted") == 3
    assert exported.values("items.completed") == {("succeeded",): 2, ("failed",): 1, ("cancelled",): 0}
    assert exported.values("batches.completed") == {
        ("cost",): 1,
        ("size",): 0,
        ("time",): 0,
        ("flush",): 0,
        ("drain",): 0,
    }
    assert exported.value("batch.cost") == exported.value("batch.cost_limit") == 10
    assert exported.value("batch.size_limit") == 8
    size = points["batch.size"][()]
    assert (size.count, size.sum) == (1, 3)
    for name in ("batch.queue_wait", "batch.processing"):
        histogram = points[name][()]
        assert histogram.count == 1
        # Seconds need buckets below one, which the SDK defaults do not have.
        assert histogram.explicit_bounds[0] == 0.001

    attributes = {key for series in points.values() for point in series.values() for key in point.attributes}
    assert attributes == {"async_batcher.name", "async_batcher.outcome", "async_batcher.dispatch_reason"}
    assert not {"secret", "private"} & {
        value
        for series in points.values()
        for point in series.values()
        for value in point.attributes.values()
    }


@pytest.mark.asyncio
async def test_samples_queue_rejections_and_cancellations_on_the_event_loop(exported):
    metrics = BatcherMetrics("search", meter_provider=exported.provider)
    batcher = metrics.track(GatedBatcher(max_batch_size=1, max_queue_size=2, on_batch=metrics.on_batch))
    assert metrics.track(batcher) is batcher  # Tracking twice must not double the values.
    running = asyncio.create_task(batcher.process(1))
    await batcher.started.get()
    queued = [asyncio.create_task(batcher.process(item)) for item in (2, 3)]
    await wait_until(lambda: batcher.stats().queued_items == 2)
    with pytest.raises(QueueFullException):
        await batcher.process(4)

    metrics.sample()
    assert exported.value("items.queued") == 2
    assert exported.value("items.pending") == 3
    assert exported.value("items.in_flight") == exported.value("batches.active") == 1
    assert exported.value("items.oldest_pending") > 0
    assert exported.value("items.rejected") == 1
    assert "batch.cost" not in exported.points()
    assert "batch.cost_limit" not in exported.points()

    queued[0].cancel()
    await asyncio.gather(queued[0], return_exceptions=True)
    batcher.release.set()
    await asyncio.gather(running, queued[1])
    await batcher.stop()
    metrics.sample()
    metrics.sample()
    assert exported.value("items.accepted") == 3
    assert exported.value("items.rejected") == 1
    assert exported.values("items.completed") == {("succeeded",): 2, ("failed",): 0, ("cancelled",): 1}
    for gauge in (
        "items.queued",
        "items.pending",
        "items.in_flight",
        "batches.active",
        "items.oldest_pending",
    ):
        assert exported.value(gauge) == 0


@pytest.mark.asyncio
async def test_group_children_add_up_and_are_released_after_eviction(exported):
    children = []

    def factory(key):
        child = metrics.track(RecordingBatcher(max_batch_size=2, on_batch=metrics.on_batch))
        children.append(weakref.ref(child))
        return child

    async with BatcherMetrics("tenants", meter_provider=exported.provider) as metrics:
        async with GroupedBatcher(factory, group_key=lambda item: item % 3, max_groups=3) as groups:
            await asyncio.gather(*(groups.process(item) for item in range(6)))
        # The manager dropped its children before any sample saw their work.
        del groups
        gc.collect()
        assert exported.value("items.accepted") == 0
        metrics.sample()
        assert exported.value("items.accepted") == 6
        gc.collect()
        assert [child() for child in children] == [None, None, None]

    assert exported.values("items.completed")[("succeeded",)] == 6
    assert exported.points()["batch.size"][()].sum == 6
    assert exported.value("batch.size_limit") == 2


@pytest.mark.asyncio
async def test_samples_each_capacity_share_once_and_returns_to_zero(exported):
    capacity = Capacity(max_concurrent=1)
    share = capacity.share()
    metrics = BatcherMetrics("shared", meter_provider=exported.provider)
    batchers = [metrics.track(GatedBatcher(max_batch_size=1, capacity=share)) for _ in range(2)]
    async with capacity.share(max_concurrent=1).slot():
        calls = [asyncio.create_task(batcher.process(1)) for batcher in batchers]
        await wait_until(lambda: share.waiting == 2)
        metrics.sample()
        assert exported.value("capacity.active") == 0  # The slot belongs to an untracked share.
        assert exported.value("capacity.waiting") == 2
    await wait_until(lambda: share.active == 1)
    metrics.sample()
    assert exported.value("capacity.active") == exported.value("capacity.waiting") == 1
    for batcher in batchers:
        batcher.release.set()
    await asyncio.gather(*calls)
    for batcher in batchers:
        await batcher.stop()
    metrics.sample()
    del batcher, batchers, calls
    gc.collect()
    metrics.sample()
    assert exported.value("capacity.active") == exported.value("capacity.waiting") == 0


@pytest.mark.asyncio
async def test_restarted_batcher_continues_its_totals(exported):
    metrics = BatcherMetrics("restart", meter_provider=exported.provider)
    batcher = metrics.track(RecordingBatcher(max_batch_size=1))
    for expected in (1, 2):
        await batcher.process(1)
        await batcher.stop()
        metrics.sample()
        assert exported.value("items.accepted") == expected


@pytest.mark.asyncio
async def test_tracking_again_keeps_a_restarted_batcher_until_its_next_sample(exported):
    metrics = BatcherMetrics("restart", meter_provider=exported.provider)
    batcher = metrics.track(RecordingBatcher(max_batch_size=1))
    await batcher.process(1)
    await batcher.stop()
    metrics.sample()
    metrics.track(batcher)
    await batcher.process(2)
    await batcher.stop()
    del batcher
    gc.collect()
    metrics.sample()
    assert exported.value("items.accepted") == 2


@pytest.mark.asyncio
async def test_failed_read_loses_no_totals_and_failed_entry_leaves_no_timer(exported, monkeypatch):
    metrics = BatcherMetrics("retry", meter_provider=exported.provider)
    first = metrics.track(RecordingBatcher(max_batch_size=1))
    broken = metrics.track(RecordingBatcher(max_batch_size=1))
    await first.process(1)
    await first.stop()
    del first

    def fail():
        raise RuntimeError("unreadable")

    with monkeypatch.context() as patch:
        patch.setattr(broken, "stats", fail)
        with pytest.raises(RuntimeError, match="unreadable"):
            await metrics.__aenter__()
    gc.collect()
    async with metrics:  # Entry works again, so no timer was left running.
        assert exported.value("items.accepted") == 1


@pytest.mark.asyncio
async def test_sampling_survives_a_failed_sample_and_ends_with_the_context(exported, monkeypatch):
    loop = asyncio.get_running_loop()
    errors = []
    loop.set_exception_handler(lambda _, context: errors.append(context["exception"]))
    metrics = BatcherMetrics("timer", meter_provider=exported.provider, interval=0.001)
    batcher = metrics.track(RecordingBatcher())
    read = batcher.stats
    calls = 0
    sampled = asyncio.Event()

    def stats():
        nonlocal calls
        calls += 1
        if calls == 2:
            raise RuntimeError("one failed read")
        if calls == 4:
            sampled.set()
        return read()

    monkeypatch.setattr(batcher, "stats", stats)
    async with metrics:
        with pytest.raises(RuntimeError, match="already sampling"):
            await metrics.__aenter__()
        async with asyncio.timeout(5):
            await sampled.wait()
    assert [str(error) for error in errors] == ["one failed read"]
    finished = calls
    await asyncio.sleep(0.01)
    assert calls == finished
    async with metrics:  # A later run can reuse the same instruments.
        assert calls == finished + 1
    await batcher.stop()


def test_event_without_optional_fields_or_processing(exported):
    metrics = BatcherMetrics("partial", meter_provider=exported.provider)
    event = {"batch_id": 1, "size": 2, "queue_wait_seconds": 0.5, "succeeded": 0, "failed": 0, "cancelled": 2}
    metrics.on_batch(BatchEvent(**event, processing_seconds=None))
    assert exported.values("batches.completed") == {("unknown",): 1}
    assert "batch.processing" not in exported.points()
    metrics.on_batch(
        BatchEvent(**event, processing_seconds=0.1, cost=Fraction(1, 2), dispatch_reason="drain")
    )
    assert exported.value("batch.cost") == 0.5


def test_instances_share_instruments_and_unlimited_batches_have_no_limit(exported, caplog):
    with caplog.at_level(logging.WARNING):
        for name in ("one", "two"):
            metrics = BatcherMetrics(name, meter_provider=exported.provider)
            metrics.track(RecordingBatcher())
            metrics.sample()
    assert not caplog.records
    assert not {"batch.size_limit", "capacity.active", "capacity.waiting"} & exported.points().keys()


def test_default_provider_without_an_sdk_is_harmless():
    metrics = BatcherMetrics("unconfigured")
    metrics.track(RecordingBatcher())
    metrics.sample()


@pytest.mark.parametrize("name", ["", None, 3])
def test_rejects_invalid_names(name):
    with pytest.raises(ValueError, match="name"):
        BatcherMetrics(name)


@pytest.mark.parametrize("interval", [0, -1, float("nan"), float("inf"), True, "5"])
def test_rejects_invalid_intervals(interval):
    with pytest.raises(ValueError, match="interval"):
        BatcherMetrics("name", interval=interval)
