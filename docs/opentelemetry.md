# OpenTelemetry metrics and dashboard

`async_batcher.opentelemetry` records [batch events and statistics](observability.md) as OpenTelemetry
metrics. They show whether batches fill up, how long work waits, and why requests are refused. New in 0.4.0.

```bash
python -m pip install 'async-batcher[opentelemetry]' opentelemetry-sdk
```

The extra installs only the OpenTelemetry API. Your application chooses the SDK and exporter, and owns
their setup and shutdown. It requires OpenTelemetry 1.45 or newer, because older SDKs export each gauge
value only once, which leaves gaps between samples. Until 0.4.0 is published, [install from source](installation.md#try-the-040-adapters-from-source).

## Record one batcher

```python
import asyncio

from opentelemetry.sdk.metrics import MeterProvider
from opentelemetry.sdk.metrics.export import ConsoleMetricExporter, PeriodicExportingMetricReader

from async_batcher import AsyncBatcher
from async_batcher.opentelemetry import BatcherMetrics


async def double(items: list[int]) -> list[int]:
    return [item * 2 for item in items]


async def main():
    provider = MeterProvider(metric_readers=[PeriodicExportingMetricReader(ConsoleMetricExporter())])
    try:
        async with BatcherMetrics("numbers", meter_provider=provider) as metrics:
            async with metrics.track(
                AsyncBatcher.from_callable(double, max_batch_size=8, on_batch=metrics.on_batch)
            ) as batcher:
                print(await asyncio.gather(*(batcher.process(item) for item in range(20))))
    finally:
        provider.shutdown()


asyncio.run(main())
```

You need both connections:

- `on_batch=metrics.on_batch` records each completed batch.
- `metrics.track(batcher)` adds its statistics to a sample taken every `interval` seconds, 5 by default.
  Sampling runs on the event loop, because `stats()` must not be read from an exporter's thread.

Enter the metrics before the batcher, as above. The batcher then stops first, and the last sample includes
its final totals. Without `meter_provider`, metrics go to the global OpenTelemetry provider.

If your application already has an `on_batch` callback, call `metrics.on_batch(event)` from it.

## Record a group

Share one `BatcherMetrics` between the children of a `GroupedBatcher`. Their values are added together:

```python
def child(tenant: str) -> AsyncBatcher[int, int]:
    return metrics.track(AsyncBatcher.from_callable(double, max_batch_size=8, on_batch=metrics.on_batch))


groups = GroupedBatcher(child, group_key=tenant_of)
```

An evicted child is kept until the next sample has read its last totals, then released. Requests that the
manager itself refuses, such as `GroupLimitError`, never reach a child and are not counted.

**Never build the name from a tenant, user, prompt or request.** Every new name creates about 70 Prometheus
series that last as long as the process. Batch ids, items, results and error messages are never exported.

Use a different name for batchers with different limits, and one `BatcherMetrics` per name. Two instances with
the same name overwrite each other's gauges.

## Metrics

Every metric has the `async_batcher.name` attribute.

| Metric | Type | Meaning |
| --- | --- | --- |
| `async_batcher.batches.completed` | Counter | Completed batches, by `async_batcher.dispatch_reason`: `size`, `cost`, `time`, `flush` or `drain` |
| `async_batcher.batch.size` | Histogram | Items per batch |
| `async_batcher.batch.cost` | Counter | Summed `item_cost`, only with a cost budget |
| `async_batcher.batch.queue_wait` | Histogram, seconds | Wait of the oldest item in each batch |
| `async_batcher.batch.processing` | Histogram, seconds | Processing time of each batch |
| `async_batcher.items.accepted`, `.rejected` | Counter | Admitted and refused items |
| `async_batcher.items.completed` | Counter | Accepted items, by `async_batcher.outcome`: `succeeded`, `failed` or `cancelled` |
| `async_batcher.items.queued`, `.pending`, `.in_flight` | Gauge | Items at each stage. The stages overlap, so don't add them up |
| `async_batcher.items.oldest_pending` | Gauge, seconds | Age of the oldest item without a result |
| `async_batcher.batches.active` | Gauge | Running batches |
| `async_batcher.admission.waiters` | Gauge | Callers waiting for queue space |
| `async_batcher.batch.size_limit`, `.cost_limit` | Gauge | Configured limits, absent when unlimited |
| `async_batcher.capacity.active`, `.waiting` | Gauge | Calls holding or waiting for [shared capacity](shared-capacity.md), absent without a share |

Capacity gauges read the shares of the tracked batchers, and need no extra setup. They include calls made
with `slot()` on the same share. Give each name its own share, or the same calls appear under both names.

The [statistics guide](observability.md) defines each value precisely. When reading them:

- Gauges are samples. A queue that fills and empties between two samples does not show.
- Queue wait and processing describe batches. Neither is the latency one caller sees.
- Cancelled means the caller got no result. The backend may still have done the work.
- Duration buckets run from 1 ms to 60 s and size buckets from 1 to 2048. Replace them with an
  [SDK view](https://opentelemetry.io/docs/languages/python/instrumentation/#metrics) if your workload needs others.

## See it in Prometheus and Grafana

The [monitoring recipe](../examples/recipes/monitoring.py) runs two batchers against **simulated** backends that
only sleep. Its bursts overflow a queue, so rejections and cancellations appear. Run it from a
[recipe checkout](installation.md#run-the-repository-recipes):

```bash
uv sync --locked --no-default-groups --group metrics-test --extra opentelemetry
uv run --no-sync python -m examples.recipes.monitoring
```

It serves metrics at `http://127.0.0.1:9464/metrics` until you press Ctrl-C. Point Prometheus at it:

```yaml
scrape_configs:
  - job_name: async-batcher-demo
    scrape_interval: 5s
    static_configs:
      - targets: ["127.0.0.1:9464"]
```

In Grafana, choose **Dashboards > New > Import** and upload
[monitoring_dashboard.json](../examples/recipes/monitoring_dashboard.json). Select your Prometheus data source
at the top. The dashboard works for any application that uses `BatcherMetrics`, not only the recipe.

| What you see | What it suggests |
| --- | --- |
| Mostly `time` batches, far below the limit | Traffic is sparse. A longer window fills batches but delays callers |
| Mostly `size` or `cost` batches, and a growing queue | The backend or `concurrency` sets the pace. A longer window won't help |
| Rejections while few batches run | `max_queue_size` is small for your bursts |
| Calls wait for shared capacity while few run | Another share fills the provider's limits. Reserve room for urgent work |
| Cancellations rise with queue wait | Callers give up before their batch runs. Shed load earlier or add capacity |

Dashboard queries use the names from the Python Prometheus exporter, such as
`async_batcher_batches_completed_total`. Another route into Prometheus, such as the OpenTelemetry Collector, can
name metrics differently. Check its unit and suffix settings if a panel stays empty.
