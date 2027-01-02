"""Export simulated batcher traffic to Prometheus through OpenTelemetry.

Both backends only sleep. Import monitoring_dashboard.json in Grafana to view it.
"""

from __future__ import annotations

import argparse
import asyncio
import random
from contextlib import asynccontextmanager, suppress

from async_batcher import AsyncBatcher, Capacity, QueueFullException
from async_batcher.opentelemetry import BatcherMetrics
from opentelemetry.exporter.prometheus import PrometheusMetricReader
from opentelemetry.sdk.metrics import MeterProvider
from prometheus_client import REGISTRY, start_http_server


class EmptyDocument(ValueError):
    """The simulated provider refuses a document without tokens."""


async def simulated_embedding(documents: list[int]) -> list[int | Exception]:
    """Take token counts, and refuse empty documents without failing the others."""
    await asyncio.sleep(0.02 + sum(documents) / 50_000)
    return [tokens or EmptyDocument("empty document") for tokens in documents]


async def simulated_search(queries: list[int]) -> list[int]:
    await asyncio.sleep(0.01)
    return queries


@asynccontextmanager
async def monitored_batchers(provider: MeterProvider, *, interval: float = 1.0):
    """Stop both batchers first, then record their final totals."""
    # Both simulated backends belong to one provider that allows two calls at once.
    capacity = Capacity(max_concurrent=2)
    async with (
        BatcherMetrics("embeddings", meter_provider=provider, interval=interval) as embedding_metrics,
        BatcherMetrics("searches", meter_provider=provider, interval=interval) as search_metrics,
        embedding_metrics.track(
            AsyncBatcher.from_callable(
                simulated_embedding,
                max_batch_size=32,
                max_batch_cost=4_000,
                item_cost=int,
                max_queue_time=0.02,
                max_queue_size=100,
                concurrency=2,
                capacity=capacity.share(priority=1),
                on_batch=embedding_metrics.on_batch,
            )
        ) as embeddings,
        search_metrics.track(
            AsyncBatcher.from_callable(
                simulated_search,
                max_batch_size=16,
                max_queue_size=200,
                capacity=capacity.share(),
                on_batch=search_metrics.on_batch,
            )
        ) as searches,
    ):
        yield embeddings, searches


async def call(batcher: AsyncBatcher, item: int, *, patience: float | None = None) -> None:
    """Act as one caller, which may give up. Every outcome here is expected."""
    with suppress(EmptyDocument, QueueFullException, TimeoutError):
        async with asyncio.timeout(patience):
            await batcher.process(item)


async def traffic(embeddings: AsyncBatcher, searches: AsyncBatcher, *, seconds: float | None, seed: int = 0):
    """Alternate quiet periods with document bursts that overflow the queue."""
    rng = random.Random(seed)
    loop = asyncio.get_running_loop()
    started = loop.time()
    async with asyncio.TaskGroup() as callers:
        while seconds is None or loop.time() - started < seconds:
            burst = (loop.time() - started) % 20 > 15
            for _ in range(rng.randint(5, 20) if burst else rng.randint(0, 2)):
                tokens = 0 if rng.random() < 0.02 else rng.randint(50, 800)
                callers.create_task(call(embeddings, tokens, patience=0.5))
            for _ in range(rng.randint(0, 4)):
                callers.create_task(call(searches, rng.randrange(1_000)))
            await asyncio.sleep(0.05)


async def run(*, seconds: float | None) -> None:
    provider = MeterProvider(metric_readers=[PrometheusMetricReader(registry=REGISTRY)])
    try:
        async with monitored_batchers(provider) as (embeddings, searches):
            await traffic(embeddings, searches, seconds=seconds)
    finally:
        provider.shutdown()


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--host", default="127.0.0.1")
    parser.add_argument("--port", type=int, default=9464)
    parser.add_argument("--seconds", type=float, help="Stop after this long. Runs until Ctrl-C by default")
    args = parser.parse_args()
    server, thread = start_http_server(args.port, addr=args.host)
    print(f"Simulated traffic, metrics at http://{args.host}:{args.port}/metrics", flush=True)
    try:
        with suppress(KeyboardInterrupt):
            asyncio.run(run(seconds=args.seconds))
    finally:
        server.shutdown()
        server.server_close()
        thread.join()


if __name__ == "__main__":
    main()
