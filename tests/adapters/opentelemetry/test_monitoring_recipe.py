from __future__ import annotations

import json
import re
from pathlib import Path

import pytest

pytest.importorskip("opentelemetry.exporter.prometheus")

from examples.recipes import monitoring  # noqa: E402
from opentelemetry.exporter.prometheus import PrometheusMetricReader  # noqa: E402
from opentelemetry.sdk.metrics import MeterProvider  # noqa: E402
from prometheus_client import CollectorRegistry  # noqa: E402

DASHBOARD = Path(monitoring.__file__).with_name("monitoring_dashboard.json")
ADDED_BY_PROMETHEUS = {"job", "le"}


@pytest.mark.asyncio
async def test_dashboard_only_uses_metrics_and_labels_the_recipe_exports():
    registry = CollectorRegistry()
    provider = MeterProvider(metric_readers=[PrometheusMetricReader(registry=registry)])
    try:
        async with monitoring.monitored_batchers(provider) as (embeddings, searches):
            await monitoring.call(embeddings, 0)
            await monitoring.call(embeddings, 50)
            await monitoring.call(searches, 1)
        samples = [sample for family in registry.collect() for sample in family.samples]
    finally:
        provider.shutdown()

    def value(metric, **labels):
        labels = {f"async_batcher_{key}": label for key, label in labels.items()}
        (match,) = (s.value for s in samples if s.name == metric and labels.items() <= s.labels.items())
        return match

    assert value("async_batcher_items_completed_total", name="embeddings", outcome="succeeded") == 1
    assert value("async_batcher_items_completed_total", name="embeddings", outcome="failed") == 1
    assert value("async_batcher_items_completed_total", name="searches", outcome="succeeded") == 1
    assert value("async_batcher_batch_cost_total", name="embeddings") == 50

    dashboard = json.loads(DASHBOARD.read_text(encoding="utf-8"))
    queries = [target["expr"] for panel in dashboard["panels"] for target in panel["targets"]]
    queries += [v["definition"] for v in dashboard["templating"]["list"] if v["type"] == "query"]
    exported = {sample.name for sample in samples}
    labels = {label for sample in samples for label in sample.labels} | ADDED_BY_PROMETHEUS
    label_names = {label for label in labels if label.startswith("async_batcher_")}
    used = set()
    for query in queries:
        names = set(re.findall(r"\basync_batcher_\w+", query))
        used |= names - label_names
        assert names <= exported | label_names, query
        for grouping in re.findall(r"by \(([^)]*)\)", query):
            assert set(grouping.split(", ")) <= labels, query
        for selector in re.findall(r"\{([^}]*)\}", query):
            assert set(re.findall(r"(\w+)=", selector)) <= labels, query
    assert len(used) > 10


@pytest.mark.asyncio
async def test_traffic_finishes_and_every_caller_gets_an_outcome():
    provider = MeterProvider()
    async with monitoring.monitored_batchers(provider) as (embeddings, searches):
        await monitoring.traffic(embeddings, searches, seconds=0.2)
        for batcher in (embeddings, searches):
            stats = batcher.stats()
            assert stats.accepted
            assert stats.pending_items == 0
    provider.shutdown()
