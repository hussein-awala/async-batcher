from __future__ import annotations

from async_batcher.opentelemetry import BatcherMetrics


def invalid(metrics: BatcherMetrics) -> None:
    BatcherMetrics(3)  # error: arg-type
    BatcherMetrics("name", meter_provider=object())  # error: arg-type
    BatcherMetrics("name", interval="5")  # error: arg-type
    metrics.track(object())  # error: type-var
    metrics.on_batch({"size": 1})  # error: arg-type
