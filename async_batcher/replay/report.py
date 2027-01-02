"""Measurements from one replay, as plain data."""

from __future__ import annotations

import math
from dataclasses import asdict, dataclass
from typing import TYPE_CHECKING, Any, Literal, Self

if TYPE_CHECKING:
    from collections.abc import Iterable, Mapping

REPORT_VERSION = 1


def seconds(value: float) -> float:
    """Round to the microsecond, below which a schedule means nothing."""
    return round(value, 6)


@dataclass(frozen=True, slots=True)
class Distribution:
    """Summary of measured seconds. Percentiles interpolate between sorted samples."""

    count: int
    mean: float
    p50: float
    p95: float
    p99: float
    max: float

    @classmethod
    def of(cls, samples: Iterable[float]) -> Self | None:
        ordered = sorted(samples)
        if not ordered:
            return None

        def percentile(share: float) -> float:
            position = (len(ordered) - 1) * share
            lower = math.floor(position)
            upper = math.ceil(position)
            return seconds(ordered[lower] + (ordered[upper] - ordered[lower]) * (position - lower))

        return cls(
            count=len(ordered),
            mean=seconds(math.fsum(ordered) / len(ordered)),
            p50=percentile(0.5),
            p95=percentile(0.95),
            p99=percentile(0.99),
            max=seconds(ordered[-1]),
        )


@dataclass(frozen=True, slots=True)
class BatchUse:
    """How full the calls were. ``fill`` is None when the policy names no size limit."""

    mean_size: float
    max_size: int
    fill: float | None
    sizes: Mapping[int, int]


@dataclass(frozen=True, slots=True)
class TenantReport:
    requests: int
    succeeded: int
    latency_seconds: Distribution | None


@dataclass(frozen=True, slots=True)
class ReplayReport:
    """Results of one policy on one traffic recording.

    Every request ends as succeeded, failed, rejected or cancelled. Latency covers
    successful requests, from scheduled arrival to result. Queue wait covers requests that
    reached a call, from scheduled arrival to the start of that call. Shared requests
    succeeded without being sent, because another request's result was reused.
    """

    mode: Literal["simulated", "real"]
    policy: str
    settings: Mapping[str, Any]
    service: Mapping[str, Any] | None
    workers: int
    requests: int
    succeeded: int
    failed: int
    rejected: int
    cancelled: int
    shared: int
    errors: Mapping[str, int]
    duration_seconds: float
    throughput_per_second: float | None
    latency_seconds: Distribution | None
    queue_wait_seconds: Distribution | None
    call_seconds: Distribution | None
    max_start_delay_seconds: float
    calls: int
    failed_calls: int
    max_concurrent_calls: int
    rows: int
    tokens: float
    padded_tokens: float
    batches: BatchUse | None
    tenants: Mapping[str, TenantReport]

    def to_dict(self) -> dict[str, Any]:
        """Return JSON-compatible data, including a version number for this layout."""
        return {"report_version": REPORT_VERSION, **asdict(self)}
