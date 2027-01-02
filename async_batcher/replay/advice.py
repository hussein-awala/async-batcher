"""Compare policies, sweep settings and say in plain words whether batching helps."""

from __future__ import annotations

from dataclasses import dataclass
from itertools import product
from typing import TYPE_CHECKING, Any

from async_batcher.replay.policies import standard_policies
from async_batcher.replay.runner import simulate
from async_batcher.replay.traffic import _check_number

if TYPE_CHECKING:
    from collections.abc import Iterable, Sequence

    from async_batcher.replay.report import ReplayReport
    from async_batcher.replay.service import ServiceModel
    from async_batcher.replay.traffic import Arrival

# Differences below this are not worth a setting. Applies to latency and to call counts.
NOTICEABLE = 0.05


@dataclass(frozen=True, slots=True)
class Comparison:
    """Reports for several policies on the same traffic, with conclusions.

    The first run is the baseline: single calls with the same limit on calls at once.
    ``suggested`` is the index of the best run, or None if no batching run is advised.
    """

    runs: Sequence[ReplayReport]
    suggested: int | None
    advice: Sequence[str]
    target_p95_seconds: float | None = None

    def to_dict(self) -> dict[str, Any]:
        """Return JSON-compatible data."""
        return {
            "advice": list(self.advice),
            "suggested": self.suggested,
            "target_p95_seconds": self.target_p95_seconds,
            "runs": [run.to_dict() for run in self.runs],
        }


def _p95(run: ReplayReport) -> float:
    return float("inf") if run.latency_seconds is None else run.latency_seconds.p95


def _milliseconds(run: ReplayReport) -> str:
    return "no successful requests" if run.latency_seconds is None else f"{_p95(run) * 1000:.1f} ms p95"


def _describe(run: ReplayReport) -> str:
    names = ("max_batch_size", "max_queue_time")
    values = [f"{name}={run.settings[name]}" for name in names if name in run.settings]
    return f"{run.policy} ({', '.join(values)})"


def _result(run: ReplayReport, single: ReplayReport) -> str:
    return f"{_describe(run)}: {_milliseconds(run)}, {run.calls} calls instead of {single.calls}."


def _choose(runs: Sequence[ReplayReport], target: float | None) -> int | None:
    """Pick the best batching run. Answering more requests always comes first."""
    most = max(run.succeeded for run in runs)
    candidates = [index for index in range(1, len(runs)) if runs[index].succeeded == most]
    if target is not None:
        candidates = [index for index in candidates if _p95(runs[index]) <= target]
    if not candidates:
        return None
    if target is None:
        limit = min(_p95(runs[index]) for index in candidates) * (1 + NOTICEABLE)
        candidates = [index for index in candidates if _p95(runs[index]) <= limit]
    # Equal results keep the earlier run, so callers list simpler settings first.
    return min(candidates, key=lambda index: (runs[index].calls, _p95(runs[index]), index))


def _advise(runs: Sequence[ReplayReport], target: float | None) -> tuple[int | None, list[str]]:
    single = runs[0]
    index = _choose(runs, target)
    if index is None:
        most = max(run.succeeded for run in runs)
        if target is not None and single.succeeded == most and _p95(single) <= target:
            return None, [
                "Batching does not help here. Single calls meet the latency target "
                f"({_milliseconds(single)}) and no batching settings do without losing requests."
            ]
        if single.succeeded == most and target is None:
            return None, [
                "Batching does not help here. Single calls answer more requests than any batching run."
            ]
        return None, [
            "Nothing tested meets the latency target while answering as many requests as possible. "
            "Allow more calls at once, a longer target or less traffic."
        ]
    best = runs[index]
    against = f"Single calls: {_milliseconds(single)}."
    if best.succeeded > single.succeeded:
        gained = best.succeeded - single.succeeded
        lost = best.requests - best.succeeded
        rest = f" {lost} of {best.requests} requests still get no answer." if lost else ""
        return index, [
            f"Batching helps: it answers {gained} more requests. {_result(best, single)} {against}{rest}"
        ]
    if target is None:
        if _p95(best) < _p95(single) * (1 - NOTICEABLE):
            return index, [f"Batching helps: it lowers latency. {_result(best, single)} {against}"]
        # Latency gives no reason to batch, so look at what batching could save at most.
        index = min(
            (i for i in range(1, len(runs)) if runs[i].succeeded == best.succeeded),
            key=lambda i: (runs[i].calls, _p95(runs[i]), i),
        )
        best = runs[index]
    elif _p95(single) > target:
        return index, [
            f"Batching helps: single calls miss the latency target. {_result(best, single)} {against}"
        ]
    if best.calls > single.calls * (1 - NOTICEABLE):
        return None, [
            "Batching does not help here. Requests rarely overlap, so they would share too few calls. "
            f"Fewest calls: {_result(best, single)} {against}"
        ]
    if target is None:
        return None, [
            "Batching does not lower latency here. It only saves calls, which matters if they are "
            f"limited or paid for. Fewest calls: {_result(best, single)} {against}"
        ]
    return index, [
        f"Batching saves calls within the latency target. {_result(best, single)} {against} "
        "Single calls meet the target too, so use batching only if calls are limited or paid for."
    ]


def compare(
    traffic: Iterable[Arrival],
    *,
    service: ServiceModel | None = None,
    workers: int = 1,
    max_batch_size: int = 32,
    max_queue_time: float = 0.01,
    concurrency: int = 1,
    max_batch_tokens: float | None = None,
) -> Comparison:
    """Simulate the standard policies with equal limits on calls at once."""
    arrivals = list(traffic)
    policies = standard_policies(
        arrivals,
        max_batch_size=max_batch_size,
        max_queue_time=max_queue_time,
        concurrency=concurrency,
        max_batch_tokens=max_batch_tokens,
    )
    runs = [simulate(arrivals, policy, service=service, workers=workers) for policy in policies]
    suggested, advice = _advise(runs, None)
    if suggested is not None and runs[suggested].policy == "ready_lists":
        advice.append(
            "These requests already arrive together. If one caller holds them, send the list "
            "directly: waiting for more requests gains nothing here."
        )
    return Comparison(runs, suggested, advice)


def sweep(
    traffic: Iterable[Arrival],
    *,
    service: ServiceModel | None = None,
    workers: int = 1,
    batch_sizes: Sequence[int] = (8, 16, 32, 64),
    queue_times: Sequence[float] = (0, 0.002, 0.005, 0.01, 0.02, 0.05),
    concurrency: int = 1,
    max_batch_tokens: float | None = None,
    target_p95: float | None = None,
) -> Comparison:
    """Simulate every combination of batch size and wait window, and suggest one.

    With target_p95 in seconds, the suggestion makes the fewest calls that keep p95 latency
    within it. Without a target, it has the lowest p95, or fewer calls if p95 is within 5%.
    Runs that answer fewer requests are never suggested. Concurrency is not swept, because
    more calls at once always look better to a service model without a limit.
    """
    if target_p95 is not None:
        _check_number("target_p95", target_p95, positive=True)
    if not batch_sizes or not queue_times:
        raise ValueError("batch_sizes and queue_times must not be empty")
    arrivals = list(traffic)
    runs: list[ReplayReport] = []
    for queue_time, batch_size in product(sorted(set(queue_times)), sorted(set(batch_sizes))):
        single, _, dynamic, *_ = standard_policies(
            arrivals,
            max_batch_size=batch_size,
            max_queue_time=queue_time,
            concurrency=concurrency,
            max_batch_tokens=max_batch_tokens,
        )
        if not runs:
            runs.append(simulate(arrivals, single, service=service, workers=workers))
        runs.append(simulate(arrivals, dynamic, service=service, workers=workers))
    suggested, advice = _advise(runs, target_p95)
    if suggested is not None:
        advice.append("Check the suggestion on a second recording before using it.")
    return Comparison(runs, suggested, advice, target_p95)


def table(comparison: Comparison) -> str:
    """Format a comparison for a terminal."""
    rows = [["", "policy", "batch", "window", "p50 ms", "p95 ms", "calls", "mean size", "lost"]]
    for index, run in enumerate(comparison.runs):
        latency = run.latency_seconds
        window = run.settings.get("max_queue_time")
        rows.append(
            [
                "*" if index == comparison.suggested else "",
                run.policy,
                str(run.settings.get("max_batch_size", "")),
                "" if window is None else f"{window * 1000:g} ms",
                "" if latency is None else f"{latency.p50 * 1000:.1f}",
                "" if latency is None else f"{latency.p95 * 1000:.1f}",
                str(run.calls),
                "" if run.batches is None else f"{run.batches.mean_size:.1f}",
                str(run.requests - run.succeeded),
            ]
        )
    widths = [max(len(row[column]) for row in rows) for column in range(len(rows[0]))]
    lines = [
        "  ".join(
            cell.ljust(width) if column < 2 else cell.rjust(width)
            for column, (cell, width) in enumerate(zip(row, widths, strict=True))
        ).rstrip()
        for row in rows
    ]
    return "\n".join([*lines, "", *comparison.advice]) + "\n"
