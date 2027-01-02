"""Simulate ten traffic shapes under the standard replay policies. Every number is simulated."""

from __future__ import annotations

import argparse
import json
import statistics
from dataclasses import dataclass, field, replace
from pathlib import Path
from typing import TYPE_CHECKING

from async_batcher.replay import ServiceModel, generate_traffic, simulate, standard_policies

if TYPE_CHECKING:
    from async_batcher.replay import Arrival


@dataclass(frozen=True)
class Scenario:
    shape: str
    options: dict = field(default_factory=dict)
    service: ServiceModel = ServiceModel()
    concurrency: int = 4
    slow_every: int | None = None
    cancel_after: float | None = None

    def traffic(self, requests: int, seed: int) -> list[Arrival]:
        arrivals = generate_traffic(self.shape, requests=requests, seed=seed, **self.options)
        if self.slow_every is not None:
            arrivals = [
                replace(item, service_time=1.0) if index % self.slow_every == 0 else item
                for index, item in enumerate(arrivals)
            ]
        if self.cancel_after is not None:
            arrivals = [replace(item, cancel_after=self.cancel_after) for item in arrivals]
        return arrivals


SCENARIOS = {
    "sparse": Scenario("sparse"),
    "steady": Scenario("steady"),
    "overload": Scenario("steady", {"rate": 1000}),
    "burst": Scenario("burst", {"burst_size": 64}),
    "agent fan-out": Scenario("fanout"),
    "mixed lengths": Scenario(
        "steady",
        {"rate": 60, "sizes": (16, 16, 16, 16, 16, 16, 16, 256)},
        ServiceModel(fixed=0.002, per_item=0, per_token=0.00005, padded=True),
        concurrency=1,
    ),
    "repeated inputs": Scenario("burst", {"burst_size": 64, "duplicate_share": 0.75}),
    "slow calls": Scenario("steady", slow_every=50),
    "throttling": Scenario("steady", service=ServiceModel(calls_per_minute=120)),
    "cancellations": Scenario("steady", {"rate": 250}, cancel_after=0.05),
}


def measure(scenario: Scenario, *, requests: int, seeds: int, batch_size: int, window: float) -> list[dict]:
    runs: dict[str, list] = {}
    for seed in range(seeds):
        traffic = scenario.traffic(requests, seed)
        for policy in standard_policies(
            traffic, max_batch_size=batch_size, max_queue_time=window, concurrency=scenario.concurrency
        ):
            report = simulate(traffic, policy, service=scenario.service)
            runs.setdefault(policy.name, []).append(report)
    return [
        {
            "policy": name,
            "p50_ms": round(1000 * statistics.median(r.latency_seconds.p50 for r in reports), 1),
            "p95_ms": round(1000 * statistics.median(r.latency_seconds.p95 for r in reports), 1),
            "calls": round(statistics.median(r.calls for r in reports)),
            "unanswered": round(statistics.median(r.requests - r.succeeded for r in reports)),
        }
        for name, reports in runs.items()
    ]


def markdown(results: dict[str, list[dict]]) -> str:
    lines = [
        "| Traffic | Policy | p50 ms | p95 ms | Calls | Unanswered |",
        "| --- | --- | ---: | ---: | ---: | ---: |",
    ]
    for scenario, rows in results.items():
        for index, row in enumerate(rows):
            cells = [scenario if index == 0 else "", f"`{row['policy']}`"]
            cells += [f"{row['p50_ms']:,}", f"{row['p95_ms']:,}", str(row["calls"]), str(row["unanswered"])]
            lines.append(f"| {' | '.join(cells)} |".replace("|  |", "| |"))
    return "\n".join(lines) + "\n"


def main(arguments: list[str] | None = None) -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--requests", type=int, default=1000)
    parser.add_argument("--seeds", type=int, default=5)
    parser.add_argument("--max-batch-size", type=int, default=32)
    parser.add_argument("--max-queue-time", type=float, default=0.005)
    parser.add_argument("--output", type=Path, help="new JSON file")
    args = parser.parse_args(arguments)
    results = {
        name: measure(
            scenario,
            requests=args.requests,
            seeds=args.seeds,
            batch_size=args.max_batch_size,
            window=args.max_queue_time,
        )
        for name, scenario in SCENARIOS.items()
    }
    if args.output is not None:
        settings = {name: value for name, value in vars(args).items() if name != "output"}
        with args.output.open("x", encoding="utf-8") as output:
            json.dump({"mode": "simulated", "settings": settings, "results": results}, output, indent=2)
            output.write("\n")
    print(markdown(results), end="")


if __name__ == "__main__":
    main()
