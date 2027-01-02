"""Measure Text Embeddings Inference with and without AsyncBatcher in front of it."""

from __future__ import annotations

import argparse
import asyncio
import json
import math
import random
import re
import statistics
from datetime import UTC, datetime
from pathlib import Path
from typing import TYPE_CHECKING, Any

from async_batcher.replay import dynamic_batches, generate_traffic, ready_lists, replay, single_calls

from benchmarks.core import metadata

if TYPE_CHECKING:
    import httpx2
    from async_batcher.replay import Arrival, Policy

WORDS = "order parcel refund invoice window garden travel engine recipe winter letter museum".split()
MIN_COSINE = 0.9999


def text(item: Arrival) -> str:
    """Build a distinct text with item.size words from the arrival's key."""
    rng = random.Random(item.key)
    return " ".join(rng.choices(WORDS, k=int(item.size)))


def policies(max_batch_size: int) -> dict[str, Policy]:
    """The direct policies send one text per call and leave batching to the server."""
    return {
        "direct_64": single_calls(concurrency=64),
        "direct_8": single_calls(concurrency=8),
        "ready_lists": ready_lists(max_batch_size=max_batch_size, concurrency=8),
        "batcher": dynamic_batches(max_batch_size=max_batch_size, max_queue_time=0, concurrency=8),
        "batcher_5ms": dynamic_batches(max_batch_size=max_batch_size, max_queue_time=0.005, concurrency=8),
    }


def workloads(rates: dict[str, float], seconds: float) -> dict[str, list[Arrival]]:
    return {
        name: generate_traffic(
            "burst" if name == "burst" else "steady",
            requests=max(1, round(rate * seconds)),
            rate=rate,
            sizes=(8, 8, 8, 64) if name == "mixed lengths" else (8,),
            seed=2027,
            burst_size=32,
        )
        for name, rate in rates.items()
    }


class Server:
    def __init__(self, client: httpx2.AsyncClient) -> None:
        self._client = client

    async def embed(self, batch: list[Arrival]) -> list[list[float]]:
        response = await self._client.post("/embed", json={"inputs": [text(item) for item in batch]})
        response.raise_for_status()
        vectors = response.json()
        if len(vectors) != len(batch) or len({len(vector) for vector in vectors}) != 1:
            raise ValueError("Expected one vector of equal length per input")
        return vectors

    async def info(self) -> dict[str, Any]:
        response = await self._client.get("/info")
        response.raise_for_status()
        return response.json()

    async def inference_batches(self) -> float:
        """Read how many batches the server has run since it started."""
        response = await self._client.get("/metrics")
        response.raise_for_status()
        return read_batches(response.text)


def read_batches(metrics: str) -> float:
    """Count batches with work. The server also records an empty one whenever it goes idle."""

    def value(pattern: str) -> float:
        match = re.search(rf"^{pattern} (\S+)$", metrics, re.MULTILINE)
        if match is None:
            return 0.0
        return float(match.group(1))

    # Every text has more than one token, so the lowest bucket holds only empty batches.
    empty = value(r'te_batch_next_tokens_bucket\{le="1"\}')
    return value("te_batch_next_tokens_count") - empty


def cosine(left: list[float], right: list[float]) -> float:
    dot = sum(a * b for a, b in zip(left, right, strict=True))
    return dot / (math.hypot(*left) * math.hypot(*right))


async def check_results(server: Server, sample: list[Arrival]) -> None:
    """Confirm that lists return the same vectors as single requests, in order."""
    together = await server.embed(sample)
    for item, vector in zip(sample, together, strict=True):
        (alone,) = await server.embed([item])
        if cosine(alone, vector) < MIN_COSINE:
            raise ValueError("A list returned different vectors than single requests")


async def experiment(
    server: Server, rates: dict[str, float], *, seconds: float, repetitions: int, max_batch_size: int
) -> dict[str, Any]:
    traffic = workloads(rates, seconds)
    await check_results(server, traffic["burst"][:8])
    report: dict[str, Any] = {
        "mode": "local",
        "started_at": datetime.now(UTC).isoformat(),
        "environment": await asyncio.to_thread(metadata),
        "server": await server.info(),
        "rates_per_second": rates,
        "seconds": seconds,
        "trials": [],
    }
    cases = [
        (name, policy)
        for name in traffic
        for policy in policies(max_batch_size)
        if policy != "ready_lists" or name == "burst"
    ]
    for repetition in range(repetitions):
        order = cases.copy()
        random.Random(repetition).shuffle(order)
        for name, policy in order:
            before = await server.inference_batches()
            result = await replay(traffic[name], policies(max_batch_size)[policy], server.embed)
            after = await server.inference_batches()
            report["trials"].append(
                {
                    "traffic": name,
                    "case": policy,
                    "repetition": repetition,
                    "server_batches": after - before,
                    "report": result.to_dict(),
                }
            )
    return report


def markdown(report: dict[str, Any]) -> str:
    lines = [
        "| Traffic | Policy | p50 ms | p95 ms (range) | HTTP calls | Server batches | Unanswered |",
        "| --- | --- | ---: | ---: | ---: | ---: | ---: |",
    ]
    cases = dict.fromkeys((trial["traffic"], trial["case"]) for trial in report["trials"])
    names = list(report["rates_per_second"])
    for name, policy in sorted(cases, key=lambda case: (names.index(case[0]), case[1])):
        trials = [t for t in report["trials"] if (t["traffic"], t["case"]) == (name, policy)]
        reports = [trial["report"] for trial in trials]

        latencies = [r["latency_seconds"] for r in reports if r["latency_seconds"] is not None]
        p50, p95 = ([1000 * values[key] for values in latencies] or [math.nan] for key in ("p50", "p95"))
        calls = statistics.median(r["calls"] for r in reports)
        batches = statistics.median(trial["server_batches"] for trial in trials)
        lost = statistics.median(r["requests"] - r["succeeded"] for r in reports)
        lines.append(
            f"| {name} | `{policy}` | {statistics.median(p50):,.1f} "
            f"| {statistics.median(p95):,.1f} ({min(p95):,.0f} to {max(p95):,.0f}) "
            f"| {calls:g} | {batches:g} | {lost:g} |"
        )
    return "\n".join(lines) + "\n"


async def run(args: argparse.Namespace) -> dict[str, Any]:
    import httpx2

    rates = {
        "sparse": args.sparse_rate,
        "burst": args.burst_rate,
        "steady": args.steady_rate,
        "overload": args.overload_rate,
        "mixed lengths": args.mixed_rate,
    }
    limits = httpx2.Limits(max_connections=128, max_keepalive_connections=128)
    async with httpx2.AsyncClient(
        base_url=args.url, timeout=60, limits=limits, trust_env=False, follow_redirects=False
    ) as client:
        return await experiment(
            Server(client),
            rates,
            seconds=args.seconds,
            repetitions=args.repetitions,
            max_batch_size=args.max_batch_size,
        )


def main(arguments: list[str] | None = None) -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--url", default="http://127.0.0.1:8080", help="address of your local server")
    parser.add_argument("--output", type=Path, required=True, help="new JSON file")
    parser.add_argument("--seconds", type=float, default=3, help="arrival time per trial")
    parser.add_argument("--repetitions", type=int, default=5)
    parser.add_argument("--max-batch-size", type=int, default=32)
    parser.add_argument("--sparse-rate", type=float, default=5)
    parser.add_argument("--burst-rate", type=float, default=32)
    parser.add_argument("--steady-rate", type=float, default=100)
    parser.add_argument("--overload-rate", type=float, default=600)
    parser.add_argument("--mixed-rate", type=float, default=50)
    args = parser.parse_args(arguments)
    if args.output.exists():
        parser.error("Use a new output file for each run")
    report = asyncio.run(run(args))
    with args.output.open("x", encoding="utf-8") as output:
        output.write(json.dumps(report, indent=2, allow_nan=False) + "\n")
    print(markdown(report), end="")


if __name__ == "__main__":
    main()
