"""Measure a local cross-encoder scoring one query per call, or concurrent queries together."""

from __future__ import annotations

import argparse
import json
import random
import statistics
import time
from datetime import UTC, datetime
from pathlib import Path
from typing import TYPE_CHECKING, Any

from benchmarks.core import metadata

if TYPE_CHECKING:
    from collections.abc import Callable

    Pairs = list[tuple[str, str]]

WORDS = "order parcel refund invoice window garden travel engine recipe winter letter museum".split()
QUERIES = 8
CANDIDATES = 10
LENGTHS = {"similar lengths": (40,), "mixed lengths": (15, 40, 120)}


def workloads() -> dict[str, list[Pairs]]:
    rng = random.Random(2027)

    def words(count: int) -> str:
        return " ".join(rng.choices(WORDS, k=count))

    result = {}
    for name, lengths in LENGTHS.items():
        queries = [words(6) for _ in range(QUERIES)]
        result[name] = [[(query, words(rng.choice(lengths))) for _ in range(CANDIDATES)] for query in queries]
    return result


def experiment(score: Callable[[Pairs], list[float]], repetitions: int) -> dict[str, Any]:
    """Alternate both orders, and require equal scores up to rounding."""
    traffic = workloads()
    report: dict[str, Any] = {
        "mode": "local",
        "started_at": datetime.now(UTC).isoformat(),
        "environment": metadata(),
        "trials": [],
    }
    for queries in traffic.values():
        score(queries[0])
    for repetition in range(repetitions):
        for name, queries in traffic.items():
            together = [pair for query in queries for pair in query]
            results = {}
            cases = ["one query per call", "queries together"]
            for case in cases if repetition % 2 else reversed(cases):
                started = time.perf_counter()
                if case == "queries together":
                    results[case] = score(together)
                else:
                    results[case] = [value for query in queries for value in score(query)]
                elapsed = time.perf_counter() - started
                report["trials"].append({"workload": name, "case": case, "seconds": elapsed})
            difference = max(abs(a - b) for a, b in zip(*results.values(), strict=True))
            if difference > 0.001:
                raise ValueError("Scores depend on the other pairs in a call")
    return report


def main(arguments: list[str] | None = None) -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--model-dir", type=Path, required=True)
    parser.add_argument("--repetitions", type=int, default=10)
    parser.add_argument("--output", type=Path, required=True, help="new JSON file")
    args = parser.parse_args(arguments)
    if args.repetitions < 1:
        parser.error("repetitions must be positive")
    if args.output.exists():
        parser.error("Use a new output file for each run")
    from examples.recipes.minilm_reranker import FILES, REVISION, MiniLMReranker

    model = MiniLMReranker(args.model_dir)
    report = experiment(model.score, args.repetitions)
    report["model"] = {"revision": REVISION, "sha256": FILES, "rows_per_run": model.rows_per_run}
    with args.output.open("x", encoding="utf-8") as output:
        output.write(json.dumps(report, indent=2, allow_nan=False) + "\n")
    print("| Passages | Calls | Median ms | Fastest | Slowest |\n| --- | --- | ---: | ---: | ---: |")
    for name, case in dict.fromkeys((trial["workload"], trial["case"]) for trial in report["trials"]):
        times = [1000 * t["seconds"] for t in report["trials"] if (t["workload"], t["case"]) == (name, case)]
        print(f"| {name} | {case} | {statistics.median(times):.0f} | {min(times):.0f} | {max(times):.0f} |")


if __name__ == "__main__":
    main()
