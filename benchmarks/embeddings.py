"""Measure local MiniLM inference on a bounded set of synthetic questions."""

from __future__ import annotations

import argparse
import asyncio
import json
import math
import random
import statistics
import time
from collections import Counter
from concurrent.futures import ThreadPoolExecutor
from contextlib import AsyncExitStack
from datetime import UTC, datetime
from pathlib import Path

from async_batcher import AsyncBatcher, CoalescingBatcher, GroupedBatcher

from benchmarks.core import metadata, percentiles

MODES = {
    "isolated": ("single", "dynamic", "wait_2ms"),
    "uniform": ("single", "parallel_2", "native", "dynamic", "wait_2ms"),
    "mixed": ("single", "parallel_2", "native", "dynamic", "grouped"),
    "repeated": ("single", "parallel_2", "dynamic", "shared", "native_unique"),
}
WAVE = 16
BATCH = 8
MIN_COSINE = 0.99999


def workloads(encoder):
    questions = [
        f"Where is my {color} {item}?"
        for color in "blue red white black green yellow orange pink".split()
        for item in "dress watch coat hat shirt ring bag book".split()
    ]
    extra = " I placed an order last week and the tracking number still says it is on the way." * 2
    short = [encoder.tokenize(question) for question in questions]
    mixed = [encoder.tokenize(q + extra) if i % BATCH == 3 else short[i] for i, q in enumerate(questions)]
    long = mixed[3::BATCH]
    if not all(0 < len(row) <= 16 for row in short) or not all(16 < len(row) <= 64 for row in long):
        raise ValueError("Unexpected token lengths for the short and long buckets")
    if len(set(short + long)) != len(short) + len(long):
        raise ValueError("Tokenization collapsed distinct benchmark inputs")
    return {
        "isolated": short[:32],
        "uniform": short,
        "mixed": mixed,
        "repeated": [row for i in range(0, len(short), WAVE) for row in short[i : i + 4] * 4],
    }


def cosine(actual, reference):
    if len(actual) != 384 or len(reference) != 384:
        raise ValueError("Expected 384-dimensional MiniLM vectors")
    scale = math.hypot(*actual) * math.hypot(*reference)
    if not math.isfinite(scale) or scale == 0:
        raise ValueError("Invalid embedding norm")
    similarity = sum(x * y for x, y in zip(actual, reference, strict=True)) / scale
    if not math.isfinite(similarity) or similarity < MIN_COSINE:
        raise ValueError("Embedding differs from the single-row reference")
    return similarity


async def trial(encoder, pool, scenario, mode, rows, reference):
    """Run one case. Validate every caller's vector after the timed section."""
    loop = asyncio.get_running_loop()
    wave_size = 1 if scenario == "isolated" else WAVE
    slots = asyncio.Semaphore(2 if mode == "parallel_2" else 1)
    shapes = []
    latencies = []
    outputs = []

    async def many(batch):
        # The same global limit applies across all length groups.
        async with slots:
            shapes.append((len(batch), max(map(len, batch))))
            return await loop.run_in_executor(pool, encoder.encode_many, batch)

    def batcher(ceiling=64):
        return AsyncBatcher.from_callable(
            many,
            max_batch_size=BATCH,
            max_queue_size=WAVE,
            max_batch_cost=BATCH * 64,
            item_cost=lambda _: ceiling,
            max_queue_time=0.002 if mode == "wait_2ms" else 0,
            concurrency=1,
        )

    async with AsyncExitStack() as stack:
        dispatcher = None
        if mode == "grouped":
            dispatcher = await stack.enter_async_context(
                GroupedBatcher(batcher, group_key=lambda row: 16 if len(row) <= 16 else 64, max_groups=2)
            )
        elif mode in ("dynamic", "wait_2ms", "shared"):
            dispatcher = await stack.enter_async_context(batcher())
            if mode == "shared":
                dispatcher = await stack.enter_async_context(
                    CoalescingBatcher(dispatcher, key=lambda row: row, max_keys=WAVE, max_waiters=WAVE)
                )

        async def caller(row, start):
            if dispatcher is None:
                (vector,) = await many([row])
            else:
                vector = await dispatcher.process(row)
            latencies.append((time.perf_counter() - start) * 1000)
            return vector

        started = time.perf_counter()
        for i in range(0, len(rows), wave_size):
            wave = rows[i : i + wave_size]
            start = time.perf_counter()
            if mode == "native_unique":
                # In the repeated case, the caller already knows all four distinct questions.
                unique = list(dict.fromkeys(wave))
                by_input = dict(zip(unique, await many(unique), strict=True))
                outputs.extend(by_input[row] for row in wave)
                latencies.extend([(time.perf_counter() - start) * 1000] * len(wave))
            elif mode == "native":
                for j in range(0, len(wave), BATCH):
                    vectors = await many(wave[j : j + BATCH])
                    outputs.extend(vectors)
                    latencies.extend([(time.perf_counter() - start) * 1000] * len(vectors))
            else:
                async with asyncio.TaskGroup() as group:
                    tasks = [group.create_task(caller(row, start)) for row in wave]
                outputs.extend(task.result() for task in tasks)
        elapsed = time.perf_counter() - started

    minimum = min(cosine(vec, reference[row]) for row, vec in zip(rows, outputs, strict=True))
    return {
        "scenario": scenario,
        "mode": mode,
        "requests": len(rows),
        "calls": len(shapes),
        "encoded_rows": sum(n for n, _ in shapes),
        "padded_positions": sum(n * width for n, width in shapes),
        "min_cosine": minimum,
        "elapsed_seconds": elapsed,
        "requests_per_second": len(rows) / elapsed,
        "latency_ms": percentiles(latencies),
        "raw_latency_ms": latencies,
        "batch_shapes": shapes,
    }


async def experiment(encoder, pool, repetitions, seed):
    if repetitions < 1:
        raise ValueError("repetitions must be positive")
    samples = workloads(encoder)
    report = {
        "schema_version": 1,
        "started_at": datetime.now(UTC).isoformat(),
        "environment": await asyncio.to_thread(metadata),
        "repetitions": repetitions,
        "seed": seed,
        "batch_size": BATCH,
        "wave_sizes": {name: 1 if name == "isolated" else WAVE for name in samples},
        "token_lengths": {name: dict(Counter(map(len, rows))) for name, rows in samples.items()},
        "trials": [],
    }
    # Warm the shared session and executor, retaining a scalar control per distinct input.
    loop = asyncio.get_running_loop()
    reference = {}
    for rows in samples.values():
        for row in rows:
            if row not in reference:
                (reference[row],) = await loop.run_in_executor(pool, encoder.encode_many, [row])
        await loop.run_in_executor(pool, encoder.encode_many, rows[:BATCH])

    cases = [(name, mode) for name, modes in MODES.items() for mode in modes]
    for repetition in range(repetitions):
        order = cases.copy()
        random.Random(seed + repetition).shuffle(order)
        for scenario, mode in order:
            async with asyncio.timeout(120):
                result = await trial(encoder, pool, scenario, mode, samples[scenario], reference)
            report["trials"].append({"repetition": repetition + 1, **result})
    report["finished_at"] = datetime.now(UTC).isoformat()
    return report


def main(argv=None):
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--model-dir", type=Path, required=True)
    parser.add_argument("--output", type=Path, required=True)
    parser.add_argument("--repetitions", type=int, default=5)
    parser.add_argument("--seed", type=int, default=2027)
    args = parser.parse_args(argv)
    if args.repetitions < 1:
        parser.error("repetitions must be positive")

    if args.output.exists():
        parser.error("Use a new output file for each run")

    import onnxruntime as ort
    from examples.recipes.minilm import FILES, REVISION, MiniLMEncoder

    ort.disable_telemetry_events()
    encoder = MiniLMEncoder(args.model_dir)
    with ThreadPoolExecutor(max_workers=2) as pool:
        report = asyncio.run(experiment(encoder, pool, args.repetitions, args.seed))
    report["model"] = {
        "repository": "sentence-transformers/all-MiniLM-L6-v2",
        "revision": REVISION,
        "sha256": FILES,
    }
    args.output.parent.mkdir(parents=True, exist_ok=True)
    with args.output.open("x", encoding="utf-8") as output:
        output.write(json.dumps(report, indent=2, allow_nan=False) + "\n")
    print("workload / policy | median requests/s | median p95 ms | median model calls")
    for scenario, modes in MODES.items():
        for mode in modes:
            rows = [r for r in report["trials"] if r["scenario"] == scenario and r["mode"] == mode]
            rate = statistics.median(r["requests_per_second"] for r in rows)
            p95 = statistics.median(r["latency_ms"]["p95"] for r in rows)
            calls = statistics.median(r["calls"] for r in rows)
            print(f"{scenario} / {mode} | {rate:.1f} | {p95:.2f} | {calls:g}")


if __name__ == "__main__":
    main()
