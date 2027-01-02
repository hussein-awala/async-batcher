from __future__ import annotations

import asyncio
import json
import math
import tempfile
import unittest
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path
from unittest.mock import patch

from benchmarks.embeddings import BATCH, MODES, cosine, experiment, main, trial, workloads


class FakeEncoder:
    """Distinct one-hot vectors make every routing mistake visible."""

    def __init__(self):
        self.ids = {}

    def tokenize(self, question):
        index = self.ids.setdefault(question, len(self.ids))
        return (index,) * (44 if len(question) > 40 else 8)

    def encode_many(self, rows):
        return [(0.0,) * row[0] + (1.0,) + (0.0,) * (383 - row[0]) for row in rows]


class EmbeddingTests(unittest.IsolatedAsyncioTestCase):
    async def test_complete_comparison_without_model_dependencies(self):
        before = set(asyncio.all_tasks())
        with ThreadPoolExecutor(max_workers=2) as pool:
            report = await experiment(FakeEncoder(), pool, repetitions=1, seed=7)
        self.assertEqual(set(asyncio.all_tasks()), before)
        json.dumps(report, allow_nan=False)
        cases = {(row["scenario"], row["mode"]): row for row in report["trials"]}
        self.assertEqual(set(cases), {(s, m) for s in MODES for m in MODES[s]})
        for (scenario, mode), result in cases.items():
            n = 32 if scenario == "isolated" else 64
            self.assertEqual(result["requests"], n)
            self.assertEqual(result["latency_ms"]["samples"], n)
            self.assertEqual(len(result["raw_latency_ms"]), n)
            self.assertEqual(result["calls"], len(result["batch_shapes"]))
            self.assertTrue(all(1 <= size <= BATCH for size, _ in result["batch_shapes"]))
            self.assertEqual(result["encoded_rows"], 16 if mode in ("native_unique", "shared") else n)
            self.assertEqual(result["min_cosine"], 1)
            if scenario == "isolated" or mode in ("single", "parallel_2"):
                self.assertEqual(result["calls"], n)
        self.assertEqual(cases["mixed", "native"]["padded_positions"], 64 * 44)
        self.assertEqual(cases["mixed", "grouped"]["padded_positions"], 56 * 8 + 8 * 44)
        self.assertEqual(cases["uniform", "dynamic"]["calls"], 8)

    async def test_reversed_vectors_are_detected(self):
        encoder = FakeEncoder()
        rows = workloads(encoder)["uniform"][:BATCH]
        expected = dict(zip(rows, encoder.encode_many(rows), strict=True))
        encode = encoder.encode_many
        encoder.encode_many = lambda inputs: encode(inputs)[::-1]
        with ThreadPoolExecutor(max_workers=1) as pool:
            with self.assertRaisesRegex(ValueError, "single-row reference"):
                await trial(encoder, pool, "uniform", "dynamic", rows, expected)

    def test_cli_refuses_to_overwrite_a_model_file(self):
        with tempfile.TemporaryDirectory() as source, patch("sys.stderr"):
            path = Path(source) / "model.onnx"
            path.write_bytes(b"fixture")
            with self.assertRaises(SystemExit) as error:
                main(["--model-dir", source, "--output", str(path)])
            self.assertEqual(error.exception.code, 2)
            self.assertEqual(path.read_bytes(), b"fixture")

    def test_bad_vectors_are_rejected(self):
        reference = (1.0,) * 384
        for bad in ((), (math.nan,) * 384, (0.0,) * 384, (math.inf,) * 384, (-1.0,) * 384):
            with self.subTest(value=bad[:1]), self.assertRaises(ValueError):
                cosine(bad, reference)

    def test_cannot_silently_truncate_long_inputs(self):
        encoder = FakeEncoder()
        encoder.tokenize = lambda text: (1,) * 8
        with self.assertRaisesRegex(ValueError, "Unexpected token lengths"):
            workloads(encoder)


if __name__ == "__main__":
    unittest.main()
