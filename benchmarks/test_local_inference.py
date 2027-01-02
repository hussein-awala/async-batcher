"""Check the local inference harnesses without a model, a server or optional packages."""

from __future__ import annotations

import asyncio
import unittest

from benchmarks.local_rerank import experiment as rerank_experiment
from benchmarks.tei_embeddings import experiment, markdown, read_batches, text


class FakeServer:
    def __init__(self, *, mixed_up: bool = False):
        self.batches = 0
        self.mixed_up = mixed_up

    async def embed(self, batch):
        self.batches += 1
        vectors = [[100.0, float(len(text(item)))] for item in batch]
        return vectors[::-1] if self.mixed_up else vectors

    async def info(self):
        return {"version": "fake"}

    async def inference_batches(self):
        return float(self.batches)


RATES = {"burst": 3200, "steady": 1000, "mixed lengths": 1000}


class LocalInferenceTest(unittest.TestCase):
    def test_server_experiment_covers_every_case(self):
        server = FakeServer()
        report = asyncio.run(experiment(server, RATES, seconds=0.02, repetitions=1, max_batch_size=8))
        self.assertEqual(len(report["trials"]), 5 + 4 + 4)
        for trial in report["trials"]:
            self.assertEqual(trial["report"]["succeeded"], trial["report"]["requests"])
            self.assertEqual(trial["server_batches"], trial["report"]["calls"])
        self.assertEqual(len(markdown(report).splitlines()), 2 + 13)

    def test_reordered_vectors_are_detected(self):
        with self.assertRaisesRegex(ValueError, "different vectors"):
            asyncio.run(
                experiment(FakeServer(mixed_up=True), RATES, seconds=0.02, repetitions=1, max_batch_size=8)
            )

    def test_empty_server_batches_are_not_counted(self):
        metrics = (
            '# TYPE te_batch_next_tokens histogram\nte_batch_next_tokens_bucket{le="1"} 3\n'
            'te_batch_next_tokens_bucket{le="16"} 9\nte_batch_next_tokens_count 10\n'
        )
        self.assertEqual(read_batches(metrics), 7)
        self.assertEqual(read_batches(""), 0)

    def test_rerank_experiment_compares_equal_scores(self):
        calls = []

        def score(pairs):
            calls.append(len(pairs))
            return [float(len(passage)) for _, passage in pairs]

        report = rerank_experiment(score, 1)
        self.assertEqual(len(report["trials"]), 4)
        self.assertEqual(sorted(set(calls)), [10, 80])

    def test_rerank_experiment_rejects_dependent_scores(self):
        with self.assertRaisesRegex(ValueError, "depend on the other pairs"):
            rerank_experiment(lambda pairs: [float(len(pairs))] * len(pairs), 1)


if __name__ == "__main__":
    unittest.main()
