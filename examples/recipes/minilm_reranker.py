"""Rerank passages with a small, pinned cross-encoder on the local CPU."""

from __future__ import annotations

import argparse
import asyncio
import hashlib
from concurrent.futures import ThreadPoolExecutor
from contextlib import asynccontextmanager
from pathlib import Path
from typing import TYPE_CHECKING

from examples.recipes.reranking import Candidate, RerankRequest, pair_batcher

if TYPE_CHECKING:
    from collections.abc import AsyncIterator

    from async_batcher import AsyncBatcher
    from examples.recipes.reranking import RankedDocument

REVISION = "233902d25c440f23af6f7d6e94d2946bac0bee0a"
FILES = {
    "tokenizer.json": "d241a60d5e8f04cc1b2b3e9ef7a4921b27bf526d9f6050ab90f9267a1f9e5c66",
    "model.onnx": "5d3e70fd0c9ff14b9b5169a51e957b7a9c74897afd0a35ce4bd318150c1d4d4a",
}


class MiniLMReranker:
    """Score query-passage pairs with ms-marco-MiniLM-L6-v2. Scores are unbounded logits."""

    max_tokens = 512  # Includes the query, the passage and three special tokens.

    def __init__(self, path: Path, *, rows_per_run: int = 8) -> None:
        if type(rows_per_run) is not int or rows_per_run < 1:
            raise ValueError("rows_per_run must be a positive integer")
        for name, digest in FILES.items():
            with (path / name).open("rb") as stream:
                if hashlib.file_digest(stream, "sha256").hexdigest() != digest:
                    raise ValueError(f"Expected {name} from revision {REVISION}")

        import onnxruntime as ort
        from tokenizers import Tokenizer

        self.rows_per_run = rows_per_run
        self.tokenizer = Tokenizer.from_file(str(path / "tokenizer.json"))
        self.tokenizer.no_padding()
        # A long passage loses its end. The query is always kept whole.
        self.tokenizer.enable_truncation(self.max_tokens, strategy="only_second")
        options = ort.SessionOptions()
        options.intra_op_num_threads = 2
        options.inter_op_num_threads = 1
        options.add_session_config_entry("session.intra_op.allow_spinning", "0")
        self.session = ort.InferenceSession(
            str(path / "model.onnx"), sess_options=options, providers=["CPUExecutionProvider"]
        )

    def score(self, pairs: list[tuple[str, str]]) -> list[float]:
        """Return one score per pair, in order. Blocking: call it from a worker thread."""
        import numpy as np

        rows = self.tokenizer.encode_batch(pairs)
        # Pairs of similar length share a model run, so short ones need little padding.
        order = sorted(range(len(rows)), key=lambda index: len(rows[index].ids))
        scores = [0.0] * len(rows)
        for start in range(0, len(order), self.rows_per_run):
            chunk = order[start : start + self.rows_per_run]
            width = len(rows[chunk[-1]].ids)
            ids, mask, types = (np.zeros((len(chunk), width), dtype=np.int64) for _ in range(3))
            for line, index in enumerate(chunk):
                length = len(rows[index].ids)
                ids[line, :length] = rows[index].ids
                mask[line, :length] = 1
                types[line, :length] = rows[index].type_ids
            (logits,) = self.session.run(
                None, {"input_ids": ids, "attention_mask": mask, "token_type_ids": types}
            )
            if logits.shape != (len(chunk), 1) or not np.isfinite(logits).all():
                raise ValueError("Unexpected reranker output")
            for index, value in zip(chunk, logits[:, 0].tolist(), strict=True):
                scores[index] = value
        return scores


@asynccontextmanager
async def local_reranker(
    model: MiniLMReranker, *, scope: str, max_pairs: int = 64, max_queue_time: float = 0
) -> AsyncIterator[AsyncBatcher[RerankRequest, tuple[RankedDocument, ...]]]:
    """Rank concurrent queries together, with one model run at a time in a worker thread."""
    loop = asyncio.get_running_loop()
    with ThreadPoolExecutor(max_workers=1, thread_name_prefix="reranker") as pool:

        async def score_pairs(pairs: list[tuple[str, str]]) -> list[float]:
            return await loop.run_in_executor(pool, model.score, pairs)

        batcher = pair_batcher(score_pairs, scope=scope, max_pairs=max_pairs, max_queue_time=max_queue_time)
        try:
            yield batcher
        finally:
            await _drain(batcher)


async def _drain(batcher: AsyncBatcher[RerankRequest, tuple[RankedDocument, ...]]) -> None:
    """Finish accepted requests before the thread pool closes, even if cancelled meanwhile."""
    closing = asyncio.create_task(batcher.stop())
    cancelled = False
    while not closing.done():
        try:
            await asyncio.shield(closing)
        except asyncio.CancelledError:
            cancelled = True
    closing.result()
    if cancelled:
        raise asyncio.CancelledError


async def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--model-dir", type=Path, required=True)
    args = parser.parse_args()
    passages = (
        Candidate("demo", "museums", "Berlin is well known for its museums."),
        Candidate("demo", "population", "About 3.5 million registered inhabitants live in Berlin."),
        Candidate("demo", "trains", "Trains from Berlin to Hamburg take about two hours."),
    )
    questions = ("How many people live in Berlin?", "How long is the train ride to Hamburg?")
    model = await asyncio.to_thread(MiniLMReranker, args.model_dir)
    async with local_reranker(model, scope="demo") as ranker:
        answers = await asyncio.gather(
            *(ranker.process(RerankRequest("demo", question, passages, top_k=1)) for question in questions)
        )
    for question, (best,) in zip(questions, answers, strict=True):
        print(f"{question} -> {best.id} ({best.score:.2f})")


if __name__ == "__main__":
    asyncio.run(main())
