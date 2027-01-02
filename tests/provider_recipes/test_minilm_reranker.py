from __future__ import annotations

import asyncio
import hashlib
import sys
import threading
from types import SimpleNamespace

import pytest
from examples.recipes import minilm_reranker
from examples.recipes.minilm_reranker import MiniLMReranker, local_reranker
from examples.recipes.reranking import Candidate, RerankRequest


class KeywordModel:
    """Score by shared words, and hold the first call until the test releases it."""

    def __init__(self):
        self.calls = []
        self.started = threading.Event()
        self.release = threading.Event()

    def score(self, pairs):
        self.calls.append((len(pairs), threading.current_thread().name))
        self.started.set()
        assert self.release.wait(10)
        return [float(len(set(query.split()) & set(passage.split()))) for query, passage in pairs]


@pytest.mark.asyncio
async def test_waiting_queries_share_one_model_call_off_the_event_loop():
    docs = (Candidate("s", "bus", "bus routes"), Candidate("s", "train", "train times"))
    model = KeywordModel()
    async with local_reranker(model, scope="s") as ranker:
        try:
            first = asyncio.create_task(ranker.process(RerankRequest("s", "bus", docs, 1)))
            assert await asyncio.to_thread(model.started.wait, 10)
            others = [
                asyncio.create_task(ranker.process(RerankRequest("s", query, docs, 1)))
                for query in ("train", "bus")
            ]
            await asyncio.sleep(0)
        finally:
            model.release.set()
        results = await asyncio.gather(first, *others)
    assert [result[0].id for result in results] == ["bus", "train", "bus"]
    assert [count for count, _ in model.calls] == [2, 4]
    assert all(name.startswith("reranker") for _, name in model.calls)


@pytest.mark.asyncio
async def test_cancelled_shutdown_finishes_accepted_queries_without_blocking_the_loop():
    docs = (Candidate("s", "bus", "bus routes"), Candidate("s", "train", "train times"))
    model = KeywordModel()
    requests = []

    async def serve():
        async with local_reranker(model, scope="s") as ranker:
            requests.append(asyncio.create_task(ranker.process(RerankRequest("s", "bus", docs, 1))))
            assert await asyncio.to_thread(model.started.wait, 10)
            requests.append(asyncio.create_task(ranker.process(RerankRequest("s", "train", docs, 1))))
            await asyncio.sleep(0)

    server = asyncio.create_task(serve())
    try:
        while len(requests) < 2:
            await asyncio.sleep(0.001)
        for _ in range(2):  # Cancel the drain twice while the first model call is still running.
            await asyncio.sleep(0.01)
            server.cancel()
        await asyncio.sleep(0.01)
        assert not server.done()
        assert not model.release.is_set()
    finally:
        model.release.set()
    with pytest.raises(asyncio.CancelledError):
        await server
    assert [result[0].id for result in await asyncio.gather(*requests)] == ["bus", "train"]


def test_wrong_files_fail_before_loading_model_code(tmp_path):
    for name in ("tokenizer.json", "model.onnx"):
        (tmp_path / name).write_bytes(b"incorrect")
    with pytest.raises(ValueError, match="revision"):
        MiniLMReranker(tmp_path)
    with pytest.raises(ValueError, match="rows_per_run"):
        MiniLMReranker(tmp_path, rows_per_run=0)


@pytest.fixture
def model(tmp_path, monkeypatch):
    """Load the recipe with a fake tokenizer and session that expose padding mistakes."""
    np = pytest.importorskip("numpy")
    widths = []

    class Tokenizer:
        @staticmethod
        def from_file(path):
            return Tokenizer()

        def no_padding(self):
            pass

        def enable_truncation(self, size, strategy):
            assert (size, strategy) == (512, "only_second")

        def encode_batch(self, pairs):
            return [
                SimpleNamespace(
                    ids=[7] * (len(query) + len(passage)), type_ids=[0] * len(query) + [1] * len(passage)
                )
                for query, passage in pairs
            ]

    class Session:
        def __init__(self, *args, **kwargs):
            self.broken = False

        def run(self, _, inputs):
            widths.append(inputs["input_ids"].shape)
            # The score is the passage length, and only if padding is masked out.
            scores = (inputs["token_type_ids"] * inputs["attention_mask"]).sum(1, keepdims=True)
            return (scores.astype(np.float32) * (np.nan if self.broken else 1),)

    options = SimpleNamespace(add_session_config_entry=lambda *args: None)
    monkeypatch.setitem(
        sys.modules, "onnxruntime", SimpleNamespace(SessionOptions=lambda: options, InferenceSession=Session)
    )
    monkeypatch.setitem(sys.modules, "tokenizers", SimpleNamespace(Tokenizer=Tokenizer))
    for name in minilm_reranker.FILES:
        (tmp_path / name).write_bytes(b"fake")
    digest = hashlib.sha256(b"fake").hexdigest()
    monkeypatch.setattr(minilm_reranker, "FILES", dict.fromkeys(minilm_reranker.FILES, digest))
    reranker = MiniLMReranker(tmp_path, rows_per_run=2)
    reranker.widths = widths
    return reranker


def test_scores_return_in_order_with_similar_lengths_together(model):
    lengths = [30, 1, 29, 2, 10]
    assert model.score([("q", "x" * length) for length in lengths]) == lengths
    assert model.widths == [(2, 3), (2, 30), (1, 31)]


def test_invalid_model_output_is_rejected(model):
    model.session.broken = True
    with pytest.raises(ValueError, match="Unexpected reranker output"):
        model.score([("q", "passage")])
