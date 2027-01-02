"""Composition checks. Real SDK request mapping and local Qdrant, no paid calls or weights."""

from __future__ import annotations

import asyncio
import json
from unittest.mock import AsyncMock, call

import pytest

httpx2 = pytest.importorskip("httpx2")
pytest.importorskip("openai")
pytest.importorskip("qdrant_client")

from examples.recipes.flan_t5 import FlanT5  # noqa: E402
from examples.recipes.local_rag import POLICIES, QUESTION, run_demo  # noqa: E402
from examples.recipes.minilm import MiniLMEncoder  # noqa: E402
from examples.recipes.openai_embeddings import OpenAIEmbeddings  # noqa: E402
from examples.recipes.qdrant_retrieval import Search, retrieval_groups  # noqa: E402
from openai import AsyncOpenAI  # noqa: E402
from qdrant_client import AsyncQdrantClient, models  # noqa: E402


@pytest.mark.asyncio
@pytest.mark.parametrize("duplicate_index", [False, True])
async def test_openai_indices_reach_the_right_filtered_search(duplicate_index, monkeypatch):
    payloads = []

    async def transport(request: httpx2.Request) -> httpx2.Response:
        body = json.loads(request.content)
        payloads.append(body["input"])
        # Construct the second vector first, optionally making both claim the same index.
        return httpx2.Response(
            200,
            json={
                "object": "list",
                "model": body["model"],
                "data": [
                    {"object": "embedding", "index": 0 if duplicate_index else 1, "embedding": [0.0, 1.0]},
                    {"object": "embedding", "index": 0, "embedding": [1.0, 0.0]},
                ],
                "usage": {"prompt_tokens": 2, "total_tokens": 2},
            },
        )

    db = AsyncQdrantClient(":memory:")
    try:
        await db.create_collection(
            collection_name="test",
            vectors_config=models.VectorParams(size=2, distance=models.Distance.COSINE),
        )
        await db.upsert(
            collection_name="test",
            points=[
                models.PointStruct(id=10 * c + i, vector=v, payload={"scope": "north", "catalog": catalog})
                for c, catalog in enumerate(("current", "archive"))
                for i, v in enumerate(([1.0, 0.0], [0.0, 1.0]))
            ],
        )
        calls = AsyncMock(wraps=db.query_batch_points)
        monkeypatch.setattr(db, "query_batch_points", calls)
        http = httpx2.AsyncClient(transport=httpx2.MockTransport(transport), trust_env=False)
        async with AsyncOpenAI(
            api_key="offline", base_url="https://example.invalid/v1", http_client=http, max_retries=0
        ) as sdk:
            model = OpenAIEmbeddings(client=sdk, model="text-embedding-3-small", dimensions=2)
            async with retrieval_groups(
                client=db,
                collection="test",
                embed_many=model.embed_many,
                dimensions=model.dimensions,
                max_batch_size=3,
                max_queue_time=60,
            ) as searches:
                async with asyncio.timeout(5):
                    results = await asyncio.gather(
                        searches.process(Search("north", "current", (5,), 1)),
                        searches.process(Search("north", "archive", (7,), 1)),
                        searches.process(Search("north", "archive", (5,), 1)),
                        return_exceptions=True,
                    )
        assert payloads == [[[5], [7]]]
        if duplicate_index:
            assert all(isinstance(exc, ValueError) for exc in results)
            calls.assert_not_awaited()
        else:
            assert [[hit.id for hit in hits] for hits in results] == [[0], [11], [10]]
            calls.assert_awaited_once()
    finally:
        await db.close()


@pytest.mark.asyncio
@pytest.mark.parametrize("question", [QUESTION, "The refund period is 30 days."])
async def test_each_answer_uses_one_authorized_source(monkeypatch, question):
    # The second query is also a document. Reusing its document vector as a query
    # would rank the shipping passage first for three of the four callers.
    monkeypatch.setattr("examples.recipes.local_rag.QUESTION", question)

    class SyntheticEncoder:
        dimensions = 2
        max_tokens = 20

        def tokenize(self, text):
            if text == "The refund period is 30 days.":
                return (3, 4)
            return (int("refund" in text), int("Parcels" in text))

        def encode_documents(self, rows):
            return [tuple(map(float, row)) for row in rows]

        def encode_queries(self, rows):
            assert all(row == self.tokenize(question) for row in rows)
            return [(1.0, 0.0) for _ in rows]

    def read_passage(prompt, passage):
        assert prompt == question
        assert passage.startswith("The refund period is ")
        return passage.removeprefix("The refund period is ").rstrip(".")

    results = await run_demo(SyntheticEncoder(), read_passage)
    assert [(a.scope, a.catalog, a.source_id, a.text) for a in results] == [
        (scope, catalog, i * 2, f"{days} days") for i, (scope, catalog, days) in enumerate(POLICIES)
    ]


@pytest.mark.asyncio
@pytest.mark.parametrize("failure", ["create", "index", "upsert"])
async def test_local_server_cleanup_only_deletes_a_collection_we_created(monkeypatch, failure):
    db = AsyncMock()
    db.create_collection.return_value = failure != "create"
    if failure == "index":
        db.create_payload_index.side_effect = RuntimeError("index failed")
    db.upsert.side_effect = RuntimeError("write failed")
    monkeypatch.setattr("examples.recipes.local_rag.AsyncQdrantClient", lambda **kwargs: db)

    class Encoder:
        dimensions = 2

        def tokenize(self, text):
            return (1,)

        def encode_documents(self, rows):
            return [(1.0, 0.0) for _ in rows]

    messages = {"create": "Could not create", "index": "index failed", "upsert": "write failed"}
    with pytest.raises(RuntimeError, match=messages[failure]):
        await run_demo(Encoder(), str, qdrant_port=6333)
    if failure != "create":
        name = db.create_collection.await_args.kwargs["collection_name"]
        fields = ("scope", "catalog") if failure == "upsert" else ("scope",)
        assert db.create_payload_index.await_args_list == [
            call(
                collection_name=name,
                field_name=field,
                field_schema=models.PayloadSchemaType.KEYWORD,
                wait=True,
            )
            for field in fields
        ]
        db.delete_collection.assert_awaited_once_with(collection_name=name)
    else:
        db.create_payload_index.assert_not_awaited()
        db.delete_collection.assert_not_awaited()
    if failure != "upsert":
        db.upsert.assert_not_awaited()
    db.close.assert_awaited_once()


@pytest.mark.parametrize("loader", [MiniLMEncoder, FlanT5])
def test_unexpected_weight_files_fail_before_loading_model_code(loader, tmp_path):
    for name in (
        "tokenizer.json",
        "encoder_model_quantized.onnx",
        "decoder_model_quantized.onnx",
        "model.onnx",
    ):
        (tmp_path / name).write_bytes(b"incorrect")
    with pytest.raises(ValueError, match="revision"):
        loader(tmp_path)
