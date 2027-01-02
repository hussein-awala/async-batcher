"""A caller may use any compatible async encoder, with no second SDK installed."""

from __future__ import annotations

from typing import TYPE_CHECKING, assert_type

from async_batcher import Capacity, GroupedBatcher
from async_batcher.qdrant import Hit, Hybrid, Search, TextSearch, retrieval_groups, text_retrieval_groups

if TYPE_CHECKING:
    from qdrant_client import AsyncQdrantClient
    from qdrant_client.http.models import SparseVector


async def encode(inputs: list[tuple[int, ...]]) -> list[tuple[float, ...]]:
    return [(1.0, 0.0) for _ in inputs]


async def encode_text(inputs: list[str]) -> list[list[float]]:
    return [[1.0, 0.0] for _ in inputs]


async def encode_terms(inputs: list[str]) -> list[SparseVector]:
    raise NotImplementedError


async def retrieve(client: AsyncQdrantClient) -> None:
    groups = retrieval_groups(client=client, collection="docs", embed_many=encode, dimensions=2)
    assert_type(groups, GroupedBatcher[str, Search, tuple[Hit, ...]])
    async with groups:
        hits = await groups.process(Search("docs", "guides", (42,), 2))
        assert_type(hits, tuple[Hit, ...])
        for hit in hits:
            assert_type(hit.score, float)

    texts = text_retrieval_groups(
        client=client, collection="docs", embed_many=encode_text, dimensions=2, max_batch_bytes=4096
    )
    assert_type(texts, GroupedBatcher[str, TextSearch, tuple[Hit, ...]])
    async with texts:
        assert_type(await texts.process(TextSearch("docs", "guides", "Help", 2)), tuple[Hit, ...])

    hybrid = text_retrieval_groups(
        client=client,
        collection="docs",
        embed_many=encode_text,
        dimensions=2,
        using="dense",
        scope_field="metadata.tenant",
        payload_fields=["title"],
        hybrid=Hybrid(embed_sparse_many=encode_terms, using="terms"),
        capacity=Capacity(max_concurrent=2).share(),
    )
    assert_type(hybrid, GroupedBatcher[str, TextSearch, tuple[Hit, ...]])
