from __future__ import annotations

from typing import TYPE_CHECKING

from async_batcher.qdrant import Search, TextSearch, retrieval_groups, text_retrieval_groups

if TYPE_CHECKING:
    from qdrant_client import AsyncQdrantClient


async def encode(inputs: list[tuple[int, ...]]) -> list[tuple[float, ...]]:
    return [(0.0,) for _ in inputs]


async def invalid(client: AsyncQdrantClient) -> None:
    retrieval_groups(client=object(), collection="docs", embed_many=encode, dimensions=1)  # error: arg-type
    retrieval_groups(client=client, collection="docs", embed_many=sum, dimensions=1)  # error: arg-type
    groups = retrieval_groups(client=client, collection="docs", embed_many=encode, dimensions=1)
    Search("docs", "guides", "raw", 1)  # error: arg-type
    await groups.process((42,))  # error: arg-type
    _hits: list[str] = await groups.process(Search("docs", "guides", (42,), 1))  # error: assignment
    await groups.process(TextSearch("docs", "guides", "Help", 1))  # error: arg-type
    TextSearch("docs", "guides", (42,), 1)  # error: arg-type
    text_retrieval_groups(
        client=client,
        collection="docs",
        embed_many=encode,  # error: arg-type
        dimensions=1,
    )
