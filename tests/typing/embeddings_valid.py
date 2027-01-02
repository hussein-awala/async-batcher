"""Exercise the public embeddings API from a wheel."""

from __future__ import annotations

from typing import TYPE_CHECKING, assert_type

from async_batcher import Capacity
from async_batcher.embeddings import (
    CohereEmbeddings,
    EmbeddingSession,
    GeminiEmbeddings,
    TextEmbeddings,
    VoyageEmbeddings,
)

if TYPE_CHECKING:
    import httpx2


def encoders(client: httpx2.AsyncClient) -> list[TextEmbeddings]:
    return [
        VoyageEmbeddings(
            client=client, query_model="voyage-4-lite", document_model="voyage-4-large", dimensions=1024
        ),
        CohereEmbeddings(client=client, model="embed-v4.0", dimensions=1024, max_rows=32),
        GeminiEmbeddings(client=client, model="gemini-embedding-2", dimensions=768, max_input_bytes=4_000),
    ]


async def embed(encoder: TextEmbeddings) -> None:
    assert_type(await encoder.embed_queries(["text"]), list[list[float]])
    assert_type(await encoder.embed_documents(["text"]), list[list[float]])
    provider = Capacity(max_concurrent=4)
    async with encoder.session(
        max_queue_time=0.01,
        query_capacity=provider.share(),
        document_capacity=provider.share(priority=1, max_concurrent=3),
    ) as session:
        assert_type(session, EmbeddingSession)
        assert_type(await session.embed_query("text"), list[float])
        assert_type(await session.embed_documents(["text"]), list[list[float]])
        assert_type(session.stats()["query"].accepted, int)
