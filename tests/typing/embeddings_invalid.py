from __future__ import annotations

from async_batcher.embeddings import CohereEmbeddings, EmbeddingSession


async def invalid(encoder: CohereEmbeddings, session: EmbeddingSession) -> None:
    CohereEmbeddings(client=object(), model="m", dimensions=512)  # error: arg-type
    CohereEmbeddings(model="m", dimensions=512)  # error: call-arg
    await encoder.embed_queries("text")  # error: arg-type
    await session.embed_query(["text"])  # error: arg-type
    await session.embed_documents([42])  # error: list-item
    session.stats()["other"]  # error: index
