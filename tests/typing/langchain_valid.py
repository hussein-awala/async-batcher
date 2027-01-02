"""Exercise the public LangChain adapter from a wheel."""

from __future__ import annotations

from typing import TYPE_CHECKING, assert_type

from async_batcher.langchain import BatchedEmbeddings

if TYPE_CHECKING:
    from async_batcher.embeddings import EmbeddingSession
    from langchain_core.embeddings import Embeddings


async def embed(session: EmbeddingSession) -> Embeddings:
    embeddings = BatchedEmbeddings(session)
    assert_type(await embeddings.aembed_query("text"), list[float])
    assert_type(await embeddings.aembed_documents(["text"]), list[list[float]])
    return embeddings
