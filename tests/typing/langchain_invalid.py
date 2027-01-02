from __future__ import annotations

from async_batcher.langchain import BatchedEmbeddings


async def invalid(embeddings: BatchedEmbeddings) -> None:
    BatchedEmbeddings(object())  # error: arg-type
    await embeddings.aembed_query(["text"])  # error: arg-type
    await embeddings.aembed_documents([42])  # error: list-item
