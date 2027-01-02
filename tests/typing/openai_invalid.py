from __future__ import annotations

from async_batcher.openai import EmbeddingInput, OpenAIEmbeddings


async def invalid(encoder: OpenAIEmbeddings) -> None:
    OpenAIEmbeddings(client=object(), model="m", dimensions=512)  # error: arg-type
    EmbeddingInput("docs", [42])  # error: arg-type
    await encoder.embed_many(["text"])  # error: list-item
    await encoder.batcher(scope="docs").process((42,))  # error: arg-type
    _result: list[str] = await encoder.embed_many([(42,)])  # error: assignment
