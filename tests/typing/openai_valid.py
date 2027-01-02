"""Exercise both forms of the public embeddings API from a wheel."""

from __future__ import annotations

from typing import TYPE_CHECKING, assert_type

from async_batcher import AsyncBatcher
from async_batcher.openai import EmbeddingInput, OpenAIEmbeddings

if TYPE_CHECKING:
    from openai import AsyncOpenAI


async def embed(client: AsyncOpenAI) -> None:
    encoder = OpenAIEmbeddings(client=client, model="text-embedding-3-small", dimensions=512)
    assert_type(await encoder.embed_many([(42,)]), list[tuple[float, ...]])
    batcher = encoder.batcher(scope="docs")
    assert_type(batcher, AsyncBatcher[EmbeddingInput, tuple[float, ...]])
    async with batcher:
        assert_type(await batcher.process(EmbeddingInput("docs", (42,))), tuple[float, ...])
