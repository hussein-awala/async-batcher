"""Run the OpenAI embeddings adapter against an in-memory HTTPX2 mock."""

from __future__ import annotations

import asyncio
import json

import httpx2
from async_batcher.openai import EmbeddingInput, OpenAIEmbeddings
from openai import AsyncOpenAI

__all__ = ["EmbeddingInput", "OpenAIEmbeddings", "demo"]


async def demo() -> None:
    """Exercise the real SDK against reversed, synthetic responses without sending data off-machine."""
    sizes = []

    async def respond(request: httpx2.Request) -> httpx2.Response:
        body = json.loads(request.content)
        inputs = body["input"]
        sizes.append(len(inputs))
        total = sum(map(len, inputs))
        data = [
            {"object": "embedding", "index": i, "embedding": [float(tokens[0]), float(len(tokens))]}
            for i, tokens in enumerate(inputs)
        ]
        return httpx2.Response(
            200,
            json={
                "object": "list",
                "model": body["model"],
                "data": data[::-1],
                "usage": {"prompt_tokens": total, "total_tokens": total},
            },
        )

    http = httpx2.AsyncClient(transport=httpx2.MockTransport(respond), trust_env=False)
    async with AsyncOpenAI(
        api_key="offline", base_url="https://example.invalid/v1", http_client=http, max_retries=0
    ) as client:
        embeddings = OpenAIEmbeddings(
            client=client, model="text-embedding-3-small", dimensions=2, max_rows=3, max_total_tokens=5
        )
        inputs = [(10, 11), (20, 21), (30, 31), (40,), (50,)]
        async with embeddings.batcher(scope="catalog") as batcher:
            vectors = await asyncio.gather(
                *(batcher.process(EmbeddingInput("catalog", ids)) for ids in inputs)
            )
    if vectors != [(float(ids[0]), float(len(ids))) for ids in inputs]:
        raise AssertionError("A caller received the wrong vector")
    print(
        f"{len(inputs)} callers, mock request sizes in arrival order {sizes}. All synthetic vectors matched."
    )


if __name__ == "__main__":
    asyncio.run(demo())
