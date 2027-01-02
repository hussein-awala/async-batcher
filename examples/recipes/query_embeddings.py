"""Batch Cohere and Gemini query and document embeddings in an offline demonstration."""

from __future__ import annotations

import asyncio
import json

import httpx2
from async_batcher.embeddings import CohereEmbeddings, GeminiEmbeddings


async def respond(request: httpx2.Request) -> httpx2.Response:
    """Mock both endpoints with different vectors for identical query and document text."""
    payload = json.loads(request.content)
    if request.url.path == "/v2/embed":
        value = 1.0 if payload["input_type"] == "search_query" else -1.0
        rows = [[value] * payload["output_dimension"] for _ in payload["texts"]]
        return httpx2.Response(200, json={"embeddings": {"float": rows}})
    rows = []
    for item in payload["requests"]:
        config = item["embedContentConfig"]
        value = 1.0 if config["taskType"] == "RETRIEVAL_QUERY" else -1.0
        rows.append({"values": [value] * config["outputDimensionality"]})
    return httpx2.Response(200, json={"embeddings": rows})


async def demo() -> None:
    async with httpx2.AsyncClient(
        base_url="https://example.invalid", transport=httpx2.MockTransport(respond), trust_env=False
    ) as client:
        for encoder in (
            CohereEmbeddings(client=client, model="embed-v4.0", dimensions=1024),
            GeminiEmbeddings(client=client, model="gemini-embedding-001", dimensions=768),
        ):
            async with encoder.session(max_queue_time=0.05) as session:
                first, second, documents = await asyncio.gather(
                    session.embed_query("manual"),
                    session.embed_query("warranty"),
                    session.embed_documents(["manual", "warranty"]),
                )
                requests = {role: stats.batches_dispatched for role, stats in session.stats().items()}
            if first != second or first[0] != 1.0 or [row[0] for row in documents] != [-1.0, -1.0]:
                raise AssertionError("Unexpected synthetic retrieval vectors")
            print(f"{encoder.model} mock embedded 2 queries and 2 documents with {requests}")


if __name__ == "__main__":
    asyncio.run(demo())
