"""Batch Voyage 4 queries and documents with a different model on each side, offline."""

from __future__ import annotations

import asyncio
import json

import httpx2
from async_batcher.embeddings import VoyageEmbeddings


def respond(request: httpx2.Request) -> httpx2.Response:
    """Show which model and instruction each mock request used, and answer in reverse order."""
    body = json.loads(request.content)
    print(f"{body['model']} received {len(body['input'])} texts as {body['input_type']}")
    rows = [{"index": i, "embedding": [float(i + 1)] * 256} for i in range(len(body["input"]))]
    return httpx2.Response(200, json={"data": rows[::-1]})


async def demo() -> None:
    async with httpx2.AsyncClient(
        base_url="https://example.invalid", transport=httpx2.MockTransport(respond), trust_env=False
    ) as client:
        encoder = VoyageEmbeddings(
            client=client, query_model="voyage-4-lite", document_model="voyage-4-large", dimensions=256
        )
        async with encoder.session(max_queue_time=0.05) as session:
            documents, first, second = await asyncio.gather(
                session.embed_documents(["Hold the rear button.", "The battery is under the cover."]),
                session.embed_query("How do I reset it?"),
                session.embed_query("Where is the battery?"),
            )
    print("Restored order:", [vector[0] for vector in (*documents, first, second)])


if __name__ == "__main__":
    asyncio.run(demo())
