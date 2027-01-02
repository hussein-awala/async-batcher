"""Batch Voyage 4 embeddings with separate query and document models in one vector space."""

from __future__ import annotations

import asyncio
import json
from contextvars import Context
from dataclasses import dataclass, field
from typing import TYPE_CHECKING, Literal

from async_batcher import AsyncBatcher, GroupedBatcher
from examples.recipes.embedding_vectors import validated_vectors
from examples.recipes.support import unique_json_fields

if TYPE_CHECKING:
    import httpx2

Role = Literal["query", "document"]
# Voyage documents vectors from these models as mutually compatible. Other families are not.
_MODELS = ("voyage-4-large", "voyage-4", "voyage-4-lite")
_DIMENSIONS = (256, 512, 1024, 2048)
_ROW_OVERHEAD = 64  # Room for the instruction Voyage prepends for input_type.


@dataclass(frozen=True, slots=True)
class VoyageInput:
    scope: str
    role: Role
    text: str = field(repr=False)


def _reject_constant(_value: str):
    raise ValueError("Invalid JSON number")


@dataclass(frozen=True, slots=True, kw_only=True)
class VoyageEmbeddings:
    """Borrow a caller-owned HTTP client that carries the host, credentials and timeouts."""

    client: httpx2.AsyncClient = field(repr=False)
    query_model: str = "voyage-4-lite"
    document_model: str = "voyage-4-large"
    dimensions: int = 1024
    max_rows: int = 128
    # A token covers at least one UTF-8 byte, so byte limits stay under the documented token
    # limits: 32,000 for one text and 120,000 for a voyage-4-large request.
    max_input_bytes: int = 30_000
    max_total_bytes: int = 120_000

    def __post_init__(self) -> None:
        if self.query_model not in _MODELS or self.document_model not in _MODELS:
            raise ValueError("Use Voyage 4 models on both sides of retrieval")
        if type(self.dimensions) is not int or self.dimensions not in _DIMENSIONS:
            raise ValueError("Unsupported dimensions")
        if type(self.max_rows) is not int or not 1 <= self.max_rows <= 1000:
            raise ValueError("max_rows must be between 1 and 1000")
        for value, limit in ((self.max_input_bytes, 30_000), (self.max_total_bytes, 120_000)):
            if type(value) is not int or not 1 <= value <= limit:
                raise ValueError("Byte limits must be positive and within the provider's token limits")

    def cost(self, text: str) -> int:
        if type(text) is not str or not text.strip():
            raise ValueError("Expected nonblank text")
        try:
            size = len(text.encode())
        except UnicodeEncodeError:
            raise ValueError("Text must be UTF-8 encodable") from None
        if size > self.max_input_bytes or size + _ROW_OVERHEAD > self.max_total_bytes:
            raise ValueError("Text exceeds the byte budget, split it before embedding")
        return size + _ROW_OVERHEAD

    async def embed(self, texts: list[str], role: Role) -> list[list[float]]:
        """Send one ready list of texts that share a role."""
        if role not in ("query", "document"):
            raise ValueError("Unknown embedding role")
        if type(texts) is not list or not 1 <= len(texts) <= self.max_rows:
            raise ValueError("Expected a nonempty list within the row limit")
        inputs = texts.copy()
        if sum(self.cost(text) for text in inputs) > self.max_total_bytes:
            raise ValueError("Request exceeds the total byte budget")
        response = await self.client.post(
            "/v1/embeddings",
            json={
                "input": inputs,
                "model": self.query_model if role == "query" else self.document_model,
                "input_type": role,
                "output_dimension": self.dimensions,
                "truncation": False,
            },
            follow_redirects=False,
        )
        response.raise_for_status()
        try:
            body = response.json(object_pairs_hook=unique_json_fields, parse_constant=_reject_constant)
            rows = body["data"]
            order = [row["index"] for row in rows]
            if any(type(index) is not int for index in order) or sorted(order) != list(range(len(inputs))):
                raise ValueError
            # Trust the explicit index over the array position.
            vectors = [row["embedding"] for row in sorted(rows, key=lambda row: row["index"])]
        except (ValueError, KeyError, TypeError, RecursionError):
            raise ValueError("Invalid Voyage embedding response") from None
        return validated_vectors(vectors, len(inputs), self.dimensions)

    def batcher(
        self, *, scope: str, max_queue_time: float = 0.005
    ) -> GroupedBatcher[Role, VoyageInput, list[float]]:
        """Collect queries and documents separately within one authorized scope."""
        if type(scope) is not str or not scope.strip():
            raise ValueError("An explicit embedding scope is required")

        def group_key(row: VoyageInput) -> Role:
            if not isinstance(row, VoyageInput) or row.scope != scope:
                raise ValueError("Unexpected embedding scope")
            if row.role not in ("query", "document"):
                raise ValueError("Unknown embedding role")
            self.cost(row.text)
            return row.role

        def make(role: Role) -> AsyncBatcher[VoyageInput, list[float]]:
            async def send(rows: list[VoyageInput]) -> list[list[float]]:
                return await self.embed([row.text for row in rows], role)

            return AsyncBatcher.from_callable(
                send,
                max_batch_size=self.max_rows,
                max_batch_cost=self.max_total_bytes,
                item_cost=lambda row: self.cost(row.text),
                max_queue_size=2 * self.max_rows,
                max_queue_time=max_queue_time,
                concurrency=1,
                processor_context=Context(),
                log_exceptions=False,
            )

        return GroupedBatcher(
            make, group_key=group_key, max_groups=2, max_pending_items=4 * self.max_rows, log_exceptions=False
        )


async def demo() -> None:
    """Show which model and instruction each mock request used."""
    import httpx2

    def respond(request: httpx2.Request) -> httpx2.Response:
        body = json.loads(request.content)
        print(f"{body['model']} received {len(body['input'])} texts as {body['input_type']}")
        rows = [{"index": i, "embedding": [float(i + 1)] * 256} for i in range(len(body["input"]))]
        return httpx2.Response(200, json={"data": rows[::-1]})

    async with httpx2.AsyncClient(
        base_url="https://example.invalid", transport=httpx2.MockTransport(respond), trust_env=False
    ) as client:
        encoder = VoyageEmbeddings(client=client, dimensions=256)
        async with encoder.batcher(scope="manuals", max_queue_time=0.05) as batcher:
            vectors = await asyncio.gather(
                *(
                    batcher.process(VoyageInput("manuals", role, text))
                    for role, text in (
                        ("document", "Hold the rear button to reset."),
                        ("document", "The battery is under the cover."),
                        ("query", "How do I reset it?"),
                        ("query", "Where is the battery?"),
                    )
                )
            )
    print("Restored order:", [vector[0] for vector in vectors])


if __name__ == "__main__":
    asyncio.run(demo())
