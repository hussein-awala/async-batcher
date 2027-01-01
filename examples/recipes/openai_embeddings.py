"""Batch prepared token IDs with a borrowed AsyncOpenAI client. The CLI runs entirely in memory."""

from __future__ import annotations

import asyncio
import json
from contextvars import Context
from dataclasses import dataclass, field

import httpx2
from async_batcher import AsyncBatcher
from examples.recipes.embedding_vectors import validated_vector
from openai import AsyncOpenAI


@dataclass(frozen=True, slots=True)
class EmbeddingInput:
    scope: str
    tokens: tuple[int, ...] = field(repr=False)


@dataclass(frozen=True, slots=True, kw_only=True)
class OpenAIEmbeddings:
    """One client, model and output shape. The caller owns the client and tokenizer."""

    client: AsyncOpenAI = field(repr=False)
    model: str
    dimensions: int
    max_rows: int = 32
    max_input_tokens: int = 8_191
    max_total_tokens: int = 32_000

    def __post_init__(self) -> None:
        if not isinstance(self.model, str) or not self.model.strip():
            raise ValueError("An explicit embedding model is required")
        if type(self.dimensions) is not int or self.dimensions < 1:
            raise ValueError("dimensions must be a positive integer")
        for name, value, ceiling in (
            ("max_rows", self.max_rows, 2_048),
            ("max_input_tokens", self.max_input_tokens, 8_192),
            ("max_total_tokens", self.max_total_tokens, 300_000),
        ):
            if type(value) is not int or not 1 <= value <= ceiling:
                raise ValueError(f"{name} must be an integer between 1 and {ceiling}")

    def _input_cost(self, tokens: tuple[int, ...]) -> int:
        if type(tokens) is not tuple or not 1 <= len(tokens) <= self.max_input_tokens:
            raise ValueError("Expected a nonempty token tuple within the per-input limit")
        if any(type(token) is not int or token < 0 for token in tokens):
            raise ValueError("Token IDs must be nonnegative integers")
        return len(tokens)

    async def embed_many(self, inputs: list[tuple[int, ...]]) -> list[tuple[float, ...]]:
        """Validate one already assembled request and return vectors in input order."""
        if not isinstance(inputs, list) or not 1 <= len(inputs) <= self.max_rows:
            raise ValueError("Expected a nonempty list within the embedding row limit")
        # Snapshot before awaiting. The caller may reuse its outer list during the request.
        payload = []
        total = 0
        for tokens in inputs:
            total += self._input_cost(tokens)
            if total > self.max_total_tokens:
                raise ValueError("Embedding request exceeds the total token limit")
            payload.append(list(tokens))

        response = await self.client.embeddings.create(
            input=payload, model=self.model, dimensions=self.dimensions, encoding_format="float"
        )
        data = getattr(response, "data", None)
        if not isinstance(data, list) or len(data) != len(payload):
            raise ValueError("Expected one embedding per input")
        vectors: dict[int, tuple[float, ...]] = {}
        for row in data:
            index = getattr(row, "index", None)
            if type(index) is not int or not 0 <= index < len(payload) or index in vectors:
                raise ValueError("Invalid or repeated embedding index")
            values = getattr(row, "embedding", None)
            if not isinstance(values, list) or len(values) != self.dimensions:
                raise ValueError("Unexpected embedding dimension")
            vectors[index] = tuple(validated_vector(values))
        return [vectors[index] for index in range(len(payload))]

    def batcher(
        self, *, scope: str, max_queue_time: float = 0.005
    ) -> AsyncBatcher[EmbeddingInput, tuple[float, ...]]:
        """Collect independent submissions from one application-authorized scope."""
        if type(scope) is not str or not scope.strip():
            raise ValueError("An explicit embedding scope is required")

        def cost(row: EmbeddingInput) -> int:
            if not isinstance(row, EmbeddingInput) or type(row.scope) is not str or row.scope != scope:
                raise ValueError("Unexpected embedding scope")
            return self._input_cost(row.tokens)

        async def send(rows: list[EmbeddingInput]) -> list[tuple[float, ...]]:
            return await self.embed_many([row.tokens for row in rows])

        return AsyncBatcher.from_callable(
            send,
            max_batch_size=self.max_rows,
            item_cost=cost,
            max_batch_cost=self.max_total_tokens,
            max_queue_time=max_queue_time,
            max_queue_size=2 * self.max_rows,
            concurrency=2,
            processor_context=Context(),
            log_exceptions=False,
            discard_cancelled=True,
        )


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
