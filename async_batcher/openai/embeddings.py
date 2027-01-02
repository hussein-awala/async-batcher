"""Batch prepared token IDs with a caller-owned OpenAI client."""

from __future__ import annotations

import math
from contextvars import Context
from dataclasses import dataclass, field
from typing import TYPE_CHECKING

from openai import AsyncOpenAI, OpenAI

from async_batcher.batcher import AsyncBatcher

if TYPE_CHECKING:
    from async_batcher.capacity import CapacityShare


def _validated_vector(values: object, dimensions: int) -> tuple[float, ...]:
    if not isinstance(values, list) or len(values) != dimensions:
        raise ValueError("Unexpected embedding dimension")
    if any(type(value) not in (float, int) for value in values):
        raise ValueError("Embeddings must contain finite numeric values")
    try:
        vector = tuple(float(value) for value in values)
    except OverflowError:
        raise ValueError("Embeddings must contain finite numeric values") from None
    if not all(math.isfinite(value) for value in vector):
        raise ValueError("Embeddings must contain finite numeric values")
    return vector


@dataclass(frozen=True, slots=True)
class EmbeddingInput:
    """One immutable token sequence and its application-authorized scope."""

    scope: str
    tokens: tuple[int, ...] = field(repr=False)


@dataclass(frozen=True, slots=True, kw_only=True)
class OpenAIEmbeddings:
    """Embed token tuples with one model and output dimension.

    The caller owns tokenization, scope authorization and the async client's
    lifecycle, timeouts and retry policy. Keep the client open until all direct
    calls and batchers have drained.
    """

    client: AsyncOpenAI = field(repr=False)
    model: str
    dimensions: int
    max_rows: int = 32
    max_input_tokens: int = 8_191
    max_total_tokens: int = 32_000

    def __post_init__(self) -> None:
        # A synchronous client could send a billable request before await fails.
        if isinstance(self.client, OpenAI):
            raise TypeError("OpenAI embeddings require an AsyncOpenAI client")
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
        """Submit one preassembled batch and return finite vectors in input order.

        An empty or oversized request fails before the SDK call. The caller owns
        scope isolation and concurrency. Invalid decoded rows fail the whole call.
        """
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

        count = len(payload)
        response = await self.client.embeddings.create(
            input=payload, model=self.model, dimensions=self.dimensions, encoding_format="float"
        )
        data = getattr(response, "data", None)
        if not isinstance(data, list) or len(data) != count:
            raise ValueError("Expected one embedding per input")
        vectors: dict[int, tuple[float, ...]] = {}
        for row in data:
            index = getattr(row, "index", None)
            if type(index) is not int or not 0 <= index < count or index in vectors:
                raise ValueError("Invalid or repeated embedding index")
            vectors[index] = _validated_vector(getattr(row, "embedding", None), self.dimensions)
        return [vectors[index] for index in range(count)]

    def batcher(
        self, *, scope: str, max_queue_time: float = 0.005, capacity: CapacityShare | None = None
    ) -> AsyncBatcher[EmbeddingInput, tuple[float, ...]]:
        """Create a bounded batcher for one application-authorized scope.

        Each instance allows two concurrent requests and queues up to twice
        max_rows. Cancellation can skip a waiting input before dispatch, but
        an in-flight call can still complete and incur charges. Pass a
        capacity share to apply request and token limits across batchers.
        """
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
            capacity=capacity,
            processor_context=Context(),
            log_exceptions=False,
            discard_cancelled=True,
        )
