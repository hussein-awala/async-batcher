"""Validation, batching and lifecycle shared by the hosted text embedding providers."""

from __future__ import annotations

import math
from abc import ABC, abstractmethod
from contextlib import aclosing, asynccontextmanager
from contextvars import Context
from dataclasses import dataclass, field
from typing import TYPE_CHECKING, Any, Literal

import httpx2

from async_batcher.batcher import AsyncBatcher

if TYPE_CHECKING:
    from collections.abc import AsyncIterator

    from async_batcher.capacity import CapacityShare
    from async_batcher.observability import BatcherStats

Role = Literal["query", "document"]
# Room in the request budget for the task instruction added to each text, here or by the provider.
ROW_OVERHEAD = 64


def _unique_fields(pairs: list[tuple[str, Any]]) -> dict[str, Any]:
    # The default decoder silently keeps only the last value of a repeated key.
    fields = dict(pairs)
    if len(fields) != len(pairs):
        raise ValueError("Duplicate JSON field")
    return fields


def _reject_constant(_value: str) -> None:
    raise ValueError("Invalid JSON number")


def _validated_vector(values: object, dimensions: int) -> list[float]:
    if not isinstance(values, list) or len(values) != dimensions:
        raise ValueError("Unexpected embedding dimension")
    if any(type(value) not in (float, int) for value in values):
        raise ValueError("Embeddings must contain finite numeric values")
    try:
        vector = [float(value) for value in values]
    except OverflowError:
        raise ValueError("Embeddings must contain finite numeric values") from None
    if not all(math.isfinite(value) for value in vector):
        raise ValueError("Embeddings must contain finite numeric values")
    return vector


def require_model(model: object) -> None:
    if type(model) is not str or not model.strip():
        raise ValueError("An explicit embedding model is required")


@dataclass(frozen=True, slots=True, kw_only=True)
class TextEmbeddings(ABC):
    """Shared behavior of the provider classes. Use it for annotations, not as a base class.

    The caller owns the HTTP client, which carries the provider's base URL, credentials,
    timeouts and retry policy. Keep it open until every direct call and session has finished.
    """

    client: httpx2.AsyncClient = field(repr=False)
    dimensions: int
    max_rows: int = 64
    max_input_bytes: int | None = None
    max_total_bytes: int = 120_000

    def __post_init__(self) -> None:
        # A synchronous client would send a billable request before await fails.
        if isinstance(self.client, httpx2.Client):
            raise TypeError("Embeddings require an httpx2.AsyncClient")
        if type(self.dimensions) is not int or self.dimensions < 1:
            raise ValueError("dimensions must be a positive integer")
        self._check_models()
        ceiling = self._max_rows()
        if type(self.max_rows) is not int or not 1 <= self.max_rows <= ceiling:
            raise ValueError(f"max_rows must be an integer between 1 and {ceiling}")
        for name, value in (
            ("max_input_bytes", self._input_limit()),
            ("max_total_bytes", self.max_total_bytes),
        ):
            if type(value) is not int or value < 1:
                raise ValueError(f"{name} must be a positive integer")

    @abstractmethod
    def _check_models(self) -> None:
        """Reject a configuration whose vectors would be silently wrong."""

    @abstractmethod
    def _max_rows(self) -> int:
        """Return the provider's limit on texts in one request."""

    @abstractmethod
    def _safe_input_bytes(self) -> int:
        """Return a size that stays inside the model's input limit at one token per byte."""

    @abstractmethod
    def _request(self, texts: list[str], role: Role) -> tuple[str, dict[str, Any]]:
        """Return the URL path and JSON body for one request."""

    @abstractmethod
    def _vectors(self, payload: dict[str, Any], texts: list[str]) -> object:
        """Return the raw vectors in input order."""

    def _input_limit(self) -> int:
        return self._safe_input_bytes() if self.max_input_bytes is None else self.max_input_bytes

    def _cost(self, text: str) -> int:
        if type(text) is not str or not text.strip():
            raise ValueError("Expected nonblank text")
        try:
            size = len(text.encode())
        except UnicodeEncodeError:
            raise ValueError("Text must be UTF-8 encodable") from None
        if size > self._input_limit():
            raise ValueError("Text exceeds max_input_bytes, split it before embedding")
        if size + ROW_OVERHEAD > self.max_total_bytes:
            raise ValueError("Text exceeds max_total_bytes, split it before embedding")
        return size + ROW_OVERHEAD

    async def _embed(self, texts: list[str], role: Role) -> list[list[float]]:
        if type(texts) is not list or not 1 <= len(texts) <= self.max_rows:
            raise ValueError("Expected a nonempty list within the embedding row limit")
        # Snapshot before awaiting. The caller may reuse its list during the request.
        inputs = texts.copy()
        if sum(self._cost(text) for text in inputs) > self.max_total_bytes:
            raise ValueError("Embedding request exceeds max_total_bytes")
        path, body = self._request(inputs, role)
        response = await self.client.post(path, json=body, follow_redirects=False)
        response.raise_for_status()
        try:
            payload = response.json(object_pairs_hook=_unique_fields, parse_constant=_reject_constant)
            vectors = self._vectors(payload, inputs)
        except (ValueError, KeyError, TypeError, RecursionError):
            # The original error can display response contents.
            raise ValueError("Invalid embedding response") from None
        if not isinstance(vectors, list) or len(vectors) != len(inputs):
            raise ValueError("Expected one embedding per text")
        # Validate the whole response before any caller receives a vector.
        return [_validated_vector(vector, self.dimensions) for vector in vectors]

    async def embed_queries(self, texts: list[str]) -> list[list[float]]:
        """Send one ready list of search queries in a single request."""
        return await self._embed(texts, "query")

    async def embed_documents(self, texts: list[str]) -> list[list[float]]:
        """Send one ready list of documents in a single request."""
        return await self._embed(texts, "document")

    @asynccontextmanager
    async def session(
        self,
        *,
        max_queue_time: float = 0.005,
        query_capacity: CapacityShare | None = None,
        document_capacity: CapacityShare | None = None,
    ) -> AsyncIterator[EmbeddingSession]:
        """Collect texts from independent callers until the context exits.

        Texts in one session can share a provider request, so open one session per scope
        whose texts may travel together. Queries and documents have separate queues, and
        each side allows two requests at a time. ``max_queue_time`` applies to queries only.

        Capacity shares add limits that other sessions and batchers also respect. Their
        units are UTF-8 bytes, counted as for ``max_total_bytes``.
        """
        session = EmbeddingSession(self, max_queue_time, query_capacity, document_capacity)
        async with session._queries, session._documents:
            try:
                yield session
            finally:
                session._closed = True


class EmbeddingSession:
    """Embed texts from many callers. Create it with ``TextEmbeddings.session()``."""

    __slots__ = ("_closed", "_documents", "_encoder", "_queries")

    def __init__(
        self,
        encoder: TextEmbeddings,
        max_queue_time: float,
        query_capacity: CapacityShare | None = None,
        document_capacity: CapacityShare | None = None,
    ) -> None:
        self._encoder = encoder
        self._closed = False
        self._queries = self._batcher("query", max_queue_time, query_capacity)
        self._documents = self._batcher("document", 0, document_capacity)

    def _batcher(
        self, role: Role, max_queue_time: float, capacity: CapacityShare | None
    ) -> AsyncBatcher[str, list[float]]:
        encoder = self._encoder

        async def send(texts: list[str]) -> list[list[float]]:
            return await encoder._embed(texts, role)

        return AsyncBatcher.from_callable(
            send,
            max_batch_size=encoder.max_rows,
            item_cost=self._admit,
            max_batch_cost=encoder.max_total_bytes,
            max_queue_time=max_queue_time,
            max_queue_size=2 * encoder.max_rows,
            concurrency=2,
            capacity=capacity,
            processor_context=Context(),
            log_exceptions=False,
            discard_cancelled=True,
        )

    def _check_open(self) -> None:
        if self._closed:
            raise RuntimeError("The embedding session is closed")

    def _admit(self, text: str) -> int:
        # A stopped batcher restarts on its next item, and nothing would close it again.
        # The cost runs first on every submission, including one from a list still in progress.
        self._check_open()
        return self._encoder._cost(text)

    async def embed_query(self, text: str) -> list[float]:
        """Embed one search query. Raises ``QueueFullException`` when the query queue is full."""
        return await self._queries.process(text)

    async def embed_documents(self, texts: list[str]) -> list[list[float]]:
        """Embed any number of documents in input order, waiting for queue space when needed.

        Every text is checked before the first request. If a request fails, the call raises
        that error, and requests that already finished or started can still incur charges.
        """
        self._check_open()
        if type(texts) is not list:
            raise TypeError("Provide a list of document texts")
        rows = tuple(texts)
        for text in rows:
            self._encoder._cost(text)
        results = self._documents.map(rows, max_pending=2 * self._encoder.max_rows)
        async with aclosing(results) as vectors:
            return [vector async for vector in vectors]

    def stats(self) -> dict[Role, BatcherStats]:
        """Return a snapshot of each side's queue and request counters."""
        return {"query": self._queries.stats(), "document": self._documents.stats()}
