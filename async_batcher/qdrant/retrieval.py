"""Batch text or pretokenized searches by trusted scope and keep each Qdrant ranking separate."""

from __future__ import annotations

import asyncio
import math
from contextvars import Context
from dataclasses import dataclass, field
from typing import TYPE_CHECKING, TypeVar
from uuid import UUID

from qdrant_client import QdrantClient
from qdrant_client.http import models

from async_batcher import AsyncBatcher, GroupedBatcher

if TYPE_CHECKING:
    from collections.abc import Awaitable, Callable, Sequence

    from qdrant_client import AsyncQdrantClient


@dataclass(frozen=True, slots=True)
class Search:
    """One pretokenized request with an application-authorized scope and catalog."""

    scope: str
    catalog: str
    tokens: tuple[int, ...] = field(repr=False)
    limit: int


@dataclass(frozen=True, slots=True)
class TextSearch:
    """One unmodified query string with an application-authorized scope and catalog."""

    scope: str
    catalog: str
    text: str = field(repr=False)
    limit: int


_Row = TypeVar("_Row", bound=Search | TextSearch)
_Input = TypeVar("_Input", bound=tuple[int, ...] | str)


@dataclass(frozen=True, slots=True)
class Hit:
    """One point in the order returned by Qdrant, without its payload or vector."""

    id: models.ExtendedPointId
    score: float


def _validated_vectors(rows: object, count: int, dimensions: int) -> list[list[float]]:
    """Validate all encoder rows before issuing any search for this batch."""
    if not isinstance(rows, list | tuple) or len(rows) != count:
        raise ValueError("Expected one embedding per input")
    vectors = []
    for row in rows:
        if not isinstance(row, list | tuple) or len(row) != dimensions:
            raise ValueError("Unexpected embedding dimension")
        if any(isinstance(value, bool) or not isinstance(value, int | float) for value in row):
            raise ValueError("Embeddings must contain finite numeric values")
        try:
            values = [float(value) for value in row]
        except (ValueError, OverflowError):
            raise ValueError("Embeddings must contain finite numeric values") from None
        if not all(math.isfinite(value) for value in values):
            raise ValueError("Embeddings must contain finite numeric values")
        vectors.append(values)
    return vectors


def _filter(row: Search | TextSearch) -> models.Filter:
    return models.Filter(
        must=[
            models.FieldCondition(key="scope", match=models.MatchValue(value=row.scope)),
            models.FieldCondition(key="catalog", match=models.MatchValue(value=row.catalog)),
        ]
    )


def _hits(row: Search | TextSearch, response: models.QueryResponse) -> tuple[Hit, ...] | Exception:
    if getattr(response, "error", None) is not None:
        return RuntimeError("Qdrant failed this query")
    points = getattr(response, "points", None)
    if not isinstance(points, list) or len(points) > row.limit:
        return ValueError("Invalid Qdrant result count")
    hits = []
    for point in points:
        payload = getattr(point, "payload", None)
        if (
            not isinstance(payload, dict)
            or payload.get("scope") != row.scope
            or payload.get("catalog") != row.catalog
        ):
            return ValueError("Qdrant hit outside the requested scope or catalog")
        identifier = getattr(point, "id", None)
        score = getattr(point, "score", None)
        if not (
            (type(identifier) is int and 0 <= identifier < 2**64)
            or (isinstance(identifier, str) and identifier.strip())
            or isinstance(identifier, UUID)
        ):
            return ValueError("Invalid Qdrant point ID")
        if not isinstance(score, float) or not math.isfinite(score):
            return ValueError("Invalid Qdrant score")
        hits.append(Hit(identifier, score))
    return tuple(hits)


def retrieval_groups(
    *,
    client: AsyncQdrantClient,
    collection: str,
    embed_many: Callable[[list[tuple[int, ...]]], Awaitable[list[tuple[float, ...]]]],
    dimensions: int,
    max_batch_size: int = 32,
    max_batch_cost: int = 8192,
    max_input_tokens: int | None = None,
    max_queue_time: float = 0.005,
    max_queue_size: int = 64,
    max_groups: int = 8,
    max_pending_items: int = 256,
    concurrency: int = 2,
) -> GroupedBatcher[str, Search, tuple[Hit, ...]]:
    """Batch filtered searches for one encoder and collection, grouped by trusted scope.

    Authorize the scope and catalog before submission. Each dispatch calls
    embed_many once with distinct token tuples in first-seen order and expects
    one finite vector of the configured dimension per tuple in that order.
    Count and token limits apply before deduplication. Each caller retains
    its own filter and limit, including callers sharing the same vector.

    Each scope runs one batch at a time. Concurrency bounds the number of
    batches encoding or searching across all scopes in this manager. Keep
    both borrowed clients alive until the manager has drained, even if an
    individual caller has stopped waiting.
    """
    token_limit = max_batch_cost if max_input_tokens is None else max_input_tokens
    _positive("max_batch_cost", max_batch_cost)
    _positive("max_input_tokens", token_limit)

    def validate(row: Search) -> None:
        if type(row.tokens) is not tuple or not 1 <= len(row.tokens) <= min(max_batch_cost, token_limit):
            raise ValueError("Provide a nonempty token tuple within the input and batch limits")
        if any(type(token) is not int or token < 0 for token in row.tokens):
            raise ValueError("Invalid token ID")

    return _retrieval_groups(
        row_type=Search,
        validate=validate,
        input_for=lambda row: row.tokens,
        item_cost=lambda row: len(row.tokens),
        client=client,
        collection=collection,
        embed_many=embed_many,
        dimensions=dimensions,
        max_batch_size=max_batch_size,
        max_batch_cost=max_batch_cost,
        max_queue_time=max_queue_time,
        max_queue_size=max_queue_size,
        max_groups=max_groups,
        max_pending_items=max_pending_items,
        concurrency=concurrency,
    )


def text_retrieval_groups(
    *,
    client: AsyncQdrantClient,
    collection: str,
    embed_many: Callable[[list[str]], Awaitable[list[list[float]]]],
    dimensions: int,
    max_batch_size: int = 32,
    max_batch_bytes: int = 65_536,
    max_input_bytes: int = 8_192,
    max_queue_time: float = 0.005,
    max_queue_size: int = 64,
    max_groups: int = 8,
    max_pending_items: int = 256,
    concurrency: int = 2,
) -> GroupedBatcher[str, TextSearch, tuple[Hit, ...]]:
    """Batch authorized text searches using raw UTF-8 byte budgets.

    Each scope dispatch passes exact distinct strings in first-seen order to
    embed_many. Return one vector per string in that order. Each caller keeps
    its own catalog and limit. Counts and bytes apply before deduplication.
    Allow for tokenizer limits, provider prefixes and wire overhead separately.
    The authorization, concurrency and ownership rules match retrieval_groups.
    """
    _positive("max_batch_bytes", max_batch_bytes)
    _positive("max_input_bytes", max_input_bytes)
    limit = min(max_batch_bytes, max_input_bytes)

    def byte_cost(row: TextSearch) -> int:
        return len(row.text.encode("utf-8"))

    def validate(row: TextSearch) -> None:
        if type(row.text) is not str or len(row.text) > limit or not row.text.strip():
            raise ValueError("Provide nonblank text within the input and batch limits")
        try:
            size = byte_cost(row)
        except UnicodeEncodeError:
            raise ValueError("Provide UTF-8 encodable text") from None
        if size > limit:
            raise ValueError("Text exceeds the input or batch byte limit")

    return _retrieval_groups(
        row_type=TextSearch,
        validate=validate,
        input_for=lambda row: row.text,
        item_cost=byte_cost,
        client=client,
        collection=collection,
        embed_many=embed_many,
        dimensions=dimensions,
        max_batch_size=max_batch_size,
        max_batch_cost=max_batch_bytes,
        max_queue_time=max_queue_time,
        max_queue_size=max_queue_size,
        max_groups=max_groups,
        max_pending_items=max_pending_items,
        concurrency=concurrency,
    )


def _positive(name: str, value: int) -> None:
    if type(value) is not int or value < 1:
        raise ValueError(f"{name} must be a positive integer")


def _retrieval_groups(
    *,
    row_type: type[_Row],
    validate: Callable[[_Row], None],
    input_for: Callable[[_Row], _Input],
    item_cost: Callable[[_Row], int],
    client: AsyncQdrantClient,
    collection: str,
    embed_many: Callable[[list[_Input]], Awaitable[Sequence[Sequence[float]]]],
    dimensions: int,
    max_batch_size: int,
    max_batch_cost: int,
    max_queue_time: float,
    max_queue_size: int,
    max_groups: int,
    max_pending_items: int,
    concurrency: int,
) -> GroupedBatcher[str, _Row, tuple[Hit, ...]]:
    if isinstance(client, QdrantClient):
        raise TypeError("Qdrant retrieval requires an AsyncQdrantClient")
    if not isinstance(collection, str) or not collection.strip():
        raise ValueError("Provide a nonempty collection name")
    if not callable(embed_many):
        raise TypeError("embed_many must be callable")
    for name, value in (
        ("dimensions", dimensions),
        ("max_batch_size", max_batch_size),
        ("max_queue_size", max_queue_size),
        ("max_pending_items", max_pending_items),
        ("concurrency", concurrency),
    ):
        _positive(name, value)
    if type(max_queue_time) not in (int, float) or not 0 <= max_queue_time < math.inf:
        raise ValueError("max_queue_time must be finite and nonnegative")
    slots = asyncio.Semaphore(concurrency)

    def group_key(row: _Row) -> str:
        # Reject malformed inputs before allocating a group or dispatching their neighbors.
        if not isinstance(row, row_type):
            raise TypeError(f"Expected a {row_type.__name__}")
        if not all(type(s) is str and s.strip() for s in (row.scope, row.catalog)):
            raise ValueError("Provide a nonempty scope and catalog")
        if type(row.limit) is not int or row.limit < 1:
            raise ValueError("limit must be a positive integer")
        validate(row)
        return row.scope

    def make(scope: str) -> AsyncBatcher[_Row, tuple[Hit, ...]]:
        async def retrieve(rows: list[_Row]) -> list[tuple[Hit, ...] | Exception]:
            if any(row.scope != scope for row in rows):
                raise ValueError("Incompatible search scopes")
            # Only the encoder inputs are interchangeable. Keep a separate key snapshot.
            inputs = [input_for(row) for row in rows]
            unique = tuple(dict.fromkeys(inputs))
            async with slots:
                vectors = _validated_vectors(await embed_many(list(unique)), len(unique), dimensions)
                by_input = dict(zip(unique, vectors, strict=True))
                requests = [
                    models.QueryRequest(
                        query=by_input[value],
                        filter=_filter(row),
                        limit=row.limit,
                        with_payload=["scope", "catalog"],
                        with_vector=False,
                    )
                    for row, value in zip(rows, inputs, strict=True)
                ]
                answers = await client.query_batch_points(
                    collection_name=collection, requests=requests, on_error=models.BatchErrorMode.QUERY
                )
                if not isinstance(answers, list) or len(answers) != len(rows):
                    raise ValueError("Expected one Qdrant response per search")
                return [_hits(row, answer) for row, answer in zip(rows, answers, strict=True)]

        return AsyncBatcher.from_callable(
            retrieve,
            max_batch_size=max_batch_size,
            max_batch_cost=max_batch_cost,
            item_cost=item_cost,
            max_queue_time=max_queue_time,
            max_queue_size=max_queue_size,
            concurrency=1,
            processor_context=Context(),
            log_exceptions=False,
        )

    return GroupedBatcher(
        make,
        group_key=group_key,
        max_groups=max_groups,
        max_pending_items=max_pending_items,
        log_exceptions=False,
    )
