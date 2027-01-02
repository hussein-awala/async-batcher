"""Batch pretokenized searches by trusted scope and keep each Qdrant ranking separate."""

from __future__ import annotations

import asyncio
import math
from contextvars import Context
from dataclasses import dataclass, field
from typing import TYPE_CHECKING
from uuid import UUID

from async_batcher import AsyncBatcher, GroupedBatcher
from examples.recipes.embedding_vectors import validated_vectors
from qdrant_client import AsyncQdrantClient
from qdrant_client.http import models

if TYPE_CHECKING:
    from collections.abc import Awaitable, Callable


@dataclass(frozen=True, slots=True)
class Search:
    scope: str
    catalog: str
    tokens: tuple[int, ...] = field(repr=False)
    limit: int


@dataclass(frozen=True, slots=True)
class Hit:
    id: models.ExtendedPointId
    score: float


def _filter(row: Search) -> models.Filter:
    return models.Filter(
        must=[
            models.FieldCondition(key="scope", match=models.MatchValue(value=row.scope)),
            models.FieldCondition(key="catalog", match=models.MatchValue(value=row.catalog)),
        ]
    )


def _hits(row: Search, response: models.QueryResponse) -> tuple[Hit, ...] | Exception:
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
    """Borrow one query encoder and collection. Authorize scope and catalog before submission."""
    if not isinstance(collection, str) or not collection.strip():
        raise ValueError("Provide a nonempty collection name")
    if not callable(embed_many):
        raise TypeError("embed_many must be callable")
    if max_input_tokens is None:
        max_input_tokens = max_batch_cost
    for name, value in (
        ("dimensions", dimensions),
        ("max_batch_size", max_batch_size),
        ("max_batch_cost", max_batch_cost),
        ("max_input_tokens", max_input_tokens),
        ("max_queue_size", max_queue_size),
        ("max_pending_items", max_pending_items),
        ("concurrency", concurrency),
    ):
        if type(value) is not int or value < 1:
            raise ValueError(f"{name} must be a positive integer")
    if type(max_queue_time) not in (int, float) or not 0 <= max_queue_time < math.inf:
        raise ValueError("max_queue_time must be finite and nonnegative")
    slots = asyncio.Semaphore(concurrency)

    def group_key(row: Search) -> str:
        # Reject malformed inputs before allocating a group or dispatching their neighbors.
        if not isinstance(row, Search):
            raise TypeError("Expected a Search")
        if not all(type(s) is str and s.strip() for s in (row.scope, row.catalog)):
            raise ValueError("Provide a nonempty scope and catalog")
        if type(row.limit) is not int or row.limit < 1:
            raise ValueError("limit must be a positive integer")
        if type(row.tokens) is not tuple or not 1 <= len(row.tokens) <= min(max_batch_cost, max_input_tokens):
            raise ValueError("Provide a nonempty token tuple within the input and batch limits")
        if any(type(token) is not int or token < 0 for token in row.tokens):
            raise ValueError("Invalid token ID")
        return row.scope

    def make(scope: str) -> AsyncBatcher[Search, tuple[Hit, ...]]:
        async def retrieve(rows: list[Search]) -> list[tuple[Hit, ...] | Exception]:
            if any(row.scope != scope for row in rows):
                raise ValueError("Incompatible search scopes")
            # Only the encoder inputs are interchangeable. Keep a separate key snapshot.
            unique = tuple(dict.fromkeys(row.tokens for row in rows))
            async with slots:
                vectors = validated_vectors(await embed_many(list(unique)), len(unique), dimensions)
                by_tokens = dict(zip(unique, vectors, strict=True))
                requests = [
                    models.QueryRequest(
                        query=by_tokens[row.tokens],
                        filter=_filter(row),
                        limit=row.limit,
                        with_payload=["scope", "catalog"],
                        with_vector=False,
                    )
                    for row in rows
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
            item_cost=lambda row: len(row.tokens),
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


async def demo() -> None:
    """Compare synthetic token counts and filtered rankings with independent single queries."""

    def vector(tokens):
        return [float(tokens.count(1)), float(tokens.count(2))]

    encoded_rows = []

    async def encode(inputs):
        encoded_rows.append(len(inputs))
        return [tuple(vector(tokens)) for tokens in inputs]

    scopes = ("north", "south")
    catalogs = ("current", "archive")
    points = [
        models.PointStruct(
            id=100 * s + 10 * c + i,
            vector=vector(tokens),
            payload={"scope": scope, "catalog": catalog},
        )
        for s, scope in enumerate(scopes)
        for c, catalog in enumerate(catalogs)
        for i, tokens in enumerate(((1,), (1, 1, 2), (2,)))
    ]
    rows = [
        Search(scope, catalog, tokens, limit=1 + c)
        for tokens in ((1,), (2,))
        for c, catalog in enumerate(catalogs)
        for scope in scopes
    ]
    client = AsyncQdrantClient(":memory:")
    try:
        await client.create_collection(
            collection_name="manuals",
            vectors_config=models.VectorParams(size=2, distance=models.Distance.COSINE),
        )
        await client.upsert(collection_name="manuals", points=points)
        async with retrieval_groups(
            client=client, collection="manuals", embed_many=encode, dimensions=2, max_batch_size=4
        ) as grouped:
            rankings = await asyncio.gather(*(grouped.process(row) for row in rows))

        for row, hits in zip(rows, rankings, strict=True):
            # Select eligible IDs from the seed data independently of the recipe's payload filter.
            eligible = [p.id for p in points if p.payload == {"scope": row.scope, "catalog": row.catalog}]
            control = await client.query_points(
                collection_name="manuals",
                query=vector(row.tokens),
                query_filter=models.Filter(must=[models.HasIdCondition(has_id=eligible)]),
                limit=row.limit,
            )
            if len(hits) != row.limit or any(
                hit.id != point.id or not math.isclose(hit.score, point.score, abs_tol=1e-6)
                for hit, point in zip(hits, control.points, strict=True)
            ):
                raise AssertionError("Filtered ranking differs from its single-query control")
        print(f"{len(rows)} rankings and scores matched. Rows per encoder call: {encoded_rows}")
    finally:
        await client.close()


if __name__ == "__main__":
    asyncio.run(demo())
