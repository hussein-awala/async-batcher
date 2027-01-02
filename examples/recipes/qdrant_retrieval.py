"""Check the Qdrant adapter against single queries using synthetic token counts."""

from __future__ import annotations

import asyncio
import math

from async_batcher.qdrant import Hit, Search, retrieval_groups
from qdrant_client import AsyncQdrantClient
from qdrant_client.http import models

__all__ = ["Hit", "Search", "demo", "retrieval_groups"]


async def demo() -> None:
    """Compare synthetic token counts and filtered rankings with independent single queries."""

    def vector(tokens: tuple[int, ...]) -> list[float]:
        return [float(tokens.count(1)), float(tokens.count(2))]

    encoded_rows: list[int] = []

    async def encode(inputs: list[tuple[int, ...]]) -> list[tuple[float, ...]]:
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
