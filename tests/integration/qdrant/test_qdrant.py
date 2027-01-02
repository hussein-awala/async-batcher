"""Check tenant filters and hybrid search on a server that refuses unindexed or unfiltered reads."""

from __future__ import annotations

import asyncio
import math
from uuid import uuid4

import pytest
import pytest_asyncio
from async_batcher.qdrant import Hybrid, TextSearch, text_retrieval_groups
from qdrant_client import AsyncQdrantClient, models

pytestmark = [pytest.mark.integration, pytest.mark.integration_qdrant, pytest.mark.asyncio]

TENANTS = ("north", "south")
CATALOGS = ("current", "archive")
MAX_LIMIT = 60
WORDS = ("refund", "shipping", "warranty", "battery")
FIELDS = {"scope_field": "metadata.tenant", "catalog_field": "metadata.source"}


def dense(text: str) -> list[float]:
    """Give each word an axis. The offsets keep every score distinct and every vector nonzero."""
    return [text.split().count(word) + 0.1 * axis for axis, word in enumerate(WORDS, start=1)]


def sparse(text: str) -> models.SparseVector:
    words = text.split()
    counts = {index: words.count(word) / len(words) for index, word in enumerate(WORDS)}
    known = {index: value for index, value in counts.items() if value}
    return models.SparseVector(indices=list(known), values=list(known.values()))


async def embed(texts: list[str]) -> list[list[float]]:
    return [dense(text) for text in texts]


async def embed_sparse(texts: list[str]) -> list[models.SparseVector]:
    return [sparse(text) for text in texts]


@pytest_asyncio.fixture(params=["http", "grpc"])
async def client(request):
    client = AsyncQdrantClient(url="http://127.0.0.1:6333", prefer_grpc=request.param == "grpc", timeout=10)
    try:
        yield client
    finally:
        await client.close()


async def build(client, collection, *, scope_field, catalog_field, vectors, sparse_vectors=None, name=None):
    """Create a strict collection, its filter indexes and the same documents for every tenant."""
    await client.create_collection(
        collection_name=collection,
        vectors_config=vectors,
        sparse_vectors_config=sparse_vectors,
        strict_mode_config=models.StrictModeConfig(
            enabled=True,
            unindexed_filtering_retrieve=False,
            require_tenant_filter=True,
            max_query_limit=MAX_LIMIT,
        ),
    )
    for field, tenant in ((scope_field, True), (catalog_field, False)):
        await client.create_payload_index(
            collection_name=collection,
            field_name=field,
            field_schema=models.KeywordIndexParams(type=models.KeywordIndexType.KEYWORD, is_tenant=tenant),
            wait=True,
        )
    points = []
    for tenant in TENANTS:
        for catalog in CATALOGS:
            for text in ("refund", "refund shipping", "shipping", "warranty battery battery"):
                keys = {"scope": tenant, "catalog": catalog}
                if scope_field != "scope":
                    keys = {"metadata": {"tenant": tenant, "source": catalog, "title": text}}
                points.append(
                    models.PointStruct(
                        id=len(points) + 1,
                        vector=dense(text) if name is None else {name: dense(text), "terms": sparse(text)},
                        payload={**keys, "body": "private"},
                    )
                )
    await client.upsert(collection_name=collection, points=points, wait=True)
    return points


@pytest_asyncio.fixture
async def default_collection(client):
    """The layout that the adapter assumes without options."""
    name = f"async_batcher_{uuid4().hex}"
    try:
        yield (
            name,
            await build(
                client,
                name,
                scope_field="scope",
                catalog_field="catalog",
                vectors=models.VectorParams(size=4, distance=models.Distance.COSINE),
            ),
        )
    finally:
        await client.delete_collection(name)


@pytest_asyncio.fixture
async def named_collection(client):
    """Nested tenant fields, a named dense vector and a sparse vector."""
    name = f"async_batcher_{uuid4().hex}"
    try:
        yield (
            name,
            await build(
                client,
                name,
                **FIELDS,
                vectors={"body": models.VectorParams(size=4, distance=models.Distance.COSINE)},
                sparse_vectors={"terms": models.SparseVectorParams(modifier=models.Modifier.IDF)},
                name="body",
            ),
        )
    finally:
        await client.delete_collection(name)


def manager(client, collection, **options):
    options = {"max_batch_size": 4, "max_queue_time": 0.05, **options}
    return text_retrieval_groups(
        client=client, collection=collection, embed_many=embed, dimensions=4, **options
    )


def searches(limit=3):
    """Four searches per tenant, which fill one batch each."""
    return [
        TextSearch(tenant, catalog, text, limit)
        for tenant in TENANTS
        for catalog in CATALOGS
        for text in ("refund", "warranty battery")
    ]


async def process(grouped, rows):
    async with asyncio.timeout(20):
        return await asyncio.gather(*(grouped.process(row) for row in rows), return_exceptions=True)


async def test_strict_server_refuses_reads_without_an_indexed_tenant_filter(client, named_collection):
    """Show that the other tests would fail if the adapter dropped the filter or an index was missing."""
    collection, _ = named_collection
    tenant = models.FieldCondition(key="metadata.tenant", match=models.MatchValue(value="north"))
    unindexed = models.FieldCondition(key="metadata.title", match=models.MatchValue(value="refund"))
    for conditions, message in (([], "not restricted to tenants"), ([tenant, unindexed], "Index required")):
        with pytest.raises(Exception, match=message):
            await client.query_points(
                collection_name=collection,
                query=dense("refund"),
                using="body",
                query_filter=models.Filter(must=conditions),
            )


async def test_default_layout_matches_single_queries(client, default_collection):
    collection, points = default_collection
    rows = searches()
    async with manager(client, collection) as grouped:
        rankings = await process(grouped, rows)
    for row, hits in zip(rows, rankings, strict=True):
        # Rank the eligible documents without the server or its filter.
        query = dense(row.text)
        eligible = [
            p for p in points if (p.payload["scope"], p.payload["catalog"]) == (row.scope, row.catalog)
        ]
        scores = {
            p.id: sum(a * b for a, b in zip(query, p.vector, strict=True))
            / math.hypot(*query)
            / math.hypot(*p.vector)
            for p in eligible
        }
        expected = sorted(scores, key=scores.__getitem__, reverse=True)[: row.limit]
        assert [hit.id for hit in hits] == expected
        assert [hit.score for hit in hits] == pytest.approx([scores[i] for i in expected], abs=1e-5)
        assert all(hit.payload is None for hit in hits)


async def test_named_vector_nested_fields_threshold_and_payload(client, named_collection):
    collection, points = named_collection
    tenants = {p.id: (p.payload["metadata"]["tenant"], p.payload["metadata"]["source"]) for p in points}
    rows = searches()
    async with manager(
        client,
        collection,
        using="body",
        score_threshold=0.6,
        payload_fields=["metadata.title", "missing"],
        **FIELDS,
    ) as grouped:
        rankings = await process(grouped, rows)
    for row, hits in zip(rows, rankings, strict=True):
        expected = ["refund", "refund shipping"] if row.text == "refund" else ["warranty battery battery"]
        assert [hit.payload for hit in hits] == [{"metadata.title": title} for title in expected]
        assert all(tenants[hit.id] == (row.scope, row.catalog) for hit in hits)


@pytest.mark.parametrize("fusion", list(models.Fusion))
async def test_hybrid_search_stays_in_scope_and_rewards_agreement(client, named_collection, fusion):
    collection, points = named_collection
    tenants = {p.id: (p.payload["metadata"]["tenant"], p.payload["metadata"]["source"]) for p in points}
    rows = searches(limit=2)
    hybrid = Hybrid(embed_sparse_many=embed_sparse, using="terms", candidates=4, fusion=fusion)
    async with manager(
        client, collection, using="body", hybrid=hybrid, payload_fields=["metadata.title"], **FIELDS
    ) as grouped:
        rankings = await process(grouped, rows)
        # No known term: the sparse list is empty and the dense ranking decides alone.
        (unknown,) = await process(grouped, [TextSearch("north", "current", "unknown", 2)])
        # An unknown tenant gets nothing instead of a neighbor's documents.
        (nothing,) = await process(grouped, [TextSearch("west", "current", "refund", 2)])
    for row, hits in zip(rows, rankings, strict=True):
        assert all(tenants[hit.id] == (row.scope, row.catalog) for hit in hits)
        top = "refund" if row.text == "refund" else "warranty battery battery"
        assert hits[0].payload == {"metadata.title": top}
    assert len(unknown) == 2
    assert all(tenants[hit.id] == ("north", "current") for hit in unknown)
    assert nothing == ()


async def test_a_limit_above_the_server_maximum_fails_its_whole_batch(client, default_collection):
    """Strict mode errors are not per query, so callers must bound limit before submission."""
    collection, _ = default_collection
    rows = [TextSearch("north", "current", "refund", limit) for limit in (1, MAX_LIMIT + 1)]
    async with manager(client, collection, max_batch_size=2) as grouped:
        errors = await process(grouped, rows)
        assert all("Limit exceeded" in str(error) for error in errors)
        # The manager stays usable.
        (hits,) = await process(grouped, rows[:1])
    assert len(hits) == 1
