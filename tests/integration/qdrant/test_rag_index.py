"""Kill and resume the RAG indexer against a server that refuses unfiltered or unindexed access."""

from __future__ import annotations

import asyncio
from uuid import uuid4

import pytest
import pytest_asyncio
from examples.recipes import rag_index_qdrant
from examples.recipes.rag_index import Indexer, Point, SourceDocument
from examples.recipes.rag_index_qdrant import QdrantStore
from qdrant_client import AsyncQdrantClient, models

from tests.rag_index_cases import AFTER, BEFORE, IDENTITY, STEPS, Model, crash, paid

pytestmark = [pytest.mark.integration, pytest.mark.integration_qdrant, pytest.mark.asyncio]

URL = "http://127.0.0.1:6333"
CRASH = """
import asyncio, sys
from pathlib import Path
from examples.recipes.rag_index_qdrant import QdrantStore
from qdrant_client import AsyncQdrantClient
from tests.rag_index_cases import update_and_die
client = AsyncQdrantClient(url=sys.argv[3], timeout=10)
asyncio.run(update_and_die(Path(sys.argv[1]), sys.argv[2], QdrantStore(client, sys.argv[4])))
"""


@pytest_asyncio.fixture
async def client():
    client = AsyncQdrantClient(url=URL, timeout=10)
    try:
        yield client
    finally:
        await client.close()


@pytest_asyncio.fixture
async def stores(client):
    """Create strict collections on demand and delete them afterwards."""
    created = []

    async def create():
        store = QdrantStore(client, f"async_batcher_{uuid4().hex}")
        created.append(store.collection)
        await store.create(IDENTITY.dimension)
        return store

    try:
        yield create
    finally:
        for name in created:
            await client.delete_collection(name)


async def contents(store):
    """Read every tenant by point ID, which strict mode allows."""
    points = {}
    for scope in ("north", "south"):
        async for identifier, _ in store.scan(scope, "help"):
            points[identifier] = None
    rows = await store.client.retrieve(store.collection, list(points), with_payload=True, with_vectors=True)
    return {point.id: (pytest.approx(point.vector, abs=1e-5), point.payload) for point in rows}


@pytest.mark.parametrize("step", STEPS)
async def test_killed_process_resumes_to_the_same_index(tmp_path, stores, step):
    store = await stores()
    async with Indexer(tmp_path / "manifest.sqlite", IDENTITY, Model(), store) as index:
        await index.put(BEFORE)
    await asyncio.to_thread(crash, CRASH, tmp_path, step, URL, store.collection)
    async with Indexer(tmp_path / "manifest.sqlite", IDENTITY, Model(tmp_path / "paid"), store) as index:
        await index.resume()
    assert paid(tmp_path) == sorted(["beta two", "new"] * (2 if step == "embedded" else 1))

    fresh = await stores()
    async with Indexer(tmp_path / "fresh.sqlite", IDENTITY, Model(), fresh) as index:
        await index.put([*AFTER, *BEFORE[1:]])
    resumed, expected = await contents(store), await contents(fresh)
    assert len(resumed) == 7
    assert resumed.keys() == expected.keys()
    for identifier, (vector, payload) in expected.items():
        assert resumed[identifier][1] == payload
        assert resumed[identifier][0].expected == vector


async def test_reconcile_pages_through_the_catalog_and_repairs_it(tmp_path, stores):
    store = await stores()
    model = Model()
    text = "\n\n".join(f"paragraph {n}" for n in range(300))  # More than one page of a scan.
    async with Indexer(tmp_path / "manifest.sqlite", IDENTITY, model, store, batch_size=128) as index:
        await index.put([SourceDocument("north", "help", "a", text), *BEFORE[2:]])
        before = {i: record async for i, record in store.scan("north", "help")}
        assert len(before) == 300
        lost = list(before)[::100]
        await store.delete("north", "help", lost)
        stray = Point(str(uuid4()), [1.0, 1.0], {"scope": "north", "catalog": "help", "text": "removed"})
        await store.upsert([stray])
        calls = len(model.calls)
        await index.reconcile("north", "help")
        assert {i: record async for i, record in store.scan("north", "help")} == before
        assert len(model.calls) == calls


async def test_delete_never_reaches_another_tenant(stores):
    store = await stores()
    point = Point(str(uuid4()), [1.0, 1.0], {"scope": "south", "catalog": "help", "record_sha": "x"})
    await store.upsert([point])
    await store.delete("north", "help", [point.id])
    await store.delete("south", "other", [point.id])
    assert [row async for row in store.scan("south", "help")] == [(point.id, "x")]


async def test_unfinished_server_write_is_not_an_acknowledgement():
    with pytest.raises(RuntimeError, match="not applied"):
        QdrantStore._check(models.UpdateResult(operation_id=1, status=models.UpdateStatus.ACKNOWLEDGED))


async def test_demo_runs_on_a_strict_server(client, tmp_path):
    name = f"async_batcher_{uuid4().hex}"
    try:
        await rag_index_qdrant.demo(client, name, tmp_path / "manifest.sqlite")
    finally:
        await client.delete_collection(name)
