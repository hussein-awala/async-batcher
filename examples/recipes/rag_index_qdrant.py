"""Index changing documents into Qdrant and search them, sharing one provider limit."""

from __future__ import annotations

import argparse
import asyncio
import tempfile
import warnings
import zlib
from pathlib import Path
from typing import TYPE_CHECKING

from async_batcher import Capacity
from async_batcher.qdrant import Hit, TextSearch, text_retrieval_groups
from examples.recipes.durable_embeddings import Identity
from examples.recipes.rag_index import Indexer, Point, SourceDocument
from qdrant_client import AsyncQdrantClient, models

if TYPE_CHECKING:
    from collections.abc import AsyncIterator

FILTER_FIELDS = ("scope", "catalog")


class QdrantStore:
    """Borrow a client. The collection holds points of this index only."""

    def __init__(self, client: AsyncQdrantClient, collection: str):
        self.client, self.collection = client, collection

    async def create(self, dimension: int) -> None:
        """Create a collection that refuses searches without an indexed tenant filter."""
        await self.client.create_collection(
            collection_name=self.collection,
            vectors_config=models.VectorParams(size=dimension, distance=models.Distance.COSINE),
            strict_mode_config=models.StrictModeConfig(
                enabled=True,
                unindexed_filtering_retrieve=False,
                unindexed_filtering_update=False,
                require_tenant_filter=True,
            ),
        )
        for name in FILTER_FIELDS:
            await self.client.create_payload_index(
                collection_name=self.collection,
                field_name=name,
                field_schema=models.KeywordIndexParams(
                    type=models.KeywordIndexType.KEYWORD, is_tenant=name == "scope"
                ),
                wait=True,
            )

    @staticmethod
    def _conditions(scope: str, catalog: str) -> list[models.Condition]:
        return [
            models.FieldCondition(key=name, match=models.MatchValue(value=value))
            for name, value in zip(FILTER_FIELDS, (scope, catalog), strict=True)
        ]

    @staticmethod
    def _check(result: models.UpdateResult) -> None:
        # Even with wait=True, the server can answer before it applied the change.
        if result.status != models.UpdateStatus.COMPLETED:
            raise RuntimeError("Qdrant has not applied this change yet")

    async def upsert(self, points: list[Point]) -> None:
        rows = [models.PointStruct(id=p.id, vector=p.vector, payload=p.payload) for p in points]
        self._check(await self.client.upsert(self.collection, rows, wait=True))

    async def delete(self, scope: str, catalog: str, ids: list[str]) -> None:
        # The filter keeps a wrong ID from removing another tenant's point.
        conditions = [models.HasIdCondition(has_id=ids), *self._conditions(scope, catalog)]
        selector = models.FilterSelector(filter=models.Filter(must=conditions))
        self._check(await self.client.delete(self.collection, selector, wait=True))

    async def scan(self, scope: str, catalog: str) -> AsyncIterator[tuple[str, object]]:
        offset = None
        while True:
            points, offset = await self.client.scroll(
                collection_name=self.collection,
                scroll_filter=models.Filter(must=self._conditions(scope, catalog)),
                limit=256,
                offset=offset,
                with_payload=["record_sha"],
                with_vectors=False,
            )
            for point in points:
                yield str(point.id), (point.payload or {}).get("record_sha")
            if offset is None:
                return


class HashedWords:
    """Count words in 256 buckets. It matches shared words and is NOT a semantic embedding model."""

    dimension = 256

    def __init__(self) -> None:
        self.texts = 0

    async def embed(self, texts: list[str]) -> list[list[float]]:
        self.texts += len(texts)
        vectors = []
        for text in texts:
            vector = [0.0] * self.dimension
            for word in text.lower().split():
                vector[zlib.crc32(word.strip(".,:;!?").encode()) % self.dimension] += 1.0
            vectors.append(vector)
        return vectors


HANDBOOK = """Refunds are paid within 30 days.

Standard shipping takes three days.

The battery warranty lasts two years."""


async def demo(client: AsyncQdrantClient, collection: str, manifest: Path) -> None:
    """Index two tenants, edit one document, delete another, and search after each step."""
    model = HashedWords()
    store = QdrantStore(client, collection)
    await store.create(model.dimension)
    identity = Identity("local-demo", "hashed-words", "v1", "none", "any", model.dimension, collection)
    # Imports may use three of the four calls, so a search never waits for a running import.
    provider = Capacity(max_concurrent=4)
    async with (
        Indexer(
            manifest, identity, model, store, capacity=provider.share(priority=1, max_concurrent=3)
        ) as indexer,
        text_retrieval_groups(
            client=client,
            collection=collection,
            embed_many=HashedWords().embed,
            dimensions=model.dimension,
            payload_fields=["document_id", "position", "text"],
            capacity=provider.share(),
        ) as searches,
    ):

        async def show(step: str, scope: str, question: str) -> tuple[Hit, ...]:
            hits = await searches.process(TextSearch(scope, "help", question, limit=1))
            found = [f"{h.payload['text']} [{h.payload['document_id']}]" for h in hits if h.payload]
            print(f"{step}: {model.texts} texts embedded so far. {scope}: {question} -> {found or 'nothing'}")
            return hits

        await indexer.put(
            [
                SourceDocument("north", "help", "handbook", HANDBOOK),
                SourceDocument("south", "help", "handbook", HANDBOOK),
                SourceDocument("south", "help", "contact", "Call the service desk."),
            ]
        )
        before = await show("Indexed", "north", "battery warranty")
        edited = "New: we ship abroad.\n\n" + HANDBOOK.replace("30 days", "14 days")
        await indexer.put([SourceDocument("north", "help", "handbook", edited)])
        await show("Edited", "north", "when are refunds paid")
        after = await show("Edited", "north", "battery warranty")
        if before[0].id != after[0].id:
            raise AssertionError("An edit elsewhere must not rename this chunk")
        await show("Edited", "south", "when are refunds paid")
        await indexer.delete("south", "help", ["handbook", "contact"])
        await show("Deleted", "south", "when are refunds paid")
        print(await indexer.counts())


async def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--url", help="A Qdrant server to use instead of the in-memory client")
    args = parser.parse_args()
    # The in-memory client accepts payload indexes and strict mode but ignores them.
    warnings.filterwarnings("ignore", message="Payload indexes have no effect")
    client = AsyncQdrantClient(url=args.url) if args.url else AsyncQdrantClient(":memory:")
    collection = "async_batcher_rag_demo"
    try:
        with tempfile.TemporaryDirectory() as directory:
            await demo(client, collection, Path(directory) / "manifest.sqlite")
            await client.delete_collection(collection)
    finally:
        await client.close()


if __name__ == "__main__":
    asyncio.run(main())
