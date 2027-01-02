"""Index synthetic policies, batch filtered retrieval, then answer each question separately."""

from __future__ import annotations

import argparse
import asyncio
from contextlib import AsyncExitStack
from dataclasses import dataclass
from pathlib import Path
from typing import TYPE_CHECKING
from uuid import uuid4

from examples.recipes.flan_t5 import FlanT5
from examples.recipes.minilm import MiniLMEncoder
from examples.recipes.qdrant_retrieval import Search, retrieval_groups
from qdrant_client import AsyncQdrantClient, models

if TYPE_CHECKING:
    from collections.abc import Callable


@dataclass(frozen=True)
class Passage:
    scope: str
    catalog: str
    text: str


@dataclass(frozen=True)
class Answer:
    scope: str
    catalog: str
    source_id: int
    text: str


# An application must derive these scopes and catalog permissions from its authenticated users.
POLICIES = (
    ("north", "current", 30),
    ("south", "current", 14),
    ("north", "archive", 7),
    ("south", "archive", 90),
)
QUESTION = "How many days is the refund period?"


async def run_demo(
    encoder: MiniLMEncoder, generate: Callable[[str, str], str], *, qdrant_port: int | None = None
) -> list[Answer]:
    """Run a finite CLI exercise. Keep the models alive until asyncio.run joins its threads."""
    if qdrant_port is not None and (type(qdrant_port) is not int or not 1 <= qdrant_port <= 65535):
        raise ValueError("Provide a valid local Qdrant port")
    documents = {
        i * 2 + j: Passage(scope, catalog, text)
        for i, (scope, catalog, days) in enumerate(POLICIES)
        for j, text in enumerate((f"The refund period is {days} days.", "Parcels ship by train on Fridays."))
    }
    # The documents are already a finite list. No queue or collection delay is needed.
    rows = [encoder.tokenize(doc.text) for doc in documents.values()]
    vectors = await asyncio.to_thread(encoder.encode_documents, rows)
    points = [
        models.PointStruct(id=key, vector=list(vector), payload={"scope": doc.scope, "catalog": doc.catalog})
        for (key, doc), vector in zip(documents.items(), vectors, strict=True)
    ]
    async with AsyncExitStack() as cleanup:
        db = (
            AsyncQdrantClient(":memory:")
            if qdrant_port is None
            else AsyncQdrantClient(url=f"http://127.0.0.1:{qdrant_port}", timeout=10, trust_env=False)
        )
        cleanup.push_async_callback(db.close)
        collection = f"policies_{uuid4().hex}"
        created = await db.create_collection(
            collection_name=collection,
            vectors_config=models.VectorParams(size=encoder.dimensions, distance=models.Distance.COSINE),
        )
        if not created:
            raise RuntimeError("Could not create the demo collection")
        cleanup.push_async_callback(db.delete_collection, collection_name=collection)
        if qdrant_port is not None:
            # Strict servers require indexes for both fields before accepting filtered queries.
            for field in ("scope", "catalog"):
                await db.create_payload_index(
                    collection_name=collection,
                    field_name=field,
                    field_schema=models.PayloadSchemaType.KEYWORD,
                    wait=True,
                )
        await db.upsert(collection_name=collection, points=points)

        async def embed_many(inputs):
            return await asyncio.to_thread(encoder.encode_queries, inputs)

        # The generator is borrowed and handles one caller at a time on this CPU.
        generation_slot = asyncio.Semaphore(1)
        async with retrieval_groups(
            client=db,
            collection=collection,
            dimensions=encoder.dimensions,
            embed_many=embed_many,
            max_batch_size=2,
            max_batch_cost=512,
            max_input_tokens=encoder.max_tokens,
            concurrency=1,
        ) as searches:

            async def answer(scope, catalog):
                hits = await searches.process(Search(scope, catalog, encoder.tokenize(QUESTION), limit=1))
                if not hits:
                    raise LookupError("No matching policy")
                document = documents[hits[0].id]
                if (document.scope, document.catalog) != (scope, catalog):
                    raise ValueError("The cited source does not belong to this caller")
                async with generation_slot:
                    text = await asyncio.to_thread(generate, QUESTION, document.text)
                return Answer(scope, catalog, hits[0].id, text)

            async with asyncio.TaskGroup() as group:
                tasks = [group.create_task(answer(scope, catalog)) for scope, catalog, _ in POLICIES]
        return [task.result() for task in tasks]


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--model-dir", required=True, type=Path, help="Local all-MiniLM-L6-v2 directory")
    parser.add_argument("--generator-dir", required=True, type=Path, help="Local FLAN-T5 small directory")
    parser.add_argument("--qdrant-port", type=int, help="Use a disposable Qdrant server on 127.0.0.1")
    args = parser.parse_args()
    import onnxruntime as ort

    ort.disable_telemetry_events()
    encoder = MiniLMEncoder(args.model_dir)
    generator = FlanT5(args.generator_dir)
    answers = asyncio.run(run_demo(encoder, generator.generate, qdrant_port=args.qdrant_port))
    print(QUESTION)
    for i, (result, (_, _, days)) in enumerate(zip(answers, POLICIES, strict=True)):
        if result.source_id != i * 2 or result.text.rstrip(".") != f"{days} days":
            raise AssertionError("Unexpected cited policy or generated answer for the demo fixture")
        print(f"{result.scope}/{result.catalog} -> {result.text} [source {result.source_id}]")


if __name__ == "__main__":
    main()
