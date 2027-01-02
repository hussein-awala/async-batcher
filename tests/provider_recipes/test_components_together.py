"""Use one shared capacity from hosted embeddings, Qdrant searches and a measured batcher at once.

The provider and the vector store are local. Every wait is an event, so no timing is asserted.
"""

from __future__ import annotations

import asyncio
import json
from contextlib import asynccontextmanager

import pytest
from async_batcher import AsyncBatcher, Capacity
from tests.core_helpers import wait_until

httpx2 = pytest.importorskip("httpx2")
pytest.importorskip("qdrant_client")
pytest.importorskip("opentelemetry.sdk.metrics")

from async_batcher.embeddings import CohereEmbeddings  # noqa: E402
from async_batcher.opentelemetry import BatcherMetrics  # noqa: E402
from async_batcher.qdrant import TextSearch, text_retrieval_groups  # noqa: E402
from opentelemetry.sdk.metrics import MeterProvider  # noqa: E402
from opentelemetry.sdk.metrics.export import InMemoryMetricReader  # noqa: E402
from qdrant_client import AsyncQdrantClient  # noqa: E402
from qdrant_client.http import models  # noqa: E402

TENANTS = ("north", "south")
WORDS = ("pump", "valve")


def encode(text):
    return [float(text.count(word)) for word in WORDS]


class Application:
    """Document imports, tenant searches and answers that all call one provider."""

    def __init__(self, capacity):
        self.capacity = capacity
        self.calls = []
        self.active = 0
        self.peak = 0
        self.release = asyncio.Event()
        self.reader = InMemoryMetricReader()

    @asynccontextmanager
    async def provider_call(self, kind, items):
        self.calls.append((kind, items))
        self.active += 1
        self.peak = max(self.peak, self.active)
        try:
            await asyncio.wait_for(self.release.wait(), timeout=5)
            yield
        finally:
            self.active -= 1

    async def respond(self, request):
        body = json.loads(request.content)
        async with self.provider_call(body["input_type"], body["texts"]):
            vectors = [encode(text) for text in body["texts"]]
            return httpx2.Response(200, json={"texts": body["texts"], "embeddings": {"float": vectors}})

    async def generate(self, prompts):
        async with self.provider_call("answer", prompts):
            return [prompt.upper() for prompt in prompts]

    def metric(self, metric_name, /, **attributes):
        """Sum the exported values of one metric whose attributes match."""
        data = self.reader.get_metrics_data()
        return sum(
            point.value
            for resource in (data.resource_metrics if data else [])
            for scope in resource.scope_metrics
            for metric in scope.metrics
            if metric.name == f"async_batcher.{metric_name}"
            for point in metric.data.data_points
            if {f"async_batcher.{key}": value for key, value in attributes.items()}.items()
            <= point.attributes.items()
        )

    def count(self, kind):
        return sum(called == kind for called, _ in self.calls)

    def search(self, tenant, text):
        return asyncio.create_task(self.searches.process(TextSearch(tenant, "manuals", text, 1)))

    def ask(self, prompt):
        return asyncio.create_task(self.answers.process(prompt))


@asynccontextmanager
async def application(**limits):
    app = Application(Capacity(units_per_minute=10**9, **limits))
    urgent = app.capacity.share()
    meters = MeterProvider(metric_readers=[app.reader])
    database = AsyncQdrantClient(":memory:")
    client = httpx2.AsyncClient(
        base_url="https://example.invalid", transport=httpx2.MockTransport(app.respond), trust_env=False
    )
    encoder = CohereEmbeddings(client=client, model="embed-v4.0", dimensions=2, max_rows=2)
    try:
        await database.create_collection(
            "parts", vectors_config=models.VectorParams(size=2, distance=models.Distance.DOT)
        )
        await database.upsert(
            "parts",
            [
                models.PointStruct(
                    id=10 * t + w, vector=encode(word), payload={"scope": tenant, "catalog": "manuals"}
                )
                for t, tenant in enumerate(TENANTS)
                for w, word in enumerate(WORDS)
            ],
        )
        async with (
            BatcherMetrics("answers", meter_provider=meters, interval=3600) as app.metrics,
            encoder.session(
                document_capacity=app.capacity.share(priority=1, max_concurrent=1)
            ) as app.session,
            # The direct call is important. The session's batcher would wait for a second slot.
            text_retrieval_groups(
                client=database,
                collection="parts",
                embed_many=encoder.embed_queries,
                dimensions=2,
                max_queue_time=0,
                capacity=urgent,
            ) as app.searches,
            app.metrics.track(
                AsyncBatcher.from_callable(
                    app.generate,
                    max_batch_size=4,
                    max_batch_cost=1_000,
                    item_cost=len,
                    max_queue_time=0,
                    discard_cancelled=True,
                    capacity=app.capacity.share(),
                    on_batch=app.metrics.on_batch,
                )
            ) as app.answers,
        ):
            try:
                yield app
            finally:
                app.release.set()  # A failed assertion must not block the drain.
    finally:
        await client.aclose()
        await database.close()
        meters.shutdown()


@pytest.mark.asyncio
async def test_all_components_respect_one_limit_and_keep_results_apart():
    async with application(max_concurrent=2) as app:
        documents = asyncio.create_task(app.session.embed_documents(["pump", "valve", "pump valve"]))
        await wait_until(lambda: app.count("search_document") == 1)
        searches = [app.search("north", "pump")]
        await wait_until(lambda: app.active == 2)
        searches += [app.search("south", "pump"), app.search("south", "valve")]
        answers = [app.ask("why?")]
        # Imports hold their only slot, one search holds the other, and the rest waits.
        await wait_until(lambda: app.capacity.waiting == 3)
        answers.append(app.ask("how?"))
        await wait_until(lambda: app.answers.stats().pending_items == 2)
        app.metrics.sample()
        assert app.metric("capacity.waiting", name="answers") == 1
        assert app.metric("capacity.active", name="answers") == 0

        app.release.set()
        assert [[hit.id for hit in hits] for hits in await asyncio.gather(*searches)] == [[0], [10], [11]]
        assert await asyncio.gather(*answers) == ["WHY?", "HOW?"]
        assert await documents == [[1.0, 0.0], [0.0, 1.0], [1.0, 1.0]]

    assert app.peak == 2
    assert (app.active, app.capacity.active, app.capacity.waiting) == (0, 0, 0)
    # Tenants never share a request, and answers that waited together left together.
    queries = [texts for kind, texts in app.calls if kind == "search_query"]
    assert sorted(queries) == [["pump"], ["pump", "valve"]]
    assert app.count("answer") == 1
    # Requests that had to wait still started before the rest of the import.
    assert app.calls[-1][0] == "search_document"
    assert app.metric("batch.cost", name="answers") == len("why?how?")


@pytest.mark.asyncio
async def test_cancelled_callers_return_shared_capacity_and_spare_their_neighbors():
    async with application(max_concurrent=1) as app:
        running = app.search("north", "pump")
        await wait_until(lambda: app.active == 1)
        documents = asyncio.create_task(app.session.embed_documents(["pump", "valve", "pump"]))
        kept_search, left_search = app.search("south", "valve"), app.search("south", "pump")
        kept_answer, left_answer = app.ask("why?"), app.ask("how?")
        await wait_until(lambda: app.capacity.waiting == 3)

        left = (running, documents, left_search, left_answer)
        for task in left:
            task.cancel()
        assert all(
            isinstance(r, asyncio.CancelledError) for r in await asyncio.gather(*left, return_exceptions=True)
        )
        # The provider still works on the first search, so its slot stays taken.
        assert (app.active, app.capacity.active) == (1, 1)

        app.release.set()
        assert [hit.id for hit in await kept_search] == [11]
        assert await kept_answer == "WHY?"

    assert app.peak == 1
    assert (app.active, app.capacity.active, app.capacity.waiting) == (0, 0, 0)
    assert app.count("search_document") == 0
    assert [items for kind, items in app.calls if kind == "answer"] == [["why?"]]
    assert app.metric("items.completed", name="answers", outcome="cancelled") == 1
    assert app.metric("items.completed", name="answers", outcome="succeeded") == 1


@pytest.mark.asyncio
async def test_exit_drains_every_component_that_waits_for_capacity():
    async with application(max_concurrent=1) as app:
        documents = asyncio.create_task(app.session.embed_documents(["pump", "valve", "pump"]))
        await wait_until(lambda: app.active == 1)
        search, answer = app.search("north", "valve"), app.ask("why?")
        await wait_until(lambda: app.capacity.waiting == 2)
        # Leaving the contexts releases the provider, as described in application().

    assert [hit.id for hit in await search] == [1]
    assert await answer == "WHY?"
    assert await documents == [[1.0, 0.0], [0.0, 1.0], [1.0, 0.0]]
    assert app.peak == 1
    assert (app.active, app.capacity.active, app.capacity.waiting) == (0, 0, 0)
    assert app.metric("items.pending", name="answers") == 0
    assert app.metric("capacity.waiting", name="answers") == 0


@pytest.mark.asyncio
async def test_forced_stop_of_one_component_frees_its_capacity_for_the_others():
    async with application(max_concurrent=1) as app:
        searches = [app.search("north", "pump"), app.search("south", "pump")]
        await wait_until(lambda: app.active == 1 and app.capacity.waiting == 1)
        answer = app.ask("why?")
        documents = asyncio.create_task(app.session.embed_documents(["valve"]))
        await wait_until(lambda: app.capacity.waiting == 3)

        await asyncio.wait_for(app.searches.stop(force=True), timeout=2)
        results = await asyncio.gather(*searches, return_exceptions=True)
        assert all(isinstance(result, asyncio.CancelledError) for result in results)
        await wait_until(lambda: app.active == 1)
        app.release.set()
        assert await answer == "WHY?"
        assert await documents == [[0.0, 1.0]]

    assert app.peak == 1
    assert (app.active, app.capacity.active, app.capacity.waiting) == (0, 0, 0)
    assert app.count("search_query") == 1
