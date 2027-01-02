from __future__ import annotations

import asyncio
import json

import pytest
import pytest_asyncio

httpx2 = pytest.importorskip("httpx2")

from examples.recipes.voyage_embeddings import VoyageEmbeddings, VoyageInput, demo  # noqa: E402


class API:
    def __init__(self):
        self.requests = []
        self.respond = lambda rows: httpx2.Response(200, json={"data": rows[::-1]})

    def handle(self, request):
        assert request.url.path == "/v1/embeddings"
        body = json.loads(request.content)
        self.requests.append(body)
        rows = [{"index": i, "embedding": [float(len(t))] * 256} for i, t in enumerate(body["input"])]
        return self.respond(rows)


@pytest_asyncio.fixture
async def setup():
    api = API()
    async with httpx2.AsyncClient(
        base_url="https://example.invalid", transport=httpx2.MockTransport(api.handle), trust_env=False
    ) as client:
        yield api, client


@pytest.mark.asyncio
async def test_roles_use_their_own_model_and_the_index_restores_order(setup):
    api, client = setup
    encoder = VoyageEmbeddings(client=client, dimensions=256)
    async with (
        encoder.batcher(scope="s", role="query", max_queue_time=0.05) as queries,
        encoder.batcher(scope="s", role="document", max_queue_time=0.05) as documents,
    ):
        batchers = {"query": queries, "document": documents}
        rows = [("query", "a"), ("document", "bb"), ("query", "ccc"), ("document", "dddd")]
        vectors = await asyncio.gather(*(batchers[r].process(VoyageInput("s", r, t)) for r, t in rows))
    assert [vector[0] for vector in vectors] == [1.0, 2.0, 3.0, 4.0]
    shared = {"output_dimension": 256, "truncation": False}
    assert sorted(api.requests, key=lambda body: body["input_type"]) == [
        {"input": ["bb", "dddd"], "model": "voyage-4-large", "input_type": "document", **shared},
        {"input": ["a", "ccc"], "model": "voyage-4-lite", "input_type": "query", **shared},
    ]


@pytest.mark.asyncio
async def test_byte_budget_splits_batches_and_rejects_oversized_text_alone(setup):
    api, client = setup
    encoder = VoyageEmbeddings(client=client, dimensions=256, max_input_bytes=100, max_total_bytes=300)
    async with encoder.batcher(scope="s", role="document", max_queue_time=0.05) as batcher:
        results = await asyncio.gather(
            *(
                batcher.process(VoyageInput("s", "document", text))
                for text in ("é" * 50, "b" * 51, "c" * 100)
            ),
            batcher.process(VoyageInput("s", "document", "é" * 51)),
            return_exceptions=True,
        )
    assert [r[0] for r in results[:3]] == [50.0, 51.0, 100.0]
    assert isinstance(results[3], ValueError)
    assert sorted(len(body["input"]) for body in api.requests) == [1, 2]
    with pytest.raises(ValueError):
        await encoder.embed(["x" * 100] * 2, "document")


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "respond",
    [
        lambda rows: httpx2.Response(200, json={"data": rows[:1]}),
        lambda rows: httpx2.Response(200, json={"data": [rows[0], rows[0]]}),
        lambda rows: httpx2.Response(200, json={"data": [{**row, "index": True} for row in rows]}),
        lambda rows: httpx2.Response(200, json={"data": [{**row, "embedding": [1.0]} for row in rows]}),
        lambda rows: httpx2.Response(200, json={"detail": "error"}),
        lambda rows: httpx2.Response(200, json=[]),
        lambda rows: httpx2.Response(200, content=b'{"data": [NaN], "data": []}'),
    ],
)
async def test_malformed_responses_never_reach_a_caller(setup, respond):
    api, client = setup
    api.respond = respond
    with pytest.raises(ValueError):
        await VoyageEmbeddings(client=client, dimensions=256).embed(["a", "b"], "query")


@pytest.mark.asyncio
async def test_provider_errors_and_invalid_configuration(setup):
    api, client = setup
    api.respond = lambda rows: httpx2.Response(429, json={"detail": "slow down"})
    encoder = VoyageEmbeddings(client=client, dimensions=256)
    with pytest.raises(httpx2.HTTPStatusError):
        await encoder.embed(["a"], "query")
    for options in (
        {"query_model": "voyage-3.5"},
        {"document_model": "voyage-law-2"},
        {"dimensions": 300},
        {"max_rows": 1001},
        {"max_rows": True},
        {"max_input_bytes": 30_001},
        {"max_total_bytes": 120_001},
    ):
        with pytest.raises(ValueError):
            VoyageEmbeddings(client=client, **options)
    for texts, role in (([], "query"), (["a"], "other"), ([" "], "query"), (["\ud800"], "query")):
        with pytest.raises(ValueError):
            await encoder.embed(texts, role)
    with pytest.raises(ValueError):
        encoder.batcher(scope="", role="query")
    with pytest.raises(ValueError):
        encoder.batcher(scope="s", role="other")
    async with encoder.batcher(scope="s", role="query") as batcher:
        for row in (VoyageInput("other", "query", "a"), VoyageInput("s", "document", "a"), "a"):
            with pytest.raises(ValueError):
                await batcher.process(row)
    assert len(api.requests) == 1


@pytest.mark.asyncio
async def test_queries_are_admitted_while_a_document_import_fills_its_queue():
    started, release = asyncio.Event(), asyncio.Event()

    async def respond(request):
        body = json.loads(request.content)
        if body["input_type"] == "document":
            started.set()
            await release.wait()
        rows = [{"index": i, "embedding": [1.0] * 256} for i in range(len(body["input"]))]
        return httpx2.Response(200, json={"data": rows})

    async with httpx2.AsyncClient(
        base_url="https://example.invalid", transport=httpx2.MockTransport(respond), trust_env=False
    ) as client:
        encoder = VoyageEmbeddings(client=client, dimensions=256, max_rows=2)
        async with (
            asyncio.timeout(5),
            encoder.batcher(scope="s", role="document") as documents,
            encoder.batcher(scope="s", role="query") as queries,
        ):

            async def load():
                rows = (VoyageInput("s", "document", f"text {i}") for i in range(20))
                return [vector async for vector in documents.map(rows, max_pending=20)]

            loading = asyncio.create_task(load())
            try:
                await started.wait()
                assert await queries.process(VoyageInput("s", "query", "urgent")) == [1.0] * 256
                assert not loading.done()
            finally:
                release.set()
            assert len(await loading) == 20


@pytest.mark.asyncio
async def test_demo(capsys):
    await demo()
    assert "Restored order: [1.0, 2.0, 1.0, 2.0]" in capsys.readouterr().out
