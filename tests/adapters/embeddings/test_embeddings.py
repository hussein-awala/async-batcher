from __future__ import annotations

import asyncio
import json
from contextvars import ContextVar
from unittest.mock import AsyncMock

import pytest
from async_batcher import AsyncBatcher, Capacity, QueueFullException

from tests.core_helpers import wait_until

httpx2 = pytest.importorskip("httpx2")

from async_batcher.embeddings import CohereEmbeddings, GeminiEmbeddings, VoyageEmbeddings  # noqa: E402


def client_for(respond, **options):
    return httpx2.AsyncClient(
        base_url="https://example.invalid",
        transport=httpx2.MockTransport(respond),
        trust_env=False,
        **options,
    )


def voyage(client, **options):
    models = {"query_model": "voyage-4-lite", "document_model": "voyage-4-large"}
    return VoyageEmbeddings(client=client, **{"dimensions": 2, **models, **options})


def cohere(client, **options):
    return CohereEmbeddings(client=client, **{"model": "embed-v4.0", "dimensions": 2, **options})


def gemini(client, **options):
    return GeminiEmbeddings(client=client, **{"model": "gemini-embedding-001", "dimensions": 2, **options})


def parse(request):
    """Return the role, texts and model from a request in any of the three formats."""
    body = json.loads(request.content)
    if request.url.path == "/v1/embeddings":
        return body["input_type"], body["input"], body["model"]
    if request.url.path == "/v2/embed":
        return body["input_type"].removeprefix("search_"), body["texts"], body["model"]
    rows = body["requests"]
    texts = [row["content"]["parts"][0]["text"] for row in rows]
    role = rows[0]["embedContentConfig"]["taskType"].removeprefix("RETRIEVAL_").lower()
    return role, texts, rows[0]["model"]


def answer(request, vectors):
    if request.url.path == "/v1/embeddings":
        rows = [{"index": i, "embedding": vector} for i, vector in enumerate(vectors)]
        return httpx2.Response(200, json={"object": "list", "data": rows[::-1]})
    if request.url.path == "/v2/embed":
        return httpx2.Response(200, json={"texts": parse(request)[1], "embeddings": {"float": vectors}})
    return httpx2.Response(200, json={"embeddings": [{"values": vector} for vector in vectors]})


def encode(role, text):
    return [float(len(text)), 1.0 if role == "query" else -1.0]


def echo(request):
    role, texts, _ = parse(request)
    return answer(request, [encode(role, text) for text in texts])


EXPECTED_BODIES = [
    (
        lambda client: voyage(client, dimensions=1024),
        "/v1/embeddings",
        {
            role: {
                "input": ["same", "other"],
                "model": model,
                "input_type": role,
                "output_dimension": 1024,
                "truncation": False,
            }
            for role, model in (("query", "voyage-4-lite"), ("document", "voyage-4-large"))
        },
    ),
    (
        lambda client: cohere(client, dimensions=1024),
        "/v2/embed",
        {
            role: {
                "model": "embed-v4.0",
                "texts": ["same", "other"],
                "input_type": kind,
                "embedding_types": ["float"],
                "output_dimension": 1024,
                "truncate": "NONE",
            }
            for role, kind in (("query", "search_query"), ("document", "search_document"))
        },
    ),
    # https://generativelanguage.googleapis.com/$discovery/rest?version=v1beta (revision 20261229)
    # BatchEmbedContentsRequest.requests[] -> EmbedContentRequest -> EmbedContentConfig.
    (
        lambda client: gemini(client, dimensions=768),
        "/v1beta/models/gemini-embedding-001:batchEmbedContents",
        {
            role: {
                "requests": [
                    {
                        "model": "models/gemini-embedding-001",
                        "content": {"parts": [{"text": text}]},
                        "embedContentConfig": {
                            "autoTruncate": False,
                            "outputDimensionality": 768,
                            "taskType": kind,
                        },
                    }
                    for text in ("same", "other")
                ]
            }
            for role, kind in (("query", "RETRIEVAL_QUERY"), ("document", "RETRIEVAL_DOCUMENT"))
        },
    ),
    (
        lambda client: gemini(client, model="gemini-embedding-2", dimensions=768),
        "/v1beta/models/gemini-embedding-2:batchEmbedContents",
        {
            role: {
                "requests": [
                    {
                        "model": "models/gemini-embedding-2",
                        "content": {"parts": [{"text": prefix + text}]},
                        "embedContentConfig": {"autoTruncate": False, "outputDimensionality": 768},
                    }
                    for text in ("same", "other")
                ]
            }
            for role, prefix in (
                ("query", "task: search result | query: "),
                ("document", "title: none | text: "),
            )
        },
    ),
]


@pytest.mark.parametrize(("build", "path", "bodies"), EXPECTED_BODIES)
@pytest.mark.asyncio
async def test_exact_request_bodies_and_client_headers(build, path, bodies):
    sent = []

    def respond(request):
        assert request.method == "POST"
        assert request.url.path == path
        assert request.headers["Authorization"] == "Bearer offline"
        sent.append(json.loads(request.content))
        return answer(request, [[0.5] * encoder.dimensions] * 2)

    async with client_for(respond, headers={"Authorization": "Bearer offline"}) as client:
        encoder = build(client)
        await encoder.embed_queries(["same", "other"])
        await encoder.embed_documents(["same", "other"])
    assert sent == [bodies["query"], bodies["document"]]


@pytest.mark.parametrize("build", [voyage, cohere, gemini])
@pytest.mark.asyncio
async def test_session_batches_each_role_separately_and_returns_each_caller_its_vector(build):
    calls = []
    context = ContextVar("caller", default=None)
    context.set("sensitive")

    def respond(request):
        assert context.get() is None
        calls.append(parse(request)[:2])
        return echo(request)

    async with client_for(respond) as client:
        async with build(client, max_rows=2).session(max_queue_time=5) as session:
            first, second, documents = await asyncio.gather(
                session.embed_query("a"),
                session.embed_query("bbb"),
                session.embed_documents(["a", "bb"]),
            )
            assert await session.embed_documents([]) == []
            assert session.stats()["query"].batches_dispatched == 1
            assert session.stats()["document"].succeeded == 2
        assert not client.is_closed
    assert (first, second) == ([1.0, 1.0], [3.0, 1.0])
    assert documents == [[1.0, -1.0], [2.0, -1.0]]
    assert sorted(calls) == [("document", ["a", "bb"]), ("query", ["a", "bbb"])]


@pytest.mark.asyncio
async def test_documents_respect_row_and_byte_budgets_and_snapshot_the_list():
    texts = ["é" * 8, "b" * 16, "c", "d", "e", "f", "g"]
    expected = texts.copy()
    calls = []

    def respond(request):
        texts.clear()
        calls.append(parse(request)[1])
        return echo(request)

    async with client_for(respond) as client:
        # Each text also reserves 64 bytes for the provider's instruction.
        encoder = cohere(client, max_rows=3, max_input_bytes=16, max_total_bytes=160)
        async with encoder.session() as session:
            vectors = await session.embed_documents(texts)
        direct = ["one", "two"]
        assert len(await encoder.embed_documents(direct)) == 2
        with pytest.raises(ValueError, match="max_total_bytes"):
            await encoder.embed_documents(["x" * 16] * 3)
    assert [vector[0] for vector in vectors] == [len(text) for text in expected]
    flat = [text for batch in calls[:-1] for text in batch]
    assert sorted(flat) == sorted(expected)
    for batch in calls:
        assert len(batch) <= 3
        assert sum(len(text.encode()) + 64 for text in batch) <= 160


@pytest.mark.parametrize(
    ("build", "options"),
    [
        (voyage, {"query_model": "voyage-3.5"}),
        (voyage, {"document_model": "voyage-law-2"}),
        (voyage, {"query_model": ""}),
        (voyage, {"max_rows": 1001}),
        (cohere, {"model": " "}),
        (cohere, {"model": None}),
        (cohere, {"dimensions": True}),
        (cohere, {"dimensions": 0}),
        (cohere, {"max_rows": False}),
        (cohere, {"max_rows": 0}),
        (cohere, {"max_rows": 97}),
        (cohere, {"max_input_bytes": True}),
        (cohere, {"max_total_bytes": -1}),
        (gemini, {"model": "gemini-embedding-2/other"}),
        (gemini, {"model": []}),
        (gemini, {"max_rows": 97}),
    ],
)
def test_invalid_configuration(build, options):
    with pytest.raises(ValueError):
        build(AsyncMock(), **options)


def test_one_voyage_model_may_serve_both_sides():
    encoder = voyage(AsyncMock(), query_model="voyage-law-2", document_model="voyage-law-2")
    assert encoder.query_model == encoder.document_model


def test_synchronous_client_is_rejected_before_it_can_send():
    with httpx2.Client() as client, pytest.raises(TypeError):
        cohere(client)


@pytest.mark.asyncio
async def test_invalid_text_never_reaches_the_provider():
    client = AsyncMock()
    encoder = cohere(client, max_input_bytes=4, max_rows=2)
    for texts in ([], ("a",), ["a", "b", "c"], ["ééé"], ["\ud800"], [" "], [None]):
        with pytest.raises(ValueError):
            await encoder.embed_documents(texts)
    with pytest.raises(ValueError, match="max_total_bytes"):
        await cohere(client, max_total_bytes=64).embed_queries(["a"])
    async with encoder.session() as session:
        for text in ("ééé", "\ud800", " ", None):
            with pytest.raises(ValueError):
                await session.embed_query(text)
            # A bad last text stops the list before its first paid request.
            with pytest.raises(ValueError):
                await session.embed_documents(["a", "b", "c", text])
        with pytest.raises(TypeError):
            await session.embed_documents("text")
    with pytest.raises(ValueError):
        async with encoder.session(max_queue_time=float("nan")):
            pass
    client.post.assert_not_called()


@pytest.mark.parametrize(
    ("build", "limit"),
    [
        (voyage, 30_000),
        (cohere, 100_000),
        (gemini, 2_000),
        (lambda client: gemini(client, model="gemini-embedding-2"), 8_000),
    ],
)
def test_default_input_limit_fits_the_model(build, limit):
    encoder = build(AsyncMock())
    assert encoder._cost("x" * limit) == limit + 64
    with pytest.raises(ValueError, match="max_input_bytes"):
        encoder._cost("x" * (limit + 1))


GOOD = [1.0, 2.0]


@pytest.mark.parametrize(
    ("build", "content"),
    [
        *[
            (voyage, json.dumps(body))
            for body in (
                [],
                {"detail": "error"},
                {"data": [{"index": 0, "embedding": GOOD}]},
                {"data": [{"index": 0, "embedding": GOOD}] * 2},
                {"data": [{"index": 0, "embedding": GOOD}, {"index": 2, "embedding": GOOD}]},
                {"data": [{"index": 0, "embedding": GOOD}, {"index": True, "embedding": GOOD}]},
                {"data": [{"index": i, "embedding": GOOD} for i in range(3)]},
                {"data": [{"index": i, "embedding": [1.0]} for i in range(2)]},
            )
        ],
        *[
            (cohere, json.dumps(body))
            for body in (
                None,
                {"embeddings": []},
                {"embeddings": {"float": None}},
                {"embeddings": {"float": [GOOD]}},
                {"embeddings": {"float": [GOOD, [1.0, False]]}},
                {"embeddings": {"float": [GOOD, [1.0, "2"]]}},
                {"embeddings": {"float": [GOOD, [1.0, 10**400]]}},
                {"embeddings": {"float": [GOOD, GOOD]}, "texts": ["b", "a"]},
            )
        ],
        (cohere, '{"embeddings": {"float": [[1, 2], [1, 1e400]]}}'),
        (cohere, '{"embeddings": {"float": [[1, 2], [1, 2]]}, "meta": NaN}'),
        (cohere, '{"embeddings": {"float": [[1, 2], [1, 2]]}, "embeddings": {"float": [[1, 2], [1, 2]]}}'),
        (cohere, '{"embeddings": '),
        *[
            (gemini, json.dumps(body))
            for body in (
                {"error": {}},
                {"embeddings": None},
                {"embeddings": [{"values": GOOD}, {}]},
                {"embeddings": [{"values": GOOD}, None]},
                {"embeddings": [{"values": GOOD}]},
            )
        ],
    ],
)
@pytest.mark.asyncio
async def test_one_malformed_row_fails_every_caller_in_the_request(build, content):
    async with client_for(lambda request: httpx2.Response(200, content=content.encode())) as client:
        async with build(client, max_rows=2).session(max_queue_time=5) as session:
            outcomes = await asyncio.gather(
                session.embed_query("a"), session.embed_query("b"), return_exceptions=True
            )
    assert [type(outcome) for outcome in outcomes] == [ValueError, ValueError]


@pytest.mark.asyncio
async def test_provider_error_is_not_retried_or_logged_with_payload(caplog):
    calls = []

    def respond(request):
        calls.append(request)
        return httpx2.Response(429, json={"error": "private provider message"})

    async with client_for(respond) as client:
        async with cohere(client).session() as session:
            with pytest.raises(httpx2.HTTPStatusError):
                await session.embed_query("private query")
    assert len(calls) == 1
    assert "private" not in caplog.text
    assert any(record.name == AsyncBatcher.logger.name for record in caplog.records)


@pytest.mark.asyncio
async def test_three_large_imports_wait_for_space_and_leave_queries_free():
    blocked, release = asyncio.Event(), asyncio.Event()

    async def respond(request):
        if parse(request)[0] == "document":
            blocked.set()
            await release.wait()
        return echo(request)

    lists = [["x" * (base + i + 1) for i in range(20)] for base in (0, 20, 40)]
    async with (
        asyncio.timeout(10),
        client_for(respond) as client,
        cohere(client, max_rows=2).session() as session,
        asyncio.TaskGroup() as tasks,
    ):
        imports = [tasks.create_task(session.embed_documents(texts)) for texts in lists]
        try:
            await blocked.wait()
            assert await session.embed_query("urgent") == [6.0, 1.0]
            assert not any(job.done() for job in imports)
        finally:
            release.set()
    lengths = [[int(vector[0]) for vector in job.result()] for job in imports]
    assert lengths == [[len(text) for text in texts] for texts in lists]


@pytest.mark.asyncio
async def test_full_query_queue_rejects_and_cancelled_queries_are_never_sent():
    release, calls = asyncio.Event(), []

    async def respond(request):
        calls.extend(parse(request)[1])
        await release.wait()
        return echo(request)

    async with (
        asyncio.timeout(10),
        client_for(respond) as client,
        cohere(client, max_rows=1).session(max_queue_time=0) as session,
        asyncio.TaskGroup() as tasks,
    ):
        try:
            active = [tasks.create_task(session.embed_query(text)) for text in ("one", "two")]
            await wait_until(lambda: len(calls) == 2)
            waiting = [tasks.create_task(session.embed_query(text)) for text in ("three", "four")]
            await wait_until(lambda: session.stats()["query"].pending_items == 4)
            with pytest.raises(QueueFullException):
                await session.embed_query("five")
            waiting[0].cancel()
        finally:
            release.set()
    assert [job.result()[0] for job in (*active, waiting[1])] == [3.0, 3.0, 4.0]
    assert sorted(calls) == ["four", "one", "two"]


@pytest.mark.asyncio
async def test_closed_session_cannot_restart_even_for_a_list_in_progress():
    started, release = asyncio.Event(), asyncio.Event()

    async def respond(request):
        started.set()
        await release.wait()
        return echo(request)

    async with asyncio.timeout(10), client_for(respond) as client:
        async with cohere(client, max_rows=1).session() as session:
            loading = asyncio.create_task(session.embed_documents(["a"] * 20))
            await started.wait()
            asyncio.get_running_loop().call_soon(release.set)
        with pytest.raises(RuntimeError):
            await loading
        for call in (session.embed_query("a"), session.embed_documents(["a"]), session.embed_documents([])):
            with pytest.raises(RuntimeError, match="closed"):
                await call
        assert all(stats.pending_items == 0 for stats in session.stats().values())


@pytest.mark.asyncio
async def test_queries_pass_a_document_import_that_shares_the_provider():
    capacity = Capacity(max_concurrent=1, units_per_minute=10**9)
    order = []
    started, release = asyncio.Event(), asyncio.Event()

    async def respond(request):
        role, _, _ = parse(request)
        order.append(role)
        assert capacity.active == 1
        started.set()
        await asyncio.wait_for(release.wait(), timeout=3)
        return echo(request)

    async with (
        client_for(respond) as client,
        cohere(client, max_rows=1).session(
            query_capacity=capacity.share(), document_capacity=capacity.share(priority=1)
        ) as session,
    ):
        documents = asyncio.create_task(session.embed_documents(["a", "bb", "ccc"]))
        await asyncio.wait_for(started.wait(), timeout=2)
        query = asyncio.create_task(session.embed_query("dddd"))
        await wait_until(lambda: capacity.waiting == 2)
        release.set()
        assert await query == encode("query", "dddd")
        assert await documents == [encode("document", text) for text in ("a", "bb", "ccc")]
    assert order == ["document", "query", "document", "document"]
    assert capacity.active == capacity.waiting == 0
