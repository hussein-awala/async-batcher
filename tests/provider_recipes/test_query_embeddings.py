from __future__ import annotations

import asyncio
import json
from contextvars import ContextVar
from unittest.mock import AsyncMock

import pytest
from async_batcher import AsyncBatcher, QueueFullException
from tests.core_helpers import wait_until

httpx2 = pytest.importorskip("httpx2")

from examples.recipes.query_embeddings import TextEmbeddings, TextInput, demo  # noqa: E402


def client_for(respond, **options):
    return httpx2.AsyncClient(
        base_url="https://example.invalid",
        transport=httpx2.MockTransport(respond),
        trust_env=False,
        **options,
    )


def encoder(client, *, model="embed-v4.0", dimensions=256, **limits):
    return TextEmbeddings(client=client, model=model, dimensions=dimensions, **limits)


def vector(value, dimensions=256):
    return [value] + [0.0] * (dimensions - 1)


@pytest.mark.parametrize(
    ("model", "dimensions"),
    [
        ("embed-v4.0", 256),
        ("embed-v5.0-fast", 768),
        ("embed-v5.0-pro", 2048),
        ("gemini-embedding-001", 3072),
        ("gemini-embedding-2", 768),
    ],
)
@pytest.mark.asyncio
async def test_same_text_has_independent_query_and_document_contracts(model, dimensions):
    calls = []
    context = ContextVar("caller", default=None)
    context.set("sensitive")
    headers = (
        {"x-goog-api-key": "offline"} if model.startswith("gemini") else {"Authorization": "Bearer offline"}
    )

    async def respond(request):
        assert request.method == "POST"
        assert context.get() is None
        assert all(request.headers[name] == value for name, value in headers.items())
        body = json.loads(request.content)
        if model.startswith("gemini"):
            assert request.url.path == f"/v1beta/models/{model}:batchEmbedContents"
            first = body["requests"][0]
            if model == "gemini-embedding-001":
                query = first["embedContentConfig"]["taskType"] == "RETRIEVAL_QUERY"
            else:
                query = first["content"]["parts"][0]["text"].startswith("task:")
            items = []
            for text in ("same", "other"):
                config = {"outputDimensionality": dimensions, "autoTruncate": False}
                if model == "gemini-embedding-001":
                    config["taskType"] = "RETRIEVAL_QUERY" if query else "RETRIEVAL_DOCUMENT"
                else:
                    text = f"task: search result | query: {text}" if query else f"title: none | text: {text}"
                items.append(
                    {
                        "model": f"models/{model}",
                        "embedContentConfig": config,
                        "content": {"parts": [{"text": text}]},
                    }
                )
            assert body == {"requests": items}
        else:
            assert request.url.path == "/v2/embed"
            query = body["input_type"] == "search_query"
            assert body == {
                "model": model,
                "texts": ["same", "other"],
                "input_type": "search_query" if query else "search_document",
                "output_dimension": dimensions,
                "embedding_types": ["float"],
                "truncate": "NONE",
            }
        calls.append(query)
        vectors = [vector(value, dimensions) for value in ((1, 2) if query else (-1, -2))]
        if model.startswith("gemini"):
            return httpx2.Response(200, json={"embeddings": [{"values": v} for v in vectors]})
        return httpx2.Response(200, json={"texts": body["texts"], "embeddings": {"float": vectors}})

    async with client_for(respond, headers=headers) as client:
        embeddings = encoder(client, model=model, dimensions=dimensions, max_rows=2)
        async with embeddings.bridge(scope="a", max_queue_time=5) as bridge:
            first, second, docs = await asyncio.gather(
                bridge.aembed_query("same"),
                bridge.aembed_query("other"),
                bridge.aembed_documents(["same", "other"]),
            )
            assert first == vector(1, dimensions)
            assert second == vector(2, dimensions)
            assert docs == [vector(-1, dimensions), vector(-2, dimensions)]
            assert type(first[0]) is float
            assert await bridge.aembed_documents([]) == []
            with pytest.raises(ValueError):
                await bridge.aembed_documents("same")
        assert not client.is_closed
        with pytest.raises(RuntimeError, match="closed"):
            await bridge.aembed_query("closed")
    assert sorted(calls) == [False, True]


@pytest.mark.asyncio
async def test_document_stream_honors_utf8_budget_and_input_snapshot_and_direct_call_skips_queue():
    texts = ["é", "é", "a", "bc", "d", "e", "f", "g", "h"]
    expected = texts.copy()
    direct = ["one", "a"]
    calls = []

    async def respond(request):
        payload = json.loads(request.content)
        rows = payload["texts"]
        calls.append((payload["input_type"], rows))
        if payload["input_type"] == "search_query":
            direct.clear()
        else:
            texts.clear()
        vectors = [vector(ord(text[0])) for text in rows]
        return httpx2.Response(200, json={"texts": rows, "embeddings": {"float": vectors}})

    async with client_for(respond) as client:
        embeddings = encoder(client, max_rows=3, max_input_bytes=3, max_total_bytes=4)
        async with embeddings.bridge(scope="a", max_queue_time=10) as bridge:
            docs = await bridge.aembed_documents(texts)
        assert [row[0] for row in docs] == [ord(text[0]) for text in expected]
        assert [s for role, batch in calls if role == "search_document" for s in batch] == expected
        assert all(len(batch) <= 3 and sum(len(s.encode()) for s in batch) <= 4 for _, batch in calls)
        assert await embeddings.embed_queries(direct) == [vector(ord("o")), vector(ord("a"))]
        assert calls[-1] == ("search_query", ["one", "a"])


@pytest.mark.parametrize(
    "kwargs",
    [
        {"model": "gemini-embedding-2/invalid"},
        {"model": None},
        {"dimensions": True},
        {"dimensions": 768},
        {"max_rows": False},
        {"max_rows": 0},
        {"max_rows": 97},
        {"max_input_bytes": True},
        {"max_total_bytes": -1},
    ],
)
def test_invalid_configuration(kwargs):
    with pytest.raises(ValueError):
        encoder(None, **kwargs)


@pytest.mark.asyncio
async def test_no_provider_work_for_invalid_role_scope_or_input():
    client = AsyncMock()
    embeddings = encoder(client, max_input_bytes=4, max_total_bytes=3, max_rows=2)
    with pytest.raises(ValueError):
        embeddings.batcher(scope=" ")
    with pytest.raises(ValueError):
        embeddings.batcher(scope="a", max_queue_time=float("nan"))
    async with embeddings.batcher(scope="a") as grouped:
        for row in (
            TextInput("other", "query", "x"),
            TextInput("a", "typo", "x"),
            TextInput("a", "document", "   "),
            TextInput("a", "query", "éé"),
            TextInput("a", "query", "\ud800"),
            TextInput("a", "document", None),
        ):
            with pytest.raises(ValueError):
                await grouped.process(row)
        assert grouped.group_count == grouped.pending_items == 0
    for texts in ([], ("a",), ["a", "b", "c"], ["é", "é"], ["\ud800"], [" "], [False]):
        with pytest.raises(ValueError):
            await embeddings.embed_documents(texts)
    client.post.assert_not_called()


@pytest.mark.parametrize(
    "content",
    [
        b"null",
        b'{"error": {}}',
        b'{"embeddings": {"float": [[1]]}}',
        b'{"embeddings": {"float": [[1], [1]]}}',
        b'{"embeddings": {"float": []}, "embeddings": {}}',
        b'{"embeddings": {"float": []}, "meta": NaN}',
        b'{"embeddings": {"float": [',
        b'{"embeddings": []}',
        json.dumps({"embeddings": {"float": [vector(1), vector(False)]}}).encode(),
        json.dumps({"embeddings": {"float": [vector(1), vector(2)]}, "texts": ["b", "a"]}).encode(),
        json.dumps({"embeddings": {"float": [vector(1), vector(2)]}}).replace("[2,", "[1e400,").encode(),
    ],
)
@pytest.mark.asyncio
async def test_malformed_response_fails_every_caller_before_returning_any_vector(content):
    async def respond(request):
        return httpx2.Response(200, content=content)

    async with client_for(respond) as client:
        async with encoder(client, max_rows=2).bridge(scope="a", max_queue_time=5) as bridge:
            outcomes = await asyncio.gather(
                bridge.aembed_query("a"), bridge.aembed_query("b"), return_exceptions=True
            )
    assert all(isinstance(outcome, ValueError) for outcome in outcomes)


@pytest.mark.parametrize("outputs", [None, [{}], [None], [{"values": [1.0]}], [{"values": vector("x", 768)}]])
@pytest.mark.asyncio
async def test_invalid_gemini_output(outputs):
    async def respond(request):
        return httpx2.Response(200, json={"embeddings": outputs})

    async with client_for(respond) as client:
        with pytest.raises(ValueError):
            await encoder(client, model="gemini-embedding-2", dimensions=768).embed_queries(["x"])


@pytest.mark.asyncio
async def test_provider_error_is_not_retried_or_logged_with_payload(caplog):
    calls = []

    async def respond(request):
        calls.append(request)
        return httpx2.Response(429, json={"error": "private provider message"})

    async with client_for(respond) as client:
        async with encoder(client, max_rows=1).bridge(scope="a") as bridge:
            with pytest.raises(httpx2.HTTPStatusError):
                await bridge.aembed_query("private query")
    assert len(calls) == 1
    assert "private" not in caplog.text
    records = [record for record in caplog.records if record.name == AsyncBatcher.logger.name]
    assert records and all(not record.exc_info for record in records)


@pytest.mark.asyncio
async def test_cancelled_lookup_keeps_capacity_until_real_work_finishes():
    started = asyncio.Event()
    release = asyncio.Event()
    calls = []

    async def respond(request):
        body = json.loads(request.content)
        calls.append(body["texts"])
        started.set()
        await asyncio.wait_for(release.wait(), timeout=5)
        return httpx2.Response(200, json={"embeddings": {"float": [vector(1)]}})

    async with client_for(respond) as client:
        async with encoder(client, max_rows=1).batcher(scope="a") as grouped, asyncio.TaskGroup() as tasks:
            first = tasks.create_task(grouped.process(TextInput("a", "query", "one")))
            try:
                await asyncio.wait_for(started.wait(), timeout=5)
                first.cancel()
                with pytest.raises(asyncio.CancelledError):
                    await first
                for role, text in (("query", "two"), ("query", "three"), ("document", "four")):
                    tasks.create_task(grouped.process(TextInput("a", role, text)))
                await wait_until(lambda: grouped.pending_items == 4 and len(calls) == 2)
                with pytest.raises(QueueFullException):
                    await grouped.process(TextInput("a", "document", "five"))
            finally:
                release.set()
        assert grouped.pending_items == 0
        assert sorted(calls) == [["four"], ["one"], ["three"], ["two"]]
        assert not client.is_closed


@pytest.mark.asyncio
async def test_concurrent_document_lists_leave_capacity_for_queries():
    release = asyncio.Event()
    started = asyncio.Event()

    async def respond(request):
        body = json.loads(request.content)
        if body["input_type"] == "search_document":
            started.set()
            await asyncio.wait_for(release.wait(), timeout=5)
        vectors = [vector(1)] * len(body["texts"])
        return httpx2.Response(200, json={"embeddings": {"float": vectors}})

    async with client_for(respond) as client, encoder(client, max_rows=2).bridge(scope="a") as bridge:
        async with asyncio.TaskGroup() as tasks:
            lists = [tasks.create_task(bridge.aembed_documents(["x"] * 20)) for _ in range(3)]
            try:
                await asyncio.wait_for(started.wait(), timeout=5)
                await wait_until(lambda: bridge._batcher.pending_items == 4)
                assert await asyncio.wait_for(bridge.aembed_query("live"), timeout=5) == vector(1)
            finally:
                release.set()
        assert [len(task.result()) for task in lists] == [20] * 3


@pytest.mark.asyncio
async def test_demo(capsys):
    await demo()
    assert capsys.readouterr().out.count("mock kept two queries separate") == 2
