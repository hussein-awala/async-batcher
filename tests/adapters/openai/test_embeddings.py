from __future__ import annotations

import asyncio
import json
from contextlib import asynccontextmanager
from contextvars import ContextVar
from types import SimpleNamespace
from unittest.mock import AsyncMock

import pytest
from async_batcher import AsyncBatcher, Capacity, QueueFullException
from tests.core_helpers import wait_until

httpx2 = pytest.importorskip("httpx2")
openai = pytest.importorskip("openai")

from async_batcher.openai import EmbeddingInput, OpenAIEmbeddings  # noqa: E402
from examples.recipes import openai_embeddings  # noqa: E402


@asynccontextmanager
async def sdk_client(respond):
    http = httpx2.AsyncClient(transport=httpx2.MockTransport(respond), trust_env=False)
    async with openai.AsyncOpenAI(
        api_key="offline", base_url="https://example.invalid/v1", http_client=http, max_retries=0
    ) as client:
        yield client


def embedder(client, *, model="text-embedding-3-small", dimensions=2, **limits):
    return OpenAIEmbeddings(client=client, model=model, dimensions=dimensions, **limits)


def response(body, data):
    total = sum(map(len, body["input"]))
    return httpx2.Response(
        200,
        json={
            "object": "list",
            "model": body["model"],
            "data": data,
            "usage": {"prompt_tokens": total, "total_tokens": total},
        },
    )


@pytest.mark.asyncio
async def test_sdk_splits_by_tokens_and_count_and_routes_reversed_rows_across_overlapping_calls():
    calls = []
    completed = []
    release_first = asyncio.Event()
    request_context = ContextVar("request_context", default=None)
    request_context.set("private")
    direct_inputs = [(90,), (91,)]

    async def respond(request):
        assert request.method == "POST"
        assert request.url.path == "/v1/embeddings"
        body = json.loads(request.content)
        inputs = body["input"]
        assert body == {
            "input": inputs,
            "model": "text-embedding-3-small",
            "dimensions": 2,
            "encoding_format": "float",
        }
        calls.append(inputs)
        first = inputs[0][0]
        if first == 90:
            direct_inputs.clear()  # The response must still be checked against the sent request.
        else:
            assert request_context.get() is None
            if first == 10:
                await asyncio.wait_for(release_first.wait(), timeout=5)
            if first == 30:
                release_first.set()
        completed.append(first)
        data = [
            {"object": "embedding", "index": i, "embedding": [tokens[0], len(tokens)]}
            for i, tokens in enumerate(inputs)
        ]
        return response(body, data[::-1])

    async with sdk_client(respond) as client:
        embeddings = embedder(client, max_rows=3, max_input_tokens=5, max_total_tokens=5)
        inputs = [(10, 11), (20, 21), (30, 31), (40,), (50,), (60, 61, 62, 63, 64)]
        async with embeddings.batcher(scope="catalog", max_queue_time=5) as batcher:
            results = await asyncio.gather(
                *(batcher.process(EmbeddingInput("catalog", tokens)) for tokens in inputs)
            )
        assert results == [(float(ids[0]), float(len(ids))) for ids in inputs]
        assert all(type(value) is float for vector in results for value in vector)
        assert completed.index(30) < completed.index(10)
        # A second queue would be redundant inside an existing bulk processor.
        assert await embeddings.embed_many(direct_inputs) == [(90.0, 1.0), (91.0, 1.0)]
    assert sorted(calls) == [
        [[10, 11], [20, 21]],
        [[30, 31], [40], [50]],
        [[60, 61, 62, 63, 64]],
        [[90], [91]],
    ]


@pytest.mark.asyncio
async def test_duplicate_sdk_index_fails_every_caller_in_the_dispatch():
    async def respond(request):
        row = {"object": "embedding", "index": 0, "embedding": [1.0, 2.0]}
        return response(json.loads(request.content), [row, row])

    async with sdk_client(respond) as client:
        async with embedder(client, max_rows=2).batcher(scope="a", max_queue_time=5) as batcher:
            results = await asyncio.gather(
                batcher.process(EmbeddingInput("a", (0,))),
                batcher.process(EmbeddingInput("a", (1,))),
                return_exceptions=True,
            )
    assert all(isinstance(error, ValueError) and "index" in str(error) for error in results)


@pytest.mark.asyncio
async def test_sdk_error_propagates_without_adapter_retry_or_exception_details_in_batcher_logs(caplog):
    attempts = 0

    async def respond(request):
        nonlocal attempts
        attempts += 1
        return httpx2.Response(429, json={"error": {"message": "sensitive provider details"}})

    async with sdk_client(respond) as client:
        async with embedder(client, max_rows=1).batcher(scope="a") as batcher:
            with pytest.raises(openai.RateLimitError, match="sensitive provider details"):
                await batcher.process(EmbeddingInput("a", (0,)))
    assert attempts == 1
    records = [record for record in caplog.records if record.name == AsyncBatcher.logger.name]
    assert records
    assert all(
        not record.exc_info and "sensitive provider details" not in record.getMessage() for record in records
    )


@pytest.mark.parametrize(
    "options",
    [
        {"model": " "},
        {"dimensions": True},
        {"dimensions": 0},
        {"max_rows": -1},
        {"max_rows": 2_049},
        {"max_input_tokens": 0},
        {"max_input_tokens": 8_193},
        {"max_total_tokens": True},
        {"max_total_tokens": 300_001},
    ],
)
def test_invalid_configuration(options):
    with pytest.raises(ValueError):
        embedder(None, **options)


@pytest.mark.asyncio
async def test_rejects_bad_rows_scopes_and_oversized_requests_before_sending():
    client = AsyncMock()
    embeddings = embedder(client, max_rows=2, max_input_tokens=4, max_total_tokens=3)
    with pytest.raises(ValueError, match="scope"):
        embeddings.batcher(scope=" ")
    async with embeddings.batcher(scope="a") as batcher:
        with pytest.raises(ValueError, match="scope"):
            await batcher.process(EmbeddingInput("b", (1,)))
        for bad in [(), [1], (True,), (-1,), (1.0,), ("1",), (1,) * 4, (1,) * 5]:
            with pytest.raises(ValueError):
                await batcher.process(EmbeddingInput("a", bad))
            with pytest.raises(ValueError):
                await embeddings.embed_many([bad])
        assert batcher.stats().accepted == 0
    for inputs in [[], [(0,)] * 3, [(1, 2), (3, 4)]]:
        with pytest.raises(ValueError):
            await embeddings.embed_many(inputs)
    with pytest.raises(ValueError, match="per-input"):
        await embedder(client, max_input_tokens=1).embed_many([(0, 1)])
    client.embeddings.create.assert_not_called()


def test_sync_client_rejected_before_it_can_submit_a_request():
    transport = httpx2.MockTransport(lambda request: pytest.fail("unexpected request"))
    http = httpx2.Client(transport=transport, trust_env=False)
    with openai.OpenAI(api_key="offline", base_url="https://example.invalid/v1", http_client=http) as client:
        with pytest.raises(TypeError, match="AsyncOpenAI"):
            embedder(client)


@pytest.mark.asyncio
async def test_consuming_the_sdk_payload_cannot_hide_a_missing_response():
    async def create(*, input, **options):
        input.clear()
        return SimpleNamespace(data=[])

    client = SimpleNamespace(embeddings=SimpleNamespace(create=create))
    with pytest.raises(ValueError, match="one embedding per input"):
        await embedder(client).embed_many([(1,)])


def row(index, values=None):
    return SimpleNamespace(index=index, embedding=[1, 2] if values is None else values)


@pytest.mark.parametrize(
    "data",
    [
        None,
        [row(0)],
        [row(0), row(1), row(2)],
        [row(0), None],
        *[[row(0), row(index)] for index in (-1, 2, 1.0, True, "1")],
        *[
            [row(0), row(1, values)]
            for values in ([1], [1, True], [1, "2"], [1, float("nan")], [1, float("inf")], [1, 10**400])
        ],
    ],
)
@pytest.mark.asyncio
async def test_rejects_malformed_decoded_rows(data):
    # Work at the decoded boundary for values the SDK or JSON encoder may coerce.
    client = AsyncMock()
    client.embeddings.create.return_value = SimpleNamespace(data=data)
    with pytest.raises(ValueError):
        await embedder(client).embed_many([(1,), (2,)])


@pytest.mark.asyncio
async def test_full_queue_cancellation_and_drain():
    calls = []
    release = asyncio.Event()

    async def create(*, input, **options):
        calls.append(input)
        await asyncio.wait_for(release.wait(), timeout=5)
        return SimpleNamespace(data=[row(0, [input[0][0], 1])])

    client = SimpleNamespace(embeddings=SimpleNamespace(create=create))
    async with embedder(client, max_rows=1).batcher(scope="a") as batcher, asyncio.TaskGroup() as tasks:

        def submit(token):
            return tasks.create_task(batcher.process(EmbeddingInput("a", (token,))))

        try:
            active, other = submit(1), submit(2)
            await wait_until(lambda: len(calls) == 2)
            queued, kept = submit(3), submit(4)
            await wait_until(lambda: batcher.stats().queued_items == 2)
            with pytest.raises(QueueFullException):
                await batcher.process(EmbeddingInput("a", (5,)))
            with pytest.raises(TimeoutError):
                await batcher.process(EmbeddingInput("a", (6,)), wait_for_space=True, enqueue_timeout=0)
            for caller in (queued, active):
                caller.cancel()
                with pytest.raises(asyncio.CancelledError):
                    await caller
            assert batcher.stats().in_flight_items == 2
        finally:
            release.set()
        assert await other == (2.0, 1.0)
        assert await kept == (4.0, 1.0)
    assert sorted(calls) == [[[1]], [[2]], [[4]]]
    assert batcher.stats().active_batches == 0


@pytest.mark.asyncio
async def test_batchers_share_provider_capacity():
    active = peak = 0

    async def create(*, input, **options):
        nonlocal active, peak
        active += 1
        peak = max(peak, active)
        await asyncio.sleep(0)
        active -= 1
        return SimpleNamespace(data=[row(0, [input[0][0], 1])])

    embeddings = embedder(SimpleNamespace(embeddings=SimpleNamespace(create=create)), max_rows=1)
    capacity = Capacity(max_concurrent=1, units_per_minute=10_000_000)
    async with (
        embeddings.batcher(scope="a", capacity=capacity.share()) as first,
        embeddings.batcher(scope="b", capacity=capacity.share()) as second,
    ):
        results = await asyncio.gather(
            *(
                batcher.process(EmbeddingInput(s, (i,)))
                for i in (1, 2)
                for s, batcher in (("a", first), ("b", second))
            )
        )
    assert results == [(1.0, 1.0), (1.0, 1.0), (2.0, 1.0), (2.0, 1.0)]
    assert peak == 1
    assert capacity.active == capacity.waiting == 0


@pytest.mark.asyncio
async def test_offline_demo(capsys):
    assert openai_embeddings.EmbeddingInput is EmbeddingInput
    assert openai_embeddings.OpenAIEmbeddings is OpenAIEmbeddings
    await openai_embeddings.demo()
    assert "All synthetic vectors matched" in capsys.readouterr().out
