from __future__ import annotations

import asyncio
import json
from contextlib import asynccontextmanager
from contextvars import ContextVar

import pytest
from async_batcher import AsyncBatcher, QueueFullException
from tests.core_helpers import wait_until

httpx2 = pytest.importorskip("httpx2")
openai = pytest.importorskip("openai")

from examples.recipes.openai_moderation import (  # noqa: E402
    ModerationInput,
    ModerationResult,
    demo,
    moderation_batcher,
)
from openai.types.moderation import Categories  # noqa: E402

MODEL = "omni-moderation-2024-09-26"


@asynccontextmanager
async def sdk_client(respond):
    http = httpx2.AsyncClient(transport=httpx2.MockTransport(respond), trust_env=False)
    async with openai.AsyncOpenAI(
        api_key="offline", base_url="https://example.invalid/v1", http_client=http, max_retries=0
    ) as client:
        yield client


def result(*positive):
    names = [field.alias or key for key, field in Categories.model_fields.items()]
    return {
        "flagged": bool(positive),
        "categories": {name: name in positive for name in names},
        "category_scores": {name: float(name in positive) for name in names},
        "category_applied_input_types": {name: ["text"] for name in names},
    }


def body(*rows):
    return {"id": "test", "model": MODEL, "results": list(rows)}


@pytest.mark.asyncio
async def test_sdk_text_arrays_split_by_utf8_bytes_and_count_with_out_of_order_dispatch_completion():
    private = ContextVar("private", default=None)
    private.set("caller state")
    release_first = asyncio.Event()
    completed = []
    texts = ("é", "ab", "cd", "e", "f", "ghijk")

    async def respond(request):
        assert private.get() is None
        assert request.method == "POST"
        assert request.url.path == "/v1/moderations"
        payload = json.loads(request.content)
        inputs = payload["input"]
        assert payload == {"model": MODEL, "input": inputs}
        if inputs[0] == "é":
            await asyncio.wait_for(release_first.wait(), timeout=5)
        if inputs[0] == "cd":
            release_first.set()
        completed.append(inputs)
        rows = [result("violence", "hate") if value in ("ab", "cd") else result() for value in inputs]
        return httpx2.Response(200, json=body(*rows))

    async with sdk_client(respond) as client:
        async with moderation_batcher(
            client, scope="a", max_rows=3, max_input_bytes=5, max_total_bytes=5, max_queue_time=5
        ) as batcher:
            results = await asyncio.gather(*(batcher.process(ModerationInput("a", text)) for text in texts))
        assert not client.is_closed()
    assert sorted(completed) == sorted([["é", "ab"], ["cd", "e", "f"], ["ghijk"]])
    assert completed[0] == ["cd", "e", "f"]
    flagged = ModerationResult(True, ("hate", "violence"))
    clear = ModerationResult(False, ())
    assert results == [clear, flagged, flagged, clear, clear, clear]


@pytest.mark.parametrize(
    "options",
    [{"scope": " "}, {"max_rows": -1}, {"max_rows": True}, {"max_input_bytes": 0}, {"max_total_bytes": 1.5}],
)
def test_invalid_configuration(options):
    with pytest.raises(ValueError):
        moderation_batcher(None, **({"scope": "a", "max_rows": 2} | options))


@pytest.mark.asyncio
async def test_rejects_mixed_media_wrong_scope_and_invalid_text_before_admission():
    async def unexpected(request):
        pytest.fail("No network calls expected")

    async with sdk_client(unexpected) as client:
        async with moderation_batcher(
            client, scope="a", max_rows=2, max_input_bytes=5, max_total_bytes=4
        ) as batcher:
            for value in [
                " ",
                "",
                None,
                1,
                b"x",
                {"type": "text"},
                [{"type": "image_url"}],
                "\ud800",
                "aaabc",
                "longer",
                "ééé",
            ]:
                with pytest.raises(ValueError):
                    await batcher.process(ModerationInput("a", value))
            private = ModerationInput("wrong scope", "personal data")
            with pytest.raises(ValueError, match="scope"):
                await batcher.process(private)
            assert "personal data" not in repr(private)
            assert "wrong scope" not in repr(private)
            assert batcher.stats().accepted == 0


@pytest.mark.parametrize(
    "reply",
    [
        b"not-json",
        b'{"a":NaN}',
        b'{"results":[],"results":[]}',
        json.dumps(body(result(), result()))
        .replace('"flagged": false', '"flagged": true, "flagged": false')
        .encode(),
        body(result(), result()) | {"model": "unexpected"},
        body(result(), result()) | {"id": ""},
        body(result(), result()) | {"error": {}},
        body(result()),
        body(result(), result(), result()),
        body(result(), None),
        body(result(), {"flagged": False}),
        body(result(), result() | {"index": 0}),
        body(result(), result() | {"flagged": True}),
        body(result(), result("hate") | {"flagged": False}),
        *[body(result(), result() | {"flagged": bad}) for bad in [None, 0, "false"]],
        *[
            body(result(), result() | {"categories": result()["categories"] | {"hate": bad}})
            for bad in [None, 0, "false"]
        ],
    ],
)
@pytest.mark.asyncio
async def test_invalid_wire_response_fails_every_caller(reply):
    async def respond(request):
        raw = reply if isinstance(reply, bytes) else json.dumps(reply).encode()
        return httpx2.Response(200, content=raw, headers={"content-type": "application/json"})

    async with sdk_client(respond) as client:
        async with moderation_batcher(client, scope="a", max_rows=2, max_queue_time=5) as batcher:
            errors = await asyncio.gather(
                batcher.process(ModerationInput("a", "first")),
                batcher.process(ModerationInput("a", "second")),
                return_exceptions=True,
            )
    assert all(isinstance(error, ValueError) for error in errors)


@pytest.mark.asyncio
async def test_provider_error_is_not_a_clear_result_and_batcher_logs_no_details(caplog):
    calls = []

    async def respond(request):
        calls.append(request)
        return httpx2.Response(429, json={"error": {"message": "sensitive details"}})

    async with sdk_client(respond) as client:
        async with moderation_batcher(client, scope="a", max_rows=1) as batcher:
            with pytest.raises(openai.RateLimitError):
                await batcher.process(ModerationInput("a", "private text"))
    assert len(calls) == 1
    records = [record for record in caplog.records if record.name == AsyncBatcher.logger.name]
    assert records
    for record in records:
        assert not record.exc_info
        assert "sensitive details" not in record.getMessage()
        assert "private text" not in record.getMessage()


@pytest.mark.asyncio
async def test_cancelling_first_caller_after_dispatch_preserves_second_callers_position():
    started = asyncio.Event()
    release = asyncio.Event()

    async def respond(request):
        assert json.loads(request.content)["input"] == ["first", "second"]
        started.set()
        await asyncio.wait_for(release.wait(), timeout=5)
        return httpx2.Response(200, json=body(result(), result("hate")))

    async with sdk_client(respond) as client:
        async with moderation_batcher(client, scope="a", max_rows=2, max_queue_time=5) as batcher:
            async with asyncio.TaskGroup() as group:
                first = group.create_task(batcher.process(ModerationInput("a", "first")))
                second = group.create_task(batcher.process(ModerationInput("a", "second")))
                try:
                    await asyncio.wait_for(started.wait(), timeout=5)
                    first.cancel()
                    with pytest.raises(asyncio.CancelledError):
                        await first
                finally:
                    release.set()
                assert await second == ModerationResult(True, ("hate",))


@pytest.mark.asyncio
async def test_full_queue_cancellation_and_drain_with_borrowed_client():
    calls = []
    release = asyncio.Event()

    async def respond(request):
        calls.append(json.loads(request.content)["input"])
        await asyncio.wait_for(release.wait(), timeout=5)
        return httpx2.Response(200, json=body(result("hate")))

    async with sdk_client(respond) as client:
        async with moderation_batcher(client, scope="a", max_rows=1) as batcher, asyncio.TaskGroup() as group:

            def submit(text):
                return group.create_task(batcher.process(ModerationInput("a", text)))

            try:
                active, other = submit("1"), submit("2")
                await wait_until(lambda: len(calls) == 2)
                queued, kept = submit("3"), submit("4")
                await wait_until(lambda: batcher.stats().queued_items == 2)
                with pytest.raises(QueueFullException):
                    await batcher.process(ModerationInput("a", "5"))
                for task in (queued, active):
                    task.cancel()
                    with pytest.raises(asyncio.CancelledError):
                        await task
                assert batcher.stats().in_flight_items == 2
            finally:
                release.set()
            assert await other == await kept == ModerationResult(True, ("hate",))
        assert not client.is_closed()
        assert batcher.stats().active_batches == 0
    assert sorted(calls) == [["1"], ["2"], ["4"]]


@pytest.mark.asyncio
async def test_offline_demo(capsys):
    await demo()
    assert "All synthetic flags matched" in capsys.readouterr().out
