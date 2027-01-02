from __future__ import annotations

import asyncio
import json
from contextvars import ContextVar

import pytest
from async_batcher import AsyncBatcher, QueueFullException
from tests.core_helpers import wait_until

httpx2 = pytest.importorskip("httpx2")

from examples.recipes.vllm_batch_chat import ChatPrompt, IncompleteAnswer, chat_batcher, demo  # noqa: E402


def client_for(respond, *, base_url="https://example.invalid"):
    return httpx2.AsyncClient(
        base_url=base_url, transport=httpx2.MockTransport(respond), trust_env=False, follow_redirects=True
    )


def make(client, *, scope="shop", system="S", model="tiny", **options):
    return chat_batcher(client=client, model=model, scope=scope, system=system, **options)


def choice(index, text="ok", reason="stop"):
    return {"index": index, "message": {"role": "assistant", "content": text}, "finish_reason": reason}


@pytest.mark.asyncio
async def test_nested_conversations_split_by_utf8_bytes_and_count_then_route_by_index():
    seen = []
    private = ContextVar("private", default=None)
    private.set("caller")

    async def respond(request):
        assert private.get() is None
        assert request.method == "POST"
        assert str(request.url) == "https://example.invalid/v1/chat/completions/batch"
        body = json.loads(request.content)
        texts = [turns[1]["content"] for turns in body["messages"]]
        assert body == {
            "model": "tiny",
            "messages": [
                [{"role": "system", "content": "S"}, {"role": "user", "content": text}] for text in texts
            ],
            "n": 1,
            "temperature": 0.0,
            "max_completion_tokens": 12,
        }
        seen.append(texts)
        answers = [choice(i, f"label-{text}") for i, text in enumerate(texts)]
        return httpx2.Response(200, json={"model": "tiny", "choices": answers[::-1]})

    async with client_for(respond) as client:
        async with make(
            client, max_batch_size=2, max_batch_bytes=6, max_completion_tokens=12, max_queue_time=5
        ) as batcher:
            texts = ["éé", "a", "b", "12345"]
            result = await asyncio.gather(*(batcher.process(ChatPrompt("shop", t)) for t in texts))
        assert not client.is_closed
    assert seen == [["éé"], ["a", "b"], ["12345"]]
    assert result == [f"label-{text}" for text in texts]


@pytest.mark.parametrize(
    "text, reason", [("partial", "length"), ("", "stop"), (" \t\n", "stop"), (None, "stop")]
)
@pytest.mark.asyncio
async def test_incomplete_answer_only_affects_the_corresponding_caller(text, reason):
    labels = [f"label-{i}" for i in range(8)]

    async def respond(request):
        assert len(json.loads(request.content)["messages"]) == 8
        choices = [choice(i, label) for i, label in enumerate(labels)]
        choices[3] = choice(3, text, reason)
        return httpx2.Response(200, json={"model": "tiny", "choices": choices[::-1]})

    async with client_for(respond) as client, make(client, max_queue_time=5) as batcher:
        results = await asyncio.gather(
            *(batcher.process(ChatPrompt("shop", f"prompt-{i}")) for i in range(8)),
            return_exceptions=True,
        )
    assert results[:3] == labels[:3]
    assert isinstance(results[3], IncompleteAnswer)
    assert "partial" not in str(results[3])
    assert results[4:] == labels[4:]


@pytest.mark.parametrize(
    "bad_choice",
    [
        None,
        *[choice(i) for i in (0, 2, -1, True, 1.0, "1")],
        choice(0, ""),
        choice(0, None),
        choice(1, ["text"]),
        choice(1, reason=None),
        choice(1, reason="tool_calls"),
        {"index": 1, "finish_reason": "stop"},
        {"index": 1, "message": {"role": "assistant"}, "finish_reason": "stop"},
        {"index": 1, "message": {"role": "user", "content": "bad"}, "finish_reason": "stop"},
        {
            "index": 1,
            "message": {"role": "assistant", "content": None, "tool_calls": [{}]},
            "finish_reason": "stop",
        },
    ],
)
@pytest.mark.asyncio
async def test_invalid_or_uncorrelated_choice_fails_whole_dispatch(bad_choice):
    async def respond(request):
        return httpx2.Response(200, json={"model": "tiny", "choices": [choice(0), bad_choice]})

    async with client_for(respond) as client, make(client, max_batch_size=2, max_queue_time=5) as batcher:
        results = await asyncio.gather(
            *(batcher.process(ChatPrompt("shop", text)) for text in ("a", "b")), return_exceptions=True
        )
    assert all(isinstance(error, ValueError) for error in results)


@pytest.mark.parametrize(
    "content",
    [
        b"invalid json",
        b'{"model":"other",' + json.dumps({"model": "tiny", "choices": [choice(0)]}).encode()[1:],
        json.dumps({"model": "tiny", "usage": float("nan"), "choices": [choice(0)]}).encode(),
        b'{"model":"tiny","choices":[]}',
        b'{"model":"tiny","choices":{}}',
        json.dumps({"model": "different", "choices": [choice(0)]}).encode(),
        json.dumps({"model": "tiny", "choices": [choice(0), choice(1)]}).encode(),
    ],
)
@pytest.mark.asyncio
async def test_invalid_envelope(content):
    async def respond(request):
        return httpx2.Response(200, content=content)

    async with client_for(respond) as client, make(client, max_batch_size=1) as batcher:
        with pytest.raises(ValueError):
            await batcher.process(ChatPrompt("shop", "a"))


@pytest.mark.asyncio
async def test_invalid_options_and_bad_prompts_rejected_before_io():
    async def unexpected(request):
        raise AssertionError("Unexpected provider call")

    async with client_for(unexpected, base_url="https://example.invalid/v1") as client:
        with pytest.raises(ValueError, match="origin"):
            make(client)
    async with client_for(unexpected) as client:
        for option in (
            {"scope": " "},
            {"system": ""},
            {"model": None},
            {"max_batch_size": -1},
            {"max_batch_bytes": 1},
            {"max_completion_tokens": True},
        ):
            with pytest.raises(ValueError):
                make(client, **option)
        async with make(client, max_batch_bytes=4) as batcher:
            for row in (ChatPrompt("other", "x"), ChatPrompt("shop", "  "), ChatPrompt("shop", "éé")):
                with pytest.raises(ValueError):
                    await batcher.process(row)
            assert batcher.stats().accepted == 0


@pytest.mark.parametrize("status", [307, 429, 503])
@pytest.mark.asyncio
async def test_http_failure_never_follows_redirects_or_retries(status, caplog):
    sent = []

    async def respond(request):
        sent.append(request)
        return httpx2.Response(status, headers={"Location": "https://other.invalid"}, text="private-reply")

    prompt = ChatPrompt("shop", "private-text")
    async with client_for(respond) as client, make(client, max_batch_size=1) as batcher:
        with pytest.raises(httpx2.HTTPStatusError):
            await batcher.process(prompt)
    assert len(sent) == 1
    assert "private-text" not in repr(prompt)
    assert "private-text" not in caplog.text and "private-reply" not in caplog.text
    records = [r for r in caplog.records if r.name == AsyncBatcher.logger.name]
    assert records and all(not r.exc_info for r in records)


@pytest.mark.asyncio
async def test_queued_cancellation_skips_work_and_in_flight_cancellation_does_not_cancel_peers():
    release = asyncio.Event()
    calls = []

    async def respond(request):
        texts = [turns[1]["content"] for turns in json.loads(request.content)["messages"]]
        calls.append(texts)
        await asyncio.wait_for(release.wait(), timeout=5)
        choices = [choice(i, text) for i, text in enumerate(texts)]
        return httpx2.Response(200, json={"model": "tiny", "choices": choices})

    async with (
        client_for(respond) as client,
        make(client, max_batch_size=2, max_queue_time=30) as batcher,
        asyncio.TaskGroup() as tasks,
    ):

        def submit(text):
            return tasks.create_task(batcher.process(ChatPrompt("shop", text)))

        try:
            active, other = submit("a"), submit("b")
            await wait_until(lambda: len(calls) == 1)
            queued, *kept = [submit(text) for text in ("c", "d", "e", "f")]
            await wait_until(lambda: batcher.stats().queued_items == 4)
            with pytest.raises(QueueFullException):
                await batcher.process(ChatPrompt("shop", "g"))
            for task in (active, queued):
                task.cancel()
                with pytest.raises(asyncio.CancelledError):
                    await task
            assert batcher.stats().in_flight_items == 2
        finally:
            release.set()
        await batcher.flush(timeout=5)
        assert await other == "b"
        assert await asyncio.gather(*kept) == ["d", "e", "f"]
    assert calls == [["a", "b"], ["d", "e"], ["f"]]
    assert batcher.stats().active_batches == 0


@pytest.mark.asyncio
async def test_offline_demo(capsys):
    await demo()
    assert "expected mock labels" in capsys.readouterr().out
