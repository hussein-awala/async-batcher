from __future__ import annotations

import asyncio
import json
from contextvars import ContextVar

import pytest
from async_batcher import QueueFullException
from tests.core_helpers import wait_until

httpx2 = pytest.importorskip("httpx2")
from examples.recipes.frontier_prompts import Prompt, Tokens, demo, prompt_session  # noqa: E402

pytestmark = pytest.mark.asyncio


def client(handler):
    # The recipe must never send credentials to the client's base URL or follow a redirect.
    return httpx2.AsyncClient(
        transport=httpx2.MockTransport(handler),
        trust_env=False,
        follow_redirects=True,
        base_url="https://invalid.example/",
    )


def session(http, calls, **options):
    defaults = {"provider": "anthropic", "scope": "a", "api_key": "fake-secret", "model": "chosen"}
    return prompt_session(http, observe=calls.append, **(defaults | options))


def claude(text=None):
    return {
        "role": "assistant",
        "stop_reason": "max_tokens" if text is None else "end_turn",
        "content": [] if text is None else [{"type": "thinking"}, {"type": "text", "text": text}],
        "usage": {
            "input_tokens": 4,
            "output_tokens": 0 if text is None else 3,
            "cache_creation_input_tokens": 100 if text is None else 0,
            "cache_read_input_tokens": 0 if text is None else 100,
        },
    }


async def test_exact_prewarm_only_for_authorized_prefix_and_independent_answers(caplog):
    sent, calls = [], []
    context = ContextVar("caller", default=None)
    context.set("sensitive")

    async def handle(request):
        assert context.get() is None
        assert str(request.url) == "https://api.anthropic.com/v1/messages"
        assert request.headers["x-api-key"] == "fake-secret" and "authorization" not in request.headers
        assert request.headers["anthropic-version"] == "2026-10-21"
        data = json.loads(request.content)
        prefix = data["system"][0]["text"]
        text = data["messages"][0]["content"]
        prewarm = data["max_tokens"] == 0
        assert data == {
            "system": [{"type": "text", "text": prefix, "cache_control": {"type": "ephemeral"}}],
            "model": "chosen",
            "max_tokens": 0 if prewarm else 128,
            "messages": [{"role": "user", "content": "warmup" if prewarm else text}],
        }
        sent.append((prefix, text))
        return httpx2.Response(200, json=claude(None if prewarm else f"sensitive {len(sent)}"))

    prompt = Prompt("a", "sensitive", "sensitive question")
    async with client(handle) as http:
        async with session(http, calls, max_output_tokens=128) as ask:
            with pytest.raises(ValueError, match="scope"):
                await ask(Prompt("b", prompt.prefix, prompt.question), prewarm_wait=5)
            assert not sent
            first, second, third = await asyncio.gather(
                ask(prompt, prewarm_wait=5),
                ask(prompt, prewarm_wait=5),
                ask(Prompt("a", "sensitive ", "other"), prewarm_wait=5),
            )
            assert first.text != second.text
            assert all(a.seconds >= 0 and a.preparation == "completed" for a in (first, second, third))
            assert sorted(sent) == sorted(
                [
                    ("sensitive", "warmup"),
                    ("sensitive ", "warmup"),
                    ("sensitive ", "other"),
                    ("sensitive", prompt.question),
                    ("sensitive", prompt.question),
                ]
            )
            await ask(prompt, prewarm_wait=5)  # No persistent cache in the application.
        assert not http.is_closed
        with pytest.raises(RuntimeError, match="closed"):
            await ask(prompt)
    assert len(calls) == 7
    assert [c.tokens for c in calls if c.prewarm] == [Tokens(4, 0, 100, 0)] * 3
    assert all(c.success and c.seconds >= 0 for c in calls)
    assert "sensitive" not in repr((prompt, first, calls)) + caplog.text


async def test_responses_prepares_developer_block_only_and_counts_writes_once():
    calls, sent = [], []

    async def handle(request):
        assert str(request.url) == "https://api.openai.com/v1/responses"
        assert request.headers["authorization"] == "Bearer fake-secret" and "x-api-key" not in request.headers
        body = json.loads(request.content)
        sent.append(body)
        prewarm = body["prompt_cache_options"]["prewarm"]
        block = {"type": "input_text", "text": "rules", "prompt_cache_breakpoint": {"mode": "explicit"}}
        assert body["input"][0] == {"role": "developer", "content": [block]}
        assert body["prompt_cache_options"] == {"mode": "explicit", "prewarm": prewarm}
        assert body["prompt_cache_key"] == "a" and body["store"] is False
        output = []
        if prewarm:
            assert len(body["input"]) == 1 and "max_output_tokens" not in body
        else:
            assert body["max_output_tokens"] == 4096 and len(body["input"]) == 2
            question = body["input"][1]["content"]
            output = [
                {"type": "reasoning"},
                {
                    "type": "message",
                    "role": "assistant",
                    "content": [{"type": "output_text", "text": question}],
                },
            ]
        return httpx2.Response(
            200,
            json={
                "status": "completed",
                "output": output,
                "usage": {
                    "input_tokens": 1024 if prewarm else 1032,
                    "output_tokens": 0 if prewarm else 2,
                    "input_tokens_details": {
                        "cache_write_tokens": 1024 if prewarm else 0,
                        "cached_tokens": 0 if prewarm else 1024,
                    },
                },
            },
        )

    async with client(handle) as http, session(http, calls, provider="openai") as ask:
        replies = await asyncio.gather(*(ask(Prompt("a", "rules", q), prewarm_wait=5) for q in ["x", "y"]))
    assert [r.text for r in replies] == ["x", "y"]
    assert len(sent) == 3
    assert [c.tokens for c in calls] == [Tokens(0, 0, 1024, 0)] + [Tokens(8, 1024, 0, 2)] * 2


async def test_wait_expiry_bypasses_and_abandoned_prewarm_drains_even_during_cancelled_close():
    calls = []
    started, release, closing = asyncio.Event(), asyncio.Event(), asyncio.Event()

    async def handle(request):
        if not json.loads(request.content)["max_tokens"]:
            started.set()
            await asyncio.wait_for(release.wait(), 5)
            assert not http.is_closed
            return httpx2.Response(200, json=claude())
        return httpx2.Response(200, json=claude("independent"))

    async def owner():
        async with session(http, calls) as ask:
            prompt = Prompt("a", "prefix", "question")
            detached = asyncio.create_task(ask(prompt, prewarm_wait=5))
            await asyncio.wait_for(started.wait(), 2)
            detached.cancel()
            with pytest.raises(asyncio.CancelledError):
                await detached
            assert (await ask(prompt, prewarm_wait=1e-6)).preparation == "expired"
            assert (await ask(prompt)).preparation == "off"
            closing.set()

    async with client(handle) as http:
        task = asyncio.create_task(owner())
        try:
            await asyncio.wait_for(closing.wait(), 2)
            task.cancel()
            await asyncio.sleep(0)
            assert not task.done()
        finally:
            release.set()
        with pytest.raises(asyncio.CancelledError):
            await asyncio.wait_for(task, 2)
        assert [c.prewarm for c in calls] == [False, False, True]


async def test_full_warm_key_capacity_bypasses_and_generations_are_bounded():
    release = asyncio.Event()
    calls, warm, direct = [], [], []

    async def handle(request):
        body = json.loads(request.content)
        question = body["messages"][0]["content"]
        if not body["max_tokens"]:
            warm.append(question)
            await asyncio.wait_for(release.wait(), 5)
            return httpx2.Response(200, json=claude())
        if question != "overflow":
            direct.append(question)
            await asyncio.wait_for(release.wait(), 5)
        return httpx2.Response(200, json=claude(question))

    async with client(handle) as http, session(http, calls) as ask, asyncio.TaskGroup() as group:
        try:
            for i in range(4):
                group.create_task(ask(Prompt("a", str(i), "queued"), prewarm_wait=5))
            await wait_until(lambda: len(warm) == 2)
            assert (await ask(Prompt("a", "fifth", "overflow"), prewarm_wait=5)).preparation == "busy"
            attempts = [asyncio.create_task(ask(Prompt("a", "prefix", str(i)))) for i in range(24)]
            await wait_until(lambda: len(direct) == 4 and any(task.done() for task in attempts))
            for task in attempts:
                if not task.done():
                    task.cancel()
            results = await asyncio.gather(*attempts, return_exceptions=True)
            assert any(isinstance(result, QueueFullException) for result in results)
        finally:
            release.set()
    assert len(warm) == 4 and len(direct) == 8
    assert len(calls) == 13  # Includes four dispatched generations whose callers cancelled.


@pytest.mark.parametrize("code", [307, 400, 429, 503])
async def test_failed_preparation_never_blocks_questions_or_logs_prompts(code, caplog):
    calls, requests = [], []

    async def handle(request):
        requests.append(json.loads(request.content))
        if not requests[-1]["max_tokens"]:
            return httpx2.Response(code, json={"error": "private"})
        return httpx2.Response(200, json=claude("ok"))

    async with client(handle) as http, session(http, calls) as ask:
        prompt = Prompt("a", "private", "private")
        answers = await asyncio.gather(*(ask(prompt, prewarm_wait=5) for _ in range(3)))
    assert [(a.text, a.preparation) for a in answers] == [("ok", "failed")] * 3
    assert sorted(body["max_tokens"] for body in requests) == [0, 4096, 4096, 4096]
    assert [c.success for c in calls if c.prewarm] == [False]
    assert "private" not in caplog.text


@pytest.mark.parametrize("code", [307, 400, 429, 503])
async def test_generation_error_reaches_caller_without_retry_redirect_or_prompt_log(code, caplog):
    calls, requests = [], []

    async def handle(request):
        requests.append(request)
        return httpx2.Response(
            code, headers={"location": "https://wrong.example/"}, json={"error": "private"}
        )

    async with client(handle) as http, session(http, calls) as ask:
        prompt = Prompt("a", "private", "private")
        with pytest.raises(RuntimeError, match=str(code)):
            await ask(prompt)
    assert len(requests) == len(calls) == 1 and not calls[0].success and calls[0].tokens is None
    assert "private" not in caplog.text and "fake-secret" not in caplog.text


@pytest.mark.parametrize(
    "provider, body",
    [
        ("anthropic", claude("x") | {"stop_reason": "max_tokens"}),
        ("anthropic", claude("x") | {"content": [{"type": "tool_use"}]}),
        ("openai", {"status": "incomplete", "output": []}),
        (
            "openai",
            {
                "status": "completed",
                "output": [{"type": "message", "role": "assistant", "content": [{"type": "refusal"}]}],
            },
        ),
        ("openai", None),
    ],
)
async def test_incomplete_or_refused_generation_fails_but_known_usage_is_recorded(provider, body):
    calls = []

    async def handle(request):
        return httpx2.Response(200, json=body or {})

    async with client(handle) as http, session(http, calls, provider=provider) as ask:
        with pytest.raises(ValueError, match="complete"):
            await ask(Prompt("a", "rules", "question"))
    assert not calls[0].success
    assert calls[0].tokens == (Tokens(4, 100, 0, 3) if provider == "anthropic" else None)


@pytest.mark.parametrize(
    "provider, body",
    [
        ("anthropic", claude("x") | {"stop_reason": "max_tokens"}),
        (
            "openai",
            {"status": "incomplete", "incomplete_details": {"reason": "max_output_tokens"}, "output": []},
        ),
    ],
)
async def test_truncated_answer_names_the_limit_to_raise(provider, body):
    async def handle(request):
        return httpx2.Response(200, json=body)

    async with client(handle) as http, session(http, [], provider=provider) as ask:
        with pytest.raises(ValueError, match="max_output_tokens"):
            await ask(Prompt("a", "rules", "question"))


async def test_transport_timeout_is_not_a_wait_expiry_and_missing_usage_is_unknown():
    calls = []

    async def handle(request):
        if not json.loads(request.content)["max_tokens"]:
            raise TimeoutError
        return httpx2.Response(200, json=claude("ok") | {"usage": {}})

    async with client(handle) as http, session(http, calls) as ask:
        prompt = Prompt("a", "rules", "question")
        answer = await ask(prompt, prewarm_wait=5)
        assert (answer.text, answer.preparation) == ("ok", "failed")
    assert [(c.success, c.tokens) for c in calls] == [(False, None), (True, None)]


@pytest.mark.parametrize("body", [b'{"status":"incomplete","status":"completed"}', b'{"value":NaN}'])
async def test_ambiguous_prewarm_response_is_never_reported_as_completed(body):
    calls = []

    async def handle(request):
        return httpx2.Response(200, content=body)

    async with client(handle) as http, session(http, calls, provider="openai") as ask:
        # The mock also answers the question with ambiguous JSON, so the caller sees that error.
        with pytest.raises(ValueError, match="JSON"):
            await ask(Prompt("a", "rules", "question"), prewarm_wait=5)
    assert [(c.prewarm, c.success) for c in calls] == [(True, False), (False, False)]


async def test_validation_precedes_dispatch():
    calls = []

    async with client(None) as http:
        for bad in [
            {"model": " "},
            {"scope": ""},
            {"api_key": ""},
            {"provider": "https://wrong.example"},
            {"timeout": float("inf")},
            {"max_output_tokens": False},
            {"provider": "openai", "max_output_tokens": 15},
        ]:
            with pytest.raises(ValueError):
                async with session(http, calls, **bad):
                    pytest.fail("invalid options accepted")
        async with session(http, calls, provider="openai", max_output_tokens=16) as ask:
            for wait in [-1, True, float("nan")]:
                with pytest.raises(ValueError):
                    await ask(Prompt("a", "p", "q"), prewarm_wait=wait)
            with pytest.raises(ValueError):
                await ask(Prompt("a", "", "question"))
    assert not calls


async def test_keyless_demo(capsys):
    await demo()
    assert "1 prewarm, 3 independent answers" in capsys.readouterr().out
