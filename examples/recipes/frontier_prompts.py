"""Coalesce only paid cache preparation. Each question gets its own request and answer."""

from __future__ import annotations

import asyncio
import inspect
import json
import math
from contextlib import AsyncExitStack, asynccontextmanager
from contextvars import Context
from dataclasses import dataclass, field
from time import monotonic
from typing import TYPE_CHECKING, Literal

import httpx2
from async_batcher import AsyncBatcher, CoalescingBatcher, QueueFullException
from examples.recipes.support import unique_json_fields

if TYPE_CHECKING:
    from collections.abc import Callable


@dataclass(frozen=True)
class Prompt:
    scope: str = field(repr=False)
    prefix: str = field(repr=False)
    question: str = field(repr=False)


@dataclass(frozen=True)
class Answer:
    text: str = field(repr=False)
    preparation: str
    seconds: float


class OutputLimitError(ValueError):
    """The provider reported an output limit before completing the answer."""


@dataclass(frozen=True)
class Tokens:
    ordinary: int
    read: int
    written: int
    output: int


@dataclass(frozen=True)
class Call:
    prewarm: bool
    seconds: float
    success: bool
    tokens: Tokens | None


def _reject_constant(_):
    raise ValueError("Invalid JSON number")


def _usage(body, openai: bool) -> Tokens | None:
    # Missing or inconsistent billing data means unknown, even on an otherwise useful response.
    try:
        usage = body["usage"]
        if openai:
            details = usage["input_tokens_details"]
            read, written = details["cached_tokens"], details["cache_write_tokens"]
        else:
            read, written = usage["cache_read_input_tokens"], usage["cache_creation_input_tokens"]
        inputs, output = usage["input_tokens"], usage["output_tokens"]
    except (KeyError, TypeError):
        return None
    if any(type(n) is not int or n < 0 for n in (read, written, inputs, output)):
        return None
    ordinary = inputs - read - written if openai else inputs
    return Tokens(ordinary, read, written, output) if ordinary >= 0 else None


def _text(body: dict, openai: bool, prewarm: bool) -> str:
    """Reject incomplete, refused or malformed answers instead of returning partial text."""
    if not prewarm:
        match openai, body:
            case True, {"status": "incomplete", "incomplete_details": {"reason": "max_output_tokens"}}:
                raise OutputLimitError(
                    "OpenAI reported max_output_tokens and left the answer incomplete. "
                    "Check the output budget and remaining context."
                )
            case False, {"role": "assistant", "stop_reason": "max_tokens"}:
                raise OutputLimitError(
                    "Claude reached max_tokens with an incomplete answer. "
                    "Check max_output_tokens for thinking and answer text together."
                )
    try:
        if openai:
            if body["status"] != "completed":
                raise ValueError
            if prewarm:
                if body["output"] != []:
                    raise ValueError
                return ""
            blocks = []
            for item in body["output"]:
                if item["type"] == "reasoning":
                    continue
                if item["type"] != "message" or item["role"] != "assistant":
                    raise ValueError
                blocks.extend(item["content"])
        else:
            if body["role"] != "assistant":
                raise ValueError
            if prewarm:
                if body["stop_reason"] != "max_tokens" or body["content"] != []:
                    raise ValueError
                return ""
            if body["stop_reason"] != "end_turn":
                raise ValueError
            blocks = [b for b in body["content"] if b["type"] not in ("thinking", "redacted_thinking")]
        if all(b["type"] == ("output_text" if openai else "text") for b in blocks):
            text = "".join(b["text"] for b in blocks)
            if text.strip():
                return text
    except (KeyError, TypeError, ValueError):
        pass
    raise ValueError("Expected a complete text answer or an empty prewarm response")


async def _drain(stack: AsyncExitStack) -> None:
    # Keep the borrowed transport alive even if cancellation arrives *during* shutdown.
    closing = asyncio.create_task(stack.aclose())
    cancelled = False
    while not closing.done():
        try:
            await asyncio.shield(closing)
        except asyncio.CancelledError:
            cancelled = True
    closing.result()
    if cancelled:
        raise asyncio.CancelledError


@asynccontextmanager
async def prompt_session(
    http: httpx2.AsyncClient,
    *,
    provider: Literal["openai", "anthropic"],
    model: str,
    api_key: str,
    scope: str,
    observe: Callable[[Call], None],
    max_output_tokens: int | None = None,
    timeout: float = 30,
):
    """Borrow a dedicated HTTP client. Use an opaque, authorized scope and an explicit-cache capable model."""
    if type(provider) is not str or provider not in ("openai", "anthropic"):
        raise ValueError("Unknown provider")
    if any(type(x) is not str or not x.strip() for x in (model, api_key, scope)):
        raise ValueError("Provide a model, API key and opaque scope")
    if max_output_tokens is None:
        if provider == "anthropic":
            raise ValueError("Set max_output_tokens for Claude thinking and answer text together")
        max_output_tokens = 512
    minimum = 16 if provider == "openai" else 1
    if type(max_output_tokens) is not int or max_output_tokens < minimum:
        raise ValueError(f"max_output_tokens must be an integer of at least {minimum}")
    if type(timeout) not in (int, float) or not 0 < timeout < math.inf:
        raise ValueError("timeout must be positive and finite")
    if not callable(observe) or inspect.iscoroutinefunction(observe):
        raise TypeError("Provide a synchronous metrics sink")
    openai = provider == "openai"

    async def send(prefix: str, question: str | None) -> str:
        prewarm = question is None
        if openai:
            url = "https://api.openai.com/v1/responses"
            headers = {"Authorization": f"Bearer {api_key}"}
            block = {"type": "input_text", "text": prefix, "prompt_cache_breakpoint": {"mode": "explicit"}}
            body = {
                "model": model,
                "store": False,
                "prompt_cache_key": scope,
                "prompt_cache_options": {"mode": "explicit", "prewarm": prewarm},
                "input": [{"role": "developer", "content": [block]}],
            }
            if not prewarm:
                body["input"].append({"role": "user", "content": question})
                body["max_output_tokens"] = max_output_tokens
        else:
            url = "https://api.anthropic.com/v1/messages"
            headers = {"x-api-key": api_key, "anthropic-version": "2026-10-21"}
            body = {
                "model": model,
                "max_tokens": 0 if prewarm else max_output_tokens,
                "system": [{"type": "text", "text": prefix, "cache_control": {"type": "ephemeral"}}],
                "messages": [{"role": "user", "content": "warmup" if prewarm else question}],
            }
        start, tokens, success = monotonic(), None, False
        try:
            async with asyncio.timeout(timeout):
                response = await http.post(url, headers=headers, json=body, auth=None, follow_redirects=False)
                if response.status_code != 200:
                    if prewarm:
                        return "failed"
                    raise RuntimeError(f"Provider returned HTTP {response.status_code}")
                try:
                    data = response.json(
                        object_pairs_hook=unique_json_fields, parse_constant=_reject_constant
                    )
                except (ValueError, RecursionError):
                    raise ValueError("Invalid or ambiguous provider JSON") from None
                tokens = _usage(data, openai)
                text = _text(data, openai, prewarm)
                success = True
                return "completed" if prewarm else text
        except (httpx2.HTTPError, OSError, ValueError):
            # Includes the HTTP attempt's TimeoutError. Caller cancellation still propagates.
            if prewarm:
                return "failed"
            raise
        finally:
            observe(Call(prewarm, monotonic() - start, success, tokens))

    async def prepare(prefixes):
        (prefix,) = prefixes
        return [await send(prefix, None)]

    async def generate(prompts):
        (prompt,) = prompts
        return [await send(prompt.prefix, prompt.question)]

    # Separate capacity keeps optional preparation from using every generation slot.
    options = {
        "max_batch_size": 1,
        "max_queue_time": 0,
        "processor_context": Context(),
        "log_exceptions": False,
    }
    warm = AsyncBatcher.from_callable(prepare, concurrency=2, max_queue_size=4, **options)
    shared = CoalescingBatcher(warm, key=lambda prefix: prefix, max_keys=4, max_waiters=16)
    answers = AsyncBatcher.from_callable(
        generate, concurrency=4, max_queue_size=16, discard_cancelled=True, **options
    )
    closed = False

    async def ask(prompt: Prompt, *, prewarm_wait: float = 0) -> Answer:
        start = monotonic()
        if closed:
            raise RuntimeError("Prompt session closed")
        if type(prompt) is not Prompt or type(prompt.scope) is not str or prompt.scope != scope:
            raise ValueError("Unexpected prompt scope")
        if any(type(x) is not str or not x.strip() for x in (prompt.prefix, prompt.question)):
            raise ValueError("Provide a prefix and a question")
        if type(prewarm_wait) not in (int, float) or not 0 <= prewarm_wait < math.inf:
            raise ValueError("prewarm_wait must be finite and nonnegative")
        state = "off"
        if prewarm_wait:
            wait = asyncio.timeout(prewarm_wait)
            try:
                async with wait:
                    state = await shared.process(prompt.prefix)
            except QueueFullException:
                state = "busy"
            except TimeoutError:
                if not wait.expired():
                    raise
                state = "expired"
        if closed:
            raise RuntimeError("Prompt session closed")
        async with asyncio.timeout(timeout):
            result = await answers.process(prompt)
        return Answer(result, state, monotonic() - start)

    stack = AsyncExitStack()
    try:
        for resource in (warm, shared, answers):
            await stack.enter_async_context(resource)
        yield ask
    finally:
        closed = True
        await _drain(stack)


async def demo() -> None:
    """Only synthetic Claude Messages traffic, through an in-memory transport."""
    calls = []

    async def respond(request):
        body = json.loads(request.content)
        prewarm = body["max_tokens"] == 0
        text = body["messages"][0]["content"]
        return httpx2.Response(
            200,
            json={
                "role": "assistant",
                "stop_reason": "max_tokens" if prewarm else "end_turn",
                "content": [] if prewarm else [{"type": "text", "text": f"answer {text}"}],
                "usage": {
                    "input_tokens": 3,
                    "output_tokens": 0 if prewarm else 2,
                    "cache_read_input_tokens": 0 if prewarm else 4096,
                    "cache_creation_input_tokens": 4096 if prewarm else 0,
                },
            },
        )

    async with httpx2.AsyncClient(transport=httpx2.MockTransport(respond), trust_env=False) as http:
        async with prompt_session(
            http,
            provider="anthropic",
            model="demo",
            api_key="offline",
            scope="demo",
            max_output_tokens=2048,
            observe=calls.append,
        ) as ask:
            replies = await asyncio.gather(
                *(ask(Prompt("demo", "common", str(i)), prewarm_wait=5) for i in range(3))
            )
    if [r.text for r in replies] != ["answer 0", "answer 1", "answer 2"]:
        raise AssertionError("Mismatched answers")
    print(f"Mock only. {sum(c.prewarm for c in calls)} prewarm, {len(replies)} independent answers.")
    for call in calls:
        print(call)


if __name__ == "__main__":
    asyncio.run(demo())
