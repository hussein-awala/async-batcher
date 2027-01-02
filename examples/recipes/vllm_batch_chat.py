"""Short, independent conversations on vLLM's batch chat endpoint. The demo uses a mock transport."""

from __future__ import annotations

import asyncio
import json
from contextvars import Context
from dataclasses import dataclass, field

import httpx2
from async_batcher import AsyncBatcher
from examples.recipes.support import unique_json_fields


@dataclass(frozen=True, slots=True)
class ChatPrompt:
    scope: str = field(repr=False)
    text: str = field(repr=False)


class IncompleteAnswer(RuntimeError):
    """The model reached a length limit or returned no usable text for this conversation."""


def _reject_constant(value: str) -> None:
    raise ValueError("Nonstandard JSON number")


def _answers(response: httpx2.Response, count: int, model: str) -> list[str | IncompleteAnswer]:
    try:
        body = response.json(object_pairs_hook=unique_json_fields, parse_constant=_reject_constant)
    except (ValueError, RecursionError):
        raise ValueError("Invalid or ambiguous vLLM JSON response") from None
    if not isinstance(body, dict) or body.get("model") != model or body.get("error") is not None:
        raise ValueError("Unexpected vLLM response or model")
    choices = body.get("choices")
    if not isinstance(choices, list) or len(choices) != count:
        raise ValueError("Expected one choice per conversation")

    answers: dict[int, str | IncompleteAnswer] = {}
    for choice in choices:
        index = choice.get("index") if isinstance(choice, dict) else None
        if type(index) is not int or not 0 <= index < count or index in answers:
            raise ValueError("Invalid or repeated conversation index")
        message = choice.get("message")
        if (
            not isinstance(message, dict)
            or message.get("role") != "assistant"
            or message.get("tool_calls") not in (None, [])
            or message.get("function_call") is not None
            or message.get("refusal") is not None
        ):
            raise ValueError("Expected a text-only assistant message")
        reason = choice.get("finish_reason")
        if reason == "length":
            answers[index] = IncompleteAnswer("vLLM reached a length limit")
            continue
        if reason != "stop":
            raise ValueError("Unexpected vLLM finish reason")
        if "content" not in message:
            raise ValueError("Missing assistant content")
        content = message["content"]
        if content is not None and not isinstance(content, str):
            raise ValueError("Expected assistant text")
        if content is None or not content.strip():
            answers[index] = IncompleteAnswer("vLLM returned no usable assistant text")
            continue
        content.encode("utf-8")  # Reject lone surrogates from JSON escapes.
        answers[index] = content
    return [answers[i] for i in range(count)]


def chat_batcher(
    *,
    client: httpx2.AsyncClient,
    model: str,
    scope: str,
    system: str,
    max_batch_size: int = 8,
    max_batch_bytes: int = 16_384,
    max_completion_tokens: int = 32,
    max_queue_time: float = 0.002,
) -> AsyncBatcher[ChatPrompt, str]:
    """Borrow one client for one authorized scope, model and text classification policy."""
    url = client.base_url
    if (
        not url.is_absolute_url
        or url.scheme not in ("http", "https")
        or url.path != "/"
        or url.userinfo
        or url.query
        or url.fragment
    ):
        raise ValueError("Configure the HTTP client base_url with the server origin only")
    if not all(type(s) is str and s.strip() for s in (model, scope, system)):
        raise ValueError("Provide a model, scope and system instruction")
    for value in (max_batch_size, max_batch_bytes, max_completion_tokens):
        if type(value) is not int or value < 1:
            raise ValueError("Chat limits must be positive integers")
    model.encode("utf-8")
    system_bytes = len(system.encode("utf-8"))
    if system_bytes >= max_batch_bytes:
        raise ValueError("The system instruction leaves no room for a prompt")

    def cost(prompt: ChatPrompt) -> int:
        if type(prompt) is not ChatPrompt or type(prompt.scope) is not str or prompt.scope != scope:
            raise ValueError("Unexpected chat scope")
        if type(prompt.text) is not str or not prompt.text.strip():
            raise ValueError("Provide nonempty user text")
        return system_bytes + len(prompt.text.encode("utf-8"))

    async def send(prompts: list[ChatPrompt]) -> list[str | IncompleteAnswer]:
        conversations = [
            [{"role": "system", "content": system}, {"role": "user", "content": p.text}] for p in prompts
        ]
        response = await client.post(
            "/v1/chat/completions/batch",
            json={
                "model": model,
                "messages": conversations,
                "n": 1,
                "temperature": 0.0,
                "max_completion_tokens": max_completion_tokens,
            },
            follow_redirects=False,
        )
        response.raise_for_status()
        return _answers(response, len(prompts), model)

    return AsyncBatcher.from_callable(
        send,
        max_batch_size=max_batch_size,
        item_cost=cost,
        max_batch_cost=max_batch_bytes,
        max_queue_size=2 * max_batch_size,
        max_queue_time=max_queue_time,
        concurrency=1,
        discard_cancelled=True,
        processor_context=Context(),
        log_exceptions=False,
    )


async def demo() -> None:
    """Verify caller correlation with deliberately reversed synthetic choices."""
    labels = {"Where is my order?": "shipping", "I was charged twice": "billing"}

    async def respond(request: httpx2.Request) -> httpx2.Response:
        body = json.loads(request.content)
        choices = [
            {
                "index": i,
                "message": {"role": "assistant", "content": labels[turns[-1]["content"]]},
                "finish_reason": "stop",
            }
            for i, turns in enumerate(body["messages"])
        ]
        return httpx2.Response(200, json={"model": body["model"], "choices": choices[::-1]})

    async with (
        httpx2.AsyncClient(
            base_url="https://example.invalid", transport=httpx2.MockTransport(respond), trust_env=False
        ) as client,
        chat_batcher(
            client=client,
            model="demo",
            scope="shop",
            system="Label as shipping or billing.",
            max_batch_size=2,
        ) as batcher,
    ):
        answers = await asyncio.gather(*(batcher.process(ChatPrompt("shop", text)) for text in labels))
    if answers != list(labels.values()):
        raise AssertionError("A caller received the wrong label")
    print("Both conversations received the expected mock labels.")


if __name__ == "__main__":
    asyncio.run(demo())
