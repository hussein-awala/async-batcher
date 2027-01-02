"""Run Claude's parallel tool calls together and batch the lookups behind them."""

from __future__ import annotations

import asyncio
import json
from contextvars import Context
from dataclasses import dataclass, field
from typing import TYPE_CHECKING

from async_batcher import AsyncBatcher, GroupedBatcher

if TYPE_CHECKING:
    from collections.abc import Awaitable, Callable, Mapping

    from anthropic import AsyncAnthropic
    from anthropic.types import Message, MessageParam, ToolParam, ToolResultBlockParam

    Handler = Callable[[dict[str, object]], Awaitable[str]]
    FetchMany = Callable[[str, list[str]], Awaitable[Mapping[str, str]]]


class ToolInputError(ValueError):
    """A problem Claude can act on. Its message is sent to the model, so keep it free of private data."""


@dataclass(frozen=True, slots=True)
class Lookup:
    tenant: str
    key: str = field(repr=False)


def lookup_groups(
    fetch_many: FetchMany, *, max_keys: int = 64, max_tenants: int = 32, max_queue_time: float = 0.005
) -> GroupedBatcher[str, Lookup, str]:
    """Combine reads from every conversation of one tenant. Never mix tenants in a backend call."""

    def make(tenant: str) -> AsyncBatcher[Lookup, str]:
        async def fetch(rows: list[Lookup]) -> list[str | ToolInputError]:
            keys = list(dict.fromkeys(row.key for row in rows))  # Ask once for a repeated key.
            found = await fetch_many(tenant, keys)
            return [found[row.key] if row.key in found else ToolInputError("No such record") for row in rows]

        return AsyncBatcher.from_callable(
            fetch,
            max_batch_size=max_keys,
            max_queue_size=4 * max_keys,
            max_queue_time=max_queue_time,
            concurrency=2,
            processor_context=Context(),
            log_exceptions=False,
            discard_cancelled=True,
        )

    return GroupedBatcher(
        make,
        group_key=lambda row: row.tenant,
        max_groups=max_tenants,
        max_pending_items=8 * max_keys,
        log_exceptions=False,
    )


def lookup_tool(batcher: GroupedBatcher[str, Lookup, str], tenant: str) -> Handler:
    """Bind the tenant from the authenticated session. Claude only ever supplies the key."""
    if type(tenant) is not str or not tenant.strip():
        raise ValueError("An authorized tenant is required")

    async def handle(arguments: dict[str, object]) -> str:
        key = arguments.get("id")
        if arguments.keys() != {"id"} or type(key) is not str or not 1 <= len(key) <= 128:
            raise ToolInputError("Provide one id of 1 to 128 characters")
        return await batcher.process(Lookup(tenant, key))

    return handle


async def run_tool_calls(message: Message, tools: Mapping[str, Handler]) -> MessageParam:
    """Start every call at once and answer all of them in one user message, in request order."""
    if message.stop_reason != "tool_use":
        raise ValueError("Only run tools when Claude stopped to use them")

    async def run(name: str, arguments: object) -> tuple[str, bool]:
        try:
            if name not in tools or not isinstance(arguments, dict):
                raise ToolInputError("Unknown tool or malformed arguments")
            return await tools[name](arguments), False
        except ToolInputError as error:
            return str(error), True
        except Exception:
            # One failed call must not discard its siblings. Backend details stay out of the prompt.
            return "The tool failed. Its result is unavailable.", True

    calls = [block for block in message.content if block.type == "tool_use"]
    outcomes = await asyncio.gather(*(run(call.name, call.input) for call in calls))
    results: list[ToolResultBlockParam] = [
        {"type": "tool_result", "tool_use_id": call.id, "content": text, "is_error": failed}
        for call, (text, failed) in zip(calls, outcomes, strict=True)
    ]
    return {"role": "user", "content": results}


async def converse(
    client: AsyncAnthropic,
    question: str,
    *,
    model: str,
    definitions: list[ToolParam],
    tools: Mapping[str, Handler],
    max_turns: int = 8,
    max_tokens: int = 16_000,
) -> str:
    """A bounded, non-streaming tool loop for one conversation. The application owns the client."""
    if type(max_turns) is not int or max_turns < 1:
        raise ValueError("max_turns must be a positive integer")
    messages: list[MessageParam] = [{"role": "user", "content": question}]
    for _ in range(max_turns):
        reply = await client.messages.create(
            model=model, max_tokens=max_tokens, tools=definitions, messages=messages
        )
        if reply.stop_reason == "end_turn":
            return "".join(block.text for block in reply.content if block.type == "text")
        if reply.stop_reason != "tool_use":
            # A refusal, truncation or schema failure can carry tool calls that must not run.
            raise RuntimeError(f"Claude stopped early: {reply.stop_reason}")
        # Return the complete content, including thinking blocks, exactly as received.
        messages.append({"role": "assistant", "content": reply.content})
        messages.append(await run_tool_calls(reply, tools))
    raise RuntimeError("Tool turn limit reached")


ORDER_TOOL: ToolParam = {
    "name": "get_order",
    "description": "Read one order by its id. Call it once per order, in parallel when you need several.",
    "strict": True,
    "input_schema": {
        "type": "object",
        "properties": {"id": {"type": "string"}},
        "required": ["id"],
        "additionalProperties": False,
    },
}


async def demo() -> None:
    """Two conversations with three mock tool calls each share one backend read."""
    import anthropic
    import httpx2

    def respond(request: httpx2.Request) -> httpx2.Response:
        messages = json.loads(request.content)["messages"]
        if len(messages) == 1:
            ids = messages[0]["content"].split()
            content = [
                {"type": "tool_use", "id": f"toolu_{i}", "name": "get_order", "input": {"id": key}}
                for i, key in enumerate(ids)
            ]
        else:
            content = [{"type": "text", "text": ", ".join(r["content"] for r in messages[-1]["content"])}]
        body = {
            "id": "msg_demo",
            "type": "message",
            "role": "assistant",
            "model": "mock",
            "content": content,
            "stop_reason": "tool_use" if len(messages) == 1 else "end_turn",
            "stop_sequence": None,
            "usage": {"input_tokens": 1, "output_tokens": 1},
        }
        return httpx2.Response(200, json=body)

    orders = {"a1": "shipped", "a2": "packing", "a3": "delivered", "a4": "returned"}

    async def fetch_many(tenant: str, keys: list[str]) -> dict[str, str]:
        print(f"Backend read for {tenant}: {keys}")
        return {key: orders[key] for key in keys if key in orders}

    http = httpx2.AsyncClient(transport=httpx2.MockTransport(respond), trust_env=False)
    async with (
        anthropic.AsyncAnthropic(
            api_key="offline", base_url="https://example.invalid", http_client=http
        ) as client,
        lookup_groups(fetch_many, max_queue_time=0.05) as lookups,
    ):
        tools = {"get_order": lookup_tool(lookups, "shop-1")}
        answers = await asyncio.gather(
            *(
                converse(client, ids, model="mock", definitions=[ORDER_TOOL], tools=tools)
                for ids in ("a1 a2 a3", "a3 a4 missing")
            )
        )
    for answer in answers:
        print("Mock answer:", answer)


if __name__ == "__main__":
    asyncio.run(demo())
