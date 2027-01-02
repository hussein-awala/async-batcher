"""Batch independent text moderation requests. The CLI uses an in-memory SDK transport."""

from __future__ import annotations

import asyncio
import json
from contextvars import Context
from dataclasses import dataclass, field

import httpx2
from async_batcher import AsyncBatcher
from examples.recipes.support import unique_json_fields
from openai import AsyncOpenAI

MODEL = "omni-moderation-2024-09-26"
CATEGORIES = frozenset(
    {
        "harassment",
        "harassment/threatening",
        "hate",
        "hate/threatening",
        "illicit",
        "illicit/violent",
        "self-harm",
        "self-harm/instructions",
        "self-harm/intent",
        "sexual",
        "sexual/minors",
        "violence",
        "violence/graphic",
    }
)


@dataclass(frozen=True, slots=True)
class ModerationInput:
    scope: str = field(repr=False)
    text: str = field(repr=False)


@dataclass(frozen=True, slots=True)
class ModerationResult:
    flagged: bool
    flagged_categories: tuple[str, ...] = field(repr=False)


def _reject_constant(value: str):
    raise ValueError("Invalid JSON number")


def _decisions(content: bytes, count: int) -> list[ModerationResult]:
    # Check the wire flags before a typed SDK decoder can normalize them or discard duplicate keys.
    try:
        body = json.loads(
            content.decode("utf-8"), object_pairs_hook=unique_json_fields, parse_constant=_reject_constant
        )
    except (ValueError, RecursionError):
        raise ValueError("Invalid moderation JSON") from None
    if (
        not isinstance(body, dict)
        or "error" in body
        or body.get("model") != MODEL
        or not isinstance(body.get("id"), str)
        or not body["id"].strip()
    ):
        raise ValueError("Invalid moderation response")
    rows = body.get("results")
    if not isinstance(rows, list) or len(rows) != count:
        raise ValueError("Expected one moderation result per input")

    # The endpoint has no per-text identifiers. Preserve positions and reject unexpected row formats.
    decisions = []
    for row in rows:
        if not isinstance(row, dict) or row.keys() - {
            "flagged",
            "categories",
            "category_scores",
            "category_applied_input_types",
        }:
            raise ValueError("Unexpected moderation result")
        flags = row.get("categories")
        if (
            not isinstance(flags, dict)
            or flags.keys() != CATEGORIES
            or any(type(value) is not bool for value in flags.values())
        ):
            raise ValueError("Invalid moderation category flags")
        positive = tuple(sorted(name for name, value in flags.items() if value))
        if row.get("flagged") is not bool(positive):
            raise ValueError("Missing or inconsistent moderation flag")
        decisions.append(ModerationResult(bool(positive), positive))
    return decisions


def moderation_batcher(
    client: AsyncOpenAI,
    *,
    scope: str,
    max_rows: int,
    max_input_bytes: int = 4_096,
    max_total_bytes: int = 16_384,
    max_queue_time: float = 0.005,
) -> AsyncBatcher[ModerationInput, ModerationResult]:
    """Borrow one client for one trusted scope. Multiple rows require positional results."""
    if type(scope) is not str or not scope.strip():
        raise ValueError("An explicit moderation scope is required")
    for limit in (max_rows, max_input_bytes, max_total_bytes):
        if type(limit) is not int or limit < 1:
            raise ValueError("Row and byte limits must be positive integers")

    def cost(row: ModerationInput) -> int:
        if type(row) is not ModerationInput or type(row.scope) is not str or row.scope != scope:
            raise ValueError("Unexpected moderation scope")
        if type(row.text) is not str or len(row.text) > max_input_bytes or not row.text.strip():
            raise ValueError("Expected nonblank text within the input limit")
        try:
            size = len(row.text.encode("utf-8"))
        except UnicodeEncodeError:
            raise ValueError("Expected UTF-8 text") from None
        if size > max_input_bytes:
            raise ValueError("Text exceeds the per-input byte limit")
        return size

    async def send(rows: list[ModerationInput]) -> list[ModerationResult]:
        response = await client.moderations.with_raw_response.create(
            model=MODEL, input=[row.text for row in rows]
        )
        if response.status_code != 200:
            raise ValueError("Unexpected moderation status")
        return _decisions(response.content, len(rows))

    return AsyncBatcher.from_callable(
        send,
        max_batch_size=max_rows,
        item_cost=cost,
        max_batch_cost=max_total_bytes,
        max_queue_time=max_queue_time,
        max_queue_size=2 * max_rows,
        concurrency=2,
        processor_context=Context(),
        discard_cancelled=True,
        log_exceptions=False,
    )


async def demo() -> None:
    """Use synthetic flags to demonstrate routing, without classifying real content."""
    sizes = []

    async def respond(request: httpx2.Request) -> httpx2.Response:
        texts = json.loads(request.content)["input"]
        sizes.append(len(texts))
        results = []
        for text in texts:
            flagged = text == "review"
            categories = {key: flagged and key == "harassment" for key in CATEGORIES}
            results.append({"flagged": flagged, "categories": categories})
        return httpx2.Response(200, json={"id": "offline", "model": MODEL, "results": results})

    http = httpx2.AsyncClient(transport=httpx2.MockTransport(respond), trust_env=False)
    async with AsyncOpenAI(
        api_key="offline", base_url="https://example.invalid/v1", http_client=http, max_retries=0
    ) as client:
        texts = ("first", "review", "last", "review")
        async with moderation_batcher(client, scope="demo", max_rows=2) as batcher:
            results = await asyncio.gather(*(batcher.process(ModerationInput("demo", t)) for t in texts))
    if [result.flagged for result in results] != [False, True, False, True]:
        raise AssertionError("Unexpected synthetic decisions")
    print(f"{len(texts)} callers, mock request sizes {sizes}. All synthetic flags matched.")


if __name__ == "__main__":
    asyncio.run(demo())
