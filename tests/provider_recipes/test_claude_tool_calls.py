from __future__ import annotations

import asyncio
import json

import pytest
import pytest_asyncio

httpx2 = pytest.importorskip("httpx2")
anthropic = pytest.importorskip("anthropic")

from examples.recipes.claude_tool_calls import (  # noqa: E402
    ORDER_TOOL,
    Lookup,
    ToolInputError,
    converse,
    demo,
    lookup_groups,
    lookup_tool,
    run_tool_calls,
)


def call(number, name="get_order", **arguments):
    return {"type": "tool_use", "id": f"toolu_{number}", "name": name, "input": arguments}


def reply(*content, stop_reason="tool_use"):
    return {
        "id": "msg_1",
        "type": "message",
        "role": "assistant",
        "model": "test-model",
        "content": list(content),
        "stop_reason": stop_reason,
        "stop_sequence": None,
        "usage": {"input_tokens": 1, "output_tokens": 1},
    }


class API:
    def __init__(self):
        self.replies = []
        self.requests = []

    def handle(self, request):
        self.requests.append(json.loads(request.content))
        return httpx2.Response(200, json=self.replies.pop(0))


@pytest_asyncio.fixture
async def setup():
    api = API()
    http = httpx2.AsyncClient(transport=httpx2.MockTransport(api.handle), trust_env=False)
    async with anthropic.AsyncAnthropic(
        api_key="offline", base_url="https://example.invalid", http_client=http
    ) as client:
        yield api, client


def message(*content, stop_reason="tool_use"):
    return anthropic.types.Message.model_validate(reply(*content, stop_reason=stop_reason))


@pytest.mark.asyncio
async def test_parallel_calls_share_one_read_and_return_in_order_in_one_message(setup):
    api, client = setup
    reads = []

    async def fetch_many(tenant, keys):
        reads.append((tenant, keys))
        return {"a": "first", "b": "second"}

    thinking = {"type": "thinking", "thinking": "", "signature": "opaque"}
    api.replies = [
        reply(thinking, call(1, id="b"), call(2, id="missing"), call(3, id="a"), call(4, id="b")),
        reply({"type": "text", "text": "done"}, stop_reason="end_turn"),
    ]
    async with lookup_groups(fetch_many, max_queue_time=0.05) as lookups:
        tools = {"get_order": lookup_tool(lookups, "t1")}
        answer = await converse(client, "q", model="test-model", definitions=[ORDER_TOOL], tools=tools)
    assert answer == "done"
    assert reads == [("t1", ["b", "missing", "a"])]
    question, assistant, results = api.requests[1]["messages"]
    assert question == {"role": "user", "content": "q"}
    assert assistant["content"][0] == thinking
    assert [block["type"] for block in assistant["content"]] == ["thinking"] + ["tool_use"] * 4
    assert results["role"] == "user"
    assert [(r["tool_use_id"], r["content"], r["is_error"]) for r in results["content"]] == [
        ("toolu_1", "second", False),
        ("toolu_2", "No such record", True),
        ("toolu_3", "first", False),
        ("toolu_4", "second", False),
    ]


@pytest.mark.asyncio
async def test_tenants_never_share_a_read_and_come_from_the_session():
    reads = []

    async def fetch_many(tenant, keys):
        reads.append((tenant, keys))
        return dict.fromkeys(keys, tenant)

    async with lookup_groups(fetch_many, max_queue_time=0.05) as lookups:
        one, two = lookup_tool(lookups, "t1"), lookup_tool(lookups, "t2")
        assert await asyncio.gather(one({"id": "a"}), two({"id": "a"})) == ["t1", "t2"]
        with pytest.raises(ToolInputError):
            await one({"id": "a", "tenant": "t2"})
    assert sorted(reads) == [("t1", ["a"]), ("t2", ["a"])]
    with pytest.raises(ValueError):
        lookup_tool(lookups, " ")


@pytest.mark.asyncio
async def test_failures_stay_with_their_call_and_hide_backend_details():
    async def broken(arguments):
        raise RuntimeError("postgres://secret")

    async def works(arguments):
        return "ok"

    result = await run_tool_calls(
        message(call(1, "broken"), call(2, "works"), call(3, "unknown")), {"broken": broken, "works": works}
    )
    assert [(r["content"], r["is_error"]) for r in result["content"]] == [
        ("The tool failed. Its result is unavailable.", True),
        ("ok", False),
        ("Unknown tool or malformed arguments", True),
    ]


@pytest.mark.asyncio
@pytest.mark.parametrize("stop_reason", ["max_tokens", "refusal", "schema_enforcement_failed"])
async def test_calls_in_an_unfinished_reply_never_run(setup, stop_reason):
    api, client = setup

    async def forbidden(arguments):
        pytest.fail("Ran a tool from an unfinished reply")

    api.replies = [reply(call(1), stop_reason=stop_reason)]
    with pytest.raises(RuntimeError, match=stop_reason):
        await converse(client, "q", model="m", definitions=[ORDER_TOOL], tools={"get_order": forbidden})
    with pytest.raises(ValueError):
        await run_tool_calls(message(call(1), stop_reason=stop_reason), {"get_order": forbidden})


@pytest.mark.asyncio
async def test_turn_limit_and_cancellation_reach_running_calls(setup):
    api, client = setup
    started = asyncio.Event()
    cancelled = []

    async def waits(arguments):
        started.set()
        try:
            await asyncio.Event().wait()
        except asyncio.CancelledError:
            cancelled.append(True)
            raise

    task = asyncio.create_task(run_tool_calls(message(call(1)), {"get_order": waits}))
    await started.wait()
    task.cancel()
    with pytest.raises(asyncio.CancelledError):
        await task
    assert cancelled == [True]

    async def works(arguments):
        return "ok"

    api.replies = [reply(call(1)), reply(call(2))]
    with pytest.raises(RuntimeError, match="limit"):
        await converse(
            client, "q", model="m", definitions=[ORDER_TOOL], tools={"get_order": works}, max_turns=2
        )
    with pytest.raises(ValueError):
        await converse(client, "q", model="m", definitions=[], tools={}, max_turns=0)


@pytest.mark.asyncio
async def test_failed_read_reaches_every_waiting_call_only():
    async def fetch_many(tenant, keys):
        if tenant == "down":
            raise RuntimeError("offline")
        return dict.fromkeys(keys, "ok")

    async with lookup_groups(fetch_many) as lookups:
        rows = [Lookup("down", "a"), Lookup("down", "b"), Lookup("up", "a")]
        results = await asyncio.gather(*(lookups.process(row) for row in rows), return_exceptions=True)
    assert [type(result) for result in results] == [RuntimeError, RuntimeError, str]


@pytest.mark.asyncio
async def test_accepted_reads_still_run_after_their_caller_leaves():
    started, release = asyncio.Event(), asyncio.Event()
    reads = []

    async def fetch_many(tenant, keys):
        reads.extend(keys)
        started.set()
        await release.wait()
        return dict.fromkeys(keys, "value")

    async with asyncio.timeout(5), lookup_groups(fetch_many, max_keys=1) as lookups:
        active = [asyncio.create_task(lookups.process(Lookup("t", key))) for key in "ab"]
        queued = asyncio.create_task(lookups.process(Lookup("t", "c")))
        try:
            await started.wait()
            queued.cancel()
            with pytest.raises(asyncio.CancelledError):
                await queued
        finally:
            release.set()
        assert await asyncio.gather(*active) == ["value", "value"]
    assert sorted(reads) == ["a", "b", "c"]


@pytest.mark.asyncio
async def test_demo(capsys):
    await demo()
    output = capsys.readouterr().out
    assert output.count("Backend read") == 1
    assert "Mock answer: delivered, returned, No such record" in output
