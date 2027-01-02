# Batch the lookups behind Claude's tool calls

Claude can ask for several tools in one reply, and a busy service runs many conversations at
once. Without batching, each call becomes its own database query or HTTP request. This
[recipe](../examples/recipes/claude_tool_calls.py) starts all calls of a reply together and lets
`AsyncBatcher` combine them, including calls from other conversations of the same tenant.
Every conversation still sends its own Messages requests. Prompts are never merged.

## Run without credentials

Use a [source checkout](installation.md#run-the-repository-recipes) containing this recipe. The
demo and [tests](../tests/provider_recipes/test_claude_tool_calls.py) run the real Anthropic SDK
against an in-memory transport with synthetic replies.

```bash
uv sync --locked --no-default-groups --group test --group ai-test --python 3.11
uv run --no-sync python -m examples.recipes.claude_tool_calls
uv run --no-sync python -m pytest tests/provider_recipes/test_claude_tool_calls.py -q
```

Two conversations make three calls each. The backend sees one read with five distinct keys:

```text
Backend read for shop-1: ['a1', 'a2', 'a3', 'a4', 'missing']
Mock answer: shipped, packing, delivered
Mock answer: delivered, returned, No such record
```

## Connect your backend

**Running this sends questions and tool results to Anthropic and incurs charges.** Supply a bulk
read that returns a mapping from key to text. Leave absent keys out of the mapping. Create the
client and the lookup groups once per worker, and keep both open until every conversation ends.
`run_server` is your application. It calls `answer` for each request with the authenticated tenant.

```python
import os

from anthropic import AsyncAnthropic

from examples.recipes.claude_tool_calls import ORDER_TOOL, converse, lookup_groups, lookup_tool


async def serve(fetch_many, run_server):
    async with AsyncAnthropic() as client, lookup_groups(fetch_many) as lookups:

        async def answer(tenant, question):
            return await converse(
                client,
                question,
                model=os.environ["CLAUDE_MODEL"],
                definitions=[ORDER_TOOL],
                tools={"get_order": lookup_tool(lookups, tenant)},
            )

        await run_server(answer)
```

## Keep these boundaries

- **The tenant comes from your session.** `lookup_tool` binds the authenticated tenant. A tool
  argument is model output, and a prompt injection can influence it, so it only supplies the key.
  Each tenant has its own group and its own backend call. Your bulk read must still enforce access.
- **Batch reads only.** A read that was already submitted still runs after its caller leaves, because
  [the group owns accepted work](grouped-batching.md#cancellation-and-shutdown). A tool that writes
  needs its own approval, idempotency and failure policy.
- **One call fails alone.** A missing key or invalid argument returns `is_error` for that call, and
  the others keep their results. Claude sees a fixed message for unexpected exceptions, so log the
  detail in your handler. A failed bulk read fails every call in that read.
- **All results go back in one user message**, in request order, as
  [Claude's parallel tool use](https://platform.claude.com/docs/en/agents-and-tools/tool-use/parallel-tool-use)
  requires. The assistant content is returned unchanged, including thinking blocks.
- **Only `tool_use` replies run tools.** A refused, truncated or schema-failed reply can contain
  tool calls. `converse` raises instead of running them. It also stops after `max_turns`.

`max_queue_time` adds up to 5 ms per read by default. It pays off when a bulk read costs about the
same as a single one. Measure with your own backend and concurrency.

## Use the SDK tool runner instead

In `anthropic` 2.25.0 the asynchronous tool runner awaits the tool calls of one reply one after
another. Calls from different conversations can still share a batch, but calls within a reply
cannot, and each waits for its own collection window. Use `run_tool_calls` from this recipe when
batching within a reply matters.
