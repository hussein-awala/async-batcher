# Coordinate independent frontier prompts

Suppose three reviewers ask different questions about the same long, trusted policy.
The [prompt recipe](../examples/recipes/frontier_prompts.py) sends three separate generation
requests. Each contains the policy and just one question. When explicitly enabled,
[coalescing](coalescing.md) lets overlapping callers share one extra provider request
that prepares the exact policy prefix. The application never shares answers.

Start with ordinary concurrent generation. Providers can already reuse eligible prefixes.
A prewarm adds a billable request and wait time. Try it when several independent callers
are likely to arrive together with a cold prefix.

## Run without keys

Use the [source checkout](installation.md#run-the-repository-recipes) containing this example.
The wheel excludes recipes. From the repository root run

```bash
uv sync --locked --no-default-groups --group test --group ai-test --python 3.11
uv run --no-sync python -m examples.recipes.frontier_prompts
uv run --no-sync python -m pytest tests/provider_recipes/test_frontier_prompts.py -q
```

The CLI runs three synthetic Claude calls and one shared prewarm through HTTPX2's in-memory
transport. The tests also exercise OpenAI Responses. All usage counts are invented fixtures.
These runs measure neither cache availability nor provider performance.

## Use a dedicated session

**A live client sends the supplied text to the provider and can incur charges.** Pick a model
that supports the cache controls below. The example uses a dedicated HTTPX2 client with no
default credentials, proxy, retries or request hooks. Requests use fixed HTTPS endpoints
and disable redirects. Keep the client open until the session drains.

```python
import httpx2

from examples.recipes.frontier_prompts import Prompt, prompt_session


async def serve(run_server, provider, model, api_key, scope, policy, observe, max_output_tokens):
    async with httpx2.AsyncClient(trust_env=False, timeout=30) as http:
        async with prompt_session(
            http,
            provider=provider,
            model=model,
            api_key=api_key,
            scope=scope,
            observe=observe,
            max_output_tokens=max_output_tokens,
        ) as ask:

            async def review(authorized_scope, question, expect_cold_burst=False):
                prompt = Prompt(authorized_scope, policy, question)
                return await ask(prompt, prewarm_wait=0.25 if expect_cold_burst else 0)

            await run_server(review)
```

Call `serve` once per worker and trusted scope. The server owns authentication, the choice
to prewarm, and input byte and token limits. Supply only trusted instructions as the prefix.
Keep user text in the question. Use an opaque, non-secret scope from authorized application
state. Scope equality catches routing errors and cannot grant permission. Separate sessions
isolate local work by credential, provider, model and scope. The exact prefix string, including
whitespace, is the remaining key. If you add tools, templates or request options, isolate
all changes that affect the rendered prefix or access rights.

- `provider="openai"` uses [Responses](https://developers.openai.com/api/reference/resources/responses/methods/create).
  The generation cap defaults to 512 tokens and must be at least 16. Both paths require explicit breakpoints.
  The developer block has the only breakpoint,
  `prompt_cache_key` is the opaque scope, and `store` is false. Preparation sets
  `prompt_cache_options.prewarm=true` and omits the user message. Check the
  [OpenAI model, minimum prefix, retention and billing rules](https://developers.openai.com/api/docs/guides/prompt-caching).
  Cache accounting keys and response storage settings cannot enforce application authorization.
- `provider="anthropic"` uses Claude Messages with `anthropic-version: 2026-10-21` and an
  ephemeral cache marker on the system block. Preparation sends the fixed user text
  `warmup` and `max_tokens=0`. Verify [Claude prewarming and workspace isolation](https://platform.claude.com/docs/en/build-with-claude/prompt-caching)
  before use. Local scope labels stay local. For provider-side isolation, use separate
  authorized workspaces and credentials where required.

For Claude, set `max_output_tokens` explicitly. The recipe passes it unchanged as the
generation request's `max_tokens`. On models with [always-on thinking](https://platform.claude.com/docs/en/build-with-claude/effort),
reasoning can exhaust a small budget before any answer appears. [Thinking and answer text
both count as billable output](https://platform.claude.com/docs/en/build-with-claude/thinking-troubleshooting).
Size the cap and timeout together using representative questions and your spending limit.
The recipe never increases the cap or continues a truncated answer automatically.

This recipe supports non-streaming text responses only. Keep structured outputs, tools
and deferred batch jobs outside this experiment.

Catch `OutputLimitError` (a `ValueError` subclass) when a generation runs out of output
space. [OpenAI Responses](https://developers.openai.com/api/docs/guides/reasoning) must report
`status="incomplete"` with `incomplete_details.reason="max_output_tokens"`. Check the
remaining context window as well as the output cap. [Claude Messages](https://platform.claude.com/docs/en/build-with-claude/handling-stop-reasons)
reports `stop_reason="max_tokens"`. That stop reason is expected for an empty Claude prewarm.
The exception contains no partial answer. The observer still records available usage,
even when reasoning consumed the budget before any text appeared. Refusals, unexpected
tool calls and other incomplete responses retain the ordinary validation error.

## Limits and failure handling

Two size-one queues keep generation separate from optional preparation. Neither combines
questions. Each session allows four concurrent generations and 16 queued generation requests.
Excess generation submissions raise `QueueFullException`. Preparation has two concurrent
slots, four in-flight keys and 16 waiting callers. Apply [shared quota limits](provider-policy.md)
across sessions and workers separately.

`Answer.text` belongs to the caller. `Answer.seconds` includes preparation and queue time.
The `preparation` field records what happened before generation.

| Value | Meaning |
| --- | --- |
| `off` | Default zero wait. Send the regular request directly. |
| `completed` | The provider finished preparation. A cache hit remains uncertain. |
| `busy` | Preparation capacity was full. Proceed directly. |
| `expired` | The local wait expired. Proceed while the shared operation can still finish. |
| `failed` | The shared prewarm returned an HTTP error or invalid response, timed out or had a transport failure. Proceed directly. |

After a failed prewarm, each waiting caller still submits its own generation to the
bounded queue. The observer records the failed prewarm once with `success=False`.
Generation errors reach their own callers. Neither operation is retried. A prewarm
rejection such as HTTP 429 can therefore be followed by several billable generation
attempts. Enforce shared admission and rate limits before allowing a burst.

A positive `prewarm_wait` is a caller wait limit in seconds. The session's `timeout`
(default 30 seconds) separately bounds each HTTP attempt and the generation wait including
queueing. Use an outer `asyncio.timeout` for one overall caller deadline. Cancelling a
waiter detaches it. A queued generation may be skipped, while an active request can still
complete and incur charges. Stop intake and join caller tasks before exiting the session.
Cleanup waits for accepted work, including abandoned preparation.

## Measure three policies

The [prompt cache benchmark](../benchmarks/PROMPT_CACHE.md) runs these policies and a control without a
shared prefix. It reports tokens, cost, time to first token and total time. It is simulated by default.

Compare the same small workload with equally sized, distinct cold prefixes. Keep the model,
output limit, offered load and authorization policy fixed. Randomize trial order.

1. Dispatch each question independently with the default wait.
2. Run the first real question to completion before releasing the others. This conservative
   leader-first baseline avoids an extra paid request. Include its delay for every follower.
3. Enable a small positive preparation wait for the cold burst only. A later arrival can pay
   for another prewarm because completed keys are removed immediately.

For a fixed group of three, the second policy can use the following function.

```python
import asyncio


async def leader_first(ask, first, second, third):
    leader = await ask(first)
    followers = await asyncio.gather(ask(second), ask(third), return_exceptions=True)
    return [leader, *followers]
```

This comparison stops if the leader fails. Measure elapsed time from the original arrival,
including leader delay, and compare p50, p95, failure count and total cost per successful
answer. A non-streaming response measures completion latency only.

Supply a fast, synchronous, non-raising `observe(Call)` sink. It receives one event per
physical attempt, including prewarms and late completions. `Call.seconds` measures the
attempt. `Call.tokens` is unknown (`None`) for missing or inconsistent usage. Use the
four disjoint counts when available.

| Count | OpenAI Responses | Claude Messages |
| --- | --- | --- |
| `ordinary` | Input minus reads and writes | `input_tokens` |
| `read` | `input_tokens_details.cached_tokens` | `cache_read_input_tokens` |
| `written` | `input_tokens_details.cache_write_tokens` | `cache_creation_input_tokens` |
| `output` | `output_tokens` | `output_tokens` |

Multiply each count by the applicable model and lifetime rate, including preparation
and billable failed calls. Reconcile unknowns with provider records before claiming
savings. The recipe omits text from metrics and exceptions from batcher logs. Keep
transport traces, provider errors, prompts, answers and credentials out of application logs.
