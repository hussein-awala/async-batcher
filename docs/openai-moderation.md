# Batch OpenAI text moderation

Use [this recipe](../examples/recipes/openai_moderation.py) to check independent text inputs
before forwarding them to a model or publishing them. One call to the
[moderations endpoint](https://developers.openai.com/api/reference/python/resources/moderations/methods/create)
sends an array of strings. Each caller gets a `ModerationResult` with a boolean `flagged`
and a sorted tuple of `flagged_categories`. The recipe excludes images, mixed media and
generation. For moderation alongside generation, see the
[OpenAI moderation guide](https://developers.openai.com/api/docs/guides/moderation).

**Ordering matters.** The reply has a request ID and a list of results without per-text
identifiers. The recipe pairs each result with the input in the same position. It checks
the result count but cannot detect an unmarked permutation. Set `max_rows=1` unless you
can rely on positional responses throughout the route, including any gateway.
Separate HTTP requests can complete in either order.

## Try it offline

From a [source checkout](installation.md#run-the-repository-recipes) containing this recipe,
run the following commands. The examples and their SDK dependencies are outside the core wheel.

```bash
uv sync --locked --no-default-groups --group test --group ai-test --python 3.11
uv run --no-sync python -m examples.recipes.openai_moderation
uv run --no-sync python -m pytest tests/provider_recipes/test_openai_moderation.py -q
```

The demo sends four calls through the real OpenAI SDK using a dummy key and an in-memory
HTTPX2 transport. The mock marks a predetermined string for review. The demo checks the
routing of synthetic decisions without contacting a model or evaluating classifier quality.

## Share one batcher per authorized scope

**A live client sends the original text to OpenAI.** Authorize each submission and derive
its scope from trusted application state. Bind one client, policy and scope per batcher.
The scope check catches misrouting and cannot grant access. Keep the client open until
the server stops accepting requests and the batcher has drained.

```python
from openai import AsyncOpenAI

from examples.recipes.openai_moderation import ModerationInput, moderation_batcher


async def serve(run_server):
    async with AsyncOpenAI(timeout=5.0, max_retries=0) as client:
        async with moderation_batcher(client, scope="forum-v1", max_rows=8) as batcher:

            async def check(authorized_scope: str, text: str):
                return await batcher.process(ModerationInput(authorized_scope, text))

            await run_server(check)
```

Call `serve` once per worker. Have the server call `check` concurrently for independent
requests, enforce its own policy on returned flags and **hold or reject the input on
failure**. Never interpret a missing result, timeout, cancellation or overload as clearance.
Keep request text, SDK exceptions and classification details out of logs. The batcher uses
a fresh processor context and omits exception details from its own logs. The application
still receives SDK errors, which can include the entire request.

## Limits and failure handling

- `max_rows` is required. The defaults cap each nonblank input at 4,096 UTF-8 bytes and
  each request at 16,384 combined text bytes. These [cost limits](cost-aware-batching.md)
  exclude JSON and protocol overhead. Apply provider token limits and shared quotas separately.
- A batcher allows two active calls and queues up to `2 * max_rows` items. A full queue
  raises `QueueFullException` by default. The 5 ms collection window bounds the gathering
  interval only. Set a separate [request deadline](operations.md). Cancellation can skip
  a queued item but cannot recall a request already sent. The recipe adds no retries.
- The recipe pins the [omni-moderation snapshot](https://developers.openai.com/api/docs/models/omni-moderation-latest)
  `omni-moderation-2024-09-26`. It validates raw JSON before SDK type conversion and
  rejects duplicate fields. It expects one result per input, the pinned model, a nonempty
  request ID and exactly the snapshot's 13 boolean category flags. Each overall flag must
  agree with those categories. Review schema changes before using a different snapshot.
  Scores and applied input types are ignored. Invalid decision data fails the whole dispatch
  before any caller receives a result.
