# Independent conversations with vLLM

Use [this source recipe](../examples/recipes/vllm_batch_chat.py) for short tasks with the same
instructions, such as labeling support tickets. Each submission becomes its own conversation
in `POST /v1/chat/completions/batch`. The client sends a list of message lists. It maps each
choice back to one caller by index, even if the choices arrive out of order.

This is a [vLLM extension](https://docs.vllm.ai/en/stable/api/vllm/entrypoints/openai/chat_completion/protocol/#vllm.entrypoints.openai.chat_completion.protocol.BatchChatCompletionRequest).
Verify that your server exposes the route. An OpenAI-compatible chat endpoint alone is insufficient.
The [server collects all answers](https://docs.vllm.ai/en/stable/api/vllm/entrypoints/openai/chat_completion/batch_serving/)
before returning a single response. Streaming, tools, beam search and multiple candidates are outside
this contract. The recipe uses one system instruction and one user message per conversation.

## Run without a server

Use a development checkout containing this recipe. The installed wheel excludes the examples.
The locked `ai-test` group includes HTTPX2. From the repository root, run

```bash
uv sync --locked --group ai-test --python 3.11
uv run --no-sync python -m examples.recipes.vllm_batch_chat
uv run --no-sync python -m pytest -q tests/provider_recipes/test_vllm_batch_chat.py
```

The demo uses an in-memory mock transport, synthetic labels and reversed choices. It requires no
credentials, model files or server. The tests exercise the HTTP request and response contract.
They cannot establish server compatibility, model quality or latency for a particular deployment.

## Connect a worker

**Running this function sends the prompts to your configured server.** Pass the server origin
without a path such as `/v1`. Configure credentials on the client when required. Use the model
name returned by the deployment. The recipe requires an exact match in the response.

```python
import asyncio

import httpx2

from examples.recipes.vllm_batch_chat import ChatPrompt, chat_batcher


async def classify(origin: str, model: str):
    async with httpx2.AsyncClient(base_url=origin, timeout=15, trust_env=False) as client:
        async with chat_batcher(
            client=client, model=model, scope="shop", system="Label as shipping or billing."
        ) as batcher:
            return await asyncio.gather(
                batcher.process(ChatPrompt("shop", "Where is my order?")),
                batcher.process(ChatPrompt("shop", "I was charged twice")),
                return_exceptions=True,
            )
```

In a service, share one batcher per worker and compatible configuration across independent
requests. Derive the scope after authentication and authorization. The equality check catches
routing mistakes. It cannot grant access. Keep different accounts, models, instructions and
sampling settings separate. The scope stays local. Each conversation uses temperature zero,
`n=1` and the same `max_completion_tokens` (default 32). The example collects errors alongside
successful replies. Check each result for exceptions and validate labels before using them.

## Limits and failure behavior

- By default a batch holds up to eight conversations and 16,384 raw UTF-8 bytes of text.
  The [cost budget](cost-aware-batching.md) charges the system instruction again for every
  user message. This excludes JSON framing, escaping, template tokens and generated output.
  Check the model's context limit separately and choose a count supported by your server.
- One dispatch can run at a time. The queue holds twice the configured batch size. A full
  queue raises `QueueFullException` by default. The 2 ms collection window does not bound
  backend time or the total caller wait. Set [separate deadlines](operations.md).
- With `finish_reason="stop"`, an explicit `null`, an empty string or whitespace-only
  `content` raises `IncompleteAnswer` only for that caller. A missing `content` field or
  any other value type on a stopped reply fails the entire dispatch. A `"length"` result
  raises `IncompleteAnswer` for that caller and discards any partial text.
- Unknown finish reasons, malformed messages, ambiguous JSON and invalid, missing or
  repeated indices fail the entire dispatch before any result is returned.
- Transport and HTTP failures affect every caller in that dispatch. The recipe follows no
  redirects and adds no retries. Review any retry policy in the borrowed client. The batcher
  omits exception details from logs. HTTP exceptions, server logs and tracing may still
  contain sensitive data.
- Cancellation can remove queued prompts before dispatch. It cannot retract work already sent
  or cancel another caller's answer. Drain the batcher before closing the client, as above.

## Check whether it helps

[vLLM already batches model execution](https://github.com/vllm-project/vllm). Compare this recipe
with bounded concurrent single chat requests using the same model, prompts, sampling settings
and maximum active conversations. Record completed answers per second, caller p95, timeouts,
truncations and label accuracy. Include sparse arrivals and a slow conversation in each burst.
A single long answer can delay every other caller sharing its HTTP response.
