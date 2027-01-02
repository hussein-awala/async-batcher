# Batch OpenAI embeddings

Use [the OpenAI adapter](../async_batcher/openai/embeddings.py) when independent requests
need one vector each.
A shared `AsyncBatcher` collects compatible token sequences,
then `OpenAIEmbeddings.embed_many` makes one SDK call and restores input order using each
response row's `index`. If your application already assembles batches, call `embed_many` directly.

## Install the optional adapter

The `openai` extra is available on the development branch for 0.4.0. Until a release
includes the adapter, install it from a checkout containing `async_batcher/openai/`.
Run this in your application's virtual environment from the checkout root.

```bash
python -m pip install '.[openai]'
```

Once a release includes the adapter, use `python -m pip install 'async-batcher[openai]'`.
The extra installs the OpenAI SDK. Import `EmbeddingInput` and `OpenAIEmbeddings` from
`async_batcher.openai`. Importing the core `async_batcher` package alone requires no provider SDK.

## Try it without credentials

The [offline demo](../examples/recipes/openai_embeddings.py) and
[adapter tests](../tests/adapters/openai/test_embeddings.py) live in the source checkout.
Run these commands from its root.

```bash
uv sync --locked --no-default-groups --group test --extra openai --python 3.11
uv run --no-sync python -m examples.recipes.openai_embeddings
uv run --no-sync python -m pytest tests/adapters/openai -q
```

The CLI uses `AsyncOpenAI` with a dummy key and an in-memory HTTPX2 mock transport. No request
leaves the process. Five callers submit inputs of lengths 2, 2, 2, 1 and 1. With a five-token
budget, the third input starts a new request. The three-row cap fills that second request.
The two requests can arrive at the mock in either order. The mock reverses each response
and the demo checks every caller's synthetic vector.
This exercises batching and routing without measuring model quality or provider latency.

## Share a batcher across requests

**A live client sends the token IDs to OpenAI and can incur charges.** The example below
uses the SDK's `OPENAI_API_KEY` configuration. Call `serve` once per worker with your server's
run function. The server calls `embed` independently for each authenticated request and stops
accepting requests before returning.

```python
from openai import AsyncOpenAI

from async_batcher.openai import EmbeddingInput, OpenAIEmbeddings


async def serve(run_server):
    async with AsyncOpenAI(timeout=10.0, max_retries=0) as client:
        embeddings = OpenAIEmbeddings(
            client=client,
            model="text-embedding-3-small",
            dimensions=512,
            max_rows=32,
            max_input_tokens=8_191,
            max_total_tokens=32_000,
        )
        async with embeddings.batcher(scope="catalog-v1") as batcher:

            async def embed(authorized_scope: str, tokens: tuple[int, ...]) -> tuple[float, ...]:
                return await batcher.process(EmbeddingInput(authorized_scope, tokens))

            await run_server(embed)
```

Derive the scope from trusted application state after authorization. The equality check catches
a routing mistake. It cannot grant access. Use separate batchers for incompatible scopes,
credentials, models, dimensions or preprocessing policies. Each instance has its own queue
and concurrency limits. A fresh processor context keeps caller context variables out of SDK calls.

Prepare each input with the selected model's tokenizer. The adapter checks for a nonempty,
immutable tuple of nonnegative Python integers and rejects booleans. It cannot verify the
vocabulary or model revision. Choose a model that supports explicit dimensions and use the same
model, preprocessing and output shape for compatible stored vectors and queries.

## Request limits and output checks

| Setting | Default | Maximum accepted by the adapter |
| --- | ---: | ---: |
| `max_rows` | 32 | 2,048 |
| `max_input_tokens` | 8,191 | 8,192 |
| `max_total_tokens` | 32,000 | 300,000 |

Use lower values where your deployment requires them. See the [embeddings endpoint contract](https://developers.openai.com/api/reference/python/resources/embeddings/methods/create).
The batcher counts actual token IDs as [item cost](cost-aware-batching.md). An invalid or
oversized submission fails before admission. A valid row that would exceed the remaining
request budget starts the next batch.

`await embeddings.embed_many(inputs)` accepts one nonempty list of token tuples. It enforces
the same limits, rejects an oversized batch as a whole and adds no queue or splitting. The
caller owns scope isolation and concurrency here. For the [Qdrant adapter](qdrant-retrieval.md),
pass `embed_many=embeddings.embed_many`, `dimensions=embeddings.dimensions` and
`max_batch_size=embeddings.max_rows`. Set `max_input_tokens=embeddings.max_input_tokens`
and `max_batch_cost=embeddings.max_total_tokens` so an oversized query fails before it
can affect other callers.

Both paths request float vectors. The decoded SDK response must contain one row per input,
unique integer indices from zero through the last input position, and finite numbers of the
configured dimension. The adapter validates every row before returning any vector. A malformed
response or SDK error fails the entire dispatch. The SDK may normalize wire values before these
checks. Treat tokens, vectors and provider exceptions as sensitive when logging.

## Overload, cancellation and shutdown

Each batcher allows two concurrent calls and up to `2 * max_rows` queued items. The default
5 ms collection window only controls batch formation. A full queue raises `QueueFullException`
immediately. Map that to your service's overload response, or bound producers and opt into
`process(row, wait_for_space=True, enqueue_timeout=0.05)`. That timeout covers admission only.
Token budgets apply per request. To respect an account's rate limits across batchers, pass
`embeddings.batcher(scope=..., capacity=provider.share())` with a [shared capacity](shared-capacity.md).
Its units are input tokens.

Cancelled callers can be skipped before dispatch. An in-flight operation may finish and be
billed after cancellation. The batcher drains accepted work on context exit while the borrowed
client stays open. Use `AsyncOpenAI` because the adapter rejects the synchronous `OpenAI`
client before it can send a request. Set SDK timeouts and choose one retry owner. The example
disables SDK retries and the adapter adds none. See [operational guidance](operations.md) for deadlines
and [provider policy](provider-policy.md) for shared limits.
