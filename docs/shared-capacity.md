# Share provider limits between batchers

New in 0.4.0. `concurrency` limits one batcher. Providers limit an account: search queries, document
imports and answers all draw on the same connections, requests and tokens per minute. A `Capacity`
holds those limits once, and each workload gets a share of it.

```python
import asyncio
from async_batcher import AsyncBatcher, Capacity


async def embed(texts: list[str]) -> list[list[float]]:
    # Replace with your provider's bulk embedding call.
    await asyncio.sleep(0.05)
    return [[float(len(text))] for text in texts]


def estimate_tokens(text: str) -> int:
    return len(text) // 4 + 1


async def main():
    provider = Capacity(max_concurrent=8, requests_per_minute=3_000, units_per_minute=1_000_000)
    budget = {"max_batch_cost": 8_000, "item_cost": estimate_tokens}
    queries = AsyncBatcher.from_callable(
        embed, max_batch_size=32, max_queue_time=0.002, concurrency=4, capacity=provider.share(), **budget
    )
    imports = AsyncBatcher.from_callable(
        embed,
        max_batch_size=128,
        concurrency=8,
        capacity=provider.share(priority=1, max_concurrent=6, units_per_minute=800_000),
        **budget,
    )
    async with queries, imports:
        import_job = asyncio.gather(*(imports.process(f"document {n}") for n in range(500)))
        print(await queries.process("where is my order?"))
        await import_job


asyncio.run(main())
```

The [OpenAI embedding](openai-embeddings.md) and [Qdrant retrieval](qdrant-retrieval.md) adapters accept
the same `capacity` argument. [Embedding sessions](query-embeddings.md) for Voyage, Cohere and Gemini take
`query_capacity` and `document_capacity`.

Units can differ between adapters. OpenAI embeddings and `retrieval_groups` count tokens, while hosted
embedding sessions and `text_retrieval_groups` count UTF-8 bytes. Sessions add 64 bytes per text. Don't mix
tokens and bytes in one `units_per_minute`. Every count is taken before duplicate searches are merged.

Use it when several batchers, groups or tenants in one process use the same limited backend. One
batcher with a concurrency limit does not need it.

## Limits

| `Capacity` option | Meaning |
| --- | --- |
| `max_concurrent` | Calls that may run at once across all shares. |
| `requests_per_minute` | Calls that may start per minute. |
| `units_per_minute` | Cost that may start per minute. Units are whatever `item_cost` returns, usually tokens, so every batcher on this capacity needs a cost budget. |
| `burst_seconds` | How much unused rate may be spent at once, in seconds of that rate. Default 1. |

Every limit is optional. Rates are paced, not counted in one-minute windows: 3,000 requests per minute
is one every 20 ms after the burst. A batch may cost more than the allowance that is left. It starts
once nothing is owed, and later calls wait until its cost has been paid back. Over any minute the total
can exceed the rate by the burst plus one batch, so configure slightly less than the provider's limit.

`provider.share()` accepts its own `max_concurrent`, `requests_per_minute` and `units_per_minute`, which
apply in addition to the whole capacity. A share's own rates have no burst. Use one share per tenant to
cap each tenant, and give all children of a `GroupedBatcher` the same share when one limit covers them all.

## Priority is not enough on its own

Lower `priority` numbers go first, and shares with equal priority take turns. Calls within one share
start in order. Priority only chooses who starts next: it never interrupts a running call. If imports
fill every slot with slow calls, an urgent query still waits for one to finish.

Reserve room by limiting the background share instead:

- `max_concurrent` below the total keeps slots free.
- `units_per_minute` below the total keeps rate free. Set `burst_seconds` above the time one background
  batch takes to pay back, or queries wait for that debt. In the example 8,000 tokens take 0.48 seconds.

Reserved room makes imports slower while it is unused. Strict priority can also starve a background share
if urgent traffic alone fills the capacity, so limit urgent shares too when they can grow without bound.

## What happens while a batch waits

A batcher collects a batch as usual, then waits for its turn. It holds no slot while idle or collecting.
While it waits, the batch keeps accepting queued items up to its count and cost limits, so batches grow
under load. `BatchEvent.queue_wait_seconds` includes this wait.

With `discard_cancelled=True`, items whose callers left are removed, and a batch left empty gives its slot
and charge back. `flush()` and a graceful `stop()` wait for capacity. A forced stop withdraws waiting
batches. A synchronous processor that is still running after a forced stop keeps its slot until its
thread ends, because the provider is still working on the call. The library cannot see threads that an
asynchronous processor starts itself.

## Throttling and retries

When the provider answers 429, pause everything and count the retry:

```python
async def embed_with_retry(texts: list[str]) -> list[list[float]]:
    for attempt in range(3):
        try:
            return await call_provider(texts)
        except RateLimited as error:
            share.pause(error.retry_after)
            if attempt == 2:
                raise
            await share.charge(units=sum(map(estimate_tokens, texts)))
```

- `pause(seconds)` stops new calls on every share. Running calls continue, and a shorter pause never
  shortens a longer one. A synchronous processor may call it from its thread.
- `charge(units)` waits out the pause and the rates, then counts one more request. It keeps the slot the
  batch already has and goes ahead of new batches. The first attempt is charged automatically.

Turn off the provider SDK's own retries, or those attempts stay invisible to the limits. The library never
retries by itself. [Provider quotas and retries](provider-policy.md) covers which errors are safe to repeat.

## Calls outside a batcher

`async with share.slot(units):` applies the same limits to one call, such as a streamed answer. Do not use it
inside a processor whose batcher is on the same capacity: it would wait for a slot while holding one. For the
same reason, a processor should not wait for another batcher on that capacity.

## Scope

A capacity works on one event loop in one process. With several workers, give each a fraction of the
provider's limit, or enforce the limit in a gateway. `active` and `waiting` on a capacity or a share report
current use for metrics.
