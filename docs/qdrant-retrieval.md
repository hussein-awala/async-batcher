# Filtered Qdrant retrieval

Two callers can ask the same question about different catalogs. Within one trusted scope, the
[retrieval recipe](../examples/recipes/qdrant_retrieval.py) embeds their token sequence once
when they share a batch. It sends a separate Qdrant query for each caller, with that caller's
scope, catalog and result limit. Each receives a ranked tuple of `Hit(id, score)` values.

## Run the offline example

Use a [source checkout](installation.md#run-the-repository-recipes) containing this recipe.
The wheel excludes the examples. From the repository root, install the optional test groups
and run the demo and its [focused tests](../tests/provider_recipes/test_qdrant_retrieval.py).

```bash
uv sync --locked --no-default-groups --group test --group ai-test --python 3.11
uv run --no-sync python -m examples.recipes.qdrant_retrieval
uv run --no-sync python -m pytest tests/provider_recipes/test_qdrant_retrieval.py -q
```

The demo uses `AsyncQdrantClient(":memory:")` and two synthetic token counts as vector
coordinates. It needs no credentials, model download or running server. Eight searches cover
two scopes, two catalogs and two token sequences. For each search the demo selects eligible
IDs from the seed data and runs an independent `query_points` control. It compares the ordered
IDs and scores, then prints the number of unique rows per encoder call. Batch sizes depend on
scheduling. The local client loops over the searches, so this checks correctness only.

## Index the filter fields on a server

The in-memory example can succeed even if a production collection would reject the same
filter. On servers that [restrict filtering on unindexed fields](https://qdrant.tech/documentation/cloud/configure-cluster/),
both `scope` and `catalog` need [keyword indexes](https://qdrant.tech/documentation/concepts/indexing/).
Store both as strings. Create the indexes once during collection setup, preferably before
ingesting points. Use a client with permission to change the collection.

```python
from qdrant_client import models


async def index_filters(client, collection):
    for field in ("scope", "catalog"):
        await client.create_payload_index(
            collection_name=collection,
            field_name=field,
            field_schema=models.PayloadSchemaType.KEYWORD,
            wait=True,
        )
```

For an existing collection, inspect its payload schema and add any missing indexes before
serving traffic. Keep both filters on every search, including when a server rejects a query.

## Borrow a client and an encoder

Create one manager per worker for a fixed encoder, model revision, collection and access policy.
Call `serve` once with your server's run function. The server calls `compare_catalogs` for
each request after authorizing both catalogs and preparing a tuple of token IDs.

```python
import asyncio

from examples.recipes.qdrant_retrieval import Search, retrieval_groups


async def serve(client, embed_many, dimensions, run_server):
    async with retrieval_groups(
        client=client,
        collection="manuals",
        embed_many=embed_many,
        dimensions=dimensions,
        max_batch_size=16,
        max_batch_cost=4096,
        concurrency=2,
    ) as grouped:

        async def compare_catalogs(authorized_scope, tokens):
            return await asyncio.gather(
                grouped.process(Search(authorized_scope, "current", tokens, limit=1)),
                grouped.process(Search(authorized_scope, "archive", tokens, limit=3)),
            )

        await run_server(compare_catalogs)
```

Derive `scope` from trusted application state and check catalog access before submission.
Group keys and payload checks cannot grant access. Store both fields as strings on every
point. Use the collection's default dense vector and a query encoder compatible with the
indexed documents, tokenizer, dimension and distance metric. Bound the requested top-k in
your application. The recipe checks that `limit` is a positive integer.

The async callable receives a list of nonempty tuples of nonnegative integer token IDs and
returns one finite vector of length `dimensions` per input, in order. Pass an already bound
function such as [`OpenAIEmbeddings.embed_many`](openai-embeddings.md). Calling the bulk
function directly keeps one collection window per scope. The encoder receives only token
IDs. **A live encoder can send these IDs to a provider and incur charges.** Validate the
vocabulary and per-input length upstream and keep both batch limits within the encoder's
request limits. Processors run in an empty context, so bind credentials explicitly.

## Limits and failure handling

| Setting | Default | What it bounds |
| --- | ---: | --- |
| `max_batch_size` | 32 | Searches per dispatch in one scope |
| `max_batch_cost` | 8,192 | Sum of submitted token counts before deduplication |
| `max_input_tokens` | Same as `max_batch_cost` | Per-query cap checked before group admission |
| `max_queue_time` | 0.005 seconds | Collection window for a partial batch |
| `max_queue_size` | 64 | Queued searches per scope |
| `max_groups` | 8 | Scope groups including idle or closing children |
| `max_pending_items` | 256 | Owned requests across groups, including admission waits |
| `concurrency` | 2 | Concurrent batches across groups, from encoding through search |

Each child runs one batch at a time. Identical token tuples share a vector only in the same
dispatch. There is no cache across scopes or batches. A full queue or exhausted aggregate
capacity raises `QueueFullException` by default. A new scope raises `GroupLimitError` when
all group slots are busy. See [grouped admission](grouped-batching.md) for waiting options
and [cost limits](cost-aware-batching.md) for how a batch splits.

A bad encoder response fails the dispatch before search. A transport failure or wrong
Qdrant response count also fails the whole dispatch. The recipe requests
`on_error="fail_query"` and reports a returned query error only to that caller. A remote
server needs [Qdrant 1.21.0 or later](https://qdrant.tech/documentation/search/search/#handle-errors-per-query)
for this option. Authorization failures and timeouts still affect the whole batch.

The recipe pairs responses with requests by position. It checks each ranking's length,
point IDs, finite scores and both payload fields before returning any hits. These checks
cannot detect swapped responses with identical filters and limits. A missing match gives
an empty tuple. The recipe preserves Qdrant's ordering and returns no payloads or vectors.

Cancellation stops the caller's wait. A submitted child request can still run and retain its
capacity. Stop intake, let the manager drain on context exit, then close the borrowed clients
and encoder resources. Set backend deadlines separately from the collection window. The
recipe adds no retries. Avoid logging tokens, vectors or provider errors.
