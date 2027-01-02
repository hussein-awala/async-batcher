# Filtered Qdrant retrieval

Two callers can ask the same question about different catalogs. Within one trusted scope, the
[Qdrant adapter](../async_batcher/qdrant/retrieval.py) embeds their identical text or token sequence once
when they share a batch. It sends a separate Qdrant query for each caller, with that caller's
scope, catalog and result limit. Each receives a ranked tuple of `Hit(id, score)` values.

## Install the optional adapter

The `async-batcher[qdrant]` extra supplies the Qdrant client. It is available on this
source branch ahead of publication. Until a release includes the extra, install from
the root of a [source checkout](installation.md#run-the-repository-recipes) containing
the adapter.

```bash
python -m pip install '.[qdrant]'
```

Once a release includes the adapter, use `python -m pip install 'async-batcher[qdrant]'`.
Choose a manager from `async_batcher.qdrant` according to the encoder's input.

| Input | Row and manager | Encoder signature | Cost |
| --- | --- | --- | --- |
| Raw text | `TextSearch` with `text_retrieval_groups` | `async (list[str]) -> list[list[float]]` | UTF-8 bytes |
| Token IDs | `Search` with `retrieval_groups` | `async (list[tuple[int, ...]]) -> list[tuple[float, ...]]` | Tokens |

Both return tuples of `Hit` values. The core package
has no dependency on Qdrant. Supply your own async query encoder and an `AsyncQdrantClient`.
The adapter rejects a synchronous `QdrantClient` before sending work to the encoder.

## Run the offline example

The [demo](../examples/recipes/qdrant_retrieval.py) and
[focused tests](../tests/adapters/qdrant/test_retrieval.py) live in the source checkout.
Run them from the repository root.

```bash
uv sync --locked --no-default-groups --group test --extra qdrant --python 3.11
uv run --no-sync python -m examples.recipes.qdrant_retrieval
uv run --no-sync python -m pytest tests/adapters/qdrant -q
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

from async_batcher.qdrant import Hit, Search, retrieval_groups


async def serve(client, embed_many, dimensions, run_server):
    async with retrieval_groups(
        client=client,
        collection="manuals",
        embed_many=embed_many,
        dimensions=dimensions,
        max_batch_size=16,
        max_input_tokens=1024,
        max_batch_cost=4096,
        concurrency=2,
    ) as grouped:

        async def compare_catalogs(
            authorized_scope: str, tokens: tuple[int, ...]
        ) -> tuple[tuple[Hit, ...], tuple[Hit, ...]]:
            current, archive = await asyncio.gather(
                grouped.process(Search(authorized_scope, "current", tokens, limit=1)),
                grouped.process(Search(authorized_scope, "archive", tokens, limit=3)),
            )
            return current, archive

        await run_server(compare_catalogs)
```

Derive `scope` from trusted application state and check catalog access before submission.
Group keys and payload checks cannot grant access. Store both fields as strings on every
point. Use a query encoder compatible with the indexed documents, tokenizer, dimension and
distance metric. Searches use the collection's default dense vector unless you
[name another](#match-an-existing-collection). Bound the requested top-k in your application.
The adapter checks that `limit` is a positive integer.

The async callable receives a list of nonempty tuples of nonnegative integer token IDs and
returns one finite vector of length `dimensions` per input, in order. Calling the bulk
function directly keeps one collection window per scope. For OpenAI, install the separate
`openai` extra and pass [`OpenAIEmbeddings.embed_many`](openai-embeddings.md) from your
configured encoder.

The encoder receives only token IDs. **A live encoder can send these IDs to a provider and
incur charges.** Check the vocabulary upstream and set `max_input_tokens`, `max_batch_size`
and `max_batch_cost` within the encoder's request limits. Processors run in an empty
context, so bind credentials explicitly.

## Search with raw text

If the encoder accepts strings, pass its async query method directly. A Cohere or Gemini
encoder exposing `embed_queries` can use this path without converting text to token IDs.
The application must authorize each scope and catalog before calling the manager.

```python
from async_batcher.qdrant import TextSearch, text_retrieval_groups


def make_text_searches(client, encoder, collection):
    return text_retrieval_groups(
        client=client,
        collection=collection,
        dimensions=encoder.dimensions,
        embed_many=encoder.embed_queries,
        max_batch_size=encoder.max_rows,
        max_input_bytes=encoder.max_input_bytes,
        max_batch_bytes=encoder.max_total_bytes,
    )


async def search(searches, scope, catalog, question):
    return await searches.process(TextSearch(scope, catalog, question, limit=3))
```

Enter the returned manager once with `async with` for the worker lifetime. Keep both clients
open until it drains. A live encoder receives the original query text and may bill for it.
Use the corresponding document encoder when indexing. Preserve the same model, output
dimensions and preprocessing policy for the lifetime of the collection.

The defaults allow 8,192 bytes per input and 65,536 bytes per batch. These limits count
raw UTF-8 bytes before deduplication. Budget separately for provider prefixes, JSON framing
and tokenizer limits. Only exact string matches share an embedding within one scope and
dispatch. The adapter does not normalize or strip text before encoding.

## Match an existing collection

Both managers accept the same optional settings for collections with a different layout.
They apply to every search in the manager. Leaving them out keeps the behavior described above.

| Setting | Default | Effect |
| --- | --- | --- |
| `using` | The unnamed vector | Searches a [named dense vector](https://qdrant.tech/documentation/concepts/vectors/#named-vectors) |
| `scope_field`, `catalog_field` | `"scope"`, `"catalog"` | Payload fields that hold the two filter values |
| `score_threshold` | None | Asks Qdrant to drop weaker matches, so a caller can get fewer hits or an empty tuple |
| `payload_fields` | `()` | Fields to return in `Hit.payload` |
| `hybrid` | None | Adds a [sparse search](#combine-dense-and-sparse-search) and fuses both rankings |

```python
from async_batcher.qdrant import text_retrieval_groups


def make_searches(client, encoder):
    return text_retrieval_groups(
        client=client,
        collection="articles",
        embed_many=encoder.embed_queries,
        dimensions=encoder.dimensions,
        using="body",
        scope_field="metadata.tenant",
        catalog_field="metadata.source",
        score_threshold=0.4,
        payload_fields=["metadata.title", "page_content"],
    )
```

Names are plain or dotted. A dot reads a nested object, so `metadata.tenant` matches
`{"metadata": {"tenant": "north"}}`. Array and quoted paths are rejected. The adapter always
filters on both fields and fails a search if any returned point has another value in either one.
Create the keyword indexes on the names you configure.

`Hit.payload` maps each requested name to its value, such as `{"metadata.title": "Returns"}`. It
omits names that the point lacks, and it is `None` when nothing was requested. The payload stays
out of `repr(hit)`, but it can hold private text, so avoid logging it.

Choose the threshold from your own relevance measurements. Its scale depends on the model and
the distance metric, and with a Euclidean or Manhattan metric lower scores are better.

## Combine dense and sparse search

Dense vectors can miss exact terms such as product codes. [Hybrid search](https://qdrant.tech/documentation/concepts/hybrid-queries/)
runs a second search over a sparse vector and lets Qdrant fuse both rankings. Give the manager a
second bulk encoder and the name of the sparse vector.

```python
from async_batcher.qdrant import Hybrid, text_retrieval_groups


def make_hybrid_searches(client, encoder, sparse_encoder):
    return text_retrieval_groups(
        client=client,
        collection="articles",
        embed_many=encoder.embed_queries,
        dimensions=encoder.dimensions,
        using="body",
        hybrid=Hybrid(
            embed_sparse_many=sparse_encoder.embed_queries,
            using="terms",
            candidates=50,
        ),
    )
```

`embed_sparse_many` is async. It receives the same distinct inputs as the dense encoder and returns
one `qdrant_client.models.SparseVector` per input, in order. Return an empty vector for a query
without known terms. The dense ranking then decides alone. The sparse encoder runs first, so its
failure stops the batch before a paid dense call.

Each batch still makes one Qdrant call. Every search in it holds a dense and a sparse sub-query, each
proposing the larger of `candidates` and the caller's `limit`. The scope and catalog filter is
on both sub-queries and on the fused query, so tenant isolation does not depend on how the server
passes filters down. The repeated conditions count towards a server's filter limits.

Fusion defaults to reciprocal rank fusion. Pass `fusion=models.Fusion.DBSF` for distribution-based
scores. Fused scores are not similarities, so `score_threshold` cannot be combined with `hybrid`.
Hybrid search is not always better. Compare both on your own questions before paying for a second index.

## Test against a real server

The in-memory client ignores payload indexes and strict mode, and its fused scores can differ from a
server's. CI therefore also runs the [integration suite](../tests/integration/qdrant/test_qdrant.py)
against Qdrant 1.21.0 over HTTP and gRPC. Its collections refuse filters on unindexed fields and
searches without a tenant condition. These are functional checks with synthetic vectors, not
speed or relevance measurements.

```bash
docker compose -f docker-compose/qdrant.yml up -d --wait
uv run --no-sync python .github/scripts/wait_for_service.py qdrant
uv run --no-sync python -m pytest tests/integration/qdrant
docker compose -f docker-compose/qdrant.yml down --volumes
```

To get the same protection in your collection, set `unindexed_filtering_retrieve=False` and
`require_tenant_filter=True` in its
[strict mode settings](https://qdrant.tech/documentation/guides/administration/#strict-mode), and create
the scope index with `is_tenant=True`.

## Limits and failure handling

The table describes token searches. Text searches replace the two token budgets with
`max_input_bytes` and `max_batch_bytes`. All other limits and failure rules apply to both.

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
| `capacity` | None | A [shared capacity](shared-capacity.md) share that replaces `concurrency` |

Pass `capacity=provider.share(...)` when imports or other batchers call the same encoder provider. The
share's `max_concurrent` then bounds this manager, and setting `concurrency` as well raises
`ValueError`. Its units are input tokens, or UTF-8 bytes for text searches, so do not mix a text manager
with token-counting batchers under one `units_per_minute`. A slot covers encoding and the Qdrant search.

Each child runs one batch at a time. Identical token tuples share a vector only in the same
dispatch. There is no cache across scopes or batches. A full queue or exhausted aggregate
capacity raises `QueueFullException` by default. A new scope raises `GroupLimitError` when
all group slots are busy. See [grouped admission](grouped-batching.md) for waiting options
and [cost limits](cost-aware-batching.md) for how a batch splits.

A bad encoder response fails the dispatch before search. A transport failure or wrong
Qdrant response count also fails the whole dispatch. The adapter requests
`on_error="fail_query"` and reports a returned query error only to that caller. A remote
server needs [Qdrant 1.21.0 or later](https://qdrant.tech/documentation/search/search/#handle-errors-per-query)
for this option. Authorization failures, timeouts and strict mode errors still affect the whole
batch. For example, one `limit` above the server's `max_query_limit` fails every search sent with
it, so cap `limit` before submission. The hybrid `candidates` count towards the same maximum.

The adapter pairs responses with requests by position. It checks each ranking's length,
point IDs, finite scores and both filter fields before returning any hits. These checks
cannot detect swapped responses with identical filters and limits. A missing match gives
an empty tuple. The adapter preserves Qdrant's ordering. It never returns vectors, and returns only
the payload fields you request.

Cancellation stops the caller's wait. A submitted child request can still run and retain its
capacity. Stop intake, let the manager drain on context exit, then close the borrowed clients
and encoder resources. Set backend deadlines separately from the collection window. The
adapter adds no retries. Avoid logging tokens, vectors or provider errors.
