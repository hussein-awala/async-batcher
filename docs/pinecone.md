# Pinecone vector batches


Install the `pinecone` extra for Async Batcher 0.3.0; see [installation](installation.md)
for Python requirements and release availability:

```bash
python -m pip install 'async-batcher[pinecone]==0.3.0'
```
The 0.3.0 extra requires Pinecone SDK 10.3 through 10.x. The source checkout also supports
SDK 11.x.
The vector adapters use a caller-owned `pinecone.AsyncIndex` and one namespace per batcher:

- `AsyncPineconeUpsertBatcher`: accepts SDK `Vector` objects (dense, sparse or hybrid),
  returning `None` when the server acknowledges the write.
- `AsyncPineconeFetchBatcher`: accepts vector IDs and returns SDK `Vector` objects or `None`
  for missing IDs, preserving input order and duplicate requests.
- `AsyncPineconeDeleteBatcher`: accepts vector IDs and returns `None` after a successful call.
  Deleting a missing ID also succeeds.

```python
import asyncio

from pinecone import AsyncIndex, Vector
from async_batcher.pinecone import AsyncPineconeUpsertBatcher


async def write_vectors(host: str):
    # The SDK reads PINECONE_API_KEY from the environment.
    async with AsyncIndex(host=host) as index:
        batcher = AsyncPineconeUpsertBatcher(index=index, namespace="articles")
        try:
            await asyncio.gather(
                batcher.process(Vector(id="one", values=[0.1, 0.2, 0.3])),
                batcher.process(Vector(id="two", values=[0.4, 0.5, 0.6])),
            )
        finally:
            # Drain accepted work before the caller closes the shared index.
            await batcher.stop()
```

Use your index's actual vector dimension. These adapters target the SDK's
[vector interface](https://sdk.pinecone.io/python/how-to/vectors/upsert-and-query.html),
not schema-based document indexes. They batch upserts, fetches and deletes; similarity
queries and partial updates remain direct SDK operations.

Each dispatch makes one native SDK call. `max_batch_size` defaults to 100 and must be
between 1 and 1,000. All three batchers require IDs of 1–512 ASCII characters without NUL.
Pass IDs and namespaces exactly as stored. The SDK handles URL encoding for fetches, so
`a+b`, `a b` and `a%2Bb` identify three distinct vectors in both fetches and deletes.
Upserts also have a [2 MB request limit](https://docs.pinecone.io/reference/api/database-limits/operation-limits);
large vectors or metadata need a smaller batch size. SDK validation, size and service errors
fail that dispatch, with no extra adapter retries or rollback. A short upsert count also
fails every caller with `RuntimeError` because the reply cannot identify which vectors were
accepted. Check the stored IDs before deciding which writes to repeat.
With `concurrency` above one, a later dispatch can fail while an earlier one still awaits
a reply. Each dispatch reports its own outcome. Duplicate upsert IDs within
one dispatch are rejected before writing; use `concurrency=1` (the default) for sequential
dispatches, or separate awaited writes when repeatedly replacing the same ID. Fetches and
deletes deduplicate IDs within a dispatch. In the source checkout, a fetch fails the
dispatch if a returned vector's ID differs from its key in the response. A missing key
still returns `None`.

Writes are eventually consistent: an acknowledgement does not guarantee immediate visibility
in a subsequent fetch or query, and deletion success does not establish that an ID existed.
Cancelling one caller after an upsert was sent cannot retract its vector. Other callers
still wait for the shared acknowledgement, so avoid blindly resubmitting the cancelled write.
The caller owns the index and must keep it open until every batcher using it has stopped.
A forced stop cancels pending callers and releases the interrupted HTTP request. The shared
index remains usable, but the write may already have reached the service.
The adapters never create, enter, or close the index.


See [core lifecycle](api.md) and [test setup](../CONTRIBUTING.md#adapter-tests).
