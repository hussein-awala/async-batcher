# Voyage query and document embeddings

Anthropic has no embedding model and its
[embeddings guide](https://platform.claude.com/docs/en/build-with-claude/embeddings) points to Voyage AI.
`VoyageEmbeddings` can use a different model for each side of retrieval. Voyage documents the
[4 series](https://docs.voyageai.com/docs/embeddings) as mutually compatible, so you can index with
`voyage-4-large` and embed live queries with the smaller `voyage-4-lite`.

It is part of the [hosted embeddings package](query-embeddings.md), which covers installation, limits,
capacity and failures.

## Connect an account

**A live client sends text to Voyage and can incur charges.** Use the host that matches your key:
`https://ai.mongodb.com` for keys from MongoDB Atlas, or `https://api.voyageai.com` for keys from the
Voyage dashboard.

```python
import asyncio
import os

import httpx2

from async_batcher.embeddings import VoyageEmbeddings


async def embed():
    async with httpx2.AsyncClient(
        base_url=os.environ["VOYAGE_BASE_URL"],
        headers={"Authorization": f"Bearer {os.environ['VOYAGE_API_KEY']}"},
        timeout=15,
    ) as client:
        encoder = VoyageEmbeddings(
            client=client,
            query_model="voyage-4-lite",
            document_model="voyage-4-large",
            dimensions=1024,
        )
        async with encoder.session() as session:
            return await asyncio.gather(
                session.embed_documents(["Hold the rear button to reset."]),
                session.embed_query("How do I reset it?"),
            )
```

## Models and limits

- Two different models must both come from the Voyage 4 family. Any single Voyage model can serve both
  sides. Check retrieval quality before changing the document model of an existing index.
- Both sides use the same dimension: 256, 512, 1024 or 2048 for Voyage 4.
- The default `max_total_bytes` stays below the documented 120,000 tokens for a `voyage-4-large` request.
  Voyage allows 320,000 tokens for `voyage-4` and 1,000,000 for `voyage-4-lite`, and up to 1,000 texts.

## Search Qdrant with Voyage queries

Pass the query side to the [Qdrant text search](qdrant-retrieval.md#search-with-raw-text). The search
manager already collects concurrent queries, so give it the encoder's method and skip the session. Index
the collection with the document model and the same dimension.

```python
from async_batcher.qdrant import text_retrieval_groups


def make_searches(vector_client, encoder, collection):
    return text_retrieval_groups(
        client=vector_client,
        collection=collection,
        dimensions=encoder.dimensions,
        embed_many=encoder.embed_queries,
    )
```

The manager's default limits of 32 queries and 65,536 bytes per batch stay within the encoder's defaults.
If you lower the encoder's limits, lower `max_batch_size`, `max_batch_bytes` and `max_input_bytes` to
match. Leave 64 bytes per query for the task instruction.

## Run without credentials

The [example](../examples/recipes/voyage_embeddings.py) uses synthetic vectors in memory.

```bash
uv sync --locked --no-default-groups --group test --extra embeddings --python 3.11
uv run --no-sync python -m examples.recipes.voyage_embeddings
```
