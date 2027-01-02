# Voyage query and document embeddings

Anthropic has no embedding model and its
[embeddings guide](https://platform.claude.com/docs/en/build-with-claude/embeddings) points to Voyage AI.
This [recipe](../examples/recipes/voyage_embeddings.py) batches independently arriving texts and uses
a different model for each side of retrieval. Voyage documents the
[4 series](https://docs.voyageai.com/docs/embeddings) as mutually compatible, so you can index with
`voyage-4-large` and embed live queries with the smaller `voyage-4-lite`.

## Run without credentials

Use a [source checkout](installation.md#run-the-repository-recipes) containing this recipe. The demo
and [tests](../tests/provider_recipes/test_voyage_embeddings.py) use synthetic vectors in memory.

```bash
uv sync --locked --no-default-groups --group test --group ai-test --python 3.11
uv run --no-sync python -m examples.recipes.voyage_embeddings
uv run --no-sync python -m pytest tests/provider_recipes/test_voyage_embeddings.py -q
```

## Connect an account

**A live client sends text to Voyage and can incur charges.** The application owns the HTTPX2 client.
Use the host that matches your key: `https://ai.mongodb.com` for keys from MongoDB Atlas, or
`https://api.voyageai.com` for keys from the Voyage dashboard.

```python
import asyncio
import os

import httpx2

from examples.recipes.voyage_embeddings import VoyageEmbeddings, VoyageInput


async def embed():
    async with httpx2.AsyncClient(
        base_url=os.environ["VOYAGE_BASE_URL"],
        headers={"Authorization": f"Bearer {os.environ['VOYAGE_API_KEY']}"},
        timeout=15,
    ) as client:
        encoder = VoyageEmbeddings(client=client)
        async with (
            encoder.batcher(scope="manuals-v1", role="document") as documents,
            encoder.batcher(scope="manuals-v1", role="query") as queries,
        ):
            return await asyncio.gather(
                documents.process(VoyageInput("manuals-v1", "document", "Hold the rear button to reset.")),
                queries.process(VoyageInput("manuals-v1", "query", "How do I reset it?")),
            )
```

Create one batcher per worker, authorized scope and role, and share it across callers. Each role has
its own queue and request slot, so a large document import leaves query admission open. Both still
share your provider quota. For a list that is
already assembled, call `await encoder.embed(texts, "document")`.

## Contracts

- Queries and documents never share a request. Each uses its own model and `input_type`, and both use
  the same dimension: 256, 512, 1024 or 2048. Changing the document model still needs a quality check.
- Limits count UTF-8 bytes, which need no tokenizer. A token covers at least one byte, so the defaults
  stay below the documented limits of 32,000 tokens per text and 120,000 per `voyage-4-large` request.
  This is conservative. English text usually fills far less of the token limit.
- `truncation` is off. The recipe rejects an oversized text before dispatch, so it cannot fail the
  other callers in its batch or lose its ending silently.
- Vectors follow the response's `index`. A missing, repeated or malformed row fails the whole request.
- HTTP errors reach every caller in that request. Add retries with a
  [provider policy](provider-policy.md).

The [Qdrant recipe](qdrant-retrieval.md) takes token tuples, while this recipe takes text. Pass
Voyage vectors to your own search call, or adapt that recipe's encoder input first.
