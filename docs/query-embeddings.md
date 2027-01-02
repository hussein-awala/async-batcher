# Voyage, Cohere and Gemini embeddings

`async_batcher.embeddings` turns texts from independent callers into bulk requests to a hosted embedding
API. Queries and documents use the right instruction for each side of retrieval and have separate queues,
so a large import leaves room for live searches. It needs one optional dependency, HTTPX2, and no
provider SDK. For OpenAI, use [`async_batcher.openai`](openai-embeddings.md), which takes token IDs.

This package is part of the unreleased 0.4.0. Install it from a
[source checkout](installation.md#try-the-040-adapters-from-source):

```bash
python -m pip install '.[embeddings]'
```

## Embed queries and documents

**A live client sends text to the provider and can incur charges.** Your application owns the HTTPX2
client: its base URL, credentials, timeouts and retry policy.

```python
import asyncio
import os

import httpx2

from async_batcher.embeddings import CohereEmbeddings


async def main():
    async with httpx2.AsyncClient(
        base_url="https://api.cohere.com",
        headers={"Authorization": f"Bearer {os.environ['COHERE_API_KEY']}"},
        timeout=15,
    ) as client:
        encoder = CohereEmbeddings(client=client, model="embed-v4.0", dimensions=1024)
        async with encoder.session() as session:
            return await asyncio.gather(
                session.embed_query("How do I reset the timer?"),
                session.embed_query("Where is the battery?"),
                session.embed_documents(["Reset the timer with the rear button."]),
            )
```

The two queries share one request and the document uses another. Each caller receives its own vector.

In a server, open one session per worker and share it between callers. Texts in a session can travel in
the same provider request, so open a separate session for each tenant or scope that must not mix. Close
the session after its callers finish, and the client after the session.

If you already hold a list that fits in one request, call `await encoder.embed_queries(texts)` or
`await encoder.embed_documents(texts)` without a session.

## Choose a provider

| Class | Base URL | Credential header | Query and document contract |
| --- | --- | --- | --- |
| `VoyageEmbeddings` | See the [Voyage guide](voyage-embeddings.md) | `Authorization: Bearer …` | `input_type`, and optionally a different model per side |
| `CohereEmbeddings` | `https://api.cohere.com` | `Authorization: Bearer …` | `input_type` is `search_query` or `search_document` |
| `GeminiEmbeddings` | `https://generativelanguage.googleapis.com` | `x-goog-api-key` | `taskType` for `gemini-embedding-001`, a text prefix for `gemini-embedding-2` |

The model and dimension are always explicit, because an index only works with the ones that built it.
Check the provider's current list: [Cohere](https://docs.cohere.com/docs/cohere-embed),
[Gemini](https://ai.google.dev/gemini-api/docs/embeddings) or
[Voyage](https://docs.voyageai.com/docs/embeddings). The package rejects only choices that would give
wrong vectors without an error: an unknown Gemini model, whose way of marking queries it cannot know, and
two Voyage models that are not documented as compatible. The provider reports other mistakes.

Cohere models must accept `output_dimension`, which starts with Embed 4. Google recommends 768, 1536 or
3072 dimensions. Vectors are returned as the provider sent them. Normalize `gemini-embedding-001` vectors
below 3072 dimensions yourself if the index expects unit vectors.

## Limits

| Setting | Default | Meaning |
| --- | --- | --- |
| `max_rows` | 64 | Texts in one request. Up to 1,000 for Voyage and 96 for Cohere and Gemini |
| `max_input_bytes` | By model | UTF-8 bytes in one text |
| `max_total_bytes` | 120,000 | UTF-8 bytes in one request, plus 64 per text for the task instruction |

Bytes need no tokenizer. A token covers at least one byte, so the default `max_input_bytes` keeps a text
inside the model's token limit: 30,000 for Voyage 4, 100,000 for Cohere, 2,000 for `gemini-embedding-001`
and 8,000 for `gemini-embedding-2`. This is conservative. English text often has about four bytes per
token, so raise the setting if you count tokens yourself. The defaults do not know about older Voyage
models with smaller limits.

Truncation is always off. A text over your limit fails locally and alone. A text over the provider's limit
fails every text in the same request.

## Capacity and failures

- Each side of a session runs two requests at a time and queues up to `2 * max_rows` texts.
- A full query queue raises `QueueFullException`, so the application can shed load. `embed_documents`
  waits for space instead, and several large lists can run together.
- `max_queue_time` is the collection window for queries, 5 ms by default. Documents have no window,
  because a list arrives together.
- `session.stats()` returns [counters](observability.md) for each side.
- `embed_documents` checks the whole list before its first request. If a later request fails, it raises
  that error, and earlier requests may already have been charged.
- Cancelling a caller drops its queued text. A request already sent continues and can still be charged.
- A response with a missing, repeated, misshapen or non-finite vector fails the whole request. Voyage
  results are matched by `index`. Cohere and Gemini return vectors by position, so a provider that
  reordered them without reordering Cohere's echoed texts could not be detected.
- HTTP errors reach every caller in the request and are not retried. Add a
  [provider policy](provider-policy.md) for quotas and `Retry-After`.
- Separate sessions have separate limits. To share one provider limit in a process, pass
  `query_capacity` and `document_capacity` to `session()`, and give documents a lower priority or their
  own rate so that an import leaves room for searches. Units are UTF-8 bytes, not provider tokens. See
  [shared capacity](shared-capacity.md). Separate workers still have separate limits.
- Batch failures are logged without exception details. Redact HTTP tracing and your own logs separately.

## Connect to search or LangChain

`encoder.embed_queries` matches the text callback of the [Qdrant adapter](qdrant-retrieval.md), which does
its own batching. Use the encoder there, not a session. The
[Voyage guide](voyage-embeddings.md#search-qdrant-with-voyage-queries) shows the call. For Gemini, also set
the adapter's `max_input_bytes` to the encoder's limit, which is lower than the adapter's default.

For LangChain, install both parts with the `langchain` extra and wrap an open session:

```bash
python -m pip install '.[langchain]' numpy  # InMemoryVectorStore needs NumPy
```

```python
from async_batcher.langchain import BatchedEmbeddings
from langchain_core.vectorstores import InMemoryVectorStore


async def search(encoder, texts, question):
    async with encoder.session() as session:
        store = InMemoryVectorStore(BatchedEmbeddings(session))
        await store.aadd_texts(texts)
        return await store.asimilarity_search(question)
```

`BatchedEmbeddings` is async only. Use the store's async methods (`aadd_texts`, `asimilarity_search`) while
the session is open. The synchronous methods raise `NotImplementedError`, because a session belongs to one
event loop. Some stores have async methods that call the synchronous embedding methods in a thread, and
those stores fail with the same error. Check that yours calls `aembed_documents` to index and `aembed_query`
to search. The adapter cannot tell the roles apart if a store uses one method for both.

## Run without credentials

The [example](../examples/recipes/query_embeddings.py) and the
[tests](../tests/adapters/embeddings/test_embeddings.py) use synthetic vectors in memory. They check request
formats, order, role separation and failures. They do not show that a hosted model accepts your account.

```bash
uv sync --locked --no-default-groups --group test --extra embeddings --python 3.11
uv run --no-sync python -m examples.recipes.query_embeddings
uv run --no-sync python -m pytest tests/adapters/embeddings -q
```
