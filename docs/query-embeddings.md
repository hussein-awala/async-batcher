# Query and document embeddings

A search query can require a different embedding instruction than an indexed document, even
when the text is identical. The [text recipe](../examples/recipes/query_embeddings.py) collects
independently arriving queries into a single provider request. A separate document group uses
the same model and dimension with the document instruction. Each caller gets its own vector.

## Run without credentials

Use a [source checkout](installation.md#run-the-repository-recipes) containing this recipe.
The wheel excludes the examples. The demo and [tests](../tests/provider_recipes/test_query_embeddings.py)
use HTTPX2 in-memory transports and synthetic vectors. They exercise request serialization,
order, role isolation and failure handling without contacting a hosted model.

```bash
uv sync --locked --no-default-groups --group test --group ai-test --python 3.11
uv run --no-sync python -m examples.recipes.query_embeddings
uv run --no-sync python -m pytest tests/provider_recipes/test_query_embeddings.py -q
```

## Use one bridge per authorized scope

**A live client sends text to a provider and can incur charges.** The application owns the
HTTPX2 client, host, credentials, timeouts and retry policy. Keep it open until the bridge has
drained. In a server, create the bridge once per worker and authorized scope, then share it
across callers. Stop intake and finish all producers before leaving its context.

```python
import asyncio
import os

import httpx2

from examples.recipes.query_embeddings import TextEmbeddings


async def retrieve_vectors():
    async with httpx2.AsyncClient(
        base_url="https://api.cohere.com",
        headers={"Authorization": f"Bearer {os.environ['COHERE_API_KEY']}"},
        timeout=15,
    ) as client:
        encoder = TextEmbeddings(client=client, model="embed-v4.0", dimensions=1024)
        async with encoder.bridge(scope="manuals-v1") as bridge:
            return await asyncio.gather(
                bridge.aembed_query("How do I reset the timer?"),
                bridge.aembed_query("Where is the battery?"),
                bridge.aembed_documents(["Reset the timer with the rear button."]),
            )
```

For the Gemini API, use a separate client with
`base_url="https://generativelanguage.googleapis.com"` and
`headers={"x-goog-api-key": os.environ["GEMINI_API_KEY"]}`.
Use the correct host and account for the configured model. Pass credentials in headers and
keep them out of scope keys, URLs and logs.

| Model | Query and document contracts | Dimensions accepted by the recipe |
| --- | --- | --- |
| `embed-v4.0` | Cohere v2 `input_type` is `search_query` or `search_document` | 256, 512, 1024, 1536 |
| `embed-v5.0-fast`, `embed-v5.0-pro` | Same Cohere contract | 256, 512, 768, 1024, 1536, 2048 |
| `gemini-embedding-001` | Gemini `embedContentConfig.taskType` is `RETRIEVAL_QUERY` or `RETRIEVAL_DOCUMENT` | 768, 1536, 3072 |
| `gemini-embedding-2` | Role-specific text prefixes, without the `taskType` field | 768, 1536, 3072 |

[Cohere Embed](https://docs.cohere.com/reference/embed) receives one text list and returns
float vectors. Check [Cohere model dimensions](https://docs.cohere.com/docs/cohere-embed).
The [Gemini API](https://ai.google.dev/api/embeddings) receives one content object per input
in the synchronous `batchEmbedContents` operation. One object with multiple parts can yield
a single combined vector. For `gemini-embedding-2` the recipe formats each query as
`task: search result | query: …` and each untitled document as `title: none | text: …`.
Follow [Google's task and normalization guide](https://ai.google.dev/gemini-api/docs/embeddings).
The recipe returns raw provider values. In particular, normalize reduced-dimension
`gemini-embedding-001` vectors on both sides when the index expects unit vectors. Keep the
model, preprocessing, normalization and distance metric compatible with your index.

## Choose a calling pattern

- For an already assembled request, call `await encoder.embed_queries(texts)` or
  `await encoder.embed_documents(texts)`. Each method sends one nonempty list after validating
  all input limits. The caller owns authorization, splitting and concurrency. The
  [Qdrant token recipe](qdrant-retrieval.md) expects token tuples. These methods take text.
- For independent requests, `bridge.aembed_query(text)` uses a 5 ms query collection window
  by default. `bridge.aembed_documents(texts)` snapshots the list, streams it through
  [ordered map](bulk-processing.md) with no document collection delay and returns a list in
  input order. An empty document list returns an empty result. Large inputs and the final
  result still occupy application memory.
- For explicit scope checks, use `async with encoder.batcher(scope="manuals-v1") as grouped`
  and submit `await grouped.process(TextInput(authorized_scope, "query", text))`.
  Import `TextInput` from the same module. Validate access first. The scope comparison only
  catches routing mistakes.

### LangChain-style async callers

The bridge implements the two async method shapes of the
[LangChain Embeddings interface](https://reference.langchain.com/python/langchain-core/embeddings/embeddings/Embeddings).
It has no LangChain dependency. For applications requiring a nominal subclass, the following
optional wiring assumes the integration uses **only async methods**. The repository tests
exercise the bridge directly. Check the actual store's call path in your application, since
some stores call synchronous methods even from an async workflow.

```python
from langchain_core.embeddings import Embeddings


class AsyncOnlyEmbeddings(Embeddings):
    def __init__(self, bridge):
        self.bridge = bridge

    async def aembed_query(self, text):
        return await self.bridge.aembed_query(text)

    async def aembed_documents(self, texts):
        return await self.bridge.aembed_documents(texts)

    def embed_query(self, text):
        raise NotImplementedError("Use aembed_query")

    def embed_documents(self, texts):
        raise NotImplementedError("Use aembed_documents")
```

Construct `AsyncOnlyEmbeddings(bridge)` inside the bridge context. Verify that search uses
`aembed_query` and indexing uses `aembed_documents`. A wrapper cannot infer the intended role
when the store routes both operations through the same method.

## Capacity and failure boundaries

The default `max_rows` is 32. The recipe caps both providers at 96 rows. Set smaller limits
where needed. `max_input_bytes` defaults to 8192 and `max_total_bytes` to 65,536. Both count
raw UTF-8 text before any task prefix, JSON escaping or headers. Check token limits upstream.
The recipe requests `truncate="NONE"` or `embedContentConfig.autoTruncate=false`. A provider rejection can fail
every row in the same dispatch.

Each role allows one active provider call and a queue of twice `max_rows`. Each document
map keeps at most twice `max_rows` inputs pending, and a bridge runs one document list at a time.
Other lists wait, which leaves room for live queries. The [group manager](grouped-batching.md)
bounds total ownership across both roles at four times `max_rows`. A full aggregate limit
raises `QueueFullException` even for a map waiting on its child queue. Separate bridges
multiply these limits. Use a [shared quota policy](provider-policy.md) where necessary.

Both endpoints use positional results. The recipe verifies the row count, dimensions,
finite numeric coordinates and any Cohere text echo before returning a single vector.
Reordered vectors without identifying metadata are undetectable. Compare matched queries
and documents with single-call controls when onboarding a provider. The recipe adds no retries.
A failed document map may already have incurred charges for earlier calls. Cancelling a
grouped caller can leave accepted work running. Batchers omit exception details from their
own logs. Apply redaction to HTTP tracing and application exceptions independently.
