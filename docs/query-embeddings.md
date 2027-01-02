# Query and document embeddings

A search query can require a different embedding instruction than an indexed document, even
when the text is identical. The [text recipe](../examples/recipes/query_embeddings.py) collects
independently arriving queries into a single provider request. The async bridge reserves
separate capacity for queries and documents. Each role uses its own instruction with the
same model and dimension. Each caller gets its own vector.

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
| `gemini-embedding-001` | Gemini `taskType` is `RETRIEVAL_QUERY` or `RETRIEVAL_DOCUMENT` | 768, 1536, 3072 |
| `gemini-embedding-2` | Role-specific text prefixes, without the `taskType` field | 768, 1536, 3072 |

[Cohere Embed](https://docs.cohere.com/reference/embed) receives one text list and returns
float vectors. Check [Cohere model dimensions](https://docs.cohere.com/docs/cohere-embed).
The [Gemini API](https://ai.google.dev/api/embeddings) receives one content object per input
in the synchronous `batchEmbedContents` operation. One object with multiple parts can yield
a single combined vector.

Each entry in `requests` contains `model`, `content` and `embedContentConfig`. The
[Google v1beta REST discovery schema](https://generativelanguage.googleapis.com/$discovery/rest?version=v1beta)
defines `autoTruncate` inside `EmbedContentConfig`. The recipe also puts `outputDimensionality`
and, for `gemini-embedding-001`, `taskType` there. Google deprecates the top-level forms of
these last two fields. For `gemini-embedding-2` the recipe formats each query as
`task: search result | query: …` and each untitled document as `title: none | text: …`.
Follow [Google's task and normalization guide](https://ai.google.dev/gemini-api/docs/embeddings).
The recipe returns raw provider values. In particular, normalize reduced-dimension
`gemini-embedding-001` vectors on both sides when the index expects unit vectors. Keep the
model, preprocessing, normalization and distance metric compatible with your index.

## Choose a calling pattern

- For an already assembled request, call `await encoder.embed_queries(texts)` or
  `await encoder.embed_documents(texts)`. Each method sends one nonempty list after validating
  all input limits. The caller owns authorization, splitting and concurrency. The
  [Qdrant token recipe](qdrant-retrieval.md) expects token tuples. For a text-based
  search manager, use `embed_queries` as its bulk query callback.
- For independent requests, `bridge.aembed_query(text)` uses a 5 ms query collection window
  by default. `bridge.aembed_documents(texts)` snapshots the list, streams it through
  [ordered map](bulk-processing.md) with no document collection delay and returns a list in
  input order. An empty document list returns an empty result. Large inputs and the final
  result still occupy application memory.
- For explicit scope and role checks, use
  `async with encoder.batcher(scope="manuals-v1", only_role="query") as queries`
  and submit `await queries.process(TextInput(authorized_scope, "query", text))`.
  Import `TextInput` from the same module. Create a second manager with
  `only_role="document"` for indexing. Validate access first. The scope comparison only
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

Construct `AsyncOnlyEmbeddings(bridge)` inside the bridge context. With LangChain Core
1.9.8, the async `InMemoryVectorStore` methods `aadd_texts` and `asimilarity_search`
exercise both paths. Verify that your store calls `aembed_query` for searches and
`aembed_documents` for indexing. A wrapper cannot infer the intended role
when the store routes both operations through the same method.

## Capacity and failure boundaries

The default `max_rows` is 32. The recipe caps both providers at 96 rows. Set smaller limits
where needed. `max_input_bytes` defaults to 8192 and `max_total_bytes` to 65,536. Both count
raw UTF-8 text before any task prefix, JSON escaping or headers. Check token limits upstream.
The recipe requests `truncate="NONE"` or `autoTruncate=false`. A provider rejection can fail
every row in the same dispatch.

The bridge uses two [group managers](grouped-batching.md). Each owns up to twice `max_rows`
submissions, including admission waits, queued items and active work. Each role allows one
active provider call. One document map keeps up to `max_rows` inputs pending. At the defaults,
two large document maps can fill all 64 document reservations while 64 query reservations
remain available. A full role raises `QueueFullException` even for a map waiting on the child
queue. Cancelling an admitted caller leaves its reservation held until the owned work settles.

If three large lists arrive together, the third can hit the document limit. To wait for
space, share a semaphore between the producers using the same bridge. Acquire it for the
entire list. This keeps up to two maps active and leaves query capacity available.

```python
import asyncio


async def index_three(bridge, first, second, third):
    slots = asyncio.Semaphore(2)

    async def encode(texts):
        async with slots:
            return await bridge.aembed_documents(texts)

    async with asyncio.TaskGroup() as group:
        jobs = [group.create_task(encode(texts)) for texts in (first, second, third)]
    return [job.result() for job in jobs]
```

In a service, put the semaphore on the worker that owns the bridge. Bound waiting
producers too. After cancellation or a partial failure, earlier accepted rows may
still occupy slots or have incurred charges. Avoid blindly resubmitting the whole list.

The lower-level `encoder.batcher(scope=...)` without `only_role` deliberately shares a single
limit of four times `max_rows` across roles. A large import can consume every reservation in
that configuration. Use the bridge or two dedicated managers for interactive traffic alongside
imports. Admission isolation does not reserve HTTP connections or provider quota. Separate
bridges multiply the local limits. Use a [shared quota policy](provider-policy.md) where needed.

Both endpoints use positional results. The recipe verifies the row count, dimensions,
finite numeric coordinates and any Cohere text echo before returning a single vector.
Reordered vectors without identifying metadata are undetectable. Compare matched queries
and documents with single-call controls when onboarding a provider. The recipe adds no retries.
A failed document map may already have incurred charges for earlier calls. Cancelling a
grouped caller can leave accepted work running. Batchers omit exception details from their
own logs. Apply redaction to HTTP tracing and application exceptions independently.
