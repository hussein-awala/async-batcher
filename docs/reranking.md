# Rerank authorized search results

Retrieve a shortlist with [filtered vector search](qdrant-retrieval.md), rank it for one
question, then pass just the selected passages to that caller's [answer step](ai-retrieval.md).
For two simultaneous questions with two and three candidates respectively, Cohere gets two
requests. A local scorer that evaluates independent query–document pairs can score all five
pairs together. Both paths return a separate tuple of `RankedDocument(id, score)` per question.

## Try both paths offline

Run the [recipe](../examples/recipes/reranking.py) from a source checkout. It uses a mock
HTTP transport and a keyword scorer, with no credentials, model downloads or external calls.

```bash
uv sync --locked --group ai-test --python 3.11
uv run --no-sync python -m examples.recipes.reranking
uv run --no-sync python -m pytest -q tests/provider_recipes/test_reranking.py
```

The mock chooses document `b` for “bus”. The local scorer chooses `b` for “bus” and `a` for
“train”. The [tests](../tests/provider_recipes/test_reranking.py) check mapping and failures,
including two hosted requests that complete in reverse order. Evaluate actual ranking quality
on labeled queries before changing the passages sent to your generator.

## Build one shortlist per question

Authenticate first. Load candidates from an authorized source, derive scope labels from trusted
application state and bind a separate reranker to each access policy. Scope comparisons catch
accidental mixing. They cannot establish permissions. Resolve the returned IDs against the same
authorized shortlist. Handle empty retrieval separately.

```python
from examples.recipes.reranking import Candidate, RerankRequest

docs = (Candidate("travel", "a", "train timetable"), Candidate("travel", "b", "bus routes"))
bus = RerankRequest("travel", "bus", docs, top_k=1)
train = RerankRequest("travel", "train", docs, top_k=1)
```

Each request needs a tuple of 1–1,000 candidates with unique IDs, nonblank text and a
`top_k` between one and the candidate count. The recipe caps combined query and document
text at 256 KiB of UTF-8 per request. Apply your model's token limits separately.

## Hosted Cohere Rerank

[Cohere's v2 endpoint](https://docs.cohere.com/reference/rerank) accepts one query and its
documents. Send only data approved for this provider. Calling the function below sends real
requests that may incur charges. Supply a valid `COHERE_API_KEY` and an available model.

```python
import asyncio
import os

import httpx2
from examples.recipes.reranking import CohereReranker


async def hosted_search():
    async with httpx2.AsyncClient(
        headers={"Authorization": f"Bearer {os.environ['COHERE_API_KEY']}"},
        timeout=30,
    ) as client:
        ranker = CohereReranker(client, scope="travel", model="rerank-v5.0-pro", concurrency=2)
        return await asyncio.gather(ranker.rerank(bus), ranker.rerank(train), return_exceptions=True)
```

Keep a dedicated client and ranker alive across calls. The semaphore limits in-flight calls
per instance. Bound the number of waiting tasks upstream. Check each outcome for an exception
before using it. The recipe disables redirects, performs no retries and leaves client cleanup
to the owner. Avoid logging request or response objects.

Only text, model and `top_n` go into the JSON body. The recipe requires exactly `top_k`
distinct, in-range result indices in descending score order and maps them to local IDs.
[Cohere's scoring and truncation guidance](https://docs.cohere.com/docs/reranking-best-practices)
explains normalized scores in `[0, 1]` and how long documents are handled.

## Batch independent local pairs

```python
import asyncio
from examples.recipes.reranking import pair_batcher


async def local_search(score_pairs):
    async with pair_batcher(score_pairs, scope="travel", max_pairs=64) as ranker:
        return await asyncio.gather(ranker.process(bus), ranker.process(train), return_exceptions=True)
```

Provide an async function that accepts a list of `(query, text)` pairs and returns a list
of finite numeric scores in the same order. For a blocking cross-encoder, move inference off
the event loop. Ensure each score is independent of other candidates. A positional API cannot
detect a backend that silently reorders scores.

The batcher collects up to eight queries or 64 pairs by default, waits up to 5 ms to collect
work, and runs one scoring call at a time. It rejects a query above the pair budget before
enqueueing. An exception or wrong score count fails the dispatch. An invalid individual score
fails only its owning query. Each query gets its own top-k with input order preserved on ties.
Cancellation can skip work before dispatch. It cannot stop a model call already running.
