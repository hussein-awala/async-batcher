# AsyncBatcher

[Documentation](https://hussein.awala.fr/async-batcher/0.3.2/) ·
[Release notes](https://hussein.awala.fr/async-batcher/release-notes/)

Async Batcher combines concurrent Python calls into bounded batches and routes each result to its caller.
Wrap an existing bulk function to batch embeddings, vector searches, predictions or database writes.
Set limits by count, tokens or bytes. The asyncio core has no runtime dependencies.
For a complete AI example, [batch queries and retrieve evidence for separate answers](#embeddings-and-retrieval).

## Start with your workload

| You need to… | Start here |
| --- | --- |
| Combine concurrent web requests into model predictions or writes | [Function quickstart](#quickstart), then the [FastAPI lifespan recipe](https://hussein.awala.fr/async-batcher/0.3.2/fastapi-recipe/) |
| Import a large file or consume an async stream without keeping all results | [Bounded maps](https://hussein.awala.fr/async-batcher/0.3.2/bulk-processing/), [SQLite imports](https://hussein.awala.fr/async-batcher/0.3.2/cookbook/#import-a-file-or-async-stream-into-sqlite), and [recovery choices](https://hussein.awala.fr/async-batcher/0.3.2/cookbook/#choose-an-import-or-recovery-policy) |
| Use an existing database, messaging, or prediction client | Choose its [adapter](#optional-adapters) and read its failure/ownership rules |
| Send embeddings to a vector store | [Two-stage pipeline](https://hussein.awala.fr/async-batcher/0.3.2/cookbook/#connect-embedding-and-vector-storage-stages) and [Pinecone](https://hussein.awala.fr/async-batcher/0.3.2/pinecone/) |
| Keep tenants, model revisions, or backend destinations separate | [Compatible request groups](https://hussein.awala.fr/async-batcher/0.3.2/grouped-batching/) and the [workload guide](https://hussein.awala.fr/async-batcher/0.3.2/workloads/) |
| Limit bytes, tokens, or estimated work as well as request count | [Cost budgets](https://hussein.awala.fr/async-batcher/0.3.2/cost-aware-batching/) |

Start with a [bounded importer or interactive service](https://hussein.awala.fr/async-batcher/0.3.2/starting-configurations/).
The [workload guide](https://hussein.awala.fr/async-batcher/0.3.2/workloads/) helps choose limits, preserve routing metadata, and decide
whether batching fits your backend. Batching requires a useful bulk operation; it is not a rate
limiter, durable queue, or exactly-once delivery system.

## Install

Python 3.11 or newer is required. This README targets **Async Batcher 0.3.2**;
check the [release history](https://hussein.awala.fr/async-batcher/release-notes/)
for publication status. Install the package into your application's environment:

```bash
python -m pip install 'async-batcher==0.3.2'
```

The core has no runtime dependencies. Add only the extras you need, for example:

```bash
python -m pip install 'async-batcher[aws]==0.3.2'
```

See [installation](https://hussein.awala.fr/async-batcher/0.3.2/installation/) for uv, other extras, and repository recipes,
and [the upgrade guide](https://hussein.awala.fr/async-batcher/0.3.2/migration/) for compatibility changes.
The package includes the core and adapters. Runnable recipes under `examples/` have
separate [setup instructions](https://hussein.awala.fr/async-batcher/0.3.2/installation/#run-the-repository-recipes).

## Quickstart

Save this as `demo.py` and run `python demo.py` in the environment where you installed the package:

```python
import asyncio

from async_batcher import AsyncBatcher


async def double_many(values: list[int]) -> list[int]:
    return [value * 2 for value in values]


async def main():
    async with AsyncBatcher.from_callable(
        double_many, max_batch_size=5, max_queue_size=20, max_queue_time=0.01, concurrency=2
    ) as batcher:
        results = await asyncio.gather(*(batcher.process(i) for i in range(10)))
        print(results)  # [0, 2, 4, 6, 8, 10, 12, 14, 16, 18]


asyncio.run(main())
```

`process()` is a coroutine: submit calls concurrently to form batches. A loop that awaits each
call before submitting the next normally produces single-item batches. Processing starts
automatically. Stop the batcher before closing its clients, model resources, or executor.
Existing [subclasses](https://hussein.awala.fr/async-batcher/0.3.2/api/) and adapters support the same managed lifecycle.

## Embeddings and retrieval

The **0.4.0** development checkout includes two independent extras. Install either with
`python -m pip install '.[openai]'` or `python -m pip install '.[qdrant]'` from the repository root.
The core still has no runtime dependencies.

Import `OpenAIEmbeddings` from `async_batcher.openai`. For Qdrant, use `Search` with
`retrieval_groups` for token IDs or `TextSearch` with `text_retrieval_groups` for plain text.
Both use an async query encoder, the collection's default vector and the `scope` and `catalog`
filter fields. Each caller keeps its own filters and result limit.

To try both adapters without credentials or model downloads, let uv create a fresh environment.

```bash
uv sync --locked --no-default-groups --extra openai --extra qdrant --python 3.11
uv run --no-sync python -m examples.recipes.openai_embeddings
uv run --no-sync python -m examples.recipes.qdrant_retrieval
```

The [OpenAI example][ai-openai] sends token lists through the SDK to a mock
transport. The [Qdrant example][ai-qdrant] uses an in-memory collection and checks
rankings against individual searches. The [local RAG walkthrough][ai-rag] uses
real MiniLM and FLAN-T5 weights to answer the same question from different authorized sources.
The [benchmark][ai-benchmark] compares batching with direct and parallel calls.

Recipes also cover Claude, Cohere, Gemini, Voyage and vLLM. [Choose an AI guide][ai-guides] by task.

[ai-openai]: https://hussein.awala.fr/async-batcher/develop/openai-embeddings/
[ai-qdrant]: https://hussein.awala.fr/async-batcher/develop/qdrant-retrieval/
[ai-rag]: https://hussein.awala.fr/async-batcher/develop/ai-retrieval/
[ai-benchmark]: https://github.com/hussein-awala/async-batcher/blob/main/benchmarks/EMBEDDINGS.md
[ai-guides]: https://hussein.awala.fr/async-batcher/develop/#choose-an-ai-guide

## Guides

- [Compatibility and migration](https://hussein.awala.fr/async-batcher/0.3.2/migration/): published features, Python requirements, and upgrade checks.
- [Bounded starting configurations](https://hussein.awala.fr/async-batcher/0.3.2/starting-configurations/): copyable importer and interactive service examples.
- [Choose by workload](https://hussein.awala.fr/async-batcher/0.3.2/workloads/): request compatibility, safe metadata, and configuration ownership.
- [Batch an existing function](https://hussein.awala.fr/async-batcher/0.3.2/functions/): callable processors and managed cleanup.
- [Bulk and streaming producers](https://hussein.awala.fr/async-batcher/0.3.2/bulk-processing/): bounded maps and waiting for queue space.
- [Cost budgets](https://hussein.awala.fr/async-batcher/0.3.2/cost-aware-batching/): byte, token, or work limits alongside batch counts.
- [Variable-length inference](https://hussein.awala.fr/async-batcher/0.3.2/variable-length-inference/): padding, conservative token budgets, and per-request output shapes.
- [Operational visibility](https://hussein.awala.fr/async-batcher/0.3.2/observability/): snapshots and payload-free completion events.
- [Grouped batching](https://hussein.awala.fr/async-batcher/0.3.2/grouped-batching/): isolate compatible requests with bounded child ownership.
- [In-flight coalescing](https://hussein.awala.fr/async-batcher/0.3.2/coalescing/): share equivalent concurrent requests with bounded ownership.
- [Cookbook](https://hussein.awala.fr/async-batcher/0.3.2/cookbook/): runnable SQLite imports, embedding pipelines, and measured batch sizes.
- [Resumable imports](https://hussein.awala.fr/async-batcher/0.3.2/resumable-import/): immutable JSONL input with atomic SQLite checkpoints.
- [Rejected-record imports](https://hussein.awala.fr/async-batcher/0.3.2/rejected-import/): continue past known input errors and retain a metadata-only audit.
- [Durable embedding handoff](https://hussein.awala.fr/async-batcher/0.3.2/durable-embeddings/): save vectors before delivery and replay unfinished upserts.
- [Provider quota and retry policy](https://hussein.awala.fr/async-batcher/0.3.2/provider-policy/): shared pacing, finite throttling retries, and cancellation.
- [Cohere to Pinecone](https://hussein.awala.fr/async-batcher/0.3.2/cohere-pinecone/): real embeddings into an existing compatible vector index.
- [FastAPI recipe](https://hussein.awala.fr/async-batcher/0.3.2/fastapi-recipe/): lifespan-managed predictions, SQLite writes, and HTTP overload handling.
- [Operational recipes](https://hussein.awala.fr/async-batcher/0.3.2/operations/): separate deadlines, shared backend capacity, thread lifetime, and bounded telemetry.
- [Core API and lifecycle](https://hussein.awala.fr/async-batcher/0.3.2/api/): limits, result mapping, errors, shutdown, restart, and executors.
- [Contributing](https://github.com/hussein-awala/async-batcher/blob/0.3.2/CONTRIBUTING.md): locked development environments, test selection, integration services, and CI.
- [Benchmarks](https://github.com/hussein-awala/async-batcher/blob/0.3.2/BENCHMARK.md): reproducible core measurements and archived application results.
- [Public type contracts](https://hussein.awala.fr/async-batcher/0.3.2/typing/): inferred results, typed options, and installed-package checks.
- [Security reporting](https://github.com/hussein-awala/async-batcher/blob/0.3.2/SECURITY.md) and [Code of Conduct](https://github.com/hussein-awala/async-batcher/blob/0.3.2/CODE_OF_CONDUCT.md).

## Optional adapters

The ten extras are independent; importing `async_batcher` does not import their clients.
The `openai` and `qdrant` extras are new in 0.4.0, which is not released yet.
All adapters use the core lifecycle, with the limits and resource ownership described in each guide.

| Extra | Operations | Guide |
| --- | --- | --- |
| `aws` | DynamoDB reads/writes; Kinesis and Firehose records | [DynamoDB](https://hussein.awala.fr/async-batcher/0.3.2/dynamodb/), [AWS streams](https://hussein.awala.fr/async-batcher/0.3.2/aws-streams/) |
| `sqlalchemy` | SQLAlchemy inserts and ORM updates | [SQLAlchemy](https://hussein.awala.fr/async-batcher/0.3.2/databases/#sqlalchemy) |
| `scylla` | cqlengine insert/update/delete batches | [ScyllaDB](https://hussein.awala.fr/async-batcher/0.3.2/databases/#scylladb) |
| `mongodb` | Ordered native PyMongo writes | [MongoDB](https://hussein.awala.fr/async-batcher/0.3.2/databases/#mongodb) |
| `kafka` | Native aiokafka producer batches | [Kafka](https://hussein.awala.fr/async-batcher/0.3.2/kafka/) |
| `pinecone` | Vector upsert/fetch/delete | [Pinecone](https://hussein.awala.fr/async-batcher/0.3.2/pinecone/) |
| `openai` (0.4.0) | OpenAI embeddings with row and token limits | [OpenAI embeddings][ai-openai] |
| `qdrant` (0.4.0) | Filtered vector search from text or token IDs | [Qdrant search][ai-qdrant] |
| `keras` | Dense-input Keras inference | [Keras](https://hussein.awala.fr/async-batcher/0.3.2/machine-learning/#keras) |
| `sklearn` | Dense or sparse scikit-learn inference | [scikit-learn](https://hussein.awala.fr/async-batcher/0.3.2/machine-learning/#scikit-learn) |

Services that do not offer a suitable bulk operation need a custom `process_batch` implementation.
Batching alone does not enforce a service's request-rate limit or guarantee exactly-once side effects.
