# Async Batcher

Combine concurrent Python requests into bounded batches and route each result back to its caller.
Wrap an existing bulk function, subclass `AsyncBatcher`, or use an adapter for database writes,
messaging, and model inference. The core has no runtime dependencies and requires Python 3.11+.

Not sure it fits? [Should you batch?](when-to-batch.md) covers when it helps, when simpler calls are
better, and how to measure your own traffic.

## Start with your workload

| You need to… | Start here |
| --- | --- |
| Batch predictions or writes in a web service | [Bounded service configuration](starting-configurations.md#interactive-service-reject-overload-explicitly), then [FastAPI](fastapi-recipe.md) |
| Batch calls from Flask, Django or other threaded code | [Synchronous applications](synchronous-code.md) |
| Share one provider's limits between searches and imports | [Shared capacity](shared-capacity.md) |
| Import a file or consume an async stream | [Bounded maps](bulk-processing.md) and [import/recovery choices](cookbook.md#choose-an-import-or-recovery-policy) |
| Use an existing database or messaging client | [Database adapters](databases.md), [DynamoDB](dynamodb.md), [AWS streams](aws-streams.md), or [Kafka](kafka.md) |
| Batch queries and retrieve evidence for separate answers | [Local RAG walkthrough](ai-retrieval.md), [OpenAI embeddings](openai-embeddings.md) and [Qdrant search](qdrant-retrieval.md) |
| Send embeddings to a vector store | [Embedding pipeline](cohere-pinecone.md) and [durable handoff](durable-embeddings.md) |
| Separate tenants, model revisions, or destinations | [Compatible request groups](grouped-batching.md) |
| Limit bytes, tokens, or estimated work | [Cost budgets](cost-aware-batching.md) and [variable-length inference](variable-length-inference.md) |

For AI work, [choose a guide by task](#choose-an-ai-guide).

Batching needs a useful bulk operation. It does not add durable delivery or exactly-once writes.
The [workload guide](workloads.md) explains when batching helps and how to choose limits.

## Choose an AI guide

The OpenAI, Qdrant, and Voyage, Cohere and Gemini embedding adapters are optional extras. Everything else here is
a recipe to copy from a [source checkout](installation.md#run-the-repository-recipes). Most need the 0.4.0 development version.
The Cohere to Pinecone, durable handoff and variable-length inference recipes also work with 0.3.2.

| You want to… | Guide | What is batched |
| --- | --- | --- |
| Embed text for search | [OpenAI](openai-embeddings.md), [Cohere or Gemini](query-embeddings.md), [Voyage](voyage-embeddings.md) | Inputs from separate callers share one provider request |
| Search vectors with filters | [Qdrant](qdrant-retrieval.md) | Concurrent queries, each with its own filters and limit |
| Index documents | [Cohere to Pinecone](cohere-pinecone.md), [durable handoff](durable-embeddings.md), [changing documents](rag-index.md) | Embeddings and vector writes |
| Rerank results | [Reranking](reranking.md) | Query and document pairs on a local scorer. Cohere gets one request per query |
| Answer questions from your documents | [Local RAG](ai-retrieval.md) | Retrieval only. Each answer is generated separately |
| Run Claude tool calls | [Claude tool calls](claude-tool-calls.md) | The database or API lookups behind the tools |
| Ask several questions about one long prompt | [Frontier prompts](frontier-prompts.md) | Cache preparation is shared. Each question is its own request |
| Run a large job at the provider's batch price | [OpenAI Batch](openai-batch-jobs.md), [Claude Message Batches](claude-batch-jobs.md), [Gemini Batch](gemini-batch-jobs.md) | The provider processes the whole job later. A local journal tracks it |
| Use your own model server | [vLLM batch chat](vllm-batch-chat.md), [variable-length inference](variable-length-inference.md) | Independent conversations or model inputs |
| Moderate text | [OpenAI moderation](openai-moderation.md) | Texts from separate callers |

Live chat APIs take one conversation per request, so Async Batcher never merges prompts from different
users. If identical requests overlap, [coalescing](coalescing.md) can share one call between them.

## Install

These examples target **Async Batcher 0.3.2** and require Python 3.11 or newer.
The shared [release notes](https://hussein.awala.fr/async-batcher/release-notes/)
show which versions are published. Install into your application's environment:

```bash
python -m pip install 'async-batcher==0.3.2'
```

The core needs no optional clients. Use [installation](installation.md) to select
extras or add the package with uv, and check [the upgrade guide](migration.md) for compatibility changes.
Repository recipes have their own [setup](installation.md#run-the-repository-recipes).

## Your first batch

Save this as `demo.py` and run `python demo.py` in your package environment:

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

Submit `process()` calls concurrently to form batches. Awaiting each request before submitting
the next normally produces single-item batches. For large inputs, use [bounded maps](bulk-processing.md)
instead of creating a task for every item. The async context manager drains accepted work before
exiting; keep clients and executors alive until that cleanup finishes.

Continue with [functions and cleanup](functions.md), the [two bounded configurations](starting-configurations.md),
or the [API and lifecycle reference](api.md).
