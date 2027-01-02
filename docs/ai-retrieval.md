# Batch retrieval for independent answers

Four callers ask "How many days is the refund period?" Each has a different combination of
authorized scope and catalog. The [local RAG example](../examples/recipes/local_rag.py) indexes
eight short passages, retrieves one source per question and generates four answers. You can try
the individual components without downloading models first.

These recipes are planned for **Async Batcher 0.4.0**. Use the development checkout containing
`examples/recipes/local_rag.py` and its lockfile. The examples run from source and are outside the wheel.
The [OpenAI and Qdrant adapters](installation.md#try-the-040-adapters-from-source) ship in the
development wheel as separate extras. The core has no runtime dependencies.

## Try the provider clients without credentials

Run from the repository root with uv 0.13.7 or later.

```bash
uv sync --locked --group ai-test --python 3.11
uv run --no-sync python -m examples.recipes.openai_embeddings
uv run --no-sync python -m examples.recipes.qdrant_retrieval
uv run --no-sync python -m pytest -q tests/provider_recipes/test_ai_retrieval.py
```

- [OpenAI embeddings](openai-embeddings.md) sends token lists through the real SDK to a
  mock transport that reverses its synthetic vectors. The recipe restores input order.
- [Filtered Qdrant search](qdrant-retrieval.md) compares batched searches with individual
  lookups using an in-memory collection and a deterministic encoder.
- The [composition tests](../tests/provider_recipes/test_ai_retrieval.py) pass SDK responses
  to Qdrant. Duplicate indices must fail before search. The tests also check the source each
  caller passes to an independent answer function. Ordinary CI downloads no model weights.

## Use a local model

Install the CPU dependencies and create two fresh directories outside the checkout.
The following commands download about 190 MB of public model data. Keep the tokenizers separate.
[MiniLM](https://huggingface.co/sentence-transformers/all-MiniLM-L6-v2/tree/1110a243fdf4706b3f48f1d95db1a4f5529b4d41)
produces 384-dimensional vectors. [FLAN-T5 small](https://huggingface.co/Xenova/flan-t5-small/tree/311454e83bc784267fd7eef5940ee854144abbec)
generates short answers. The loaders check the file hashes before creating ONNX Runtime sessions.

```bash
uv sync --locked --group ai-local --python 3.11
MODEL_DIR=$(mktemp -d)
GENERATOR_DIR=$(mktemp -d)
encoder=https://huggingface.co/sentence-transformers/all-MiniLM-L6-v2/resolve/1110a243fdf4706b3f48f1d95db1a4f5529b4d41
generator=https://huggingface.co/Xenova/flan-t5-small/resolve/311454e83bc784267fd7eef5940ee854144abbec

curl -fL "$encoder/tokenizer.json" -o "$MODEL_DIR/tokenizer.json"
curl -fL "$encoder/onnx/model.onnx" -o "$MODEL_DIR/model.onnx"
curl -fL "$generator/tokenizer.json" -o "$GENERATOR_DIR/tokenizer.json"
for file in encoder_model_quantized.onnx decoder_model_quantized.onnx; do
  curl -fL "$generator/onnx/$file" -o "$GENERATOR_DIR/$file"
done
```

Once the files and dependencies are available, the demo runs locally with no model keys.
Reuse the directories above for later runs.

```bash
uv run --no-sync python -m examples.recipes.local_rag \
  --model-dir "$MODEL_DIR" --generator-dir "$GENERATOR_DIR"
```

Expected output for the fixed fixture:

```text
How many days is the refund period?
north/current -> 30 days [source 0]
south/current -> 14 days [source 2]
north/archive -> 7 days [source 4]
south/archive -> 90 days [source 6]
```

The program verifies each source ID and answer. Each catalog has a refund policy and an unrelated
shipping passage. The application adds citations from the retrieved IDs. The generator receives
one selected passage. This small counterfactual test checks whether changing the evidence changes
the answer. It cannot establish general accuracy. Adding unrelated passages can change this
model's answer, so evaluate context selection separately for your corpus.

### Test a local Qdrant server

To exercise the HTTP path, run a disposable server in another terminal. Choose an unused
loopback port. This example uses Docker and [Qdrant 1.21.0](https://qdrant.tech/documentation/search/search/#handle-errors-per-query)
for per-query errors.

```bash
docker run --rm -p 127.0.0.1:6333:6333 --tmpfs /qdrant/storage --tmpfs /qdrant/snapshots \
  -e QDRANT__TELEMETRY_DISABLED=true qdrant/qdrant:v1.21.0
```

In the original terminal, repeat the demo against that test server.

```bash
uv run --no-sync python -m examples.recipes.local_rag \
  --model-dir "$MODEL_DIR" --generator-dir "$GENERATOR_DIR" --qdrant-port 6333
```

Expect the same four citations. The server demo creates a unique collection, adds keyword
indexes on `scope` and `catalog` before ingestion and deletes the collection on exit
after a confirmed creation. Interrupting the process may leave data behind. Stop the disposable
server with Ctrl+C. Use the default in-memory mode for a run without network access.

## Decide where to batch

| Stage | Example behavior | Production decision |
| --- | --- | --- |
| Index | Encode the known document list directly. | For large inputs, use [bounded maps](bulk-processing.md) or [durable vector handoff](durable-embeddings.md). For documents that change, use the [incremental index](rag-index.md). |
| Admit | One grouped batcher per worker. | Authenticate first. Bind credentials, model, preprocessing, dimension, index and trusted access policy. |
| Embed | Collapse identical token sequences within a scope and dispatch. | Keep query and document modes distinct. Treat token IDs as sensitive input. |
| Search | Forward the ready list to Qdrant without another collection window. | Preserve every filter and top-k, inspect each error and reject ambiguous result mapping. |
| Answer | Resolve the top hit against the authorized source table. Generate a separate response for each caller. | Enforce authorization again when reading source text. Handle missing evidence explicitly and never share generated text based on a prefix. |

The CPU example uses fixed input sizes, two scopes and four tasks. The [encoder](../examples/recipes/minilm.py)
rejects rows over 256 tokens including special tokens. The [generator](../examples/recipes/flan_t5.py)
limits prompts to 512 tokens and stops after 32 decoding steps. Synchronous model work runs in
threads. Cancelling a caller cannot interrupt inference already running. A long-lived service
should own its [worker capacity and shutdown sequence](operations.md). The example uses
`asyncio.run` to join its default executor at exit.

## Connect a hosted encoder

The [OpenAI recipe](openai-embeddings.md) provides a direct `embed_many` method. Pass it into
the retrieval manager so search owns the only collection window. A live client can incur
charges. Provide an application-owned SDK client with explicit timeouts and retry policy.
Use a collection indexed with the same model and preprocessing. **MiniLM token IDs and stored
vectors are incompatible with OpenAI embeddings.** Re-tokenize source text and rebuild the
index when switching embedding spaces.

```python
from async_batcher.openai import OpenAIEmbeddings
from async_batcher.qdrant import retrieval_groups


def make_searches(openai_client, vector_client, collection):
    encoder = OpenAIEmbeddings(client=openai_client, model="text-embedding-3-small", dimensions=512)
    return retrieval_groups(
        client=vector_client,
        collection=collection,
        embed_many=encoder.embed_many,
        dimensions=encoder.dimensions,
        max_batch_size=encoder.max_rows,
        max_input_tokens=encoder.max_input_tokens,
        max_batch_cost=encoder.max_total_tokens,
    )
```

Use the returned manager in an `async with` block inside the lifetime of both clients.
See [Qdrant service wiring](qdrant-retrieval.md#borrow-a-client-and-an-encoder) for per-caller
submission and [provider policy](provider-policy.md) for rate limits. An already assembled list
can go straight to a compatible backend. Compare with bounded concurrent calls and a native
list using the [embedding benchmark](../benchmarks/EMBEDDINGS.md) before tuning a collection window.
