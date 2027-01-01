# Local MiniLM embedding benchmark

When do fewer model calls mean less work? A long question can force a whole batch
to use more padding. Four simultaneous requests for the same question can share a
vector. This experiment separates both effects and measures caller latency.

## Run locally

From the repository root, follow [the local model setup](../docs/ai-retrieval.md#use-a-local-model)
to obtain the pinned tokenizer and ONNX files. Set `MODEL_DIR` to that directory. The
[encoder](../examples/recipes/minilm.py) checks both file digests before loading the model.
The benchmark uses synthetic questions and never contacts a hosted model.

```bash
uv sync --locked --group ai-local --python 3.11
results=$(mktemp -d)
uv run --no-sync python -m benchmarks.embeddings \
  --model-dir "$MODEL_DIR" --repetitions 5 --seed 2027 \
  --output "$results/embeddings.json"
```

Use one repetition for a smoke run. Each run requires a new output file. For publishable
results use a clean, committed checkout on an idle machine, keep the output outside it,
and record CPU model, power settings and concurrent load alongside the JSON.

CI runs the [correctness tests](test_embeddings.py) using a standard-library fake encoder.
To run them from a checkout with Python 3.11 or later, use
`python -m unittest benchmarks.test_embeddings`. They require no model files or optional
packages and impose no speed thresholds.

## Workloads and controls

The benchmark tokenizes all inputs in advance. It warms one shared CPU session with
single requests and lists, then shuffles the 18 cases for each repetition. Each case
uses a fresh set of batchers. A new wave starts only after the previous wave completes.

| Workload | Arrivals | Comparison to make |
| --- | --- | --- |
| `isolated` | 32 requests one at a time | Check how much a collection delay costs when there is no overlap. |
| `uniform` | Four waves of 16 distinct short questions | Compare dynamic grouping with direct calls and known lists. |
| `mixed` | Four waves of 16, with one longer question per eight | Compare arrival order against two length groups. |
| `repeated` | Four waves of 16, each with four questions repeated four times | Compare in-flight sharing against ordinary batching and deduplicating a ready list. |

Each trial allows one active encoder call unless explicitly marked `parallel_2`.
The same two-worker thread pool serves every case, and the same session uses two
intra-op threads and one inter-op thread. The policies have different information
and concurrency limits.

- `single` encodes one question per call. `parallel_2` permits two such calls concurrently.
- `native` splits a ready wave into chunks of eight. `native_unique` removes duplicates
  from the known wave, encodes the four remaining rows and restores the original order.
- `dynamic` and `wait_2ms` collect at most eight rows, with a collection window of zero
  or two milliseconds. Even with zero wait, several rows can already be queued.
- `grouped` separates inputs of up to 16 tokens from those of 17–64 tokens. Both groups
  share a single encoder permit. Each child charges its bucket ceiling per row against
  a 512-position budget and retains the eight-row cap.
- `shared` wraps `dynamic` with `CoalescingBatcher`. Exact token IDs suffice as the key here
  because the experiment has one model, configuration and authorization scope. Completed
  results are never cached.

## Interpret the results

The JSON contains source and environment metadata, model revision and checksums, input
lengths, actual trial order and the following per-trial measurements.

- `requests_per_second` divides completed callers by elapsed time across the waves.
  Timing includes task scheduling, collection, queueing and model inference. It excludes
  tokenization, warmup, cleanup and comparison against reference vectors.
- `raw_latency_ms` records time from the start of each wave until each answer is ready,
  in completion order. Native chunks return as they complete. The console reports medians
  across repetitions, including the median of per-trial p95 values.
- `calls`, `encoded_rows` and `batch_shapes` distinguish model invocations from input rows.
  `padded_positions` sums row count times the longest actual token length in each call.
  This is a work proxy. It cannot predict GPU memory or provider billing.
- `min_cosine` reports the worst match to an individually encoded reference. The run
  rejects misrouted or malformed results, nonfinite or zero norms and cosine similarity
  below 0.99999. A trial has a 120-second cooperative timeout. Cleanup still waits for
  running inference threads.

Inspect all repetitions and report losses as well as improvements. These closed-loop
waves cannot establish production capacity under steady arrivals. The experiment
excludes vector search, network I/O, remote model fees and retrieval quality.
