# Batching in front of local models

Two questions, answered with real models on a CPU:

1. Does a batcher help in front of a server that already batches? **Barely, except under overload.**
2. Does it help to rerank concurrent queries together? **Only when passages differ in length.**

All numbers are **local** measurements from one shared cloud virtual machine. Treat small differences as
noise, and measure on your own hardware before deciding.

## Text Embeddings Inference

[Text Embeddings Inference](https://huggingface.co/docs/text-embeddings-inference/index) (TEI) queues
requests and batches them by token count inside the server. The [harness](tei_embeddings.py)
replays fixed arrivals with the [replay tool](../docs/replay.md) through five policies:

- `direct_64` and `direct_8` send one text per HTTP call, with at most 64 or 8 calls at once.
- `ready_lists` sends texts that arrive together as one list, for bursts only.
- `batcher` and `batcher_5ms` use `AsyncBatcher` with up to 32 texts per call, 8 calls at once, and a
  wait window of 0 or 5 ms.

| Traffic | Arrivals during 3 seconds |
| --- | --- |
| sparse | 5 per second |
| burst | 32 at once, every second |
| steady | 100 per second |
| overload | 600 per second, more than this server can handle |
| mixed lengths | 50 per second, where one text in four has 64 words instead of 8 |

Values are medians of five repetitions in shuffled order. The range shows the lowest and highest p95.

| Traffic | Policy | p50 ms | p95 ms (range) | HTTP calls | Server batches | Unanswered |
| --- | --- | ---: | ---: | ---: | ---: | ---: |
| sparse | `batcher` | 10.9 | 14.1 (13 to 16) | 15 | 15 | 0 |
| sparse | `batcher_5ms` | 16.1 | 19.1 (19 to 22) | 14 | 14 | 0 |
| sparse | `direct_64` | 11.0 | 15.1 (13 to 16) | 15 | 15 | 0 |
| sparse | `direct_8` | 11.4 | 13.7 (13 to 16) | 15 | 15 | 0 |
| burst | `batcher` | 83.3 | 95.1 (86 to 114) | 3 | 15 | 0 |
| burst | `batcher_5ms` | 88.1 | 102.5 (89 to 112) | 3 | 15 | 0 |
| burst | `direct_64` | 77.2 | 114.8 (102 to 155) | 96 | 18 | 0 |
| burst | `direct_8` | 82.9 | 127.9 (108 to 136) | 96 | 42 | 0 |
| burst | `ready_lists` | 89.9 | 105.6 (88 to 120) | 3 | 15 | 0 |
| steady | `batcher` | 10.0 | 16.8 (16 to 20) | 279 | 282 | 0 |
| steady | `batcher_5ms` | 16.2 | 22.9 (21 to 30) | 203 | 227 | 0 |
| steady | `direct_64` | 9.1 | 17.3 (16 to 18) | 300 | 292 | 0 |
| steady | `direct_8` | 9.0 | 16.7 (15 to 31) | 300 | 291 | 0 |
| overload | `batcher` | 548.9 | 973.0 (965 to 1,193) | 104 | 229 | 0 |
| overload | `batcher_5ms` | 678.4 | 1,265.1 (1,044 to 2,713) | 89 | 227 | 0 |
| overload | `direct_64` | 815.6 | 1,605.2 (1,261 to 2,227) | 1800 | 228 | 0 |
| overload | `direct_8` | 1,479.3 | 2,677.5 (2,378 to 3,562) | 1800 | 754 | 0 |
| mixed lengths | `batcher` | 12.9 | 68.6 (58 to 112) | 146 | 139 | 0 |
| mixed lengths | `batcher_5ms` | 22.4 | 132.3 (82 to 208) | 120 | 116 | 0 |
| mixed lengths | `direct_64` | 14.1 | 101.9 (71 to 194) | 150 | 137 | 0 |
| mixed lengths | `direct_8` | 13.7 | 82.4 (63 to 95) | 150 | 139 | 0 |

What this shows:

- **The server already batches.** Under overload, it ran about 228 model batches with or without the
  batcher. Its own limit for this CPU backend is 8 texts per batch.
- **At normal load a batcher changes nothing useful.** With no wait window, sparse and steady latency
  match direct calls. A 5 ms window adds 5 to 7 ms to the median.
- **Under overload it lowered p95 from 1,605 to 973 ms**, and the ranges do not overlap. It sent 104 HTTP
  calls instead of 1,800. The likely reason is less request handling on the two processors that also run
  the model, which this experiment did not isolate. The server was still overloaded.
- **Too few direct calls starve the server.** With 8 calls at once it could not fill its batches and
  was slowest under overload.
- **Bursts and mixed lengths are inconclusive.** Most ranges overlap.

So send requests directly, and allow enough of them at once. Put a batcher in front of TEI for what the
server does not offer, such as admission limits or keeping tenants apart, not for speed.

This covers `/embed` only. TEI's `/rerank` takes one query per call, so a batcher cannot merge queries.

### Reproduce

The image that Hugging Face publishes on `ghcr.io` was not reachable from the test machine. These results use
[the image for Google Cloud](https://huggingface.co/docs/google-cloud/containers/available) with TEI **1.6.0**,
an older release. Newer versions may behave differently.

```bash
MODEL_DIR=$(mktemp -d)
model=https://huggingface.co/sentence-transformers/all-MiniLM-L6-v2/resolve/1110a243fdf4706b3f48f1d95db1a4f5529b4d41
mkdir "$MODEL_DIR/onnx" "$MODEL_DIR/1_Pooling"
for file in config.json tokenizer.json tokenizer_config.json special_tokens_map.json \
  sentence_bert_config.json config_sentence_transformers.json modules.json vocab.txt \
  1_Pooling/config.json onnx/model.onnx; do
  curl -fL "$model/$file" -o "$MODEL_DIR/$file"
done

image=gcr.io/deeplearning-platform-release/huggingface-text-embeddings-inference-cpu.1-6
digest=sha256:f17a1b236d3adbef412195a9f20b0a23c5e32d9d0666b2887eae9c868ad39a12
docker run --rm --detach --name tei --cpuset-cpus 0,1 --publish 127.0.0.1:8080:80 \
  --volume "$MODEL_DIR:/model:ro" --entrypoint text-embeddings-router \
  "$image@$digest" --model-id /model --port 80 --hostname 0.0.0.0

uv sync --locked --group ai-test --python 3.11
taskset -c 2,3 uv run --no-sync python -m benchmarks.tei_embeddings --output /tmp/tei-embeddings.json
docker stop tei
```

The server and the client each had two of the machine's four virtual processors (Intel Xeon, 2.1 GHz).
Before measuring, the harness checks that a list returns the same vectors as single requests.
The [committed data](results/2027-01-02-tei-embeddings.json) has every trial.

## Local reranking

Each query already brings its own list of candidates, so the model never scores one pair at a time.
The [harness](local_rerank.py) scores 8 queries with 10 candidates each, either one query per call or
all 80 pairs together. Both use the [reranker recipe](../docs/reranking.md#run-a-local-cross-encoder), which sorts the
pairs of a call by length and runs 8 at a time. Passages have 40 words, or a mix of 15, 40 and 120.

| Passages | Calls | Median ms | Fastest | Slowest |
| --- | --- | ---: | ---: | ---: |
| similar lengths | queries together | 710 | 591 | 749 |
| similar lengths | one query per call | 718 | 668 | 905 |
| mixed lengths | queries together | 997 | 892 | 1156 |
| mixed lengths | one query per call | 1610 | 1431 | 1996 |

Values cover ten repetitions in alternating order, for all 80 pairs, on two virtual processors.

- **Similar lengths:** no real difference. Each query's candidates already fill the model's batches.
- **Mixed lengths:** scoring together took 38% less time, because pairs from different queries with similar
  lengths can share a model run and need less padding.

This measures total work, not the latency of one query. The first query in a shared call waits for
the others. Scores were the same either way, up to rounding.

```bash
uv sync --locked --group ai-local --python 3.11
taskset -c 2,3 uv run --no-sync python -m benchmarks.local_rerank \
  --model-dir "$RERANKER_DIR" --output /tmp/local-rerank.json
```

The guide explains how to fill `RERANKER_DIR`. The [committed data](results/2027-01-02-local-rerank.json) has
every trial. The [tests](test_local_inference.py) check both harnesses without a model or server, and set no
speed thresholds.
