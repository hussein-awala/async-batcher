# Replay your traffic

Batching helps some traffic and slows down the rest. The replay tool sends a recording of your
arrivals through the real `AsyncBatcher` and reports latency, queue wait and service calls, so
you can compare settings before changing your application. It uses only the standard library.

!!! note "Available from 0.4.0"
    `async_batcher.replay` is not part of 0.3.x. Until 0.4.0 is released, install from the repository.

```bash
python -m async_batcher.replay generate burst --requests 500 --output traffic.jsonl
python -m async_batcher.replay compare traffic.jsonl --concurrency 4 --table
python -m async_batcher.replay sweep traffic.jsonl --concurrency 4 --target-p95 0.1 --table
python -m async_batcher.replay run traffic.jsonl --max-batch-size 16 --max-queue-time 0.005
```

- `compare` shows whether batching helps at all, next to single calls and ready-made lists.
- `sweep` tries a range of settings and suggests one.
- `run` measures a single policy in detail.

All three print JSON. Add `--table` to the first two for a readable summary.

## Simulated and real runs

| | Simulated (default) | Real (`--call`) |
| --- | --- | --- |
| Service | A cost formula that only sleeps | Your own async bulk function |
| Clock | Virtual: an hour of traffic takes seconds | Real time |
| Results | Identical for the same input and settings | Vary between runs |
| Good for | Comparing settings and worker counts | Checking the formula against your service |

A simulation shows how requests queue and group. It does not predict your service's speed, and
does not include the CPU time of your application or of the batcher. Measure a few real calls
first, then give the formula matching numbers.

## Record traffic

A traffic file has one JSON object per line. It holds no prompt text, and **unknown fields are
refused** so that content cannot slip in. Error messages name the line, never its content.

| Field | Meaning | Default |
| --- | --- | --- |
| `at` | Arrival time in seconds, from any fixed origin. A Unix timestamp works. Required | |
| `tenant` | Who sent the request | none |
| `group` | Requests may share a call only if their group is equal, such as the model name | none |
| `size` | Work in the request, normally its token count | `1` |
| `key` | Duplicate key. Equal keys within one tenant and group could share a result | none |
| `service_time` | Measured seconds for this request in a call of its own | none |
| `failed` | `true` if the service rejected the request | `false` |
| `cancel_after` | Seconds after arrival when the caller gave up | none |

Labels can have at most 256 characters. Lines can be in any order.

```json
{"at": 1767369600.12, "tenant": "t-4f1a", "group": "model-a", "size": 212, "key": "9c1e0b"}
{"at": 1767369600.15, "tenant": "t-77b0", "group": "model-a", "size": 18, "service_time": 0.031}
```

Write one line where your application receives a request:

```python
import hashlib
import hmac
import json
import secrets
import time

recording_secret = secrets.token_bytes(32)  # Create once per recording and then forget it.


def label(text: str) -> str:
    return hmac.new(recording_secret, text.encode(), hashlib.sha256).hexdigest()[:16]


def traffic_line(tenant: str, model: str, prompt: str, tokens: int) -> str:
    return json.dumps(
        {
            "at": time.time(),
            "tenant": label(tenant),
            "group": model,
            "size": tokens,
            "key": label(prompt),
        }
    )
```

A plain hash of a short prompt can be guessed by hashing likely prompts. The random secret
prevents that. Several processes need the same secret if their duplicates should match.
Reports repeat tenant labels, so use pseudonyms for those too.

## Generate traffic

`generate` creates the four common shapes. The same options and seed give the same file.

| Shape | Arrivals | Default rate |
| --- | --- | --- |
| `sparse` | Independent requests that rarely overlap | 2 per second |
| `steady` | Independent requests that often overlap | 100 per second |
| `burst` | `--burst-size` requests at once, at regular intervals | 100 per second |
| `fanout` | Agents that start at random times and send `--fan-out` requests at once for several `--rounds` | 50 per second |

`--tenants`, `--groups`, `--sizes`, `--duplicate-share` and `--failure-share` add variety. Repeat
a size to make it more likely: `--sizes 16 16 16 512` makes one request in four long.

Arrival times are fixed in advance. A slow service does not delay later arrivals, including an
agent's next round. This exposes overload that a loop waiting for each answer would hide.

## Describe the service

A simulated call takes `fixed + per_item * rows + per_token * tokens` seconds.

| Option | Meaning | Default |
| --- | --- | --- |
| `--fixed` | Seconds per call, however small | `0.02` |
| `--per-item` | Seconds per row | `0.0005` |
| `--per-token` | Seconds per unit of `size` | `0` |
| `--padded` | Charge every row for the longest row, as in local model inference | off |
| `--max-concurrent` | Calls the service runs at once, across all workers. Others wait | no limit |

A recorded `service_time` replaces the formula for that request alone. In a larger call, the
slowest member sets the part that does not grow with rows or tokens. This is an assumption:
single-request timings cannot show how your service handles a batch.

`--calls-per-minute` limits the calls accepted in any 60 seconds. Requests in other calls fail at
once, and nothing retries them. This shows how much traffic a limited service can answer with and
without batching.

## Find out whether batching helps

`compare` simulates up to five policies. Each may run `--concurrency` calls at once per worker, so
differences come from grouping alone.

| Policy | What it does |
| --- | --- |
| `single` | One call per request. This is the baseline |
| `ready_lists` | One call for requests that arrive at the same instant, without waiting. An application that already holds a list can do this without a batcher |
| `dynamic` | `AsyncBatcher`, or `GroupedBatcher` if the traffic has groups |
| `length_groups` | Separate batches for sizes up to 8, 16, 32 and so on, so padding stays below half of a call. Needs more than one size |
| `shared_duplicates` | `dynamic` with [`CoalescingBatcher`](coalescing.md): a request joins an equal one still in progress. Needs repeated keys |

Here are 500 steady requests at 300 per second, with four calls at once and the default service:

```text
   policy       batch  window  p50 ms  p95 ms  calls  mean size  lost
   single           1           488.1   883.0    500        1.0     0
   ready_lists     32           488.1   883.0    500        1.0     0
*  dynamic         32   10 ms    29.0    33.0    126        4.0     0

Batching helps: it lowers latency. dynamic (max_batch_size=32, max_queue_time=0.01): 33.0 ms p95, 126 calls instead of 500. Single calls: 883.0 ms p95.
```

`lost` counts requests without an answer, whatever the reason. The advice compares against single
calls and can be negative. It ignores differences below 5%:

- **Batching does not help here:** requests rarely overlap. A wait window only adds latency.
- **It only saves calls:** latency is no better. Batch only if calls are limited or paid for.
- **Send the list directly:** requests already arrive together, and waiting for more gains nothing.

The [published comparison](../benchmarks/REPLAY.md) covers ten traffic shapes, including those where
batching loses.

## Choose settings with a sweep

`sweep` simulates every pair of `--batch-sizes` and `--queue-times`. What it suggests depends on
whether you give a latency target:

- With `--target-p95 0.1`, the settings that make the fewest calls while p95 latency stays within 100 ms.
- Without a target, the lowest p95 latency, or fewer calls if their p95 is within 5% of it.

Settings that answer fewer requests are never suggested. Offer only batch sizes that your service
accepts. Concurrency stays fixed, because a simulated service without `--max-concurrent` always looks
better with more calls at once.

A suggestion fits one recording and one service formula. Simulate it on a recording from
another day, then confirm it with a real run.

## Choose the policy

The batching options have the same names and meanings as the
[`AsyncBatcher` settings](api.md), with the defaults shown in the report.
`--max-batch-tokens` limits the total `size` of a batch.

Traffic with groups uses [`GroupedBatcher`](grouped-batching.md), so that incompatible requests
never share a call. `--group-by length` also separates sizes at powers of two. Use `--group-by tenant`
to separate tenants instead, or `--group-by none` to ignore groups. With groups, limits such as
concurrency apply to each group. `--max-concurrent-calls` adds a limit across all groups of a worker,
through a [shared capacity](shared-capacity.md). A batch that waits for its turn keeps accepting requests.

`--share-duplicates` lets a request join one in progress with the same tenant, group and key.

`--workers` simulates several application processes. Arrivals go to each in turn, and each has
its own batcher, because batchers cannot be shared between processes. More workers mean smaller
batches for the same traffic.

## Replay against your own service

Pass an async function that takes a list of arrivals and returns one result for each, in order.
Build the request from `size` and `key`, since the recording has no content:

```python
# my_service.py
from async_batcher.replay import Arrival


async def embed(batch: list[Arrival]) -> list[object]:
    texts = ["word " * int(item.size) for item in batch]
    return await my_client.embed(texts)  # Replace with your bulk call.
```

```bash
python -m async_batcher.replay run traffic.jsonl --call my_service:embed
```

This makes real calls, which can cost money, and takes as long as the recording. Try the first
lines of the file before all of it. Recorded failures and service times are ignored.
Workers share one process in a real run, so they show how batches split and not how extra
processors help.

## Read the report

| Field | Meaning |
| --- | --- |
| `succeeded`, `failed`, `rejected`, `cancelled` | How requests ended. Rejected means a full queue or too many groups |
| `errors` | Failures and rejections by exception type, without messages |
| `latency_seconds` | Scheduled arrival to result, for successful requests only |
| `queue_wait_seconds` | Scheduled arrival to the start of the request's call |
| `call_seconds` | Duration of calls, including a wait for `--max-concurrent` |
| `throughput_per_second` | Successful requests divided by the time from first arrival to last result |
| `calls`, `rows` | Calls made and requests sent in them |
| `tokens`, `padded_tokens` | Total size sent, and the total if every row were as long as its batch's longest |
| `batches` | Mean and largest size, share of the size limit used (`fill`), and a count per size |
| `shared` | Requests answered from another request's call |
| `max_concurrent_calls` | Most calls in progress at once, across workers |
| `max_start_delay_seconds` | How late the tool itself submitted a request. Large values make a real run unreliable |
| `tenants` | Requests, successes and latency for each tenant |

Latency covers successful requests only. A policy that rejects half of its traffic can look
fast, so read the outcome counts first. `report_version` changes if the layout does.

## Use it from Python

```python
from async_batcher import AsyncBatcher
from async_batcher.replay import Policy, ServiceModel, dynamic_batches, generate_traffic, simulate

traffic = generate_traffic("steady", requests=1000, rate=200, seed=1)
service = ServiceModel(fixed=0.02, per_item=0.0005)
policies = [
    dynamic_batches(max_queue_time=0),
    dynamic_batches(max_queue_time=0.02),
    Policy("custom", lambda call: AsyncBatcher.from_callable(call, max_batch_size=8)),
]
for policy in policies:
    report = simulate(traffic, policy, service=service)
    print(policy.name, report.calls, report.latency_seconds)
```

A `Policy` is a name and a function. The function receives the bulk call and returns an async
context manager that provides `process(arrival)`. Every batcher in this package qualifies. It must
pass on the arrival objects that it received. `compare()` and `sweep()` return the reports with
the suggestion and the advice. `replay()` is the real-time version of `simulate()`:
await it with your own bulk function as the third argument.

Simulated policies can use any asyncio primitive. Threads raise an error, because the virtual
clock cannot see that a thread is still working.
