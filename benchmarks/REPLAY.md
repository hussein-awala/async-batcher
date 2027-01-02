# Simulated policy comparison

When does batching help, and when does it cost more than it saves? This experiment runs the
[replay tool](../docs/replay.md) on ten traffic shapes. **Every number is simulated.** The real
batchers run on a virtual clock against a service that only sleeps, so the results show
queueing and grouping. They do not predict the speed of a provider, a model or this library.

## Reproduce

```bash
uv sync --locked --no-default-groups --python 3.11
uv run --no-sync python -m benchmarks.replay_policies --output /tmp/replay-policies.json
```

No services, credentials or optional packages are needed. Equal code and options give equal
numbers. The [committed data](results/2027-01-02-replay-policies.json) comes from the
defaults: 1,000 requests, seeds 0 to 4, batches of up to 32 and a 5 ms window. The
[tests](test_replay_policies.py) run a small version without latency thresholds.

## Workloads

Each policy may run four calls at once. A call takes 20 ms plus 0.5 ms per row, except where noted.
Values are medians over the five seeds.

| Traffic | Arrivals |
| --- | --- |
| sparse | 2 requests per second |
| steady | 100 per second |
| overload | 1,000 per second, five times what single calls can handle |
| burst | 64 at once, 100 per second on average |
| agent fan-out | Agents send 8 requests at once for 3 rounds, 50 per second on average |
| mixed lengths | 60 per second, one in eight is 16 times longer. One call at a time takes 2 ms plus 0.05 ms per padded token, as on one local model |
| repeated inputs | The bursts above, where three requests in four repeat a recent one |
| slow calls | 100 per second, one request in 50 takes a second |
| throttling | 100 per second. The service accepts 120 calls per minute and refuses the rest. Nothing retries |
| cancellations | 250 per second. Every caller leaves after 50 ms |

## Results

| Traffic | Policy | p50 ms | p95 ms | Calls | Unanswered |
| --- | --- | ---: | ---: | ---: | ---: |
| sparse | `single` | 20.5 | 20.5 | 1000 | 0 |
| | `ready_lists` | 20.5 | 20.5 | 1000 | 0 |
| | `dynamic` | 25.5 | 25.5 | 990 | 0 |
| steady | `single` | 20.5 | 30.1 | 1000 | 0 |
| | `ready_lists` | 20.5 | 30.1 | 1000 | 0 |
| | `dynamic` | 25.5 | 26.5 | 667 | 0 |
| overload | `single` | 2,067.8 | 3,922.7 | 1000 | 0 |
| | `ready_lists` | 2,067.8 | 3,922.7 | 1000 | 0 |
| | `dynamic` | 26.6 | 30.5 | 159 | 0 |
| burst | `single` | 164.0 | 328.0 | 1000 | 0 |
| | `ready_lists` | 36.0 | 36.0 | 32 | 0 |
| | `dynamic` | 36.0 | 36.0 | 32 | 0 |
| agent fan-out | `single` | 41.0 | 80.2 | 1000 | 0 |
| | `ready_lists` | 24.0 | 24.0 | 125 | 0 |
| | `dynamic` | 29.0 | 30.5 | 121 | 0 |
| mixed lengths | `single` | 2.8 | 15.2 | 1000 | 0 |
| | `ready_lists` | 2.8 | 15.2 | 1000 | 0 |
| | `dynamic` | 7.8 | 42.0 | 725 | 0 |
| | `length_groups` | 7.8 | 19.8 | 806 | 0 |
| repeated inputs | `single` | 164.0 | 328.0 | 1000 | 0 |
| | `ready_lists` | 36.0 | 36.0 | 32 | 0 |
| | `dynamic` | 36.0 | 36.0 | 32 | 0 |
| | `shared_duplicates` | 34.5 | 38.0 | 16 | 0 |
| slow calls | `single` | 101.4 | 221.5 | 1000 | 0 |
| | `ready_lists` | 101.4 | 221.5 | 1000 | 0 |
| | `dynamic` | 25.5 | 37.8 | 633 | 0 |
| throttling | `single` | 20.5 | 26.0 | 1000 | 880 |
| | `ready_lists` | 20.5 | 26.0 | 1000 | 880 |
| | `dynamic` | 25.5 | 26.5 | 667 | 820 |
| cancellations | `single` | 42.0 | 49.3 | 1000 | 560 |
| | `ready_lists` | 42.0 | 49.3 | 1000 | 560 |
| | `dynamic` | 25.5 | 27.0 | 450 | 0 |

"Unanswered" counts refused and abandoned requests. Latency covers answered requests only.

## Where batching loses

- **Sparse traffic:** the 5 ms window is added to almost every request and saves 1% of calls.
- **Steady traffic below capacity:** median latency rises from 20.5 to 25.5 ms. The tail improves
  slightly and a third of calls are saved.
- **Mixed lengths:** padding makes p95 almost three times worse than single calls. Length groups
  recover most of it, yet single calls remain faster at this rate.
- **Requests already in a list:** sending the list directly is as good as batching for bursts, and
  5 ms faster for agents.

## Where it helps

- **Overload:** single calls fall further and further behind. Batches absorb the same traffic.
- **Impatient callers:** with single calls, more than half of the callers leave before their answer.
- **Slow calls:** one slow request occupies a slot. Batching leaves the other slots enough room, but
  requests that share its call also wait for it.
- **Call limits:** batching answers more requests per allowed call. A 5 ms window is far too
  short for this limit, and most requests still fail. Use the replay `sweep` to find a longer one.
- **Repeated inputs:** sharing halves the calls again, with a slightly longer tail.

## Limits

The service formula assumes that bulk calls are cheaper than separate ones. Yours may not be: see
the [local model measurement](EMBEDDINGS.md). Processor time of the application and the batcher is
not included. Real traffic mixes these shapes, so record your own before choosing settings.
