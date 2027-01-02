# Should you batch?

Async Batcher is for one situation: **many callers each hold one item, and the service they call is
cheaper with several items at once.** It collects the items, makes one call, and returns each result
to its caller.

```text
request 1 ─┐                                        ┌─> result 1
request 2 ─┼─> queue ─> one call for [1, 2, 3] ─────┼─> result 2
request 3 ─┘   (limits: count, cost, wait)          └─> result 3
```

If you are not in that situation, something simpler is usually better.

## Choose the simplest tool that fits

| Your situation | Use |
| --- | --- |
| Your code already holds the whole list | The service's list call, directly |
| The service takes one item per call, such as live chat | `asyncio.gather` with a semaphore. To share rate limits, [shared capacity](shared-capacity.md) |
| Requests rarely overlap | Plain calls. A batcher only adds its wait |
| Callers ask for the same thing at the same moment | [Coalescing](coalescing.md), with or without batching |
| The model server already groups requests, such as vLLM or Text Embeddings Inference | Call it directly, and measure before adding a batcher |
| Results can wait for hours | The provider's batch API. See [recoverable batch jobs](durable-jobs.md) |
| Work must survive a crash | A durable queue or workflow engine. A batcher can run inside its worker |
| **Independent callers, and a bulk call that costs less per item** | **A batcher** |
| A long file or stream | A batcher with a [bounded map](bulk-processing.md) |

## Check that it can help

Batching saves something only if a call has a fixed cost: a network round trip, a transaction, a
request quota, or a model pass that handles eight rows almost as fast as one. Ask three questions:

1. **Is the bulk call cheaper?** Time one call with 1 item and one with 16. If 16 items take about 16
   times as long, batching saves no time. It can still save requests against a quota.
2. **Do requests overlap?** At 10 requests per second and 20 ms per call, most do not.
3. **Can items share a call?** Items for different tenants, models or credentials may have to be
   [kept apart](grouped-batching.md), which makes batches smaller. So do more application processes, because
   each has its own batcher.

Providers that charge by token charge the same for a list call. There, batching saves requests, not tokens.

## What to expect

These medians come from a [simulated comparison](../benchmarks/REPLAY.md) where a call takes 20 ms plus
0.5 ms per item, four calls can run at once, and the batcher waits up to 5 ms. They show the effect of waiting and grouping, not the
speed of a real service.

| Traffic | Single calls, p95 | Batched, p95 | Calls saved |
| --- | ---: | ---: | ---: |
| 2 requests per second | 20.5 ms | 25.5 ms | 1% |
| 100 requests per second | 30.1 ms | 26.5 ms | 33% |
| Bursts of 64 | 328 ms | 36 ms | 97% |
| 1,000 requests per second, more than single calls can handle | 3,923 ms | 30.5 ms | 84% |

Sparse traffic loses. Traffic that overloads single calls gains most.

## Measure your own traffic

Record when requests arrive and how large they are, without their content. The
[replay tool](replay.md) then compares single calls, ready lists and batching on that recording, and
says so if batching does not help:

```bash
python -m async_batcher.replay generate burst --requests 500 --output traffic.jsonl
python -m async_batcher.replay compare traffic.jsonl --fixed 0.02 --per-item 0.0005 --table
```

Replace the generated file with your recording, and the two costs with your timings from question 1.
The replay tool is new in 0.4.0.

## Start small

1. Wrap the bulk function you have with [`from_callable`](functions.md).
2. Set `max_queue_time=0`. Under load, items still gather while earlier calls run, and quiet traffic
   waits for nothing. Add a few milliseconds only if `sweep` or your metrics show a gain.
3. Set `max_batch_size` to what the service accepts, and a [cost budget](cost-aware-batching.md) if
   item sizes vary.
4. Set a finite `max_queue_size`, and decide what callers get when it is full.
5. Watch batch sizes and queue wait with [statistics](observability.md). If most batches hold one
   item, remove the batcher.

Flask, Django and other threaded applications need [one extra step](synchronous-code.md).
