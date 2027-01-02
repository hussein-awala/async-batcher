# Prompt cache benchmark

Several callers ask different questions about one long document at the same moment. Each question is its
own request, and the provider can reuse the document only after a first request has written it to the
cache. This benchmark compares four ways to handle that burst on OpenAI Responses and Claude Messages.

| Strategy | What happens |
| --- | --- |
| `no_shared_prefix` | Control. Each question has its own document of the same size, sent at once |
| `independent` | All questions share a document and are sent at once |
| `first_request` | One real question goes first. The others wait until its output begins |
| `prewarm` | One extra request writes the cache without an answer. The callers share it through [`CoalescingBatcher`](../docs/coalescing.md), then all questions are sent |

Questions are never merged, and every answer must be exactly the one code that its question asks for.

## Run the simulation

```bash
uv sync --locked --no-default-groups --group test --group ai-test --python 3.11
uv run --no-sync python -m benchmarks.prompt_cache --provider anthropic --output /tmp/claude-cache.json
uv run --no-sync python -m benchmarks.prompt_cache --provider openai --output /tmp/openai-cache.json
```

The requests are the real formats, sent to an in-memory provider on a virtual clock. A run takes seconds and
gives the same numbers every time. **All timing constants are invented**, one word counts as one token, and
the cache never misses by chance. Use this run to check the code and the arithmetic, not to predict speed.

Simulated medians for eight questions about a 4,007-word document, with list prices read on 2027-01-02:

| Strategy | Input tokens | Cache reads | Cache writes | Output tokens | Claude Opus 5.6 USD | GPT-6.2 Sol USD | First token | Total |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| `no_shared_prefix` | 32,160 | 0 | 32,056 | 160 | 0.1639 | 0.0820 | 0.91 s | 1.10 s |
| `independent` | 32,160 | 0 | 32,056 | 160 | 0.1639 | 0.0820 | 0.91 s | 1.10 s |
| `first_request` | 32,160 | 28,049 | 4,007 | 160 | 0.0293 | 0.0146 | 1.06 s | 1.25 s |
| `prewarm` | 36,168 | 32,056 | 4,007 | 160 | 0.0301 | 0.0150 | 1.05 s | 1.24 s |

Two things follow from the price lists and the documented cache rule, whatever the speed:

- A simultaneous burst can pay the cache-write price for every copy, which is more than sending the document
  uncached.
- Letting one real question go first costs slightly less than a prewarm, because it adds no request.

A prewarm can still pay off in waiting time when it runs before the questions arrive. Each trial records
`prewarm_seconds`, so you can subtract it from `prewarm` times to estimate that case.

## Read the JSON

`evidence` is `simulated` or `live`. Each trial has its summary and every request with its start, first
visible text, finish, outcome and four separate counts: uncached input (`ordinary`), cache `read`, cache
`written` and `output`. Times start when the burst arrives, so they include waiting for the first request
or the prewarm. Costs include failed requests that reported their final usage. `unknown_usage` counts
requests that did not, such as an interrupted stream, and their cost is missing from the total.

## Live runs

**`--live` sends paid requests.** It reads `OPENAI_API_KEY` or `ANTHROPIC_API_KEY` and refuses to start unless
`--max-cost` covers a worst case: one token per byte, no cache reads and full outputs. It also stops when a
request does not report its usage. Lower `--burst`, `--rules` and `--repetitions` for a first try, and keep
the document above the model's minimum: 512 tokens for Claude Opus 5.6 and 1,024 for GPT-5.6 and later.

Every trial uses a new document, so earlier trials cannot warm it. Check the current
[Claude](https://platform.claude.com/docs/en/build-with-claude/prompt-caching) and
[OpenAI](https://developers.openai.com/api/docs/guides/prompt-caching) caching rules and pass `--prices` if
the built-in ones are out of date.

No live run has been made yet. These points need one:

- Whether OpenAI makes an entry readable when the first output begins. Its guide does not say, and the
  simulation assumes it does, as Claude documents.
- How often requests miss the cache. OpenAI can send traffic above about 15 requests per minute for one
  prefix to another machine.
- Real times, which also depend on thinking before the first visible text.
