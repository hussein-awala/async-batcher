# Submit independent prompts to Claude Message Batches

Use this [repository recipe](../examples/recipes/claude_batch_jobs.py) for deferred evaluations,
classification or extraction with Claude. The
[Message Batches API](https://platform.claude.com/docs/en/build-with-claude/batch-processing) charges
half the standard token price and finishes within 24 hours or expires the remaining requests.
The [SQLite journal](durable-jobs.md) lets another process resume polling after a restart.

## Run the offline exercise

The tests run the real async SDK against an in-memory transport and temporary SQLite databases.
They need no credentials and make no network requests.

```bash
uv sync --locked --no-default-groups --group test --group ai-test --python 3.11
uv run --no-sync python -m pytest tests/provider_recipes/test_claude_batch_jobs.py -v
```

## Connect a workspace

The following example makes **paid remote requests** when you run it with `submit`. Save it at the
repository root as `run_claude_jobs.py`. Configure `ANTHROPIC_API_KEY` and `CLAUDE_MODEL`. Batches
belong to the key's workspace, so give the recipe a stable label for that workspace.

```python
import asyncio
import json
import os
import sys
from pathlib import Path

from anthropic import AsyncAnthropic

from examples.recipes.claude_batch_jobs import ClaudeBatchJobs
from examples.recipes.durable_jobs import DurableJobs, JobIdentity, Row


async def main(action):
    model = os.environ["CLAUDE_MODEL"]
    jobs = DurableJobs(Path("evaluations.sqlite"))
    key = "triage-01"
    async with AsyncAnthropic() as client:
        provider = ClaudeBatchJobs(client, workspace="evaluations")
        if action == "submit":
            rows = [
                Row(
                    row_id,
                    json.dumps(
                        {
                            "model": model,
                            "max_tokens": 4096,
                            "system": "Classify as delivery or billing. Return one word.",
                            "messages": [{"role": "user", "content": text}],
                        }
                    ),
                )
                for row_id, text in [("t1", "Parcel delayed"), ("t2", "Double charge")]
            ]
            await jobs.submit(key, JobIdentity("anthropic:evaluations", model, "v1"), rows, provider)
        elif action == "poll":
            if await jobs.poll(key, provider):
                for outcome in await jobs.results(key):
                    print(outcome.row_id, outcome.status)
        elif action == "find":
            print(await jobs.find(key, provider))
        elif action == "reconcile":
            await jobs.reconcile(key, os.environ["VERIFIED_BATCH_ID"], provider)
        elif action != "status":
            raise ValueError("Choose submit, status, poll, find or reconcile")
        print(await jobs.status(key))


if __name__ == "__main__":
    asyncio.run(main(sys.argv[1]))
```

Run `submit` once, then `poll` on a schedule with a bounded delay. A successful row's `value` is the
JSON message, including usage. Thinking counts toward `max_tokens`, so leave room for it.
The recipe validates request shape only. Claude checks the parameters while the batch runs, so test
one request with the Messages API first.

## Recover a submission

| What happened | Journal state | Next action |
| --- | --- | --- |
| Refused create, such as HTTP 401 or 429 | `unknown` with `refusal_status` | Reconcile a matching batch, or release the attempt after independent confirmation. |
| Timeout, conflict, 5xx, cancellation or crash | `unknown` | A batch may exist. Find it and reconcile. |
| Receipt saved | `accepted` | Poll. Any invalid read leaves the attempt open. |

Claude takes the requests in the create call itself, with no upload before it. The automatic
[`SubmissionRejected` release](durable-jobs.md#correct-a-rejected-upload) therefore never applies.
After an HTTP 400, 401, 403, 404, 413, 422 or 429, `ClaudeBatchError` exposes the `status_code` and
`status.refusal_status` records it, but the job stays `unknown`. The code alone does not prove that no
batch exists, and neither does an empty batch list. Once Anthropic independently confirms that this
attempt created nothing, an authorized operator can
[release it](durable-jobs.md#confirm-a-refused-creation) and submit again under the same job ID.

A Message Batch has no metadata field and does not return its requests. The recipe therefore puts
the journal's random attempt ID in every `custom_id`. Only the results contain those IDs, so
**`reconcile` works once the batch has ended** and fails while it is still running.
[`find`](durable-jobs.md#find-a-lost-job) lists the workspace's batches created since the intent, keeps those
with the same request count and reads the first result of each ended one. Running candidates appear in
`possible`. Search again after they end, which can take up to 24 hours. Then set `VERIFIED_BATCH_ID` to
the `remote_id` and reconcile. A wrong candidate is rejected. Your row IDs stay local.

Each ended candidate costs two requests. In a workspace with many batches of the same size, the search
can exceed its 180-second limit and raise. The job then stays `unknown`.

## Read the outcomes

- `success`: Claude finished with `end_turn` or `stop_sequence`.
- `expired`: the request did not run within 24 hours.
- `failed`: the request errored, was cancelled, was refused or hit `max_tokens`. Anthropic documents
  errored, cancelled and expired requests as unbilled. Refused and truncated answers can be billed.

Every request must have exactly one result, and the totals must match the batch's own counts.
Otherwise the poll fails without saving partial results. Retry selected rows with the journal's
explicit [retry operation](durable-jobs.md#review-and-retry-selected-rows).

## Limits and ownership

The recipe accepts `model`, `max_tokens`, `messages`, `system` and `output_config`, ending with a user
message. Tools, streaming and fallbacks are outside this example. It caps a batch at 1,000 rows and
5 MiB, and results at 16 MiB, well below the provider's limits. Results stay available for 29 days.

The application owns the client, authorization, budget and scheduling. The recipe disables SDK
retries, because a repeated create can submit the work twice. The journal stores prompts and answers
in plaintext, so protect it and its backups. Message Batches are not eligible for zero data retention.
