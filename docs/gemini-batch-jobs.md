# Submit independent prompts to Gemini Batch

Use this [repository recipe](../examples/recipes/gemini_batch_jobs.py) for deferred evaluations,
classification or extraction with Gemini. The [Batch API](https://ai.google.dev/gemini-api/docs/batch-api)
runs the requests remotely, and a job that runs or waits for more than 48 hours expires. The
[SQLite journal](durable-jobs.md) lets another process resume polling after a restart.

The recipe calls the REST API through HTTPX2, so it needs no Google SDK. It has been tested only against
**simulated replies** built from Google's API reference, not against the hosted service.

## Run the offline exercise

The tests use an in-memory transport and temporary SQLite databases. They need no credentials and make
no network requests.

```bash
uv sync --locked --no-default-groups --group test --group ai-test --python 3.11
uv run --no-sync python -m pytest tests/provider_recipes/test_gemini_batch_jobs.py -v
```

## Connect a project

The following example makes **paid remote requests** when you run it with `submit`. Save it at the
repository root as `run_gemini_jobs.py`. Configure `GEMINI_API_KEY` and `GEMINI_MODEL`, without the
`models/` prefix. Give the recipe a stable label for the Google Cloud project that owns the key.

```python
import asyncio
import json
import os
import sys
from pathlib import Path

import httpx2

from examples.recipes.durable_jobs import DurableJobs, JobIdentity, Row
from examples.recipes.gemini_batch_jobs import GeminiBatchJobs


async def main(action):
    model = os.environ["GEMINI_MODEL"]
    jobs = DurableJobs(Path("evaluations.sqlite"))
    key = "triage-01"
    async with httpx2.AsyncClient(
        base_url="https://generativelanguage.googleapis.com",
        headers={"x-goog-api-key": os.environ["GEMINI_API_KEY"]},
    ) as client:
        provider = GeminiBatchJobs(client, project="evaluations")
        if action == "submit":
            rows = [
                Row(
                    row_id,
                    json.dumps(
                        {
                            "systemInstruction": {
                                "parts": [{"text": "Classify as delivery or billing. Return one word."}]
                            },
                            "contents": [{"role": "user", "parts": [{"text": text}]}],
                            "generationConfig": {"maxOutputTokens": 4096},
                        }
                    ),
                )
                for row_id, text in [("t1", "Parcel delayed"), ("t2", "Double charge")]
            ]
            await jobs.submit(key, JobIdentity("gemini:evaluations", model, "v1"), rows, provider)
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
JSON response for that row, including its candidate and usage.

## Recover a submission

Google documents that creating a batch is **not idempotent**. Sending the same request twice creates two
jobs. The recipe therefore sends one create, and any failure leaves the job `unknown`. Requests travel in
the create call itself, so the automatic
[`SubmissionRejected` release](durable-jobs.md#correct-a-rejected-upload) never applies.

The recipe sets the batch's display name to the journal's attempt ID and fingerprint.
[`find`](durable-jobs.md#find-a-lost-job) searches the project's batches for that name, including batches
that are still running. Set `VERIFIED_BATCH_ID` to the `remote_id` it returns, such as `batches/abc123`,
and run `reconcile`. An empty search does not prove that no batch exists. Never submit again because of it.

Reconciliation checks the name, the model and the request count when Gemini reports them. It cannot
compare the submitted prompts, because the recipe does not rely on Gemini returning them. Polling later
requires the attempt ID in the key of every result.

A refused create, such as HTTP 401 or 429, sets `status.refusal_status` and stays `unknown`. An authorized
operator can [release it](durable-jobs.md#confirm-a-refused-creation) with independent confirmation.

## Read the outcomes

- `success`: one candidate that finished with `STOP`.
- `expired`: the batch expired without results.
- `failed`: the request errored, the prompt was blocked, the answer was truncated or filtered, or the
  batch failed or was cancelled without results. Blocked and truncated answers can be billed.
- `missing`: the batch was cancelled, failed or expired with partial results, and this row had none.

Results are matched by key, not by position. An unknown, repeated or absent key in a successful batch
fails the poll without saving partial results.

## Limits and ownership

The recipe accepts `contents`, `systemInstruction` and `generationConfig`, ending with a user turn. Tools,
cached content, file input and Vertex AI are outside this example. It caps a batch at 1,000 rows and
5 MiB, below Gemini's 20 MB limit for inline requests. Results are limited to 16 MiB. A listing page over
32 MiB makes `find` raise, which could happen if the listing includes the output of many large batches.
Google keeps results for six weeks.

The application owns the client, its API key, authorization, budget and scheduling. Keep the key in the
`x-goog-api-key` header, not in the URL. Do not add a retrying HTTP transport, because a repeated create
can pay twice. The journal stores prompts and answers in plaintext, so protect it and its backups.
