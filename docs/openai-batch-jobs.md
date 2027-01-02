# Submit independent prompts to OpenAI Batch

Use this [repository recipe](../examples/recipes/openai_batch_jobs.py) for deferred evaluations,
classification or extraction. Each input gets its own `POST /v1/responses` request and `custom_id`.
The [OpenAI Batch API](https://developers.openai.com/api/docs/guides/batch) runs the job remotely
within a 24-hour window. A job can expire with partial results. The
[SQLite journal](durable-jobs.md) lets another process resume polling after a restart.

## Run the offline exercise

From the repository root, run the real async SDK against an in-memory HTTP transport and temporary
SQLite databases. This uses synthetic replies with no credentials, network requests or provider fees.

```bash
uv sync --locked --no-default-groups --group test --group ai-test --python 3.11
uv run --no-sync python -m pytest tests/provider_recipes/test_openai_batch_jobs.py -v
```

The exercise inspects the multipart upload, simulates an upload rejection and a lost create
acknowledgement, rejects a different input file and restores out-of-order results. It also retries
one selected expired row.

## Connect a project

The following example makes **paid remote requests** when you run it with `submit`. Save it at the
repository root as `run_jobs.py`. Configure `OPENAI_API_KEY`, `OPENAI_PROJECT_ID` and
`BATCH_MODEL` for one authorized project and a Batch-compatible model. Prefer a pinned model ID.
Use an application-owned directory with restricted access for the journal.

```python
import asyncio
import json
import os
import sys
from pathlib import Path

from openai import AsyncOpenAI

from examples.recipes.durable_jobs import DurableJobs, JobIdentity, Row
from examples.recipes.openai_batch_jobs import OpenAIBatchJobs


async def main(action):
    project = os.environ["OPENAI_PROJECT_ID"]
    model = os.environ["BATCH_MODEL"]
    jobs = DurableJobs(Path("evaluations.sqlite"))
    key = "triage-01"
    async with AsyncOpenAI(project=project) as client:
        provider = OpenAIBatchJobs(client)
        if action == "submit":
            identity = JobIdentity(f"openai:{project}", model, "triage-v1")
            rows = [
                Row(
                    row_id,
                    json.dumps(
                        {
                            "model": model,
                            "instructions": "Classify as delivery or billing. Return one word.",
                            "input": text,
                            "max_output_tokens": 256,
                            "store": False,
                        }
                    ),
                )
                for row_id, text in [("t1", "Parcel delayed"), ("t2", "Double charge")]
            ]
            await jobs.submit(key, identity, rows, provider)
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

Run `uv run --no-sync python run_jobs.py submit` once. Run the same command with `poll` later.
Each poll checks once. Schedule subsequent polls with a bounded delay and backoff. A successful
row's `value` contains the JSON response body, including usage and output items. Inspect the content
for refusals and validate your expected answer before consuming it. The recipe prints only metadata.

## Recover and reconcile

- **Rejected upload.** If the file upload fails before a job creation call, the transport
  raises [`SubmissionRejected`](durable-jobs.md#correct-a-rejected-upload). Its `operation`
  and optional `status_code` identify failures such as HTTP 401 without including provider
  response bodies. The journal releases the matching, unaccepted reservation. Fix the cause,
  then explicitly repeat the original submit or selective retry. This includes an upload timeout
  when the transport can confirm it never reached creation. An orphaned file may remain.
- **Unknown.** An intent exists without a confirmed receipt. A timeout, cancellation or process
  failure may have happened before or after the paid request. Once creation may have begun, even
  HTTP 401 or a malformed acknowledgement preserves this intent. A `BatchJobError` on submission
  includes the operation and HTTP status when available. Use
  [`find`](durable-jobs.md#find-a-lost-job) to search the project's batches for the matching
  `attempt_id` and `fingerprint` metadata. It works while the batch is still running. Set
  `VERIFIED_BATCH_ID` to its `remote_id` and run `reconcile`. If no unique match exists, investigate
  manually. Creating a replacement may charge twice.
- **Independently confirmed refusal.** If the provider confirms that the specific
  attempt created no batch and `status.refusal_status` is set, an operator can
  [release that attempt](durable-jobs.md#confirm-a-refused-creation) with the matching
  attempt ID, fingerprint and evidence reference. This leaves any uploaded file in place.
  Correct the problem before explicitly resubmitting. Never release based on a 401 or 429 alone.
- **Accepted.** Poll the saved ID. Recovery and terminal reads verify the project, ID, endpoint,
  window, metadata, model when present, and exact [uploaded file bytes](https://developers.openai.com/api/reference/python/resources/files/methods/content).
  When OpenAI reports `request_counts.completed`, it must match the number of output file rows.
  Error file rows do not count toward that total. A count mismatch, unavailable file, unknown
  status, malformed response or duplicate or foreign row ID stops the read without committing
  partial results. The attempt stays accepted, keeping potentially billed rows out of retries.
  Restore access or investigate before polling again.
- **Complete.** Both output and error files are joined by `custom_id`. Only completed Responses
  bodies with HTTP 200 become successes. Incomplete responses and request errors become failures.
  A file validation failure with no result files fails all rows. Explicit `batch_expired` rows
  become expired. Unreported rows, including those from cancelled jobs, become missing.
  A missing outcome does not prove a request was free. Review charges and the provider record
  before using the journal's explicit retry operation.

## Limits and ownership

The application owns the SDK client, project authorization, scheduling, budget and file cleanup.
Use one trusted endpoint and project per scope. The transport disables SDK retries on its borrowed
client view, sets a 60-second SDK timeout and applies a 180-second deadline per operation. Disable
any lower-level retries on uploads and creates. Cancelling a local task cannot revoke a remote job.

This example accepts a text `input`, the exact `model`, and optional text `instructions`, boolean
`store` and integer `max_output_tokens` of [at least 16](https://developers.openai.com/api/reference/python/resources/responses/methods/create).
Use opaque IDs of 1–128 ASCII letters, digits,
underscores or hyphens. The journal allows 1,000 rows and a 4 MiB input manifest. The transport caps
JSONL uploads at 5 MiB and combined result files at 16 MiB. The journal separately limits encoded
outcomes to 16 MiB, including JSON escaping. Files are processed in memory. Split larger workloads
before submitting and allow room for output expansion. A larger result requires separate recovery.
The [provider's limits](https://developers.openai.com/api/reference/python/resources/batches/methods/create)
and per-model quotas also apply.

### Check result size before paying

`DurableJobs` checks each new submission or selective retry before recording the intent or
uploading files. The transport emits `ResultSizeWarning` if any row omits `max_output_tokens`
or a rough estimate reaches 16 MiB. It allows 8 KiB per response for metadata plus 16 bytes per
requested output token. For example, 1,000 rows at 1,024 tokens each trigger the warning.
Actual response sizes depend on tokenization, metadata and JSON escaping. A smaller estimate
cannot guarantee that a result will fit.

The warning normally lets submission proceed. To reject these jobs before any remote call, set
this filter at application startup. You can then reduce output limits or split the job and submit
again. Polling and recovery never run this preflight, so stricter settings cannot block retrieval.

```python
import warnings

from examples.recipes.openai_batch_jobs import ResultSizeWarning

warnings.simplefilter("error", ResultSizeWarning)
```

### Protect stored data

Treat the database, backups, prompts, model output and provider files as sensitive. The journal
stores input and successful responses in plaintext. Keep SDK and HTTP debug logging disabled.
`store: false` on a Responses request does not delete batch files. Retain the input until recovery
and polling finish, and track orphaned uploads after failures. OpenAI documents a default
[30-day expiry for batch input files](https://developers.openai.com/api/reference/python/resources/files/methods/create).
Apply your retention policy to all local and remote copies.
