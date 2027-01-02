# Recover provider jobs after a lost reply

A provider may accept and bill a job even when the caller never receives its ID.
The [durable jobs recipe](../examples/recipes/durable_jobs.py) reserves a local job ID
**before** making that call. A restart can check the existing job, recover its receipt
and save out-of-order results without creating another job.

This is a standard-library application recipe in the source checkout. It runs independently
of the in-memory batcher and is outside the installed package. Use it for work that can wait
for a remote job, such as evaluations or document classification. For live requests, see
[query retrieval](ai-retrieval.md). For replaying vector writes after saving embeddings,
see [durable embeddings](durable-embeddings.md).

## Try a lost acknowledgement offline

From a [recipe checkout](installation.md#run-the-repository-recipes), run the demo and checks.

```bash
uv sync --locked --python 3.11
uv run --no-sync python -m examples.recipes.durable_jobs
uv run --no-sync python -m pytest tests/core/test_durable_jobs.py -q
```

The demo uses a temporary SQLite file. Its in-memory service accepts one job, loses
the create reply, then finds and verifies the remote job after the local client
reopens. It uppercases text and deliberately expires one row. Only that row goes
into the second job. No network, credentials or model calls are involved.

```text
After restart: unknown
Initial outcomes: ['success', 'expired']
Final outcomes: ['success', 'success']
```

The tests also terminate a worker process immediately before sending a request and
after a simulated acceptance. Both leave the same durable state. Silence from the
provider cannot tell you which happened.

## Choose a stable identity

Use one database file shared by every worker responsible for a logical job. Keep the
same job ID across scheduler retries. Authorize the job and its provider account in
your application before using this client. Give each row a stable ID within the job.
The first intent binds the exact provider scope, model, revision, ordered IDs and
payload strings to the job ID. Include the prompt template version and any material
configuration in the revision or payload. Reformatting a JSON string changes its identity.

The following functions show the boundary between submitting once and resuming later.
Supply your own provider and paths. A real submission can incur charges.

```python
from examples.recipes.durable_jobs import DurableJobs


async def begin(path, job_id, identity, rows, provider):
    return await DurableJobs(path).submit(job_id, identity, rows, provider)


async def resume(path, job_id, provider, verified_remote_id=None):
    jobs = DurableJobs(path)
    status = await jobs.status(job_id)
    if status.state == "unknown":
        if verified_remote_id is None:
            raise RuntimeError("Investigate the provider receipt before continuing")
        await jobs.reconcile(job_id, verified_remote_id, provider)
    if not await jobs.poll(job_id, provider):
        return None
    return await jobs.results(job_id)
```

Calling `status` for an absent job raises `KeyError`. While an intent exists,
repeating `submit` for the same ID raises `RuntimeError` even if the body matches.
Changed inputs raise `ValueError`. Neither case submits again. A new job ID or
a different database bypasses this protection.

## Correct a rejected upload

A trusted transport can signal `SubmissionRejected` when an upload fails **before
any job creation request**. For example, an invalid key may cause an HTTP 401 on
the file upload. The exception exposes `operation` and an optional `status_code`
without including provider messages. Correct the credentials before trying again.

- The journal removes only the matching reservation if it still has no receipt
  or outcomes. A concurrently attached receipt blocks removal. In that case,
  inspect the saved job before acting.
- After an initial rejection, `status` raises `KeyError` unless another worker has
  since reserved the ID. The original identity binding was removed too. Reuse
  the same job ID and manifest when explicitly repeating `submit`.
- After a rejected selective retry, the previous results and attempt ID are
  still current. Repeat `retry` with that ID in `after`. A released reservation
  consumes no attempt budget. Bound repeated upload attempts in your application.

An upload may have stored a file even though no job was created. Track orphaned
files separately. If a worker crashes or is cancelled before the rejection can
be recorded, check the journal on restart. A remaining `unknown` intent still
requires investigation. Never infer a safe rollback from an HTTP status alone.

## Decide what to do on restart

| Latest state | Evidence on disk | Next action |
| --- | --- | --- |
| `unknown` | Committed intent without a verified receipt. A caller could still be submitting. | Check with the submitting worker and provider. Use `find` to search, and `reconcile` only for a uniquely matched remote job. |
| `accepted` | Verified remote job ID and immutable attempt metadata. | Call `poll` once per scheduled check. Apply a delay and deadline appropriate for the provider. |
| `complete` | Terminal outcomes committed in one SQLite transaction. | Read `results` locally. Inspect unsuccessful rows before deciding on a new paid attempt. |

Each attempt has a random attempt ID and a SHA-256 fingerprint of the ordered input
manifest and job identity. A reader can inspect both with `status`. During reconciliation
the provider must verify the selected remote ID in the correct account and compare the
actual submitted input with the stored attempt. A fingerprint alone does not establish
authenticity. The client checks the returned ID, attempt ID and fingerprint and prevents
a remote ID from being attached to two jobs in the same provider scope.

If the provider cannot verify what happened, **keep the intent unresolved**.
This can block progress even after a crash before any network call. The recipe
has no timeout that forgets an intent or automatically resubmits it.
Cancellation also leaves the remote side effect uncertain. A local worker thread may
finish committing after its caller is cancelled.

## Find a lost job

`find` searches the provider's job listing for an `unknown` submission. It only reads. It never
attaches, submits or releases anything, so a person or your own code still decides what to do.

```python
async def recover(jobs, job_id, provider):
    lookup = await jobs.find(job_id, provider)
    if lookup.remote_id is None:
        return lookup  # Look again later or ask a person. Do not submit again.
    await jobs.reconcile(job_id, lookup.remote_id, provider)
```

`remote_id` is set only when exactly one job carries this attempt ID and fingerprint and the search
reached the end of the listing. `reconcile` then verifies that job again before saving its ID.

| `Lookup` | Meaning | Next action |
| --- | --- | --- |
| One of `matches`, `complete` | The job was found | Reconcile it. |
| Several `matches` | The same attempt was created more than once, for example by a retrying proxy | A person chooses which job to keep and cancels the other. Both may be billed. |
| Only `possible` | Jobs look alike but cannot be identified yet | Look again once they end. Otherwise ask a person. |
| Nothing | **Not proof that no job exists.** The listing may lag, or the worker may still be submitting | Look again later, then ask a person. |
| `complete` is false | The search stopped after 10,000 jobs | Ask a person. |

An unreadable listing raises an error instead of returning an empty `Lookup`.
What identifies a job depends on the provider.

| Provider | Identified by | Found while running | Requests |
| --- | --- | --- | --- |
| [OpenAI](openai-batch-jobs.md) | Attempt ID and fingerprint in the batch metadata | Yes | One per 100 batches in the project |
| [Gemini](gemini-batch-jobs.md) | Attempt ID and fingerprint in the display name | Yes | One per 100 batches in the project |
| [Claude](claude-batch-jobs.md) | Attempt ID in each request ID, visible only in the results | **No, only after the batch ends** | One per 1,000 recent batches, plus two for each ended batch of the same size |

The journal saves the time of each intent. Claude lists the newest batches first, so its search stops
at batches created 15 minutes before the intent. That allowance covers clocks that disagree. OpenAI and
Gemini document no order, so those searches read the whole listing. Attempts saved by an older version
of this recipe have no time and can still be searched.

### What the crash experiment shows

These results come from **simulated providers on localhost**, not hosted APIs. A real worker process
is killed after the simulated provider accepts the job and before the ID is saved.

| Situation | OpenAI | Gemini | Claude |
| --- | --- | --- | --- |
| Killed after acceptance, job running | Found 10 of 10 | Found 10 of 10 | 0 of 10, listed as `possible` |
| Killed after acceptance, job ended | Found 10 of 10 | Found 10 of 10 | Found 10 of 10 |
| Killed before the create | Nothing, 10 of 10 | Nothing, 10 of 10 | Nothing, 10 of 10 |
| Two lost jobs with identical rows | Told apart | Told apart | Told apart once ended |
| Same attempt created twice | Two matches | Two matches | Two matches |
| 2,500 newer jobs in the account | Found, 26 requests | Found, 26 requests | Found, 5 requests |
| 100 newer jobs of the same size | Found, 2 requests | Found, 2 requests | Found, 203 requests |
| Listing does not show the job yet | Nothing, then found | Nothing, then found | Nothing, then found |

"Killed before the create" and "listing does not show the job yet" give the same answer. That is why
an empty search never releases a job. How long a hosted listing can lag has not been measured.
Repeat the experiment offline with the packages from the [OpenAI exercise](openai-batch-jobs.md#run-the-offline-exercise).

```bash
uv run --no-sync python -m tests.provider_recipes.lost_batch_jobs --trials 10
```

## Confirm a refused creation

An HTTP 400, 401, 403, 404, 413, 422 or 429 on submission can leave a refusal
code in `status.refusal_status`. The job stays `unknown`. **A status code, an empty
list of remote jobs or an invented ticket number cannot prove that no job was
created.** If the provider identifies a matching job, use `reconcile` instead.

Only an authorized operator with independent confirmation from the provider
that this exact attempt created no job may release it. Preserve the reviewed
attempt ID and fingerprint with that evidence. Supply the reference to the real
support case or audit record. Never invoke this from an automatic error handler.

```python
async def release_verified_refusal(jobs, job_id, reviewed, case_reference):
    await jobs.confirm_not_created(
        job_id,
        attempt_id=reviewed.attempt_id,
        fingerprint=reviewed.fingerprint,
        evidence_id=case_reference,
    )
```

The journal checks the latest attempt, its refusal marker and the absence of a
receipt or results in one transaction. Stale decisions and attached receipts block
release. Timeouts, conflicts, server failures and crashes before the marker commits
leave no eligible marker. SQLite keeps the job ID, attempt ID, fingerprint,
HTTP code, reference and confirmation
time in `job_refusals`. The reference must start with an ASCII letter or digit and
use up to 128 ASCII letters, digits, dots, underscores or hyphens. Keep secrets
and payloads out of it. The journal cannot verify external evidence itself.

As with a rejected upload, release frees the initial job ID or restores the
previous completed attempt after a refused retry. It never submits work.
A mistaken confirmation followed by resubmission can cause duplicate charges.

## Review and retry selected rows

A pending poll returns `False`. A terminal poll returns `True`, including for partial
failure. A malformed response, polling error or failed local commit leaves the job
available for another poll. Once complete, further polls read the local record.
The check applies to the attempt observed at the start of the poll. A subsequent
explicit retry can change the latest state.

Results are keyed by row ID and returned in the original order. Unknown or duplicate
IDs reject the entire response. A success must have a nonempty string value. Failures
and expirations have no value. Absent IDs in a terminal response become `missing`.
A missing or failed result can still represent paid work. A conflicting concurrent
terminal response raises an error and preserves the first committed result.

For example, after deciding it is safe to pay for another attempt on the expired
rows, select them explicitly. The provider receives only those original rows.

```python
async def retry_expired(jobs, job_id, provider):
    status = await jobs.status(job_id)
    results = await jobs.results(job_id)
    expired = [row.row_id for row in results if row.status == "expired"]
    if expired:
        return await jobs.retry(job_id, expired, provider, after=status.attempt_id, max_attempts=2)
```

Only `failed`, `expired` and `missing` rows are eligible. `after` must match the
latest completed attempt. Once the journal reserves a retry, it blocks competing
retries until the new attempt finishes or the reservation is released. The limit
applies to the entire job and includes the initial attempt. The default is two
recorded attempts. The caller can explicitly authorize up to eight.
Each retry starts in `unknown` and follows the same receipt and polling rules.
`results` requires the latest attempt to finish and retains earlier successful rows.

## Replay successful rows after a lost write acknowledgement

If a destination commits a write and then disconnects, reopen the same journal
and run this function again. Reading completed results makes no provider calls.

```python
async def replay(jobs, job_id, sink):
    for row in await jobs.results(job_id):
        if row.status == "success":
            await sink.put_if_absent_or_equal(job_id, row.row_id, row.value)
```

Your sink implements `put_if_absent_or_equal` as one atomic operation. Insert a
missing value, accept an identical replay and reject a conflicting value. Use
`(job_id, row_id)` within the destination's authorized scope. Attempt IDs change
on retry. The journal stores local outcomes only, so each replay visits every
successful row. Track delivery acknowledgements separately if needed.

## Bring a provider

See the [OpenAI Batch](openai-batch-jobs.md), [Claude Message Batches](claude-batch-jobs.md) and
[Gemini Batch](gemini-batch-jobs.md) transports for concrete integrations.
The application owns the client, credentials, deadlines and retry settings.
Keep the client open through outstanding operations. A provider implements four methods.

| Method | Contract |
| --- | --- |
| `validate(attempt)` | Synchronously check scope, payload and provider limits on a worker thread. Keep it pure and fast. A local rejection rolls back before the intent commits. |
| `await submit(attempt)` | Create once with automatic create retries disabled. Store the attempt ID and fingerprint as provider metadata. Return a verified `Receipt`. |
| `await inspect(remote_id, attempt)` | Verify the provider account, receipt metadata and real remote input. Do not create a job here. |
| `await poll(receipt, attempt)` | Return `None` while pending or a tuple of `Outcome` objects when terminal. Validate provider-specific shape and ownership. Raise on transport errors. |

Add `await find(attempt, since)` to support [lookups](#find-a-lost-job). Return a `Lookup`. Put a job in
`matches` only if it carries both the attempt ID and the fingerprint. `since` is a Unix time or `None`.
Raise if the listing cannot be read.

Raise `SubmissionRejected("upload", status_code)` only from `submit` when the
transport knows it never sent a job creation request. Use an HTTP error code
from 400 through 599 or `None`. Discard sensitive exception chains. Once creation
could have started, propagate a sanitized ordinary error to retain the intent.
Leave cancellation intact. The journal treats an integer `status_code` exposed by
`submit` as a creation response unless the error names a different `operation`.
For a failed follow-up read, omit the code or label the operation `"read"`.

## Storage and privacy limits

- Use a dedicated, local, file-backed SQLite database with working locks and durable
  storage. Transactions use `BEGIN IMMEDIATE`, a five-second SQLite lock timeout and
  `synchronous=FULL`. All SQLite work runs via `asyncio.to_thread`. No transaction
  spans an asynchronous provider call. Multiple local workers can race safely to
  reserve an attempt, but distributed leases and cross-database coordination are
  outside this example.
- One attempt accepts 1–1,000 rows, a 4 MiB encoded row list and up to 16 MiB of
  encoded outcomes. The journal encodes values as JSON strings, so escaping can
  increase size. Identifiers and identity fields are limited to 256 characters.
  Choose smaller limits for provider quotas, large model outputs or memory pressure.
  The example reads a job's history into memory. Split larger datasets into stable,
  independent jobs before submission.
- The journal stores **plaintext inputs and successful outputs**. Protect its
  directory, journal files and backups, control local access and define a retention
  policy. Preserve the journal through the entire replay window. Protect provider
  files separately. Avoid credentials and personal information in IDs, metadata,
  logs and exceptions. Redact provider errors before exposing them.
- No transaction spans the provider and SQLite. A lost receipt, an unavailable
  lookup, an expired output file or an unexpected paid retry may need manual
  investigation. Neither exactly-once billing nor external delivery is guaranteed.
