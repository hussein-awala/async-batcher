from __future__ import annotations

import asyncio
import json
import warnings
from dataclasses import replace
from email import policy
from email.parser import BytesParser
from types import SimpleNamespace

import pytest
import pytest_asyncio
from examples.recipes.durable_jobs import DurableJobs, JobIdentity, Row, SubmissionRejected

httpx2 = pytest.importorskip("httpx2")
openai = pytest.importorskip("openai")

from examples.recipes import openai_batch_jobs as transport  # noqa: E402
from examples.recipes.openai_batch_jobs import BatchJobError, OpenAIBatchJobs  # noqa: E402

IDENTITY = JobIdentity("openai:proj_test", "test-model", "v2")
REQUEST = {"model": "test-model", "input": "private text\n🌍", "max_output_tokens": 64, "store": False}
ROWS = tuple(Row(key, json.dumps(REQUEST)) for key in ("a", "b", "c", "d", "e"))


def success(key):
    body = {"id": f"resp_{key}", "object": "response", "status": "completed", "output": []}
    return {"custom_id": key, "response": {"status_code": 200, "body": body}, "error": None}


def jsonl(*rows):
    return b"".join((json.dumps(row) + "\n").encode() for row in rows)


class API:
    """Record actual SDK multipart uploads and JSON requests without a network connection."""

    def __init__(self):
        self.files = {}
        self.creates = []
        self.batch = {}
        self.posts = []
        self.upload_status = 200
        self.create_status = 200
        self.reject_before_creation = False

    async def handle(self, request):
        assert request.headers["OpenAI-Project"] == "proj_test"
        path = request.url.path
        if request.method == "POST":
            self.posts.append(path)
            assert request.headers["x-stainless-retry-count"] == "0"
            if path == "/v1/files":
                if self.upload_status != 200:
                    return httpx2.Response(
                        self.upload_status, json={"error": {"message": "sensitive details"}}
                    )
                header = f"Content-Type: {request.headers['content-type']}\r\n\r\n".encode()
                message = BytesParser(policy=policy.default).parsebytes(header + await request.aread())
                parts = {p.get_param("name", header="content-disposition"): p for p in message.iter_parts()}
                assert parts["purpose"].get_payload(decode=True) == b"batch"
                assert parts["file"].get_filename() == "requests.jsonl"
                self.files["file-input"] = parts["file"].get_payload(decode=True)
                return httpx2.Response(200, json={"id": "file-input", "purpose": "batch"})
            assert path == "/v1/batches"
            self.creates.append(json.loads(request.content))
            if self.reject_before_creation:
                return httpx2.Response(self.create_status, json={"error": {"message": "refused"}})
            self.batch = {
                **self.creates[-1],
                "id": f"batch_{len(self.creates)}",
                "object": "batch",
                "created_at": 1,
                "status": "validating",
            }
            if self.create_status != 200:
                return httpx2.Response(self.create_status, json={"error": {"message": "sensitive details"}})
        elif path.startswith("/v1/files/"):
            file_id = path.split("/")[3]
            assert path == f"/v1/files/{file_id}/content"
            if file_id not in self.files:
                return httpx2.Response(404, json={"error": {"message": "file expired"}})
            return httpx2.Response(200, content=self.files[file_id])
        else:
            assert path.startswith("/v1/batches/")
        return httpx2.Response(200, json=self.batch)


@pytest_asyncio.fixture
async def setup(tmp_path):
    api = API()
    http = httpx2.AsyncClient(transport=httpx2.MockTransport(api.handle), trust_env=False)
    async with openai.AsyncOpenAI(
        api_key="offline", base_url="https://example.invalid/v1", http_client=http, project="proj_test"
    ) as client:
        yield api, OpenAIBatchJobs(client), DurableJobs(tmp_path / "jobs.db")
        assert not client.is_closed()
        assert client.max_retries > 0


@pytest.mark.asyncio
async def test_restart_reverse_rows_partial_expiry_and_selected_retry(setup):
    api, provider, jobs = setup
    receipt = await jobs.submit("job", IDENTITY, ROWS, provider)
    assert api.creates == [
        {
            "endpoint": "/v1/responses",
            "completion_window": "24h",
            "input_file_id": "file-input",
            "metadata": {
                "project": "proj_test",
                "attempt_id": receipt.attempt_id,
                "fingerprint": receipt.fingerprint,
                "input_file_id": "file-input",
            },
        }
    ]
    assert [json.loads(line) for line in api.files["file-input"].splitlines()] == [
        {"custom_id": row.row_id, "method": "POST", "url": "/v1/responses", "body": REQUEST} for row in ROWS
    ]
    jobs = DurableJobs(jobs.path)
    for status in ("validating", "in_progress", "finalizing", "cancelling"):
        api.batch["status"] = status
        assert not await jobs.poll("job", provider)
    api.batch.update(
        status="expired",
        output_file_id="file-out",
        error_file_id="file-err",
        request_counts={"total": 5, "completed": 2, "failed": 2},
    )
    api.files["file-out"] = jsonl(success("c"), success("a"))
    api.files["file-err"] = jsonl(
        {"custom_id": "d", "error": {"code": "batch_expired"}, "response": None},
        {"custom_id": "b", "response": {"status_code": 429, "body": {"error": "private error"}}},
    )
    assert await jobs.poll("job", provider)
    outcomes = await jobs.results("job")
    assert [r.status for r in outcomes] == ["success", "failed", "success", "expired", "missing"]
    assert [json.loads(r.value)["id"] if r.value else None for r in outcomes] == [
        "resp_a",
        None,
        "resp_c",
        None,
        None,
    ]
    assert b"private error" not in jobs.path.read_bytes()
    api.upload_status = 401
    with pytest.raises(SubmissionRejected):
        await jobs.retry("job", ["d"], provider, after=receipt.attempt_id)
    assert await jobs.results("job") == outcomes
    api.upload_status = 200
    await jobs.retry("job", ["d"], provider, after=receipt.attempt_id)
    assert json.loads(api.files["file-input"])["custom_id"] == "d"
    api.batch.update(status="completed", output_file_id="file-out")
    api.files["file-out"] = jsonl(success("d"))
    assert await jobs.poll("job", provider)
    assert [r.status for r in await jobs.results("job")] == [
        "success",
        "failed",
        "success",
        "success",
        "missing",
    ]
    assert len(api.creates) == 2


@pytest.mark.asyncio
async def test_rejected_upload_allows_an_explicit_resubmission_with_the_same_id(setup, caplog):
    api, provider, jobs = setup
    api.upload_status = 401
    with pytest.raises(SubmissionRejected, match="upload.*401") as caught:
        await jobs.submit("job", IDENTITY, ROWS, provider)
    assert (caught.value.operation, caught.value.status_code) == ("upload", 401)
    assert caught.value.__context__ is None
    assert "sensitive details" not in str(caught.value) + caplog.text
    assert api.posts == ["/v1/files"]
    with pytest.raises(KeyError):
        await jobs.status("job")
    api.upload_status = 200
    await jobs.submit("job", IDENTITY, ROWS, provider)
    assert api.posts == ["/v1/files", "/v1/files", "/v1/batches"]
    assert (await jobs.status("job")).state == "accepted"


@pytest.mark.asyncio
@pytest.mark.parametrize("operation", ["upload", "create"])
async def test_timeout_reporting_depends_on_whether_creation_was_possible(setup, monkeypatch, operation):
    api, provider, jobs = setup

    async def timeout(**kwargs):
        raise TimeoutError("sensitive details")

    resource = provider._client.files if operation == "upload" else provider._client.batches
    monkeypatch.setattr(resource, "create", timeout)
    expected = SubmissionRejected if operation == "upload" else BatchJobError
    with pytest.raises(expected) as caught:
        await jobs.submit("job", IDENTITY, ROWS, provider)
    assert (caught.value.operation, caught.value.status_code) == (operation, None)
    assert caught.value.__context__ is None
    assert "sensitive details" not in str(caught.value)
    if operation == "upload":
        with pytest.raises(KeyError):
            await jobs.status("job")
    else:
        assert (await jobs.status("job")).state == "unknown"
    assert not api.creates


@pytest.mark.asyncio
@pytest.mark.parametrize("operation", ["upload", "create"])
async def test_submission_deadline_respects_the_create_boundary(setup, monkeypatch, operation):
    api, provider, jobs = setup
    deadline = asyncio.timeout(None)
    timer = SimpleNamespace(timeout=lambda seconds: deadline, to_thread=asyncio.to_thread)
    monkeypatch.setattr(transport, "asyncio", timer)

    async def expire(**kwargs):
        deadline.reschedule(asyncio.get_running_loop().time())
        await asyncio.Event().wait()

    resource = provider._client.files if operation == "upload" else provider._client.batches
    monkeypatch.setattr(resource, "create", expire)
    with pytest.raises(SubmissionRejected if operation == "upload" else BatchJobError):
        await jobs.submit("job", IDENTITY, ROWS, provider)
    if operation == "upload":
        with pytest.raises(KeyError):
            await jobs.status("job")
    else:
        assert (await jobs.status("job")).state == "unknown"
    assert not api.creates


@pytest.mark.asyncio
async def test_create_verification_failure_never_releases_the_reservation(setup, monkeypatch):
    api, provider, jobs = setup

    def fail_verification(*args):
        raise ValueError("sensitive details")

    monkeypatch.setattr(provider, "_verify", fail_verification)
    with pytest.raises(BatchJobError) as caught:
        await jobs.submit("job", IDENTITY, ROWS, provider)
    assert "sensitive details" not in str(caught.value)
    assert caught.value.__context__ is None
    assert (await jobs.status("job")).state == "unknown"
    with pytest.raises(RuntimeError):
        await jobs.submit("job", IDENTITY, ROWS, provider)
    assert len(api.creates) == 1


@pytest.mark.asyncio
@pytest.mark.parametrize("status", [401, 429])
async def test_confirmed_create_refusal_permits_explicit_resubmission_after_restart(setup, status):
    api, provider, jobs = setup
    api.reject_before_creation = True
    api.create_status = status
    with pytest.raises(BatchJobError):
        await jobs.submit("job", IDENTITY, ROWS, provider)
    jobs = DurableJobs(jobs.path)
    reviewed = await jobs.status("job")
    assert (reviewed.state, reviewed.refusal_status) == ("unknown", status)
    with pytest.raises(RuntimeError):
        await jobs.submit("job", IDENTITY, ROWS, provider)
    assert not api.batch
    await jobs.confirm_not_created(
        "job",
        attempt_id=reviewed.attempt_id,
        fingerprint=reviewed.fingerprint,
        evidence_id="provider-case-123",
    )
    assert api.posts == ["/v1/files", "/v1/batches"]
    api.reject_before_creation = False
    api.create_status = 200
    receipt = await jobs.submit("job", IDENTITY, ROWS, provider)
    assert receipt.attempt_id != reviewed.attempt_id
    assert (await jobs.status("job")).state == "accepted"
    assert len(api.creates) == 2


@pytest.mark.asyncio
@pytest.mark.parametrize("status", [401, 429, 503])
async def test_ambiguous_create_not_retried_and_recovery_checks_uploaded_bytes_and_identity(
    setup, caplog, status
):
    api, provider, jobs = setup
    api.create_status = status
    with pytest.raises(BatchJobError, match=f"create.*HTTP {status}") as caught:
        await jobs.submit("job", IDENTITY, ROWS, provider)
    assert (caught.value.operation, caught.value.status_code) == ("create", status)
    assert caught.value.__context__ is None
    assert "sensitive details" not in str(caught.value) + caplog.text
    assert "private text" not in caplog.text
    assert api.posts == ["/v1/files", "/v1/batches"]
    assert len(api.creates) == 1
    assert (await jobs.status("job")).state == "unknown"
    good = api.batch
    for change in (
        {"id": "batch_other"},
        {"model": "wrong-model"},
        {"endpoint": "/v1/chat/completions"},
        {"completion_window": "1h"},
        {"input_file_id": "file-other"},
        *({"metadata": {**good["metadata"], key: "wrong"}} for key in good["metadata"]),
    ):
        api.batch = {**good, **change}
        with pytest.raises(BatchJobError):
            await jobs.reconcile("job", "batch_1", provider)
    api.batch = good
    original = api.files["file-input"]
    api.files["file-input"] = original.replace(b"private", b"changed")
    with pytest.raises(BatchJobError):
        await jobs.reconcile("job", "batch_1", provider)
    assert (await jobs.status("job")).state == "unknown"
    api.files["file-input"] = original
    receipt = await DurableJobs(jobs.path).reconcile("job", "batch_1", provider)
    assert receipt.remote_id == "batch_1"
    assert (await jobs.status("job")).refusal_status is None
    assert len(api.creates) == 1
    api.batch.update(
        status="failed",
        errors={"data": [{"message": "sensitive details"}]},
        request_counts={"total": 0, "completed": 0, "failed": 0},
    )
    assert await jobs.poll("job", provider)
    assert all(r.status == "failed" and r.value is None for r in await jobs.results("job"))


@pytest.mark.asyncio
async def test_cancelled_batch_keeps_only_confirmed_successes_after_a_retried_read(setup):
    api, provider, jobs = setup
    await jobs.submit("job", IDENTITY, ROWS, provider)
    api.batch.update(
        status="cancelled",
        output_file_id="file-out",
        request_counts={"total": 5, "completed": 2, "failed": 0},
    )
    with pytest.raises(BatchJobError):
        await jobs.poll("job", provider)
    assert (await jobs.status("job")).state == "accepted"
    incomplete = success("b")
    incomplete["response"]["body"]["status"] = "incomplete"
    api.files["file-out"] = jsonl(incomplete, success("a"))
    assert await jobs.poll("job", provider)
    assert [r.status for r in await jobs.results("job")] == [
        "success",
        "failed",
        "missing",
        "missing",
        "missing",
    ]
    assert len(api.creates) == 1


@pytest.mark.asyncio
async def test_reported_completions_must_match_downloaded_output_before_a_retry(setup):
    api, provider, jobs = setup
    receipt = await jobs.submit("job", IDENTITY, ROWS[:2], provider)
    api.batch.update(status="completed", request_counts={"total": 2, "completed": 2, "failed": 0})
    for data in (None, jsonl(success("a"))):
        if data is not None:
            api.batch["output_file_id"] = "file-out"
            api.files["file-out"] = data
        with pytest.raises(BatchJobError):
            await jobs.poll("job", provider)
        assert (await jobs.status("job")).state == "accepted"
        with pytest.raises(RuntimeError):
            await jobs.retry("job", ["b"], provider, after=receipt.attempt_id)
    api.files["file-out"] = jsonl(success("b"), success("a"))
    assert await jobs.poll("job", provider)
    assert all(r.status == "success" for r in await jobs.results("job"))
    assert len(api.creates) == 1


@pytest.mark.asyncio
async def test_poll_rejects_malformed_or_mismatched_results_without_committing_partials(setup, monkeypatch):
    api, provider, jobs = setup
    await jobs.submit("job", IDENTITY, ROWS, provider)
    api.batch["status"] = "unexpected"
    with pytest.raises(BatchJobError):
        await jobs.poll("job", provider)
    api.batch.update(status="completed", output_file_id="file-out", error_file_id="file-err")
    api.files["file-out"] = jsonl(success("a"))
    for invalid in (
        jsonl({"custom_id": "a", "error": {"code": "duplicate"}}),
        jsonl(success("unknown")),
        jsonl({"custom_id": "b", "response": {"status_code": 200, "body": {}}}),
        jsonl({"custom_id": "b", "response": {"status_code": True}}),
        b'{"custom_id":"b","custom_id":"c","error":{"code":"unknown"}}\n',
        b"not-json\n",
    ):
        api.files["file-err"] = invalid
        with pytest.raises(BatchJobError):
            await jobs.poll("job", provider)
        assert (await jobs.status("job")).state == "accepted"
    monkeypatch.setattr(transport, "_RESULT_BYTES", len(api.files["file-out"]))
    with pytest.raises(BatchJobError):
        await jobs.poll("job", provider)
    assert (await jobs.status("job")).state == "accepted"
    assert len(api.creates) == 1


@pytest.mark.asyncio
async def test_preflight_has_no_remote_or_journal_side_effects(setup, monkeypatch):
    api, provider, jobs = setup
    for bad_body in (
        {"input": "no model"},
        {**REQUEST, "model": "other"},
        {**REQUEST, "input": []},
        {**REQUEST, "stream": True},
        {**REQUEST, "max_output_tokens": False},
        {**REQUEST, "max_output_tokens": 15},
        {**REQUEST, "max_output_tokens": float("inf")},
    ):
        with pytest.raises(ValueError):
            await jobs.submit("job", IDENTITY, [Row("id", json.dumps(bad_body))], provider)
    with pytest.raises(ValueError):
        await jobs.submit("job", replace(IDENTITY, provider="openai:other"), ROWS, provider)
    monkeypatch.setattr(transport, "_INPUT_BYTES", len(ROWS[0].payload))
    with pytest.raises(ValueError):
        await jobs.submit("job", IDENTITY, ROWS, provider)
    with pytest.raises(KeyError):
        await jobs.status("job")
    assert not api.files


@pytest.mark.asyncio
async def test_output_token_limit_can_be_omitted_or_set_to_the_minimum(setup):
    api, provider, jobs = setup
    body = {"model": IDENTITY.model, "input": "test"}
    rows = [Row("a", json.dumps(body)), Row("b", json.dumps({**body, "max_output_tokens": 16}))]
    with pytest.warns(transport.ResultSizeWarning, match="max_output_tokens"):
        await jobs.submit("job", IDENTITY, rows, provider)
    assert len(api.creates) == 1
    api.batch.update(status="completed", output_file_id="file-out")
    api.files["file-out"] = jsonl(success("b"), success("a"))
    with warnings.catch_warnings():
        warnings.simplefilter("error", transport.ResultSizeWarning)
        assert await jobs.poll("job", provider)


@pytest.mark.asyncio
@pytest.mark.parametrize("limit", [None, 1024])
async def test_strict_output_budget_fails_preflight_before_the_first_upload(setup, limit):
    api, provider, jobs = setup
    body = {"model": IDENTITY.model, "input": "private text"}
    if limit is not None:
        body["max_output_tokens"] = limit
    rows = [Row(str(i), json.dumps(body)) for i in range(1_000)]
    with warnings.catch_warnings():
        warnings.simplefilter("error", transport.ResultSizeWarning)
        with pytest.raises(transport.ResultSizeWarning, match="16 MiB") as caught:
            await jobs.submit("job", IDENTITY, rows, provider)
        assert "private text" not in str(caught.value)
        with pytest.raises(KeyError):
            await jobs.status("job")
        assert not api.posts
        await jobs.submit("job", IDENTITY, ROWS, provider)
        assert len(api.creates) == 1


@pytest.mark.asyncio
@pytest.mark.parametrize("operation", ["upload", "create"])
async def test_cancellation_keeps_unknown_intent(setup, monkeypatch, operation):
    api, provider, jobs = setup

    async def cancelled(**kwargs):
        raise asyncio.CancelledError

    resource = provider._client.files if operation == "upload" else provider._client.batches
    monkeypatch.setattr(resource, "create", cancelled)
    with pytest.raises(asyncio.CancelledError):
        await jobs.submit("job", IDENTITY, ROWS, provider)
    assert (await jobs.status("job")).state == "unknown"
    assert not api.creates
