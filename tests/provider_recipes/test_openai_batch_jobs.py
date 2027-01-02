from __future__ import annotations

import asyncio
import json
from dataclasses import replace
from email import policy
from email.parser import BytesParser

import pytest
import pytest_asyncio
from examples.recipes.durable_jobs import DurableJobs, JobIdentity, NotSubmitted, Row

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
        self.lose_reply = False
        self.reject = {}
        self.posts = []

    async def handle(self, request):
        assert request.headers["OpenAI-Project"] == "proj_test"
        path = request.url.path
        if request.method == "POST":
            self.posts.append(path)
            assert request.headers["x-stainless-retry-count"] == "0"
            if path in self.reject:
                return httpx2.Response(self.reject[path], json={"error": {"message": "sensitive details"}})
            if path == "/v1/files":
                header = f"Content-Type: {request.headers['content-type']}\r\n\r\n".encode()
                message = BytesParser(policy=policy.default).parsebytes(header + await request.aread())
                parts = {p.get_param("name", header="content-disposition"): p for p in message.iter_parts()}
                assert parts["purpose"].get_payload(decode=True) == b"batch"
                assert parts["file"].get_filename() == "requests.jsonl"
                self.files["file-input"] = parts["file"].get_payload(decode=True)
                return httpx2.Response(200, json={"id": "file-input", "purpose": "batch"})
            assert path == "/v1/batches"
            self.creates.append(json.loads(request.content))
            self.batch = {
                **self.creates[-1],
                "id": f"batch_{len(self.creates)}",
                "object": "batch",
                "created_at": 1,
                "status": "validating",
            }
            if self.lose_reply:
                return httpx2.Response(503, json={"error": {"message": "sensitive details"}})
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


@pytest.mark.parametrize(
    "path, code", [("/v1/files", 401), ("/v1/files", 503), ("/v1/batches", 400), ("/v1/batches", 429)]
)
@pytest.mark.asyncio
async def test_definite_rejection_releases_the_job_and_names_the_status(setup, path, code):
    api, provider, jobs = setup
    api.reject = {path: code}
    with pytest.raises(NotSubmitted, match=f"HTTP {code}") as caught:
        await jobs.submit("job", IDENTITY, ROWS, provider)
    assert caught.value.__context__ is None and "sensitive" not in str(caught.value)
    with pytest.raises(KeyError):
        await jobs.status("job")
    assert not api.creates
    api.reject = {}
    receipt = await jobs.submit("job", IDENTITY, ROWS, provider)
    assert (await jobs.status("job")).state == "accepted"
    # A rejected retry keeps the completed attempt and its results.
    api.batch.update(status="failed")
    assert await jobs.poll("job", provider)
    api.reject = {path: code}
    with pytest.raises(NotSubmitted):
        await jobs.retry("job", ["a"], provider, after=receipt.attempt_id)
    assert (await jobs.status("job")).number == 1
    assert len(await jobs.results("job")) == len(ROWS)


@pytest.mark.parametrize("code", [408, 409, 500, 503])
@pytest.mark.asyncio
async def test_ambiguous_create_status_keeps_the_intent(setup, code):
    api, provider, jobs = setup
    api.reject = {"/v1/batches": code}
    with pytest.raises(BatchJobError):
        await jobs.submit("job", IDENTITY, ROWS, provider)
    assert (await jobs.status("job")).state == "unknown"


@pytest.mark.asyncio
async def test_ambiguous_create_not_retried_and_recovery_checks_uploaded_bytes_and_identity(setup, caplog):
    api, provider, jobs = setup
    api.lose_reply = True
    with pytest.raises(BatchJobError) as caught:
        await jobs.submit("job", IDENTITY, ROWS, provider)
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
    await jobs.submit("job", IDENTITY, rows, provider)
    assert len(api.creates) == 1


@pytest.mark.asyncio
async def test_cancellation_keeps_unknown_intent(setup, monkeypatch):
    api, provider, jobs = setup

    async def cancelled(**kwargs):
        raise asyncio.CancelledError

    monkeypatch.setattr(provider._client.batches, "create", cancelled)
    with pytest.raises(asyncio.CancelledError):
        await jobs.submit("job", IDENTITY, ROWS, provider)
    assert (await jobs.status("job")).state == "unknown"
    assert not api.creates
