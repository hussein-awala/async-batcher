from __future__ import annotations

import asyncio
import json
from dataclasses import replace

import pytest
import pytest_asyncio
from examples.recipes.durable_jobs import DurableJobs, JobIdentity, Row

httpx2 = pytest.importorskip("httpx2")
anthropic = pytest.importorskip("anthropic")

from examples.recipes import claude_batch_jobs as transport  # noqa: E402
from examples.recipes.claude_batch_jobs import ClaudeBatchError, ClaudeBatchJobs  # noqa: E402

IDENTITY = JobIdentity("anthropic:evals", "test-model", "v1")
BODY = {
    "model": "test-model",
    "max_tokens": 64,
    "messages": [{"role": "user", "content": "private text 🌍"}],
}
ROWS = tuple(Row(f"customer/{key}", json.dumps(BODY)) for key in "abcde")
COUNTS = ("processing", "succeeded", "errored", "canceled", "expired")


def message(text="answer", stop_reason="end_turn"):
    return {
        "type": "succeeded",
        "message": {
            "id": "msg_1",
            "type": "message",
            "role": "assistant",
            "model": "test-model",
            "content": [{"type": "text", "text": text}],
            "stop_reason": stop_reason,
            "stop_sequence": None,
            "usage": {"input_tokens": 1, "output_tokens": 1},
        },
    }


ERROR = {"type": "errored", "error": {"type": "error", "error": {"type": "api_error", "message": "private"}}}


class API:
    """Serve the real SDK from memory and record every create."""

    def __init__(self):
        self.creates = []
        self.status = 200
        self.batch = {}
        self.lines = []

    def finish(self, *results):
        """End the batch with results in reverse request order."""
        ids = [request["custom_id"] for request in self.creates[-1]["requests"]]
        self.lines = [{"custom_id": i, "result": r} for i, r in zip(ids, results, strict=True)][::-1]
        counts = dict.fromkeys(COUNTS, 0)
        for result in results:
            counts[result["type"]] += 1
        self.batch.update(
            processing_status="ended",
            request_counts=counts,
            results_url="https://example.invalid/v1/messages/batches/msgbatch_1/results",
        )

    def handle(self, request):
        path = request.url.path
        if request.method == "POST":
            assert path == "/v1/messages/batches"
            assert request.headers["x-stainless-retry-count"] == "0"
            self.creates.append(json.loads(request.content))
            self.batch = {
                "id": "msgbatch_1",
                "type": "message_batch",
                "processing_status": "in_progress",
                "request_counts": {
                    **dict.fromkeys(COUNTS, 0),
                    "processing": len(self.creates[-1]["requests"]),
                },
                "created_at": "2027-01-01T00:00:00Z",
                "expires_at": "2027-01-02T00:00:00Z",
                "results_url": None,
            }
            if self.status != 200:
                return httpx2.Response(self.status, json={"error": {"message": "sensitive details"}})
        elif path.endswith("/results"):
            return httpx2.Response(200, content="".join(json.dumps(line) + "\n" for line in self.lines))
        return httpx2.Response(200, json=self.batch)


@pytest_asyncio.fixture
async def setup(tmp_path):
    api = API()
    http = httpx2.AsyncClient(transport=httpx2.MockTransport(api.handle), trust_env=False)
    async with anthropic.AsyncAnthropic(
        api_key="offline", base_url="https://example.invalid", http_client=http
    ) as client:
        yield api, ClaudeBatchJobs(client, workspace="evals"), DurableJobs(tmp_path / "jobs.db")
        assert client.max_retries > 0


@pytest.mark.asyncio
async def test_results_return_in_row_order_and_only_selected_rows_retry(setup):
    api, provider, jobs = setup
    receipt = await jobs.submit("job", IDENTITY, ROWS, provider)
    assert api.creates == [
        {"requests": [{"custom_id": f"{receipt.attempt_id}_{i}", "params": BODY} for i in range(5)]}
    ]
    assert not await jobs.poll("job", provider)
    api.batch["processing_status"] = "canceling"
    assert not await jobs.poll("job", provider)
    api.finish(message("first"), ERROR, {"type": "expired"}, {"type": "canceled"}, message("x", "max_tokens"))
    assert await DurableJobs(jobs.path).poll("job", provider)
    outcomes = await jobs.results("job")
    assert [(item.row_id, item.status) for item in outcomes] == [
        ("customer/a", "success"),
        ("customer/b", "failed"),
        ("customer/c", "expired"),
        ("customer/d", "failed"),
        ("customer/e", "failed"),
    ]
    assert json.loads(outcomes[0].value)["content"][0]["text"] == "first"
    assert outcomes[4].value is None
    retried = await jobs.retry("job", ["customer/c"], replace_id(api, provider), after=receipt.attempt_id)
    assert retried.attempt_id != receipt.attempt_id
    assert [r["custom_id"] for r in api.creates[1]["requests"]] == [f"{retried.attempt_id}_0"]


def replace_id(api, provider):
    """Give the second create its own batch ID, as the service would."""
    handle = api.handle

    def second(request):
        response = handle(request)
        api.batch["id"] = "msgbatch_2"
        return httpx2.Response(200, json=api.batch) if request.method == "POST" else response

    provider._batches._client._client._transport = httpx2.MockTransport(second)
    return provider


@pytest.mark.asyncio
@pytest.mark.parametrize("status", [401, 409, 500, 529])
async def test_ambiguous_create_recovers_only_from_an_ended_matching_batch(setup, caplog, status):
    api, provider, jobs = setup
    api.status = status
    with pytest.raises(ClaudeBatchError) as caught:
        await jobs.submit("job", IDENTITY, ROWS[:2], provider)
    assert caught.value.status_code == status
    assert str(status) in str(caught.value)
    assert caught.value.__context__ is None
    assert "sensitive" not in str(caught.value) + caplog.text
    assert len(api.creates) == 1
    with pytest.raises(ClaudeBatchError):  # Nothing proves ownership while it runs.
        await jobs.reconcile("job", "msgbatch_1", provider)
    api.finish(message(), message())
    good = api.lines
    foreign = [{**line, "custom_id": "0" * 32 + line["custom_id"][32:]} for line in good]
    for lines in (foreign, good[:1], [good[0], good[0]], [*good, *good]):
        api.lines = lines
        with pytest.raises(ClaudeBatchError):
            await jobs.reconcile("job", "msgbatch_1", provider)
    assert (await jobs.status("job")).state == "unknown"
    api.lines = good
    await jobs.reconcile("job", "msgbatch_1", provider)
    assert await jobs.poll("job", provider)
    assert len(api.creates) == 1


@pytest.mark.asyncio
@pytest.mark.parametrize("status", [401, 429, 500])
async def test_only_a_confirmed_refusal_frees_the_job_id(setup, status):
    api, provider, jobs = setup
    api.status = status
    with pytest.raises(ClaudeBatchError):
        await jobs.submit("job", IDENTITY, ROWS, provider)
    api.status = 200
    with pytest.raises(RuntimeError, match="already exists"):
        await jobs.submit("job", IDENTITY, ROWS, provider)
    saved = await jobs.status("job")
    evidence = {"attempt_id": saved.attempt_id, "fingerprint": saved.fingerprint, "evidence_id": "case-1"}
    if status == 500:
        assert saved.refusal_status is None
        with pytest.raises(RuntimeError, match="No eligible"):
            await jobs.confirm_not_created("job", **evidence)
        assert len(api.creates) == 1
        return
    assert (saved.state, saved.refusal_status) == ("unknown", status)
    await jobs.confirm_not_created("job", **evidence)
    receipt = await jobs.submit("job", IDENTITY, ROWS, provider)
    assert receipt.attempt_id != saved.attempt_id
    assert len(api.creates) == 2


@pytest.mark.asyncio
async def test_bad_reads_leave_the_attempt_open(setup, monkeypatch):
    api, provider, jobs = setup
    await jobs.submit("job", IDENTITY, ROWS[:2], provider)
    api.finish(message(), message())
    good = dict(api.batch)
    counts = good["request_counts"]
    for change in (
        {"id": "msgbatch_other"},
        {"processing_status": "surprise"},
        {"request_counts": {**counts, "succeeded": 3}},
        {"request_counts": {**counts, "succeeded": 1, "errored": 1}},
        {"request_counts": {**counts, "succeeded": 3, "errored": -1}},
    ):
        api.batch = {**good, **change}
        with pytest.raises(ClaudeBatchError):
            await jobs.poll("job", provider)
    api.batch = good
    monkeypatch.setattr(transport, "_RESULT_BYTES", 10)
    with pytest.raises(ClaudeBatchError):
        await jobs.poll("job", provider)
    monkeypatch.undo()
    assert (await jobs.status("job")).state == "accepted"
    assert await jobs.poll("job", provider)


@pytest.mark.asyncio
async def test_preflight_has_no_remote_or_journal_side_effects(setup, monkeypatch):
    api, provider, jobs = setup
    for change in (
        {"model": "other"},
        {"max_tokens": 0},
        {"max_tokens": True},
        {"messages": []},
        {"messages": ["text"]},
        {"messages": [{"role": "assistant", "content": "prefill"}]},
        {"stream": True},
        {"temperature": 1},
    ):
        with pytest.raises(ValueError):
            await jobs.submit("job", IDENTITY, [Row("a", json.dumps({**BODY, **change}))], provider)
    with pytest.raises(ValueError):
        await jobs.submit("job", replace(IDENTITY, provider="anthropic:other"), ROWS, provider)
    monkeypatch.setattr(transport, "_INPUT_BYTES", len(ROWS[0].payload))
    with pytest.raises(ValueError):
        await jobs.submit("job", IDENTITY, ROWS, provider)
    with pytest.raises(KeyError):
        await jobs.status("job")
    with pytest.raises(ValueError):
        ClaudeBatchJobs(None, workspace="has spaces")
    assert not api.creates


@pytest.mark.asyncio
async def test_cancellation_keeps_the_unknown_intent(setup, monkeypatch):
    _, provider, jobs = setup

    async def cancelled(**kwargs):
        raise asyncio.CancelledError

    monkeypatch.setattr(provider._batches, "create", cancelled)
    with pytest.raises(asyncio.CancelledError):
        await jobs.submit("job", IDENTITY, ROWS, provider)
    assert (await jobs.status("job")).state == "unknown"
