from __future__ import annotations

import asyncio
import json
from dataclasses import replace

import pytest
import pytest_asyncio
from examples.recipes.durable_jobs import DurableJobs, JobIdentity, Row

httpx2 = pytest.importorskip("httpx2")

from examples.recipes import gemini_batch_jobs as transport  # noqa: E402
from examples.recipes.gemini_batch_jobs import GeminiBatchError, GeminiBatchJobs  # noqa: E402

pytestmark = pytest.mark.asyncio
IDENTITY = JobIdentity("gemini:evals", "gemini-test", "v1")
BODY = {
    "contents": [{"role": "user", "parts": [{"text": "private text 🌍"}]}],
    "generationConfig": {"maxOutputTokens": 64},
}
ROWS = tuple(Row(f"customer/{key}", json.dumps(BODY)) for key in "abcd")


def answer(text="answer", reason="STOP"):
    return {"response": {"candidates": [{"finishReason": reason, "content": {"parts": [{"text": text}]}}]}}


class API:
    """Serve the documented REST shapes from memory and record every create."""

    def __init__(self):
        self.creates = []
        self.status = 200
        self.batch = {}

    def finish(self, *results, state="BATCH_STATE_SUCCEEDED"):
        """End the batch with results in reverse order, so only the keys can match them."""
        requests = self.creates[-1]["batch"]["inputConfig"]["requests"]["requests"]
        items = [
            {**result, "metadata": request["metadata"]}
            for request, result in zip(requests, results, strict=False)
        ]
        self.batch["metadata"]["state"] = state
        self.batch.update(done=True, response={"inlinedResponses": {"inlinedResponses": items[::-1]}})

    def handle(self, request):
        assert request.headers["x-goog-api-key"] == "offline"
        assert "offline" not in str(request.url)
        if request.method == "POST":
            assert request.url.path == "/v1beta/models/gemini-test:batchGenerateContent"
            self.creates.append(json.loads(request.content))
            batch = self.creates[-1]["batch"]
            self.batch = {
                "name": f"batches/batch{len(self.creates)}",
                "metadata": {
                    "model": "models/gemini-test",
                    "displayName": batch["displayName"],
                    "state": "BATCH_STATE_PENDING",
                    "batchStats": {"requestCount": str(len(batch["inputConfig"]["requests"]["requests"]))},
                },
            }
            if self.status != 200:
                return httpx2.Response(self.status, json={"error": {"message": "sensitive details"}})
        return httpx2.Response(200, json=self.batch)


@pytest_asyncio.fixture
async def setup(tmp_path):
    api = API()
    async with httpx2.AsyncClient(
        transport=httpx2.MockTransport(api.handle),
        base_url="https://example.invalid",
        headers={"x-goog-api-key": "offline"},
        trust_env=False,
    ) as client:
        yield api, GeminiBatchJobs(client, project="evals"), DurableJobs(tmp_path / "jobs.db")


async def test_results_join_by_key_and_only_selected_rows_retry(setup):
    api, provider, jobs = setup
    receipt = await jobs.submit("job", IDENTITY, ROWS, provider)
    assert receipt.remote_id == "batches/batch1"
    assert api.creates == [
        {
            "batch": {
                "displayName": f"{receipt.attempt_id}-{receipt.fingerprint}",
                "inputConfig": {
                    "requests": {
                        "requests": [
                            {"request": BODY, "metadata": {"key": f"{receipt.attempt_id}_{index}"}}
                            for index in range(4)
                        ]
                    }
                },
            }
        }
    ]
    for state in ("BATCH_STATE_PENDING", "JOB_STATE_RUNNING"):
        api.batch["metadata"]["state"] = state
        assert not await jobs.poll("job", provider)
    blocked = {"response": {"promptFeedback": {"blockReason": "SAFETY"}}}
    api.finish(answer("first"), {"error": {"code": 3}}, answer("cut", "MAX_TOKENS"), blocked)
    assert await DurableJobs(jobs.path).poll("job", provider)
    outcomes = await jobs.results("job")
    assert [item.status for item in outcomes] == ["success", "failed", "failed", "failed"]
    assert json.loads(outcomes[0].value)["candidates"][0]["content"]["parts"][0]["text"] == "first"
    retried = await jobs.retry("job", ["customer/c"], provider, after=receipt.attempt_id)
    assert len(api.creates[1]["batch"]["inputConfig"]["requests"]["requests"]) == 1
    assert api.creates[1]["batch"]["displayName"].startswith(retried.attempt_id)


@pytest.mark.parametrize(
    ("state", "expected"), [("EXPIRED", "expired"), ("FAILED", "failed"), ("CANCELLED", "failed")]
)
async def test_a_batch_that_ends_without_results_settles_every_row(setup, state, expected):
    api, provider, jobs = setup
    await jobs.submit("job", IDENTITY, ROWS[:2], provider)
    api.batch["metadata"]["state"] = f"BATCH_STATE_{state}"
    assert await jobs.poll("job", provider)
    assert [item.status for item in await jobs.results("job")] == [expected] * 2


async def test_partial_results_of_a_cancelled_batch_are_kept(setup):
    api, provider, jobs = setup
    await jobs.submit("job", IDENTITY, ROWS[:2], provider)
    api.finish(answer(), state="BATCH_STATE_CANCELLED")
    # The same output also appears in the operation metadata.
    api.batch["metadata"]["output"] = api.batch.pop("response")
    assert await jobs.poll("job", provider)
    assert [item.status for item in await jobs.results("job")] == ["success", "missing"]


@pytest.mark.parametrize("status", [401, 429, 500])
async def test_a_refused_create_keeps_the_intent_and_hides_the_provider_message(setup, caplog, status):
    api, provider, jobs = setup
    api.status = status
    with pytest.raises(GeminiBatchError) as caught:
        await jobs.submit("job", IDENTITY, ROWS, provider)
    assert caught.value.status_code == status
    assert caught.value.__context__ is None
    assert "sensitive" not in str(caught.value) + caplog.text
    saved = await jobs.status("job")
    assert (saved.state, saved.refusal_status) == ("unknown", None if status == 500 else status)
    assert len(api.creates) == 1


async def test_bad_reads_leave_the_attempt_open(setup, monkeypatch):
    api, provider, jobs = setup
    await jobs.submit("job", IDENTITY, ROWS[:2], provider)
    api.finish(answer(), answer())
    good = json.dumps(api.batch)
    changes = (
        lambda batch: batch.update(name="batches/other"),
        lambda batch: batch["metadata"].update(displayName="other"),
        lambda batch: batch["metadata"].update(model="models/other"),
        lambda batch: batch["metadata"].update(state="BATCH_STATE_SURPRISE"),
        lambda batch: batch["metadata"]["batchStats"].update(requestCount="3"),
        lambda batch: batch.pop("response"),
        lambda batch: batch["response"]["inlinedResponses"]["inlinedResponses"].pop(),
        lambda batch: batch["response"]["inlinedResponses"]["inlinedResponses"][0].pop("response"),
        lambda batch: batch["response"]["inlinedResponses"]["inlinedResponses"][0].pop("metadata"),
        lambda batch: batch["response"]["inlinedResponses"]["inlinedResponses"][0]["metadata"].update(
            key="0" * 32 + "_0"
        ),
    )
    for change in changes:
        api.batch = json.loads(good)
        change(api.batch)
        with pytest.raises(GeminiBatchError):
            await jobs.poll("job", provider)
    api.batch = json.loads(good)
    for limit in ("_RESPONSE_BYTES", "_RESULT_BYTES"):
        monkeypatch.setattr(transport, limit, 10)
        with pytest.raises(GeminiBatchError):
            await jobs.poll("job", provider)
        monkeypatch.undo()
    assert (await jobs.status("job")).state == "accepted"
    assert await jobs.poll("job", provider)


async def test_reconcile_rejects_a_batch_named_for_another_attempt(setup):
    api, provider, jobs = setup
    api.status = 500
    with pytest.raises(GeminiBatchError):
        await jobs.submit("job", IDENTITY, ROWS, provider)
    name = api.batch["metadata"]["displayName"]
    api.batch["metadata"]["displayName"] = "0" * 32 + name[32:]
    for remote_id in ("batches/batch1", "../models", "batch1"):
        with pytest.raises(GeminiBatchError):
            await jobs.reconcile("job", remote_id, provider)
    api.batch["metadata"]["displayName"] = name
    await jobs.reconcile("job", "batches/batch1", provider)
    assert (await jobs.status("job")).state == "accepted"


async def test_preflight_has_no_remote_or_journal_side_effects(setup, monkeypatch):
    api, provider, jobs = setup
    for change in (
        {"contents": []},
        {"contents": ["text"]},
        {"contents": [{"role": "model", "parts": [{"text": "prefill"}]}]},
        {"tools": []},
        {"model": "models/other"},
    ):
        with pytest.raises(ValueError):
            await jobs.submit("job", IDENTITY, [Row("a", json.dumps({**BODY, **change}))], provider)
    for change in ({"provider": "gemini:other"}, {"model": "models/gemini-test"}):
        with pytest.raises(ValueError):
            await jobs.submit("job", replace(IDENTITY, **change), ROWS, provider)
    monkeypatch.setattr(transport, "_INPUT_BYTES", 100)
    with pytest.raises(ValueError):
        await jobs.submit("job", IDENTITY, ROWS, provider)
    with pytest.raises(KeyError):
        await jobs.status("job")
    with pytest.raises(ValueError):
        GeminiBatchJobs(None, project="has spaces")
    assert not api.creates


async def test_cancellation_keeps_the_unknown_intent(setup, monkeypatch):
    _, provider, jobs = setup

    async def cancelled(*args, **options):
        raise asyncio.CancelledError

    monkeypatch.setattr(provider, "_call", cancelled)
    with pytest.raises(asyncio.CancelledError):
        await jobs.submit("job", IDENTITY, ROWS, provider)
    assert (await jobs.status("job")).state == "unknown"
