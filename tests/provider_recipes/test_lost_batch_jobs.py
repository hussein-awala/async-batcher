"""Lookup of a job whose ID was lost, with real worker processes and simulated providers."""

from __future__ import annotations

import time

import pytest
from examples.recipes.durable_jobs import DurableJobs, Lookup

for module in ("anthropic", "httpx2", "openai"):
    pytest.importorskip(module)

from examples.recipes import claude_batch_jobs, gemini_batch_jobs, openai_batch_jobs  # noqa: E402
from tests.provider_recipes.lost_batch_jobs import (  # noqa: E402
    IDENTITIES,
    Simulator,
    connect,
    crash,
    find,
    lose_reply,
    rows,
    submit,
)

pytestmark = pytest.mark.asyncio
PROVIDERS = tuple(IDENTITIES)
RECIPES = {"openai": openai_batch_jobs, "claude": claude_batch_jobs, "gemini": gemini_batch_jobs}


@pytest.fixture
def simulator():
    with Simulator() as running:
        yield running


def remote(name, job):
    return f"batches/{job['id']}" if name == "gemini" else job["id"]


@pytest.mark.parametrize(
    ("name", "stage"), [*((name, "kill_after") for name in PROVIDERS), ("openai", "after_reply")]
)
async def test_killed_worker_leaves_a_job_that_can_be_found_and_reconciled(simulator, tmp_path, name, stage):
    path = tmp_path / "jobs.sqlite"
    assert crash(simulator, name, path, stage=stage) != 0
    assert simulator.creates == 1
    assert (await DurableJobs(path).status("job")).state == "unknown"
    simulator.add_unrelated(name, 3, state="ended")
    job = simulator.jobs[0]
    lookup, *_ = await find(simulator, name, path)
    if name == "claude":  # A running batch shows nothing that identifies it.
        assert lookup == Lookup(possible=(job["id"],))
        assert lookup.remote_id is None
        simulator.finish(job)
        lookup, *_ = await find(simulator, name, path)
    assert lookup == Lookup(matches=(remote(name, job),))
    # Finding a job changes nothing. Attaching it stays a separate, verified step.
    assert (await DurableJobs(path).status("job")).state == "unknown"
    async with connect(name, simulator.url) as provider:
        jobs = DurableJobs(path)
        await jobs.reconcile("job", lookup.remote_id, provider)
        with pytest.raises(RuntimeError, match="already has"):
            await jobs.find("job", provider)
        if name != "openai":
            simulator.finish(job)
            assert await jobs.poll("job", provider)
            assert [item.status for item in await jobs.results("job")] == ["success", "success"]
    assert simulator.creates == 1


@pytest.mark.parametrize("name", PROVIDERS)
async def test_an_absent_or_late_job_is_never_reported_as_not_created(simulator, tmp_path, name):
    missing, late = tmp_path / "missing.sqlite", tmp_path / "late.sqlite"
    if name == "openai":
        crash(simulator, name, missing, stage="kill_before")
        assert not simulator.jobs
    else:
        await lose_reply(simulator, name, missing)
        simulator.jobs.clear()
    simulator.hidden_listings = 1
    await lose_reply(simulator, name, late)
    simulator.finish(simulator.jobs[0])
    creates = simulator.creates
    # Both answers look the same, so neither may release or repeat the job.
    assert (await find(simulator, name, late))[0] == Lookup()
    assert (await find(simulator, name, missing))[0] == Lookup()
    assert (await find(simulator, name, late))[0].remote_id == remote(name, simulator.jobs[0])
    async with connect(name, simulator.url) as provider:
        with pytest.raises(RuntimeError, match="already exists"):
            await DurableJobs(missing).submit("job", IDENTITIES[name], rows(name), provider)
    assert simulator.creates == creates


@pytest.mark.parametrize("name", PROVIDERS)
async def test_identical_jobs_are_told_apart_and_a_double_create_needs_a_person(simulator, tmp_path, name):
    path = tmp_path / "jobs.sqlite"
    for job_id in ("first", "second"):
        await lose_reply(simulator, name, path, job_id)
    first, second = simulator.jobs
    if name == "claude":
        lookup, *_ = await find(simulator, name, path, "first")
        assert set(lookup.possible) == {first["id"], second["id"]}
        assert not lookup.matches
    for job in simulator.jobs:
        simulator.finish(job)
    assert (await find(simulator, name, path, "first"))[0].remote_id == remote(name, first)
    assert (await find(simulator, name, path, "second"))[0].remote_id == remote(name, second)
    copy = simulator.add(name, first["body"])
    simulator.finish(copy)
    lookup, *_ = await find(simulator, name, path, "first")
    assert set(lookup.matches) == {remote(name, first), remote(name, copy)}
    assert lookup.remote_id is None


@pytest.mark.parametrize("name", PROVIDERS)
async def test_search_reads_every_page_and_reports_an_early_stop(simulator, tmp_path, monkeypatch, name):
    path = tmp_path / "jobs.sqlite"
    await lose_reply(simulator, name, path)
    job = simulator.jobs[0]
    simulator.finish(job)
    simulator.add_unrelated(name, 7, size=3)
    simulator.page_limit = 3
    assert (await find(simulator, name, path))[0].remote_id == remote(name, job)
    monkeypatch.setattr(RECIPES[name], "_LISTED_BATCHES", 4)
    monkeypatch.setattr(gemini_batch_jobs, "_PAGE_SIZE", 2)
    assert (await find(simulator, name, path))[0] == Lookup(complete=False)


async def test_claude_search_stops_at_batches_created_before_the_intent(simulator, tmp_path):
    path = tmp_path / "jobs.sqlite"
    simulator.add_unrelated("claude", 50, state="ended", created=time.time() - 3600)
    # A provider clock that runs a little behind must not hide the job.
    await lose_reply(simulator, "claude", path)
    simulator.jobs[-1]["created"] -= 60
    simulator.finish(simulator.jobs[-1])
    lookup, _, requests = await find(simulator, "claude", path)
    assert lookup.remote_id == simulator.jobs[-1]["id"]
    assert requests == 3  # One listing, then one ended batch and its results.


@pytest.mark.parametrize("name", PROVIDERS)
async def test_an_unreadable_listing_raises_instead_of_reporting_no_job(simulator, tmp_path, name):
    path = tmp_path / "jobs.sqlite"
    await lose_reply(simulator, name, path)
    handle = simulator.handle
    simulator.handle = lambda target, body: {}  # HTTP 404.
    with pytest.raises(RuntimeError, match="still unknown"):
        await find(simulator, name, path)
    simulator.handle = handle
    with pytest.raises(RuntimeError, match="already exists"):
        await submit(name, simulator.url, path)


@pytest.mark.parametrize("name", ["openai", "gemini"])
async def test_an_attempt_id_with_other_contents_is_only_possible(simulator, tmp_path, name):
    path = tmp_path / "jobs.sqlite"
    await lose_reply(simulator, name, path)
    body = simulator.jobs[0]["body"]
    if name == "openai":
        body["metadata"]["fingerprint"] = "0" * 64
    else:
        body["batch"]["displayName"] = body["batch"]["displayName"][:33] + "0" * 64
    lookup, *_ = await find(simulator, name, path)
    assert lookup == Lookup(possible=(remote(name, simulator.jobs[0]),))
