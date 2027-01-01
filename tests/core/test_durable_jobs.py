from __future__ import annotations

import asyncio
import json
import sqlite3
import subprocess
import sys
import threading
from contextlib import closing
from dataclasses import replace
from pathlib import Path

import pytest
from examples.recipes.durable_jobs import (
    DemoProvider,
    DurableJobs,
    JobIdentity,
    Outcome,
    Receipt,
    Row,
    demo,
)

pytestmark = pytest.mark.asyncio

IDENTITY = JobIdentity("demo", "classifier", "v1")
ROWS = tuple(Row(key, f"secret-{key}") for key in "abcd")
SUCCESS = Outcome("b", "success", "sensitive-output")
PARTIAL = (Outcome("d", "expired"), SUCCESS, Outcome("a", "failed"))


class Provider(DemoProvider):
    def __init__(self):
        super().__init__()
        self.calls = []
        self.answer = PARTIAL

    async def submit(self, attempt):
        remote_id = f"remote-{len(self.attempts) + 1}"
        self.attempts[remote_id] = attempt
        return await self.inspect(remote_id, attempt)

    async def poll(self, receipt, attempt):
        await self.inspect(receipt.remote_id, attempt)
        self.calls.append(receipt.remote_id)
        return self.answer


async def test_demo_recovers_after_lost_reply_and_retries_only_expired(tmp_path, capsys):
    path = tmp_path / "jobs.sqlite"
    await demo(path)
    assert capsys.readouterr().out.splitlines() == [
        "After restart: unknown",
        "Initial outcomes: ['success', 'expired']",
        "Final outcomes: ['success', 'success']",
    ]
    assert (await DurableJobs(path).status("example")).number == 2


async def test_lost_sink_ack_replays_local_successes_without_provider_calls(tmp_path):
    path = tmp_path / "jobs.sqlite"
    jobs, provider = DurableJobs(path), Provider()
    provider.answer = (*PARTIAL, Outcome("c", "success", "second"))
    await jobs.submit("run", IDENTITY, ROWS, provider)
    assert await jobs.poll("run", provider)
    stored, calls = {}, []

    class Sink:
        async def put_if_absent_or_equal(self, job_id, row_id, value):
            key = (job_id, row_id)
            calls.append(key)
            if stored.setdefault(key, value) != value:
                raise ValueError("Conflicting sink value")
            if len(calls) == 1:
                raise ConnectionError("Lost acknowledgement after commit")

    async def replay(jobs, job_id, sink):
        for row in await jobs.results(job_id):
            if row.status == "success":
                await sink.put_if_absent_or_equal(job_id, row.row_id, row.value)

    sink = Sink()
    with pytest.raises(ConnectionError, match="after commit"):
        await replay(jobs, "run", sink)
    assert stored == {("run", "b"): SUCCESS.value}
    await replay(DurableJobs(path), "run", sink)
    assert calls == [("run", "b"), ("run", "b"), ("run", "c")]
    assert stored == {("run", "b"): SUCCESS.value, ("run", "c"): "second"}
    stored["run", "b"] = "different"
    with pytest.raises(ValueError, match="Conflicting"):
        await replay(DurableJobs(path), "run", sink)
    assert stored["run", "b"] == "different"
    assert len(provider.attempts) == 1
    assert provider.calls == ["remote-1"]


async def test_poll_restart_out_of_order_terminal_rows_and_explicit_retries(tmp_path):
    path = tmp_path / "jobs.sqlite"
    provider = Provider()
    initial = await DurableJobs(path).submit("run", IDENTITY, ROWS, provider)
    provider.answer = None
    assert not await DurableJobs(path).poll("run", provider)
    jobs = DurableJobs(path)
    assert (await jobs.status("run")).state == "accepted"
    with pytest.raises(RuntimeError, match="completion"):
        await jobs.results("run")
    with pytest.raises(RuntimeError, match="completion"):
        await jobs.retry("run", ["a"], provider, after=initial.attempt_id)
    with pytest.raises(RuntimeError, match="already has"):
        await jobs.reconcile("run", initial.remote_id, provider)

    provider.answer = PARTIAL
    assert await jobs.poll("run", provider)
    assert await DurableJobs(path).poll("run", provider)
    assert provider.calls == ["remote-1", "remote-1"]
    assert await jobs.results("run") == (
        Outcome("a", "failed"),
        SUCCESS,
        Outcome("c", "missing"),
        Outcome("d", "expired"),
    )
    for selection in ([], ["c", "c"], ["x"], ["a", "b"]):
        with pytest.raises(ValueError):
            await jobs.retry("run", selection, provider, after=initial.attempt_id)
    for limit in (True, 1.5, 0, 9):
        with pytest.raises(ValueError, match="limit"):
            await jobs.retry("run", ["a"], provider, after=initial.attempt_id, max_attempts=limit)

    second = await jobs.retry("run", ["d", "a"], provider, after=initial.attempt_id)
    assert second.fingerprint != initial.fingerprint
    assert provider.attempts["remote-2"].rows == (ROWS[0], ROWS[3])
    provider.answer = (Outcome("a", "success", "A"), Outcome("d", "failed"))
    assert await jobs.poll("run", provider)
    assert await jobs.results("run") == (
        Outcome("a", "success", "A"),
        SUCCESS,
        Outcome("c", "missing"),
        Outcome("d", "failed"),
    )
    with pytest.raises(RuntimeError, match="limit"):
        await jobs.retry("run", ["d"], provider, after=second.attempt_id)
    with pytest.raises(RuntimeError, match="Stale"):
        await jobs.retry("run", ["d"], provider, after=initial.attempt_id, max_attempts=3)
    await jobs.retry("run", ["c"], provider, after=second.attempt_id, max_attempts=3)
    assert provider.attempts["remote-3"].rows == (ROWS[2],)


@pytest.mark.parametrize("stage", ["before_request", "after_acceptance"])
async def test_real_worker_exit_requires_reconciliation_even_if_nothing_was_sent(tmp_path, stage):
    path = tmp_path / "jobs.sqlite"
    script = """
import asyncio, json, os, sys
from pathlib import Path
from examples.recipes.durable_jobs import DurableJobs, DemoProvider, JobIdentity, Row
class Crash(DemoProvider):
    async def submit(self, attempt):
        if sys.argv[2] == "after_acceptance":
            Path(sys.argv[3]).write_text(json.dumps([attempt.attempt_id, attempt.fingerprint]))
        os._exit(23)
asyncio.run(DurableJobs(Path(sys.argv[1])).submit(
    "run", JobIdentity("demo", "classifier", "v1"), [Row("a", "secret-a")], Crash()
))
"""
    remote_file = tmp_path / "provider.json"
    proc = await asyncio.to_thread(
        subprocess.run,
        [sys.executable, "-c", script, str(path), stage, str(remote_file)],
        cwd=Path(__file__).resolve().parents[2],
        timeout=30,
        check=False,
    )
    assert proc.returncode == 23
    jobs = DurableJobs(path)
    provider = Provider()
    status = await jobs.status("run")
    assert status.state == "unknown"
    with pytest.raises(RuntimeError, match="already exists"):
        await jobs.submit("run", IDENTITY, ROWS[:1], provider)
    with pytest.raises(RuntimeError, match="Reconcile"):
        await jobs.poll("run", provider)
    with pytest.raises(RuntimeError, match="completion"):
        await jobs.retry("run", ["a"], provider, after=status.attempt_id)
    assert not provider.attempts
    if stage == "after_acceptance":

        class Recovered(Provider):
            async def inspect(self, remote_id, attempt):
                stored = await asyncio.to_thread(remote_file.read_text)
                return Receipt(remote_id, *json.loads(stored))

        recovered = Recovered()
        recovered.answer = (Outcome("a", "success", "done"),)
        await jobs.reconcile("run", "old-id", recovered)
        assert await jobs.poll("run", recovered)
        assert await jobs.results("run") == recovered.answer
        assert not recovered.attempts


async def test_two_workers_reserve_once_on_initial_and_retry(tmp_path):
    path = tmp_path / "jobs.sqlite"
    jobs, other, provider = DurableJobs(path), DurableJobs(path), Provider()
    results = await asyncio.gather(
        *(worker.submit("run", IDENTITY, ROWS, provider) for worker in (jobs, other)),
        return_exceptions=True,
    )
    assert sum(isinstance(item, RuntimeError) for item in results) == 1
    assert len(provider.attempts) == 1
    assert await jobs.poll("run", provider)
    after = (await other.status("run")).attempt_id
    results = await asyncio.gather(
        *(worker.retry("run", ["a"], provider, after=after) for worker in (jobs, other)),
        return_exceptions=True,
    )
    assert sum(isinstance(item, RuntimeError) for item in results) == 1
    assert len(provider.attempts) == 2
    assert (await jobs.status("run")).state == "accepted"


async def test_cancelled_create_preserves_intent_and_payload_snapshot(tmp_path):
    started = asyncio.Event()
    rows = list(ROWS)

    class Delayed(Provider):
        async def submit(self, attempt):
            await super().submit(attempt)
            started.set()
            await asyncio.Event().wait()

    jobs, provider = DurableJobs(tmp_path / "jobs.sqlite"), Delayed()
    task = asyncio.create_task(jobs.submit("run", IDENTITY, rows, provider))
    async with asyncio.timeout(10):
        await started.wait()
        rows.clear()
        with pytest.raises(RuntimeError, match="already exists"):
            await jobs.submit("run", IDENTITY, ROWS, provider)
        task.cancel()
        with pytest.raises(asyncio.CancelledError):
            await task
    assert (await jobs.status("run")).state == "unknown"
    assert provider.attempts["remote-1"].rows == ROWS
    await jobs.reconcile("run", "remote-1", provider)
    assert await jobs.poll("run", provider)


async def test_reject_foreign_receipts_and_unrelated_remote_ids(tmp_path):
    class Mismatch(Provider):
        async def submit(self, attempt):
            return Receipt("one", "wrong", attempt.fingerprint)

        async def inspect(self, remote_id, attempt):
            return self.receipt

    jobs, provider = DurableJobs(tmp_path / "jobs.sqlite"), Mismatch()
    with pytest.raises(ValueError, match="Receipt"):
        await jobs.submit("run", IDENTITY, ROWS, provider)
    status = await jobs.status("run")
    correct = Receipt("one", status.attempt_id, status.fingerprint)
    for receipt in (
        replace(correct, remote_id="two"),
        replace(correct, fingerprint="wrong"),
        replace(correct, attempt_id="wrong"),
        None,
    ):
        provider.receipt = receipt
        with pytest.raises(ValueError, match="Receipt"):
            await jobs.reconcile("run", "one", provider)
    assert (await jobs.status("run")).state == "unknown"
    provider.receipt = correct
    await jobs.reconcile("run", "one", provider)
    with pytest.raises(ValueError):
        await jobs.submit("second", IDENTITY, ROWS, provider)
    second = await jobs.status("second")
    provider.receipt = Receipt("one", second.attempt_id, second.fingerprint)
    with pytest.raises(sqlite3.IntegrityError):
        await jobs.reconcile("second", "one", provider)
    assert (await jobs.status("second")).state == "unknown"


@pytest.mark.parametrize("conflict", [True, False])
async def test_concurrent_terminal_poll_is_idempotent_or_rejects_conflict(tmp_path, conflict):
    entered, finish = asyncio.Event(), asyncio.Event()

    class Racing(Provider):
        async def poll(self, receipt, attempt):
            if not entered.is_set():
                entered.set()
                await finish.wait()
                return (Outcome("b", "success", "other"),) if conflict else PARTIAL[::-1]
            return PARTIAL

    path = tmp_path / "jobs.sqlite"
    jobs, provider = DurableJobs(path), Racing()
    await jobs.submit("run", IDENTITY, ROWS, provider)
    late = asyncio.create_task(jobs.poll("run", provider))
    async with asyncio.timeout(10):
        await entered.wait()
        assert await DurableJobs(path).poll("run", provider)
        finish.set()
        if conflict:
            with pytest.raises(RuntimeError, match="Conflicting"):
                await late
        else:
            assert await late
    assert (await jobs.results("run"))[1] == SUCCESS


@pytest.mark.parametrize(
    "bad",
    [
        [SUCCESS],
        (SUCCESS, SUCCESS),
        (SUCCESS, Outcome("x", "failed")),
        (SUCCESS, Outcome("a", "expired", "unexpected")),
        (Outcome("a", "success"),),
        (Outcome("a", "unknown"),),
        (None,),
        (SUCCESS,) * 5,
    ],
)
async def test_invalid_terminal_response_saves_nothing_then_clean_poll_recovers(tmp_path, bad):
    jobs, provider = DurableJobs(tmp_path / "jobs.sqlite"), Provider()
    await jobs.submit("run", IDENTITY, ROWS, provider)
    provider.answer = bad
    with pytest.raises(ValueError):
        await jobs.poll("run", provider)
    assert (await jobs.status("run")).state == "accepted"
    provider.answer = ()
    assert await jobs.poll("run", provider)
    assert all(item.status == "missing" for item in await jobs.results("run"))
    assert len(provider.attempts) == 1


async def test_invalid_preflight_is_local_and_identity_changes_are_rejected(tmp_path):
    jobs, provider = DurableJobs(tmp_path / "jobs.sqlite"), Provider()
    with pytest.raises(ValueError):
        DurableJobs(Path(":memory:"))
    for rows in ([], [None], [Row("", "x")], [Row("x", "")], ROWS * 2, ROWS * 251):
        with pytest.raises(ValueError):
            await jobs.submit("run", IDENTITY, rows, provider)
    with pytest.raises(ValueError, match="byte"):
        await jobs.submit("run", IDENTITY, [Row("a", "é" * (2 << 20))], provider)
    with pytest.raises(ValueError, match="provider"):
        await jobs.submit("run", replace(IDENTITY, provider="wrong"), ROWS, provider)
    with pytest.raises(KeyError):
        await jobs.status("run")
    assert not provider.attempts
    await jobs.submit("run", IDENTITY, ROWS, provider)
    for identity, rows in (
        (replace(IDENTITY, model="other"), ROWS),
        (replace(IDENTITY, revision="v2"), ROWS),
        (replace(IDENTITY, provider="other"), ROWS),
        (IDENTITY, ROWS[::-1]),
        (IDENTITY, [replace(ROWS[0], payload="changed"), *ROWS[1:]]),
    ):
        with pytest.raises(ValueError, match="changed"):
            await jobs.submit("run", identity, rows, provider)
    assert len(provider.attempts) == 1
    assert "secret" not in repr(ROWS[0]) + repr(provider.attempts["remote-1"])
    assert "sensitive" not in repr(SUCCESS)


async def test_sqlite_and_preflight_are_off_loop_and_content_changes_fail_closed(tmp_path, monkeypatch):
    path = tmp_path / "jobs.sqlite"
    loop_thread = threading.get_ident()
    connect = sqlite3.connect

    def checked(*args, **kwargs):
        assert threading.get_ident() != loop_thread
        return connect(*args, **kwargs)

    class Checked(Provider):
        def validate(self, attempt):
            assert threading.get_ident() != loop_thread

    monkeypatch.setattr(sqlite3, "connect", checked)
    jobs, provider = DurableJobs(path), Checked()
    await jobs.submit("run", IDENTITY, ROWS, provider)

    def corrupt():
        with closing(sqlite3.connect(path)) as db, db:
            db.execute("UPDATE job_attempts SET model='different'")

    await asyncio.to_thread(corrupt)
    with pytest.raises(ValueError, match="manifest"):
        await jobs.poll("run", provider)
    assert not provider.calls


async def test_manual_recovery_cannot_overwrite_a_different_receipt(tmp_path):
    started, release = asyncio.Event(), asyncio.Event()

    class Racing(Provider):
        async def submit(self, attempt):
            receipt = await super().submit(attempt)
            started.set()
            await release.wait()
            return replace(receipt, remote_id="conflicting")

    jobs, provider = DurableJobs(tmp_path / "jobs.sqlite"), Racing()
    first = asyncio.create_task(jobs.submit("run", IDENTITY, ROWS, provider))
    async with asyncio.timeout(10):
        await started.wait()
        await jobs.reconcile("run", "remote-1", provider)
        release.set()
        with pytest.raises(RuntimeError, match="Conflicting"):
            await first
    assert (await jobs.status("run")).remote_id == "remote-1"


async def test_preflight_must_be_synchronous_and_insert_must_commit_before_create(tmp_path):
    class Invalid(Provider):
        async def validate(self, attempt):
            pass

    path = tmp_path / "jobs.sqlite"
    jobs, provider = DurableJobs(path), Provider()
    with pytest.raises(TypeError, match="synchronous"):
        await jobs.submit("run", IDENTITY, ROWS, Invalid())
    with pytest.raises(KeyError):
        await jobs.status("run")

    await jobs.submit("another", IDENTITY, ROWS, Provider())

    def skip_reservation():
        with closing(sqlite3.connect(path)) as db, db:
            db.execute("CREATE TRIGGER skip BEFORE INSERT ON job_attempts BEGIN SELECT RAISE(IGNORE); END")

    await asyncio.to_thread(skip_reservation)
    with pytest.raises(sqlite3.IntegrityError, match="intent"):
        await jobs.submit("run", IDENTITY, ROWS, provider)
    assert not provider.attempts
