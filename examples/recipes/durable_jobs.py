"""Record a bounded provider job before submitting it and recover without blind resubmission."""

from __future__ import annotations

import asyncio
import hashlib
import inspect
import json
import re
import sqlite3
import tempfile
import time
from contextlib import closing, contextmanager, suppress
from dataclasses import astuple, dataclass, field
from pathlib import Path
from typing import Literal, Protocol
from uuid import uuid4

_REFUSAL_STATUSES = {400, 401, 403, 404, 413, 422, 429}
# Providers stamp jobs with their own clock, sometimes in whole seconds.
_CLOCK_ALLOWANCE = 15 * 60


@dataclass(frozen=True)
class JobIdentity:
    provider: str
    model: str
    revision: str


@dataclass(frozen=True)
class Row:
    row_id: str
    payload: str = field(repr=False)


@dataclass(frozen=True)
class Attempt:
    attempt_id: str
    identity: JobIdentity
    rows: tuple[Row, ...] = field(repr=False)
    fingerprint: str


@dataclass(frozen=True)
class Receipt:
    remote_id: str
    attempt_id: str
    fingerprint: str


@dataclass(frozen=True)
class Outcome:
    row_id: str
    status: Literal["success", "failed", "expired", "missing"]
    value: str | None = field(default=None, repr=False)


@dataclass(frozen=True)
class JobStatus:
    state: Literal["unknown", "accepted", "complete"]
    attempt_id: str
    fingerprint: str
    remote_id: str | None
    number: int
    refusal_status: int | None = None


@dataclass(frozen=True)
class Lookup:
    """What a provider's job listing showed. An empty listing never proves that no job exists."""

    matches: tuple[str, ...] = ()  # Jobs that carry this attempt ID and fingerprint.
    possible: tuple[str, ...] = ()  # Jobs that look alike but cannot be told apart yet.
    complete: bool = True  # False if the search stopped before the end of the listing.

    @property
    def remote_id(self) -> str | None:
        """The only match in a complete search. Anything else needs a person or a later lookup."""
        return self.matches[0] if self.complete and len(self.matches) == 1 else None


class SubmissionRejected(RuntimeError):
    """Trusted transport signal that the upload failed before any job creation request."""

    def __init__(self, operation: Literal["upload"], status_code: int | None = None):
        if type(operation) is not str or operation != "upload":
            raise ValueError("Only a pre-create upload failure can release a reservation")
        if status_code is not None and (type(status_code) is not int or not 400 <= status_code <= 599):
            raise ValueError("Expected an HTTP error status or None")
        self.operation = operation
        self.status_code = status_code
        detail = f" (HTTP {status_code})" if status_code is not None else ""
        super().__init__(f"Job upload failed{detail} before a create request was sent")


class Provider(Protocol):
    def validate(self, attempt: Attempt) -> None: ...

    async def submit(self, attempt: Attempt) -> Receipt: ...

    async def inspect(self, remote_id: str, attempt: Attempt) -> Receipt: ...

    async def poll(self, receipt: Receipt, attempt: Attempt) -> tuple[Outcome, ...] | None: ...


class Finder(Protocol):
    """Optional lookup support. Raise if the listing cannot be read, since that is not an absence."""

    async def find(self, attempt: Attempt, since: float | None) -> Lookup: ...


def _text(value: str, limit: int = 256) -> str:
    if type(value) is not str or not value.strip() or len(value) > limit or "\x00" in value:
        raise ValueError("Expected bounded nonempty text without NUL")
    return value


def _snapshot(values):
    if type(values) not in (tuple, list) or not 1 <= len(values) <= 1000:
        raise ValueError("Provide a list or tuple of 1 through 1,000 items")
    return tuple(values)


def _unique(values):
    if len({_text(value) for value in values}) != len(values):
        raise ValueError("Duplicate row ID")


def _encode(records, limit):
    # Bound cumulative encoded bytes even when each individual record would fit.
    parts = []
    remaining = limit - 1
    for record in records:
        part = json.dumps(astuple(record), separators=(",", ":"), ensure_ascii=False)
        remaining -= len(part.encode()) + 1
        if remaining < 0:
            raise ValueError("Encoded job records exceed the byte limit")
        parts.append(part)
    return "[" + ",".join(parts) + "]"


def _manifest(job_id, identity, rows):
    _text(job_id)
    if type(identity) is not JobIdentity:
        raise ValueError("Expected an immutable job identity")
    for value in astuple(identity):
        _text(value)
    for row in rows:
        if type(row) is not Row:
            raise ValueError("Expected immutable rows")
        _text(row.payload, 4 << 20)
    _unique([row.row_id for row in rows])
    body = _encode(rows, 4 << 20)
    header = json.dumps([job_id, *astuple(identity)], separators=(",", ":"))
    return body, hashlib.sha256((header + "\n" + body).encode()).hexdigest()


def _terminal(attempt, outcomes):
    if type(outcomes) is not tuple or len(outcomes) > len(attempt.rows):
        raise ValueError("Expected a bounded tuple of terminal outcomes")
    expected = {row.row_id for row in attempt.rows}
    received = {}
    for item in outcomes:
        if type(item) is not Outcome or _text(item.row_id) not in expected or item.row_id in received:
            raise ValueError("Unexpected or duplicate result ID")
        if item.status == "success":
            _text(item.value, 16 << 20)
        elif item.status not in ("failed", "expired", "missing") or item.value is not None:
            raise ValueError("Invalid terminal result")
        received[item.row_id] = item
    return _encode(
        (received.get(row.row_id, Outcome(row.row_id, "missing")) for row in attempt.rows), 16 << 20
    )


@dataclass(frozen=True)
class _Record:
    attempt: Attempt
    status: JobStatus
    outcomes: tuple[Outcome, ...] | None
    recorded_at: float | None


def _history(db, job_id):
    records = []
    for row in db.execute(
        "SELECT a.*, r.status_code, i.recorded_at FROM job_attempts a LEFT JOIN job_refusals r "
        "USING (job_id, attempt_id, fingerprint) LEFT JOIN job_intents i USING (attempt_id) "
        "WHERE a.job_id=? ORDER BY a.number",
        (_text(job_id),),
    ):
        identity = JobIdentity(row["provider"], row["model"], row["revision"])
        rows = tuple(Row(*pair) for pair in json.loads(row["inputs"]))
        _, digest = _manifest(job_id, identity, rows)
        if digest != row["fingerprint"]:
            raise ValueError("Stored job manifest changed")
        attempt = Attempt(row["attempt_id"], identity, rows, digest)
        outcomes = None
        state = "unknown" if row["remote_id"] is None else "accepted"
        if row["outputs"] is not None:
            outcomes = tuple(Outcome(*item) for item in json.loads(row["outputs"]))
            state = "complete"
        code = row["status_code"] if state == "unknown" else None
        status = JobStatus(state, attempt.attempt_id, digest, row["remote_id"], row["number"], code)
        records.append(_Record(attempt, status, outcomes, row["recorded_at"]))
    return records


def _results(records):
    # Initial rows define the order. Later attempts only replace selected unsuccessful rows.
    latest = {}
    for record in records:
        if record.outcomes is None:
            raise RuntimeError("Wait for completion before reading results or retrying")
        latest.update((item.row_id, item) for item in record.outcomes)
    return latest


def _insert(db, job_id, number, identity, rows, provider):
    body, digest = _manifest(job_id, identity, rows)
    attempt = Attempt(uuid4().hex, identity, tuple(rows), digest)
    validated = provider.validate(attempt)
    if validated is not None:
        if inspect.iscoroutine(validated):
            validated.close()
        raise TypeError("Use a synchronous validate method returning None")
    saved = db.execute(
        "INSERT INTO job_attempts(job_id, number, attempt_id, provider, model, revision, inputs,"
        " fingerprint) "
        "VALUES (?, ?, ?, ?, ?, ?, ?, ?)",
        (job_id, number, attempt.attempt_id, *astuple(identity), body, digest),
    )
    if saved.rowcount != 1:
        raise sqlite3.IntegrityError("Failed to record submission intent")
    db.execute("INSERT INTO job_intents VALUES (?, ?)", (attempt.attempt_id, time.time()))
    return attempt


class DurableJobs:
    """One local journal, short SQLite transactions, application-owned async transport."""

    def __init__(self, path: Path):
        if not isinstance(path, Path) or path == Path(":memory:"):
            raise ValueError("Use a file-backed SQLite path")
        self.path = path.absolute()

    @contextmanager
    def _transaction(self):
        with closing(sqlite3.connect(self.path, timeout=5)) as db, db:
            db.row_factory = sqlite3.Row
            db.execute("PRAGMA synchronous=FULL")
            db.execute("BEGIN IMMEDIATE")
            db.execute(
                "CREATE TABLE IF NOT EXISTS job_attempts ("
                "job_id TEXT NOT NULL, number INTEGER NOT NULL, attempt_id TEXT NOT NULL UNIQUE, "
                "provider TEXT NOT NULL, model TEXT NOT NULL, revision TEXT NOT NULL, inputs TEXT NOT NULL, "
                "fingerprint TEXT NOT NULL, remote_id TEXT, outputs TEXT, "
                "PRIMARY KEY(job_id, number), UNIQUE(provider, remote_id))"
            )
            db.execute(
                "CREATE TABLE IF NOT EXISTS job_refusals ("
                "attempt_id TEXT PRIMARY KEY, job_id TEXT NOT NULL, fingerprint TEXT NOT NULL, "
                "status_code INTEGER NOT NULL, evidence_id TEXT, confirmed_at TEXT)"
            )
            # A separate table keeps journals from earlier versions readable. Their attempts have no time.
            db.execute(
                "CREATE TABLE IF NOT EXISTS job_intents "
                "(attempt_id TEXT PRIMARY KEY, recorded_at REAL NOT NULL)"
            )
            yield db

    def _read(self, job_id):
        with self._transaction() as db:
            records = _history(db, job_id)
            if not records:
                raise KeyError("Unknown job")
            return records

    def _initial(self, job_id, identity, rows, provider):
        with self._transaction() as db:
            records = _history(db, job_id)
            if records:
                if _manifest(job_id, identity, rows)[1] != records[0].attempt.fingerprint:
                    raise ValueError("Job identity or input changed")
                raise RuntimeError("Job already exists. Check its status before taking action.")
            return _insert(db, job_id, 1, identity, rows, provider)

    def _retry(self, job_id, row_ids, provider, after, max_attempts):
        _unique(row_ids)
        if type(max_attempts) is not int or not 1 <= max_attempts <= 8:
            raise ValueError("Use a total attempt limit from 1 through 8")
        with self._transaction() as db:
            records = _history(db, job_id)
            if not records or records[-1].attempt.attempt_id != after:
                raise RuntimeError("Stale retry decision")
            latest = _results(records)
            if len(records) >= max_attempts:
                raise RuntimeError("Attempt limit reached")
            if any(key not in latest or latest[key].status == "success" for key in row_ids):
                raise ValueError("Select only failed, expired or missing rows")
            initial = records[0].attempt
            selected = set(row_ids)
            rows = tuple(row for row in initial.rows if row.row_id in selected)
            return _insert(db, job_id, len(records) + 1, initial.identity, rows, provider)

    def _attach(self, attempt, receipt, remote_id=None):
        if (
            type(receipt) is not Receipt
            or receipt.attempt_id != attempt.attempt_id
            or receipt.fingerprint != attempt.fingerprint
            or remote_id is not None
            and receipt.remote_id != remote_id
        ):
            raise ValueError("Receipt does not match the submission")
        with self._transaction() as db:
            updated = db.execute(
                "UPDATE job_attempts SET remote_id=? WHERE attempt_id=? "
                "AND (remote_id IS NULL OR remote_id=?)",
                (_text(receipt.remote_id), attempt.attempt_id, receipt.remote_id),
            )
            if updated.rowcount != 1:
                raise RuntimeError("Conflicting remote receipt")
        return receipt

    def _finish(self, attempt, receipt, outcomes):
        encoded = _terminal(attempt, outcomes)
        with self._transaction() as db:
            updated = db.execute(
                "UPDATE job_attempts SET outputs=? WHERE attempt_id=? AND remote_id=? "
                "AND (outputs IS NULL OR outputs=?)",
                (encoded, attempt.attempt_id, receipt.remote_id, encoded),
            )
            if updated.rowcount != 1:
                raise RuntimeError("Conflicting terminal results")

    def _record_refusal(self, attempt, code):
        with self._transaction() as db:
            db.execute(
                "INSERT INTO job_refusals(attempt_id, job_id, fingerprint, status_code) "
                "SELECT attempt_id, job_id, fingerprint, ? FROM job_attempts "
                "WHERE attempt_id=? AND fingerprint=? AND remote_id IS NULL AND outputs IS NULL",
                (code, attempt.attempt_id, attempt.fingerprint),
            )

    def _release_rejected(self, attempt_id, fingerprint, *, confirmation=None):
        with self._transaction() as db:
            if confirmation is not None:
                job_id, evidence_id = confirmation
                records = _history(db, job_id)
                if not records or records[-1].status.refusal_status not in _REFUSAL_STATUSES:
                    raise RuntimeError("No eligible unacknowledged refusal")
                current = records[-1].attempt
                if current.attempt_id != attempt_id or current.fingerprint != fingerprint:
                    raise RuntimeError("Stale refusal confirmation")
                saved = db.execute(
                    "UPDATE job_refusals SET evidence_id=?, confirmed_at=CURRENT_TIMESTAMP "
                    "WHERE attempt_id=? AND evidence_id IS NULL",
                    (evidence_id, attempt_id),
                )
                if saved.rowcount != 1:
                    raise RuntimeError("Could not record refusal confirmation")
            removed = db.execute(
                "DELETE FROM job_attempts WHERE attempt_id=? AND fingerprint=? "
                "AND remote_id IS NULL AND outputs IS NULL",
                (attempt_id, fingerprint),
            )
            if removed.rowcount != 1:
                raise RuntimeError("Reservation changed. Inspect job status before taking action.")
            db.execute("DELETE FROM job_intents WHERE attempt_id=?", (attempt_id,))

    async def _send(self, attempt, provider):
        # Only the trusted pre-create signal permits rollback. An ordinary failure,
        # cancellation or crash leaves the committed intent available for reconciliation.
        try:
            receipt = await provider.submit(attempt)
        except SubmissionRejected:
            await asyncio.to_thread(self._release_rejected, attempt.attempt_id, attempt.fingerprint)
            raise
        except Exception as error:
            code = getattr(error, "status_code", None)
            if (
                type(code) is int
                and code in _REFUSAL_STATUSES
                and getattr(error, "operation", "create") == "create"
                and not isinstance(error, TimeoutError)
            ):
                # If recording fails, preserve the original error and leave release disabled.
                with suppress(sqlite3.Error):
                    await asyncio.to_thread(self._record_refusal, attempt, code)
            raise
        return await asyncio.to_thread(self._attach, attempt, receipt)

    async def submit(
        self, job_id: str, identity: JobIdentity, rows: list[Row] | tuple[Row, ...], provider: Provider
    ) -> Receipt:
        """Reserve a new job ID and submit its immutable manifest once."""
        attempt = await asyncio.to_thread(self._initial, job_id, identity, _snapshot(rows), provider)
        return await self._send(attempt, provider)

    async def retry(
        self,
        job_id: str,
        row_ids: list[str] | tuple[str, ...],
        provider: Provider,
        *,
        after: str,
        max_attempts: int = 2,
    ) -> Receipt:
        """Authorize a bounded new attempt for selected rows from a completed job."""
        attempt = await asyncio.to_thread(
            self._retry, job_id, _snapshot(row_ids), provider, after, max_attempts
        )
        return await self._send(attempt, provider)

    async def status(self, job_id: str) -> JobStatus:
        return (await asyncio.to_thread(self._read, job_id))[-1].status

    async def confirm_not_created(
        self, job_id: str, *, attempt_id: str, fingerprint: str, evidence_id: str
    ) -> None:
        """Release one refused attempt only after independent verification by an authorized operator."""
        if type(evidence_id) is not str or not re.fullmatch(r"[a-zA-Z0-9][a-zA-Z0-9_.-]{0,127}", evidence_id):
            raise ValueError("Provide a short opaque reference to independent evidence")
        await asyncio.to_thread(
            self._release_rejected, _text(attempt_id), _text(fingerprint), confirmation=(job_id, evidence_id)
        )

    async def find(self, job_id: str, provider: Finder) -> Lookup:
        """Search the provider's listing for an unknown submission. Never attach, submit or release."""
        record = (await asyncio.to_thread(self._read, job_id))[-1]
        if record.status.state != "unknown":
            raise RuntimeError("Job already has a receipt")
        since = None if record.recorded_at is None else record.recorded_at - _CLOCK_ALLOWANCE
        lookup = await provider.find(record.attempt, since)
        if type(lookup) is not Lookup or type(lookup.complete) is not bool:
            raise ValueError("Expected a lookup result")
        for remote_ids in (lookup.matches, lookup.possible):
            if type(remote_ids) is not tuple:
                raise ValueError("Expected a tuple of remote job IDs")
        _unique(lookup.matches + lookup.possible)
        return lookup

    async def reconcile(self, job_id: str, remote_id: str, provider: Provider) -> Receipt:
        """Ask the trusted provider to verify an operator-selected remote job."""
        record = (await asyncio.to_thread(self._read, job_id))[-1]
        if record.status.state != "unknown":
            raise RuntimeError("Job already has a receipt")
        receipt = await provider.inspect(_text(remote_id), record.attempt)
        return await asyncio.to_thread(self._attach, record.attempt, receipt, remote_id)

    async def poll(self, job_id: str, provider: Provider) -> bool:
        """Check once. True means terminal, possibly with unsuccessful rows."""
        record = (await asyncio.to_thread(self._read, job_id))[-1]
        if record.outcomes is not None:
            return True
        if record.status.remote_id is None:
            raise RuntimeError("Unknown submission. Reconcile before polling.")
        current = record.attempt
        receipt = Receipt(record.status.remote_id, current.attempt_id, current.fingerprint)
        outcomes = await provider.poll(receipt, current)
        if outcomes is None:
            return False
        await asyncio.to_thread(self._finish, current, receipt, outcomes)
        return True

    async def results(self, job_id: str) -> tuple[Outcome, ...]:
        """Read the latest terminal outcome for each original row in manifest order."""
        records = await asyncio.to_thread(self._read, job_id)
        return tuple(_results(records).values())


class DemoProvider:
    """An in-memory remote service for the offline example. Its first reply gets lost."""

    def __init__(self):
        self.attempts = {}

    def validate(self, attempt):
        if attempt.identity.provider != "demo":
            raise ValueError("Unexpected provider")

    async def submit(self, attempt):
        remote_id = f"batch-{len(self.attempts) + 1}"
        self.attempts[remote_id] = attempt
        if remote_id == "batch-1":
            raise TimeoutError("Lost create response")
        return await self.inspect(remote_id, attempt)

    async def inspect(self, remote_id, attempt):
        if self.attempts[remote_id] != attempt:
            raise ValueError("Different remote input")
        return Receipt(remote_id, attempt.attempt_id, attempt.fingerprint)

    async def find(self, attempt, since):
        return Lookup(tuple(key for key, value in self.attempts.items() if value == attempt))

    async def poll(self, receipt, attempt):
        await self.inspect(receipt.remote_id, attempt)
        return tuple(
            Outcome(row.row_id, "expired")
            if receipt.remote_id == "batch-1" and row.row_id == "b"
            else Outcome(row.row_id, "success", row.payload.upper())
            for row in reversed(attempt.rows)
        )


async def demo(path):
    provider = DemoProvider()
    rows = (Row("a", "first"), Row("b", "second"))
    try:
        await DurableJobs(path).submit("example", JobIdentity("demo", "uppercase", "v1"), rows, provider)
    except TimeoutError:
        pass
    jobs = DurableJobs(path)
    print("After restart:", (await jobs.status("example")).state)
    remote_id = (await jobs.find("example", provider)).remote_id
    if remote_id is None:
        raise RuntimeError("A person must investigate")
    receipt = await jobs.reconcile("example", remote_id, provider)
    await jobs.poll("example", provider)
    print("Initial outcomes:", [item.status for item in await jobs.results("example")])
    await jobs.retry("example", ["b"], provider, after=receipt.attempt_id)
    await jobs.poll("example", provider)
    print("Final outcomes:", [item.status for item in await jobs.results("example")])


if __name__ == "__main__":
    with tempfile.TemporaryDirectory() as directory:
        asyncio.run(demo(Path(directory) / "jobs.sqlite"))
