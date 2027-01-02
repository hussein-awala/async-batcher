"""Use Claude Message Batches for independent requests recorded by DurableJobs."""

from __future__ import annotations

import asyncio
import json
import re
from functools import wraps
from typing import TYPE_CHECKING

from examples.recipes.durable_jobs import Lookup, Outcome, Receipt
from examples.recipes.support import unique_json_fields

if TYPE_CHECKING:
    from anthropic import AsyncAnthropic
    from anthropic.types.messages import MessageBatch, MessageBatchIndividualResponse
    from examples.recipes.durable_jobs import Attempt

_LISTED_BATCHES = 10_000
_INPUT_BYTES = 5 * 1024**2
_RESULT_BYTES = 16 * 1024**2
_FIELDS = {"model", "max_tokens", "messages", "system", "output_config"}
_COUNTS = ("succeeded", "errored", "canceled", "expired")


class ClaudeBatchError(RuntimeError):
    """A provider operation could not be verified. No request or response data is included."""

    def __init__(self, message: str, *, status_code: int | None = None):
        self.status_code = status_code
        detail = f" (HTTP {status_code})" if status_code is not None else ""
        super().__init__(message + detail)


def _operation(message: str):
    # SDK exceptions can contain the complete error body. Leave cancellation alone.
    def protect(function):
        @wraps(function)
        async def run(*args, **kwargs):
            status = None
            try:
                async with asyncio.timeout(180):
                    return await function(*args, **kwargs)
            except Exception as error:
                code = getattr(error, "status_code", None)
                if type(code) is int:
                    status = code
            # Raise outside the handler so the SDK error is not attached as context.
            raise ClaudeBatchError(message, status_code=status)

        return run

    return protect


def _custom_ids(attempt: Attempt) -> dict[str, str]:
    """Map provider IDs to rows. The attempt prefix is the only ownership proof a batch can carry."""
    if not re.fullmatch(r"[0-9a-f]{32}", attempt.attempt_id):
        raise ValueError("Expected a journal attempt ID")
    return {f"{attempt.attempt_id}_{index}": row.row_id for index, row in enumerate(attempt.rows)}


def _requests(attempt: Attempt, provider: str) -> list[dict]:
    if attempt.identity.provider != provider or not 1 <= len(attempt.rows) <= 1_000:
        raise ValueError("Unexpected provider scope or row count")
    requests = []
    size = 0
    for key, row in zip(_custom_ids(attempt), attempt.rows, strict=True):
        size += len(row.payload.encode()) + 128
        if size > _INPUT_BYTES:
            raise ValueError("Oversized batch")
        body = json.loads(row.payload, object_pairs_hook=unique_json_fields)
        if (
            not isinstance(body, dict)
            or body.keys() - _FIELDS
            or body.get("model") != attempt.identity.model
            or type(body.get("max_tokens")) is not int
            or body["max_tokens"] < 1
            or not isinstance(body.get("messages"), list)
            or not body["messages"]
            or not all(isinstance(item, dict) for item in body["messages"])
            or body["messages"][-1].get("role") != "user"
        ):
            raise ValueError("Expected an independent Messages request without tools or streaming")
        requests.append({"custom_id": key, "params": body})
    return requests


def _outcome(row_id: str, item: MessageBatchIndividualResponse) -> Outcome:
    kind = item.result.type
    if kind == "expired":
        return Outcome(row_id, "expired")
    if kind in ("errored", "canceled"):
        return Outcome(row_id, "failed")
    message = item.result.message
    if message.type != "message" or message.role != "assistant" or not isinstance(message.content, list):
        raise ValueError("Malformed message")
    if message.stop_reason not in ("end_turn", "stop_sequence"):
        # A refusal or truncated answer is billed output, yet it is not a usable answer.
        return Outcome(row_id, "failed")
    return Outcome(row_id, "success", message.to_json(indent=None))


class ClaudeBatchJobs:
    """Borrow one AsyncAnthropic client whose credential belongs to one workspace."""

    def __init__(self, client: AsyncAnthropic, *, workspace: str) -> None:
        if type(workspace) is not str or not re.fullmatch(r"[a-zA-Z0-9_-]{1,128}", workspace):
            raise ValueError("Name the workspace that owns this credential")
        self._provider = f"anthropic:{workspace}"
        # Automatic retries of a create could submit and bill the same work twice.
        self._batches = client.with_options(max_retries=0, timeout=60.0).messages.batches

    def validate(self, attempt: Attempt) -> None:
        """Check every request before the SQLite owner records a submission intent."""
        try:
            _requests(attempt, self._provider)
        except (ValueError, TypeError, RecursionError):
            raise ValueError("Invalid Claude batch scope, limits or request") from None

    def _verify(self, batch: MessageBatch, attempt: Attempt, remote_id: str) -> None:
        counts = batch.request_counts
        values = [counts.processing, *(getattr(counts, name) for name in _COUNTS)]
        if (
            attempt.identity.provider != self._provider
            or batch.id != remote_id
            or batch.type != "message_batch"
            or batch.processing_status not in ("in_progress", "canceling", "ended")
            or any(type(value) is not int or value < 0 for value in values)
            or sum(values) != len(attempt.rows)
        ):
            raise ValueError("Mismatched batch")

    @_operation("Claude batch submission unconfirmed. Reconcile before taking action.")
    async def submit(self, attempt: Attempt) -> Receipt:
        """Issue one create. There is no earlier upload, so every failure keeps the intent."""
        requests = await asyncio.to_thread(_requests, attempt, self._provider)
        batch = await self._batches.create(requests=requests)
        self._verify(batch, attempt, batch.id)
        return Receipt(batch.id, attempt.attempt_id, attempt.fingerprint)

    async def _ended(self, remote_id: str, attempt: Attempt) -> tuple[Outcome, ...] | None:
        batch = await self._batches.retrieve(remote_id)
        self._verify(batch, attempt, remote_id)
        if batch.processing_status != "ended":
            return None
        remaining = _custom_ids(attempt)
        counted = dict.fromkeys(_COUNTS, 0)
        outcomes = []
        budget = _RESULT_BYTES
        decoder = await self._batches.results(remote_id)
        try:
            async for item in decoder:
                # Results arrive in any order. Reject unknown and repeated IDs.
                outcome = _outcome(remaining.pop(item.custom_id), item)
                counted[item.result.type] += 1
                budget -= len((outcome.value or "").encode())
                if budget < 0:
                    raise ValueError("Oversized batch results")
                outcomes.append(outcome)
        finally:
            await decoder.close()
        if remaining or any(counted[name] != getattr(batch.request_counts, name) for name in _COUNTS):
            raise ValueError("Incomplete batch results")
        return tuple(outcomes)

    @_operation("Could not search the Claude batches. The submission is still unknown.")
    async def find(self, attempt: Attempt, since: float | None) -> Lookup:
        """Read one result of each ended batch of the same size. A running batch is only possible."""
        if attempt.identity.provider != self._provider:
            raise ValueError("Unexpected provider scope")
        expected = _custom_ids(attempt)
        matches, possible, seen = [], [], 0
        async for batch in self._batches.list(limit=1000):
            if since is not None and batch.created_at.timestamp() < since:
                break  # Claude documents that the newest batches come first.
            if seen == _LISTED_BATCHES:
                return Lookup(tuple(matches), tuple(possible), complete=False)
            seen += 1
            counts = batch.request_counts
            if sum((counts.processing, *(getattr(counts, name) for name in _COUNTS))) != len(attempt.rows):
                continue
            if batch.processing_status != "ended" or batch.archived_at is not None:
                possible.append(batch.id)
                continue
            decoder = await self._batches.results(batch.id)
            try:
                async for item in decoder:
                    if item.custom_id in expected:
                        matches.append(batch.id)
                    break
            finally:
                await decoder.close()
        return Lookup(tuple(matches), tuple(possible))

    @_operation("Could not verify the Claude batch. An unfinished batch cannot be verified yet.")
    async def inspect(self, remote_id: str, attempt: Attempt) -> Receipt:
        """Prove ownership from the custom IDs, which only an ended batch returns."""
        if await self._ended(remote_id, attempt) is None:
            raise ValueError("Unfinished batch")
        return Receipt(remote_id, attempt.attempt_id, attempt.fingerprint)

    @_operation("Claude batch poll failed. Verify the job and retry polling.")
    async def poll(self, receipt: Receipt, attempt: Attempt) -> tuple[Outcome, ...] | None:
        """Return every outcome once the whole batch has ended, or None while it runs."""
        if receipt != Receipt(receipt.remote_id, attempt.attempt_id, attempt.fingerprint):
            raise ValueError("Mismatched local receipt")
        return await self._ended(receipt.remote_id, attempt)
