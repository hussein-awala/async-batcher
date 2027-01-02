"""Use the OpenAI Batch API for independent text requests recorded by DurableJobs."""

from __future__ import annotations

import asyncio
import json
import re
import warnings
from functools import wraps
from io import BytesIO
from typing import TYPE_CHECKING

from examples.recipes.durable_jobs import Lookup, Outcome, Receipt, SubmissionRejected
from openai import APIStatusError

if TYPE_CHECKING:
    from examples.recipes.durable_jobs import Attempt
    from openai import AsyncOpenAI
    from openai.types import Batch

_LISTED_BATCHES = 10_000
_ENDPOINT = "/v1/responses"
_INPUT_BYTES = 5 * 1024**2
_RESULT_BYTES = 16 * 1024**2
_PENDING = {"validating", "in_progress", "finalizing", "cancelling"}
_TERMINAL = {"completed", "failed", "expired", "cancelled"}


class BatchJobError(RuntimeError):
    """A provider operation could not be verified. No request or response data is included."""

    def __init__(self, message: str, *, operation: str | None = None, status_code: int | None = None):
        self.operation = operation
        self.status_code = status_code
        super().__init__(message)


class ResultSizeWarning(UserWarning):
    """Preflight detected a risk of exceeding the local result-file or journal budget."""


def _operation(message: str):
    # SDK exceptions can contain the complete error body. Leave cancellation alone.
    def protect(function):
        @wraps(function)
        async def run(*args, **kwargs):
            try:
                async with asyncio.timeout(180):
                    return await function(*args, **kwargs)
            except Exception:
                pass
            raise BatchJobError(message) from None

        return run

    return protect


def _unique_fields(pairs):
    fields = dict(pairs)
    if len(fields) != len(pairs):
        raise ValueError("Duplicate JSON field")
    return fields


def _identifier(value: str) -> str:
    if not isinstance(value, str) or not re.fullmatch(r"[a-zA-Z0-9_-]{1,128}", value):
        raise ValueError("Expected an opaque identifier")
    return value


def _encode(value: object) -> str:
    return json.dumps(value, ensure_ascii=False, allow_nan=False, separators=(",", ":"))


def _input_file(attempt: Attempt, project: str, *, preflight: bool = False) -> bytes:
    if attempt.identity.provider != f"openai:{project}" or not 1 <= len(attempt.rows) <= 1_000:
        raise ValueError("Unexpected provider scope or row count")
    _identifier(attempt.attempt_id)
    _identifier(attempt.fingerprint)
    ids = set()
    data = bytearray()
    estimated_bytes = 0
    uncapped = False
    for row in attempt.rows:
        key = _identifier(row.row_id)
        if key in ids or len(row.payload) > _INPUT_BYTES:
            raise ValueError("Duplicate ID or oversized request")
        ids.add(key)
        body = json.loads(row.payload, object_pairs_hook=_unique_fields)
        if (
            not isinstance(body, dict)
            or body.keys() - {"model", "input", "instructions", "max_output_tokens", "store"}
            or body.get("model") != attempt.identity.model
            or not isinstance(body.get("input"), str)
            or not body["input"].strip()
            or not isinstance(body.get("instructions", ""), str)
            or type(body.get("max_output_tokens", 16)) is not int
            or body.get("max_output_tokens", 16) < 16
            or type(body.get("store", False)) is not bool
        ):
            raise ValueError("Expected an independent text Responses request")
        line = {"custom_id": key, "method": "POST", "url": _ENDPOINT, "body": body}
        data.extend((_encode(line) + "\n").encode())
        if len(data) > _INPUT_BYTES:
            raise ValueError("Oversized input file")
        if preflight:
            # Planning allowances only. Bytes per token, metadata and JSON escaping vary.
            uncapped |= "max_output_tokens" not in body
            estimated_bytes += 8192 + 16 * body.get("max_output_tokens", 0)
    if preflight and (uncapped or estimated_bytes >= _RESULT_BYTES):
        reason = "Some rows omit max_output_tokens" if uncapped else "The estimated results are large"
        warnings.warn(
            f"{reason}. Results may exceed the 16 MiB file or journal limit. "
            "Set smaller output limits or split the job before submission.",
            ResultSizeWarning,
            stacklevel=2,
        )
    return bytes(data)


def _outcome(line: bytes) -> Outcome:
    row = json.loads(line.decode(), object_pairs_hook=_unique_fields)
    key = _identifier(row["custom_id"])
    error, response = row.get("error"), row.get("response")
    if error is not None:
        if response is not None or not isinstance(error.get("code"), str):
            raise ValueError("Malformed batch error")
        return Outcome(key, "expired" if error["code"] == "batch_expired" else "failed")
    code = response["status_code"]
    if type(code) is not int or (code != 200 and not 400 <= code <= 599):
        raise ValueError("Unexpected response status")
    if code != 200:
        return Outcome(key, "failed")
    body = response["body"]
    if body.get("object") != "response" or not isinstance(body.get("id"), str) or not body["id"]:
        raise ValueError("Malformed response")
    if body["status"] in {"failed", "cancelled", "incomplete"}:
        return Outcome(key, "failed")
    if body["status"] != "completed" or body.get("error") is not None or not isinstance(body["output"], list):
        raise ValueError("Unexpected response state")
    return Outcome(key, "success", _encode(body))


def _read_rows(data: bytes, remaining: set[str]) -> list[Outcome]:
    outcomes = []
    for line in BytesIO(data):
        outcome = _outcome(line)
        remaining.remove(outcome.row_id)  # Reject duplicates across files and unknown IDs.
        outcomes.append(outcome)
    return outcomes


class OpenAIBatchJobs:
    """Borrow one project-scoped AsyncOpenAI client. The application owns its lifetime."""

    def __init__(self, client: AsyncOpenAI) -> None:
        self._project = _identifier(client.project)
        self._client = client.with_options(max_retries=0, timeout=60.0)

    def validate(self, attempt: Attempt) -> None:
        """Check the exact upload before the SQLite owner records a submission intent."""
        try:
            _input_file(attempt, self._project, preflight=True)
        except (ValueError, TypeError, RecursionError):
            raise ValueError("Invalid OpenAI batch scope, limits or request") from None

    def _metadata(self, attempt: Attempt, file_id: str) -> dict[str, str]:
        return {
            "attempt_id": attempt.attempt_id,
            "fingerprint": attempt.fingerprint,
            "project": self._project,
            "input_file_id": _identifier(file_id),
        }

    def _verify(self, batch: Batch, attempt: Attempt, remote_id: str, file_id: str) -> Receipt:
        if (
            batch.id != _identifier(remote_id)
            or batch.object != "batch"
            or batch.endpoint != _ENDPOINT
            or batch.completion_window != "24h"
            or batch.input_file_id != file_id
            or batch.metadata != self._metadata(attempt, file_id)
            or batch.model not in (None, attempt.identity.model)
            or batch.status not in _PENDING | _TERMINAL
        ):
            raise ValueError("Mismatched batch")
        return Receipt(remote_id, attempt.attempt_id, attempt.fingerprint)

    async def submit(self, attempt: Attempt) -> Receipt:
        """Only release an intent when no create request could have been sent."""
        phase = "upload"
        status = None
        try:
            async with asyncio.timeout(180):
                data = await asyncio.to_thread(_input_file, attempt, self._project)
                uploaded = await self._client.files.create(file=("requests.jsonl", data), purpose="batch")
                metadata = self._metadata(attempt, uploaded.id)
                phase = "create"
                batch = await self._client.batches.create(
                    input_file_id=uploaded.id,
                    endpoint=_ENDPOINT,
                    completion_window="24h",
                    metadata=metadata,
                )
                return self._verify(batch, attempt, batch.id, uploaded.id)
        except APIStatusError as exc:
            if type(exc.status_code) is int and 400 <= exc.status_code <= 599:
                status = exc.status_code
        except Exception:
            pass
        # Raise outside the handler so neither exception retains the provider's sensitive body.
        if phase == "upload":
            raise SubmissionRejected("upload", status)
        detail = f" (HTTP {status})" if status is not None else ""
        raise BatchJobError(
            f"OpenAI batch {phase} unconfirmed{detail}. Reconcile before taking action.",
            operation=phase,
            status_code=status,
        )

    async def _read(self, file_id: str, limit: int) -> bytes:
        data = bytearray()
        async with self._client.files.with_streaming_response.content(_identifier(file_id)) as response:
            async for chunk in response.iter_bytes(chunk_size=65_536):
                if len(data) + len(chunk) > limit:
                    raise ValueError("Oversized batch file")
                data.extend(chunk)
        return bytes(data)

    async def _lookup(self, remote_id: str, attempt: Attempt, *, recover: bool) -> Batch:
        if attempt.identity.provider != f"openai:{self._project}":
            raise ValueError("Unexpected provider scope")
        batch = await self._client.batches.retrieve(_identifier(remote_id))
        self._verify(batch, attempt, remote_id, batch.input_file_id)
        if recover or batch.status in _TERMINAL:
            # Matching metadata alone cannot prove the uploaded prompts match the saved attempt.
            expected = await asyncio.to_thread(_input_file, attempt, self._project)
            if await self._read(batch.input_file_id, len(expected)) != expected:
                raise ValueError("Unexpected batch input")
        return batch

    @_operation("Could not search the OpenAI batches. The submission is still unknown.")
    async def find(self, attempt: Attempt, since: float | None) -> Lookup:
        """Match the metadata stored at creation. The API has no filter and documents no order."""
        if attempt.identity.provider != f"openai:{self._project}":
            raise ValueError("Unexpected provider scope")
        matches, possible, seen = [], [], 0
        async for batch in self._client.batches.list(limit=100):
            if seen == _LISTED_BATCHES:
                return Lookup(tuple(matches), tuple(possible), complete=False)
            seen += 1
            metadata = batch.metadata or {}
            if metadata.get("attempt_id") == attempt.attempt_id:
                same = metadata.get("fingerprint") == attempt.fingerprint
                (matches if same else possible).append(_identifier(batch.id))
        return Lookup(tuple(matches), tuple(possible))

    @_operation("Could not verify the OpenAI batch for recovery.")
    async def inspect(self, remote_id: str, attempt: Attempt) -> Receipt:
        """Verify an operator-supplied batch ID without issuing a new create."""
        await self._lookup(remote_id, attempt, recover=True)
        return Receipt(remote_id, attempt.attempt_id, attempt.fingerprint)

    @_operation("OpenAI batch poll failed. Verify the job and retry polling.")
    async def poll(self, receipt: Receipt, attempt: Attempt) -> tuple[Outcome, ...] | None:
        """Return confirmed row outcomes only. DurableJobs records absent IDs as missing."""
        if receipt != Receipt(receipt.remote_id, attempt.attempt_id, attempt.fingerprint):
            raise ValueError("Mismatched local receipt")
        batch = await self._lookup(receipt.remote_id, attempt, recover=False)
        if batch.status in _PENDING:
            return None
        remaining = {row.row_id for row in attempt.rows}
        outcomes = []
        output_count = 0
        budget = _RESULT_BYTES
        for file_id in (batch.output_file_id, batch.error_file_id):
            if file_id is None:
                continue
            data = await self._read(file_id, budget)
            budget -= len(data)
            rows = await asyncio.to_thread(_read_rows, data, remaining)
            if file_id == batch.output_file_id:
                # HTTP success can include incomplete model output. Count file rows, not usable answers.
                output_count = len(rows)
            outcomes.extend(rows)
        if batch.request_counts is not None:
            completed = batch.request_counts.completed
            if type(completed) is not int or completed != output_count:
                raise ValueError("Batch completion count disagrees with output file")
        if batch.status == "failed" and batch.output_file_id is None and batch.error_file_id is None:
            # File validation failed before the provider started individual requests.
            return tuple(Outcome(row.row_id, "failed") for row in attempt.rows)
        return tuple(outcomes)
