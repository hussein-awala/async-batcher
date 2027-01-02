"""Use the Gemini Batch API for independent text requests recorded by DurableJobs."""

from __future__ import annotations

import asyncio
import json
import re
from functools import wraps
from typing import TYPE_CHECKING

import httpx2
from examples.recipes.durable_jobs import Lookup, Outcome, Receipt
from examples.recipes.support import unique_json_fields

if TYPE_CHECKING:
    from examples.recipes.durable_jobs import Attempt

_LISTED_BATCHES = 10_000
_PAGE_SIZE = 100
_INPUT_BYTES = 5 * 1024**2
_RESPONSE_BYTES = 32 * 1024**2
_RESULT_BYTES = 16 * 1024**2
_FIELDS = {"contents", "systemInstruction", "generationConfig"}
_PENDING = {"PENDING", "RUNNING"}
_TERMINAL = {"SUCCEEDED", "FAILED", "CANCELLED", "EXPIRED"}


class GeminiBatchError(RuntimeError):
    """A provider operation could not be verified. No request or response data is included."""

    def __init__(self, message: str, *, status_code: int | None = None):
        self.status_code = status_code
        detail = f" (HTTP {status_code})" if status_code is not None else ""
        super().__init__(message + detail)


def _operation(message: str):
    # Provider errors can echo the request. Leave cancellation alone.
    def protect(function):
        @wraps(function)
        async def run(*args, **kwargs):
            status = None
            try:
                async with asyncio.timeout(180):
                    return await function(*args, **kwargs)
            except httpx2.HTTPStatusError as error:
                status = error.response.status_code
            except Exception:
                pass
            # Raise outside the handler so the original error is not attached as context.
            raise GeminiBatchError(message, status_code=status)

        return run

    return protect


def _display_name(attempt: Attempt) -> str:
    """Name the batch after the attempt. Both parts are hexadecimal, so no input leaks into it."""
    if not re.fullmatch(r"[0-9a-f]{32}", attempt.attempt_id) or not re.fullmatch(
        r"[0-9a-f]{64}", attempt.fingerprint
    ):
        raise ValueError("Expected a journal attempt")
    return f"{attempt.attempt_id}-{attempt.fingerprint}"


def _keys(attempt: Attempt) -> dict[str, str]:
    return {f"{attempt.attempt_id}_{index}": row.row_id for index, row in enumerate(attempt.rows)}


def _body(attempt: Attempt, provider: str) -> bytes:
    if attempt.identity.provider != provider or not 1 <= len(attempt.rows) <= 1_000:
        raise ValueError("Unexpected provider scope or row count")
    if not re.fullmatch(r"[a-zA-Z0-9][a-zA-Z0-9._-]{0,127}", attempt.identity.model):
        raise ValueError("Expected a model ID without the models/ prefix")
    requests = []
    for key, row in zip(_keys(attempt), attempt.rows, strict=True):
        request = json.loads(row.payload, object_pairs_hook=unique_json_fields)
        if (
            not isinstance(request, dict)
            or request.keys() - _FIELDS
            or not isinstance(request.get("contents"), list)
            or not request["contents"]
            or not all(isinstance(item, dict) for item in request["contents"])
            or request["contents"][-1].get("role", "user") != "user"
        ):
            raise ValueError("Expected an independent request without tools or cached content")
        requests.append({"request": request, "metadata": {"key": key}})
    batch = {"displayName": _display_name(attempt), "inputConfig": {"requests": {"requests": requests}}}
    body = json.dumps({"batch": batch}, ensure_ascii=False, allow_nan=False).encode()
    if len(body) > _INPUT_BYTES:
        raise ValueError("Oversized batch")
    return body


def _remote_id(value: str) -> str:
    if type(value) is not str or not re.fullmatch(r"batches/[a-zA-Z0-9_-]{1,128}", value):
        raise ValueError("Expected a batch name")
    return value


def _outcome(row_id: str, item: dict) -> Outcome:
    if ("error" in item) == ("response" in item):
        raise ValueError("Malformed result")
    if "error" in item:
        return Outcome(row_id, "failed")
    candidates = item["response"].get("candidates") or []
    # A blocked prompt has no candidate. A blocked or truncated answer is billed but not usable.
    if len(candidates) != 1 or candidates[0].get("finishReason") != "STOP":
        return Outcome(row_id, "failed")
    return Outcome(row_id, "success", json.dumps(item["response"], ensure_ascii=False, separators=(",", ":")))


class GeminiBatchJobs:
    """Borrow one HTTPX2 client whose base URL and API key belong to one Google Cloud project."""

    def __init__(self, client: httpx2.AsyncClient, *, project: str) -> None:
        if type(project) is not str or not re.fullmatch(r"[a-zA-Z0-9_-]{1,128}", project):
            raise ValueError("Name the project that owns this credential")
        self._client = client
        self._provider = f"gemini:{project}"

    def validate(self, attempt: Attempt) -> None:
        """Check every request before the SQLite owner records a submission intent."""
        try:
            _body(attempt, self._provider)
        except (ValueError, TypeError, RecursionError):
            raise ValueError("Invalid Gemini batch scope, limits or request") from None

    async def _call(self, method: str, path: str, **options) -> dict:
        data = bytearray()
        async with self._client.stream(
            method, f"/v1beta/{path}", timeout=60.0, follow_redirects=False, **options
        ) as response:
            if response.status_code != 200:
                raise httpx2.HTTPStatusError("Refused", request=response.request, response=response)
            async for chunk in response.aiter_bytes():
                data.extend(chunk)
                if len(data) > _RESPONSE_BYTES:
                    raise ValueError("Oversized response")
        value = await asyncio.to_thread(json.loads, data, object_pairs_hook=unique_json_fields)
        if not isinstance(value, dict):
            raise ValueError("Expected a JSON object")
        return value

    def _verify(self, operation: dict, attempt: Attempt, remote_id: str) -> str:
        """Check the name, model and size, then return the state without its prefix."""
        metadata = operation["metadata"]
        state = metadata["state"].removeprefix("BATCH_STATE_").removeprefix("JOB_STATE_")
        count = metadata.get("batchStats", {}).get("requestCount")  # An int64 arrives as a string.
        if (
            attempt.identity.provider != self._provider
            or _remote_id(operation["name"]) != remote_id
            or metadata["displayName"] != _display_name(attempt)
            or metadata.get("model") not in (None, f"models/{attempt.identity.model}")
            or count is not None
            and int(count) != len(attempt.rows)
            or state not in _PENDING | _TERMINAL
        ):
            raise ValueError("Mismatched batch")
        return state

    @_operation("Gemini batch submission unconfirmed. Reconcile before taking action.")
    async def submit(self, attempt: Attempt) -> Receipt:
        """Issue one create, which Gemini documents as not idempotent. Every failure keeps the intent."""
        body = await asyncio.to_thread(_body, attempt, self._provider)
        operation = await self._call(
            "POST",
            f"models/{attempt.identity.model}:batchGenerateContent",
            content=body,
            headers={"Content-Type": "application/json"},
        )
        remote_id = _remote_id(operation["name"])
        self._verify(operation, attempt, remote_id)
        return Receipt(remote_id, attempt.attempt_id, attempt.fingerprint)

    @_operation("Could not search the Gemini batches. The submission is still unknown.")
    async def find(self, attempt: Attempt, since: float | None) -> Lookup:
        """Match the display name on every page. The API documents no order for the listing."""
        if attempt.identity.provider != self._provider:
            raise ValueError("Unexpected provider scope")
        expected = _display_name(attempt)
        # Dictionaries, because a listing that shifts between pages can show one batch twice.
        matches, possible, tokens, token = {}, {}, set(), None
        for _ in range(_LISTED_BATCHES // _PAGE_SIZE):
            params = {"pageSize": _PAGE_SIZE} | ({"pageToken": token} if token else {})
            page = await self._call("GET", "batches", params=params)
            for operation in page.get("operations", []):
                name = operation["metadata"].get("displayName", "")
                if name == expected:
                    matches[_remote_id(operation["name"])] = None
                elif name.startswith(attempt.attempt_id):
                    possible[_remote_id(operation["name"])] = None
            token = page.get("nextPageToken")
            if not token:
                return Lookup(tuple(matches), tuple(possible))
            if token in tokens:
                raise ValueError("Repeated page token")
            tokens.add(token)
        return Lookup(tuple(matches), tuple(possible), complete=False)

    @_operation("Could not verify the Gemini batch for recovery.")
    async def inspect(self, remote_id: str, attempt: Attempt) -> Receipt:
        """Check the display name chosen before submission. Gemini need not return the input."""
        operation = await self._call("GET", _remote_id(remote_id))
        self._verify(operation, attempt, remote_id)
        return Receipt(remote_id, attempt.attempt_id, attempt.fingerprint)

    @_operation("Gemini batch poll failed. Verify the job and retry polling.")
    async def poll(self, receipt: Receipt, attempt: Attempt) -> tuple[Outcome, ...] | None:
        """Return every outcome of a finished batch, or None while it runs."""
        if receipt != Receipt(receipt.remote_id, attempt.attempt_id, attempt.fingerprint):
            raise ValueError("Mismatched local receipt")
        operation = await self._call("GET", _remote_id(receipt.remote_id))
        state = self._verify(operation, attempt, receipt.remote_id)
        if state in _PENDING:
            return None
        output = operation.get("response") or operation["metadata"].get("output") or {}
        results = output.get("inlinedResponses", {}).get("inlinedResponses")
        if results is None:
            if state == "SUCCEEDED":
                raise ValueError("Missing batch results")
            status = "expired" if state == "EXPIRED" else "failed"
            return tuple(Outcome(row.row_id, status) for row in attempt.rows)
        remaining = _keys(attempt)
        # Join by the echoed key, not by position. Reject unknown and repeated keys.
        outcomes = tuple(_outcome(remaining.pop(item["metadata"]["key"]), item) for item in results)
        if state == "SUCCEEDED" and remaining:
            raise ValueError("Incomplete batch results")
        if sum(len((outcome.value or "").encode()) for outcome in outcomes) > _RESULT_BYTES:
            raise ValueError("Oversized batch results")
        return outcomes
