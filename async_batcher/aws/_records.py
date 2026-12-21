from __future__ import annotations

import asyncio
import random
from typing import TYPE_CHECKING, Any

if TYPE_CHECKING:
    from collections.abc import Awaitable, Callable


class RecordBatchError(Exception):
    """A record rejected by Kinesis or Firehose after bounded retries.

    ``code`` and ``message`` are the service's error fields. ``attempts`` counts
    calls containing this record, including the initial call. No payload is kept.
    """

    def __init__(self, code: str, message: str, attempts: int):
        self.code = code
        self.message = message
        self.attempts = attempts
        super().__init__(f"{code}: {message} (after {attempts} attempt(s))")


def validate_options(
    client: object, max_batch_size: int, max_retries: int, retry_jitter: bool = False
) -> None:
    if not 1 <= max_batch_size <= 500:
        raise ValueError("max_batch_size must be between 1 and 500")
    if isinstance(max_retries, bool) or not isinstance(max_retries, int) or max_retries < 0:
        raise ValueError("max_retries must be a non-negative integer")
    if not isinstance(retry_jitter, bool):
        raise TypeError("retry_jitter must be a boolean")

    # A synchronous put can send records before awaiting its return value fails.
    # Only check SDK clients so custom async clients need no botocore import.
    try:
        from botocore.client import BaseClient
    except ModuleNotFoundError:
        return
    if isinstance(client, BaseClient):
        from aiobotocore.client import AioBaseClient

        if not isinstance(client, AioBaseClient):
            raise TypeError("Stream batching requires an asynchronous aiobotocore or aioboto3 client")


def _record_error(entry: Any, success_keys: tuple[str, ...]) -> ValueError | None:
    if not isinstance(entry, dict):
        return ValueError("record response must be a mapping")
    if "ErrorCode" in entry or "ErrorMessage" in entry:
        if (
            not isinstance(entry.get("ErrorCode"), str)
            or not entry["ErrorCode"]
            or not isinstance(entry.get("ErrorMessage", ""), str)
        ):
            return ValueError("record response contains an invalid error code or message")
        if any(key in entry for key in success_keys):
            return ValueError("record response contains both acknowledgement and error fields")
    elif not all(isinstance(entry.get(key), str) and entry[key] for key in success_keys):
        return ValueError("record response lacks an acknowledgement or error code")
    return None


async def send_records(
    operation: Callable[..., Awaitable[dict[str, Any]]],
    records: list[dict[str, Any]],
    sizes: list[int],
    *,
    max_bytes: int,
    max_retries: int,
    response_key: str,
    success_keys: tuple[str, ...],
    retry_codes: set[str],
    retry_jitter: bool = False,
    **kwargs: Any,
) -> list[dict[str, Any] | Exception]:
    """Split by service limits and retry only explicitly rejected records."""
    results: list[dict[str, Any] | Exception] = []
    start = 0
    while start < len(records):
        end = start
        size = 0
        while end < len(records) and end - start < 500 and size + sizes[end] <= max_bytes:
            size += sizes[end]
            end += 1
        if end == start:
            raise ValueError("record exceeds the request byte limit")
        pending = list(range(start, end))
        # Every slot is replaced by an acknowledgement or an error below.
        results.extend(RuntimeError("record was not processed") for _ in pending)
        for attempt in range(max_retries + 1):
            try:
                response = await operation(Records=[records[index] for index in pending], **kwargs)
                entries = response.get(response_key)
                if not isinstance(entries, list) or len(entries) != len(pending):
                    raise ValueError(f"{response_key} must contain one result per submitted record")
            except Exception as error:
                # An earlier response may already have acknowledged other records.
                # Do not replace those outcomes or resend them after a request error.
                for index in pending:
                    results[index] = error
                break
            retry = []
            for index, entry in zip(pending, entries, strict=True):
                # With a complete positional response, a malformed record cannot
                # invalidate a neighboring acknowledgement or rejection.
                invalid = _record_error(entry, success_keys)
                if invalid is not None:
                    results[index] = invalid
                    continue
                code = entry.get("ErrorCode")
                if code is None:
                    results[index] = entry
                elif code in retry_codes and attempt < max_retries:
                    retry.append(index)
                else:
                    results[index] = RecordBatchError(code, entry.get("ErrorMessage", ""), attempt + 1)
            if not retry:
                break
            pending = retry
            delay = min(0.1 * 2 ** min(attempt, 6), 5.0)
            await asyncio.sleep(random.uniform(0, delay) if retry_jitter else delay)
        start = end
    return results
