"""Ways to turn separate requests into service calls."""

from __future__ import annotations

import asyncio
from collections.abc import Awaitable, Callable
from contextlib import AbstractAsyncContextManager, asynccontextmanager
from dataclasses import dataclass, field
from typing import TYPE_CHECKING, Any, Literal, Protocol

from async_batcher.batcher import AsyncBatcher
from async_batcher.grouped import GroupedBatcher
from async_batcher.replay.service import ServiceModel
from async_batcher.replay.traffic import Arrival, _check_count, _check_number

if TYPE_CHECKING:
    from collections.abc import AsyncIterator, Mapping

Call = Callable[[list[Arrival]], Awaitable[Any]]
GroupBy = Literal["group", "tenant"]


class Client(Protocol):
    """What a request uses. AsyncBatcher and the grouped and coalescing wrappers all fit."""

    async def process(self, item: Arrival, /) -> Any: ...


@dataclass(frozen=True)
class Policy:
    """A named way to send requests.

    Args:
        name: Label for the report.
        build: Receives the bulk call and returns an async context manager that yields a
            Client. It runs once per simulated worker, so workers share nothing.
            ``lambda call: AsyncBatcher.from_callable(call, ...)`` is a complete example.
        settings: JSON-compatible settings to copy into the report. ``max_batch_size``
            also sets the limit that batch fill is measured against.
    """

    name: str
    build: Callable[[Call], AbstractAsyncContextManager[Client]]
    settings: Mapping[str, Any] = field(default_factory=dict)


class _SingleCalls:
    def __init__(self, call: Call, concurrency: int) -> None:
        self._call = call
        self._slots = asyncio.Semaphore(concurrency)

    async def process(self, item: Arrival, /) -> Any:
        async with self._slots:
            results = await self._call([item])
        # Like AsyncBatcher, accept None and raise an exception returned for this item.
        (result,) = (None,) if results is None else results
        if isinstance(result, (Exception, asyncio.CancelledError)):
            raise result
        return result


def single_calls(*, concurrency: int = 8) -> Policy:
    """Send each request alone, with at most this many calls at once per worker."""
    _check_count("concurrency", concurrency)

    @asynccontextmanager
    async def build(call: Call) -> AsyncIterator[Client]:
        yield _SingleCalls(call, concurrency)

    return Policy("single", build, {"max_batch_size": 1, "concurrency": concurrency})


def dynamic_batches(
    *,
    max_batch_size: int = 32,
    max_queue_time: float = 0.01,
    concurrency: int = 1,
    max_queue_size: int = -1,
    max_batch_tokens: float | None = None,
    discard_cancelled: bool = False,
    group_by: GroupBy | None = None,
    max_groups: int = 128,
) -> Policy:
    """Send requests through AsyncBatcher, or GroupedBatcher when group_by is set.

    ``max_batch_tokens`` limits the total size of a batch. With group_by, every other
    limit applies to each group separately, including concurrency.
    """
    options: dict[str, Any] = {
        "max_batch_size": max_batch_size,
        "max_queue_time": max_queue_time,
        "concurrency": concurrency,
        "max_queue_size": max_queue_size,
        "discard_cancelled": discard_cancelled,
    }
    settings = {**options, "max_batch_tokens": max_batch_tokens, "group_by": group_by}
    if group_by not in (None, "group", "tenant"):
        raise ValueError("group_by must be 'group', 'tenant' or None")
    if max_batch_tokens is not None:
        _check_number("max_batch_tokens", max_batch_tokens, positive=True)
        options |= {"max_batch_cost": max_batch_tokens, "item_cost": lambda item: item.size}
    # Service errors can quote a request. They are counted by type in the report instead.
    options["log_exceptions"] = False

    def create(call: Call) -> AsyncBatcher[Arrival, Any]:
        return AsyncBatcher.from_callable(call, **options)

    create(ServiceModel().start())  # Report invalid settings now, not when a run starts.
    if group_by is None:
        return Policy("dynamic", create, settings)
    _check_count("max_groups", max_groups)
    settings["max_groups"] = max_groups

    def create_grouped(call: Call) -> GroupedBatcher[str | None, Arrival, Any]:
        return GroupedBatcher(
            lambda _: create(call),
            group_key=lambda item: getattr(item, group_by),
            max_groups=max_groups,
            log_exceptions=False,
        )

    return Policy("dynamic", create_grouped, settings)
