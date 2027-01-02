"""Ways to turn separate requests into service calls."""

from __future__ import annotations

import asyncio
import math
from collections.abc import Awaitable, Callable, Mapping, Set
from contextlib import AbstractAsyncContextManager, asynccontextmanager
from dataclasses import dataclass, field
from typing import TYPE_CHECKING, Any, Literal, Protocol, get_args

from async_batcher.batcher import AsyncBatcher
from async_batcher.capacity import Capacity, CapacityShare
from async_batcher.coalescing import CoalescingBatcher
from async_batcher.grouped import GroupedBatcher, GroupLimitError
from async_batcher.replay.service import ServiceModel
from async_batcher.replay.traffic import Arrival, _check_count, _check_number

if TYPE_CHECKING:
    from collections.abc import AsyncIterator, Hashable, Iterable

Call = Callable[[list[Arrival]], Awaitable[Any]]
GroupBy = Literal["group", "tenant", "length"]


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


def _check_results(results: Any, count: int) -> list[Any]:
    """Apply AsyncBatcher's result rules, so that a faulty service fails alike everywhere."""
    if results is None:
        return [None] * count
    if isinstance(results, (Mapping, Set, str, bytes, bytearray)):
        raise TypeError("call must return an ordered result collection")
    checked = list(results)
    if len(checked) != count:
        raise ValueError(f"Expected {count} results, but got {len(checked)}")
    return checked


class _SingleCalls:
    def __init__(self, call: Call, concurrency: int) -> None:
        self._call = call
        self._slots = asyncio.Semaphore(concurrency)

    async def process(self, item: Arrival, /) -> Any:
        async with self._slots:
            (result,) = _check_results(await self._call([item]), 1)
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


@dataclass(eq=False)
class _List:
    items: list[Arrival]
    tokens: float = 0
    waiting: int = 0
    task: asyncio.Task[Any] | None = None


class _ReadyLists:
    """Join requests that arrive at the same instant, as a caller holding a list would."""

    def __init__(self, call: Call, max_batch_size: int, max_batch_tokens: float, concurrency: int) -> None:
        self._call = call
        self._max_batch_size = max_batch_size
        self._max_batch_tokens = max_batch_tokens
        self._slots = asyncio.Semaphore(concurrency)
        self._open: dict[Hashable, _List] = {}
        self._tasks: set[asyncio.Task[Any]] = set()

    async def _send(self, key: Hashable, batch: _List) -> Any:
        # Requests of one instant are submitted in one event-loop turn. Let all of them join.
        await asyncio.sleep(0)
        if self._open.get(key) is batch:
            del self._open[key]
        async with self._slots:
            return _check_results(await self._call(batch.items), len(batch.items))

    async def finish(self) -> None:
        """Wait for calls that their callers have left, including the calls' own cleanup."""
        await asyncio.gather(*self._tasks, return_exceptions=True)

    async def process(self, item: Arrival, /) -> Any:
        if item.size > self._max_batch_tokens:
            raise ValueError("size exceeds max_batch_tokens")
        key = (item.at, item.group)
        batch = self._open.get(key)
        if batch is None or batch.tokens + item.size > self._max_batch_tokens:
            batch = self._open[key] = _List([])
            batch.task = asyncio.create_task(self._send(key, batch))
            self._tasks.add(batch.task)
            batch.task.add_done_callback(self._tasks.discard)
        assert batch.task is not None
        index = len(batch.items)
        batch.items.append(item)
        batch.tokens += item.size
        if len(batch.items) == self._max_batch_size:
            del self._open[key]
        batch.waiting += 1
        try:
            # One caller leaving must not cancel the list for the others.
            await asyncio.wait((batch.task,))
        finally:
            batch.waiting -= 1
            if not batch.waiting:
                batch.task.cancel()  # Has no effect on a finished list.
        result = batch.task.result()[index]
        if isinstance(result, (Exception, asyncio.CancelledError)):
            raise result
        return result


def ready_lists(
    *, max_batch_size: int = 32, max_batch_tokens: float | None = None, concurrency: int = 1
) -> Policy:
    """Send requests that arrive together as one list, without waiting for others.

    This is what an application can do without this library when it already holds its
    requests. Lists never mix groups, and are split at either batch limit.
    """
    _check_count("max_batch_size", max_batch_size)
    if max_batch_tokens is not None:
        _check_number("max_batch_tokens", max_batch_tokens, positive=True)
    _check_count("concurrency", concurrency)

    @asynccontextmanager
    async def build(call: Call) -> AsyncIterator[Client]:
        tokens = math.inf if max_batch_tokens is None else max_batch_tokens
        lists = _ReadyLists(call, max_batch_size, tokens, concurrency)
        try:
            yield lists
        finally:
            await lists.finish()

    settings = {
        "max_batch_size": max_batch_size,
        "max_batch_tokens": max_batch_tokens,
        "concurrency": concurrency,
    }
    return Policy("ready_lists", build, settings)


def group_key(item: Arrival, group_by: GroupBy) -> Hashable:
    """Compute what must be equal for two requests to share a call."""
    if group_by == "group":
        return item.group
    if group_by == "tenant":
        return item.tenant
    # Sizes within (8, 16], (16, 32] and so on. Padding then stays below half of a call.
    mantissa, exponent = math.frexp(item.size)
    return item.group, exponent - (mantissa == 0.5)


_Child = tuple[AsyncBatcher[Arrival, Any], CoalescingBatcher["Hashable", Arrival, Any]]


class _SharedDuplicates:
    """One coalescing wrapper per group. CoalescingBatcher cannot wrap a GroupedBatcher."""

    def __init__(
        self,
        create: Callable[[], AsyncBatcher[Arrival, Any]],
        key: Callable[[Arrival], Hashable],
        max_groups: int,
    ) -> None:
        self._create = create
        self._key = key
        self._max_groups = max_groups
        # Ordered by last use, oldest first.
        self._children: dict[Hashable, _Child] = {}
        self._closing: set[asyncio.Task[None]] = set()

    def _idle_key(self) -> Hashable:
        for key, (_, sharing) in self._children.items():
            if not sharing.in_flight_keys and not sharing.waiting_callers:
                return key
        raise GroupLimitError("All batch groups are busy; wait or increase max_groups")

    async def process(self, item: Arrival, /) -> Any:
        key = self._key(item)
        child = self._children.pop(key, None)
        if child is None:
            if len(self._children) >= self._max_groups:
                # Like GroupedBatcher, reuse the slot of a group without work.
                closing = asyncio.create_task(self._close(self._children.pop(self._idle_key())))
                self._closing.add(closing)
                closing.add_done_callback(self._closing.discard)
            batcher = self._create()
            limit = 1_000_000  # Traffic is already in memory, so its length is the real bound.
            child = batcher, CoalescingBatcher(batcher, key=_duplicate_key, max_keys=limit, max_waiters=limit)
        self._children[key] = child
        return await child[1].process(item)

    @staticmethod
    async def _close(child: _Child) -> None:
        batcher, sharing = child
        await sharing.aclose()
        await batcher.stop()

    async def stop(self) -> None:
        await asyncio.gather(*self._closing, *(self._close(child) for child in self._children.values()))


def _duplicate_key(item: Arrival) -> Hashable:
    return id(item) if item.key is None else (item.tenant, item.group, item.key)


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
    max_concurrent_calls: int | None = None,
    share_duplicates: bool = False,
    name: str = "dynamic",
) -> Policy:
    """Send requests through AsyncBatcher, or GroupedBatcher when group_by is set.

    With group_by, every limit applies to each group separately, including concurrency.

    Args:
        max_batch_tokens: Limit on the total size of a batch.
        discard_cancelled: Drop waiting requests whose caller left. Has no effect with
            share_duplicates, because another caller may still join such a request.
        group_by: Keep groups or tenants apart. "length" also keeps groups apart, and
            separates sizes at powers of two to limit padding.
        max_concurrent_calls: Limit on calls at once across all groups of one worker, through
            a shared Capacity. A batch keeps accepting requests while it waits for its turn.
        share_duplicates: Let requests join one that is still in progress with the same
            tenant, group and key, through CoalescingBatcher.
        name: Label for the report.
    """
    options: dict[str, Any] = {
        "max_batch_size": max_batch_size,
        "max_queue_time": max_queue_time,
        "concurrency": concurrency,
        "max_queue_size": max_queue_size,
        "discard_cancelled": discard_cancelled,
    }
    settings = {**options, "max_batch_tokens": max_batch_tokens, "group_by": group_by}
    if group_by is not None and group_by not in get_args(GroupBy):
        raise ValueError("group_by must be 'group', 'tenant', 'length' or None")
    if not isinstance(share_duplicates, bool):
        raise ValueError("share_duplicates must be a boolean")
    settings |= {"max_concurrent_calls": max_concurrent_calls, "share_duplicates": share_duplicates}
    if max_concurrent_calls is not None:
        _check_count("max_concurrent_calls", max_concurrent_calls)
    if max_batch_tokens is not None:
        _check_number("max_batch_tokens", max_batch_tokens, positive=True)
        options |= {"max_batch_cost": max_batch_tokens, "item_cost": lambda item: item.size}
    # Service errors can quote a request. They are counted by type in the report instead.
    options["log_exceptions"] = False

    def create(call: Call, capacity: CapacityShare | None = None) -> AsyncBatcher[Arrival, Any]:
        return AsyncBatcher.from_callable(call, capacity=capacity, **options)

    create(ServiceModel().start())  # Report invalid settings now, not when a run starts.
    if group_by is not None:
        _check_count("max_groups", max_groups)
        settings["max_groups"] = max_groups

    def key(item: Arrival) -> Hashable:
        return None if group_by is None else group_key(item, group_by)

    @asynccontextmanager
    async def build(call: Call) -> AsyncIterator[Client]:
        capacity = None
        if max_concurrent_calls is not None:
            capacity = Capacity(max_concurrent=max_concurrent_calls).share()
        client: AsyncBatcher[Arrival, Any] | GroupedBatcher[Hashable, Arrival, Any] | _SharedDuplicates
        if share_duplicates:
            client = _SharedDuplicates(lambda: create(call, capacity), key, max_groups)
        elif group_by is None:
            client = create(call, capacity)
        else:
            client = GroupedBatcher(
                lambda _: create(call, capacity),
                group_key=key,
                max_groups=max_groups,
                log_exceptions=False,
                discard_cancelled=discard_cancelled,
            )
        try:
            yield client
        finally:
            await client.stop()

    return Policy(name, build, settings)


def standard_policies(
    traffic: Iterable[Arrival],
    *,
    max_batch_size: int = 32,
    max_queue_time: float = 0.01,
    concurrency: int = 1,
    max_batch_tokens: float | None = None,
) -> list[Policy]:
    """Choose the policies worth comparing on this traffic, starting with single calls.

    Every policy may run the same number of calls at once per worker, so differences come
    from grouping alone. Length groups need more than one size, and shared duplicates
    need repeated keys. Without those, the policy is left out. ``max_batch_tokens`` limits
    every call, so traffic with a larger request is refused.
    """
    arrivals = list(traffic)
    if max_batch_tokens is not None and any(item.size > max_batch_tokens for item in arrivals):
        raise ValueError("traffic contains a request larger than max_batch_tokens")
    grouped = any(item.group is not None for item in arrivals)

    def batches(group_by: GroupBy | None, *, name: str, share_duplicates: bool = False) -> Policy:
        keys = {group_key(item, group_by) for item in arrivals} if group_by else ()
        return dynamic_batches(
            max_batch_size=max_batch_size,
            max_queue_time=max_queue_time,
            concurrency=concurrency,
            max_batch_tokens=max_batch_tokens,
            group_by=group_by,
            max_groups=max(1, len(keys)),
            max_concurrent_calls=concurrency if group_by else None,
            share_duplicates=share_duplicates,
            name=name,
        )

    ordinary: GroupBy | None = "group" if grouped else None
    policies = [
        single_calls(concurrency=concurrency),
        ready_lists(
            max_batch_size=max_batch_size, max_batch_tokens=max_batch_tokens, concurrency=concurrency
        ),
        batches(ordinary, name="dynamic"),
    ]
    if len({(item.group, item.size) for item in arrivals}) > len({item.group for item in arrivals}):
        policies.append(batches("length", name="length_groups"))
    keys = [_duplicate_key(item) for item in arrivals if item.key is not None]
    if len(set(keys)) < len(keys):
        policies.append(batches(ordinary, name="shared_duplicates", share_duplicates=True))
    return policies
