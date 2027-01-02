"""Provider limits shared by several batchers on one event loop."""

from __future__ import annotations

import asyncio
import math
from collections import deque
from contextlib import asynccontextmanager, suppress
from contextvars import Context
from dataclasses import dataclass
from numbers import Real
from threading import Lock
from typing import TYPE_CHECKING, TypeVar

if TYPE_CHECKING:
    from collections.abc import AsyncIterator, Callable

T = TypeVar("T")


def _number(value: object, name: str, *, positive: bool = False) -> float:
    try:
        valid = not isinstance(value, bool) and isinstance(value, Real) and math.isfinite(value)
        number = float(value) if valid else 0.0
    except OverflowError:
        valid = False
    if not valid or number < 0 or (positive and number == 0):
        raise ValueError(f"{name} must be a finite, {'positive' if positive else 'nonnegative'} number")
    return number


def _slots(value: int | None) -> int | None:
    if value is not None and (isinstance(value, bool) or not isinstance(value, int) or value < 1):
        raise ValueError("max_concurrent must be a positive integer or None")
    return value


class _Rate:
    """Spend now and make later work wait, so a cost may exceed the allowance."""

    def __init__(self, per_minute: float | None, name: str, burst: float) -> None:
        self._interval = 0.0 if per_minute is None else 60 / _number(per_minute, name, positive=True)
        self._burst = burst
        self._paid_until = -math.inf
        self._refunded = 0.0

    @property
    def ready_at(self) -> float:
        return self._paid_until - self._burst

    def charge(self, now: float, amount: float) -> _Debt:
        seconds = amount * self._interval
        if self._interval:
            self._paid_until = max(self._paid_until, now) + seconds
        return _Debt(self, seconds, self._paid_until, self._refunded)


@dataclass(slots=True)
class _Debt:
    """One charge as a stretch of time on its rate, so only its unspent part is refunded."""

    rate: _Rate
    seconds: float
    ends_at: float
    refunded_before: float

    def resize(self, now: float, amount: float) -> None:
        rate = self.rate
        change = amount * rate._interval - self.seconds
        if change < 0:
            # Time that has passed already let later calls start. Any refund since
            # may have moved this debt earlier, so assume that it did.
            ends_at = self.ends_at - (rate._refunded - self.refunded_before)
            change = -min(-change, max(0.0, ends_at - now))
            rate._refunded -= change
        elif change > 0:
            rate._paid_until = max(rate._paid_until, now)
            self.ends_at += change
        rate._paid_until += change
        self.seconds += change


@dataclass(slots=True)
class _Charge:
    """What one granted call spent on its share and on the whole capacity."""

    requests: tuple[_Debt, ...]
    units: tuple[_Debt, ...]


@dataclass(eq=False)
class _Waiter:
    future: asyncio.Future[None]
    units: float
    needs_slot: bool
    charge: _Charge | None = None


class Capacity:
    """Limits that several batchers must respect together.

    Create one share per workload and pass it to each batcher as capacity. All
    shares belong to one event loop in one process; nothing is coordinated with
    other processes. Requests and units are charged when a call starts. A call
    larger than the remaining allowance still starts once nothing is owed, and
    later calls wait for the difference.
    """

    def __init__(
        self,
        *,
        max_concurrent: int | None = None,
        requests_per_minute: float | None = None,
        units_per_minute: float | None = None,
        burst_seconds: float = 1.0,
    ) -> None:
        self._max_concurrent = _slots(max_concurrent)
        self._burst = _number(burst_seconds, "burst_seconds")
        self._requests = _Rate(requests_per_minute, "requests_per_minute", self._burst)
        self._units = _Rate(units_per_minute, "units_per_minute", self._burst)
        self._needs_units = units_per_minute is not None
        self._paused_until = -math.inf
        self._loop: asyncio.AbstractEventLoop | None = None
        self._timer: asyncio.TimerHandle | None = None
        # Only shares with waiting calls are kept, in no meaningful order.
        self._waiting: dict[CapacityShare, None] = {}
        self._active = 0
        self._grants = 0

    @property
    def active(self) -> int:
        """Calls currently holding a slot, including threads left by a forced stop."""
        return self._active

    @property
    def waiting(self) -> int:
        """Calls waiting for a slot, a rate allowance or the end of a pause."""
        return sum(share.waiting for share in self._waiting)

    def share(
        self,
        *,
        priority: int = 0,
        max_concurrent: int | None = None,
        requests_per_minute: float | None = None,
        units_per_minute: float | None = None,
    ) -> CapacityShare:
        """Create one workload's view of this capacity, with optional tighter limits.

        Lower priority numbers go first. Shares with equal priority take turns.
        Priority never interrupts a running call, so give background shares a
        smaller max_concurrent to keep slots free for urgent work. A share's own
        rates are evenly paced: burst_seconds applies only to the whole capacity.
        """
        return CapacityShare(
            self,
            priority=priority,
            max_concurrent=max_concurrent,
            requests_per_minute=requests_per_minute,
            units_per_minute=units_per_minute,
        )

    def pause(self, seconds: float) -> None:
        """Start no call on any share for this long, for example after a 429 response.

        Running calls continue. A shorter pause never shortens a longer one. This
        method may be called from a synchronous processor's thread.
        """
        seconds = _number(seconds, "seconds")
        loop = self._loop
        try:
            running = asyncio.get_running_loop()
        except RuntimeError:
            running = None
        if loop is None:
            if running is None:
                raise RuntimeError("pause() needs a running event loop before the capacity is first used")
            loop = self._bind()
        if running is loop:
            self._pause_until(loop.time() + seconds)
        else:
            loop.call_soon_threadsafe(self._pause_until, loop.time() + seconds)

    def _pause_until(self, deadline: float) -> None:
        self._paused_until = max(self._paused_until, deadline)

    def _bind(self) -> asyncio.AbstractEventLoop:
        loop = asyncio.get_running_loop()
        if self._loop is None:
            self._loop = loop
        elif self._loop is not loop:
            raise RuntimeError("Capacity must be used from the same event loop")
        return loop

    def _charge(self, share: CapacityShare, units: float) -> _Charge:
        now = self._loop.time()
        return _Charge(
            tuple(rate.charge(now, 1) for rate in (self._requests, share._requests)),
            tuple(rate.charge(now, units) for rate in (self._units, share._units)),
        )

    def _resize(self, charge: _Charge, units: float, *, requests: int = 1) -> None:
        """Correct a charge once the final cost is known, or refund it with zeros."""
        now = self._loop.time()
        for debt in charge.requests:
            debt.resize(now, requests)
        for debt in charge.units:
            debt.resize(now, units)
        self._schedule()

    def _release(self, share: CapacityShare) -> None:
        self._active -= 1
        share._active -= 1
        self._schedule()

    def _next(self) -> tuple[CapacityShare | None, float]:
        """Choose the share to serve now, or when a blocked one becomes ready."""
        now = self._loop.time()
        common = max(self._paused_until, self._requests.ready_at, self._units.ready_at)
        best = None
        best_key = None
        ready_at = math.inf
        for share in self._waiting:
            needs_slot = share._waiters[0].needs_slot
            if needs_slot and (
                (self._max_concurrent is not None and self._active >= self._max_concurrent)
                or (share._max_concurrent is not None and share._active >= share._max_concurrent)
            ):
                continue  # A release schedules again.
            share_ready = max(common, share._requests.ready_at, share._units.ready_at)
            if share_ready > now:
                ready_at = min(ready_at, share_ready)
                continue
            # A call that already holds a slot goes first, so it can free that slot.
            key = (needs_slot, share._priority, share._last_grant)
            if best_key is None or key < best_key:
                best, best_key = share, key
        return best, ready_at

    def _schedule(self) -> None:
        if self._timer is not None:
            self._timer.cancel()
            self._timer = None
        while self._waiting:
            share, ready_at = self._next()
            if share is None:
                if ready_at < math.inf:
                    self._timer = self._loop.call_at(ready_at, self._schedule, context=Context())
                return
            waiter = share._waiters[0]
            self._remove(share, waiter)
            if waiter.future.cancelled():
                continue  # Its caller has not resumed to withdraw it yet.
            if waiter.needs_slot:
                self._active += 1
                share._active += 1
            waiter.charge = self._charge(share, waiter.units)
            self._grants += 1
            share._last_grant = self._grants
            waiter.future.set_result(None)

    def _remove(self, share: CapacityShare, waiter: _Waiter) -> None:
        share._waiters.remove(waiter)
        if not share._waiters:
            self._waiting.pop(share, None)


class CapacityShare:
    """One workload's view of a Capacity. Create it with Capacity.share()."""

    def __init__(
        self,
        capacity: Capacity,
        *,
        priority: int,
        max_concurrent: int | None,
        requests_per_minute: float | None,
        units_per_minute: float | None,
    ) -> None:
        if isinstance(priority, bool) or not isinstance(priority, int):
            raise TypeError("priority must be an integer")
        self._capacity = capacity
        self._priority = priority
        self._max_concurrent = _slots(max_concurrent)
        self._requests = _Rate(requests_per_minute, "requests_per_minute", 0)
        self._units = _Rate(units_per_minute, "units_per_minute", 0)
        self._needs_units = capacity._needs_units or units_per_minute is not None
        self._waiters: deque[_Waiter] = deque()
        self._active = 0
        self._last_grant = 0

    @property
    def active(self) -> int:
        """Calls of this share currently holding a slot."""
        return self._active

    @property
    def waiting(self) -> int:
        """Calls of this share waiting to start."""
        return len(self._waiters)

    def pause(self, seconds: float) -> None:
        """Pause the whole capacity, as Capacity.pause() does."""
        self._capacity.pause(seconds)

    async def charge(self, units: float = 0) -> None:
        """Wait out pauses and rates, then count one more request under a held slot.

        Call this from an asynchronous processor before it retries the provider, so
        each attempt counts. The first attempt is already counted. It takes no slot.
        """
        await self._acquire(units, needs_slot=False)

    @asynccontextmanager
    async def slot(self, units: float = 0) -> AsyncIterator[None]:
        """Run one call outside a batcher, such as a streamed answer, within the limits.

        Do not open a slot inside a processor whose batcher uses the same capacity:
        it would wait for a slot while holding one.
        """
        await self._acquire(units)
        try:
            yield
        finally:
            self._capacity._release(self)

    async def _acquire(self, units: float = 0, *, needs_slot: bool = True) -> _Charge:
        units = _number(units, "units")
        capacity = self._capacity
        waiter = _Waiter(capacity._bind().create_future(), units, needs_slot)
        if needs_slot:
            self._waiters.append(waiter)
        else:
            self._waiters.appendleft(waiter)
        capacity._waiting[self] = None
        capacity._schedule()
        try:
            await waiter.future
        except asyncio.CancelledError:
            if waiter.future.cancelled():
                if waiter in self._waiters:
                    capacity._remove(self, waiter)
                    capacity._schedule()
            else:
                # Granted, but the caller left before it could start anything.
                if needs_slot:
                    capacity._active -= 1
                    self._active -= 1
                capacity._resize(waiter.charge, 0, requests=0)
            raise
        return waiter.charge


class _CapacityLease:
    """A batch's slot, kept until the batch and every call it started have ended.

    A batch that ends before reaching its processor also gets its charge back.
    """

    def __init__(self, share: CapacityShare, loop: asyncio.AbstractEventLoop, charge: _Charge) -> None:
        self._share = share
        self._charge = charge
        self._started = False
        self._loop = loop
        self._lock = Lock()
        self._holders = 1

    def set_units(self, units: float) -> None:
        """Correct the charge for items added or dropped since the grant."""
        self._share._capacity._resize(self._charge, units)

    def start(self) -> None:
        self._started = True

    def hold(self) -> None:
        with self._lock:
            if not self._holders:
                raise RuntimeError("The batch ended before its thread started")
            self._holders += 1

    def release(self, _: object = None) -> None:
        with self._lock:
            self._holders -= 1
            ended = not self._holders
        if ended:
            if not self._started:
                self._share._capacity._resize(self._charge, 0, requests=0)
            self._share._capacity._release(self._share)

    def release_after(self, future: asyncio.Future) -> None:
        """End a hold with an executor call, or with the Future which that call returned."""
        if not future.cancelled() and future.exception() is None:
            result = future.result()
            if isinstance(result, asyncio.Future) and result.get_loop() is self._loop:
                result.add_done_callback(self.release, context=Context())
                return
        self.release()

    def run_in_thread(self, function: Callable[..., T], *args: object) -> T:
        self.hold()
        self.start()
        try:
            return function(*args)
        finally:
            with suppress(RuntimeError):  # The loop may have closed meanwhile.
                self._loop.call_soon_threadsafe(self.release)
