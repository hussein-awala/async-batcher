from __future__ import annotations

import asyncio
import inspect
from contextvars import copy_context
from functools import partial
from typing import TYPE_CHECKING, TypeVar, Unpack, cast

from async_batcher._tasks import discard_callback_result, wait_detached
from async_batcher.batcher import AsyncBatcher, _run_sync_batch

if TYPE_CHECKING:
    from collections.abc import Awaitable, Callable

    from async_batcher._options import BatcherOptions
    from async_batcher.batcher import _BatchResults

T = TypeVar("T")
S = TypeVar("S")


class _AsyncCallableBatcher(AsyncBatcher[T, S]):
    def __init__(self, processor: Callable[[list[T]], Awaitable[_BatchResults[S] | None]], **kwargs):
        super().__init__(**kwargs)
        self._processor = processor

    async def process_batch(self, batch: list[T]) -> _BatchResults[S] | None:
        return await self._processor(batch)


class _SyncCallableBatcher(AsyncBatcher[T, S]):
    def __init__(
        self,
        processor: Callable[[list[T]], _BatchResults[S] | Awaitable[_BatchResults[S] | None] | None],
        **kwargs,
    ):
        super().__init__(**kwargs)
        self._processor = processor

    async def process_batch(self, batch: list[T]) -> _BatchResults[S] | None:
        loop = asyncio.get_running_loop()
        future = loop.run_in_executor(
            self.executor, copy_context().run, _run_sync_batch, self._processor, batch
        )
        lease = self._leases.get(asyncio.current_task())
        if lease is not None:
            # A forced stop detaches from this call, but its thread still runs,
            # and so does a Future that the function returned.
            lease.hold()
            future.add_done_callback(lease.release_after)
        try:
            results = await wait_detached(future)
        except asyncio.CancelledError:
            # Python cannot interrupt the thread. Observe its eventual result
            # and dispose a fresh coroutine instead of starting it after stop.
            future.add_done_callback(partial(_discard_late_result, log_exceptions=self._log_exceptions))
            raise
        # Decorators and regular callable objects can return awaitables without
        # being recognized as coroutine functions. Await them on the event loop.
        if isinstance(results, asyncio.Future) and results.get_loop() is not loop:
            # Waiting would leave a callback on the foreign loop even after
            # our wait fails. Completed futures need no callback.
            if results.done():
                return await results
            raise RuntimeError("The returned Future is attached to a different loop")
        if isinstance(results, asyncio.Future):
            # An existing Future or Task may also have other consumers.
            # Cancellation stops our wait without cancelling their work.
            try:
                return await wait_detached(results)
            except asyncio.CancelledError:
                # Our wait can detach before the borrowed future fails.
                discard_callback_result(results)
                raise
        if inspect.isawaitable(results):
            return await results
        return results


def _discard_late_result(future: asyncio.Future, *, log_exceptions: bool = True) -> None:
    try:
        result = future.result()
    except BaseException:
        return
    try:
        if inspect.iscoroutine(result) or isinstance(result, asyncio.Future):
            discard_callback_result(result)
        elif inspect.isawaitable(result):
            # __await__ can execute arbitrary work. Only an explicit cleanup
            # method is safe to request after cancellation; never start waiting.
            close = getattr(result, "close", None)
            if callable(close) and not inspect.iscoroutinefunction(close):
                discard_callback_result(close())
    except Exception:
        AsyncBatcher.logger.error("Error closing a late callable result", exc_info=log_exceptions)


def create_batcher(
    processor: Callable[[list[T]], _BatchResults[S] | Awaitable[_BatchResults[S] | None] | None],
    **kwargs: Unpack[BatcherOptions[T]],
) -> AsyncBatcher[T, S | None]:
    if not callable(processor):
        raise TypeError("processor must be callable")
    if inspect.isasyncgenfunction(processor) or inspect.isasyncgenfunction(processor.__call__):
        raise TypeError("processor must return an ordered result collection, not an async generator")
    if inspect.iscoroutinefunction(processor) or inspect.iscoroutinefunction(processor.__call__):
        asynchronous = cast("Callable[[list[T]], Awaitable[_BatchResults[S] | None]]", processor)
        return _AsyncCallableBatcher(asynchronous, **kwargs)
    return _SyncCallableBatcher(processor, **kwargs)
