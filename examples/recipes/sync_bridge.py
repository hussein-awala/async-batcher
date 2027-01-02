"""Share one batcher between the threads of a synchronous application."""

from __future__ import annotations

import asyncio
import threading
from concurrent.futures import Future, ThreadPoolExecutor
from typing import TYPE_CHECKING, Any

from async_batcher import AsyncBatcher

if TYPE_CHECKING:
    from collections.abc import Callable
    from contextlib import AbstractAsyncContextManager


class BatcherThread:
    """Run a batcher on an event loop in its own thread, and call it from any other thread.

    open_batcher is called inside that loop and returns an async context manager which yields a
    batcher, so clients that belong to a loop can be created there too. Create one BatcherThread
    per process, after any fork.
    """

    def __init__(self, open_batcher: Callable[[], AbstractAsyncContextManager[Any]]) -> None:
        self._open = open_batcher
        self._ready: Future[None] = Future()
        self._lock = threading.Lock()
        self._accepting = False
        self._calls: set[asyncio.Task] = set()
        self._failure: BaseException | None = None
        # A daemon, so that a process which never leaves the context can still exit.
        self._thread = threading.Thread(target=self._run, name="async-batcher", daemon=True)

    def __enter__(self) -> BatcherThread:
        self._thread.start()
        try:
            self._ready.result()
        except Exception:
            self._thread.join()
            raise
        self._accepting = True
        return self

    def __exit__(self, *_: object) -> None:
        """Refuse new calls, finish the accepted ones, stop the loop and report a failed cleanup."""
        with self._lock:
            self._accepting = False
            self._loop.call_soon_threadsafe(self._stop.set)
        self._thread.join()
        if self._failure is not None:
            raise self._failure

    def call(self, item: Any, *, timeout: float | None = None) -> Any:
        """Submit one item and block this thread until its own result or error arrives.

        A timeout stops the wait and raises TimeoutError. A batch already sent still completes.
        """
        if threading.current_thread() is self._thread:
            raise RuntimeError("Await the batcher on its own event loop instead")
        with self._lock:  # A call is either scheduled before the loop is told to stop, or refused.
            if not self._accepting:
                raise RuntimeError("BatcherThread is not running")
            future = asyncio.run_coroutine_threadsafe(self._process(item), self._loop)
        try:
            return future.result(timeout)
        finally:
            future.cancel()  # Does nothing once the call has finished.

    def _run(self) -> None:
        try:
            asyncio.run(self._serve())
        except BaseException as error:
            if self._ready.done():
                self._failure = error
            else:
                self._ready.set_exception(error)

    async def _serve(self) -> None:
        self._loop, self._stop = asyncio.get_running_loop(), asyncio.Event()
        async with self._open() as self._batcher:
            self._ready.set_result(None)
            await self._stop.wait()
            # The batcher now drains. Calls made before the stop are already in its queue.
        if self._calls:  # Let drained results reach their threads before the loop closes.
            await asyncio.wait(self._calls)

    async def _process(self, item: Any) -> Any:
        task = asyncio.current_task()
        self._calls.add(task)
        try:
            return await self._batcher.process(item)
        finally:
            self._calls.discard(task)


def main() -> None:
    sizes = []

    async def double_many(values: list[int]) -> list[int]:
        sizes.append(len(values))
        await asyncio.sleep(0.01)  # Replace with a bulk request.
        return [value * 2 for value in values]

    def open_batcher() -> AsyncBatcher[int, int]:
        return AsyncBatcher.from_callable(
            double_many, max_batch_size=16, max_queue_size=64, max_queue_time=0.005
        )

    # The pool stands in for the request threads of a WSGI server.
    with BatcherThread(open_batcher) as batcher, ThreadPoolExecutor(16) as threads:
        results = list(threads.map(lambda value: batcher.call(value, timeout=5), range(64)))
    assert results == [value * 2 for value in range(64)]
    print(f"64 calls from 16 threads became {len(sizes)} batches: {sizes}")


if __name__ == "__main__":
    main()
