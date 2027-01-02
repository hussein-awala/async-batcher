from __future__ import annotations

import asyncio
import inspect
from contextvars import Context
from typing import TYPE_CHECKING, Any, TypeVar

if TYPE_CHECKING:
    from collections.abc import Callable, Coroutine

T = TypeVar("T")


def start_task(coroutine: Coroutine[Any, Any, T]) -> asyncio.Task[T]:
    """Close the unowned coroutine if the loop refuses to schedule it."""
    try:
        return asyncio.create_task(coroutine)
    except BaseException:
        coroutine.close()
        raise


async def wait_detached(future: asyncio.Future[T]) -> T:
    """Wait without forwarding cancellation to work that someone else owns.

    A cancelled asyncio.shield can report an observed failure to the loop
    (CPython 3.14.8). The owner must still retrieve a late exception.
    """
    if not future.done():
        await asyncio.wait((future,))
    return future.result()


def discard_callback_result(value: object) -> None:
    """Close stray coroutines and observe borrowed futures without cancelling them."""
    if inspect.iscoroutine(value):
        # A task may already own the coroutine before taking its first step.
        if inspect.getcoroutinestate(value) == inspect.CORO_CREATED and not any(
            task.get_coro() is value for task in asyncio.all_tasks()
        ):
            value.close()
    elif isinstance(value, asyncio.Future):
        # A borrowed future may outlive the rejected submission indefinitely.
        value.add_done_callback(
            lambda done: None if done.cancelled() else done.exception(), context=Context()
        )


def is_async_callback(callback: Callable[..., object]) -> bool:
    """Check both functions and instances with an asynchronous __call__."""
    # Calling a class invokes its metaclass, regardless of how its instances are called.
    call = type(callback).__call__ if inspect.isclass(callback) else callback.__call__
    return any(
        inspect.iscoroutinefunction(target) or inspect.isasyncgenfunction(target)
        for target in (callback, call)
    )
