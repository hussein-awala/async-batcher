from __future__ import annotations

import asyncio
import inspect
from typing import TYPE_CHECKING, Any, TypeVar

if TYPE_CHECKING:
    from collections.abc import Coroutine

T = TypeVar("T")


def start_task(coroutine: Coroutine[Any, Any, T]) -> asyncio.Task[T]:
    """Close the unowned coroutine if the loop refuses to schedule it."""
    try:
        return asyncio.create_task(coroutine)
    except BaseException:
        coroutine.close()
        raise


def discard_callback_result(value: object) -> None:
    """Close stray coroutines and observe borrowed futures without cancelling them."""
    if inspect.iscoroutine(value):
        value.close()
    elif isinstance(value, asyncio.Future):
        value.add_done_callback(lambda done: None if done.cancelled() else done.exception())
