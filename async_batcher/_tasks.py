from __future__ import annotations

import asyncio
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
