"""Run asyncio code on a clock that jumps straight to the next timer."""

from __future__ import annotations

import asyncio
import selectors
from typing import TYPE_CHECKING, Any, NoReturn, TypeVar

if TYPE_CHECKING:
    from collections.abc import Callable, Coroutine

T = TypeVar("T")


class _VirtualSelector(selectors.DefaultSelector):
    """Poll I/O without blocking and advance the clock by the time a wait would take."""

    def __init__(self) -> None:
        super().__init__()
        self.now = 0.0

    def select(self, timeout: float | None = None) -> list[tuple[selectors.SelectorKey, int]]:
        ready = super().select(0)
        if not ready:
            if timeout is None:
                raise RuntimeError("Simulation is stuck: requests are waiting but no timer is scheduled")
            self.now += max(0.0, timeout)
        return ready


class _VirtualLoop(asyncio.SelectorEventLoop):
    def __init__(self) -> None:
        self._virtual_selector = _VirtualSelector()
        super().__init__(self._virtual_selector)
        # The platform's clock resolution (about 16 ms on Windows) would fire timers early.
        self._clock_resolution = 1e-9

    def time(self) -> float:
        return self._virtual_selector.now

    def run_in_executor(  # type: ignore[override]
        self, executor: Any, func: Callable[..., Any], *args: Any
    ) -> NoReturn:
        # The clock cannot tell that a thread is still working and would jump past it.
        raise RuntimeError("Simulated runs cannot use threads; use asyncio.sleep to model time")


def run_virtual(main: Coroutine[Any, Any, T]) -> T:
    """Run a coroutine to completion on a fresh loop whose clock starts at zero.

    Only asyncio timers advance time, so a given program always sees the same schedule.
    Threads are refused. Real network I/O is not supported.
    """
    try:
        asyncio.get_running_loop()
    except RuntimeError:
        with asyncio.Runner(loop_factory=_VirtualLoop) as runner:
            return runner.run(main)
    main.close()
    raise RuntimeError("A simulation needs its own event loop; call it from a thread without one")
