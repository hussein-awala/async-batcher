"""A simulated bulk service that only sleeps."""

from __future__ import annotations

import asyncio
from dataclasses import dataclass
from typing import TYPE_CHECKING, Any

from async_batcher.replay.traffic import _check_count, _check_number

if TYPE_CHECKING:
    from collections.abc import Sequence

    from async_batcher.replay.policies import Call
    from async_batcher.replay.traffic import Arrival


class SimulatedFailure(Exception):
    """The traffic marked this request as failed."""


@dataclass(frozen=True)
class ServiceModel:
    """Estimate how long one call takes.

    A call costs ``fixed + per_item * rows + per_token * tokens`` seconds. With ``padded``,
    every row costs as many tokens as the longest one, as in local model inference.
    A recorded ``service_time`` replaces the estimate for that request alone. In a larger
    call, the slowest member sets the part that is not proportional to rows or tokens.

    Args:
        fixed: Seconds per call, however small.
        per_item: Seconds per row.
        per_token: Seconds per unit of size.
        padded: Charge every row for the longest row's tokens.
        max_concurrent: Calls the service runs at once, across all workers. Others wait.
    """

    fixed: float = 0.02
    per_item: float = 0.0005
    per_token: float = 0
    padded: bool = False
    max_concurrent: int | None = None

    def __post_init__(self) -> None:
        for name in ("fixed", "per_item", "per_token"):
            _check_number(name, getattr(self, name))
        if not isinstance(self.padded, bool):
            raise ValueError("padded must be a boolean")
        if self.max_concurrent is not None:
            _check_count("max_concurrent", self.max_concurrent)

    def duration(self, batch: Sequence[Arrival]) -> float:
        """Seconds for one call with these requests."""
        overhead = max(
            self.fixed
            if arrival.service_time is None
            else arrival.service_time - self.per_item - self.per_token * arrival.size
            for arrival in batch
        )
        sizes = [arrival.size for arrival in batch]
        tokens = max(sizes) * len(sizes) if self.padded else sum(sizes)
        return max(0.0, overhead + self.per_item * len(batch) + self.per_token * tokens)

    def start(self) -> Call:
        """Create a call function with its own concurrency limit, for one run."""
        slots = None if self.max_concurrent is None else asyncio.Semaphore(self.max_concurrent)

        async def call(batch: list[Arrival]) -> list[Any]:
            if slots is None:
                await asyncio.sleep(self.duration(batch))
            else:
                async with slots:
                    await asyncio.sleep(self.duration(batch))
            return [SimulatedFailure("marked as failed") if item.failed else None for item in batch]

        return call
