"""Send recorded arrivals through a policy and measure what happens."""

from __future__ import annotations

import asyncio
import inspect
from collections import Counter
from contextlib import AsyncExitStack
from dataclasses import asdict, dataclass, field
from typing import TYPE_CHECKING, Any, Literal

from async_batcher.exceptions import QueueFullException
from async_batcher.grouped import GroupLimitError
from async_batcher.replay.clock import run_virtual
from async_batcher.replay.report import BatchUse, Distribution, ReplayReport, TenantReport, seconds
from async_batcher.replay.service import ServiceModel
from async_batcher.replay.traffic import _check_count, check_traffic

if TYPE_CHECKING:
    from collections.abc import Iterable, Mapping

    from async_batcher.replay.policies import Call, Client, Policy
    from async_batcher.replay.traffic import Arrival


@dataclass(slots=True)
class _Request:
    arrival: Arrival
    due: float = 0
    submitted: float = 0
    sent: float | None = None
    finished: float = 0
    outcome: Literal["succeeded", "failed", "rejected", "cancelled"] = "cancelled"
    error: str | None = None


@dataclass(slots=True)
class _Recorder:
    """Stand between the policy and the service, so that every policy is measured alike."""

    call: Call
    requests: Mapping[int, _Request]
    sizes: Counter[int] = field(default_factory=Counter)
    durations: list[float] = field(default_factory=list)
    tokens: float = 0
    padded_tokens: float = 0
    failed_calls: int = 0
    active: int = 0
    max_active: int = 0
    misuse: bool = False

    async def __call__(self, batch: list[Arrival]) -> Any:
        loop = asyncio.get_running_loop()
        started = loop.time()
        for arrival in batch:
            request = self.requests.get(id(arrival))
            if request is None:
                self.misuse = True
                raise ValueError("A policy must pass on the Arrival objects that it received")
            if request.sent is None:
                request.sent = started
        item_sizes = [arrival.size for arrival in batch]
        self.sizes[len(batch)] += 1
        self.tokens += sum(item_sizes)
        self.padded_tokens += max(item_sizes) * len(batch)
        self.active += 1
        self.max_active = max(self.max_active, self.active)
        try:
            result = self.call(batch)
            if not inspect.isawaitable(result):
                raise TypeError("call must be an async function")
            return await result
        except Exception:
            self.failed_calls += 1
            raise
        finally:
            self.active -= 1
            self.durations.append(loop.time() - started)


async def _submit(client: Client, request: _Request) -> None:
    loop = asyncio.get_running_loop()
    request.submitted = loop.time()
    patience = request.arrival.cancel_after
    limit = asyncio.timeout_at(None if patience is None else request.due + patience)
    try:
        async with limit:
            await client.process(request.arrival)
        request.outcome = "succeeded"
    except (QueueFullException, GroupLimitError) as error:
        request.outcome = "rejected"
        request.error = type(error).__name__
    except Exception as error:
        if not limit.expired():
            request.outcome = "failed"
            request.error = type(error).__name__
    except asyncio.CancelledError:
        # A service can cancel one request. Anything else is this replay being cancelled.
        task = asyncio.current_task()
        if task is None or task.cancelling():
            raise
    request.finished = loop.time()


async def _drive(
    traffic: list[Arrival],
    policy: Policy,
    call: Call,
    workers: int,
    mode: Literal["simulated", "real"],
    service: ServiceModel | None,
) -> ReplayReport:
    loop = asyncio.get_running_loop()
    requests = [_Request(arrival) for arrival in traffic]
    recorder = _Recorder(call, {id(request.arrival): request for request in requests})
    async with AsyncExitStack() as stack:
        clients = [await stack.enter_async_context(policy.build(recorder)) for _ in range(workers)]
        origin = loop.time()
        async with asyncio.TaskGroup() as running:
            for index, request in enumerate(requests):
                request.due = origin + request.arrival.at
                delay = request.due - loop.time()
                if delay > 0:
                    await asyncio.sleep(delay)
                running.create_task(_submit(clients[index % workers], request))
    if recorder.misuse:
        raise ValueError("A policy must pass on the Arrival objects that it received")
    return _summarize(requests, recorder, policy, workers, mode, service, origin)


def _summarize(
    requests: list[_Request],
    recorder: _Recorder,
    policy: Policy,
    workers: int,
    mode: Literal["simulated", "real"],
    service: ServiceModel | None,
    origin: float,
) -> ReplayReport:
    outcomes = Counter(request.outcome for request in requests)
    succeeded = [request for request in requests if request.outcome == "succeeded"]
    duration = max(request.finished for request in requests) - origin
    calls = recorder.sizes.total()
    rows = sum(size * count for size, count in recorder.sizes.items())
    limit = policy.settings.get("max_batch_size")
    by_tenant: dict[str, list[_Request]] = {}
    for request in requests:
        if request.arrival.tenant is not None:
            by_tenant.setdefault(request.arrival.tenant, []).append(request)
    tenants = {}
    for name, owned in sorted(by_tenant.items()):
        finished = [request for request in owned if request.outcome == "succeeded"]
        tenants[name] = TenantReport(
            requests=len(owned),
            succeeded=len(finished),
            latency_seconds=Distribution.of(request.finished - request.due for request in finished),
        )
    return ReplayReport(
        mode=mode,
        policy=policy.name,
        settings=dict(policy.settings),
        service=None if service is None else asdict(service),
        workers=workers,
        requests=len(requests),
        succeeded=outcomes["succeeded"],
        failed=outcomes["failed"],
        rejected=outcomes["rejected"],
        cancelled=outcomes["cancelled"],
        shared=sum(request.sent is None for request in succeeded),
        errors=dict(sorted(Counter(r.error for r in requests if r.error is not None).items())),
        duration_seconds=seconds(duration),
        throughput_per_second=round(len(succeeded) / duration, 3) if duration > 0 else None,
        latency_seconds=Distribution.of(request.finished - request.due for request in succeeded),
        queue_wait_seconds=Distribution.of(r.sent - r.due for r in requests if r.sent is not None),
        call_seconds=Distribution.of(recorder.durations),
        max_start_delay_seconds=seconds(max(request.submitted - request.due for request in requests)),
        calls=calls,
        failed_calls=recorder.failed_calls,
        max_concurrent_calls=recorder.max_active,
        rows=rows,
        tokens=recorder.tokens,
        padded_tokens=recorder.padded_tokens,
        batches=BatchUse(
            mean_size=round(rows / calls, 3),
            max_size=max(recorder.sizes),
            fill=round(rows / calls / limit, 4) if isinstance(limit, int) and limit > 0 else None,
            sizes=dict(sorted(recorder.sizes.items())),
        )
        if calls
        else None,
        tenants=tenants,
    )


def simulate(
    traffic: Iterable[Arrival],
    policy: Policy,
    *,
    service: ServiceModel | None = None,
    workers: int = 1,
) -> ReplayReport:
    """Replay traffic on a virtual clock against a simulated service.

    The real batchers run unchanged; only time and the service are simulated. Equal
    arguments give equal reports. Call this outside a running event loop.

    Args:
        traffic: Arrivals in any order.
        policy: How requests become calls.
        service: Cost of each call. Defaults to ServiceModel().
        workers: Application processes. They take arrivals in turn and each builds its
            own policy, because a batcher cannot be shared between processes.
    """
    arrivals = check_traffic(traffic)
    _check_count("workers", workers)
    model = ServiceModel() if service is None else service

    async def main() -> ReplayReport:
        return await _drive(arrivals, policy, model.start(), workers, "simulated", model)

    return run_virtual(main())


async def replay(traffic: Iterable[Arrival], policy: Policy, call: Call, *, workers: int = 1) -> ReplayReport:
    """Replay traffic in real time against your own async bulk function.

    The function receives a list of Arrival objects and returns one result per arrival,
    in order. An exception object in that list fails only its own request. Recorded
    service times and failures are ignored. Workers share this process and event loop,
    so they show how batches split, not how extra processors help.
    """
    arrivals = check_traffic(traffic)
    _check_count("workers", workers)
    return await _drive(arrivals, policy, call, workers, "real", None)
