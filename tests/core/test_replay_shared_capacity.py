"""Replay grouped traffic through the real batchers and a shared capacity, on a virtual clock."""

from __future__ import annotations

from collections import Counter
from contextlib import asynccontextmanager
from dataclasses import replace

import pytest
from async_batcher import AsyncBatcher, Capacity, GroupedBatcher
from async_batcher.replay import Policy, ServiceModel, dynamic_batches, generate_traffic, simulate

SLOTS = 2


def shared_capacity(*, calls, capacities, **limits):
    """One batcher per tenant, one capacity for all of them. Record what each call contained."""

    @asynccontextmanager
    async def build(call):
        capacity = Capacity(max_concurrent=SLOTS, **limits)
        capacities.append(capacity)
        share = capacity.share()

        async def record(batch):
            calls.append([(item.tenant, item.at) for item in batch])
            return await call(batch)

        def child(_):
            return AsyncBatcher.from_callable(
                record,
                max_batch_size=8,
                max_queue_time=0.005,
                max_batch_cost=400,
                item_cost=lambda item: item.size,
                discard_cancelled=True,
                log_exceptions=False,
                capacity=share,
            )

        async with GroupedBatcher(
            child,
            group_key=lambda item: item.tenant,
            max_groups=4,
            log_exceptions=False,
            discard_cancelled=True,
        ) as groups:
            yield groups

    return Policy("shared_capacity", build, {"max_batch_size": 8})


def grouped_traffic(**options):
    defaults = {"requests": 400, "rate": 400, "seed": 7, "tenants": 4, "sizes": (20, 100)}
    return generate_traffic("steady", **{**defaults, **options})


def test_grouped_replay_accounts_for_every_request():
    # Every ninth caller leaves early, some of them before their batch starts.
    traffic = [
        replace(arrival, cancel_after=0.004 if index % 9 == 0 else None)
        for index, arrival in enumerate(grouped_traffic(failure_share=0.05))
    ]
    calls, capacities = [], []
    policy = shared_capacity(calls=calls, capacities=capacities)
    report = simulate(traffic, policy, service=ServiceModel(fixed=0.03))

    marked = sum(arrival.failed and arrival.cancel_after is None for arrival in traffic)
    leaving = sum(arrival.cancel_after is not None for arrival in traffic)
    assert (report.failed, report.cancelled, report.rejected) == (marked, leaving, 0)
    assert report.succeeded == len(traffic) - marked - leaving
    assert report.errors == {"SimulatedFailure": marked}
    assert report.max_concurrent_calls == SLOTS
    # Callers that left before dispatch were never sent.
    assert len(traffic) - leaving <= report.rows < len(traffic)

    assert all(len({tenant for tenant, _ in batch}) == 1 for batch in calls)
    assert len(calls) == report.calls
    assert {name: tenant.requests for name, tenant in report.tenants.items()} == Counter(
        arrival.tenant for arrival in traffic
    )
    (capacity,) = capacities
    assert (capacity.active, capacity.waiting) == (0, 0)

    assert simulate(traffic, policy, service=ServiceModel(fixed=0.03)) == report


def test_each_worker_has_its_own_capacity():
    calls, capacities = [], []
    policy = shared_capacity(calls=calls, capacities=capacities)
    report = simulate(grouped_traffic(rate=1_000), policy, service=ServiceModel(fixed=0.03), workers=2)
    assert report.succeeded == report.requests
    assert len(capacities) == 2
    assert SLOTS < report.max_concurrent_calls <= 2 * SLOTS
    assert all((capacity.active, capacity.waiting) == (0, 0) for capacity in capacities)


def test_waiting_for_shared_capacity_fills_batches_further_than_a_limit_inside_the_call():
    traffic = grouped_traffic(rate=1_000)
    service = ServiceModel(fixed=0.03)
    shared = simulate(traffic, shared_capacity(calls=[], capacities=[]), service=service)
    inside = simulate(
        traffic,
        dynamic_batches(
            max_batch_size=8,
            max_queue_time=0.005,
            max_batch_tokens=400,
            group_by="tenant",
            max_concurrent_calls=SLOTS,
        ),
        service=service,
    )
    assert shared.succeeded == inside.succeeded == len(traffic)
    assert shared.max_concurrent_calls == inside.max_concurrent_calls == SLOTS
    assert shared.calls <= inside.calls


@pytest.mark.parametrize("units_per_minute", [300_000, 1_200_000])
def test_grouped_replay_respects_a_shared_token_rate(units_per_minute):
    traffic = grouped_traffic()
    policy = shared_capacity(calls=[], capacities=[], units_per_minute=units_per_minute, burst_seconds=0.1)
    report = simulate(traffic, policy, service=ServiceModel(fixed=0.001))
    assert report.succeeded == len(traffic)
    # All but the burst and the last batch, which starts on credit, must be paid for in time.
    earliest = (report.tokens - 400) / (units_per_minute / 60) - 0.1
    assert report.duration_seconds >= earliest
