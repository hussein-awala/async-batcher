"""Replay application traffic through batching policies, on a simulated or real clock.

Run ``python -m async_batcher.replay --help`` for the command line. The core package
never imports this module.
"""

from __future__ import annotations

from async_batcher.replay.policies import Call, Client, Policy, dynamic_batches, single_calls
from async_batcher.replay.report import BatchUse, Distribution, ReplayReport, TenantReport
from async_batcher.replay.runner import replay, simulate
from async_batcher.replay.service import ServiceModel, SimulatedFailure
from async_batcher.replay.traffic import Arrival, generate_traffic, read_traffic, write_traffic

__all__ = [
    "Arrival",
    "BatchUse",
    "Call",
    "Client",
    "Distribution",
    "Policy",
    "ReplayReport",
    "ServiceModel",
    "SimulatedFailure",
    "TenantReport",
    "dynamic_batches",
    "generate_traffic",
    "read_traffic",
    "replay",
    "simulate",
    "single_calls",
    "write_traffic",
]
