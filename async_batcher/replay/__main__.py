"""Command line for the replay tool."""

from __future__ import annotations

import argparse
import asyncio
import importlib
import json
import sys
from pathlib import Path
from typing import TYPE_CHECKING, Any, get_args

from async_batcher.replay.advice import compare, sweep, table
from async_batcher.replay.policies import GroupBy, dynamic_batches, group_key, single_calls
from async_batcher.replay.runner import replay, simulate
from async_batcher.replay.service import ServiceModel
from async_batcher.replay.traffic import Shape, dump_arrival, generate_traffic, read_traffic, write_traffic

if TYPE_CHECKING:
    from collections.abc import Sequence

    from async_batcher.replay.policies import Policy
    from async_batcher.replay.traffic import Arrival

GENERATE_OPTIONS = (
    "requests",
    "rate",
    "seed",
    "tenants",
    "groups",
    "sizes",
    "duplicate_share",
    "failure_share",
    "burst_size",
    "fan_out",
    "rounds",
    "round_gap",
)
SERVICE_OPTIONS = ("fixed", "per_item", "per_token", "padded", "max_concurrent", "calls_per_minute")
BATCH_OPTIONS = (
    "max_batch_size",
    "max_queue_time",
    "max_queue_size",
    "max_batch_tokens",
    "discard_cancelled",
    "max_concurrent_calls",
    "share_duplicates",
)
COMPARE_OPTIONS = ("concurrency", "max_batch_tokens", "max_batch_size", "max_queue_time")
SWEEP_OPTIONS = ("concurrency", "max_batch_tokens", "batch_sizes", "queue_times", "target_p95")


def _size(text: str) -> float:
    value = float(text)
    return int(value) if value.is_integer() else value


def _add_service(parser: argparse.ArgumentParser) -> None:
    service = parser.add_argument_group("simulated service (seconds)")
    service.add_argument("--fixed", type=float, help="time per call (default: 0.02)")
    service.add_argument("--per-item", type=float, help="time per row (default: 0.0005)")
    service.add_argument("--per-token", type=float, help="time per unit of size (default: 0)")
    service.add_argument("--padded", action="store_true", help="charge every row for the longest one")
    service.add_argument("--max-concurrent", type=int, help="calls the service runs at once")
    service.add_argument("--calls-per-minute", type=int, help="calls accepted in any 60 seconds")


def _add_traffic(parser: argparse.ArgumentParser) -> None:
    parser.add_argument("traffic", type=Path, help="JSONL traffic file")
    parser.add_argument("--workers", type=int, default=1, help="application processes (default: 1)")
    parser.add_argument("--output", type=Path, default=None, help="new file (default: standard output)")


def _parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(prog="python -m async_batcher.replay", description=__doc__)
    commands = parser.add_subparsers(dest="command", required=True)

    create = commands.add_parser(
        "generate", help="write synthetic traffic as JSONL", argument_default=argparse.SUPPRESS
    )
    create.add_argument("shape", choices=get_args(Shape))
    create.add_argument("--requests", type=int, help="number of arrivals (default: 500)")
    create.add_argument("--rate", type=float, help="average requests per second")
    create.add_argument("--seed", type=int, help="seed for every random choice (default: 0)")
    create.add_argument("--tenants", type=int, help="number of tenants (default: none)")
    create.add_argument("--groups", type=int, help="number of incompatible groups (default: none)")
    create.add_argument("--sizes", type=_size, nargs="+", help="request sizes to draw from (default: 1)")
    create.add_argument("--duplicate-share", type=float, help="chance of repeating a recent request")
    create.add_argument("--failure-share", type=float, help="chance that a request fails")
    create.add_argument("--burst-size", type=int, help="requests per burst (default: 32)")
    create.add_argument("--fan-out", type=int, help="requests an agent sends at once (default: 8)")
    create.add_argument("--rounds", type=int, help="rounds per agent (default: 3)")
    create.add_argument("--round-gap", type=float, help="seconds between rounds (default: 0.5)")
    create.add_argument("--output", type=Path, default=None, help="new file (default: standard output)")

    run = commands.add_parser(
        "run", help="replay a traffic file and print a JSON report", argument_default=argparse.SUPPRESS
    )
    _add_traffic(run)
    run.add_argument("--policy", choices=("dynamic", "single"), default="dynamic")
    run.add_argument("--concurrency", type=int, help="calls at once per worker (default: 1, or 8 for single)")

    batching = run.add_argument_group("batching (dynamic policy)")
    batching.add_argument("--max-batch-size", type=int, help="rows per call (default: 32)")
    batching.add_argument("--max-queue-time", type=float, help="collection window in seconds (default: 0.01)")
    batching.add_argument("--max-queue-size", type=int, help="waiting requests before rejection")
    batching.add_argument("--max-batch-tokens", type=float, help="total size per call")
    batching.add_argument("--discard-cancelled", action="store_true", help="skip abandoned requests")
    batching.add_argument(
        "--max-concurrent-calls", type=int, help="calls at once per worker, across all groups"
    )
    batching.add_argument(
        "--share-duplicates", action="store_true", help="join requests in progress with an equal key"
    )
    batching.add_argument(
        "--group-by",
        choices=(*get_args(GroupBy), "none"),
        help="keep these apart (default: group, if the traffic has groups)",
    )

    _add_service(run)

    real = run.add_argument_group("real service")
    real.add_argument(
        "--call",
        metavar="MODULE:FUNCTION",
        help="replay in real time against this async bulk function instead of simulating",
    )

    for name, text in (
        ("compare", "simulate single calls, ready lists and several ways of batching"),
        ("sweep", "simulate a range of batching settings and suggest one"),
    ):
        command = commands.add_parser(name, help=text, argument_default=argparse.SUPPRESS)
        _add_traffic(command)
        command.add_argument("--table", action="store_true", default=False, help="print a table, not JSON")
        command.add_argument("--concurrency", type=int, help="calls at once per worker (default: 1)")
        command.add_argument("--max-batch-tokens", type=float, help="total size per call")
        if name == "compare":
            command.add_argument("--max-batch-size", type=int, help="rows per call (default: 32)")
            command.add_argument("--max-queue-time", type=float, help="window in seconds (default: 0.01)")
        else:
            command.add_argument("--batch-sizes", type=int, nargs="+", help="default: 8 16 32 64")
            command.add_argument(
                "--queue-times", type=float, nargs="+", help="default: 0 0.002 0.005 0.01 0.02 0.05"
            )
            command.add_argument("--target-p95", type=float, help="latency to stay within, in seconds")
        _add_service(command)
    return parser


def _chosen(args: argparse.Namespace, names: Sequence[str]) -> dict[str, Any]:
    return {name: getattr(args, name) for name in names if hasattr(args, name)}


def _flags(names: Sequence[str]) -> str:
    return ", ".join("--" + name.replace("_", "-") for name in names)


def _policy(args: argparse.Namespace, traffic: list[Arrival]) -> Policy:
    concurrency = _chosen(args, ["concurrency"])
    options = _chosen(args, BATCH_OPTIONS)
    if args.policy == "single":
        unused = [*options, *_chosen(args, ["group_by"])]
        if unused:
            raise ValueError(f"not used by the single policy: {_flags(unused)}")
        return single_calls(**concurrency)
    group_by = getattr(args, "group_by", None)
    if group_by is None and any(arrival.group is not None for arrival in traffic):
        group_by = "group"
    if group_by is not None and group_by != "none":
        keys = {group_key(arrival, group_by) for arrival in traffic}
        options |= {"group_by": group_by, "max_groups": max(1, len(keys))}
    return dynamic_batches(**concurrency, **options)


def _load_call(name: str) -> Any:
    module, separator, attribute = name.partition(":")
    if not (module and separator and attribute):
        raise ValueError("--call must look like module:function")
    try:
        call = importlib.import_module(module)
        for part in attribute.split("."):
            call = getattr(call, part)
    except (ImportError, AttributeError) as error:
        raise ValueError(f"cannot load {name}: {error}") from error
    if not callable(call):
        raise ValueError(f"{name} is not callable")
    return call


def _run(args: argparse.Namespace) -> str:
    traffic = read_traffic(args.traffic)
    policy = _policy(args, traffic)
    service = _chosen(args, SERVICE_OPTIONS)
    if hasattr(args, "call"):
        if service:
            raise ValueError(f"not used with --call: {_flags(list(service))}")
        report = asyncio.run(replay(traffic, policy, _load_call(args.call), workers=args.workers))
    else:
        report = simulate(traffic, policy, service=ServiceModel(**service), workers=args.workers)
    return _json(report.to_dict())


def _compare(args: argparse.Namespace) -> str:
    traffic = read_traffic(args.traffic)
    service = ServiceModel(**_chosen(args, SERVICE_OPTIONS))
    options = _chosen(args, COMPARE_OPTIONS if args.command == "compare" else SWEEP_OPTIONS)
    command = compare if args.command == "compare" else sweep
    result = command(traffic, service=service, workers=args.workers, **options)
    return table(result) if args.table else _json(result.to_dict())


def _json(value: dict[str, Any]) -> str:
    return json.dumps(value, indent=2, allow_nan=False) + "\n"


def main(arguments: Sequence[str] | None = None) -> int:
    parser = _parser()
    args = parser.parse_args(arguments)
    try:
        if args.command == "generate":
            arrivals = generate_traffic(args.shape, **_chosen(args, GENERATE_OPTIONS))
            if args.output is None:
                sys.stdout.writelines(dump_arrival(arrival) + "\n" for arrival in arrivals)
            else:
                write_traffic(args.output, arrivals)
            return 0
        if args.output is not None and args.output.exists():
            raise FileExistsError(f"{args.output} already exists")
        report = _run(args) if args.command == "run" else _compare(args)
        if args.output is None:
            sys.stdout.write(report)
        else:
            with args.output.open("x", encoding="utf-8") as output:
                output.write(report)
    except (OSError, ValueError) as error:
        parser.error(str(error))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
