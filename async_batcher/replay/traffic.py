"""Payload-free traffic records: validation, JSONL files and synthetic generators."""

from __future__ import annotations

import heapq
import json
import math
import random
from dataclasses import asdict, dataclass, fields
from numbers import Real
from pathlib import Path
from typing import TYPE_CHECKING, Any, Literal, get_args

if TYPE_CHECKING:
    from collections.abc import Iterable, Iterator, Sequence
    from os import PathLike

MAX_LABEL_LENGTH = 256
Shape = Literal["sparse", "steady", "burst", "fanout"]
DEFAULT_RATES: dict[str, float] = {"sparse": 2, "steady": 100, "burst": 100, "fanout": 50}


def _check_number(name: str, value: object, *, positive: bool = False) -> None:
    valid = isinstance(value, Real) and not isinstance(value, bool)
    if valid:
        try:
            number = float(value)  # type: ignore[arg-type]
            valid = math.isfinite(number) and (number > 0 if positive else number >= 0)
        except OverflowError:
            valid = False
    if not valid:
        raise ValueError(f"{name} must be a finite, {'positive' if positive else 'nonnegative'} number")


def _check_count(name: str, value: object, minimum: int = 1) -> None:
    if isinstance(value, bool) or not isinstance(value, int) or value < minimum:
        raise ValueError(f"{name} must be an integer of at least {minimum}")


@dataclass(frozen=True, slots=True)
class Arrival:
    """One request, described without its content.

    Args:
        at: Arrival time in seconds from any fixed origin, including a Unix timestamp.
        tenant: Who sent the request. Used for reporting and optional grouping.
        group: Requests may share a call only if their group is equal.
        size: Work in the request, normally its token count.
        key: Requests with the same tenant, group and key could share one result.
        service_time: Measured seconds for this request in a call of its own.
        failed: The service rejects this request in a simulated run.
        cancel_after: Seconds after arrival when the caller gives up.
    """

    at: float
    tenant: str | None = None
    group: str | None = None
    size: float = 1
    key: str | None = None
    service_time: float | None = None
    failed: bool = False
    cancel_after: float | None = None

    def __post_init__(self) -> None:
        _check_number("at", self.at)
        _check_number("size", self.size)
        for name in ("service_time", "cancel_after"):
            if getattr(self, name) is not None:
                _check_number(name, getattr(self, name))
        for name in ("tenant", "group", "key"):
            value = getattr(self, name)
            if value is not None and (not isinstance(value, str) or len(value) > MAX_LABEL_LENGTH):
                raise ValueError(f"{name} must be a string of at most {MAX_LABEL_LENGTH} characters or null")
        if not isinstance(self.failed, bool):
            raise ValueError("failed must be a boolean")


_FIELDS = tuple(field.name for field in fields(Arrival))


def _parse(line: str) -> Arrival:
    try:
        values = json.loads(line)
    except (json.JSONDecodeError, RecursionError):
        # The decoder's message and its document attribute can hold the input.
        raise ValueError("not valid JSON") from None
    if not isinstance(values, dict):
        raise ValueError("expected a JSON object")
    if values.keys() - set(_FIELDS):
        # Refusing unknown fields keeps prompt text from slipping into traffic files.
        raise ValueError(f"unknown field; allowed fields are {', '.join(_FIELDS)}")
    if "at" not in values:
        raise ValueError("missing field: at")
    return Arrival(**values)


def read_traffic(path: str | PathLike[str]) -> list[Arrival]:
    """Read one arrival per line, ordered by time. Errors name the line, never its content."""
    arrivals = []
    with Path(path).open(encoding="utf-8") as source:
        for number, line in enumerate(source, 1):
            if not line.strip():
                continue
            try:
                arrivals.append(_parse(line))
            except ValueError as error:
                raise ValueError(f"{path}, line {number}: {error}") from None
    return sorted(arrivals, key=lambda arrival: arrival.at)


def dump_arrival(arrival: Arrival) -> str:
    """Encode one line, leaving out fields that hold their default."""
    defaults = asdict(Arrival(at=0))
    values = {
        name: value for name, value in asdict(arrival).items() if name == "at" or value != defaults[name]
    }
    return json.dumps(values)


def write_traffic(path: str | PathLike[str], arrivals: Iterable[Arrival]) -> None:
    """Write a new JSONL file. An existing file is never replaced."""
    with Path(path).open("x", encoding="utf-8") as output:
        for arrival in arrivals:
            output.write(dump_arrival(arrival) + "\n")


def _sources(
    shape: str, rng: random.Random, rate: float, burst_size: int, fan_out: int, rounds: int, round_gap: float
) -> Iterator[list[float]]:
    """Yield the arrival times of each request, burst or agent, in order of first arrival."""
    now = 0.0
    while True:
        if shape == "burst":
            yield [now] * burst_size
            now += burst_size / rate
        elif shape == "fanout":
            now += rng.expovariate(rate / (fan_out * rounds))
            yield [now + step * round_gap for step in range(rounds) for _ in range(fan_out)]
        else:
            now += rng.expovariate(rate)
            yield [now]


def generate_traffic(
    shape: Shape,
    *,
    requests: int = 500,
    rate: float | None = None,
    seed: int = 0,
    tenants: int = 0,
    groups: int = 0,
    sizes: Sequence[float] = (1,),
    duplicate_share: float = 0,
    failure_share: float = 0,
    burst_size: int = 32,
    fan_out: int = 8,
    rounds: int = 3,
    round_gap: float = 0.5,
) -> list[Arrival]:
    """Create synthetic traffic. Equal arguments give equal traffic.

    Args:
        shape: "sparse" and "steady" are independent arrivals at a low and a high rate.
            "burst" sends burst_size requests at once, at regular intervals. "fanout"
            starts agents at random times; each sends fan_out requests at once, for
            several rounds separated by round_gap seconds.
        requests: Exact number of arrivals.
        rate: Average requests per second. Each shape has its own default.
        seed: Seed for every random choice.
        tenants: Number of tenants, chosen per request, or per agent for "fanout".
        groups: Number of incompatible groups, chosen per request.
        sizes: Sizes to draw from. Repeat a value to make it more likely.
        duplicate_share: Chance that a request repeats one of the 16 before it.
        failure_share: Chance that the service rejects a request.
    """
    if shape not in get_args(Shape):
        raise ValueError(f"shape must be one of {', '.join(get_args(Shape))}")
    if rate is None:
        rate = DEFAULT_RATES[shape]
    _check_number("rate", rate, positive=True)
    _check_number("round_gap", round_gap)
    for name, value in (
        ("requests", requests),
        ("burst_size", burst_size),
        ("fan_out", fan_out),
        ("rounds", rounds),
    ):
        _check_count(name, value)
    for name, value in (("tenants", tenants), ("groups", groups)):
        _check_count(name, value, minimum=0)
    for name, share in (("duplicate_share", duplicate_share), ("failure_share", failure_share)):
        _check_number(name, share)
        if share > 1:
            raise ValueError(f"{name} must be at most 1")
    if not sizes:
        raise ValueError("sizes must not be empty")
    rng = random.Random(seed)
    # Agents overlap, so one that starts later can still precede an earlier agent's last round.
    # Keep only the earliest arrivals, as a heap with the latest of them first.
    earliest: list[tuple[float, int]] = []
    for source, times in enumerate(_sources(shape, rng, rate, burst_size, fan_out, rounds, round_gap)):
        if len(earliest) == requests and times[0] > -earliest[0][0]:
            break
        for at in times:
            entry = (-at, -source)
            if len(earliest) < requests:
                heapq.heappush(earliest, entry)
            elif entry > earliest[0]:
                heapq.heapreplace(earliest, entry)
            else:
                break  # Times within one source never decrease.
    timeline = sorted((-at, -source) for at, source in earliest)
    owners: dict[int, str] = {}
    arrivals: list[Arrival] = []
    for index, (at, source) in enumerate(timeline):
        if tenants and (shape != "fanout" or source not in owners):
            owners[source] = f"tenant-{rng.randrange(tenants)}"
        group = f"group-{rng.randrange(groups)}" if groups else None
        size = rng.choice(sizes)
        key = f"key-{index}"
        if arrivals and rng.random() < duplicate_share:
            original = rng.choice(arrivals[-16:])
            group, size, key = original.group, original.size, str(original.key)
        arrivals.append(
            Arrival(
                at=round(at, 6),
                tenant=owners.get(source),
                group=group,
                size=size,
                key=key,
                failed=rng.random() < failure_share,
            )
        )
    return arrivals


def check_traffic(arrivals: Iterable[Any]) -> list[Arrival]:
    """Order arrivals by time and shift them so that the first one starts at zero."""
    ordered = list(arrivals)
    if not ordered:
        raise ValueError("traffic must contain at least one arrival")
    if not all(isinstance(arrival, Arrival) for arrival in ordered):
        raise TypeError("traffic must contain only Arrival objects")
    ordered.sort(key=lambda arrival: arrival.at)
    origin = ordered[0].at
    # Fresh objects: calls are matched to requests by identity, even if one was listed twice.
    return [Arrival(**{**asdict(arrival), "at": arrival.at - origin}) for arrival in ordered]
