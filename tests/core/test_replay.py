from __future__ import annotations

import asyncio
import json
import os
import subprocess
import sys
from contextlib import asynccontextmanager

import pytest
from async_batcher import AsyncBatcher
from async_batcher.replay import (
    Arrival,
    Distribution,
    Policy,
    ServiceModel,
    dynamic_batches,
    generate_traffic,
    read_traffic,
    replay,
    simulate,
    single_calls,
    traffic as traffic_module,
    write_traffic,
)
from async_batcher.replay.__main__ import main
from async_batcher.replay.clock import run_virtual

SHAPES = ("sparse", "steady", "burst", "fanout")


def at_once(count, **fields):
    return [Arrival(at=0, **fields) for _ in range(count)]


# Simulated runs


def test_the_real_batcher_collects_on_the_virtual_clock():
    traffic = [Arrival(at=0), Arrival(at=0.004), Arrival(at=0.02)]
    report = simulate(
        traffic, dynamic_batches(max_queue_time=0.01), service=ServiceModel(fixed=0.1, per_item=0.01)
    )
    # The first two wait for the 10 ms window. The third waits for their call to end.
    assert report.batches.sizes == {1: 1, 2: 1}
    assert report.latency_seconds.max == pytest.approx(0.13 + 0.11 - 0.02)
    assert report.queue_wait_seconds.max == pytest.approx(0.13 - 0.02)
    assert report.call_seconds.max == pytest.approx(0.12)
    assert report.duration_seconds == pytest.approx(0.24)
    assert report.throughput_per_second == pytest.approx(3 / 0.24)
    assert report.mode == "simulated"


def test_batch_use_counts_rows_tokens_and_padding():
    traffic = [Arrival(at=0, size=size) for size in (1, 5, 2, 2)]
    report = simulate(traffic, dynamic_batches(max_batch_size=2))
    assert (report.calls, report.rows, report.tokens, report.padded_tokens) == (2, 4, 10, 14)
    assert (report.batches.mean_size, report.batches.fill) == (2, 1)


def test_token_budget_splits_batches():
    report = simulate(at_once(4, size=10), dynamic_batches(max_batch_tokens=20))
    assert report.batches.sizes == {2: 2}


def test_workers_split_the_traffic():
    traffic = generate_traffic("burst", requests=64, burst_size=8, rate=80)
    calls = [
        simulate(traffic, dynamic_batches(max_batch_size=8), workers=workers).calls for workers in (1, 2, 4)
    ]
    assert calls == [8, 16, 32]


def test_workers_share_the_service_limit():
    service = ServiceModel(fixed=1, per_item=0, max_concurrent=1)
    report = simulate(at_once(2), dynamic_batches(), service=service, workers=2)
    # Both calls start, but the service handles one after the other.
    assert report.max_concurrent_calls == 2
    assert report.queue_wait_seconds.max == pytest.approx(0.01)
    assert report.latency_seconds.max == pytest.approx(2.01)


def test_single_calls_respect_their_limit():
    report = simulate(at_once(5), single_calls(concurrency=2), service=ServiceModel(fixed=1, per_item=0))
    assert (report.calls, report.max_concurrent_calls) == (5, 2)
    assert report.latency_seconds.max == pytest.approx(3)


@pytest.mark.parametrize("group_by, calls", [(None, 1), ("group", 2), ("tenant", 3)])
def test_grouping_keeps_requests_apart(group_by, calls):
    traffic = [Arrival(at=0, group=str(i % 2), tenant=str(i % 3)) for i in range(6)]
    assert simulate(traffic, dynamic_batches(group_by=group_by)).calls == calls


@pytest.mark.parametrize("policy", [single_calls(), dynamic_batches()])
def test_outcomes_are_counted_separately(policy):
    traffic = [Arrival(at=0), Arrival(at=0, failed=True), Arrival(at=0, cancel_after=0.001)]
    report = simulate(traffic, policy)
    assert (report.succeeded, report.failed, report.cancelled, report.rejected) == (1, 1, 1, 0)
    assert report.errors == {"SimulatedFailure": 1}
    assert report.latency_seconds.count == 1


def test_full_queue_and_full_groups_are_rejections():
    report = simulate(at_once(5), dynamic_batches(max_queue_size=2))
    assert (report.succeeded, report.rejected) == (2, 3)
    traffic = [Arrival(at=0, group=name) for name in "ab"]
    report = simulate(traffic, dynamic_batches(group_by="group", max_groups=1))
    assert report.errors == {"GroupLimitError": 1}


def test_discarded_requests_never_reach_the_service():
    traffic = [Arrival(at=0), Arrival(at=0, cancel_after=0.001)]
    assert simulate(traffic, dynamic_batches()).rows == 2
    for group_by in (None, "group"):
        assert simulate(traffic, dynamic_batches(discard_cancelled=True, group_by=group_by)).rows == 1


def test_reused_results_are_reported_as_shared():
    class Sharing:
        """Serve every request after the first from one call."""

        def __init__(self, call):
            self.call = call
            self.task = None

        async def process(self, item):
            if self.task is None:
                self.task = asyncio.create_task(self.call([item]))
            return await self.task

    @asynccontextmanager
    async def build(call):
        yield Sharing(call)

    report = simulate(at_once(3), Policy("sharing", build))
    assert (report.calls, report.rows, report.succeeded, report.shared) == (1, 1, 3, 2)
    assert report.batches.fill is None


def test_a_batcher_is_a_complete_policy():
    policy = Policy("plain", lambda call: AsyncBatcher.from_callable(call, max_batch_size=2))
    assert simulate(at_once(4), policy).calls == 2


def test_tenants_are_reported_separately():
    traffic = [Arrival(at=0, tenant="b"), Arrival(at=0, tenant="a", failed=True), Arrival(at=0)]
    report = simulate(traffic, dynamic_batches())
    assert list(report.tenants) == ["a", "b"]
    assert report.tenants["a"].latency_seconds is None
    assert report.tenants["b"].succeeded == 1


def test_recorded_times_shape_the_call():
    service = ServiceModel(fixed=0.02, per_item=0.01, per_token=0.001)
    assert service.duration([Arrival(at=0, size=5)]) == pytest.approx(0.035)
    recorded = Arrival(at=0, size=5, service_time=0.5)
    assert service.duration([recorded]) == pytest.approx(0.5)
    assert service.duration([recorded, Arrival(at=0, size=7)]) == pytest.approx(0.5 + 0.01 + 0.007)
    padded = ServiceModel(fixed=0, per_item=0, per_token=1, padded=True)
    assert padded.duration([Arrival(at=0, size=1), Arrival(at=0, size=4)]) == 8


def test_arrival_origin_and_order_do_not_matter():
    traffic = [Arrival(at=at) for at in (0, 0.5, 1)]
    shifted = [Arrival(at=at) for at in (1001, 1000, 1000.5)]
    assert simulate(traffic, dynamic_batches()) == simulate(shifted, dynamic_batches())


def test_one_arrival_object_can_be_listed_twice():
    assert simulate([Arrival(at=0)] * 3, dynamic_batches()).succeeded == 3


def test_policies_must_pass_arrivals_on():
    @asynccontextmanager
    async def build(call):
        async with AsyncBatcher.from_callable(
            lambda batch: call([Arrival(at=0) for _ in batch]), max_queue_time=0
        ) as batcher:
            yield batcher

    async def real():
        await replay([Arrival(at=0)], Policy("copying", build), ServiceModel(fixed=0).start())

    with pytest.raises(ValueError, match="must pass on the Arrival objects"):
        asyncio.run(real())


# Virtual clock


def test_virtual_clock_reports_a_deadlock():
    async def wait_forever():
        await asyncio.Event().wait()

    with pytest.raises(RuntimeError, match="Simulation is stuck"):
        run_virtual(wait_forever())


def test_virtual_clock_refuses_threads():
    async def use_thread():
        await asyncio.to_thread(int)

    with pytest.raises(RuntimeError, match="cannot use threads"):
        run_virtual(use_thread())


def test_virtual_clock_ignores_the_platform_resolution():
    async def measure():
        loop = asyncio.get_running_loop()
        times = []
        for delay in (0.001, 0.0005):
            await asyncio.sleep(delay)
            times.append(loop.time())
        return times

    assert run_virtual(measure()) == pytest.approx([0.001, 0.0015])


@pytest.mark.asyncio
async def test_simulate_needs_its_own_loop():
    with pytest.raises(RuntimeError, match="needs its own event loop"):
        simulate(at_once(1), dynamic_batches())


# Real runs


@pytest.mark.asyncio
async def test_real_run_uses_the_callers_function():
    seen = []

    async def call(batch):
        seen.append([item.key for item in batch])
        return [ValueError("private text") if item.key == "b" else None for item in batch]

    traffic = [Arrival(at=0, key=key, failed=True, service_time=999) for key in "abc"]
    report = await replay(traffic, dynamic_batches(max_batch_size=3), call)
    assert seen == [["a", "b", "c"]]
    assert (report.mode, report.service) == ("real", None)
    assert (report.succeeded, report.errors) == (2, {"ValueError": 1})
    assert "private text" not in json.dumps(report.to_dict())


@pytest.mark.asyncio
@pytest.mark.parametrize("policy", [single_calls(), dynamic_batches()])
async def test_failed_calls_do_not_end_the_replay(policy, caplog):
    async def call(batch):
        raise OSError("private text")

    report = await replay(at_once(2), policy, call)
    assert report.errors == {"OSError": 2}
    assert report.failed_calls == report.calls
    assert report.latency_seconds is None
    assert "private text" not in caplog.text


@pytest.mark.asyncio
@pytest.mark.parametrize("policy", [single_calls(), dynamic_batches()])
async def test_policies_accept_the_same_results(policy):
    async def nothing(batch):
        return None

    async def cancelled(batch):
        return [asyncio.CancelledError() for _ in batch]

    assert (await replay(at_once(1), policy, nothing)).succeeded == 1
    assert (await replay(at_once(1), policy, cancelled)).cancelled == 1
    assert (await replay(at_once(1), policy, lambda batch: [1])).errors == {"TypeError": 1}


@pytest.mark.asyncio
async def test_cancelling_a_replay_propagates():
    started = asyncio.Event()

    async def call(batch):
        started.set()
        await asyncio.Event().wait()

    task = asyncio.create_task(replay(at_once(2), single_calls(), call))
    await started.wait()
    task.cancel()
    with pytest.raises(asyncio.CancelledError):
        await task


# Traffic


@pytest.mark.parametrize("shape", SHAPES)
def test_generated_traffic_is_exact_ordered_and_repeatable(shape):
    options = {"requests": 101, "tenants": 3, "groups": 2, "sizes": (1, 9), "duplicate_share": 0.5}
    traffic = generate_traffic(shape, seed=7, **options)
    assert len(traffic) == 101
    assert [item.at for item in traffic] == sorted(item.at for item in traffic)
    assert traffic == generate_traffic(shape, seed=7, **options)
    if shape != "burst":
        assert [item.at for item in traffic] != [
            item.at for item in generate_traffic(shape, seed=8, **options)
        ]
    by_key = {}
    for item in traffic:
        assert by_key.setdefault(item.key, (item.group, item.size)) == (item.group, item.size)
    assert len(by_key) < 101


def test_overlapping_agents_keep_every_early_arrival():
    options = {"fan_out": 2, "rounds": 3, "round_gap": 5, "rate": 60}
    short = generate_traffic("fanout", requests=20, **options)
    assert [item.at for item in short] == [
        item.at for item in generate_traffic("fanout", requests=200, **options)
    ][:20]


def test_agents_with_distant_rounds_stop_early(monkeypatch):
    drawn = []
    sources = traffic_module._sources

    def counted(*args):
        for times in sources(*args):
            drawn.append(times)
            yield times

    monkeypatch.setattr(traffic_module, "_sources", counted)
    options = {"rate": 100, "fan_out": 1, "rounds": 2}
    arrivals = generate_traffic("fanout", requests=2, round_gap=100, **options)
    # Two agents supply both arrivals. The third only shows that no earlier one can follow.
    assert len(drawn) == 3
    assert [item.at for item in arrivals] == [round(times[0], 6) for times in drawn[:2]]


def test_each_agent_has_one_tenant():
    traffic = generate_traffic("fanout", requests=240, tenants=50, rounds=1)
    for start in range(0, 240, 8):
        assert len({item.tenant for item in traffic[start : start + 8]}) == 1


def test_traffic_file_round_trip(tmp_path):
    path = tmp_path / "traffic.jsonl"
    traffic = [
        Arrival(at=2, tenant="t", group="g", size=3, key="k", service_time=0.1, failed=True, cancel_after=1),
        Arrival(at=1),
    ]
    write_traffic(path, traffic)
    assert path.read_text(encoding="utf-8").splitlines()[1] == '{"at": 1}'
    assert read_traffic(path) == traffic[::-1]
    with pytest.raises(FileExistsError):
        write_traffic(path, traffic)


@pytest.mark.parametrize(
    "line, message",
    [
        ("secret prompt", "not valid JSON"),
        ('["secret prompt"]', "expected a JSON object"),
        ('{"at": 0, "prompt": "secret prompt"}', "unknown field"),
        ('{"at": 0, "secret prompt": 1}', "unknown field"),
        ('{"tenant": "secret prompt"}', "missing field: at"),
        ('{"at": "secret prompt"}', "at must be"),
        ('{"at": NaN}', "at must be"),
        ('{"at": -1}', "at must be"),
        ('{"at": true}', "at must be"),
        ('{"at": 1' + "0" * 400 + "}", "at must be"),
        ('{"at": 0, "size": -1}', "size must be"),
        ('{"at": 0, "service_time": -1}', "service_time must be"),
        ('{"at": 0, "failed": 1}', "failed must be"),
        ('{"at": 0, "tenant": 7}', "tenant must be"),
        ('{"at": 0, "key": "' + "secret prompt" * 30 + '"}', "key must be"),
    ],
)
def test_invalid_traffic_names_the_line_without_its_content(tmp_path, line, message):
    path = tmp_path / "traffic.jsonl"
    path.write_text('{"at": 0}\n\n' + line + "\n", encoding="utf-8")
    with pytest.raises(ValueError, match=f"line 3: {message}") as caught:
        read_traffic(path)
    assert "secret" not in str(caught.value)


@pytest.mark.parametrize(
    "options",
    [
        {"shape": "square"},
        {"requests": 0},
        {"rate": 0},
        {"tenants": -1},
        {"sizes": ()},
        {"failure_share": 1.1},
        {"fan_out": True},
    ],
)
def test_invalid_generator_options(options):
    with pytest.raises(ValueError):
        generate_traffic(**{"shape": "steady", **options})


@pytest.mark.parametrize(
    "create",
    [
        lambda: single_calls(concurrency=0),
        lambda: dynamic_batches(max_batch_size=0),
        lambda: dynamic_batches(max_batch_tokens=0),
        lambda: dynamic_batches(group_by="size"),
        lambda: dynamic_batches(group_by="group", max_groups=0),
        lambda: ServiceModel(fixed=-1),
        lambda: ServiceModel(padded=1),
        lambda: ServiceModel(max_concurrent=0),
        lambda: simulate([], dynamic_batches()),
        lambda: simulate(at_once(1), dynamic_batches(), workers=0),
    ],
)
def test_invalid_settings(create):
    with pytest.raises(ValueError):
        create()


def test_traffic_must_contain_arrivals():
    with pytest.raises(TypeError):
        simulate([{"at": 0}], dynamic_batches())


def test_percentiles_interpolate():
    summary = Distribution.of([0, 1, 2, 3, 4])
    assert (summary.p50, summary.p95, summary.p99, summary.max) == (2, 3.8, 3.96, 4)
    assert Distribution.of([]) is None


# Command line


def test_command_line_is_deterministic_across_processes(tmp_path):
    traffic = tmp_path / "traffic.jsonl"
    command = [sys.executable, "-m", "async_batcher.replay"]
    subprocess.run(
        [*command, "generate", "fanout", "--tenants", "3", "--groups", "2", "--output", str(traffic)],
        check=True,
        timeout=60,
    )
    outputs = [
        subprocess.run(
            [*command, "run", str(traffic), "--workers", "2"],
            check=True,
            capture_output=True,
            timeout=60,
            env={**os.environ, "PYTHONHASHSEED": hash_seed},
        ).stdout
        for hash_seed in ("1", "2")
    ]
    assert outputs[0] == outputs[1]
    report = json.loads(outputs[0])
    assert report["report_version"] == 1
    assert report["settings"]["group_by"] == "group"


def test_command_line_generates_to_standard_output(capsys):
    assert main(["generate", "burst", "--requests", "2", "--sizes", "16", "2.5"]) == 0
    lines = capsys.readouterr().out.splitlines()
    assert [json.loads(line)["at"] for line in lines] == [0, 0]


@pytest.fixture
def traffic_file(tmp_path):
    path = tmp_path / "traffic.jsonl"
    write_traffic(path, [Arrival(at=0, group=name) for name in "aabb"])
    return path


def test_command_line_options_reach_the_policy(traffic_file, tmp_path, capsys):
    output = tmp_path / "report.json"
    options = ["--policy", "single", "--concurrency", "2", "--fixed", "1", "--output", str(output)]
    assert main(["run", str(traffic_file), *options]) == 0
    report = json.loads(output.read_text())
    assert (report["policy"], report["settings"]["concurrency"]) == ("single", 2)
    assert report["service"]["fixed"] == 1
    assert main(["run", str(traffic_file), "--group-by", "none", "--max-batch-size", "4"]) == 0
    assert json.loads(capsys.readouterr().out)["calls"] == 1


async def real_call(batch):
    return [None for _ in batch]


def test_command_line_replays_against_a_function(traffic_file, capsys):
    assert main(["run", str(traffic_file), "--call", f"{__name__}:real_call"]) == 0
    report = json.loads(capsys.readouterr().out)
    assert (report["mode"], report["succeeded"]) == ("real", 4)


@pytest.mark.parametrize(
    "options, message",
    [
        (["--policy", "single", "--max-batch-size", "2"], "not used by the single policy: --max-batch-size"),
        (["--call", "json:dumps", "--per-item", "1"], "not used with --call: --per-item"),
        (["--call", "json"], "module:function"),
        (["--call", "json:missing"], "cannot load"),
        (["--call", "json:__name__"], "not callable"),
        (["--output", "{traffic}"], "already exists"),
        (["--max-batch-size", "0"], "max_batch_size"),
    ],
)
def test_command_line_errors(traffic_file, capsys, options, message):
    with pytest.raises(SystemExit) as caught:
        main(["run", str(traffic_file), *(option.format(traffic=traffic_file) for option in options)])
    assert caught.value.code == 2
    assert message in capsys.readouterr().err


def test_the_core_never_imports_the_replay_tool():
    code = "import sys, async_batcher; print('async_batcher.replay' in sys.modules)"
    result = subprocess.run(
        [sys.executable, "-c", code], check=True, capture_output=True, text=True, timeout=60
    )
    assert result.stdout.strip() == "False"
