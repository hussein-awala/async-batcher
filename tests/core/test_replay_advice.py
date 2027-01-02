from __future__ import annotations

import asyncio
import json
from dataclasses import replace

import pytest
from async_batcher.replay import (
    Arrival,
    ServiceModel,
    compare,
    dynamic_batches,
    generate_traffic,
    ready_lists,
    replay,
    simulate,
    standard_policies,
    sweep,
    table,
    write_traffic,
)
from async_batcher.replay.__main__ import main

SPARSE = [Arrival(at=at) for at in range(5)]
CROWD = [Arrival(at=index / 1000) for index in range(100)]


def names(comparison):
    return [run.policy for run in comparison.runs]


# Policies


def test_ready_lists_join_only_simultaneous_requests():
    traffic = [Arrival(at=0, group=name) for name in "aaab"] + [Arrival(at=0.001, group="a")]
    report = simulate(traffic, ready_lists(max_batch_size=2, concurrency=8))
    assert report.batches.sizes == {1: 3, 2: 1}
    assert report.queue_wait_seconds.max == 0


def test_ready_lists_respect_their_limit():
    report = simulate(
        [Arrival(at=0)] * 4, ready_lists(max_batch_size=2), service=ServiceModel(fixed=1, per_item=0)
    )
    assert report.max_concurrent_calls == 1
    assert report.latency_seconds.max == pytest.approx(2)


def test_leaving_a_ready_list_keeps_it_for_the_others():
    traffic = [Arrival(at=0, cancel_after=0.001), Arrival(at=0), Arrival(at=0, failed=True)]
    report = simulate(traffic, ready_lists())
    assert (report.cancelled, report.succeeded, report.failed, report.calls) == (1, 1, 1, 1)


def test_an_abandoned_ready_list_is_never_sent():
    traffic = [Arrival(at=0), Arrival(at=0.001, cancel_after=0.005), Arrival(at=0.001, cancel_after=0.005)]
    report = simulate(traffic, ready_lists())
    assert (report.cancelled, report.calls, report.rows) == (2, 1, 1)


@pytest.mark.asyncio
async def test_replay_waits_for_cleanup_of_an_abandoned_call():
    stopping = asyncio.Event()
    release = asyncio.Event()
    cleaned = []

    async def call(batch):
        try:
            await asyncio.Event().wait()
        finally:
            stopping.set()
            await release.wait()
            cleaned.append(len(batch))

    traffic = [Arrival(at=0, cancel_after=0.001)] * 2
    running = asyncio.create_task(replay(traffic, ready_lists(), call))
    await stopping.wait()
    for _ in range(5):
        await asyncio.sleep(0)
    assert not running.done()
    release.set()
    assert (await running).cancelled == 2
    assert cleaned == [2]


def test_ready_lists_respect_the_token_limit():
    traffic = [Arrival(at=0, size=size) for size in (8, 8, 4, 4, 9)]
    report = simulate(traffic, ready_lists(max_batch_tokens=8))
    assert (report.calls, report.tokens, report.errors) == (3, 24, {"ValueError": 1})


def test_compared_policies_share_the_token_limit():
    traffic = [Arrival(at=0, size=8)] * 4
    assert [run.calls for run in compare(traffic, max_batch_tokens=8).runs] == [4, 4, 4]
    with pytest.raises(ValueError, match="larger than max_batch_tokens"):
        compare(traffic, max_batch_tokens=7)


@pytest.mark.asyncio
async def test_ready_lists_accept_a_call_without_results():
    async def call(batch):
        return None

    assert (await replay([Arrival(at=0)] * 2, ready_lists(), call)).succeeded == 2


def test_length_groups_limit_padding_and_keep_groups_apart():
    sizes = [0, 9, 16, 17, 32, 33]
    traffic = [Arrival(at=0, size=size) for size in sizes] + [Arrival(at=0, size=16, group="other")]
    report = simulate(traffic, dynamic_batches(group_by="length"))
    assert report.batches.sizes == {1: 3, 2: 2}
    assert report.padded_tokens < 2 * report.tokens


def test_call_limit_covers_every_group():
    traffic = [Arrival(at=0, group=str(index)) for index in range(4)]
    assert simulate(traffic, dynamic_batches(group_by="group")).max_concurrent_calls == 4
    limited = dynamic_batches(group_by="group", max_concurrent_calls=2)
    assert simulate(traffic, limited).max_concurrent_calls == 2


@pytest.mark.parametrize("share_duplicates", [False, True])
@pytest.mark.parametrize("group_by", [None, "group"])
def test_call_limit_applies_to_every_kind_of_client(group_by, share_duplicates):
    policy = dynamic_batches(
        max_batch_size=1,
        concurrency=4,
        max_concurrent_calls=1,
        group_by=group_by,
        share_duplicates=share_duplicates,
    )
    assert simulate([Arrival(at=0)] * 4, policy).max_concurrent_calls == 1


@pytest.mark.parametrize("share_duplicates", [False, True])
def test_a_batch_waiting_for_the_call_limit_keeps_growing(share_duplicates):
    traffic = [Arrival(at=0, group="a"), Arrival(at=0.1, group="b"), Arrival(at=0.5, group="b")]
    policy = dynamic_batches(group_by="group", max_concurrent_calls=1, share_duplicates=share_duplicates)
    report = simulate(traffic, policy, service=ServiceModel(fixed=1, per_item=0))
    assert (report.calls, report.max_concurrent_calls, report.succeeded) == (2, 1, 3)


def test_duplicates_share_only_within_tenant_and_group():
    same = Arrival(at=0, tenant="a", group="g", key="k")
    traffic = [same, same, replace(same, tenant="b"), replace(same, group="h"), Arrival(at=0), Arrival(at=0)]
    report = simulate(traffic, dynamic_batches(group_by="group", share_duplicates=True))
    assert (report.rows, report.shared, report.succeeded) == (5, 1, 6)
    assert report.calls == 3


def test_sharing_respects_the_group_limit():
    policy = dynamic_batches(group_by="group", share_duplicates=True, max_groups=1)
    traffic = [Arrival(at=at, group=name, key="k") for at, name in ((0, "a"), (0, "b"), (1, "b"), (2, "a"))]
    report = simulate(traffic, policy)
    # "b" is refused while "a" is busy. Later each group takes over the idle slot.
    assert (report.succeeded, report.errors) == (3, {"GroupLimitError": 1})


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "results, error", [([1], "ValueError"), ([1] * 3, "ValueError"), ("ab", "TypeError")]
)
@pytest.mark.parametrize("policy", [ready_lists(), dynamic_batches()])
async def test_faulty_results_fail_the_whole_call(policy, results, error):
    async def call(batch):
        return results

    assert (await replay([Arrival(at=0)] * 2, policy, call)).errors == {error: 2}


def test_finished_results_are_not_reused():
    traffic = [Arrival(at=at, key="k") for at in (0, 1)]
    assert simulate(traffic, dynamic_batches(share_duplicates=True)).shared == 0


def test_rate_limited_calls_fail_until_the_window_passes():
    service = ServiceModel(calls_per_minute=2)
    traffic = [Arrival(at=at) for at in (0, 10, 20, 59, 61, 65)]
    report = simulate(traffic, dynamic_batches(), service=service)
    assert report.errors == {"SimulatedThrottle": 3}
    assert report.calls == 6


# Comparison


def test_comparison_covers_only_policies_that_can_differ():
    assert names(compare(SPARSE)) == ["single", "ready_lists", "dynamic"]
    varied = [Arrival(at=0, size=1, key="k"), Arrival(at=0, size=9, key="k")]
    assert names(compare(varied)) == [
        "single",
        "ready_lists",
        "dynamic",
        "length_groups",
        "shared_duplicates",
    ]
    # One size per group: length adds nothing to the existing groups.
    grouped = [Arrival(at=0, size=1, group="a"), Arrival(at=0, size=9, group="b")]
    assert names(compare(grouped)) == ["single", "ready_lists", "dynamic"]


def test_compared_policies_have_equal_call_limits():
    traffic = [Arrival(at=0, size=2**index, group=str(index % 3), key="k") for index in range(9)]
    for policy in standard_policies(traffic, concurrency=2, max_batch_size=1):
        report = simulate(traffic, policy)
        assert (policy.name, report.max_concurrent_calls) == (policy.name, 2)


def test_sparse_traffic_gets_a_plain_no():
    result = compare(SPARSE)
    assert result.suggested is None
    assert result.advice[0].startswith("Batching does not help here. Requests rarely overlap")


def test_crowded_traffic_benefits():
    result = compare(CROWD)
    assert result.runs[result.suggested].policy == "dynamic"
    assert result.advice[0].startswith("Batching helps: it lowers latency")


def test_lists_in_hand_need_no_batcher():
    result = compare([Arrival(at=0)] * 20)
    assert result.runs[result.suggested].policy == "ready_lists"
    assert "send the list directly" in result.advice[1]


def test_saved_calls_alone_are_not_called_a_speedup():
    # Time grows only with rows, so a shared call is as slow as separate ones.
    result = compare(CROWD, service=ServiceModel(fixed=0, per_item=0.01), max_queue_time=0)
    assert result.suggested is None
    assert result.advice[0].startswith("Batching does not lower latency here. It only saves calls")


def test_policies_that_lose_requests_are_not_suggested():
    service = ServiceModel(calls_per_minute=5)
    result = compare(CROWD, service=service)
    assert result.advice[0].startswith("Batching helps: it answers")
    assert "requests still get no answer" not in result.advice[0]
    result = compare(CROWD, service=ServiceModel(calls_per_minute=1))
    assert "requests still get no answer" in result.advice[0]


# Sweep


def test_sweep_prefers_fewer_calls_within_the_target():
    options = {"queue_times": (0.02, 0, 0), "batch_sizes": (64,), "concurrency": 4}
    fast = sweep(CROWD, **options)
    within = sweep(CROWD, target_p95=1, **options)
    assert len(fast.runs) == 3
    assert fast.runs[fast.suggested].settings["max_queue_time"] == 0
    assert within.runs[within.suggested].settings["max_queue_time"] == 0.02
    assert "second recording" in within.advice[-1]
    assert within.target_p95_seconds == 1


@pytest.mark.parametrize(
    "traffic, service, target, advice, suggested",
    [
        (CROWD, ServiceModel(), 0.2, "Batching helps: single calls miss the latency target", True),
        (CROWD, ServiceModel(), 0.01, "Nothing tested meets the latency target", False),
        (CROWD, ServiceModel(max_concurrent=1), 9, "Batching saves calls within the latency target", True),
        (SPARSE, ServiceModel(), 0.021, "Batching does not help here. Single calls meet", False),
        (SPARSE, ServiceModel(), 1, "Batching does not help here. Requests rarely overlap", False),
    ],
)
def test_sweep_advice(traffic, service, target, advice, suggested):
    result = sweep(traffic, service=service, target_p95=target, queue_times=(0.005, 0.01), batch_sizes=(32,))
    assert result.advice[0].startswith(advice)
    assert (result.suggested is not None) is suggested


def test_batching_runs_that_lose_more_requests_are_never_chosen():
    # Callers leave before a collection window ends, so only single calls answer them.
    hurried = [replace(item, cancel_after=0.03) for item in SPARSE]
    for target in (None, 1):
        result = sweep(hurried, queue_times=(0.05,), target_p95=target)
        assert result.suggested is None
        assert result.advice[0].startswith("Batching does not help here")


def test_sweep_rejects_empty_ranges_and_targets():
    for options in ({"queue_times": ()}, {"batch_sizes": ()}, {"target_p95": 0}):
        with pytest.raises(ValueError):
            sweep(SPARSE, **options)


def test_runs_without_any_answer_still_print():
    result = compare([Arrival(at=0, failed=True)])
    assert "no successful requests" in result.advice[0]
    assert "single" in table(result)


# Command line


@pytest.fixture
def traffic_file(tmp_path):
    path = tmp_path / "traffic.jsonl"
    write_traffic(path, generate_traffic("burst", requests=64, sizes=(8, 64), duplicate_share=0.5))
    return str(path)


def test_compare_and_sweep_commands(traffic_file, capsys):
    assert main(["compare", traffic_file, "--concurrency", "2", "--max-queue-time", "0"]) == 0
    report = json.loads(capsys.readouterr().out)
    assert len(report["runs"]) == 5
    assert report["runs"][0]["settings"]["concurrency"] == 2
    options = ["--queue-times", "0", "0.01", "--batch-sizes", "8", "--target-p95", "0.5"]
    assert main(["sweep", traffic_file, *options]) == 0
    assert len(json.loads(capsys.readouterr().out)["runs"]) == 3
    assert main(["sweep", traffic_file, *options, "--table"]) == 0
    text = capsys.readouterr().out
    assert text.splitlines()[0].split()[:2] == ["policy", "batch"]
    assert "Batching" in text


def test_run_command_accepts_length_groups_and_sharing(traffic_file, capsys):
    options = ["--group-by", "length", "--share-duplicates", "--max-concurrent-calls", "1"]
    assert main(["run", traffic_file, *options]) == 0
    report = json.loads(capsys.readouterr().out)
    assert report["shared"] > 0
    assert report["max_concurrent_calls"] == 1


@pytest.mark.parametrize("options", [{"share_duplicates": 1}, {"max_concurrent_calls": 0}])
def test_invalid_policy_options(options):
    with pytest.raises(ValueError):
        dynamic_batches(**options)
    with pytest.raises(ValueError):
        ready_lists(concurrency=0)


@pytest.mark.asyncio
async def test_sharing_closes_its_batchers():
    async def call(batch):
        return [None for _ in batch]

    before = asyncio.all_tasks()
    traffic = [Arrival(at=0, group=name, key="k") for name in "aab"]
    report = await replay(traffic, dynamic_batches(group_by="group", share_duplicates=True), call)
    assert report.shared == 1
    assert asyncio.all_tasks() == before
