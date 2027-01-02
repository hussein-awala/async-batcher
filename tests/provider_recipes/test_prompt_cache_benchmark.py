from __future__ import annotations

import asyncio
import json
import random

import pytest

httpx2 = pytest.importorskip("httpx2")

from benchmarks.prompt_cache import (  # noqa: E402
    STRATEGIES,
    Provider,
    SimulatedProvider,
    VirtualClockLoop,
    cost,
    experiment,
    main,
    trial,
)
from examples.recipes.frontier_prompts import Tokens  # noqa: E402

PRICES = (4.0, 0.2, 5.0, 20.0)


def simulate(operation, respond=None, *, provider="anthropic", timeout=60):
    """Run one coroutine on the virtual clock against the simulated or a custom provider."""
    requests = []
    simulated = SimulatedProvider(provider)

    async def handle(request):
        requests.append(json.loads(request.content))
        return await (respond or simulated)(request)

    async def scenario():
        async with httpx2.AsyncClient(transport=httpx2.MockTransport(handle), trust_env=False) as http:
            result = await operation(Provider(http, provider, "mock", 64, timeout))
        assert asyncio.all_tasks() == {asyncio.current_task()}
        return result

    with asyncio.Runner(loop_factory=VirtualClockLoop) as runner:
        return runner.run(scenario()), requests


def one_trial(strategy, rules=300, **options):
    return simulate(
        lambda provider: trial(provider, strategy, random.Random(1), lambda: "n", burst=4, rules=rules),
        **options,
    )


@pytest.mark.parametrize("provider", ["anthropic", "openai"])
def test_cli_reports_every_strategy_reproducibly(provider, tmp_path, capsys):
    reports = []
    for name in ("first.json", "second.json"):
        main(["--provider", provider, "--repetitions", "2", "--burst", "4", "--output", str(tmp_path / name)])
        reports.append(json.loads((tmp_path / name).read_text()))
    assert reports[0]["trials"] == reports[1]["trials"]
    assert reports[0]["evidence"] == "simulated"
    assert "first_request | 8/8" in capsys.readouterr().out

    rows = {row["strategy"]: row for row in reports[0]["trials"]}
    assert set(rows) == set(STRATEGIES)
    assert all(row["correct"] == 4 and row["unknown_usage"] == 0 for row in rows.values())
    size = rows["prewarm"]["tokens"]["written"]
    expected = {
        "no_shared_prefix": (4, 0, 4),
        "independent": (4, 0, 4),
        "first_request": (4, 3, 1),
        "prewarm": (5, 4, 1),
    }
    for strategy, (requests, reads, writes) in expected.items():
        tokens = rows[strategy]["tokens"]
        assert (rows[strategy]["requests"], tokens["read"], tokens["written"]) == (
            requests,
            reads * size,
            writes * size,
        )
        assert tokens["input"] == tokens["ordinary"] + tokens["read"] + tokens["written"]
    assert rows["first_request"]["cost_usd"] < rows["prewarm"]["cost_usd"] < rows["independent"]["cost_usd"]
    assert rows["prewarm"]["prewarm_seconds"] > 0 == rows["independent"]["prewarm_seconds"]


def test_cost_prices_each_count_separately():
    assert cost(Tokens(1_000_000, 0, 0, 0), PRICES) == 4
    assert cost(Tokens(1_000_000, 1_000_000, 1_000_000, 1_000_000), PRICES) == pytest.approx(29.2)


@pytest.mark.parametrize("provider", ["anthropic", "openai"])
def test_prewarm_sends_the_same_cached_prefix_without_streaming(provider):
    _, requests = one_trial("prewarm", provider=provider)
    warmup, *questions = requests
    assert len(questions) == 4
    assert "stream" not in warmup
    assert all(body["stream"] is True for body in questions)
    if provider == "anthropic":
        assert warmup["max_tokens"] == 0
        shared = ("model", "system", "output_config")
    else:
        assert warmup["prompt_cache_options"] == {"mode": "explicit", "prewarm": True}
        assert len(warmup["input"]) == 1
        assert all(body["input"][0] == warmup["input"][0] for body in questions)
        shared = ("model", "reasoning", "store")
    assert all(body[name] == warmup[name] for body in questions for name in shared)


def test_short_prefix_is_never_cached():
    calls, _ = one_trial("first_request", rules=20)
    assert all(call.tokens.read == call.tokens.written == 0 for call in calls)


def test_failed_leader_releases_the_other_questions():
    simulated, seen = SimulatedProvider("anthropic"), []

    async def respond(request):
        seen.append(request)
        if len(seen) == 1:
            return httpx2.Response(529, json={"error": "private"})
        return await simulated(request)

    calls, _ = one_trial("first_request", respond=respond)
    assert [call.outcome for call in calls] == ["http_529", "correct", "correct", "correct"]
    assert calls[0].tokens is None


def test_failed_prewarm_is_recorded_once_and_questions_continue():
    simulated = SimulatedProvider("openai")

    async def respond(request):
        if json.loads(request.content)["prompt_cache_options"]["prewarm"]:
            return httpx2.Response(429)
        return await simulated(request)

    calls, _ = one_trial("prewarm", respond=respond, provider="openai")
    assert [(call.kind, call.outcome) for call in calls] == [
        ("prewarm", "http_429"),
        *[("question", "correct")] * 4,
    ]


def sse(*events):
    return "".join(f"event: x\ndata: {json.dumps(event)}\n\n" for event in events).encode()


START = {
    "type": "message_start",
    "message": {
        "usage": {
            "input_tokens": 5,
            "output_tokens": 1,
            "cache_read_input_tokens": 0,
            "cache_creation_input_tokens": 9,
        }
    },
}


@pytest.mark.parametrize(
    ("provider", "content", "outcome", "output"),
    [
        (
            "anthropic",
            sse(
                START,
                {
                    "type": "message_delta",
                    "delta": {"stop_reason": "max_tokens"},
                    "usage": {"output_tokens": 64},
                },
            ),
            "incomplete",
            64,
        ),
        (
            "anthropic",
            sse(
                START,
                {"type": "content_block_delta", "delta": {"type": "text_delta", "text": "K-0"}},
                {
                    "type": "message_delta",
                    "delta": {"stop_reason": "end_turn"},
                    "usage": {"output_tokens": 7},
                },
            ),
            "wrong_answer",
            7,
        ),
        # An interrupted stream has only reported its first token, so its spending is unknown.
        ("anthropic", sse(START), "incomplete", None),
        ("anthropic", b"data: {broken\n\n", "JSONDecodeError", None),
        ("openai", sse({"type": "response.failed", "response": {"usage": None}}), "incomplete", None),
    ],
)
def test_bad_answers_keep_any_reported_usage(provider, content, outcome, output):
    async def respond(request):
        return httpx2.Response(200, content=content)

    calls, _ = one_trial("independent", respond=respond, provider=provider)
    assert {call.outcome for call in calls} == {outcome}
    assert {call.tokens and call.tokens.output for call in calls} == {output}


@pytest.mark.parametrize(
    ("answer", "outcome"),
    [
        ("{code}", "correct"),
        (" `{code}`.\n", "correct"),
        ("{code} or K-1", "wrong_answer"),
        ("Not {code}", "wrong_answer"),
        ("", "wrong_answer"),
    ],
)
def test_only_the_code_itself_is_a_correct_answer(answer, outcome):
    text = answer.format(code="K-123456")
    delta = {"type": "content_block_delta", "delta": {"type": "text_delta", "text": text}}
    end = {"type": "message_delta", "delta": {"stop_reason": "end_turn"}, "usage": {"output_tokens": 7}}

    async def respond(request):
        return httpx2.Response(200, content=sse(START, delta, end))

    call, _ = simulate(lambda provider: provider.ask("document", "q", "K-123456", 0), respond)
    assert call.outcome == outcome


def test_slow_request_times_out_on_the_virtual_clock():
    async def respond(request):
        await asyncio.sleep(1_000)

    calls, _ = one_trial("prewarm", respond=respond, timeout=5)
    assert {call.outcome for call in calls} == {"TimeoutError"}
    assert max(call.finished for call in calls) == pytest.approx(10)


@pytest.mark.parametrize("budget", [0.0001, 100])
def test_budget_stops_after_overspending_or_unknown_usage(budget):
    async def unknown(request):
        return httpx2.Response(500)

    async def operation(provider):
        options = {"repetitions": 2, "burst": 2, "rules": 300, "seed": 1, "nonce": lambda: "n"}
        return await experiment(provider, PRICES, budget=budget, **options)

    (trials, finished), _ = simulate(operation, respond=unknown if budget == 100 else None)
    assert not finished
    assert len(trials) == 1


def test_simulation_reports_a_deadlock_instead_of_hanging():
    with pytest.raises(RuntimeError, match="never happen"):
        simulate(lambda provider: asyncio.Event().wait())


@pytest.mark.parametrize(
    "extra",
    [
        ["--live"],
        ["--live", "--max-cost", "0.01"],
        ["--live", "--max-cost", "1000"],
        ["--model", "unpriced"],
        ["--burst", "0"],
        ["--burst", "9", "--rules", "8"],
        ["--prices", "1", "1", "1", "-1"],
    ],
)
def test_cli_refuses_unsafe_or_invalid_runs(extra, tmp_path, monkeypatch, capsys):
    monkeypatch.delenv("ANTHROPIC_API_KEY", raising=False)
    output = tmp_path / "report.json"
    with pytest.raises(SystemExit):
        main(["--provider", "anthropic", "--output", str(output), *extra])
    assert not output.exists()


def test_cli_never_overwrites_a_report(tmp_path, capsys):
    output = tmp_path / "report.json"
    output.write_text("kept")
    with pytest.raises(SystemExit):
        main(["--provider", "openai", "--output", str(output)])
    assert output.read_text() == "kept"
