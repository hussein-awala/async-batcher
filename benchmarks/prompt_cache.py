"""Compare four ways to send a burst of questions about one long prompt to OpenAI or Claude.

The default run is simulated: an in-memory provider with invented timing answers on a virtual
clock. A live run uses the same requests, costs money and needs --live and --max-cost.
"""

from __future__ import annotations

import argparse
import asyncio
import json
import os
import random
import secrets
import statistics
from contextlib import AsyncExitStack, asynccontextmanager
from dataclasses import asdict, dataclass
from datetime import UTC, datetime
from pathlib import Path

import httpx2
from async_batcher import AsyncBatcher, CoalescingBatcher
from examples.recipes.frontier_prompts import Tokens, _usage

from benchmarks.core import metadata

STRATEGIES = ("no_shared_prefix", "independent", "first_request", "prewarm")
# USD per million tokens: uncached input, cache read, short cache write, output. Read on 2027-01-02.
# https://platform.claude.com/docs/en/build-with-claude/prompt-caching
# https://developers.openai.com/api/docs/pricing
PRICES = {
    "claude-opus-5-6": (4.0, 0.20, 5.0, 20.0),
    "claude-haiku-5-5": (0.10, 0.01, 0.125, 0.50),
    "gpt-6.2-sol": (2.0, 0.10, 2.50, 10.0),
    "gpt-6-luna": (0.10, 0.01, 0.125, 0.50),
}
DEFAULT_MODELS = {"anthropic": "claude-opus-5-6", "openai": "gpt-6.2-sol"}
URLS = {
    "anthropic": "https://api.anthropic.com/v1/messages",
    "openai": "https://api.openai.com/v1/responses",
}
# Invented constants. They make a cached prefix faster to read and prove nothing about a provider.
SIMULATION = {
    "network_seconds": 0.1,
    "seconds_per_uncached_token": 0.0002,
    "seconds_per_cached_token": 0.00001,
    "seconds_per_output_token": 0.01,
    "output_tokens": 20,
    "minimum_prefix_tokens": {"anthropic": 512, "openai": 1024},
}


@dataclass(frozen=True)
class Call:
    kind: str  # "question" or "prewarm"
    started: float  # Seconds after the burst arrived.
    first_token: float | None
    finished: float
    tokens: Tokens | None
    outcome: str


def cost(tokens: Tokens, prices) -> float:
    counts = (tokens.ordinary, tokens.read, tokens.written, tokens.output)
    return sum(count * price for count, price in zip(counts, prices, strict=True)) / 1_000_000


def policy_text(rng: random.Random, rules: int, nonce: str):
    """A synthetic document with one checkable fact per rule. The nonce makes every prefix cold."""
    codes = [f"K-{number}" for number in rng.sample(range(100_000, 1_000_000), rules)]
    lines = [f"Rule {i}: the shelf code for section {i} is {code}." for i, code in enumerate(codes)]
    return f"Document {nonce}. Answer from these rules only.\n" + "\n".join(lines), codes


class Provider:
    """Send one streaming question or one prewarm. The caller owns the HTTP client."""

    def __init__(self, http, provider: str, model: str, max_output_tokens: int, timeout: float):
        self.http = http
        self.openai = provider == "openai"
        self.url = URLS[provider]
        self.model = model
        self.max_output_tokens = max_output_tokens
        self.timeout = timeout

    def body(self, prefix: str, question: str | None) -> dict:
        prewarm = question is None
        if self.openai:
            block = {"type": "input_text", "text": prefix, "prompt_cache_breakpoint": {"mode": "explicit"}}
            body = {
                "model": self.model,
                "store": False,
                "reasoning": {"effort": "low"},
                "prompt_cache_options": {"mode": "explicit", "prewarm": prewarm},
                "input": [{"role": "developer", "content": [block]}],
            }
            if not prewarm:
                body["input"].append({"role": "user", "content": question})
                body |= {"max_output_tokens": self.max_output_tokens, "stream": True}
            return body
        body = {
            "model": self.model,
            "max_tokens": 0 if prewarm else self.max_output_tokens,
            "output_config": {"effort": "low"},
            "system": [{"type": "text", "text": prefix, "cache_control": {"type": "ephemeral"}}],
            "messages": [{"role": "user", "content": "warmup" if prewarm else question}],
        }
        # Claude rejects stream together with max_tokens=0.
        return body if prewarm else body | {"stream": True}

    async def prewarm(self, prefix: str, origin: float) -> Call:
        clock = asyncio.get_running_loop().time
        started, tokens, outcome = clock(), None, "failed"
        try:
            async with asyncio.timeout(self.timeout):
                response = await self.http.post(self.url, json=self.body(prefix, None))
            if response.status_code != 200:
                outcome = f"http_{response.status_code}"
            else:
                tokens = _usage(response.json(), self.openai)
                outcome = "completed"
        except (httpx2.HTTPError, ValueError, TimeoutError) as error:
            outcome = type(error).__name__
        return Call("prewarm", started - origin, None, clock() - origin, tokens, outcome)

    async def ask(self, prefix: str, question: str, expected: str, origin: float, on_output=None) -> Call:
        """Time the first visible text. on_output runs when the model first emits anything."""
        clock = asyncio.get_running_loop().time
        started, first, text, usage, done = clock(), None, "", {}, False
        billed = False  # Whether the final token counts arrived.
        outcome = "incomplete"
        try:
            async with (
                asyncio.timeout(self.timeout),
                self.http.stream("POST", self.url, json=self.body(prefix, question)) as response,
            ):
                if response.status_code != 200:
                    outcome = f"http_{response.status_code}"
                else:
                    async for line in response.aiter_lines():
                        if not line.startswith("data:"):
                            continue
                        event = json.loads(line.removeprefix("data:"))
                        kind = event.get("type")
                        delta = ""
                        if kind in ("content_block_start", "response.output_item.added"):
                            if on_output is not None:
                                on_output()
                        elif kind == "response.output_text.delta":
                            delta = event["delta"]
                        elif kind == "content_block_delta" and event["delta"]["type"] == "text_delta":
                            delta = event["delta"]["text"]
                        elif kind == "message_start":
                            usage |= event["message"]["usage"]
                        elif kind == "message_delta":
                            usage |= event["usage"]  # Cumulative counts replace earlier ones.
                            billed = event["delta"]["stop_reason"] is not None
                            done = event["delta"]["stop_reason"] == "end_turn"
                        elif kind in ("response.completed", "response.incomplete", "response.failed"):
                            usage = event["response"].get("usage") or {}
                            billed, done = True, kind == "response.completed"
                        if delta:
                            first = clock() if first is None else first
                            text += delta
                    if done:
                        outcome = "correct" if text.strip(" \n`*.") == expected else "wrong_answer"
        except (httpx2.HTTPError, ValueError, KeyError, TypeError, TimeoutError) as error:
            outcome = type(error).__name__
        # Claude reports one output token at the start. An interrupted stream may be billed for more.
        tokens = _usage({"usage": usage}, self.openai) if billed else None
        first = None if first is None else first - origin
        return Call("question", started - origin, first, clock() - origin, tokens, outcome)


async def trial(provider: Provider, strategy: str, rng: random.Random, nonce, *, burst: int, rules: int):
    """Release every question at once and measure each from that moment, including any waiting."""
    shared_text, codes = policy_text(rng, rules, nonce())
    sections = rng.sample(range(rules), burst)
    origin = asyncio.get_running_loop().time()
    warmups: list[Call] = []

    def ask(section: int, prefix: str = shared_text, expected: str | None = None, on_output=None):
        question = f"What is the shelf code for section {section}? Reply with the code only."
        return provider.ask(prefix, question, expected or codes[section], origin, on_output)

    async with AsyncExitStack() as stack:
        if strategy == "independent":
            jobs = [ask(section) for section in sections]
        elif strategy == "no_shared_prefix":
            documents = [policy_text(rng, rules, nonce()) for _ in sections]
            jobs = [
                ask(section, text, own[section])
                for section, (text, own) in zip(sections, documents, strict=True)
            ]
        elif strategy == "first_request":
            ready = asyncio.Event()

            async def lead():
                try:
                    return await ask(sections[0], on_output=ready.set)
                finally:
                    ready.set()  # A failed leader must not block the others.

            async def follow(section):
                await ready.wait()
                return await ask(section)

            jobs = [lead(), *(follow(section) for section in sections[1:])]
        elif strategy == "prewarm":

            async def prepare(prefixes):
                (prefix,) = prefixes
                warmups.append(await provider.prewarm(prefix, origin))
                return [None]

            batcher = AsyncBatcher.from_callable(prepare, max_batch_size=1, max_queue_time=0, concurrency=1)
            await stack.enter_async_context(batcher)
            # Independent callers each ask for the same preparation and share one paid request.
            shared = await stack.enter_async_context(
                CoalescingBatcher(batcher, key=lambda prefix: prefix, max_keys=1, max_waiters=burst)
            )

            async def warmed(section):
                await shared.process(shared_text)
                return await ask(section)

            jobs = [warmed(section) for section in sections]
        else:
            raise ValueError("Unknown strategy")
        answers = await asyncio.gather(*jobs)
    return [*warmups, *answers]


def summarize(calls: list[Call], prices) -> dict:
    questions = [call for call in calls if call.kind == "question"]
    known = [call.tokens for call in calls if call.tokens is not None]
    firsts = [call.first_token for call in questions if call.first_token is not None]
    totals = {
        name: sum(getattr(t, name) for t in known) for name in ("ordinary", "read", "written", "output")
    }
    return {
        "correct": sum(call.outcome == "correct" for call in questions),
        "questions": len(questions),
        "requests": len(calls),
        # Missing usage is unknown spending, never zero.
        "unknown_usage": len(calls) - len(known),
        "tokens": {"input": totals["ordinary"] + totals["read"] + totals["written"], **totals},
        "cost_usd": sum(cost(tokens, prices) for tokens in known),
        "median_first_token_seconds": statistics.median(firsts) if firsts else None,
        "median_answer_seconds": statistics.median(call.finished for call in questions),
        # Subtract this to estimate a prewarm that finished before the questions arrived.
        "prewarm_seconds": sum(call.finished - call.started for call in calls if call.kind == "prewarm"),
        "total_seconds": max(call.finished for call in calls),
    }


def worst_case_cost(prices, *, repetitions: int, burst: int, rules: int, max_output_tokens: int) -> float:
    """Assume one token per byte, no cache reads and full outputs. The real cost is much lower."""
    text, _ = policy_text(random.Random(0), rules, secrets.token_hex(16))
    size = len(text.encode()) + 1_000
    requests = repetitions * (len(STRATEGIES) * burst + 1)
    return requests * (size * max(prices[:3]) + max_output_tokens * prices[3]) / 1_000_000


async def experiment(provider: Provider, prices, *, repetitions, burst, rules, seed, nonce, budget=None):
    trials, spent = [], 0.0
    for repetition in range(repetitions):
        order = list(STRATEGIES)
        random.Random(seed + repetition).shuffle(order)
        for strategy in order:
            # Every strategy sees the same rules and sections, under a fresh nonce.
            rng = random.Random(f"{seed}-{repetition}")
            calls = await trial(provider, strategy, rng, nonce, burst=burst, rules=rules)
            summary = summarize(calls, prices)
            trials.append(
                {
                    "repetition": repetition + 1,
                    "strategy": strategy,
                    **summary,
                    "calls": [asdict(call) for call in calls],
                }
            )
            spent += summary["cost_usd"]
            if budget is not None and (spent > budget or summary["unknown_usage"]):
                # Stop instead of spending on top of an unknown or exhausted budget.
                return trials, False
    return trials, True


class SimulatedProvider:
    """Stream answers for both APIs. One word counts as one token."""

    def __init__(self, provider: str):
        self.openai = provider == "openai"
        self.minimum = SIMULATION["minimum_prefix_tokens"][provider]
        self.ready_at: dict[str, float] = {}

    async def __call__(self, request: httpx2.Request) -> httpx2.Response:
        body = json.loads(request.content)
        if self.openai:
            prewarm = body["prompt_cache_options"]["prewarm"]
            prefix = body["input"][0]["content"][0]["text"]
            question = "" if prewarm else body["input"][1]["content"]
        else:
            prewarm = body["max_tokens"] == 0
            prefix, question = body["system"][0]["text"], body["messages"][0]["content"]
        clock = asyncio.get_running_loop().time
        size, ordinary, read, written = len(prefix.split()), len(question.split()), 0, 0
        if size < self.minimum:
            ordinary += size
        elif self.ready_at.get(prefix, float("inf")) <= clock():
            read = size
        else:
            written = size
        await asyncio.sleep(
            SIMULATION["network_seconds"]
            + (ordinary + written) * SIMULATION["seconds_per_uncached_token"]
            + read * SIMULATION["seconds_per_cached_token"]
        )
        # Claude documents that an entry is readable once the first response begins. The simulation
        # assumes the same for OpenAI, whose guide does not say.
        if written:
            self.ready_at.setdefault(prefix, clock())
        output = 0 if prewarm else SIMULATION["output_tokens"]
        if self.openai:
            details = {"cached_tokens": read, "cache_write_tokens": written}
            total = ordinary + read + written
            usage = {"input_tokens": total, "input_tokens_details": details, "output_tokens": output}
        else:
            cached = {"cache_read_input_tokens": read, "cache_creation_input_tokens": written}
            usage = {"input_tokens": ordinary, "output_tokens": output, **cached}
        if prewarm:
            return httpx2.Response(200, json={"usage": usage})
        section = question.split("section ")[1].split("?")[0]
        answer = prefix.split(f"section {section} is ")[1].split(".")[0]
        return httpx2.Response(200, content=self.stream(answer, usage, output))

    async def stream(self, answer: str, usage: dict, output: int):
        def line(event: dict) -> bytes:
            return f"data: {json.dumps(event)}\n\n".encode()

        if self.openai:
            yield line({"type": "response.created", "response": {}})
            yield line({"type": "response.output_item.added", "item": {"type": "message"}})
        else:
            yield line({"type": "message_start", "message": {"usage": usage | {"output_tokens": 1}}})
            yield line({"type": "content_block_start", "content_block": {"type": "text", "text": ""}})
        await asyncio.sleep(SIMULATION["seconds_per_output_token"])
        if self.openai:
            yield line({"type": "response.output_text.delta", "delta": answer})
        else:
            delta = {"type": "text_delta", "text": answer}
            yield line({"type": "content_block_delta", "delta": delta})
        await asyncio.sleep(SIMULATION["seconds_per_output_token"] * (output - 1))
        if self.openai:
            yield line({"type": "response.completed", "response": {"usage": usage}})
        else:
            delta = {"stop_reason": "end_turn"}
            yield line({"type": "message_delta", "delta": delta, "usage": {"output_tokens": output}})


class VirtualClockLoop(asyncio.SelectorEventLoop):
    """Jump to the next timer instead of sleeping. Use it only without sockets or threads."""

    def __init__(self):
        super().__init__()
        self._now = 0.0
        poll = self._selector.select

        def select(timeout=None):
            if timeout is None:
                raise RuntimeError("The simulation is waiting for something that can never happen")
            self._now += max(0.0, timeout)
            return poll(0)

        self._selector.select = select

    def time(self) -> float:
        return self._now


@asynccontextmanager
async def http_client(provider: str, live: bool):
    if not live:
        transport = httpx2.MockTransport(SimulatedProvider(provider))
        async with httpx2.AsyncClient(transport=transport, trust_env=False, timeout=None) as client:
            yield client
        return
    if provider == "openai":
        headers = {"Authorization": f"Bearer {os.environ['OPENAI_API_KEY']}"}
    else:
        headers = {"x-api-key": os.environ["ANTHROPIC_API_KEY"], "anthropic-version": "2026-10-21"}
    async with httpx2.AsyncClient(headers=headers, timeout=None) as client:
        yield client


async def run(args, prices) -> dict:
    counter = iter(range(1_000_000))
    nonce = (lambda: secrets.token_hex(16)) if args.live else (lambda: f"simulated-{next(counter)}")
    started = datetime.now(UTC).isoformat()
    async with http_client(args.provider, args.live) as http:
        provider = Provider(http, args.provider, args.model, args.max_output_tokens, args.timeout)
        trials, finished = await experiment(
            provider,
            prices,
            repetitions=args.repetitions,
            burst=args.burst,
            rules=args.rules,
            seed=args.seed,
            nonce=nonce,
            budget=args.max_cost if args.live else None,
        )
    settings = ("provider", "model", "repetitions", "burst", "rules", "seed", "max_output_tokens")
    return {
        "schema_version": 1,
        "evidence": "live" if args.live else "simulated",
        "started_at": started,
        "finished": finished,
        "settings": {name: getattr(args, name) for name in settings},
        "usd_per_million_tokens": dict(zip(("input", "read", "write", "output"), prices, strict=True)),
        "simulation": None if args.live else SIMULATION,
        "trials": trials,
    }


def show(report: dict) -> None:
    print(f"{report['evidence']} {report['settings']['model']}, medians over repetitions")
    print("strategy | correct | input | read | written | output | USD | first token s | total s")
    for strategy in STRATEGIES:
        rows = [row for row in report["trials"] if row["strategy"] == strategy]
        if not rows:
            continue
        tokens = {
            name: statistics.median(row["tokens"][name] for row in rows)
            for name in ("input", "read", "written", "output")
        }
        firsts = [row["median_first_token_seconds"] for row in rows]
        first = "unknown" if None in firsts else f"{statistics.median(firsts):.2f}"
        print(
            f"{strategy} | {sum(r['correct'] for r in rows)}/{sum(r['questions'] for r in rows)}",
            *(f"{value:g}" for value in tokens.values()),
            f"{statistics.median(row['cost_usd'] for row in rows):.5f}",
            first,
            f"{statistics.median(row['total_seconds'] for row in rows):.2f}",
            sep=" | ",
        )
    if not report["finished"]:
        print("Stopped early: the cost limit was reached or a request did not report its usage.")


def main(argv=None) -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--provider", choices=URLS, required=True)
    parser.add_argument("--model", help="defaults to a priced model of the provider")
    parser.add_argument("--prices", type=float, nargs=4, metavar=("INPUT", "READ", "WRITE", "OUTPUT"))
    parser.add_argument("--output", type=Path, required=True)
    parser.add_argument("--repetitions", type=int, default=3)
    parser.add_argument("--burst", type=int, default=8, help="questions that arrive together")
    parser.add_argument("--rules", type=int, default=400, help="lines in the shared document")
    parser.add_argument("--seed", type=int, default=2027)
    parser.add_argument("--max-output-tokens", type=int, default=1024)
    parser.add_argument("--timeout", type=float, default=120)
    parser.add_argument("--live", action="store_true", help="send paid requests")
    parser.add_argument("--max-cost", type=float, help="USD, required with --live")
    args = parser.parse_args(argv)
    args.model = args.model or DEFAULT_MODELS[args.provider]
    if min(args.repetitions, args.burst, args.max_output_tokens) < 1 or not args.burst <= args.rules <= 5_000:
        parser.error("counts must be positive, with burst <= rules <= 5000")
    if args.output.exists():
        parser.error("use a new output file for each run")
    prices = tuple(args.prices) if args.prices else PRICES.get(args.model)
    if prices is None:
        parser.error("pass --prices for a model without a built-in price")
    if min(prices) < 0:
        parser.error("prices must not be negative")
    if args.live:
        worst = worst_case_cost(
            prices,
            repetitions=args.repetitions,
            burst=args.burst,
            rules=args.rules,
            max_output_tokens=args.max_output_tokens,
        )
        if args.max_cost is None or not 0 < worst <= args.max_cost:
            parser.error(f"--live needs --max-cost of at least the worst case, {worst:.2f} USD")
        key = "OPENAI_API_KEY" if args.provider == "openai" else "ANTHROPIC_API_KEY"
        if not os.environ.get(key):
            parser.error(f"set {key}")
    with asyncio.Runner(loop_factory=None if args.live else VirtualClockLoop) as runner:
        report = runner.run(run(args, prices))
    report["environment"] = metadata()
    args.output.parent.mkdir(parents=True, exist_ok=True)
    with args.output.open("x", encoding="utf-8") as output:
        output.write(json.dumps(report, indent=2, allow_nan=False) + "\n")
    show(report)


if __name__ == "__main__":
    main()
