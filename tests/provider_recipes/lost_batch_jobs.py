"""Kill real worker processes around a simulated batch create, then measure what a lookup finds.

Run ``python -m tests.provider_recipes.lost_batch_jobs`` from the repository root. Every provider
reply is simulated on localhost. Nothing here measures a hosted provider.
"""

from __future__ import annotations

import argparse
import asyncio
import json
import os
import signal
import subprocess
import sys
import tempfile
import threading
import time
from contextlib import asynccontextmanager
from datetime import UTC, datetime
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path
from urllib.parse import parse_qs, urlsplit

import anthropic
import httpx2
import openai
from examples.recipes.claude_batch_jobs import ClaudeBatchJobs
from examples.recipes.durable_jobs import DurableJobs, JobIdentity, Row
from examples.recipes.gemini_batch_jobs import GeminiBatchJobs
from examples.recipes.openai_batch_jobs import OpenAIBatchJobs

ROOT = Path(__file__).resolve().parents[2]
IDENTITIES = {
    "openai": JobIdentity("openai:proj_test", "test-model", "v1"),
    "claude": JobIdentity("anthropic:test", "test-model", "v1"),
    "gemini": JobIdentity("gemini:test", "test-model", "v1"),
}
BODIES = {
    "openai": {"model": "test-model", "input": "private text", "max_output_tokens": 64},
    "claude": {
        "model": "test-model",
        "max_tokens": 64,
        "messages": [{"role": "user", "content": "private text"}],
    },
    "gemini": {"contents": [{"role": "user", "parts": [{"text": "private text"}]}]},
}


def rows(name, count=2):
    return tuple(Row(f"row-{index}", json.dumps(BODIES[name])) for index in range(count))


class Simulator:
    """Serve the documented create, list, retrieve and result routes of three providers."""

    def __init__(self):
        self.jobs = []  # Oldest first. Listings return the newest first.
        self.files = {}
        self.creates = 0
        self.requests = []
        self.on_create = "reply"  # Or "lose", "kill_after", "kill_before".
        self.hidden_listings = 0  # Listings that do not show a new job yet.
        self.page_limit = 1000
        self.worker = None
        self.worker_ready = threading.Event()
        self._lock = threading.Lock()

    def __enter__(self):
        simulator = self

        class Handler(BaseHTTPRequestHandler):
            def log_message(self, *args):
                pass

            def do_GET(self):
                self.answer(None)

            def do_POST(self):
                self.answer(self.rfile.read(int(self.headers["Content-Length"])))

            def answer(self, body):
                with simulator._lock:
                    value = simulator.handle(self.path, body)
                if value is None:  # The connection closes without a reply.
                    self.close_connection = True
                    return
                data = value if type(value) is bytes else json.dumps(value).encode()
                self.send_response(200 if value != {} else 404)
                self.send_header("Content-Type", "application/json")
                self.send_header("Content-Length", str(len(data)))
                self.end_headers()
                self.wfile.write(data)

        self._server = ThreadingHTTPServer(("127.0.0.1", 0), Handler)
        self.url = f"http://127.0.0.1:{self._server.server_port}"
        self._thread = threading.Thread(target=self._server.serve_forever, args=(0.01,))
        self._thread.start()
        return self

    def __exit__(self, *exc):
        self._server.shutdown()
        self._server.server_close()
        self._thread.join()

    def handle(self, target, body):
        url = urlsplit(target)
        path, query = url.path, {key: value[0] for key, value in parse_qs(url.query).items()}
        self.requests.append(("GET" if body is None else "POST", path))
        if path == "/v1/files":
            # The recipe uploads one JSONL part. Its lines are the only ones that start with a brace.
            lines = [line.rstrip(b"\r") for line in body.split(b"\n") if line.startswith(b"{")]
            file_id = f"file-{len(self.files)}"
            self.files[file_id] = b"".join(line + b"\n" for line in lines)
            return {"id": file_id, "object": "file", "purpose": "batch"}
        if path.startswith("/v1/files/"):
            return self.files[path.split("/")[3]]
        if body is not None:
            return self._create(path, json.loads(body))
        if path in ("/v1/batches", "/v1/messages/batches", "/v1beta/batches"):
            return self._list(path, query)
        if path.endswith("/results"):
            return self._job(path.split("/")[-2])["lines"]
        return self._show(self._job(path.split("/")[-1]))

    def _create(self, path, body):
        self.creates += 1
        if self.on_create == "kill_before":
            return self._kill()
        kind = {"/v1/batches": "openai", "/v1/messages/batches": "claude"}.get(path, "gemini")
        job = self.add(kind, body)
        job["hidden"] = self.hidden_listings
        if self.on_create == "kill_after":
            return self._kill()
        return None if self.on_create == "lose" else self._show(job)

    def _kill(self):
        assert self.worker_ready.wait(30)
        self.worker.kill()  # SIGKILL. The worker cannot run any cleanup.
        self.worker.wait(30)

    def add(self, kind, body, *, created=None):
        job = {
            "kind": kind,
            "id": f"{kind}_{len(self.jobs)}",
            "body": body,
            "created": time.time() if created is None else created,
            "state": "running",
            "hidden": 0,
            "lines": b"",
        }
        self.jobs.append(job)
        return job

    def add_unrelated(self, kind, count, *, size=2, created=None, state="running"):
        """Add jobs from other applications that share the account."""
        for index in range(count):
            other = f"{index:032x}"
            body = {
                "openai": {"input_file_id": "file-x", "metadata": {"attempt_id": other}},
                "claude": {"requests": [{"custom_id": f"{other}_{i}"} for i in range(size)]},
                "gemini": {"batch": {"displayName": other}},
            }[kind]
            job = self.add(kind, body, created=created)
            if state == "ended":
                self.finish(job)

    def finish(self, job):
        job["state"] = "ended"
        if job["kind"] == "claude":
            message = {
                "id": "msg_1",
                "type": "message",
                "role": "assistant",
                "model": "test-model",
                "content": [{"type": "text", "text": "answer"}],
                "stop_reason": "end_turn",
                "usage": {"input_tokens": 1, "output_tokens": 1},
            }
            job["lines"] = b"".join(
                json.dumps(
                    {"custom_id": r["custom_id"], "result": {"type": "succeeded", "message": message}}
                ).encode()
                + b"\n"
                for r in reversed(job["body"]["requests"])
            )

    def _job(self, job_id):
        return next(job for job in self.jobs if job["id"] == job_id)

    def _show(self, job):
        ended = job["state"] == "ended"
        if job["kind"] == "openai":
            return {
                "endpoint": "/v1/responses",
                "completion_window": "24h",
                **job["body"],
                "id": job["id"],
                "object": "batch",
                "created_at": int(job["created"]),  # OpenAI reports whole seconds.
                "status": "in_progress",
            }
        if job["kind"] == "claude":
            size = len(job["body"]["requests"])
            stamp = datetime.fromtimestamp(job["created"], UTC).isoformat()
            return {
                "id": job["id"],
                "type": "message_batch",
                "processing_status": "ended" if ended else "in_progress",
                "request_counts": {
                    "processing": 0 if ended else size,
                    "succeeded": size if ended else 0,
                    "errored": 0,
                    "canceled": 0,
                    "expired": 0,
                },
                "created_at": stamp,
                "expires_at": stamp,
                "archived_at": None,
                "results_url": f"{self.url}/v1/messages/batches/{job['id']}/results" if ended else None,
            }
        batch = job["body"]["batch"]
        requests = batch.get("inputConfig", {}).get("requests", {}).get("requests", [])
        metadata = {
            "displayName": batch["displayName"],
            "model": "models/test-model",
            "state": "BATCH_STATE_SUCCEEDED" if ended else "BATCH_STATE_RUNNING",
            "createTime": datetime.fromtimestamp(job["created"], UTC).isoformat(),
            "batchStats": {"requestCount": str(len(requests))},
        }
        shown = {"name": f"batches/{job['id']}", "metadata": metadata}
        if ended:
            answer = {"candidates": [{"finishReason": "STOP", "content": {"parts": [{"text": "answer"}]}}]}
            results = [{"response": answer, "metadata": r["metadata"]} for r in requests]
            shown |= {"done": True, "response": {"inlinedResponses": {"inlinedResponses": results}}}
        return shown

    def _list(self, path, query):
        cursor = query.get("after") or query.get("after_id") or query.get("pageToken")
        limit = min(int(query.get("limit") or query.get("pageSize")), self.page_limit)
        visible = []
        for job in reversed(self.jobs):
            if job["hidden"] > 0:
                job["hidden"] -= cursor is None
            else:
                visible.append(job)
        start = [job["id"] for job in visible].index(cursor) + 1 if cursor else 0
        page = visible[start : start + limit]
        more = start + limit < len(visible)
        data = [self._show(job) for job in page]
        if path.startswith("/v1beta"):
            return {"operations": data} | ({"nextPageToken": page[-1]["id"]} if more else {})
        ends = {"first_id": page[0]["id"], "last_id": page[-1]["id"]} if page else {}
        return {"object": "list", "data": data, "has_more": more, **ends}


@asynccontextmanager
async def connect(name, url):
    """Open the real client of each recipe against the simulator."""
    async with httpx2.AsyncClient(
        trust_env=False, base_url=url if name == "gemini" else "", headers={"x-goog-api-key": "offline"}
    ) as http:
        if name == "openai":
            yield OpenAIBatchJobs(
                openai.AsyncOpenAI(
                    api_key="offline", base_url=f"{url}/v1", http_client=http, project="proj_test"
                )
            )
        elif name == "claude":
            yield ClaudeBatchJobs(
                anthropic.AsyncAnthropic(api_key="offline", base_url=url, http_client=http),
                workspace="test",
            )
        else:
            yield GeminiBatchJobs(http, project="test")


async def submit(name, url, path, job_id="job", *, exit_after_reply=False):
    async with connect(name, url) as provider:
        if exit_after_reply:
            create = provider.submit

            async def submit_and_die(attempt):
                await create(attempt)
                os.kill(os.getpid(), getattr(signal, "SIGKILL", signal.SIGTERM))

            provider.submit = submit_and_die
        return await DurableJobs(path).submit(job_id, IDENTITIES[name], rows(name), provider)


def crash(simulator, name, path, job_id="job", *, stage="kill_after"):
    """Submit from another process that dies around the create call, and return its exit code."""
    simulator.on_create = "reply" if stage == "after_reply" else stage
    simulator.worker_ready.clear()
    simulator.worker = subprocess.Popen(
        [sys.executable, "-m", __spec__.name, "--worker", name, simulator.url, str(path), job_id, stage],
        cwd=ROOT,
    )
    simulator.worker_ready.set()
    try:
        return simulator.worker.wait(60)
    finally:
        simulator.worker.kill()
        simulator.on_create = "reply"


async def lose_reply(simulator, name, path, job_id="job"):
    """Lose only the reply, which leaves the same journal state as a crash but runs faster."""
    simulator.on_create = "lose"
    try:
        await submit(name, simulator.url, path, job_id)
    except Exception:
        return
    finally:
        simulator.on_create = "reply"
    raise AssertionError("The create reply was not lost")


async def find(simulator, name, path, job_id="job"):
    """Return the lookup, its local duration and the number of requests it needed."""
    async with connect(name, simulator.url) as provider:
        before, started = len(simulator.requests), time.perf_counter()
        lookup = await DurableJobs(path).find(job_id, provider)
        return lookup, time.perf_counter() - started, len(simulator.requests) - before


def _summary(results, expected):
    return {
        "trials": len(results),
        "one_match": sum(lookup.remote_id is not None for lookup, *_ in results),
        "correct": sum(lookup.remote_id == job for (lookup, *_), job in zip(results, expected, strict=True)),
        "matches": [len(lookup.matches) for lookup, *_ in results][0],
        "possible": [len(lookup.possible) for lookup, *_ in results][0],
        "complete": all(lookup.complete for lookup, *_ in results),
        "requests": max(requests for *_, requests in results),
        "median_ms": round(sorted(seconds for _, seconds, _ in results)[len(results) // 2] * 1000, 1),
    }


def _remote(name, job):
    return f"batches/{job['id']}" if name == "gemini" else job["id"]


async def measure(name, trials, directory):
    report = {}

    async def scenario(label, prepare, *, count=trials, check=True):
        results, expected = [], []
        for index in range(count):
            with Simulator() as simulator:
                path = directory / f"{name}-{label}-{index}.sqlite"
                job = await prepare(simulator, path)
                results.append(await find(simulator, name, path))
                expected.append(_remote(name, job) if job and check else None)
        report[label] = _summary(results, expected)

    early = []

    async def killed(simulator, path):
        code = await asyncio.to_thread(crash, simulator, name, path)
        assert code != 0 and simulator.creates == 1
        recorded = (await asyncio.to_thread(DurableJobs(path)._read, "job"))[-1].recorded_at
        job = simulator.jobs[-1]
        created = int(job["created"]) if name == "openai" else job["created"]
        early.append(created < recorded)
        return job

    async def killed_then_ended(simulator, path):
        job = await killed(simulator, path)
        simulator.finish(job)
        return job

    async def never_created(simulator, path):
        await asyncio.to_thread(crash, simulator, name, path, stage="kill_before")

    async def similar(simulator, path):
        # Another lost job with identical rows, from the same application and at the same time.
        await lose_reply(simulator, name, path, "twin")
        await lose_reply(simulator, name, path)
        for job in simulator.jobs:
            simulator.finish(job)
        return simulator.jobs[-1]

    async def duplicated(simulator, path):
        await lose_reply(simulator, name, path)
        simulator.add(name, simulator.jobs[-1]["body"])
        for job in simulator.jobs:
            simulator.finish(job)

    async def busy(simulator, path):
        await lose_reply(simulator, name, path)
        job = simulator.jobs[-1]
        simulator.finish(job)
        simulator.add_unrelated(name, 2500, state="ended", size=3)
        return job

    async def same_size(simulator, path):
        await lose_reply(simulator, name, path)
        job = simulator.jobs[-1]
        simulator.finish(job)
        simulator.add_unrelated(name, 100, state="ended")
        return job

    async def delayed(simulator, path):
        simulator.hidden_listings = 1
        await lose_reply(simulator, name, path)
        simulator.finish(simulator.jobs[-1])

    await scenario("killed, job running", killed)
    await scenario("killed, job ended", killed_then_ended)
    await scenario("killed before the create", never_created)
    await scenario("two identical lost jobs", similar, count=3)
    await scenario("same attempt created twice", duplicated, count=3)
    await scenario("2,500 newer unrelated jobs", busy, count=3)
    await scenario("100 newer jobs of the same size", same_size, count=3)
    await scenario("listing does not show it yet", delayed, count=3)
    report["created_before_intent"] = f"{sum(early)}/{len(early)}"
    return report


async def main(names, trials):
    with tempfile.TemporaryDirectory() as directory:
        report = {name: await measure(name, trials, Path(directory)) for name in names}
    print(json.dumps(report, indent=2))


if __name__ == "__main__":
    if sys.argv[1:2] == ["--worker"]:
        worker_name, worker_url, journal, worker_job, worker_stage = sys.argv[2:]
        asyncio.run(
            submit(
                worker_name,
                worker_url,
                Path(journal),
                worker_job,
                exit_after_reply=worker_stage == "after_reply",
            )
        )
    else:
        parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
        parser.add_argument("--trials", type=int, default=10)
        parser.add_argument("--provider", choices=IDENTITIES, action="append")
        options = parser.parse_args()
        asyncio.run(main(options.provider or IDENTITIES, options.trials))
