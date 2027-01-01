from __future__ import annotations

import asyncio
import json
from dataclasses import replace

import pytest

httpx2 = pytest.importorskip("httpx2")

from examples.recipes.reranking import (  # noqa: E402
    Candidate,
    CohereReranker,
    RankedDocument,
    RerankRequest,
    main,
    pair_batcher,
)

pytestmark = pytest.mark.asyncio

A = Candidate("docs", "a", "first")
B = Candidate("docs", "b", "second")
C = Candidate("docs", "c", "third")
ONE = RerankRequest("docs", "one", (A, B), 1)
TWO = RerankRequest("docs", "two", (B, C, A), 2)


def hit(index=0, score=0.8):
    return {"index": index, "relevance_score": score}


async def test_two_queries_finish_in_reverse_order():
    first_started, second_done = asyncio.Event(), asyncio.Event()

    async def respond(request):
        assert request.method == "POST"
        assert str(request.url) == "https://api.cohere.com/v2/rerank"
        assert request.headers["authorization"] == "Bearer mock"
        body = json.loads(request.content)
        if body["query"] == "one":
            assert body == {"model": "m", "query": "one", "documents": ["first", "second"], "top_n": 1}
            first_started.set()
            await second_done.wait()
            return httpx2.Response(200, json={"results": [hit(1)]})
        await first_started.wait()
        assert body == {"model": "m", "query": "two", "documents": ["second", "third", "first"], "top_n": 2}
        second_done.set()
        return httpx2.Response(200, json={"results": [hit(1), hit(0, 0.1)]})

    async with httpx2.AsyncClient(
        transport=httpx2.MockTransport(respond), headers={"Authorization": "Bearer mock"}
    ) as client:
        hosted = CohereReranker(client, scope="docs", model="m")
        async with asyncio.timeout(5):
            first, second = await asyncio.gather(hosted.rerank(ONE), hosted.rerank(TWO))
        assert first == (RankedDocument("b", 0.8),)
        assert second == (RankedDocument("c", 0.8), RankedDocument("b", 0.1))
        assert not client.is_closed


@pytest.mark.parametrize("status", [307, 401, 429])
async def test_bounded_slots_released_on_http_error_and_no_redirects(status):
    started, waiting = asyncio.Event(), asyncio.Event()
    calls = []

    async def respond(request):
        calls.append(json.loads(request.content)["query"])
        if calls[-1] == "one":
            started.set()
            await waiting.wait()
            assert calls == ["one"]
            return httpx2.Response(status, headers={"Location": "https://example.invalid/"})
        return httpx2.Response(200, json={"results": [hit(), hit(2)]})

    async with httpx2.AsyncClient(transport=httpx2.MockTransport(respond), follow_redirects=True) as client:
        hosted = CohereReranker(client, scope="docs", model="m", concurrency=1)

        async def submit_second():
            await started.wait()
            waiting.set()
            return await hosted.rerank(TWO)

        async with asyncio.timeout(5):
            error, result = await asyncio.gather(hosted.rerank(ONE), submit_second(), return_exceptions=True)
        assert isinstance(error, httpx2.HTTPStatusError)
        assert error.response.status_code == status
        assert result == (RankedDocument("b", 0.8), RankedDocument("a", 0.8))
        assert calls == ["one", "two"]


@pytest.mark.parametrize(
    "results",
    [
        [],
        [hit()],
        [hit(), hit(1), hit(2)],
        [hit(), hit()],
        [hit(), None],
        [hit(), hit(True)],
        [hit(), hit(-1)],
        [hit(), hit(3)],
        [hit(), {"index": 1}],
        [hit(), hit(1, True)],
        [hit(), hit(1, "0.5")],
        [hit(), hit(1, -0.1)],
        [hit(1, 1.1), hit()],
        [hit(), hit(1, 0.9)],
        b'{"results":[{"index":0,"index":1,"relevance_score":0.9},{"index":2,"relevance_score":0.5}]}',
        b'{"results":[{"index":0,"relevance_score":NaN},{"index":2,"relevance_score":0.5}]}',
    ],
)
async def test_invalid_cohere_results(results):
    async def respond(_request):
        if isinstance(results, bytes):
            return httpx2.Response(200, content=results)
        return httpx2.Response(200, json={"results": results})

    async with httpx2.AsyncClient(transport=httpx2.MockTransport(respond)) as client:
        with pytest.raises(ValueError):
            await CohereReranker(client, scope="docs", model="m").rerank(TWO)


@pytest.mark.parametrize(
    ("request_row", "error"),
    [
        (None, TypeError),
        (replace(ONE, candidates=(A, "wrong")), TypeError),
        (replace(ONE, scope="other"), PermissionError),
        (replace(ONE, candidates=(A, replace(B, scope="other"))), PermissionError),
        (replace(ONE, candidates=(A, A)), ValueError),
        (replace(ONE, candidates=()), ValueError),
        (replace(ONE, candidates=[A, B]), ValueError),
        (replace(ONE, top_k=True), ValueError),
        (replace(ONE, top_k=0), ValueError),
        (replace(ONE, top_k=3), ValueError),
        (replace(ONE, query=" "), ValueError),
        (replace(ONE, query="é" * 131072), ValueError),
    ],
)
async def test_reject_before_submission(request_row, error):
    async def unexpected(_):
        pytest.fail("Invalid or unauthorized input reached backend")

    async with httpx2.AsyncClient(transport=httpx2.MockTransport(unexpected)) as client:
        with pytest.raises(error):
            await CohereReranker(client, scope="docs", model="m").rerank(request_row)
    async with pair_batcher(unexpected, scope="docs") as local:
        with pytest.raises(error):
            await local.process(request_row)


@pytest.mark.parametrize(
    ("scores", "first_ok", "second_ok"),
    [
        ([-1, 1, 9, 8, 9], True, True),
        ([float("inf"), 1, 9, 8, 9], False, True),
        ([0, 1, 9, 8, 10**400], True, False),
        ([1], False, False),
    ],
)
async def test_local_pairs_regroup_by_query_and_preserve_ties(scores, first_ok, second_ok):
    calls = []

    async def score_pairs(pairs):
        calls.append(pairs)
        return scores

    async with pair_batcher(score_pairs, scope="docs", max_pairs=5, max_queue_time=60) as local:
        async with asyncio.timeout(5):
            first, second = await asyncio.gather(
                local.process(ONE), local.process(TWO), return_exceptions=True
            )
        assert calls == [
            [("one", "first"), ("one", "second"), ("two", "second"), ("two", "third"), ("two", "first")]
        ]
    if first_ok:
        assert first == (RankedDocument("b", 1.0),)
    else:
        assert isinstance(first, ValueError)
    if second_ok:
        assert second == (RankedDocument("b", 9.0), RankedDocument("a", 9.0))
    else:
        assert isinstance(second, ValueError)


async def test_pair_limit_rejects_oversize_query_without_splitting():
    async def unexpected(_):
        pytest.fail("Oversize query reached scorer")

    async with pair_batcher(unexpected, scope="docs", max_pairs=2) as local:
        with pytest.raises(ValueError, match="max_batch_cost"):
            await local.process(TWO)


async def test_keyless_demo(capsys):
    await main()
    output = capsys.readouterr().out
    assert "Mock Cohere" in output and "Local keywords" in output
