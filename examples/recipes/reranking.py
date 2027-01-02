"""One hosted request per query, or batch independent pairs on a local scorer."""

from __future__ import annotations

import asyncio
import math
from contextvars import Context
from dataclasses import dataclass, field
from typing import TYPE_CHECKING

from async_batcher import AsyncBatcher
from examples.recipes.support import unique_json_fields

if TYPE_CHECKING:
    from collections.abc import Awaitable, Callable

    import httpx2


@dataclass(frozen=True, slots=True)
class Candidate:
    scope: str
    id: str
    text: str = field(repr=False)


@dataclass(frozen=True, slots=True)
class RerankRequest:
    scope: str
    query: str = field(repr=False)
    candidates: tuple[Candidate, ...] = field(repr=False)
    top_k: int


@dataclass(frozen=True, slots=True)
class RankedDocument:
    id: str
    score: float


def _required(value: str) -> None:
    if not isinstance(value, str) or not value.strip():
        raise ValueError("Expected a nonblank string")


def _pair_count(request: RerankRequest, scope: str) -> int:
    if not isinstance(request, RerankRequest):
        raise TypeError("Expected a RerankRequest")
    if request.scope != scope:
        raise PermissionError("Query outside configured scope")
    _required(request.query)
    docs = request.candidates
    if not isinstance(docs, tuple) or not 1 <= len(docs) <= 1000:
        raise ValueError("Expected a tuple of 1 to 1000 candidates")
    if type(request.top_k) is not int or not 1 <= request.top_k <= len(docs):
        raise ValueError("top_k must be between 1 and the number of candidates")
    size = len(request.query.encode())
    seen = set()
    for doc in docs:
        if not isinstance(doc, Candidate):
            raise TypeError("Expected a Candidate")
        if doc.scope != scope:
            raise PermissionError("Candidate outside configured scope")
        _required(doc.id)
        _required(doc.text)
        if doc.id in seen:
            raise ValueError("Duplicate candidate ID")
        seen.add(doc.id)
        size += len(doc.text.encode())
        if size > 256 * 1024:
            raise ValueError("Query and candidate text exceed this recipe's 256 KiB limit")
    return len(docs)


def _score(value: object) -> float:
    if isinstance(value, int | float) and not isinstance(value, bool):
        try:
            if math.isfinite(value):
                return float(value)
        except OverflowError:
            pass
    raise ValueError("Expected a finite numeric score")


def _reject_constant(_value: str):
    raise ValueError("Invalid JSON number")


class CohereReranker:
    """Share one dedicated, caller-owned Cohere client within an authorized scope."""

    def __init__(self, client: httpx2.AsyncClient, *, scope: str, model: str, concurrency: int = 2):
        _required(scope)
        _required(model)
        if type(concurrency) is not int or concurrency < 1:
            raise ValueError("concurrency must be a positive integer")
        self._client, self._scope, self._model = client, scope, model
        self._slots = asyncio.Semaphore(concurrency)

    async def rerank(self, request: RerankRequest) -> tuple[RankedDocument, ...]:
        _pair_count(request, self._scope)
        async with self._slots:
            response = await self._client.post(
                "https://api.cohere.com/v2/rerank",
                json={
                    "model": self._model,
                    "query": request.query,
                    "documents": [doc.text for doc in request.candidates],
                    "top_n": request.top_k,
                },
                follow_redirects=False,
            )
        response.raise_for_status()
        try:
            data = response.json(object_pairs_hook=unique_json_fields, parse_constant=_reject_constant)
        except (ValueError, RecursionError):
            raise ValueError("Invalid Cohere JSON response") from None
        rows = data.get("results") if isinstance(data, dict) else None
        if not isinstance(rows, list) or len(rows) != request.top_k:
            raise ValueError("Expected top_k Cohere results")
        ranked: list[RankedDocument] = []
        seen = set()
        for row in rows:
            index = row.get("index") if isinstance(row, dict) else None
            if type(index) is not int or not 0 <= index < len(request.candidates) or index in seen:
                raise ValueError("Invalid or duplicate Cohere index")
            seen.add(index)
            score = _score(row.get("relevance_score"))
            if not 0 <= score <= 1 or (ranked and score > ranked[-1].score):
                raise ValueError("Expected descending Cohere scores in [0, 1]")
            ranked.append(RankedDocument(request.candidates[index].id, score))
        return tuple(ranked)


def pair_batcher(
    score_pairs: Callable[[list[tuple[str, str]]], Awaitable[list[float]]],
    *,
    scope: str,
    max_pairs: int = 64,
    max_queue_time: float = 0.005,
) -> AsyncBatcher[RerankRequest, tuple[RankedDocument, ...]]:
    """Score independent pairs together, but rank only within each caller's slice."""
    _required(scope)
    if type(max_pairs) is not int or max_pairs < 1:
        raise ValueError("max_pairs must be a positive integer")

    async def process(requests: list[RerankRequest]) -> list[tuple[RankedDocument, ...] | ValueError]:
        pairs = [(r.query, doc.text) for r in requests for doc in r.candidates]
        expected = len(pairs)
        scores = await score_pairs(pairs)
        if not isinstance(scores, list) or len(scores) != expected:
            raise ValueError("Expected one score per pair in input order")
        results: list[tuple[RankedDocument, ...] | ValueError] = []
        start = 0
        for request in requests:
            end = start + len(request.candidates)
            try:
                ranked = [
                    RankedDocument(doc.id, _score(score))
                    for doc, score in zip(request.candidates, scores[start:end], strict=True)
                ]
                ranked.sort(key=lambda hit: hit.score, reverse=True)
                results.append(tuple(ranked[: request.top_k]))
            except ValueError as error:
                results.append(error)
            start = end
        return results

    return AsyncBatcher.from_callable(
        process,
        item_cost=lambda request: _pair_count(request, scope),
        max_batch_cost=max_pairs,
        max_batch_size=8,
        max_queue_size=32,
        max_queue_time=max_queue_time,
        concurrency=1,
        processor_context=Context(),
        log_exceptions=False,
        discard_cancelled=True,
    )


async def main() -> None:
    import httpx2

    docs = (Candidate("demo", "a", "train timetable"), Candidate("demo", "b", "bus routes"))
    bus = RerankRequest("demo", "bus", docs, 1)
    train = RerankRequest("demo", "train", docs, 1)

    async def mock_cohere(_request):
        return httpx2.Response(200, json={"results": [{"index": 1, "relevance_score": 0.9}]})

    async with httpx2.AsyncClient(transport=httpx2.MockTransport(mock_cohere)) as client:
        hosted = CohereReranker(client, scope="demo", model="mock")
        print("Mock Cohere", await hosted.rerank(bus))

    async def keyword_scores(pairs):
        return [float(query in text.split()) for query, text in pairs]

    async with pair_batcher(keyword_scores, scope="demo", max_pairs=4) as local:
        print("Local keywords", await asyncio.gather(local.process(bus), local.process(train)))


if __name__ == "__main__":
    asyncio.run(main())
