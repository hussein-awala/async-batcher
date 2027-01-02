from __future__ import annotations

import asyncio
from contextvars import ContextVar
from dataclasses import replace
from unittest.mock import AsyncMock, call

import pytest
import pytest_asyncio
from async_batcher import Capacity, GroupLimitError, QueueFullException
from tests.core_helpers import wait_until

pytest.importorskip("qdrant_client")

from async_batcher.qdrant import (  # noqa: E402
    Hit,
    Hybrid,
    Search,
    TextSearch,
    retrieval_groups,
    text_retrieval_groups,
)
from qdrant_client import AsyncQdrantClient, QdrantClient  # noqa: E402
from qdrant_client.http import models  # noqa: E402

ROW = Search("north", "current", (1,), 1)


async def encode(inputs):
    return [(float(tokens.count(1)), float(tokens.count(2))) for tokens in inputs]


@pytest_asyncio.fixture
async def client():
    db = AsyncQdrantClient(":memory:")
    try:
        await db.create_collection(
            collection_name="manuals",
            vectors_config=models.VectorParams(size=2, distance=models.Distance.DOT),
        )
        await db.upsert(
            collection_name="manuals",
            points=[
                models.PointStruct(
                    id=100 * s + 10 * c + i,
                    vector=vector,
                    payload={"scope": scope, "catalog": catalog, "body": "private"},
                )
                for s, scope in enumerate(("north", "south"))
                for c, catalog in enumerate(("current", "archive"))
                for i, vector in enumerate(([1.0, 0.0], [0.5, 0.75]))
            ],
        )
        yield db
    finally:
        await db.close()


def groups(client, embed_many=encode, **kwargs):
    return retrieval_groups(
        client=client, collection="manuals", embed_many=embed_many, dimensions=2, **kwargs
    )


def text_groups(client, embed_many, **kwargs):
    return text_retrieval_groups(
        client=client, collection="manuals", embed_many=embed_many, dimensions=2, **kwargs
    )


@pytest.mark.asyncio
async def test_exact_text_deduplication_preserves_query_positions_filters_and_scope_isolation(client):
    encoded = []

    async def embed_queries(texts: list[str]) -> list[list[float]]:
        encoded.append(texts.copy())
        vectors = [[1.0, 0.0] if text == "café" else [0.0, 1.0] for text in texts]
        texts.clear()  # The encoder may consume its list. Keep the original mapping intact.
        return vectors

    rows = [
        TextSearch(scope, catalog, text, limit)
        for catalog, text, limit in (
            ("current", "café", 1),
            ("archive", "cafe\u0301", 1),
            ("archive", "café", 2),
            ("current", " café", 1),
        )
        for scope in ("north", "south")
    ]
    async with text_groups(client, embed_queries, max_batch_size=4, max_queue_time=60) as grouped:
        async with asyncio.timeout(5):
            results = await asyncio.gather(*(grouped.process(row) for row in rows))
    assert encoded == [["café", "cafe\u0301", " café"]] * 2
    assert [[hit.id for hit in hits] for hits in results] == [
        [0],
        [100],
        [11],
        [111],
        [10, 11],
        [110, 111],
        [1],
        [101],
    ]


@pytest.mark.asyncio
async def test_utf8_bytes_are_charged_before_deduplication(client):
    encoder = AsyncMock(side_effect=lambda texts: [[1.0, 0.0] for _ in texts])
    # The repeated two-byte text fills the first request. The next three-byte
    # text starts a new request because two single-byte inputs already fit.
    rows = [TextSearch("north", "current", text, 1) for text in ("é", "é", "a", "b", "€", "c", "😀")]
    async with text_groups(client, encoder, max_batch_bytes=4, max_queue_time=60) as grouped:
        async with asyncio.timeout(5):
            results = await asyncio.gather(*(grouped.process(row) for row in rows))
    assert encoder.await_args_list == [call(["é"]), call(["a", "b"]), call(["€", "c"]), call(["😀"])]
    assert results == [(Hit(0, 1.0),)] * len(rows)


@pytest.mark.parametrize("options", [{"max_batch_bytes": 0}, {"max_input_bytes": True}])
def test_invalid_text_budgets(options):
    with pytest.raises(ValueError):
        text_groups(AsyncMock(), AsyncMock(), **options)


@pytest.mark.asyncio
async def test_invalid_text_and_wrong_row_types_fail_before_group_allocation():
    encoder = AsyncMock()
    row = TextSearch("north", "current", "private query", 1)
    assert row.text not in repr(row)
    async with text_groups(AsyncMock(), encoder, max_input_bytes=5, max_batch_bytes=3) as grouped:
        with pytest.raises(TypeError, match="TextSearch"):
            await grouped.process(ROW)
        for bad in (None, b"x", (1,), "", " \n", "\ud800", "long", "éé"):
            with pytest.raises(ValueError):
                await grouped.process(replace(row, text=bad))
        assert grouped.group_count == grouped.pending_items == 0
    async with groups(AsyncMock(), encoder) as tokens:
        with pytest.raises(TypeError, match="Search"):
            await tokens.process(row)
        assert tokens.group_count == tokens.pending_items == 0
    encoder.assert_not_called()


@pytest.mark.asyncio
async def test_per_text_byte_limit_does_not_poison_neighbors(client):
    encoder = AsyncMock(return_value=[[1.0, 0.0], [0.0, 1.0]])
    async with text_groups(
        client, encoder, max_input_bytes=2, max_batch_size=2, max_queue_time=60
    ) as grouped:
        async with asyncio.timeout(5):
            first, error, last = await asyncio.gather(
                *(grouped.process(TextSearch("north", "current", text, 1)) for text in ("é", "€", "a")),
                return_exceptions=True,
            )
    assert first == (Hit(0, 1.0),)
    assert isinstance(error, ValueError)
    assert last == (Hit(1, 0.75),)
    encoder.assert_awaited_once_with(["é", "a"])


def test_sync_client_rejected_before_encoding():
    encoder = AsyncMock()
    client = QdrantClient(":memory:")
    try:
        with pytest.raises(TypeError, match="AsyncQdrantClient"):
            groups(client, encoder)
        encoder.assert_not_called()
    finally:
        client.close()


@pytest.mark.asyncio
async def test_offline_demo_matches_independent_single_queries():
    from examples.recipes import qdrant_retrieval

    assert qdrant_retrieval.Hit is Hit
    assert qdrant_retrieval.Search is Search
    assert qdrant_retrieval.retrieval_groups is retrieval_groups
    await qdrant_retrieval.demo()


@pytest.mark.asyncio
async def test_real_qdrant_deduplicates_only_encoding_within_each_scope_and_dispatch(client, monkeypatch):
    context = ContextVar("caller", default=None)

    async def embed(inputs):
        assert context.get() is None
        return await encode(inputs)

    encoder = AsyncMock(wraps=embed)
    search = AsyncMock(wraps=client.query_batch_points)
    monkeypatch.setattr(client, "query_batch_points", search)
    rows = [
        replace(row, scope=scope)
        for row in (ROW, replace(ROW, limit=2), replace(ROW, catalog="archive"), replace(ROW, tokens=(2,)))
        for scope in ("north", "south")
    ]
    context.set("caller state")
    async with groups(client, encoder, max_batch_size=4, max_queue_time=0.1) as grouped:
        results = await asyncio.gather(*(grouped.process(row) for row in rows))
        assert results == [
            (Hit(0, 1.0),),
            (Hit(100, 1.0),),
            (Hit(0, 1.0), Hit(1, 0.5)),
            (Hit(100, 1.0), Hit(101, 0.5)),
            (Hit(10, 1.0),),
            (Hit(110, 1.0),),
            (Hit(1, 0.75),),
            (Hit(101, 0.75),),
        ]
        assert encoder.await_args_list == [call([(1,), (2,)]), call([(1,), (2,)])]
        assert search.await_count == 2
        for request in search.await_args_list:
            assert request.kwargs["on_error"] == models.BatchErrorMode.QUERY
            queries = request.kwargs["requests"]
            assert [query.limit for query in queries] == [1, 2, 1, 1]
            assert all(query.with_payload == ["scope", "catalog"] for query in queries)

        assert await grouped.process(replace(ROW, catalog="empty")) == ()
        assert encoder.await_count == 3
    assert (await client.count("manuals")).count == 8


@pytest.mark.asyncio
async def test_count_and_token_limits_apply_before_deduplication(client):
    encoder = AsyncMock(wraps=encode)
    inputs = [(1,), (2,), (1,), (1, 1), (1, 1), (1, 1), (2,)]
    rows = [replace(ROW, tokens=tokens) for tokens in inputs]
    async with groups(client, encoder, max_batch_size=2, max_batch_cost=3) as grouped:
        results = await asyncio.gather(*(grouped.process(row) for row in rows))
    assert encoder.await_args_list == [
        call([(1,), (2,)]),  # A third single token would fit the cost budget but exceed the row cap.
        call([(1,), (1, 1)]),
        call([(1, 1)]),  # The identical next row would exceed the token budget.
        call([(1, 1), (2,)]),
    ]
    assert [hits[0].id for hits in results] == [0, 1, 0, 0, 0, 0, 1]


@pytest.mark.asyncio
async def test_invalid_search_rejected_before_group_allocation():
    encoder = AsyncMock()
    async with groups(AsyncMock(), encoder, max_batch_cost=2) as grouped:
        with pytest.raises(TypeError, match="Search"):
            await grouped.process("text")
        for invalid in (
            {"scope": " "},
            {"catalog": ""},
            {"tokens": "text"},
            {"tokens": ()},
            {"tokens": [1]},
            {"tokens": (1, 2, 3)},
            {"tokens": (True,)},
            {"tokens": (-1,)},
            {"limit": False},
            {"limit": 0},
        ):
            with pytest.raises(ValueError):
                await grouped.process(replace(ROW, **invalid))
        assert grouped.group_count == grouped.pending_items == 0
    encoder.assert_not_awaited()


@pytest.mark.asyncio
async def test_misrouted_scope_fails_before_encoding(monkeypatch):
    client, encoder = AsyncMock(), AsyncMock()
    async with groups(client, encoder, max_batch_size=1) as grouped:
        # Simulate a routing mistake to exercise the child's independent scope check.
        monkeypatch.setattr(grouped, "_group_key", lambda row: "south")
        with pytest.raises(ValueError, match="Incompatible search scopes"):
            await grouped.process(ROW)
    encoder.assert_not_awaited()
    client.query_batch_points.assert_not_awaited()


@pytest.mark.asyncio
async def test_per_input_limit_rejects_one_row_without_losing_its_neighbors(client):
    encoder = AsyncMock(wraps=encode)
    async with groups(client, encoder, max_batch_size=2, max_batch_cost=4, max_input_tokens=2) as grouped:
        first, error, last = await asyncio.gather(
            *(grouped.process(replace(ROW, tokens=row)) for row in ((1, 1), (2, 1, 2), (2, 2))),
            return_exceptions=True,
        )
    assert first[0].id == 0 and last[0].id == 1
    assert isinstance(error, ValueError)
    encoder.assert_awaited_once_with([(1, 1), (2, 2)])


@pytest.mark.parametrize(
    "options",
    [
        {"max_batch_size": -1},
        {"max_batch_cost": 0},
        {"max_input_tokens": 0},
        {"max_queue_size": 0},
        {"max_queue_time": float("inf")},
        {"max_groups": -1},
        {"max_pending_items": None},
        {"concurrency": False},
    ],
)
def test_limits_must_be_finite(options):
    with pytest.raises(ValueError):
        groups(AsyncMock(), **options)


def test_invalid_collection_or_encoder_rejected_at_construction():
    with pytest.raises(ValueError, match="collection"):
        retrieval_groups(client=AsyncMock(), collection=" ", embed_many=encode, dimensions=2)
    with pytest.raises(TypeError, match="embed_many"):
        groups(AsyncMock(), embed_many=None)


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "bad", [[], [(1.0,)], [(1.0, float("nan"))], [(True, 1.0)], [(1.0, 10**400)], [("1.0", 1.0)]]
)
async def test_invalid_encoder_response_fails_dispatch_before_search(bad):
    client = AsyncMock()
    encoder = AsyncMock(return_value=[(1.0, 0.0), *bad])
    async with groups(client, encoder, max_batch_size=2) as grouped:
        errors = await asyncio.gather(
            grouped.process(ROW), grouped.process(replace(ROW, tokens=(2,))), return_exceptions=True
        )
    assert all(isinstance(error, ValueError) for error in errors)
    client.query_batch_points.assert_not_awaited()


@pytest.mark.asyncio
@pytest.mark.parametrize("failure", [ConnectionError(), [models.QueryResponse(points=[])]])
async def test_qdrant_failure_or_missing_response_fails_dispatch_and_releases_capacity(failure):
    client = AsyncMock()
    client.query_batch_points.side_effect = [failure, [models.QueryResponse(points=[])]]
    async with groups(client, max_batch_size=2, concurrency=1) as grouped:
        errors = await asyncio.gather(grouped.process(ROW), grouped.process(ROW), return_exceptions=True)
        expected = ConnectionError if isinstance(failure, ConnectionError) else ValueError
        assert all(isinstance(error, expected) for error in errors)
        assert await asyncio.wait_for(grouped.process(ROW), timeout=2) == ()


@pytest.mark.asyncio
async def test_each_bad_ranking_fails_only_its_caller():
    point = models.ScoredPoint(id=1, score=1.0, version=1, payload={"scope": "north", "catalog": "current"})
    good = models.QueryResponse(points=[point])
    answers = [
        good,
        models.QueryResponse(
            points=[], error=models.QueryBatchError(code="bad_request", message="sensitive details")
        ),
        models.QueryResponse(points=[point, point]),
        *[
            models.QueryResponse(points=[point.model_copy(update=change)])
            for change in (
                {"payload": None},
                {"payload": {"scope": "south", "catalog": "current"}},
                {"payload": {"scope": "north", "catalog": "archive"}},
                {"score": float("inf")},
                {"id": True},
            )
        ],
        good,
    ]
    client = AsyncMock()
    client.query_batch_points.return_value = answers
    async with groups(client, max_batch_size=len(answers)) as grouped:
        results = await asyncio.gather(*(grouped.process(ROW) for _ in answers), return_exceptions=True)
    assert results[0] == results[-1] == (Hit(1, 1.0),)
    assert isinstance(results[1], RuntimeError)
    assert "sensitive details" not in str(results[1])
    assert all(isinstance(error, ValueError) for error in results[2:-1])


@pytest.mark.asyncio
async def test_cancelled_caller_retains_group_and_shared_slot_until_search_finishes(client, monkeypatch):
    started, release = asyncio.Event(), asyncio.Event()
    calls = []
    query = client.query_batch_points

    async def embed(inputs):
        calls.append("encode")
        return await encode(inputs)

    async def gated_query(**kwargs):
        calls.append("search")
        started.set()
        await asyncio.wait_for(release.wait(), timeout=3)
        return await query(**kwargs)

    monkeypatch.setattr(client, "query_batch_points", gated_query)
    async with groups(client, embed, concurrency=1, max_batch_size=1, max_groups=2) as grouped:
        north = asyncio.create_task(grouped.process(ROW))
        south = asyncio.create_task(grouped.process(replace(ROW, scope="south")))
        try:
            await asyncio.wait_for(started.wait(), timeout=2)
            north.cancel()
            with pytest.raises(asyncio.CancelledError):
                await north
            with pytest.raises(GroupLimitError):
                await grouped.process(replace(ROW, scope="west"))
            assert grouped.pending_items == 2
            assert calls == ["encode", "search"]
        finally:
            release.set()
        assert await asyncio.wait_for(south, timeout=2) == (Hit(100, 1.0),)
    assert calls == ["encode", "search", "encode", "search"]
    assert grouped.pending_items == grouped.group_count == 0


@pytest.mark.asyncio
async def test_context_exit_drains_the_search_after_the_last_caller_cancels():
    client = AsyncMock()
    client.query_batch_points.return_value = [models.QueryResponse(points=[])]
    started, release = asyncio.Event(), asyncio.Event()

    async def gated_encode(inputs):
        started.set()
        await asyncio.wait_for(release.wait(), timeout=3)
        return await encode(inputs)

    async with groups(client, gated_encode, max_batch_size=1) as grouped:
        caller = asyncio.create_task(grouped.process(ROW))
        await asyncio.wait_for(started.wait(), timeout=2)
        caller.cancel()
        with pytest.raises(asyncio.CancelledError):
            await caller
        assert grouped.pending_items == 1
        # Release only when context exit yields to the loop.
        asyncio.get_running_loop().call_soon(release.set)
    client.query_batch_points.assert_awaited_once()
    client.close.assert_not_awaited()
    assert grouped.pending_items == grouped.group_count == 0


@pytest.mark.asyncio
async def test_queue_and_aggregate_caps_while_encoder_is_busy(client):
    started, release = asyncio.Event(), asyncio.Event()

    async def gated_encode(inputs):
        started.set()
        await asyncio.wait_for(release.wait(), timeout=3)
        return await encode(inputs)

    async with groups(
        client, gated_encode, max_batch_size=1, max_queue_size=1, max_pending_items=3
    ) as grouped:
        first = asyncio.create_task(grouped.process(ROW))
        try:
            await asyncio.wait_for(started.wait(), timeout=2)
            second = asyncio.create_task(grouped.process(ROW))
            await wait_until(lambda: grouped.pending_items == 2)
            with pytest.raises(QueueFullException):
                await grouped.process(ROW)
            third = asyncio.create_task(grouped.process(ROW, wait_for_space=True))
            await wait_until(lambda: grouped.pending_items == 3)
            with pytest.raises(QueueFullException, match="aggregate"):
                await grouped.process(replace(ROW, scope="south"), wait_for_space=True)
        finally:
            release.set()
        assert await asyncio.gather(first, second, third) == [(Hit(0, 1.0),)] * 3


async def encode_terms(inputs):
    """Use the token counts as term weights. Tokens the corpus lacks give an empty vector."""
    return [
        models.SparseVector(
            indices=[t for t in (1, 2) if t in tokens],
            values=[float(tokens.count(t)) for t in (1, 2) if t in tokens],
        )
        for tokens in inputs
    ]


def condition(key, value):
    return models.FieldCondition(key=key, match=models.MatchValue(value=value))


@pytest.mark.asyncio
async def test_default_request_and_hit_are_unchanged():
    client = AsyncMock()
    client.query_batch_points.return_value = [models.QueryResponse(points=[])]
    async with groups(client) as grouped:
        await grouped.process(ROW)
    (request,) = client.query_batch_points.await_args.kwargs["requests"]
    assert request.model_dump(exclude_none=True, mode="json") == {
        "query": [1.0, 0.0],
        "filter": {
            "must": [
                {"key": "scope", "match": {"value": "north"}},
                {"key": "catalog", "match": {"value": "current"}},
            ]
        },
        "limit": 1,
        "with_payload": ["scope", "catalog"],
        "with_vector": False,
    }
    assert repr(Hit(1, 0.5)) == "Hit(id=1, score=0.5)"
    assert Hit(1, 0.5).payload is None


@pytest_asyncio.fixture
async def named():
    """Nested tenant fields, one dense and one sparse named vector, and no default vector."""
    db = AsyncQdrantClient(":memory:")
    try:
        await db.create_collection(
            collection_name="manuals",
            vectors_config={"body": models.VectorParams(size=2, distance=models.Distance.DOT)},
            sparse_vectors_config={"terms": models.SparseVectorParams()},
        )
        rows = [
            # id, tenant, dense, sparse, title
            (1, "north", [1.0, 0.0], {2: 0.1}, "A"),
            (2, "north", [0.6, 0.0], {1: 0.5}, "B"),
            (3, "north", [0.1, 0.0], {1: 0.9}, None),
            # A better match on both vectors that belongs to another tenant.
            (4, "south", [9.0, 0.0], {1: 9.0}, "secret"),
        ]
        await db.upsert(
            collection_name="manuals",
            points=[
                models.PointStruct(
                    id=identifier,
                    vector={
                        "body": dense,
                        "terms": models.SparseVector(indices=list(sparse), values=list(sparse.values())),
                    },
                    payload={
                        "metadata": {"tenant": tenant, **({"title": title} if title else {})},
                        "source": "current",
                        "body": "private",
                    },
                )
                for identifier, tenant, dense, sparse, title in rows
            ],
        )
        yield db
    finally:
        await db.close()


NAMED = {"using": "body", "scope_field": "metadata.tenant", "catalog_field": "source"}


@pytest.mark.asyncio
async def test_named_vector_nested_scope_threshold_and_selected_payload(named):
    row = replace(ROW, limit=5)
    async with groups(
        named, score_threshold=0.5, payload_fields=["metadata.title", "source", "absent"], **NAMED
    ) as grouped:
        hits = await grouped.process(row)
    # The client works in float32.
    assert [(hit.id, hit.payload) for hit in hits] == [
        (1, {"metadata.title": "A", "source": "current"}),
        (2, {"metadata.title": "B", "source": "current"}),
    ]
    assert "metadata.title" not in repr(hits)
    assert len({*hits, *hits}) == 2
    async with groups(named, payload_fields=("metadata.title",), **NAMED) as grouped:
        assert [hit.payload for hit in await grouped.process(row)] == [
            {"metadata.title": "A"},
            {"metadata.title": "B"},
            {},
        ]


@pytest.mark.asyncio
async def test_hybrid_fuses_both_rankings_and_filters_every_query(named, monkeypatch):
    order = []

    async def dense(inputs):
        order.append("dense")
        return await encode(inputs)

    async def sparse(inputs):
        order.append("sparse")
        terms = await encode_terms(inputs)
        inputs.clear()
        return terms

    search = AsyncMock(wraps=named.query_batch_points)
    monkeypatch.setattr(named, "query_batch_points", search)
    hybrid = Hybrid(embed_sparse_many=sparse, using="terms", candidates=2)
    async with groups(named, dense, hybrid=hybrid, max_batch_size=3, **NAMED) as grouped:
        fused, other, unknown = await asyncio.gather(
            grouped.process(replace(ROW, limit=3)),
            grouped.process(replace(ROW, tokens=(2,), limit=1)),
            grouped.process(replace(ROW, tokens=(9,), limit=1)),
        )
    assert order == ["sparse", "dense"]
    # Point 2 is second in both lists. Points 1 and 3 each lead one and trail the other.
    assert {hit.id for hit in fused} == {1, 2, 3}
    assert len(other) == len(unknown) == 1
    must = [condition("metadata.tenant", "north"), condition("source", "current")]
    requests = search.await_args.kwargs["requests"]
    assert [request.limit for request in requests] == [3, 1, 1]
    for request, candidates in zip(requests, (3, 2, 2), strict=True):
        assert request.query == models.FusionQuery(fusion=models.Fusion.RRF)
        assert request.score_threshold is None
        assert request.filter.must == must
        assert [query.using for query in request.prefetch] == ["body", "terms"]
        for query in request.prefetch:
            assert query.filter.must == must
            assert query.limit == candidates
    assert requests[2].prefetch[1].query.indices == []


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "bad",
    [
        None,
        [],
        [[1.0]],
        [models.SparseVector(indices=[1], values=[])],
        [models.SparseVector(indices=[1, 1], values=[1.0, 1.0])],
        [models.SparseVector(indices=[-1], values=[1.0])],
        [models.SparseVector(indices=[2**32], values=[1.0])],
        [models.SparseVector(indices=[1], values=[float("nan")])],
    ],
)
async def test_invalid_sparse_response_fails_before_the_dense_encoder(bad):
    client, encoder = AsyncMock(), AsyncMock()
    hybrid = Hybrid(embed_sparse_many=AsyncMock(return_value=bad), using="terms")
    async with groups(client, encoder, hybrid=hybrid) as grouped:
        with pytest.raises(ValueError):
            await grouped.process(ROW)
    encoder.assert_not_awaited()
    client.query_batch_points.assert_not_awaited()


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "payload",
    [
        {"metadata": {"tenant": "south"}, "source": "current"},
        {"metadata": {"tenant": "north"}, "source": "archive"},
        {"metadata": {}, "source": "current"},
        {"metadata": "north", "source": "current"},
        {"metadata.tenant": "north", "source": "current"},
        # The default names must not stand in for the configured ones.
        {"scope": "north", "catalog": "current"},
    ],
)
@pytest.mark.parametrize("hybrid", [None, Hybrid(embed_sparse_many=encode_terms, using="terms")])
async def test_hit_outside_the_configured_scope_fields_is_rejected(payload, hybrid):
    client = AsyncMock()
    point = models.ScoredPoint(id=1, score=1.0, version=1, payload=payload)
    client.query_batch_points.return_value = [models.QueryResponse(points=[point])]
    async with groups(client, hybrid=hybrid, **NAMED) as grouped:
        with pytest.raises(ValueError, match="outside the requested scope"):
            await grouped.process(ROW)


@pytest.mark.parametrize(
    ("options", "error"),
    [
        ({"using": " "}, ValueError),
        ({"scope_field": ""}, ValueError),
        ({"scope_field": None}, ValueError),
        ({"scope_field": "tenants[]"}, ValueError),
        ({"catalog_field": "a..b"}, ValueError),
        ({"catalog_field": "scope"}, ValueError),
        ({"score_threshold": True}, ValueError),
        ({"score_threshold": float("nan")}, ValueError),
        ({"payload_fields": "title"}, TypeError),
        ({"payload_fields": ['"quoted"']}, ValueError),
        ({"hybrid": "terms"}, TypeError),
        (
            {"score_threshold": 0.5, "hybrid": Hybrid(embed_sparse_many=encode_terms, using="terms")},
            ValueError,
        ),
    ],
)
def test_invalid_query_options(options, error):
    with pytest.raises(error):
        groups(AsyncMock(), **options)


@pytest.mark.parametrize(
    ("options", "error"),
    [
        ({"embed_sparse_many": None}, TypeError),
        ({"using": ""}, ValueError),
        ({"candidates": 0}, ValueError),
        ({"fusion": "rrf"}, TypeError),
    ],
)
def test_invalid_hybrid_options(options, error):
    with pytest.raises(error):
        Hybrid(**{"embed_sparse_many": encode_terms, "using": "terms", **options})


@pytest.mark.asyncio
async def test_two_managers_share_capacity_and_waiting_scopes_keep_filling(client):
    capacity = Capacity(max_concurrent=1, units_per_minute=10_000_000)
    started, release = asyncio.Event(), asyncio.Event()
    encoded = []

    async def gated_encode(inputs):
        encoded.append(inputs)
        started.set()
        await asyncio.wait_for(release.wait(), timeout=3)
        return await encode(inputs)

    async with (
        groups(client, gated_encode, capacity=capacity.share()) as first,
        groups(client, gated_encode, capacity=capacity.share()) as second,
    ):
        running = asyncio.create_task(first.process(ROW))
        await asyncio.wait_for(started.wait(), timeout=2)
        waiting = [asyncio.create_task(second.process(ROW))]
        await wait_until(lambda: capacity.waiting == 1)
        waiting.append(asyncio.create_task(second.process(replace(ROW, tokens=(2,)))))
        await wait_until(lambda: second.pending_items == 2)
        assert len(encoded) == 1
        release.set()
        assert await asyncio.gather(running, *waiting) == [(Hit(0, 1.0),), (Hit(0, 1.0),), (Hit(1, 0.75),)]
    assert encoded == [[(1,)], [(1,), (2,)]]
    assert capacity.active == capacity.waiting == 0


def test_capacity_replaces_concurrency():
    with pytest.raises(ValueError, match="concurrency"):
        groups(AsyncMock(), concurrency=2, capacity=Capacity().share())


@pytest.mark.parametrize("create", [groups, text_groups])
def test_a_whole_capacity_is_rejected_at_construction(create):
    with pytest.raises(TypeError, match="CapacityShare"):
        create(AsyncMock(), encode, capacity=Capacity())
