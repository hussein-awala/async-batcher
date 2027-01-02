"""Batch text or pretokenized searches by trusted scope and keep each Qdrant ranking separate."""

from __future__ import annotations

import math
import re
from contextvars import Context
from dataclasses import dataclass, field
from typing import TYPE_CHECKING, Any, Generic, TypeVar
from uuid import UUID

from qdrant_client import QdrantClient
from qdrant_client.http import models

from async_batcher import AsyncBatcher, Capacity, CapacityShare, GroupedBatcher

if TYPE_CHECKING:
    from collections.abc import Awaitable, Callable, Sequence

    from qdrant_client import AsyncQdrantClient


@dataclass(frozen=True, slots=True)
class Search:
    """One pretokenized request with an application-authorized scope and catalog."""

    scope: str
    catalog: str
    tokens: tuple[int, ...] = field(repr=False)
    limit: int


@dataclass(frozen=True, slots=True)
class TextSearch:
    """One unmodified query string with an application-authorized scope and catalog."""

    scope: str
    catalog: str
    text: str = field(repr=False)
    limit: int


_Row = TypeVar("_Row", bound=Search | TextSearch)
_Input = TypeVar("_Input", bound=tuple[int, ...] | str)


@dataclass(frozen=True, slots=True)
class Hit:
    """One point in the order returned by Qdrant, without its vector.

    payload is None unless the manager was given payload_fields. It then maps
    each requested field path to its value and omits fields the point lacks.
    """

    id: models.ExtendedPointId
    score: float
    # Stored text can be private, so keep it out of logs. A dict cannot be hashed.
    payload: dict[str, Any] | None = field(default=None, repr=False, hash=False)


@dataclass(frozen=True, slots=True, kw_only=True)
class Hybrid(Generic[_Input]):
    """Fuse each dense search with a search over one named sparse vector.

    embed_sparse_many receives the same distinct inputs as embed_many and returns
    one SparseVector per input in that order. An empty vector means no known terms.
    Each of the two searches proposes the larger of candidates and the caller's
    limit. Qdrant then fuses both lists and returns the caller's limit.
    """

    embed_sparse_many: Callable[[list[_Input]], Awaitable[Sequence[models.SparseVector]]]
    using: str
    candidates: int = 50
    fusion: models.Fusion = models.Fusion.RRF

    def __post_init__(self) -> None:
        if not callable(self.embed_sparse_many):
            raise TypeError("embed_sparse_many must be callable")
        _vector_name("Hybrid.using", self.using)
        _positive("candidates", self.candidates)
        if not isinstance(self.fusion, models.Fusion):
            raise TypeError("fusion must be a qdrant_client.models.Fusion")


_MISSING = object()
# Plain or dotted keys only. Qdrant's array and quoted path syntax would need its own reader.
_FIELD_PATH = re.compile(r"[\w-]+(?:\.[\w-]+)*")


def _lookup(payload: object, path: str) -> object:
    """Read a dotted path from the nested objects that Qdrant returns."""
    for key in path.split("."):
        if not isinstance(payload, dict) or key not in payload:
            return _MISSING
        payload = payload[key]
    return payload


@dataclass(frozen=True, slots=True)
class _Plan(Generic[_Input]):
    """Everything about a query that is fixed for the manager rather than chosen by a caller."""

    using: str | None
    scope_field: str
    catalog_field: str
    score_threshold: float | None
    payload_fields: tuple[str, ...]
    hybrid: Hybrid[_Input] | None

    def __post_init__(self) -> None:
        if self.using is not None:
            _vector_name("using", self.using)
        for path in (self.scope_field, self.catalog_field, *self.payload_fields):
            if type(path) is not str or not _FIELD_PATH.fullmatch(path):
                raise ValueError("Payload fields must be plain or dotted names")
        if self.scope_field == self.catalog_field:
            raise ValueError("scope_field and catalog_field must differ")
        threshold = self.score_threshold
        if threshold is not None and (type(threshold) not in (int, float) or not math.isfinite(threshold)):
            raise ValueError("score_threshold must be finite")
        if self.hybrid is not None:
            if not isinstance(self.hybrid, Hybrid):
                raise TypeError("hybrid must be a Hybrid")
            if threshold is not None:
                raise ValueError("score_threshold cannot be combined with hybrid, whose scores are fused")

    def filter(self, row: Search | TextSearch) -> models.Filter:
        return models.Filter(
            must=[
                models.FieldCondition(key=self.scope_field, match=models.MatchValue(value=row.scope)),
                models.FieldCondition(key=self.catalog_field, match=models.MatchValue(value=row.catalog)),
            ]
        )

    def request(
        self, row: Search | TextSearch, dense: list[float], sparse: models.SparseVector | None
    ) -> models.QueryRequest:
        with_payload = list(dict.fromkeys((self.scope_field, self.catalog_field, *self.payload_fields)))
        if self.hybrid is None:
            return models.QueryRequest(
                query=dense,
                using=self.using,
                filter=self.filter(row),
                score_threshold=self.score_threshold,
                limit=row.limit,
                with_payload=with_payload,
                with_vector=False,
            )
        # Filter each sub-query, so that isolation does not rely on the server passing the outer
        # filter down, and the fused query, which strict servers inspect for the tenant condition.
        candidates = max(row.limit, self.hybrid.candidates)
        return models.QueryRequest(
            prefetch=[
                models.Prefetch(query=dense, using=self.using, filter=self.filter(row), limit=candidates),
                models.Prefetch(
                    query=sparse, using=self.hybrid.using, filter=self.filter(row), limit=candidates
                ),
            ],
            query=models.FusionQuery(fusion=self.hybrid.fusion),
            filter=self.filter(row),
            limit=row.limit,
            with_payload=with_payload,
            with_vector=False,
        )


def _validated_vectors(rows: object, count: int, dimensions: int) -> list[list[float]]:
    """Validate all encoder rows before issuing any search for this batch."""
    if not isinstance(rows, list | tuple) or len(rows) != count:
        raise ValueError("Expected one embedding per input")
    vectors = []
    for row in rows:
        if not isinstance(row, list | tuple) or len(row) != dimensions:
            raise ValueError("Unexpected embedding dimension")
        if any(isinstance(value, bool) or not isinstance(value, int | float) for value in row):
            raise ValueError("Embeddings must contain finite numeric values")
        try:
            values = [float(value) for value in row]
        except (ValueError, OverflowError):
            raise ValueError("Embeddings must contain finite numeric values") from None
        if not all(math.isfinite(value) for value in values):
            raise ValueError("Embeddings must contain finite numeric values")
        vectors.append(values)
    return vectors


def _validated_sparse(rows: object, count: int) -> list[models.SparseVector]:
    """Validate all sparse rows before the dense encoder or any search runs for this batch."""
    if not isinstance(rows, list | tuple) or len(rows) != count:
        raise ValueError("Expected one sparse embedding per input")
    for row in rows:
        if not isinstance(row, models.SparseVector) or len(row.indices) != len(row.values):
            raise ValueError("Expected a SparseVector with one value per index")
        if any(type(index) is not int or not 0 <= index < 2**32 for index in row.indices):
            raise ValueError("Sparse indices must be unsigned 32-bit integers")
        if len(set(row.indices)) != len(row.indices):
            raise ValueError("Sparse indices must be unique")
        if not all(isinstance(value, float) and math.isfinite(value) for value in row.values):
            raise ValueError("Sparse values must be finite floats")
    # Keep a snapshot, since the dense encoder runs before these are sent.
    return [models.SparseVector(indices=list(row.indices), values=list(row.values)) for row in rows]


def _hits(
    plan: _Plan[Any], row: Search | TextSearch, response: models.QueryResponse
) -> tuple[Hit, ...] | Exception:
    if getattr(response, "error", None) is not None:
        return RuntimeError("Qdrant failed this query")
    points = getattr(response, "points", None)
    if not isinstance(points, list) or len(points) > row.limit:
        return ValueError("Invalid Qdrant result count")
    hits = []
    for point in points:
        payload = getattr(point, "payload", None)
        if (
            not isinstance(payload, dict)
            or _lookup(payload, plan.scope_field) != row.scope
            or _lookup(payload, plan.catalog_field) != row.catalog
        ):
            return ValueError("Qdrant hit outside the requested scope or catalog")
        identifier = getattr(point, "id", None)
        score = getattr(point, "score", None)
        if not (
            (type(identifier) is int and 0 <= identifier < 2**64)
            or (isinstance(identifier, str) and identifier.strip())
            or isinstance(identifier, UUID)
        ):
            return ValueError("Invalid Qdrant point ID")
        if not isinstance(score, float) or not math.isfinite(score):
            return ValueError("Invalid Qdrant score")
        requested = None
        if plan.payload_fields:
            found = ((path, _lookup(payload, path)) for path in plan.payload_fields)
            requested = {path: value for path, value in found if value is not _MISSING}
        hits.append(Hit(identifier, score, requested))
    return tuple(hits)


def retrieval_groups(
    *,
    client: AsyncQdrantClient,
    collection: str,
    embed_many: Callable[[list[tuple[int, ...]]], Awaitable[list[tuple[float, ...]]]],
    dimensions: int,
    max_batch_size: int = 32,
    max_batch_cost: int = 8192,
    max_input_tokens: int | None = None,
    max_queue_time: float = 0.005,
    max_queue_size: int = 64,
    max_groups: int = 8,
    max_pending_items: int = 256,
    concurrency: int | None = None,
    capacity: CapacityShare | None = None,
    using: str | None = None,
    scope_field: str = "scope",
    catalog_field: str = "catalog",
    score_threshold: float | None = None,
    payload_fields: Sequence[str] = (),
    hybrid: Hybrid[tuple[int, ...]] | None = None,
) -> GroupedBatcher[str, Search, tuple[Hit, ...]]:
    """Batch filtered searches for one encoder and collection, grouped by trusted scope.

    Authorize the scope and catalog before submission. Each dispatch calls
    embed_many once with distinct token tuples in first-seen order and expects
    one finite vector of the configured dimension per tuple in that order.
    Count and token limits apply before deduplication. Each caller retains
    its own filter and limit, including callers sharing the same vector.

    Each scope runs one batch at a time. Concurrency bounds the number of
    batches encoding or searching across all scopes in this manager, and is
    2 by default. Pass a capacity share instead to apply limits that other
    managers and batchers also use; its units are input tokens. Keep both
    borrowed clients alive until the manager has drained, even if an
    individual caller has stopped waiting.

    using selects a named dense vector. scope_field and catalog_field name the
    payload fields that hold the scope and catalog, with dots for nested objects.
    Every query filters on both and every hit is checked against both.
    score_threshold asks Qdrant to drop weaker matches. payload_fields fills
    Hit.payload. hybrid adds a sparse search and fuses the two rankings.
    """
    token_limit = max_batch_cost if max_input_tokens is None else max_input_tokens
    _positive("max_batch_cost", max_batch_cost)
    _positive("max_input_tokens", token_limit)

    def validate(row: Search) -> None:
        if type(row.tokens) is not tuple or not 1 <= len(row.tokens) <= min(max_batch_cost, token_limit):
            raise ValueError("Provide a nonempty token tuple within the input and batch limits")
        if any(type(token) is not int or token < 0 for token in row.tokens):
            raise ValueError("Invalid token ID")

    return _retrieval_groups(
        row_type=Search,
        validate=validate,
        input_for=lambda row: row.tokens,
        item_cost=lambda row: len(row.tokens),
        client=client,
        collection=collection,
        embed_many=embed_many,
        dimensions=dimensions,
        max_batch_size=max_batch_size,
        max_batch_cost=max_batch_cost,
        max_queue_time=max_queue_time,
        max_queue_size=max_queue_size,
        max_groups=max_groups,
        max_pending_items=max_pending_items,
        concurrency=concurrency,
        capacity=capacity,
        plan=_plan(using, scope_field, catalog_field, score_threshold, payload_fields, hybrid),
    )


def text_retrieval_groups(
    *,
    client: AsyncQdrantClient,
    collection: str,
    embed_many: Callable[[list[str]], Awaitable[list[list[float]]]],
    dimensions: int,
    max_batch_size: int = 32,
    max_batch_bytes: int = 65_536,
    max_input_bytes: int = 8_192,
    max_queue_time: float = 0.005,
    max_queue_size: int = 64,
    max_groups: int = 8,
    max_pending_items: int = 256,
    concurrency: int | None = None,
    capacity: CapacityShare | None = None,
    using: str | None = None,
    scope_field: str = "scope",
    catalog_field: str = "catalog",
    score_threshold: float | None = None,
    payload_fields: Sequence[str] = (),
    hybrid: Hybrid[str] | None = None,
) -> GroupedBatcher[str, TextSearch, tuple[Hit, ...]]:
    """Batch authorized text searches using raw UTF-8 byte budgets.

    Each scope dispatch passes exact distinct strings in first-seen order to
    embed_many. Return one vector per string in that order. Each caller keeps
    its own catalog and limit. Counts and bytes apply before deduplication.
    Allow for tokenizer limits, provider prefixes and wire overhead separately.
    The authorization, concurrency and ownership rules match retrieval_groups,
    as do using, the field names, score_threshold, payload_fields and hybrid.
    The units of a capacity share are UTF-8 bytes here.
    """
    _positive("max_batch_bytes", max_batch_bytes)
    _positive("max_input_bytes", max_input_bytes)
    limit = min(max_batch_bytes, max_input_bytes)

    def byte_cost(row: TextSearch) -> int:
        return len(row.text.encode("utf-8"))

    def validate(row: TextSearch) -> None:
        if type(row.text) is not str or len(row.text) > limit or not row.text.strip():
            raise ValueError("Provide nonblank text within the input and batch limits")
        try:
            size = byte_cost(row)
        except UnicodeEncodeError:
            raise ValueError("Provide UTF-8 encodable text") from None
        if size > limit:
            raise ValueError("Text exceeds the input or batch byte limit")

    return _retrieval_groups(
        row_type=TextSearch,
        validate=validate,
        input_for=lambda row: row.text,
        item_cost=byte_cost,
        client=client,
        collection=collection,
        embed_many=embed_many,
        dimensions=dimensions,
        max_batch_size=max_batch_size,
        max_batch_cost=max_batch_bytes,
        max_queue_time=max_queue_time,
        max_queue_size=max_queue_size,
        max_groups=max_groups,
        max_pending_items=max_pending_items,
        concurrency=concurrency,
        capacity=capacity,
        plan=_plan(using, scope_field, catalog_field, score_threshold, payload_fields, hybrid),
    )


def _plan(
    using: str | None,
    scope_field: str,
    catalog_field: str,
    score_threshold: float | None,
    payload_fields: Sequence[str],
    hybrid: Hybrid[_Input] | None,
) -> _Plan[_Input]:
    if not isinstance(payload_fields, list | tuple):
        raise TypeError("payload_fields must be a list or tuple of names")
    return _Plan(using, scope_field, catalog_field, score_threshold, tuple(payload_fields), hybrid)


def _vector_name(name: str, value: str) -> None:
    if type(value) is not str or not value.strip():
        raise ValueError(f"{name} must be a nonempty vector name")


def _positive(name: str, value: int) -> None:
    if type(value) is not int or value < 1:
        raise ValueError(f"{name} must be a positive integer")


def _retrieval_groups(
    *,
    row_type: type[_Row],
    validate: Callable[[_Row], None],
    input_for: Callable[[_Row], _Input],
    item_cost: Callable[[_Row], int],
    client: AsyncQdrantClient,
    collection: str,
    embed_many: Callable[[list[_Input]], Awaitable[Sequence[Sequence[float]]]],
    dimensions: int,
    max_batch_size: int,
    max_batch_cost: int,
    max_queue_time: float,
    max_queue_size: int,
    max_groups: int,
    max_pending_items: int,
    concurrency: int | None,
    capacity: CapacityShare | None,
    plan: _Plan[_Input],
) -> GroupedBatcher[str, _Row, tuple[Hit, ...]]:
    if isinstance(client, QdrantClient):
        raise TypeError("Qdrant retrieval requires an AsyncQdrantClient")
    if not isinstance(collection, str) or not collection.strip():
        raise ValueError("Provide a nonempty collection name")
    if not callable(embed_many):
        raise TypeError("embed_many must be callable")
    for name, value in (
        ("dimensions", dimensions),
        ("max_batch_size", max_batch_size),
        ("max_queue_size", max_queue_size),
        ("max_pending_items", max_pending_items),
    ):
        _positive(name, value)
    if type(max_queue_time) not in (int, float) or not 0 <= max_queue_time < math.inf:
        raise ValueError("max_queue_time must be finite and nonnegative")
    if capacity is None:
        concurrency = 2 if concurrency is None else concurrency
        _positive("concurrency", concurrency)
        # A waiting batch keeps filling, unlike one that waits inside its processor.
        capacity = Capacity(max_concurrent=concurrency).share()
    elif concurrency is not None:
        raise ValueError("Limit the capacity share instead of combining it with concurrency")
    elif not isinstance(capacity, CapacityShare):
        # Groups are created later, so their own check would only fail the first search.
        raise TypeError("capacity must be a CapacityShare from Capacity.share() or None")

    def group_key(row: _Row) -> str:
        # Reject malformed inputs before allocating a group or dispatching their neighbors.
        if not isinstance(row, row_type):
            raise TypeError(f"Expected a {row_type.__name__}")
        if not all(type(s) is str and s.strip() for s in (row.scope, row.catalog)):
            raise ValueError("Provide a nonempty scope and catalog")
        if type(row.limit) is not int or row.limit < 1:
            raise ValueError("limit must be a positive integer")
        validate(row)
        return row.scope

    def make(scope: str) -> AsyncBatcher[_Row, tuple[Hit, ...]]:
        async def retrieve(rows: list[_Row]) -> list[tuple[Hit, ...] | Exception]:
            if any(row.scope != scope for row in rows):
                raise ValueError("Incompatible search scopes")
            # Only the encoder inputs are interchangeable. Keep a separate key snapshot.
            inputs = [input_for(row) for row in rows]
            unique = tuple(dict.fromkeys(inputs))
            sparse: dict[_Input, models.SparseVector] = {}
            if plan.hybrid is not None:
                # Run this first. It is usually local, so a failure here costs no paid dense call.
                terms = await plan.hybrid.embed_sparse_many(list(unique))
                sparse = dict(zip(unique, _validated_sparse(terms, len(unique)), strict=True))
            vectors = _validated_vectors(await embed_many(list(unique)), len(unique), dimensions)
            by_input = dict(zip(unique, vectors, strict=True))
            requests = [
                plan.request(row, by_input[value], sparse.get(value))
                for row, value in zip(rows, inputs, strict=True)
            ]
            answers = await client.query_batch_points(
                collection_name=collection, requests=requests, on_error=models.BatchErrorMode.QUERY
            )
            if not isinstance(answers, list) or len(answers) != len(rows):
                raise ValueError("Expected one Qdrant response per search")
            return [_hits(plan, row, answer) for row, answer in zip(rows, answers, strict=True)]

        return AsyncBatcher.from_callable(
            retrieve,
            max_batch_size=max_batch_size,
            max_batch_cost=max_batch_cost,
            item_cost=item_cost,
            max_queue_time=max_queue_time,
            max_queue_size=max_queue_size,
            concurrency=1,
            capacity=capacity,
            processor_context=Context(),
            log_exceptions=False,
        )

    return GroupedBatcher(
        make,
        group_key=group_key,
        max_groups=max_groups,
        max_pending_items=max_pending_items,
        log_exceptions=False,
    )
