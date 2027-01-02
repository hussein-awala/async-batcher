"""Role-aware text embeddings with a borrowed HTTP client and an offline demonstration."""

from __future__ import annotations

import asyncio
import json
import math
from contextlib import aclosing, asynccontextmanager
from contextvars import Context
from dataclasses import dataclass, field
from typing import TYPE_CHECKING, Literal

from async_batcher import AsyncBatcher, GroupedBatcher
from examples.recipes.embedding_vectors import validated_vectors
from examples.recipes.support import unique_json_fields

if TYPE_CHECKING:
    from collections.abc import AsyncIterator

    import httpx2

Role = Literal["query", "document"]
# A deliberate subset. Each model needs a known role encoding and output shape.
_DIMENSIONS = {
    "embed-v4.0": (256, 512, 1024, 1536),
    "embed-v5.0-fast": (256, 512, 768, 1024, 1536, 2048),
    "embed-v5.0-pro": (256, 512, 768, 1024, 1536, 2048),
    "gemini-embedding-001": (768, 1536, 3072),
    "gemini-embedding-2": (768, 1536, 3072),
}


def _reject_constant(_value: str):
    raise ValueError("Invalid JSON number")


@dataclass(frozen=True, slots=True)
class TextInput:
    scope: str
    role: Role
    text: str = field(repr=False)


@dataclass(frozen=True, slots=True)
class AsyncEmbeddings:
    """One authorized scope with independent query and document admission."""

    _queries: GroupedBatcher[Role, TextInput, list[float]]
    _documents: GroupedBatcher[Role, TextInput, list[float]]
    _scope: str
    _window: int

    async def aembed_query(self, text: str) -> list[float]:
        return await self._queries.process(TextInput(self._scope, "query", text))

    async def aembed_documents(self, texts: list[str]) -> list[list[float]]:
        if type(texts) is not list:
            raise ValueError("Provide a list of document texts")
        # Snapshot list positions before handing the input to the asynchronous feeder.
        rows = (TextInput(self._scope, "document", text) for text in tuple(texts))
        async with aclosing(self._documents.map(rows, max_pending=self._window)) as results:
            return [vector async for vector in results]


@dataclass(frozen=True, slots=True, kw_only=True)
class TextEmbeddings:
    """Use one model and shape for both sides of retrieval. The application owns the client."""

    client: httpx2.AsyncClient = field(repr=False)
    model: str
    dimensions: int
    max_rows: int = 32
    max_input_bytes: int = 8192
    max_total_bytes: int = 65_536

    def __post_init__(self) -> None:
        if type(self.model) is not str or self.model not in _DIMENSIONS:
            raise ValueError("Unsupported text embedding model")
        if type(self.dimensions) is not int or self.dimensions not in _DIMENSIONS[self.model]:
            raise ValueError("Unsupported dimensions for this model")
        if type(self.max_rows) is not int or not 1 <= self.max_rows <= 96:
            raise ValueError("max_rows must be an integer between 1 and 96")
        for value in (self.max_input_bytes, self.max_total_bytes):
            if type(value) is not int or value < 1:
                raise ValueError("Text byte limits must be positive integers")

    def _cost(self, text: str) -> int:
        if type(text) is not str or not text.strip():
            raise ValueError("Expected nonblank text")
        try:
            size = len(text.encode("utf-8"))
        except UnicodeEncodeError:
            raise ValueError("Text must be UTF-8 encodable") from None
        if size > min(self.max_input_bytes, self.max_total_bytes):
            raise ValueError("Text exceeds the per-input or request byte budget")
        return size

    def _gemini_row(self, text: str, role: Role) -> dict:
        config: dict = {"autoTruncate": False, "outputDimensionality": self.dimensions}
        if self.model == "gemini-embedding-001":
            config["taskType"] = "RETRIEVAL_QUERY" if role == "query" else "RETRIEVAL_DOCUMENT"
        else:
            # Gemini Embedding 2 uses task instructions instead of taskType.
            prefix = "task: search result | query: " if role == "query" else "title: none | text: "
            text = prefix + text
        return {
            "model": f"models/{self.model}",
            "content": {"parts": [{"text": text}]},
            "embedContentConfig": config,
        }

    async def _embed(self, texts: list[str], role: Role) -> list[list[float]]:
        if type(texts) is not list or not 1 <= len(texts) <= self.max_rows:
            raise ValueError("Expected a nonempty list within the embedding row limit")
        inputs = texts.copy()
        if sum(self._cost(text) for text in inputs) > self.max_total_bytes:
            raise ValueError("Embedding request exceeds the total byte budget")
        gemini = self.model.startswith("gemini-")
        if gemini:
            path = f"/v1beta/models/{self.model}:batchEmbedContents"
            body = {"requests": [self._gemini_row(text, role) for text in inputs]}
        else:
            path = "/v2/embed"
            body = {
                "model": self.model,
                "texts": inputs,
                "input_type": "search_query" if role == "query" else "search_document",
                "embedding_types": ["float"],
                "output_dimension": self.dimensions,
                "truncate": "NONE",
            }
        response = await self.client.post(path, json=body, follow_redirects=False)
        response.raise_for_status()
        try:
            payload = response.json(object_pairs_hook=unique_json_fields, parse_constant=_reject_constant)
        except (ValueError, RecursionError):
            raise ValueError("Invalid or ambiguous embedding response") from None
        if not isinstance(payload, dict) or "error" in payload:
            raise ValueError("Invalid embedding response")
        embeddings = payload.get("embeddings")
        if gemini:
            if not isinstance(embeddings, list) or not all(isinstance(item, dict) for item in embeddings):
                raise ValueError("Expected Gemini embedding objects")
            vectors = [item.get("values") for item in embeddings]
        else:
            if "texts" in payload and payload["texts"] != inputs:
                raise ValueError("Unexpected Cohere text order")
            vectors = embeddings.get("float") if isinstance(embeddings, dict) else None
        # The endpoints return positional vectors. Validate the entire dispatch before routing any row.
        return validated_vectors(vectors, len(inputs), self.dimensions)

    async def embed_queries(self, texts: list[str]) -> list[list[float]]:
        """Send a ready, validated batch of queries in one HTTP request."""
        return await self._embed(texts, "query")

    async def embed_documents(self, texts: list[str]) -> list[list[float]]:
        """Send a ready, validated batch of documents in one HTTP request."""
        return await self._embed(texts, "document")

    def batcher(
        self, *, scope: str, max_queue_time: float = 0.005, only_role: Role | None = None
    ) -> GroupedBatcher[Role, TextInput, list[float]]:
        """Reserve a role's own capacity or explicitly share a manager across both roles."""
        if only_role is not None and (type(only_role) is not str or only_role not in ("query", "document")):
            raise ValueError("Unknown embedding role")
        if type(scope) is not str or not scope.strip():
            raise ValueError("An explicit embedding scope is required")
        if type(max_queue_time) not in (int, float) or not 0 <= max_queue_time < math.inf:
            raise ValueError("max_queue_time must be finite and nonnegative")

        def group_key(row: TextInput) -> Role:
            if not isinstance(row, TextInput) or type(row.scope) is not str or row.scope != scope:
                raise ValueError("Unexpected embedding scope")
            if type(row.role) is not str or row.role not in ("query", "document"):
                raise ValueError("Unknown embedding role")
            if only_role is not None and row.role != only_role:
                raise ValueError("Unexpected embedding role")
            self._cost(row.text)
            return row.role

        def make(role: Role) -> AsyncBatcher[TextInput, list[float]]:
            operation = self.embed_queries if role == "query" else self.embed_documents

            async def send(rows: list[TextInput]) -> list[list[float]]:
                return await operation([row.text for row in rows])

            return AsyncBatcher.from_callable(
                send,
                max_batch_size=self.max_rows,
                max_queue_size=2 * self.max_rows,
                max_queue_time=max_queue_time if role == "query" else 0,
                max_batch_cost=self.max_total_bytes,
                item_cost=lambda row: self._cost(row.text),
                concurrency=1,
                processor_context=Context(),
                log_exceptions=False,
            )

        roles = 2 if only_role is None else 1
        return GroupedBatcher(
            make,
            group_key=group_key,
            max_groups=roles,
            max_pending_items=roles * 2 * self.max_rows,
            log_exceptions=False,
        )

    @asynccontextmanager
    async def bridge(self, *, scope: str, max_queue_time: float = 0.005) -> AsyncIterator[AsyncEmbeddings]:
        """Borrow the client and drain both role groups before returning."""
        # A map can own its whole window even while waiting for queue admission. Separate
        # managers reserve query capacity through document backlogs and caller cancellation.
        async with (
            self.batcher(scope=scope, max_queue_time=max_queue_time, only_role="query") as queries,
            self.batcher(scope=scope, only_role="document") as documents,
        ):
            yield AsyncEmbeddings(queries, documents, scope, self.max_rows)


async def demo() -> None:
    """Mock both endpoints with different vectors for identical query and document text."""
    import httpx2

    async def respond(request: httpx2.Request) -> httpx2.Response:
        payload = json.loads(request.content)
        if request.url.path == "/v2/embed":
            value = 1.0 if payload["input_type"] == "search_query" else -1.0
            rows = [[value] * 1024 for _ in payload["texts"]]
            return httpx2.Response(200, json={"embeddings": {"float": rows}})
        rows = []
        for item in payload["requests"]:
            value = 1.0 if item["embedContentConfig"]["taskType"] == "RETRIEVAL_QUERY" else -1.0
            rows.append({"values": [value] * 768})
        return httpx2.Response(200, json={"embeddings": rows})

    async with httpx2.AsyncClient(
        base_url="https://example.invalid", transport=httpx2.MockTransport(respond), trust_env=False
    ) as client:
        for model, dimensions in (("embed-v4.0", 1024), ("gemini-embedding-001", 768)):
            encoder = TextEmbeddings(client=client, model=model, dimensions=dimensions, max_rows=2)
            async with encoder.bridge(scope="catalog") as bridge:
                first, second, docs = await asyncio.gather(
                    bridge.aembed_query("manual"),
                    bridge.aembed_query("warranty"),
                    bridge.aembed_documents(["manual", "warranty"]),
                )
            if first != second or first[0] != 1.0 or [v[0] for v in docs] != [-1.0, -1.0]:
                raise AssertionError("Unexpected synthetic retrieval vectors")
            print(f"{model} mock kept two queries separate from two documents.")


if __name__ == "__main__":
    asyncio.run(demo())
