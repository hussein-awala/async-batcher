"""Keep a vector index in step with changing documents, and resume after a crash at any step."""

from __future__ import annotations

import asyncio
import hashlib
import json
import sqlite3
import uuid
from collections import Counter
from concurrent.futures import ThreadPoolExecutor
from contextlib import aclosing
from contextvars import Context
from dataclasses import dataclass, field
from functools import partial
from itertools import groupby
from typing import TYPE_CHECKING, Any, Protocol

from async_batcher import AsyncBatcher
from examples.recipes.embedding_vectors import validated_vectors

if TYPE_CHECKING:
    from collections.abc import AsyncIterable, AsyncIterator, Coroutine, Iterable
    from concurrent.futures import Future
    from pathlib import Path

    from async_batcher import CapacityShare
    from examples.recipes.durable_embeddings import Identity
    from examples.recipes.embedding_vectors import EmbeddingModel

# Changing this value would rename every stored point.
NAMESPACE = uuid.UUID("7f0f2c0e-4c5b-4f0e-9d53-2f0b8f1c6a11")

SCHEMA = """
CREATE TABLE IF NOT EXISTS settings (only INTEGER PRIMARY KEY CHECK(only = 1), configuration TEXT NOT NULL);
CREATE TABLE IF NOT EXISTS chunks (
    point_id TEXT PRIMARY KEY, scope TEXT NOT NULL, catalog TEXT NOT NULL, document_id TEXT NOT NULL,
    text_sha TEXT NOT NULL, text TEXT NOT NULL, title TEXT NOT NULL, position INTEGER NOT NULL,
    record_sha TEXT NOT NULL, state TEXT NOT NULL CHECK(state IN ('wanted', 'stored', 'removing')));
CREATE INDEX IF NOT EXISTS chunks_by_document ON chunks(scope, catalog, document_id);
CREATE INDEX IF NOT EXISTS chunks_by_text ON chunks(scope, text_sha);
CREATE INDEX IF NOT EXISTS chunks_by_state ON chunks(state, point_id);
CREATE TABLE IF NOT EXISTS embeddings (
    scope TEXT NOT NULL, text_sha TEXT NOT NULL, vector TEXT NOT NULL, PRIMARY KEY(scope, text_sha));
"""


@dataclass(frozen=True)
class SourceDocument:
    """The current version of one document, with an application-authorized scope and catalog."""

    scope: str
    catalog: str
    id: str
    text: str = field(repr=False)
    title: str = field(default="", repr=False)


@dataclass(frozen=True)
class Point:
    id: str
    vector: list[float] = field(repr=False)
    payload: dict[str, Any] = field(repr=False)


class VectorStore(Protocol):
    """Return only once the change is durable. Raise if that is uncertain."""

    async def upsert(self, points: list[Point]) -> None: ...

    async def delete(self, scope: str, catalog: str, ids: list[str]) -> None:
        """Delete these points only where both the scope and the catalog match."""
        ...

    def scan(self, scope: str, catalog: str) -> AsyncIterator[tuple[str, object]]:
        """Yield every point ID in the catalog with its record_sha payload value."""
        ...


def sha256(text: str) -> str:
    return hashlib.sha256(text.encode("utf-8")).hexdigest()


def split_paragraphs(text: str, max_chars: int) -> list[str]:
    """Make one chunk per paragraph, and cut long paragraphs between words where possible."""
    chunks = []
    lines = [line.strip() for line in text.splitlines()]
    for blank, group in groupby(lines, key=lambda line: not line):
        rest = "" if blank else " ".join(group)
        while len(rest) > max_chars:
            cut = rest.rfind(" ", 1, max_chars + 1)
            cut = max_chars if cut == -1 else cut
            chunks.append(rest[:cut].rstrip())
            rest = rest[cut:].lstrip()
        if rest:
            chunks.append(rest)
    return chunks


def chunk_rows(document: SourceDocument, max_chars: int) -> dict[str, tuple]:
    """Name each chunk by its text, so an inserted paragraph does not rename the others."""
    for name in ("scope", "catalog", "id", "text", "title"):
        value = getattr(document, name)
        if (
            type(value) is not str
            or "\x00" in value
            or (name in ("scope", "catalog", "id") and not value.strip())
        ):
            raise ValueError(f"Document {name} must be a string without NUL, and not blank for keys")
    seen: Counter[str] = Counter()
    rows = {}
    for position, text in enumerate(split_paragraphs(document.text, max_chars)):
        digest = sha256(text)
        # Repeated paragraphs share a digest, so count them.
        name = [document.scope, document.catalog, document.id, digest, seen[digest]]
        seen[digest] += 1
        point_id = str(uuid.uuid5(NAMESPACE, json.dumps(name)))
        record = sha256(json.dumps([*name, document.title, position]))
        rows[point_id] = (digest, text, document.title, position, record)
    return rows


class Manifest:
    """The wanted contents of one index. Every method runs on the indexer's single thread."""

    def __init__(self, database: Path, identity: Identity, max_chars: int):
        self.dimension, self.max_chars = identity.dimension, max_chars
        self.configuration = json.dumps([identity.encode(), f"paragraphs-v1:{max_chars}"])
        self.connection = sqlite3.connect(database, timeout=0, isolation_level=None)
        try:
            # Hold the file until close, so a second indexer fails instead of racing this one.
            # The operating system releases the lock if this process dies.
            self.connection.execute("PRAGMA locking_mode=EXCLUSIVE")
            if self.connection.execute("PRAGMA journal_mode=WAL").fetchone()[0] != "wal":
                raise RuntimeError("The manifest requires file-backed SQLite with WAL")
            self.connection.execute("PRAGMA synchronous=FULL")
            # Overwrite deleted text and vectors instead of leaving them in free pages.
            self.connection.execute("PRAGMA secure_delete=ON")
            self.connection.executescript(SCHEMA)
            self.purge()
            with self.transaction() as db:
                db.execute("INSERT INTO settings VALUES (1, ?) ON CONFLICT DO NOTHING", (self.configuration,))
                if db.execute("SELECT configuration FROM settings").fetchone() != (self.configuration,):
                    raise ValueError("This manifest belongs to another model, chunk size or destination")
        except BaseException:
            self.connection.close()
            raise

    def transaction(self):
        self.connection.execute("BEGIN IMMEDIATE")
        return self.connection  # As a context manager it commits, or rolls back on an exception.

    def record(self, document: SourceDocument) -> None:
        """Save what the index should hold for a document. No text leaves the process here."""
        wanted = chunk_rows(document, self.max_chars)
        key = (document.scope, document.catalog, document.id)
        with self.transaction() as db:
            current = {
                point_id: (record, state)
                for point_id, record, state in db.execute(
                    "SELECT point_id, record_sha, state FROM chunks "
                    "WHERE scope = ? AND catalog = ? AND document_id = ?",
                    key,
                )
            }
            db.executemany(
                "UPDATE chunks SET state = 'removing' WHERE point_id = ?",
                [(point_id,) for point_id in current.keys() - wanted.keys()],
            )
            for point_id, (digest, text, title, position, record) in wanted.items():
                if current.get(point_id) in ((record, "wanted"), (record, "stored")):
                    continue
                # A chunk that returns while its delete is uncertain must be written again.
                db.execute(
                    "INSERT INTO chunks VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, 'wanted') "
                    "ON CONFLICT(point_id) DO UPDATE SET title = excluded.title, "
                    "position = excluded.position, record_sha = excluded.record_sha, state = 'wanted'",
                    (point_id, *key, digest, text, title, position, record),
                )

    def remove_documents(self, scope: str, catalog: str, document_ids: set[str], *, others: bool) -> None:
        """Mark these documents for removal, or all others in the catalog, in one transaction."""
        with self.transaction() as db:
            rows = db.execute(
                "SELECT point_id, document_id FROM chunks WHERE scope = ? AND catalog = ?", (scope, catalog)
            ).fetchall()
            db.executemany(
                "UPDATE chunks SET state = 'removing' WHERE point_id = ?",
                [(point_id,) for point_id, name in rows if (name in document_ids) != others],
            )

    def scopes_without_vectors(self) -> list[str]:
        rows = self.connection.execute(
            "SELECT DISTINCT scope FROM chunks WHERE state = 'wanted' AND NOT EXISTS (SELECT 1 FROM "
            "embeddings e WHERE e.scope = chunks.scope AND e.text_sha = chunks.text_sha) ORDER BY scope"
        )
        return [scope for (scope,) in rows]

    def texts_without_vectors(self, scope: str, after: str, limit: int) -> list[tuple[str, str]]:
        return self.connection.execute(
            "SELECT text_sha, MIN(text) FROM chunks WHERE scope = ? AND state = 'wanted' AND text_sha > ? "
            "AND NOT EXISTS (SELECT 1 FROM embeddings e WHERE e.scope = chunks.scope "
            "AND e.text_sha = chunks.text_sha) GROUP BY text_sha ORDER BY text_sha LIMIT ?",
            (scope, after, limit),
        ).fetchall()

    def save_vectors(self, scope: str, digests: list[str], vectors: list[list[float]]) -> None:
        rows = [
            (scope, digest, json.dumps(vector, allow_nan=False))
            for digest, vector in zip(digests, vectors, strict=True)
        ]
        with self.transaction() as db:
            db.executemany("INSERT INTO embeddings VALUES (?, ?, ?) ON CONFLICT DO NOTHING", rows)

    def points_to_store(self, limit: int) -> list[Point]:
        rows = self.connection.execute(
            "SELECT point_id, scope, catalog, document_id, title, position, text, record_sha, vector "
            "FROM chunks JOIN embeddings USING (scope, text_sha) WHERE state = 'wanted' "
            "ORDER BY point_id LIMIT ?",
            (limit,),
        )
        names = ("scope", "catalog", "document_id", "title", "position", "text", "record_sha")
        return [
            Point(
                point_id,
                validated_vectors([json.loads(vector)], 1, self.dimension)[0],
                dict(zip(names, payload, strict=True)),
            )
            for point_id, *payload, vector in rows
        ]

    def mark_stored(self, ids: list[str]) -> None:
        with self.transaction() as db:
            db.executemany("UPDATE chunks SET state = 'stored' WHERE point_id = ?", [(i,) for i in ids])

    def points_to_remove(self, limit: int) -> list[tuple[str, str, str]]:
        """Skip documents whose new chunks are not stored yet, so an update never leaves a hole."""
        return self.connection.execute(
            "SELECT scope, catalog, point_id FROM chunks c WHERE state = 'removing' AND NOT EXISTS ("
            "SELECT 1 FROM chunks w WHERE w.scope = c.scope AND w.catalog = c.catalog "
            "AND w.document_id = c.document_id AND w.state = 'wanted') "
            "ORDER BY scope, catalog, point_id LIMIT ?",
            (limit,),
        ).fetchall()

    def forget(self, ids: list[str]) -> None:
        """Drop removed chunks, and each vector that no other chunk in its scope uses."""
        with self.transaction() as db:
            for point_id in ids:
                scope, digest = db.execute(
                    "DELETE FROM chunks WHERE point_id = ? RETURNING scope, text_sha", (point_id,)
                ).fetchone()
                db.execute(
                    "DELETE FROM embeddings WHERE scope = ? AND text_sha = ? AND NOT EXISTS "
                    "(SELECT 1 FROM chunks WHERE scope = ? AND text_sha = ?)",
                    (scope, digest, scope, digest),
                )

    def purge(self) -> None:
        """Empty the write-ahead log, which still holds text that was deleted from the tables."""
        if self.connection.execute("PRAGMA wal_checkpoint(TRUNCATE)").fetchone()[0]:
            raise RuntimeError("SQLite could not empty its write-ahead log")

    def compare(self, scope: str, catalog: str, found: dict[str, object]) -> list[str]:
        """Queue missing or outdated points again, and return the IDs that should not exist."""
        expected = dict(
            self.connection.execute(
                "SELECT point_id, record_sha FROM chunks WHERE scope = ? AND catalog = ?", (scope, catalog)
            )
        )
        repair = [(i,) for i, record in expected.items() if found.get(i) != record]
        with self.transaction() as db:
            db.executemany(
                "UPDATE chunks SET state = 'wanted' WHERE point_id = ? AND state = 'stored'", repair
            )
        return sorted(found.keys() - expected.keys())

    def counts(self) -> dict[str, int]:
        states = dict(self.connection.execute("SELECT state, COUNT(*) FROM chunks GROUP BY state"))
        vectors = self.connection.execute("SELECT COUNT(*) FROM embeddings").fetchone()[0]
        return {**{s: states.get(s, 0) for s in ("wanted", "stored", "removing")}, "vectors": vectors}


async def settle(cleanup: Coroutine[Any, Any, None]) -> None:
    """Finish the cleanup even if the caller is cancelled, then pass the cancellation on."""
    task = asyncio.create_task(cleanup)
    interrupted = None
    while not task.done():
        try:
            await asyncio.wait({task})
        except asyncio.CancelledError as error:
            interrupted = error
    task.result()
    if interrupted is not None:
        raise interrupted


class Indexer:
    """Borrow an embedding model and a vector store. Use one indexer per manifest file.

    Each change is saved to the manifest first and applied afterwards. If anything
    fails, call resume() or make the next change, and the remaining steps run again.
    A put that was interrupted while saving many documents has to be repeated.
    """

    def __init__(
        self,
        database: Path,
        identity: Identity,
        model: EmbeddingModel,
        store: VectorStore,
        *,
        max_chars: int = 1200,
        batch_size: int = 32,
        max_batch_bytes: int = 65_536,
        concurrency: int = 2,
        capacity: CapacityShare | None = None,
    ):
        limits = {"max_chars": max_chars, "batch_size": batch_size, "max_batch_bytes": max_batch_bytes}
        for name, value in limits.items():
            if type(value) is not int or value < 1:
                raise ValueError(f"{name} must be a positive integer")
        if 4 * max_chars > max_batch_bytes:
            raise ValueError("max_batch_bytes must fit a chunk of max_chars four-byte characters")
        self.database, self.identity, self.model, self.store = database, identity, model, store
        self.max_chars, self.batch_size, self.max_batch_bytes = max_chars, batch_size, max_batch_bytes
        self.concurrency, self.capacity = concurrency, capacity
        self._lock = asyncio.Lock()

    async def __aenter__(self) -> Indexer:
        # SQLite connections belong to one thread, which also puts all manifest changes in order.
        self._executor = ThreadPoolExecutor(max_workers=1, thread_name_prefix="rag-index")
        opening = self._executor.submit(Manifest, self.database, self.identity, self.max_chars)
        try:
            self._manifest = await asyncio.wrap_future(opening)
        except BaseException:
            # Cancelling the wait does not stop a constructor that is already running.
            await settle(self._close(opening))
            raise
        self._opening = opening
        return self

    async def __aexit__(self, *_: object) -> None:
        async def drain() -> None:
            async with self._lock:
                await self._close(self._opening)

        await settle(drain())

    async def _close(self, opening: Future[Manifest]) -> None:
        """Release the file on its own thread, behind any work that a cancelled caller left running."""

        def close() -> None:
            if not opening.cancelled() and opening.exception() is None:
                opening.result().connection.close()

        self._executor.submit(close)
        await asyncio.to_thread(self._executor.shutdown)

    async def _local(self, function, *args):
        return await asyncio.get_running_loop().run_in_executor(self._executor, function, *args)

    async def put(self, documents: Iterable[SourceDocument]) -> None:
        """Add or replace documents. Others keep their contents."""
        async with self._lock:
            for document in documents:
                await self._local(self._manifest.record, document)
            await self._apply()

    async def delete(self, scope: str, catalog: str, document_ids: Iterable[str]) -> None:
        """Remove documents, their saved text and the vectors that nothing else uses."""
        async with self._lock:
            await self._remove_documents(scope, catalog, set(document_ids), others=False)
            await self._apply()

    async def replace_catalog(
        self, scope: str, catalog: str, documents: AsyncIterable[SourceDocument]
    ) -> None:
        """Make a catalog match a complete listing. A listing that raises removes nothing."""
        async with self._lock:
            listed: set[str] = set()
            async for document in documents:
                if (document.scope, document.catalog) != (scope, catalog) or document.id in listed:
                    raise ValueError("List each document once, all from the same scope and catalog")
                await self._local(self._manifest.record, document)
                listed.add(document.id)
            await self._remove_documents(scope, catalog, listed, others=True)
            await self._apply()

    async def _remove_documents(self, scope: str, catalog: str, ids: set[str], *, others: bool) -> None:
        await self._local(partial(self._manifest.remove_documents, scope, catalog, ids, others=others))

    async def resume(self) -> None:
        """Finish whatever an earlier failure or crash left undone."""
        async with self._lock:
            await self._apply()

    async def reconcile(self, scope: str, catalog: str) -> None:
        """Repair points that changed behind the manifest, such as a timed-out write applied late."""
        async with self._lock:
            await self._apply()
            found = {}
            async with aclosing(self.store.scan(scope, catalog)) as points:
                async for point_id, record in points:
                    found[point_id] = record
            unexpected = await self._local(self._manifest.compare, scope, catalog, found)
            for start in range(0, len(unexpected), self.batch_size):
                await self.store.delete(scope, catalog, unexpected[start : start + self.batch_size])
            await self._apply()

    async def counts(self) -> dict[str, int]:
        return await self._local(self._manifest.counts)

    async def _apply(self) -> None:
        # Deleted documents go first, so that a failing model cannot keep them searchable.
        await self._remove()
        for scope in await self._local(self._manifest.scopes_without_vectors):
            await self._embed(scope)
        while points := await self._local(self._manifest.points_to_store, self.batch_size):
            ids = [point.id for point in points]
            await self.store.upsert(points)
            await self._local(self._manifest.mark_stored, ids)
        await self._remove()

    async def _remove(self) -> None:
        removed = False
        while rows := await self._local(self._manifest.points_to_remove, self.batch_size):
            removed = True
            for (scope, catalog), group in groupby(rows, key=lambda row: row[:2]):
                ids = [point_id for _, _, point_id in group]
                await self.store.delete(scope, catalog, list(ids))
                await self._local(self._manifest.forget, ids)
        if removed:
            await self._local(self._manifest.purge)

    async def _embed(self, scope: str) -> None:
        """Embed one scope at a time, so a request never mixes tenants."""
        max_pending = 2 * self.batch_size * self.concurrency

        async def texts() -> AsyncIterator[tuple[str, str]]:
            after = ""
            while page := await self._local(
                self._manifest.texts_without_vectors, scope, after, 2 * self.batch_size
            ):
                for row in page:
                    yield row
                after = page[-1][0]

        async def embed(rows: list[tuple[str, str]]) -> list[None]:
            vectors = await self.model.embed([text for _, text in rows])
            checked = validated_vectors(vectors, len(rows), self.identity.dimension)
            # Save before the next step, so a later failure never pays for these again.
            await self._local(self._manifest.save_vectors, scope, [digest for digest, _ in rows], checked)
            return [None] * len(rows)

        batcher = AsyncBatcher.from_callable(
            embed,
            max_batch_size=self.batch_size,
            max_batch_cost=self.max_batch_bytes,
            item_cost=lambda row: len(row[1].encode("utf-8")),
            max_queue_size=max_pending,
            concurrency=self.concurrency,
            capacity=self.capacity,
            processor_context=Context(),
            log_exceptions=False,
        )
        try:
            async with aclosing(batcher.map(texts(), max_pending=max_pending)) as results:
                async for _ in results:
                    pass
        finally:
            # Keep the manifest until running calls are saved, however often the caller is cancelled.
            await settle(batcher.stop())
