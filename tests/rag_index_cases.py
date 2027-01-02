"""Shared RAG index cases: a file-backed store, and a child process that dies at a chosen step."""

from __future__ import annotations

import asyncio
import json
import os
import sqlite3
import subprocess
import sys
from contextlib import closing
from pathlib import Path

from examples.recipes.durable_embeddings import Identity
from examples.recipes.rag_index import Indexer, SourceDocument

IDENTITY = Identity("test", "model", "v1", "none", "document", 2, "index")
STEPS = ("embedded", "saved", "upserted", "marked", "deleted")

BEFORE = [
    SourceDocument("north", "help", "a", "alpha\n\nbeta\n\ngamma", "Title"),
    SourceDocument("north", "help", "b", "delta"),
    SourceDocument("south", "help", "a", "alpha\n\nbeta"),
]
# Inserts, replaces and keeps chunks. Document b is deleted separately.
AFTER = [SourceDocument("north", "help", "a", "new\n\nalpha\n\nbeta two\n\ngamma", "Title")]


class Model:
    """Return a vector that identifies its text, and log every text it was paid for."""

    def __init__(self, log: Path | None = None):
        self.log, self.calls = log, []

    async def embed(self, texts):
        self.calls.append(list(texts))
        if self.log is not None:
            with self.log.open("a") as stream:
                stream.writelines(json.dumps(text) + "\n" for text in texts)
        return [[float(len(text)), float(sum(text.encode()) % 997)] for text in texts]

    @property
    def texts(self):
        return [text for call in self.calls for text in call]


class FileStore:
    """Store points in SQLite, so that they outlive a killed process."""

    def __init__(self, database: Path):
        self.database = database
        with closing(sqlite3.connect(database)) as db, db:
            db.execute(
                "CREATE TABLE IF NOT EXISTS points "
                "(id TEXT PRIMARY KEY, scope TEXT, catalog TEXT, vector TEXT, payload TEXT)"
            )

    async def upsert(self, points):
        with closing(sqlite3.connect(self.database)) as db, db:
            db.executemany(
                "INSERT OR REPLACE INTO points VALUES (?, ?, ?, ?, ?)",
                [
                    (
                        p.id,
                        p.payload["scope"],
                        p.payload["catalog"],
                        json.dumps(p.vector),
                        json.dumps(p.payload),
                    )
                    for p in points
                ],
            )

    async def delete(self, scope, catalog, ids):
        with closing(sqlite3.connect(self.database)) as db, db:
            db.executemany(
                "DELETE FROM points WHERE id = ? AND scope = ? AND catalog = ?",
                [(i, scope, catalog) for i in ids],
            )

    async def scan(self, scope, catalog):
        for identifier, (_, payload) in self.contents().items():
            if (payload["scope"], payload["catalog"]) == (scope, catalog):
                yield identifier, payload.get("record_sha")

    def contents(self):
        with closing(sqlite3.connect(self.database)) as db:
            rows = db.execute("SELECT id, vector, payload FROM points").fetchall()
        return {i: (json.loads(vector), json.loads(payload)) for i, vector, payload in rows}


def die_after(step, indexer):
    """Kill this process once the named step has taken effect but before the next one starts."""

    def wrap(owner, name):
        original = getattr(owner, name)

        def sync(*args):
            original(*args)
            os._exit(23)

        async def asynchronous(*args):
            await original(*args)
            os._exit(23)

        setattr(owner, name, asynchronous if asyncio.iscoroutinefunction(original) else sync)

    owner, name = {
        "embedded": (indexer.model, "embed"),
        "saved": (indexer._manifest, "save_vectors"),
        "upserted": (indexer.store, "upsert"),
        "marked": (indexer._manifest, "mark_stored"),
        "deleted": (indexer.store, "delete"),
    }[step]
    wrap(owner, name)


async def update_and_die(directory: Path, step: str, store) -> None:
    async with Indexer(directory / "manifest.sqlite", IDENTITY, Model(directory / "paid"), store) as indexer:
        die_after(step, indexer)
        await indexer.put(AFTER)


def crash(script: str, *args: object) -> None:
    """Run the script in a child process and require that it died at the chosen step."""
    result = subprocess.run(
        [sys.executable, "-B", "-c", script, *map(str, args)],
        env=os.environ | {"PYTHONPATH": str(Path(__file__).resolve().parents[1])},
        capture_output=True,
        timeout=30,
        check=False,
    )
    assert result.returncode == 23, result.stderr.decode()


def paid(directory: Path) -> list[str]:
    path = directory / "paid"
    return sorted(json.loads(line) for line in path.read_text().splitlines()) if path.exists() else []
