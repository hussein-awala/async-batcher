from __future__ import annotations

import asyncio
import sqlite3
import threading
from contextlib import closing
from dataclasses import replace

import pytest
from async_batcher import Capacity
from examples.recipes import rag_index
from examples.recipes.rag_index import Indexer, Manifest, Point, SourceDocument, split_paragraphs

from tests.rag_index_cases import AFTER, BEFORE, IDENTITY, STEPS, FileStore, Model, crash, paid

pytestmark = pytest.mark.asyncio


def document(text, *, scope="north", catalog="help", id="a", title=""):
    return SourceDocument(scope, catalog, id, text, title)


def texts(store, scope="north"):
    """Return the stored texts of a scope in reading order."""
    rows = [payload for _, payload in store.contents().values() if payload["scope"] == scope]
    return [p["text"] for p in sorted(rows, key=lambda p: (p["document_id"], p["position"]))]


@pytest.fixture
def store(tmp_path):
    return FileStore(tmp_path / "store.sqlite")


def indexer(tmp_path, model, store, **options):
    return Indexer(tmp_path / "manifest.sqlite", IDENTITY, model, store, **options)


async def fresh_contents(tmp_path, documents):
    """Index the final documents from nothing, as an independent expected result."""
    directory = tmp_path / "fresh"
    directory.mkdir()
    store = FileStore(directory / "store.sqlite")
    async with indexer(directory, Model(), store) as index:
        await index.put(documents)
    return store.contents()


async def test_updates_embed_only_new_text_and_keep_other_chunk_ids(tmp_path, store):
    model = Model()
    async with indexer(tmp_path, model, store) as index:
        await index.put([document("one\n\ntwo\n\ntwo")])
        assert sorted(model.texts) == ["one", "two"]
        first = store.contents()
        assert texts(store) == ["one", "two", "two"]

        await index.put([document("one\n\ntwo\n\ntwo")])
        assert len(model.texts) == 2

        # Insert, move and retitle. Only the inserted paragraph is paid for.
        await index.put([document("two\n\nnew\n\none\n\ntwo", title="T")])
        assert model.texts[2:] == ["new"]
        assert texts(store) == ["two", "new", "one", "two"]
        second = store.contents()
        assert first.keys() < second.keys()
        assert all(payload["title"] == "T" for _, payload in second.values())
        assert all(first[i][0] == second[i][0] for i in first)

        await index.put([document("new")])
        assert texts(store) == ["new"]
        assert await index.counts() == {"wanted": 0, "stored": 1, "removing": 0, "vectors": 1}
    assert len(model.texts) == 3


async def test_tenants_share_neither_requests_nor_vectors_nor_deletes(tmp_path, store):
    model = Model()
    async with indexer(tmp_path, model, store) as index:
        await index.put([document("same", scope="north"), document("same", scope="south")])
        assert model.calls == [["same"], ["same"]]
        await index.put([document("same", catalog="other")])
        assert len(model.calls) == 2
        await index.delete("north", "help", ["a", "unknown"])
        assert texts(store, "south") == ["same"]
        assert texts(store, "north") == ["same"]  # The other catalog still uses its vector.
        await index.delete("north", "other", ["a"])
        assert texts(store, "north") == []
        assert (await index.counts())["vectors"] == 1
    for path in tmp_path.glob("manifest.sqlite*"):
        assert b"north" not in path.read_bytes()


@pytest.mark.parametrize("step", STEPS)
async def test_killed_process_resumes_to_the_same_index(tmp_path, store, step):
    async with indexer(tmp_path, Model(), store) as index:
        await index.put(BEFORE)
    await asyncio.to_thread(
        crash,
        "import asyncio, sys; from pathlib import Path; "
        "from tests.rag_index_cases import FileStore, update_and_die; "
        "root = Path(sys.argv[1]); "
        "asyncio.run(update_and_die(root, sys.argv[2], FileStore(root / 'store.sqlite')))",
        tmp_path,
        step,
    )
    if step in ("upserted", "marked"):
        # Searchers can see both versions here, but never a missing paragraph.
        assert {"beta", "beta two", "new"} <= set(texts(store))
    async with indexer(tmp_path, Model(tmp_path / "paid"), store) as index:
        await index.resume()
        assert await index.counts() == {"wanted": 0, "stored": 7, "removing": 0, "vectors": 7}
    # Only a reply lost before it was saved is paid for again.
    assert paid(tmp_path) == sorted(["beta two", "new"] * (2 if step == "embedded" else 1))
    assert store.contents() == await fresh_contents(tmp_path, [*AFTER, *BEFORE[1:]])


@pytest.mark.parametrize("operation", ["upsert", "delete"])
@pytest.mark.parametrize("applied", [True, False])
async def test_lost_acknowledgement_replays_without_another_model_call(
    tmp_path, store, monkeypatch, operation, applied
):
    model = Model()
    original = getattr(store, operation)

    async def lose(*args):
        if applied:
            await original(*args)
        raise ConnectionError("response lost")

    async with indexer(tmp_path, model, store) as index:
        await index.put(BEFORE)
        calls = len(model.texts)
        with monkeypatch.context() as patch:
            patch.setattr(store, operation, lose)
            with pytest.raises(ConnectionError):
                await index.put(AFTER)
        await index.resume()
        assert len(model.texts) == calls + 2
    assert store.contents() == await fresh_contents(tmp_path, [*AFTER, *BEFORE[1:]])


async def test_deleted_document_disappears_even_while_the_model_fails(tmp_path, store):
    model = Model()
    async with indexer(tmp_path, model, store) as index:
        await index.put([document("old"), document("secret", id="b")])

        async def fail(texts):
            raise ConnectionError("provider down")

        working, model.embed = model.embed, fail
        with pytest.raises(ConnectionError):
            await index.put([document("new")])
        with pytest.raises(ConnectionError):
            await index.delete("north", "help", ["b"])
        # The updated document keeps its old text until the new text is stored.
        assert texts(store) == ["old"]
        model.embed = working
        await index.resume()
        assert texts(store) == ["new"]


async def test_chunk_that_returns_while_its_delete_is_uncertain_is_written_again(tmp_path, store):
    async with indexer(tmp_path, Model(), store) as index:
        await index.put([document("one\n\ntwo")])
        delete = store.delete

        async def lose(*args):
            await delete(*args)
            raise ConnectionError("response lost")

        store.delete = lose
        with pytest.raises(ConnectionError):
            await index.put([document("one")])
        store.delete = delete
        await index.put([document("one\n\ntwo")])
    assert texts(store) == ["one", "two"]


@pytest.mark.parametrize("bad", [[], [[1.0]], [[1.0, float("nan")]]])
async def test_invalid_vectors_are_not_saved(tmp_path, store, bad):
    model = Model()
    async with indexer(tmp_path, model, store) as index:
        working = model.embed

        async def embed(texts):
            return bad

        model.embed = embed
        with pytest.raises(ValueError):
            await index.put([document("one")])
        assert (await index.counts())["vectors"] == 0
        assert store.contents() == {}
        model.embed = working
        await index.resume()
    assert texts(store) == ["one"]


async def listing(*documents, error=None):
    for item in documents:
        yield item
    if error:
        raise error


async def test_only_a_complete_listing_removes_unlisted_documents(tmp_path, store):
    a, b, other = document("a"), document("b", id="b"), document("x", catalog="other")
    async with indexer(tmp_path, Model(), store) as index:
        await index.put([a, b, other])
        with pytest.raises(ConnectionError):
            await index.replace_catalog("north", "help", listing(a, error=ConnectionError()))
        for bad in (listing(a, a), listing(other), listing(document("s", scope="south"))):
            with pytest.raises(ValueError, match="once"):
                await index.replace_catalog("north", "help", bad)
        assert sorted(texts(store)) == ["a", "b", "x"]
        await index.replace_catalog("north", "help", listing(document("c", id="c"), b))
        assert sorted(texts(store)) == ["b", "c", "x"]


async def test_reconcile_repairs_late_writes_without_model_calls(tmp_path, store):
    model = Model()
    async with indexer(tmp_path, model, store) as index:
        await index.put([document("old\n\nkept\n\nstale")])
        late = store.contents()
        await index.put([document("kept\n\nstale\n\nnew")])
        expected = store.contents()
        calls = len(model.texts)
        # A delayed write brings back a removed chunk and an outdated position. Another point is lost.
        by_text = {payload["text"]: i for i, (_, payload) in (late | expected).items()}
        with closing(sqlite3.connect(store.database)) as db, db:
            db.execute("DELETE FROM points WHERE id = ?", (by_text["kept"],))
        await store.upsert([Point(by_text[t], *late[by_text[t]]) for t in ("old", "stale")])
        assert store.contents() != expected
        await index.reconcile("north", "help")
        assert store.contents() == expected
        assert len(model.texts) == calls


async def test_manifest_belongs_to_one_open_indexer_and_one_configuration(tmp_path, store):
    async with indexer(tmp_path, Model(), store):
        with pytest.raises(sqlite3.OperationalError, match="locked"):
            async with indexer(tmp_path, Model(), store):
                pass
    for options in ({"identity": replace(IDENTITY, revision="v2")}, {"max_chars": 10}):
        identity = options.pop("identity", IDENTITY)
        with pytest.raises(ValueError, match="another model"):
            async with Indexer(tmp_path / "manifest.sqlite", identity, Model(), store, **options):
                pass


@pytest.mark.parametrize("options", [{"max_chars": 0}, {"batch_size": True}, {"max_batch_bytes": 100}])
async def test_invalid_limits(tmp_path, store, options):
    with pytest.raises(ValueError):
        indexer(tmp_path, Model(), store, **options)


@pytest.mark.parametrize("change", [{"scope": " "}, {"id": ""}, {"text": "a\x00"}, {"title": None}])
async def test_invalid_documents_change_nothing(tmp_path, store, change):
    async with indexer(tmp_path, Model(), store) as index:
        with pytest.raises(ValueError):
            await index.put([replace(document("text"), **change)])
        assert (await index.counts())["wanted"] == 0


async def test_batches_respect_limits_and_shared_capacity(tmp_path, store):
    provider = Capacity(max_concurrent=4)
    share = provider.share(priority=1, max_concurrent=1)
    model = Model()
    running = peak = 0
    embed = model.embed

    async def counted(texts):
        nonlocal running, peak
        running += 1
        peak = max(peak, running)
        await asyncio.sleep(0)
        try:
            return await embed(texts)
        finally:
            running -= 1

    model.embed = counted
    options = {"batch_size": 4, "max_chars": 10, "max_batch_bytes": 40, "concurrency": 3, "capacity": share}
    async with indexer(tmp_path, model, store, **options) as index:
        await index.put([document("\n\n".join(f"é{n:08}" for n in range(30)))])
    assert peak == 1
    assert max(map(len, model.calls)) == 4
    assert all(sum(len(text.encode()) for text in call) <= 40 for call in model.calls)
    assert len(model.texts) == len(texts(store)) == 30
    assert (provider.active, provider.waiting) == (0, 0)


async def test_cancelled_update_closes_cleanly_and_can_resume(tmp_path, store):
    started, release = asyncio.Event(), asyncio.Event()

    class Held(Model):
        async def embed(self, texts):
            started.set()
            await release.wait()
            return await super().embed(texts)

    async with asyncio.timeout(10):
        async with indexer(tmp_path, Held(), store) as index:
            task = asyncio.create_task(index.put([document("one")]))
            await started.wait()
            task.cancel()
            release.set()
            with pytest.raises(asyncio.CancelledError):
                await task
        model = Model()
        async with indexer(tmp_path, model, store) as index:
            await index.resume()
    assert model.texts == []  # The accepted call finished and its vector was saved.
    assert texts(store) == ["one"]


async def test_split_paragraphs():
    assert split_paragraphs(" a \nb\n \n\nc", 10) == ["a b", "c"]
    assert split_paragraphs("one two three", 7) == ["one two", "three"]
    assert split_paragraphs("abcdefgh", 3) == ["abc", "def", "gh"]
    assert split_paragraphs(" \n\n", 3) == []


async def test_interrupted_catalog_replacement_is_saved_whole_or_not_at_all(tmp_path, store):
    """Fail at each manifest write in turn. Removals must never be saved for only some documents."""
    everything = [document(id, id=id) for id in ("a", "b", "c", "d")]
    left = set()
    for failing in range(1, 6):
        directory = tmp_path / str(failing)
        directory.mkdir()
        target = FileStore(directory / "store.sqlite")
        async with indexer(directory, Model(), target) as index:
            await index.put(everything)
            original, writes = index._manifest.transaction, 0

            def transaction(original=original, failing=failing):
                nonlocal writes
                writes += 1
                if writes == failing:
                    raise OSError("interrupted")
                return original()

            index._manifest.transaction = transaction
            try:
                await index.replace_catalog("north", "help", listing(everything[0]))
            except OSError:
                pass
            index._manifest.transaction = original
        async with indexer(directory, Model(), target) as index:
            await index.resume()
        left.add(tuple(sorted(texts(target))))
    assert left == {("a", "b", "c", "d"), ("a",)}


async def test_cancelled_entry_releases_the_manifest(tmp_path, store, monkeypatch):
    opened, release = threading.Event(), threading.Event()
    connections = []  # Keep a reference, so that only an explicit close releases the lock.

    class Gated(Manifest):
        def __init__(self, *args):
            super().__init__(*args)
            connections.append(self.connection)
            opened.set()
            release.wait(5)

    async def enter():
        async with indexer(tmp_path, Model(), store):
            raise AssertionError("Entry was cancelled")

    with monkeypatch.context() as patch:
        patch.setattr(rag_index, "Manifest", Gated)
        task = asyncio.create_task(enter())
        try:
            assert await asyncio.to_thread(opened.wait, 5)
            task.cancel()
            await asyncio.sleep(0)
        finally:
            release.set()
        with pytest.raises(asyncio.CancelledError):
            await task
    async with indexer(tmp_path, Model(), store) as index:
        await index.put([document("one")])
    assert len(connections) == 1


async def test_cancelled_exit_waits_for_the_running_change(tmp_path, store):
    started, release, exiting = asyncio.Event(), asyncio.Event(), asyncio.Event()
    changes = []

    class Held(Model):
        async def embed(self, texts):
            started.set()
            await release.wait()
            return await super().embed(texts)

    async def serve():
        async with indexer(tmp_path, Held(), store) as index:
            changes.append(asyncio.create_task(index.put([document("one")])))
            await started.wait()
            exiting.set()

    async with asyncio.timeout(10):
        server = asyncio.create_task(serve())
        await exiting.wait()
        for _ in range(3):  # Exit keeps waiting however often it is cancelled.
            await asyncio.sleep(0)
            server.cancel()
        await asyncio.sleep(0)
        assert not server.done()
        release.set()
        with pytest.raises(asyncio.CancelledError):
            await server
        await changes[0]
    assert texts(store) == ["one"]


async def test_deleted_text_leaves_the_open_manifest_files(tmp_path, store):
    async with indexer(tmp_path, Model(), store) as index:
        await index.put([document("unique-secret", title="secret-title"), document("kept", id="b")])
        await index.delete("north", "help", ["a"])
        content = b"".join(path.read_bytes() for path in tmp_path.glob("manifest.sqlite*"))
    assert b"kept" in content
    assert b"secret" not in content


async def test_repeatedly_cancelled_update_still_saves_its_running_call(tmp_path, store):
    started, release = asyncio.Event(), asyncio.Event()

    class Held(Model):
        async def embed(self, texts):
            started.set()
            await release.wait()
            return await super().embed(texts)

    async def serve():
        async with indexer(tmp_path, Held(), store) as index:
            change = asyncio.create_task(index.put([document("one")]))
            await started.wait()
            for _ in range(5):
                change.cancel()
                for _ in range(5):  # Let each cancellation reach the cleanup of the one before.
                    await asyncio.sleep(0)
            assert not change.done()
            release.set()
            with pytest.raises(asyncio.CancelledError):
                await change

    async with asyncio.timeout(10):
        await serve()
        model = Model()
        async with indexer(tmp_path, model, store) as index:
            await index.resume()
    assert model.texts == []
    assert texts(store) == ["one"]
