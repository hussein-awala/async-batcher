from __future__ import annotations

import asyncio

import pytest
import pytest_asyncio

pytest.importorskip("sqlalchemy")
pytest.importorskip("aiosqlite")

from async_batcher.sqlalchemy.write import AsyncSqlalchemyWriteBatcher  # noqa: E402
from sqlalchemy import Column, ForeignKey, Integer, MetaData, String, Table, select  # noqa: E402
from sqlalchemy.exc import IntegrityError  # noqa: E402
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker, create_async_engine  # noqa: E402


@pytest_asyncio.fixture
async def database():
    engine = create_async_engine("sqlite+aiosqlite://")
    table = Table(
        "records",
        MetaData(),
        Column("id", Integer, primary_key=True),
        Column("name", String, server_default="fallback"),
    )
    async with engine.begin() as connection:
        await connection.run_sync(table.create)
    try:
        yield engine, table
    finally:
        await engine.dispose()


@pytest.mark.parametrize("returning", [False, True])
@pytest.mark.parametrize("reverse", [False, True])
@pytest.mark.asyncio
async def test_core_inserts_preserve_each_items_columns_and_result_order(database, returning, reverse):
    engine, table = database
    batch = [{"id": 7}, {"id": 2, "name": "Two"}, {"id": 8, "name": None}, {"id": 1, "name": "One"}]
    if reverse:
        batch.reverse()
    expected = [(item["id"], item.get("name", "fallback")) for item in batch]
    batcher = AsyncSqlalchemyWriteBatcher(
        model=table, async_engine=engine, returning=[table.c.id, table.c.name] if returning else None
    )
    result = await batcher.process_batch(batch)
    assert result == (expected if returning else None)
    async with engine.connect() as connection:
        assert (await connection.execute(select(table).order_by(table.c.id))).all() == sorted(expected)


@pytest.mark.asyncio
async def test_default_only_rows_keep_their_position_between_other_insert_shapes(database):
    engine, table = database
    batcher = AsyncSqlalchemyWriteBatcher(
        model=table, async_engine=engine, returning=[table.c.id, table.c.name]
    )
    assert await batcher.process_batch([{}, {"name": "named"}, {}]) == [
        (1, "fallback"),
        (2, "named"),
        (3, "fallback"),
    ]


@pytest.mark.parametrize("returning", [False, True])
@pytest.mark.asyncio
async def test_later_insert_failure_rolls_back_every_parameter_group(database, returning):
    engine, table = database
    batcher = AsyncSqlalchemyWriteBatcher(
        model=table, async_engine=engine, returning=[table.c.id] if returning else None
    )
    with pytest.raises(IntegrityError):
        await batcher.process_batch([{"id": 1}, {"id": 2, "name": "Two"}, {"id": 1, "name": "duplicate"}])
    async with engine.connect() as connection:
        assert (await connection.execute(select(table))).all() == []


@pytest.mark.asyncio
async def test_cancellation_between_insert_groups_rolls_back_earlier_rows(database):
    engine, table = database
    second_group_started = asyncio.Event()
    release_second_group = asyncio.Event()

    class GatedSession(AsyncSession):
        async def execute(self, *args, **kwargs):
            if kwargs["params"][0]["id"] == 2:
                second_group_started.set()
                await release_second_group.wait()
            return await super().execute(*args, **kwargs)

    batcher = AsyncSqlalchemyWriteBatcher(model=table, async_engine=engine)
    batcher.async_session_maker = async_sessionmaker(engine, class_=GatedSession)
    task = asyncio.create_task(batcher.process_batch([{"id": 1}, {"id": 2, "name": "Two"}]))
    try:
        await asyncio.wait_for(second_group_started.wait(), 2)
        task.cancel()
        with pytest.raises(asyncio.CancelledError):
            await task
        async with engine.connect() as connection:
            assert (await connection.execute(select(table))).all() == []
    finally:
        release_second_group.set()
        task.cancel()
        await asyncio.gather(task, return_exceptions=True)


@pytest.mark.parametrize("middle", [{"id": 2}, {"id": 2, "name": "skipped"}])
@pytest.mark.asyncio
async def test_short_returning_rolls_back_every_insert_group_and_allows_reuse(database, middle):
    engine, table = database
    async with engine.begin() as connection:
        await connection.exec_driver_sql(
            "CREATE TRIGGER skip_second BEFORE INSERT ON records "
            "WHEN NEW.id = 2 BEGIN SELECT RAISE(IGNORE); END"
        )
    batcher = AsyncSqlalchemyWriteBatcher(model=table, async_engine=engine, returning=table.c.id)
    with pytest.raises(ValueError, match="RETURNING"):
        await batcher.process_batch([{"id": 1}, middle, {"id": 3}])
    async with engine.connect() as connection:
        assert (await connection.execute(select(table))).all() == []
    assert await batcher.process_batch([{"id": 1}, {"id": 3}]) == [(1,), (3,)]


@pytest_asyncio.fixture
async def deferred_children(database):
    engine, parent = database
    children = Table(
        "children",
        parent.metadata,
        Column("id", Integer, primary_key=True),
        Column("parent", Integer, ForeignKey(parent.c.id, deferrable=True, initially="DEFERRED")),
    )
    async with engine.begin() as connection:
        await connection.exec_driver_sql("PRAGMA foreign_keys = ON")
        await connection.run_sync(children.create)
        await connection.execute(parent.insert(), {"id": 1})
    return engine, children


@pytest.mark.asyncio
async def test_static_pool_rollback_preserves_a_successful_peer_batch(deferred_children):
    engine, children = deferred_children
    inserted = asyncio.Event()
    second_started = asyncio.Event()
    events = []

    class PausedSession(AsyncSession):
        async def execute(self, *args, **kwargs):
            events.append("insert")
            result = await super().execute(*args, **kwargs)
            inserted.set()
            await second_started.wait()
            return result

    batcher = AsyncSqlalchemyWriteBatcher(
        model=children, async_engine=engine, returning=children.c.id, concurrency=2
    )
    batcher.async_session_maker = async_sessionmaker(engine, class_=PausedSession)

    async def insert_invalid():
        await inserted.wait()
        second_started.set()
        with pytest.raises(IntegrityError):
            await batcher.process_batch([{"id": 2, "parent": 2}])

    async with asyncio.timeout(5), asyncio.TaskGroup() as group:
        group.create_task(insert_invalid())
        assert await batcher.process_batch([{"id": 1, "parent": 1}]) == [(1,)]
        events.append("committed")

    assert events == ["insert", "committed", "insert"]
    async with engine.connect() as connection:
        assert (await connection.execute(select(children))).all() == [(1, 1)]


@pytest.mark.asyncio
async def test_deferred_commit_error_discards_returning_rows_and_allows_reuse(deferred_children):
    engine, children = deferred_children
    valid = {"id": 1, "parent": 1}
    missing_parent = {"id": 2, "parent": 2}
    async with AsyncSqlalchemyWriteBatcher(
        model=children, async_engine=engine, returning=children.c.id, max_batch_size=2, max_queue_time=1
    ) as batcher:
        async with asyncio.timeout(5):
            # Both INSERTs produce rows. Only the deferred constraint at COMMIT fails.
            errors = await asyncio.gather(
                batcher.process(valid), batcher.process(missing_parent), return_exceptions=True
            )
            assert all(isinstance(error, IntegrityError) for error in errors)
            async with engine.connect() as connection:
                assert (await connection.execute(select(children))).all() == []
            assert await asyncio.gather(batcher.process(valid), batcher.process({"id": 2, "parent": 1})) == [
                (1,),
                (2,),
            ]


@pytest.mark.asyncio
async def test_cancelling_one_caller_after_insert_preserves_transaction_and_peer_row(database):
    engine, table = database
    inserted = asyncio.Event()
    release = asyncio.Event()

    class PausedSession(AsyncSession):
        async def execute(self, *args, **kwargs):
            result = await super().execute(*args, **kwargs)
            inserted.set()
            await release.wait()
            return result

    batcher = AsyncSqlalchemyWriteBatcher(
        model=table, async_engine=engine, returning=table.c.name, max_batch_size=2, max_queue_time=1
    )
    batcher.async_session_maker = async_sessionmaker(engine, class_=PausedSession)
    first, peer = [asyncio.create_task(batcher.process({"name": name})) for name in ("first", "peer")]
    try:
        async with asyncio.timeout(5):
            await inserted.wait()
            first.cancel()
            with pytest.raises(asyncio.CancelledError):
                await first
            assert not peer.done()
            release.set()
            assert await peer == ("peer",)
    finally:
        release.set()
        await batcher.stop(force=True, timeout=5)
        await asyncio.gather(first, peer, return_exceptions=True)

    async with engine.connect() as connection:
        assert (await connection.execute(select(table).order_by(table.c.id))).all() == [
            (1, "first"),
            (2, "peer"),
        ]
