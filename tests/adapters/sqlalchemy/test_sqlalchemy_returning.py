from __future__ import annotations

import pytest
import pytest_asyncio

pytest.importorskip("sqlalchemy")
pytest.importorskip("aiosqlite")

from async_batcher.sqlalchemy.write import AsyncSqlalchemyWriteBatcher  # noqa: E402
from sqlalchemy import Column, Integer, MetaData, String, Table  # noqa: E402
from sqlalchemy.ext.asyncio import create_async_engine  # noqa: E402
from sqlalchemy.orm import registry  # noqa: E402


@pytest_asyncio.fixture
async def database():
    engine = create_async_engine("sqlite+aiosqlite://")
    table = Table("records", MetaData(), Column("id", Integer, primary_key=True), Column("name", String))
    async with engine.begin() as connection:
        await connection.run_sync(table.create)
    try:
        yield engine, table
    finally:
        await engine.dispose()


@pytest.mark.asyncio
async def test_returning_accepts_a_sql_expression(database):
    engine, table = database
    batcher = AsyncSqlalchemyWriteBatcher(model=table, async_engine=engine, returning=table.c.id + 1)
    assert await batcher.process_batch([{"id": 30, "name": "One"}]) == [(31,)]


@pytest.mark.parametrize("container", [list, tuple])
@pytest.mark.asyncio
async def test_returning_preserves_input_order(database, container):
    engine, table = database
    batcher = AsyncSqlalchemyWriteBatcher(
        model=table, async_engine=engine, returning=container([table.c.id, table.c.name])
    )
    batch = [{"id": i, "name": f"Name {i}"} for i in [9, 1, 5, 2]]
    assert await batcher.process_batch(batch) == [(i, f"Name {i}") for i in [9, 1, 5, 2]]


def test_bulk_update_rejects_returning_before_execution():
    table = Table("records", MetaData(), Column("id", Integer, primary_key=True))

    class Record:
        pass

    mapper_registry = registry()
    mapper_registry.map_imperatively(Record, table)
    try:
        with pytest.raises(ValueError, match="RETURNING is not supported for bulk UPDATE"):
            AsyncSqlalchemyWriteBatcher(
                model=Record, async_engine=None, operation="update", returning=Record.id
            )
    finally:
        mapper_registry.dispose()


@pytest.mark.asyncio
@pytest.mark.parametrize("enabled", [False, True])
async def test_empty_and_nonempty_inserts_use_the_same_returning_snapshot(database, enabled):
    engine, table = database
    returning = [table.c.id] if enabled else []
    batcher = AsyncSqlalchemyWriteBatcher(model=table, async_engine=engine, returning=returning)
    returning[:] = [] if enabled else [table.c.id]
    assert await batcher.process_batch([]) == ([] if enabled else None)
    assert await batcher.process_batch([{"id": 1}]) == ([(1,)] if enabled else None)
