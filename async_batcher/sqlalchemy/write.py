from __future__ import annotations

import asyncio
from contextlib import nullcontext
from itertools import groupby
from typing import TYPE_CHECKING, Any, Literal

from sqlalchemy import Row, insert, inspect, update
from sqlalchemy.ext.asyncio import async_sessionmaker
from sqlalchemy.orm import Mapper
from sqlalchemy.pool import StaticPool

from async_batcher.batcher import AsyncBatcher

if TYPE_CHECKING:
    from collections.abc import Sequence

    from sqlalchemy.ext.asyncio import AsyncEngine, AsyncSession


class AsyncSqlalchemyWriteBatcher(AsyncBatcher[dict[str, Any], Row[tuple[Any, ...]] | None]):
    """Batch SQLAlchemy inserts or ORM updates.

    Bulk updates require a mapped ORM class and primary-key values in each item.
    Core Table objects are supported for inserts only: their UPDATE statements do
    not automatically add the primary-key filters needed for per-item updates.
    """

    def __init__(
        self,
        model: Any,
        async_engine: AsyncEngine,
        operation: Literal["insert", "update"] = "insert",
        returning: Any = None,
        **kwargs,
    ):
        if operation not in ["insert", "update"]:
            raise ValueError(f"Invalid operation: {operation}")
        if operation == "update" and not isinstance(inspect(model, raiseerr=False), Mapper):
            raise ValueError("Bulk UPDATE requires a mapped ORM class with primary-key values in each item")
        super().__init__(**kwargs)
        self.model = model
        self.async_engine = async_engine
        self.async_session_maker = async_sessionmaker(
            bind=async_engine,
            autocommit=False,
            autoflush=False,
            expire_on_commit=False,
        )
        self.operation = operation
        self.returning = returning
        if returning is None:
            self._returning_columns = []
        elif isinstance(returning, list | tuple):
            self._returning_columns = list(returning)
        else:
            self._returning_columns = [returning]
        if operation == "update" and self._returning_columns:
            raise ValueError("RETURNING is not supported for bulk UPDATE operations")
        # StaticPool shares a single connection, so one session's rollback
        # could otherwise undo a different batch's successful writes.
        self._transaction_guard = (
            asyncio.Lock() if isinstance(async_engine.pool, StaticPool) else nullcontext()
        )

    async def process_batch(self, batch: list[dict[str, Any]]) -> Sequence[Row[tuple[Any, ...]]] | None:
        if not batch:
            return [] if self._returning_columns else None
        session: AsyncSession
        async with self._transaction_guard, self.async_session_maker() as session, session.begin():
            if self.operation == "insert":
                statement = insert(self.model)
            elif self.operation == "update":
                statement = update(self.model)
            if self._returning_columns:
                statement = statement.returning(*self._returning_columns, sort_by_parameter_order=True)
            parameter_batches = [batch]
            if self.operation == "insert":
                # Core INSERT determines its columns from the first parameter set.
                # Keep adjacent shapes together so omitted fields retain defaults
                # without dropping values or changing input/RETURNING order.
                parameter_batches = [list(items) for _, items in groupby(batch, key=frozenset)]
            results = []
            for parameters in parameter_batches:
                res = await session.execute(statement=statement, params=parameters)
                if self._returning_columns:
                    rows = res.all()
                    if len(rows) != len(parameters):
                        raise ValueError("INSERT RETURNING must yield one row per input")
                    results.extend(rows)
        if self._returning_columns:
            return results
