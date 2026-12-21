from __future__ import annotations

import asyncio
import threading
from concurrent.futures import ThreadPoolExecutor
from unittest.mock import patch

import pytest

scylla_module = pytest.importorskip("async_batcher.scylladb.update")
columns = pytest.importorskip("cassandra.cqlengine.columns")
Model = pytest.importorskip("cassandra.cqlengine.models").Model


class DefaultRecord(Model):
    __keyspace__ = "test"
    id = columns.Integer(primary_key=True)
    value = columns.Text()


class ArchiveRecord(DefaultRecord):
    __connection__ = "archive"


class OtherRecord(DefaultRecord):
    __connection__ = "other"


def make_operation(model, operation, record_id=1):
    return scylla_module.WriteOperation(
        operation=operation,
        model=model,
        key={"id": record_id},
        data={"id": record_id, "value": "saved"} if operation == "INSERT" else {"value": "saved"},
    )


@pytest.mark.parametrize("model,connection", [(DefaultRecord, None), (ArchiveRecord, "archive")])
@pytest.mark.parametrize("operation", ["INSERT", "UPDATE", "DELETE"])
def test_writes_use_the_model_connection(model, connection, operation):
    with patch("cassandra.cqlengine.query.conn.execute", return_value=[]) as execute:
        results = scylla_module.AsyncScyllaDbWriteBatcher().process_batch([make_operation(model, operation)])

    assert results == [None]
    execute.assert_called_once()
    assert execute.call_args.kwargs["connection"] == connection


@pytest.mark.parametrize(
    "models", [(DefaultRecord, ArchiveRecord), (ArchiveRecord, DefaultRecord), (ArchiveRecord, OtherRecord)]
)
@pytest.mark.parametrize("operation", ["INSERT", "UPDATE", "DELETE"])
def test_mixed_connections_fail_before_any_write(models, operation):
    batch = [make_operation(model, operation, index) for index, model in enumerate(models)]
    with patch("cassandra.cqlengine.query.conn.execute", return_value=[]) as execute:
        with pytest.raises(ValueError, match="same connection"):
            scylla_module.AsyncScyllaDbWriteBatcher().process_batch(batch)

    execute.assert_not_called()


@pytest.mark.parametrize(
    "invalid",
    [
        {"operation": "INSERT"},
        {"operation": "DELETE", "key": [1]},
        {"operation": "UPDATE", "key": {"id": 2}, "data": {1: "not a column name"}},
    ],
)
def test_invalid_operations_do_not_select_the_connection(invalid):
    batch = [
        scylla_module.WriteOperation(model=OtherRecord, **invalid),
        make_operation(ArchiveRecord, "UPDATE"),
    ]
    with patch("cassandra.cqlengine.query.conn.execute", return_value=[]) as execute:
        results = scylla_module.AsyncScyllaDbWriteBatcher().process_batch(batch)

    assert isinstance(results[0], ValueError)
    assert results[1] is None
    execute.assert_called_once()
    assert execute.call_args.kwargs["connection"] == "archive"


@pytest.mark.parametrize(
    "invalid",
    [
        {"operation": "DELETE", "key": {}},
        {"operation": "UPDATE", "key": {}, "data": {"value": "missing key"}},
        {"operation": "UPDATE", "key": {"id": 2}, "data": {}},
        {"operation": "INSERT", "data": ["invalid"]},
        {"operation": "DELETE", "key": {1: 2}},
        {"operation": "UPDATE", "key": "id", "data": {"value": "invalid"}},
        {"operation": ["DELETE"], "key": {"id": 2}},
    ],
)
def test_invalid_write_arguments_do_not_discard_valid_neighbors(invalid):
    batch = [
        make_operation(ArchiveRecord, "INSERT", 1),
        scylla_module.WriteOperation(model=ArchiveRecord, **invalid),
        make_operation(ArchiveRecord, "INSERT", 3),
    ]
    with patch("cassandra.cqlengine.query.conn.execute", return_value=[]) as execute:
        results = scylla_module.AsyncScyllaDbWriteBatcher().process_batch(batch)

    assert results[0] is results[2] is None
    assert isinstance(results[1], ValueError)
    execute.assert_called_once()
    query = execute.call_args.args[0]
    assert query.count("INSERT INTO") == 2
    assert "DELETE" not in query and "UPDATE" not in query


@pytest.mark.asyncio
async def test_forced_stop_can_return_before_a_scylla_write_finishes():
    loop = asyncio.get_running_loop()
    started = asyncio.Event()
    release = threading.Event()
    completed = []

    def execute(*args, **kwargs):
        loop.call_soon_threadsafe(started.set)
        if not release.wait(timeout=10):
            raise TimeoutError("Scylla write was never released")
        completed.append((threading.get_ident(), kwargs["connection"]))
        return []

    with (
        patch("cassandra.cqlengine.query.conn.execute", side_effect=execute) as write,
        ThreadPoolExecutor(max_workers=1) as executor,
    ):
        batcher = scylla_module.AsyncScyllaDbWriteBatcher(executor=executor, max_batch_size=1)
        request = asyncio.create_task(batcher.process(make_operation(ArchiveRecord, "INSERT")))
        try:
            async with asyncio.timeout(5):
                await started.wait()
                await batcher.stop(force=True)
                with pytest.raises(asyncio.CancelledError):
                    await request
                assert completed == []

                # A second job on this single worker runs after the original write.
                release.set()
                worker_id = await loop.run_in_executor(executor, threading.get_ident)
                assert completed == [(worker_id, "archive")]
                write.assert_called_once()
        finally:
            release.set()
            await batcher.stop(force=True, timeout=5)
            await asyncio.gather(request, return_exceptions=True)


@pytest.mark.asyncio
async def test_late_model_validation_failure_discards_the_partly_built_query():
    validation_error = pytest.importorskip("cassandra.cqlengine").ValidationError
    first = make_operation(ArchiveRecord, "INSERT", 1)
    malformed = make_operation(ArchiveRecord, "INSERT", "not-an-integer")
    with patch("cassandra.cqlengine.query.conn.execute", return_value=[]) as execute:
        async with scylla_module.AsyncScyllaDbWriteBatcher(max_batch_size=2, max_queue_time=1) as batcher:
            async with asyncio.timeout(5):
                errors = await asyncio.gather(
                    batcher.process(first), batcher.process(malformed), return_exceptions=True
                )
                assert all(isinstance(error, validation_error) for error in errors)
                execute.assert_not_called()

                corrected = make_operation(ArchiveRecord, "INSERT", 2)
                assert await asyncio.gather(batcher.process(first), batcher.process(corrected)) == [
                    None,
                    None,
                ]

    execute.assert_called_once()
    query, parameters = execute.call_args.args[:2]
    assert query.count("INSERT INTO") == 2
    assert {value for value in parameters.values() if isinstance(value, int)} == {1, 2}
