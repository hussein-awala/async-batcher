from __future__ import annotations

import asyncio
from unittest.mock import AsyncMock, patch

import pytest
import pytest_asyncio

pytest.importorskip("pymongo")

from async_batcher.mongodb import AsyncMongoDbWriteBatcher, MongoDbNotExecutedError  # noqa: E402
from pymongo import (  # noqa: E402
    AsyncMongoClient,
    DeleteMany,
    DeleteOne,
    InsertOne,
    MongoClient,
    ReplaceOne,
    UpdateMany,
    UpdateOne,
)
from pymongo.errors import ClientBulkWriteException, DuplicateKeyError, InvalidOperation, WriteError  # noqa: E402
from pymongo.results import ClientBulkWriteResult, DeleteResult, InsertOneResult, UpdateResult  # noqa: E402


@pytest_asyncio.fixture
async def client():
    client = AsyncMongoClient("mongodb://localhost:27017", serverSelectionTimeoutMS=50)
    try:
        yield client
    finally:
        await client.close()


def bulk_details(**overrides):
    return {
        "anySuccessful": True,
        "error": None,
        "writeErrors": [],
        "writeConcernErrors": [],
        "insertResults": {},
        "updateResults": {},
        "deleteResults": {},
        **overrides,
    }


@pytest.mark.asyncio
async def test_mixed_operations_route_native_results_in_request_order(client):
    namespace = "db.items"
    operations = [
        InsertOne({"_id": 1}, namespace=namespace),
        UpdateOne({"_id": 1}, {"$set": {"x": 2}}, namespace=namespace),
        DeleteMany({"x": 2}, namespace=namespace),
        ReplaceOne({"_id": 2}, {"x": 3}, upsert=True, namespace=namespace),
        DeleteOne({"_id": 9}, namespace="other.items"),
        UpdateMany({}, {"$inc": {"x": 1}}, namespace=namespace),
    ]
    expected = [
        InsertOneResult(1, True),
        UpdateResult({"n": 1, "nModified": 1}, True, in_client_bulk=True),
        DeleteResult({"n": 2}, True),
        UpdateResult({"n": 1, "nModified": 0, "upserted": {"_id": 2}}, True, in_client_bulk=True),
        DeleteResult({"n": 0}, True),
        UpdateResult({"n": 5, "nModified": 4}, True, in_client_bulk=True),
    ]
    response = ClientBulkWriteResult(
        bulk_details(
            insertResults={0: expected[0]},
            updateResults={5: expected[5], 1: expected[1], 3: expected[3]},
            deleteResults={4: expected[4], 2: expected[2]},
        ),
        acknowledged=True,
        has_verbose_results=True,
    )
    batcher = AsyncMongoDbWriteBatcher(client=client, max_batch_size=len(operations))
    with patch.object(client, "bulk_write", AsyncMock(return_value=response)) as bulk_write:
        try:
            results = await asyncio.wait_for(asyncio.gather(*(batcher.process(op) for op in operations)), 2)
            assert results == expected
            assert results[3].upserted_id == 2
            assert results[3].did_upsert
            assert results[4].deleted_count == 0
            bulk_write.assert_awaited_once_with(operations, ordered=True, verbose_results=True)
        finally:
            await batcher.stop()


@pytest.mark.parametrize("failed_index", [0, 1, 2])
@pytest.mark.parametrize("code,error_type", [(11000, DuplicateKeyError), (121, WriteError)])
@pytest.mark.asyncio
async def test_ordered_write_error_preserves_success_and_marks_unattempted_suffix(
    client, failed_index, code, error_type
):
    operations = [InsertOne({"_id": index}, namespace="db.items") for index in range(3)]
    prefix = {index: InsertOneResult(index, True) for index in range(failed_index)}
    details = {"idx": failed_index, "code": code, "errmsg": "write rejected", "op": {"document": {}}}
    error = ClientBulkWriteException(
        bulk_details(anySuccessful=bool(prefix), insertResults=prefix, writeErrors=[details]), verbose=True
    )
    with patch.object(client, "bulk_write", AsyncMock(side_effect=error)) as bulk_write:
        results = await AsyncMongoDbWriteBatcher(client=client).process_batch(operations)
    assert results[:failed_index] == list(prefix.values())
    assert isinstance(results[failed_index], error_type)
    assert results[failed_index].details == details
    for index in range(failed_index + 1, len(operations)):
        assert isinstance(results[index], MongoDbNotExecutedError)
        assert results[index].index == index
        assert results[index].failed_index == failed_index
    bulk_write.assert_awaited_once()


@pytest.mark.parametrize(
    "extra", [{"error": ConnectionError("lost reply")}, {"writeConcernErrors": [{"code": 64}]}]
)
@pytest.mark.asyncio
async def test_uncertain_bulk_outcome_is_not_reported_as_individual_success(client, extra):
    error = ClientBulkWriteException(
        bulk_details(insertResults={0: InsertOneResult(1, True)}, **extra), verbose=True
    )
    with patch.object(client, "bulk_write", AsyncMock(side_effect=error)) as bulk_write:
        with pytest.raises(ClientBulkWriteException) as raised:
            await AsyncMongoDbWriteBatcher(client=client).process_batch(
                [InsertOne({"_id": 1}, namespace="db.items")]
            )
    assert raised.value is error
    bulk_write.assert_awaited_once()


@pytest.mark.asyncio
async def test_cancellation_propagates_without_retrying_or_closing_client(client):
    with patch.object(client, "bulk_write", AsyncMock(side_effect=asyncio.CancelledError)) as bulk_write:
        with patch.object(client, "close", AsyncMock()) as close:
            with pytest.raises(asyncio.CancelledError):
                await AsyncMongoDbWriteBatcher(client=client).process_batch(
                    [InsertOne({}, namespace="db.items")]
                )
    bulk_write.assert_awaited_once()
    close.assert_not_awaited()


@pytest.mark.parametrize(
    "operation,error_type",
    [(InsertOne({}), InvalidOperation), (UpdateOne({}, {"invalid": 1}, namespace="db.items"), ValueError)],
)
@pytest.mark.asyncio
async def test_driver_validates_operations_before_any_network_write(client, operation, error_type):
    with patch.object(
        client, "_select_server", AsyncMock(side_effect=AssertionError("No network access"))
    ) as select:
        with pytest.raises(error_type):
            await AsyncMongoDbWriteBatcher(client=client).process_batch(
                [InsertOne({"_id": 1}, namespace="db.items"), operation]
            )
    select.assert_not_awaited()


@pytest.mark.asyncio
async def test_empty_batch_does_not_call_client(client):
    with patch.object(client, "bulk_write", AsyncMock()) as bulk_write:
        assert await AsyncMongoDbWriteBatcher(client=client).process_batch([]) == []
    bulk_write.assert_not_awaited()


def test_synchronous_client_is_rejected_before_it_can_submit_a_write():
    with MongoClient("mongodb://localhost:27017", connect=False) as client:
        with patch.object(client, "bulk_write") as bulk_write:
            with pytest.raises(TypeError, match="AsyncMongoClient"):
                AsyncMongoDbWriteBatcher(client=client)
            bulk_write.assert_not_called()


@pytest.mark.asyncio
async def test_unacknowledged_writes_are_rejected():
    client = AsyncMongoClient("mongodb://localhost:27017", w=0)
    try:
        with pytest.raises(ValueError, match="acknowledged"):
            AsyncMongoDbWriteBatcher(client=client)
    finally:
        await client.close()


@pytest.mark.asyncio
async def test_incomplete_verbose_results_cannot_silently_succeed(client):
    result = ClientBulkWriteResult(bulk_details(), acknowledged=True, has_verbose_results=True)
    with patch.object(client, "bulk_write", AsyncMock(return_value=result)):
        with pytest.raises(RuntimeError, match="incomplete"):
            await AsyncMongoDbWriteBatcher(client=client).process_batch([InsertOne({}, namespace="db.items")])


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "details",
    [
        bulk_details(insertResults={False: InsertOneResult(1, True)}),
        bulk_details(deleteResults={0: DeleteResult({"n": 1}, True)}),
        bulk_details(
            insertResults={0: InsertOneResult(1, True)}, deleteResults={0: DeleteResult({"n": 1}, True)}
        ),
    ],
)
async def test_invalid_result_indexes_cannot_acknowledge_an_insert(client, details):
    result = ClientBulkWriteResult(details, acknowledged=True, has_verbose_results=True)
    with patch.object(client, "bulk_write", AsyncMock(return_value=result)) as bulk_write:
        with pytest.raises(RuntimeError, match="per-operation"):
            await AsyncMongoDbWriteBatcher(client=client).process_batch([InsertOne({}, namespace="db.items")])
    bulk_write.assert_awaited_once()


@pytest.mark.asyncio
async def test_boolean_write_error_index_does_not_identify_a_failed_operation(client):
    details = bulk_details(anySuccessful=False, writeErrors=[{"idx": False, "code": 121}])
    error = ClientBulkWriteException(details, verbose=True)
    with patch.object(client, "bulk_write", AsyncMock(side_effect=error)) as bulk_write:
        with pytest.raises(ClientBulkWriteException) as raised:
            await AsyncMongoDbWriteBatcher(client=client).process_batch([InsertOne({}, namespace="db.items")])
    assert raised.value is error
    bulk_write.assert_awaited_once()


@pytest.mark.asyncio
async def test_cancelled_caller_does_not_shift_ordered_write_errors(client):
    started = asyncio.Event()
    release = asyncio.Event()
    operations = [InsertOne({"_id": index}, namespace="db.items") for index in range(3)]
    inserted = InsertOneResult(0, True)

    async def write(*args, **kwargs):
        started.set()
        await release.wait()
        raise ClientBulkWriteException(
            bulk_details(
                insertResults={0: inserted}, writeErrors=[{"idx": 1, "code": 11000, "errmsg": "duplicate"}]
            ),
            verbose=True,
        )

    batcher = AsyncMongoDbWriteBatcher(client=client, max_batch_size=3, max_queue_time=1)
    with patch.object(client, "bulk_write", AsyncMock(side_effect=write)) as bulk_write:
        tasks = [asyncio.create_task(batcher.process(operation)) for operation in operations]
        try:
            async with asyncio.timeout(5):
                await started.wait()
                tasks[1].cancel()
                with pytest.raises(asyncio.CancelledError):
                    await tasks[1]
                release.set()
                assert await tasks[0] is inserted
                with pytest.raises(MongoDbNotExecutedError) as skipped:
                    await tasks[2]
                assert skipped.value.index == 2
                assert skipped.value.failed_index == 1
                bulk_write.assert_awaited_once_with(operations, ordered=True, verbose_results=True)
        finally:
            release.set()
            await batcher.stop(force=True, timeout=5)
            await asyncio.gather(*tasks, return_exceptions=True)


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "unexpected",
    [
        None,
        InsertOneResult(2, False),
        DeleteResult({"n": 1}, True),
        UpdateResult({"n": 1, "nModified": 1}, True),
    ],
    ids=["empty", "unacknowledged", "delete", "update"],
)
async def test_insert_result_must_be_a_native_insert_acknowledgement(client, unexpected):
    details = bulk_details(insertResults={0: InsertOneResult(1, True), 1: unexpected})
    response = ClientBulkWriteResult(details, acknowledged=True, has_verbose_results=True)
    operations = [InsertOne({"_id": index}, namespace="db.items") for index in (1, 2)]
    with patch.object(client, "bulk_write", AsyncMock(return_value=response)) as bulk_write:
        async with AsyncMongoDbWriteBatcher(client=client, max_batch_size=2, max_queue_time=1) as batcher:
            async with asyncio.timeout(5):
                results = await asyncio.gather(
                    *(batcher.process(op) for op in operations), return_exceptions=True
                )
        assert all(isinstance(error, RuntimeError) and "per-operation" in str(error) for error in results)
        bulk_write.assert_awaited_once_with(operations, ordered=True, verbose_results=True)
