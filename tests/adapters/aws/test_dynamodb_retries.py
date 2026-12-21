from __future__ import annotations

import asyncio
from unittest.mock import AsyncMock, MagicMock

import pytest

get_module = pytest.importorskip("async_batcher.aws.dynamodb.get")
write_module = pytest.importorskip("async_batcher.aws.dynamodb.write")
retry_module = pytest.importorskip("async_batcher.aws.dynamodb._retry")
AsyncDynamoDbGetBatcher = get_module.AsyncDynamoDbGetBatcher
AsyncDynamoDbWriteBatcher = write_module.AsyncDynamoDbWriteBatcher
GetItem = get_module.GetItem
WriteOperation = write_module.WriteOperation
DynamoDBRetryError = retry_module.DynamoDBRetryError


@pytest.fixture
def dynamodb_session():
    resource = MagicMock()
    resource.batch_get_item = AsyncMock()
    resource.batch_write_item = AsyncMock()
    session = MagicMock()
    session.resource.return_value.__aenter__ = AsyncMock(return_value=resource)
    session.resource.return_value.__aexit__ = AsyncMock(return_value=False)
    return session, resource


@pytest.fixture
def retry_sleep(monkeypatch):
    sleep = AsyncMock()
    monkeypatch.setattr(retry_module.asyncio, "sleep", sleep)
    return sleep


@pytest.mark.asyncio
async def test_get_retries_only_unprocessed_keys_and_keeps_earlier_results(dynamodb_session, retry_sleep):
    session, resource = dynamodb_session
    remaining = {"table": {"Keys": [{"id": "b"}]}}
    resource.batch_get_item.side_effect = [
        {"Responses": {"table": [{"id": "a"}]}, "UnprocessedKeys": remaining},
        {"Responses": {"table": [{"id": "b"}]}, "UnprocessedKeys": {}},
    ]
    batcher = AsyncDynamoDbGetBatcher(aioboto3_session=session)
    assert await batcher.process_batch(
        [GetItem(table_name="table", key={"id": key}) for key in ["a", "b"]]
    ) == [{"id": "a"}, {"id": "b"}]
    assert resource.batch_get_item.call_args_list[1].kwargs["RequestItems"] == remaining
    retry_sleep.assert_awaited_once_with(0.1)


@pytest.mark.asyncio
async def test_write_retries_only_unprocessed_writes(dynamodb_session, retry_sleep):
    session, resource = dynamodb_session
    remaining = {"table": [{"DeleteRequest": {"Key": {"id": "b"}}}]}
    resource.batch_write_item.side_effect = [{"UnprocessedItems": remaining}, {"UnprocessedItems": {}}]
    batcher = AsyncDynamoDbWriteBatcher(aioboto3_session=session)
    await batcher.process_batch(
        [
            WriteOperation(table_name="table", operation="PUT", data={"id": "a"}),
            WriteOperation(table_name="table", operation="DELETE", data={"id": "b"}),
        ]
    )
    assert resource.batch_write_item.call_args_list[1].kwargs["RequestItems"] == remaining
    retry_sleep.assert_awaited_once_with(0.1)


@pytest.mark.parametrize("operation", ["get", "write"])
@pytest.mark.asyncio
async def test_retry_exhaustion_is_an_error(dynamodb_session, retry_sleep, operation):
    session, resource = dynamodb_session
    if operation == "get":
        batcher = AsyncDynamoDbGetBatcher(aioboto3_session=session, max_retries=2)
        request = GetItem(table_name="table", key={"id": "a"})
        method = resource.batch_get_item
        remaining = {"table": {"Keys": [request.key]}}
        method.return_value = {"UnprocessedKeys": remaining}
    else:
        batcher = AsyncDynamoDbWriteBatcher(aioboto3_session=session, max_retries=2)
        request = WriteOperation(table_name="table", operation="PUT", data={"id": "a"})
        method = resource.batch_write_item
        remaining = {"table": [{"PutRequest": {"Item": request.data}}]}
        method.return_value = {"UnprocessedItems": remaining}
    with pytest.raises(DynamoDBRetryError, match="after 2 retries") as exc:
        await batcher.process_batch([request])
    assert exc.value.unprocessed_items == remaining
    assert method.await_count == 3
    assert [call.args[0] for call in retry_sleep.await_args_list] == [0.1, 0.2]


@pytest.mark.asyncio
async def test_retry_can_be_cancelled(dynamodb_session, retry_sleep):
    session, resource = dynamodb_session
    resource.batch_get_item.return_value = {"UnprocessedKeys": {"table": {"Keys": [{"id": "a"}]}}}
    retry_sleep.side_effect = asyncio.CancelledError
    batcher = AsyncDynamoDbGetBatcher(aioboto3_session=session)
    with pytest.raises(asyncio.CancelledError):
        await batcher.process_batch([GetItem(table_name="table", key={"id": "a"})])
    resource.batch_get_item.assert_awaited_once()
    session.resource.return_value.__aexit__.assert_awaited_once()


@pytest.mark.parametrize("max_retries", [-1, None, True, 1.5])
def test_reject_invalid_retry_budgets(max_retries):
    with pytest.raises(ValueError, match="max_retries"):
        AsyncDynamoDbGetBatcher(max_retries=max_retries, aioboto3_session=MagicMock())


@pytest.mark.asyncio
async def test_get_retry_cannot_overwrite_an_earlier_result(dynamodb_session, retry_sleep):
    session, resource = dynamodb_session
    resource.batch_get_item.side_effect = [
        {
            "Responses": {"table": [{"id": "a", "value": 1}]},
            "UnprocessedKeys": {"table": {"Keys": [{"id": "b"}]}},
        },
        {"Responses": {"table": [{"id": "a", "value": 2}]}},
    ]
    batcher = AsyncDynamoDbGetBatcher(aioboto3_session=session)
    with pytest.raises(ValueError, match="response key"):
        await batcher.process_batch([GetItem(table_name="table", key={"id": key}) for key in ["a", "b"]])
    assert resource.batch_get_item.await_count == 2
    retry_sleep.assert_awaited_once_with(0.1)


@pytest.mark.asyncio
async def test_sdk_failure_after_partial_write_retries_only_pending_items(dynamodb_session):
    aioboto3 = pytest.importorskip("aioboto3")
    AioStubber = pytest.importorskip("aiobotocore.stub").AioStubber
    ClientError = pytest.importorskip("botocore.exceptions").ClientError
    sdk = aioboto3.Session(region_name="us-east-1", aws_access_key_id="test", aws_secret_access_key="test")
    session, _ = dynamodb_session
    completed = WriteOperation(table_name="test", operation="DELETE", data={"id": 1})
    pending = WriteOperation(table_name="test", operation="PUT", data={"id": 2, "blob": b"data"})
    options = {"ReturnConsumedCapacity": "NONE", "ReturnItemCollectionMetrics": "NONE"}
    put = {"PutRequest": {"Item": pending.data}}
    delete = {"DeleteRequest": {"Key": completed.data}}
    async with sdk.resource("dynamodb") as resource:
        session.resource.return_value.__aenter__.return_value = resource
        with AioStubber(resource.meta.client) as stubber:
            # Exercise the SDK's number and binary conversion on the retry path.
            item = {"id": {"N": "2"}, "blob": {"B": b"data"}}
            stubber.add_response(
                "batch_write_item",
                {"UnprocessedItems": {"test": [{"PutRequest": {"Item": item}}]}},
                {"RequestItems": {"test": [delete, put]}, **options},
            )
            stubber.add_client_error(
                "batch_write_item",
                service_error_code="AccessDeniedException",
                expected_params={"RequestItems": {"test": [put]}, **options},
            )
            async with AsyncDynamoDbWriteBatcher(
                aioboto3_session=session, max_batch_size=2, max_queue_time=1
            ) as batcher:
                async with asyncio.timeout(5):
                    results = await asyncio.gather(
                        batcher.process(completed), batcher.process(pending), return_exceptions=True
                    )
            stubber.assert_no_pending_responses()
        assert all(
            isinstance(error, ClientError) and error.response["Error"]["Code"] == "AccessDeniedException"
            for error in results
        )
        session.resource.return_value.__aexit__.assert_awaited_once()


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "pending",
    [
        {"table": {"Keys": [{"id": "done"}]}},
        {"table": {"Keys": [{"id": "unknown"}]}},
        {"table": {"Keys": [{"id": "retry"}, {"id": "retry"}]}},
        {"table": {"Keys": [{"id": "retry", "extra": "unrequested"}]}},
        {"table": {"Keys": []}},
        {"unknown": {"Keys": []}},
        {"table": {"Keys": ({"id": "retry"},)}},
        [],
    ],
)
async def test_invalid_unprocessed_keys_stop_before_read_retry(dynamodb_session, retry_sleep, pending):
    session, resource = dynamodb_session
    resource.batch_get_item.side_effect = [
        {
            "Responses": {"table": [{"id": "done"}]},
            "UnprocessedKeys": pending,
        },
        {"Responses": {}},
    ]
    batcher = AsyncDynamoDbGetBatcher(aioboto3_session=session)
    items = [GetItem(table_name="table", key={"id": key}) for key in ("done", "retry")]
    with pytest.raises(ValueError, match="unprocessed key"):
        await batcher.process_batch(items)
    resource.batch_get_item.assert_awaited_once()
    retry_sleep.assert_not_awaited()


@pytest.mark.asyncio
async def test_retry_cannot_supply_a_row_for_a_previously_missing_key(dynamodb_session, retry_sleep):
    session, resource = dynamodb_session
    resource.batch_get_item.side_effect = [
        {"Responses": {}, "UnprocessedKeys": {"table": {"Keys": [{"id": "retry"}]}}},
        {"Responses": {"table": [{"id": "missing"}]}},
    ]
    batcher = AsyncDynamoDbGetBatcher(aioboto3_session=session)
    items = [GetItem(table_name="table", key={"id": key}) for key in ("missing", "retry")]
    with pytest.raises(ValueError, match="response key"):
        await batcher.process_batch(items)
    assert resource.batch_get_item.await_count == 2
