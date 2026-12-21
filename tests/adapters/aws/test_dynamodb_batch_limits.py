from __future__ import annotations

from unittest.mock import AsyncMock, MagicMock

import pytest

get_module = pytest.importorskip("async_batcher.aws.dynamodb.get")
write_module = pytest.importorskip("async_batcher.aws.dynamodb.write")


@pytest.mark.parametrize(
    "batcher_class,limit",
    [(get_module.AsyncDynamoDbGetBatcher, 100), (write_module.AsyncDynamoDbWriteBatcher, 25)],
)
@pytest.mark.parametrize("invalid_size", [-1, 1000])
def test_reject_unsafe_batch_sizes(batcher_class, limit, invalid_size):
    with pytest.raises(ValueError, match=f"between 1 and {limit}"):
        batcher_class(max_batch_size=invalid_size, aioboto3_session=MagicMock())


@pytest.mark.parametrize(
    "batcher_class,limit",
    [(get_module.AsyncDynamoDbGetBatcher, 100), (write_module.AsyncDynamoDbWriteBatcher, 25)],
)
def test_deprecated_batch_size_cannot_bypass_limit(batcher_class, limit):
    with pytest.warns(UserWarning, match="batch_size.*deprecated"):
        with pytest.raises(ValueError, match=f"between 1 and {limit}"):
            batcher_class(batch_size=limit + 1, aioboto3_session=MagicMock())


@pytest.mark.parametrize(
    "batcher_class,limit",
    [(get_module.AsyncDynamoDbGetBatcher, 100), (write_module.AsyncDynamoDbWriteBatcher, 25)],
)
def test_service_limit_is_allowed(batcher_class, limit):
    batcher = batcher_class(max_batch_size=limit, aioboto3_session=MagicMock())
    assert batcher.max_batch_size == limit


@pytest.mark.asyncio
async def test_direct_reads_count_distinct_keys_across_all_tables():
    session = MagicMock()
    resource = session.resource.return_value.__aenter__.return_value
    resource.batch_get_item = AsyncMock(return_value={"Responses": {"items": [{"id": 0}]}})
    batcher = get_module.AsyncDynamoDbGetBatcher(aioboto3_session=session)
    items = [get_module.GetItem(table_name="items", key={"id": i}) for i in range(100)]
    with pytest.raises(ValueError, match="100"):
        await batcher.process_batch([*items, get_module.GetItem(table_name="other", key={"id": 0})])
    session.resource.assert_not_called()

    results = await batcher.process_batch([*items, items[0]])
    assert results == [{"id": 0}] + [None] * 99 + [{"id": 0}]
    assert len(resource.batch_get_item.call_args.kwargs["RequestItems"]["items"]["Keys"]) == 100


@pytest.mark.asyncio
async def test_direct_writes_count_all_operations_across_all_tables():
    session = MagicMock()
    resource = session.resource.return_value.__aenter__.return_value
    resource.batch_write_item = AsyncMock(return_value={})
    batcher = write_module.AsyncDynamoDbWriteBatcher(aioboto3_session=session)
    operation = write_module.WriteOperation
    items = [operation(operation="PUT", table_name="items", data={"id": i}) for i in range(25)]
    extra = operation(operation="DELETE", table_name="other", data={"id": 0})
    with pytest.raises(ValueError, match="25"):
        await batcher.process_batch([*items, extra])
    session.resource.assert_not_called()

    assert await batcher.process_batch(items) is None
    resource.batch_write_item.assert_awaited_once()
