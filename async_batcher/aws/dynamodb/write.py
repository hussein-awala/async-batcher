from __future__ import annotations

from dataclasses import dataclass
from typing import TYPE_CHECKING, Literal

import aioboto3

from async_batcher.aws.dynamodb._keys import validate_key_attribute
from async_batcher.aws.dynamodb._retry import batch_responses, validate_max_retries
from async_batcher.batcher import AsyncBatcher

if TYPE_CHECKING:
    from aiobotocore.config import AioConfig
    from types_aiobotocore_dynamodb import DynamoDBServiceResource
    from types_aiobotocore_dynamodb.type_defs import TableAttributeValueTypeDef


@dataclass(kw_only=True)
class WriteOperation:
    operation: Literal["PUT", "DELETE"]
    table_name: str
    data: dict[str, TableAttributeValueTypeDef]


class AsyncDynamoDbWriteBatcher(AsyncBatcher[WriteOperation, None]):
    """Batcher for DynamoDB WriteOperation. It uses aioboto3 to interact with DynamoDB.

    Args:
        region_name: The region to use.
        use_ssl: Whether to use SSL/TLS. Defaults to True when omitted or None.
        verify: Whether to verify SSL certificates.
        endpoint_url: The complete URL to use for the constructed client. This is useful for local testing.
        config: The configuration for the session.
        aioboto3_session: The aioboto3 session to use. If not provided, a new session is created.
        max_batch_size (int, optional): The max number of items to process in a batch. The default is 25
            items, which is the maximum number of items that can be processed in a single batch.
        max_queue_time (float, optional): Collection delay measured from the oldest queued input.
            Busy processors can delay dispatch beyond this limit. Defaults to 0.01 seconds.
        concurrency (int, optional): The max number of concurrent batches to process.
            Defaults to 1. If -1, it will process all batches concurrently.
        max_retries (int, optional): Number of retries for unprocessed requests, with exponential backoff.
            Defaults to 5. Exhaustion raises DynamoDBRetryError; successful writes are not rolled back.
    """

    def __init__(
        self,
        *,
        region_name: str | None = None,
        use_ssl: bool | None = None,
        verify: bool | None = None,
        endpoint_url: str | None = None,
        config: AioConfig | None = None,
        aioboto3_session: aioboto3.Session | None = None,
        max_batch_size: int = 25,
        max_queue_time: float = 0.01,
        concurrency: int = 1,
        max_retries: int = 5,
        **kwargs,
    ):
        super().__init__(
            max_batch_size=max_batch_size, max_queue_time=max_queue_time, concurrency=concurrency, **kwargs
        )
        validate_max_retries(max_retries)
        self.max_retries = max_retries
        if not 1 <= self.max_batch_size <= 25:
            raise ValueError("DynamoDB write max_batch_size must be between 1 and 25")
        self.region_name = region_name
        self.use_ssl = True if use_ssl is None else use_ssl
        self.verify = verify
        self.endpoint_url = endpoint_url
        self.config = config
        self.aioboto3_session = aioboto3_session or aioboto3.Session()

    async def process_batch(self, batch: list[WriteOperation]) -> None:
        if not batch:
            return
        if len(batch) > 25:
            raise ValueError("DynamoDB BatchWriteItem accepts at most 25 operations")
        request_items = {}
        for operation in batch:
            if operation.table_name not in request_items:
                request_items[operation.table_name] = []
            request = {}
            if operation.operation == "PUT":
                request["PutRequest"] = {"Item": operation.data}
            elif operation.operation == "DELETE":
                if not operation.data:
                    raise ValueError("DynamoDB keys must contain at least one attribute")
                for value in operation.data.values():
                    validate_key_attribute(value)
                request["DeleteRequest"] = {"Key": operation.data}
            else:
                raise ValueError(f"Invalid operation: {operation.operation}")
            request_items[operation.table_name].append(request)

        dynamodb: DynamoDBServiceResource
        async with self.aioboto3_session.resource(
            "dynamodb",
            region_name=self.region_name,
            use_ssl=self.use_ssl,
            verify=self.verify,
            endpoint_url=self.endpoint_url,
            config=self.config,
        ) as dynamodb:
            async for _ in batch_responses(
                dynamodb.batch_write_item,
                request_items,
                "UnprocessedItems",
                self.max_retries,
                ReturnConsumedCapacity="NONE",
                ReturnItemCollectionMetrics="NONE",
            ):
                pass
