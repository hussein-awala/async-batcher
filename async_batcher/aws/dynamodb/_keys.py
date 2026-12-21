from __future__ import annotations

from decimal import Decimal

from boto3.dynamodb.types import TypeSerializer

_serializer = TypeSerializer()


def validate_key_attribute(value: object) -> None:
    # boto3 can serialize some non-finite values, including negative infinity.
    if isinstance(value, Decimal) and not value.is_finite():
        raise ValueError("DynamoDB numeric key attributes must be finite")
    serialized = _serializer.serialize(value)
    if not serialized.keys() <= {"S", "N", "B"}:
        raise ValueError("DynamoDB key attributes must be strings, numbers, or binary values")
    if serialized.get("S") == "" or serialized.get("B") == b"":
        raise ValueError("DynamoDB string and binary key attributes must be nonempty")
