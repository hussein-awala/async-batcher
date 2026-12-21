from __future__ import annotations

import asyncio
import random

import grpc
import predictor_pb2
import predictor_pb2_grpc


async def _predict(stub) -> None:
    response: predictor_pb2.PredictionResult = await stub.Predict(
        predictor_pb2.Vector(data=[random.random() for _ in range(10)])
    )
    print(f"Prediction result: {response.result}")


async def random_predict() -> None:
    async with grpc.aio.insecure_channel("localhost:50051") as channel:
        await _predict(predictor_pb2_grpc.KerasPredictorStub(channel))


async def arun() -> None:
    async with grpc.aio.insecure_channel("localhost:50051") as channel, asyncio.TaskGroup() as requests:
        stub = predictor_pb2_grpc.KerasPredictorStub(channel)
        for _ in range(1000):
            requests.create_task(_predict(stub))


if __name__ == "__main__":
    asyncio.run(arun())
