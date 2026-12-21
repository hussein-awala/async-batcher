from __future__ import annotations

import asyncio
import gc
from contextlib import asynccontextmanager
from pathlib import Path

import fastapi
from async_batcher.batcher import AsyncBatcher

import keras

FLOAT32_MAX = float.fromhex("0x1.fffffep+127")
INVALID_FEATURES = "Expected ten finite float32 features"


class MlBatcher(AsyncBatcher[list[float], list[float]]):
    def __init__(self, model, *args, **kwargs):
        super().__init__(*args, **kwargs)
        self.model: keras.Model = model

    def process_batch(self, batch: list[list[float]]) -> list[list[float]]:
        import numpy as np

        return self.model.predict(np.asarray(batch, dtype="float32"), verbose=0).tolist()


model = keras.models.load_model(Path(__file__).resolve().parents[1] / "diabetes_tf_model.h5", compile=False)
batcher = MlBatcher(model=model, max_queue_time=0.001)


@asynccontextmanager
async def lifespan(app: fastapi.FastAPI):
    gc.freeze()
    async with batcher:
        yield


app = fastapi.FastAPI(lifespan=lifespan)


@app.exception_handler(fastapi.exceptions.RequestValidationError)
async def invalid_request(request: fastapi.Request, error: fastapi.exceptions.RequestValidationError):
    # Invalid input such as a lone surrogate may itself be impossible to encode as JSON.
    return fastapi.responses.JSONResponse(status_code=422, content={"detail": INVALID_FEATURES})


def validate_features(data: list[float]) -> None:
    if len(data) != 10 or any(not -FLOAT32_MAX <= value <= FLOAT32_MAX for value in data):
        raise fastapi.HTTPException(status_code=422, detail=INVALID_FEATURES)


@app.post("/predict")
async def predict(data: list[float]):
    import numpy as np

    validate_features(data)
    result = await asyncio.to_thread(model.predict, np.asarray([data], dtype="float32"), verbose=0)
    return result.tolist()[0][0]


@app.post("/optimized_predict")
async def optimized_predict(data: list[float]):
    validate_features(data)
    return (await batcher.process(item=data))[0]
