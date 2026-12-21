"""FastAPI lifespan recipe with a toy predictor and real batched SQLite writes."""

from __future__ import annotations

import asyncio
import math
import os
import tempfile
from contextlib import asynccontextmanager
from contextvars import Context
from dataclasses import dataclass
from pathlib import Path
from typing import TYPE_CHECKING, Annotated

from async_batcher import AsyncBatcher, QueueFullException
from examples.recipes.operations import (
    BackendDeadlineExceeded,
    Intake,
    ResponseDeadlineExceeded,
)
from examples.recipes.sqlite_stream import SQLiteWriter
from examples.recipes.support import BatchMeasurements, Document
from fastapi import FastAPI, HTTPException, Request
from fastapi.exceptions import RequestValidationError
from fastapi.responses import JSONResponse
from pydantic import BaseModel, Field

if TYPE_CHECKING:
    from collections.abc import Awaitable, Callable, Sequence

Feature = Annotated[float, Field(ge=-1_000_000, le=1_000_000, strict=True, allow_inf_nan=False)]


class PredictRequest(BaseModel):
    features: list[Feature] = Field(min_length=3, max_length=3)


class DocumentRequest(BaseModel):
    id: str = Field(min_length=1, max_length=128, pattern=r"^[^\x00]+$")
    text: str = Field(max_length=4096)


def demo_predict(rows: list[list[float]]) -> list[float]:
    """A deterministic weighted sum for demonstration; not a trained model."""
    return [sum(weight * value for weight, value in zip((0.2, 0.3, 0.5), row, strict=True)) for row in rows]


@dataclass
class Services:
    predictions: AsyncBatcher[list[float], float]
    documents: AsyncBatcher[Document, str]
    prediction_measurements: BatchMeasurements
    document_measurements: BatchMeasurements
    prediction_intake: Intake
    document_intake: Intake
    accepting: bool = True


_background_drains: set[asyncio.Future] = set()


def _shutdown_timeout(name: str, value: float | None) -> float | None:
    if value is None:
        return None
    if isinstance(value, int | float) and not isinstance(value, bool) and value >= 0:
        try:
            # The batcher's stop() accepts only None for an unbounded wait.
            return None if value == math.inf else float(value)
        except OverflowError:
            pass
    raise ValueError(f"{name} must be a nonnegative timeout, positive infinity or None")


def _shutdown_failure(drain):
    errors = [outcome for outcome in drain.result() if isinstance(outcome, BaseException)]
    return BaseExceptionGroup("Batcher shutdown failed", errors) if errors else None


def _observe_background_drain(drain):
    _background_drains.discard(drain)
    if not drain.cancelled() and (failure := _shutdown_failure(drain)):
        drain.get_loop().call_exception_handler(
            {"message": "Batcher shutdown failed after lifespan cancellation", "exception": failure}
        )


def create_app(
    database: Path,
    *,
    prediction_processor: Callable[
        [list[list[float]]], Sequence[float] | Awaitable[Sequence[float]]
    ] = demo_predict,
    batch_size: int = 16,
    queue_size: int = 64,
    max_queue_time: float = 0.01,
    response_timeout: float | None = None,
    shutdown_grace: float | None = None,
    shutdown_force: float | None = None,
) -> FastAPI:
    shutdown_grace = _shutdown_timeout("shutdown_grace", shutdown_grace)
    shutdown_force = _shutdown_timeout("shutdown_force", shutdown_force)
    bounded = shutdown_grace is not None and shutdown_force is not None

    @asynccontextmanager
    async def lifespan(app):
        writer = SQLiteWriter(database)
        await asyncio.to_thread(writer.initialize)
        prediction_measurements = BatchMeasurements()
        document_measurements = BatchMeasurements()
        predictions = AsyncBatcher.from_callable(
            prediction_processor,
            max_batch_size=batch_size,
            max_queue_size=queue_size,
            max_queue_time=max_queue_time,
            concurrency=1,
            processor_context=Context(),
            on_batch=prediction_measurements.observe,
        )
        documents = AsyncBatcher.from_callable(
            writer.write,
            max_batch_size=batch_size,
            max_queue_size=queue_size,
            max_queue_time=max_queue_time,
            concurrency=1,
            processor_context=Context(),
            max_batch_cost=65536,
            item_cost=lambda document: len(document.id.encode()) + len(document.text.encode()),
            on_batch=document_measurements.observe,
        )
        prediction_intake, document_intake = Intake(predictions), Intake(documents)
        services = Services(
            predictions,
            documents,
            prediction_measurements,
            document_measurements,
            prediction_intake,
            document_intake,
        )
        app.state.services = services
        try:
            yield
        finally:
            # Close both intakes before either child begins draining.
            services.accepting = False
            prediction_intake.close()
            document_intake.close()
            try:
                drain = asyncio.gather(
                    *(
                        intake.shutdown(grace_timeout=shutdown_grace, force_timeout=shutdown_force)
                        for intake in (prediction_intake, document_intake)
                    ),
                    return_exceptions=True,
                )
                cancellation = None
                while not drain.done():
                    try:
                        await asyncio.shield(drain)
                    except asyncio.CancelledError as error:
                        if not bounded:
                            # Let the server leave immediately, even if neither stop has started yet.
                            _background_drains.add(drain)
                            drain.add_done_callback(_observe_background_drain)
                            raise
                        cancellation = cancellation or error
                if failure := _shutdown_failure(drain):
                    raise failure from cancellation
                if cancellation is not None:
                    raise cancellation
            finally:
                app.state.services = None

    app = FastAPI(title="AsyncBatcher recipe (demo model)", lifespan=lifespan)
    app.state.services = None

    @app.exception_handler(RequestValidationError)
    async def invalid_request(request: Request, error: RequestValidationError):
        # Echoing the invalid input can itself break JSON encoding, for example
        # when an overflowing numeric literal decodes as infinity.
        details = [{key: issue[key] for key in ("loc", "msg", "type")} for issue in error.errors()]
        return JSONResponse(status_code=422, content={"detail": details})

    def active_services(request: Request) -> Services:
        services = request.app.state.services
        if services is None or not services.accepting:
            raise HTTPException(status_code=503, detail="Batchers are not accepting requests")
        return services

    async def submit(intake, item):
        try:
            return await intake.process(item, response_timeout=response_timeout)
        except ResponseDeadlineExceeded as error:
            raise HTTPException(
                status_code=504, detail="Response deadline expired; work may still finish"
            ) from error
        except BackendDeadlineExceeded as error:
            raise HTTPException(
                status_code=504, detail="Configured async backend deadline expired"
            ) from error
        except QueueFullException as error:
            raise HTTPException(
                status_code=503,
                detail="Batch queue is full; retry later",
                headers={"Retry-After": "1"},
            ) from error

    @app.post("/predict")
    async def predict(body: PredictRequest, request: Request):
        score = await submit(active_services(request).prediction_intake, body.features)
        return {"score": score}

    @app.post("/documents", status_code=201)
    async def put_document(body: DocumentRequest, request: Request):
        identifier = await submit(active_services(request).document_intake, Document(body.id, body.text))
        return {"id": identifier}

    @app.get("/metrics")
    async def metrics(request: Request):
        services = active_services(request)
        return {
            "prediction": services.prediction_measurements.report(services.predictions),
            "storage": services.document_measurements.report(services.documents),
        }

    return app


def demo_app() -> FastAPI:
    """Uvicorn --factory entry point; set the database path before starting it."""
    database = Path(
        os.environ.get("BATCHER_DEMO_DATABASE", str(Path(tempfile.gettempdir()) / "batcher-web.sqlite"))
    )
    return create_app(database, response_timeout=2, shutdown_grace=5, shutdown_force=1)
