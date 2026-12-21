from __future__ import annotations

import asyncio

import httpx2
import pytest
from examples.recipes.fastapi_app import create_app
from examples.recipes.operations import backend_call
from tests.core_helpers import wait_until


@pytest.mark.asyncio
async def test_http_response_timeout_returns_504_without_claiming_backend_rollback(tmp_path):
    started, release = asyncio.Event(), asyncio.Event()
    completed = []

    async def process(rows):
        started.set()
        await release.wait()
        completed.extend(rows)
        return [sum(row) for row in rows]

    app = create_app(
        tmp_path / "deadline.sqlite", prediction_processor=process, batch_size=1, response_timeout=0.01
    )
    async with app.router.lifespan_context(app):
        async with httpx2.AsyncClient(
            transport=httpx2.ASGITransport(app), base_url="http://recipe"
        ) as client:
            request = asyncio.create_task(client.post("/predict", json={"features": [1, 2, 3]}))
            try:
                await asyncio.wait_for(started.wait(), 2)
                response = await asyncio.wait_for(request, 2)
                assert response.status_code == 504
                assert "may still finish" in response.json()["detail"]
                assert app.state.services.predictions.stats().in_flight_items == 1
            finally:
                release.set()
                await asyncio.gather(request, return_exceptions=True)
    assert completed == [[1, 2, 3]]


@pytest.mark.asyncio
async def test_configured_backend_deadline_has_a_distinct_http_response(tmp_path):
    cleaned = asyncio.Event()

    async def backend(rows):
        try:
            await asyncio.Event().wait()
        finally:
            cleaned.set()

    async def process(rows):
        return await backend_call(backend, rows, timeout=0.01)

    app = create_app(
        tmp_path / "deadline.sqlite", prediction_processor=process, batch_size=1, response_timeout=2
    )
    async with app.router.lifespan_context(app):
        async with httpx2.AsyncClient(
            transport=httpx2.ASGITransport(app), base_url="http://recipe"
        ) as client:
            response = await client.post("/predict", json={"features": [1, 2, 3]})
            assert response.status_code == 504
            assert response.json()["detail"] == "Configured async backend deadline expired"
            assert cleaned.is_set()


@pytest.mark.asyncio
@pytest.mark.parametrize("force_timeout", [1, float("inf")])
async def test_deployment_drain_closes_http_intake_before_forcing_work(tmp_path, force_timeout):
    started, cleaned = asyncio.Event(), asyncio.Event()

    async def process(rows):
        started.set()
        try:
            await asyncio.Event().wait()
        finally:
            cleaned.set()

    app = create_app(
        tmp_path / "shutdown.sqlite",
        prediction_processor=process,
        batch_size=1,
        shutdown_grace=0.01,
        shutdown_force=force_timeout,
    )
    lifetime = app.router.lifespan_context(app)
    await lifetime.__aenter__()
    services = app.state.services
    request = closing = None
    try:
        async with httpx2.AsyncClient(
            transport=httpx2.ASGITransport(app), base_url="http://recipe"
        ) as client:
            request = asyncio.create_task(client.post("/predict", json={"features": [1, 2, 3]}))
            await asyncio.wait_for(started.wait(), 2)
            closing = asyncio.create_task(lifetime.__aexit__(None, None, None))
            await wait_until(lambda: not services.accepting)
            assert (await client.post("/predict", json={"features": [1, 2, 3]})).status_code == 503
            await asyncio.wait_for(closing, 2)
            await asyncio.gather(request, return_exceptions=True)
        assert request.cancelled()
        assert cleaned.is_set()
        assert app.state.services is None
        assert not await services.predictions.is_running()
        assert not await services.documents.is_running()
    finally:
        if request is not None:
            request.cancel()
            await asyncio.gather(request, return_exceptions=True)
        if closing is None:
            closing = asyncio.create_task(lifetime.__aexit__(None, None, None))
        await asyncio.wait_for(closing, 2)


@pytest.mark.parametrize("option", ["shutdown_grace", "shutdown_force"])
@pytest.mark.parametrize(
    "value", [float("nan"), -float("inf"), -1, True, "1", pytest.param(10**1000, id="oversized")]
)
def test_invalid_shutdown_deadlines_fail_before_startup(tmp_path, option, value):
    with pytest.raises(ValueError, match=option):
        create_app(tmp_path / "shutdown.sqlite", **{option: value})


@pytest.mark.asyncio
@pytest.mark.parametrize("slow_cleanup", [False, True])
async def test_cancelling_lifespan_exit_still_forces_stalled_predictions(tmp_path, slow_cleanup):
    started = asyncio.Event()
    release = asyncio.Event()
    cleaned = []

    async def process(rows):
        started.set()
        try:
            await asyncio.Event().wait()
        finally:
            cleaned.append(app.state.services)
            if slow_cleanup:
                await release.wait()

    app = create_app(
        tmp_path / "shutdown.sqlite",
        prediction_processor=process,
        batch_size=1,
        shutdown_grace=0.01,
        shutdown_force=0.01 if slow_cleanup else 1,
    )
    lifetime = app.router.lifespan_context(app)
    await lifetime.__aenter__()
    services = app.state.services
    request = asyncio.create_task(services.prediction_intake.process([1, 2, 3]))
    try:
        await asyncio.wait_for(started.wait(), 2)
        closing = asyncio.create_task(lifetime.__aexit__(None, None, None))
        await asyncio.sleep(0)  # Enter shutdown before cancelling its caller.
        assert not services.accepting
        closing.cancel()
        await asyncio.sleep(0)
        closing.cancel()
        if slow_cleanup:
            with pytest.raises(ExceptionGroup, match="Batcher shutdown failed") as failure:
                await asyncio.wait_for(closing, 2)
            assert isinstance(failure.value.exceptions[0], TimeoutError)
            assert isinstance(failure.value.__cause__, asyncio.CancelledError)
        else:
            with pytest.raises(asyncio.CancelledError):
                await asyncio.wait_for(closing, 2)
            assert not await services.predictions.is_running()
        assert cleaned == [services]
        assert app.state.services is None
    finally:
        release.set()
        await services.predictions.stop(force=True)
        await asyncio.gather(request, return_exceptions=True)


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "options", [{}, {"shutdown_grace": 60}, {"shutdown_grace": float("inf"), "shutdown_force": 1}]
)
async def test_cancellation_interrupts_unbounded_lifespan_exit(tmp_path, options):
    started, release = asyncio.Event(), asyncio.Event()

    async def process(rows):
        started.set()
        await release.wait()
        return [sum(row) for row in rows]

    app = create_app(tmp_path / "shutdown.sqlite", prediction_processor=process, batch_size=1, **options)
    lifetime = app.router.lifespan_context(app)
    await lifetime.__aenter__()
    services = app.state.services
    request = asyncio.create_task(services.prediction_intake.process([1, 2, 3]))
    closing = None
    try:
        await asyncio.wait_for(started.wait(), 2)
        closing = asyncio.create_task(lifetime.__aexit__(None, None, None))
        # Cancel after intake closes but before either scheduled shutdown runs.
        await asyncio.sleep(0)
        assert not services.accepting
        closing.cancel()
        # A wait_for on the shielded task could itself hang on regression.
        await wait_until(closing.done)
        assert closing.cancelled()
        assert app.state.services is None
        release.set()
        assert await asyncio.wait_for(request, 2) == 6
        await wait_until(lambda: services.predictions.stats().state == "stopped")
        assert services.documents.stats().state == "stopped"
    finally:
        release.set()
        if await services.predictions.is_running():
            await services.predictions.stop(force=True, timeout=2)
        await asyncio.gather(request, return_exceptions=True)
        if closing is not None:
            await asyncio.gather(closing, return_exceptions=True)


@pytest.mark.asyncio
async def test_background_shutdown_failure_reaches_the_event_loop(tmp_path, monkeypatch):
    reports = []
    monkeypatch.setattr(asyncio.get_running_loop(), "call_exception_handler", reports.append)
    started, release = asyncio.Event(), asyncio.Event()
    failure = RuntimeError("Document shutdown failed")

    async def stop(**kwargs):
        started.set()
        await release.wait()
        raise failure

    app = create_app(tmp_path / "shutdown.sqlite")
    lifetime = app.router.lifespan_context(app)
    await lifetime.__aenter__()
    monkeypatch.setattr(app.state.services.documents, "stop", stop)
    closing = asyncio.create_task(lifetime.__aexit__(None, None, None))
    try:
        await asyncio.wait_for(started.wait(), 2)
        closing.cancel()
        await wait_until(closing.done)
        assert closing.cancelled()
    finally:
        release.set()
        await asyncio.gather(closing, return_exceptions=True)
    await wait_until(lambda: reports)
    assert len(reports) == 1
    assert reports[0]["exception"].exceptions == (failure,)
