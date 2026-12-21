from __future__ import annotations

import asyncio
import json
from urllib.parse import parse_qs, urlsplit

import pytest
import pytest_asyncio

sdk = pytest.importorskip("pinecone")

from async_batcher.pinecone import (  # noqa: E402
    AsyncPineconeDeleteBatcher,
    AsyncPineconeFetchBatcher,
    AsyncPineconeUpsertBatcher,
)


@pytest.fixture
def upsert_gate():
    return asyncio.Event(), asyncio.Event()


@pytest_asyncio.fixture
async def pinecone_server(upsert_gate):
    requests = []
    failures = []

    async def respond(reader, writer):
        try:
            header = await asyncio.wait_for(reader.readuntil(b"\r\n\r\n"), 5)
            lines = header.split(b"\r\n")
            method, target, _ = lines[0].decode().split(" ")
            headers = dict(line.split(b":", 1) for line in lines[1:] if b":" in line)
            headers = {key.lower(): value.strip() for key, value in headers.items()}
            body = await reader.readexactly(int(headers.get(b"content-length", b"0")))
            payload = json.loads(body) if body else None
            url = urlsplit(target)
            query = parse_qs(url.query)
            requests.append((method, url.path, query, payload, headers))
            identifiers = query.get("ids", []) if method == "GET" else (payload or {}).get("ids", [])
            if payload and "vectors" in payload:
                identifiers = [vector["id"] for vector in payload["vectors"]]
            if "oversized" in identifiers:
                status, response = "413 Payload Too Large", {"code": 8, "message": "test request too large"}
            elif "rejected" in identifiers:
                status, response = "400 Bad Request", {"code": 3, "message": "test rejection"}
            elif url.path == "/vectors/upsert":
                if "held" in identifiers or "interrupted" in identifiers:
                    received, release = upsert_gate
                    received.set()
                    await release.wait()
                    if "interrupted" in identifiers:
                        return
                count = 1 if "partial" in identifiers else len(payload["vectors"])
                status, response = "200 OK", {"upsertedCount": count}
            elif "mismatched" in identifiers:
                status, response = "200 OK", {"vectors": {"mismatched": {"id": "other", "values": [1.0]}}}
            elif url.path == "/vectors/fetch":
                status, response = (
                    "200 OK",
                    {
                        "namespace": query.get("namespace", [""])[0],
                        "vectors": {
                            "sparse": {"id": "sparse", "sparseValues": {"indices": [9], "values": [0.7]}},
                            "dense": {"id": "dense", "values": [0.2, 0.8], "metadata": {"label": "stored"}},
                        },
                    },
                )
            elif url.path == "/vectors/delete":
                status, response = "200 OK", {}
            else:
                raise AssertionError(f"Unexpected SDK request: {method} {target}")
            encoded = json.dumps(response).encode()
            writer.write(
                f"HTTP/1.1 {status}\r\nContent-Type: application/json\r\n"
                f"Content-Length: {len(encoded)}\r\nConnection: close\r\n\r\n".encode()
                + encoded
            )
            await writer.drain()
        except Exception as error:
            failures.append(error)
        finally:
            writer.close()
            await writer.wait_closed()

    server = await asyncio.start_server(respond, "127.0.0.1", 0)
    async with server:
        yield f"http://127.0.0.1:{server.sockets[0].getsockname()[1]}", requests
    assert not failures


@pytest.mark.asyncio
async def test_real_sdk_serializes_native_batches_and_decodes_vector_responses(pinecone_server):
    host, requests = pinecone_server
    async with sdk.AsyncIndex(host=host, api_key="local-test-key", timeout=2) as index:
        upsert = AsyncPineconeUpsertBatcher(index=index, namespace="article space")
        fetch = AsyncPineconeFetchBatcher(index=index, namespace="article space")
        delete = AsyncPineconeDeleteBatcher(index=index, namespace="article space")
        vectors = [
            sdk.Vector(id="dense", values=[0.2, 0.8], metadata={"label": "stored"}),
            sdk.Vector(id="sparse", sparse_values=sdk.SparseValues(indices=[9], values=[0.7])),
        ]
        try:
            assert await asyncio.wait_for(upsert.process_batch(vectors), 5) == [None, None]
            results = await asyncio.wait_for(fetch.process_batch(["dense", "missing", "sparse", "dense"]), 5)
            assert results[0] == vectors[0]
            assert results[1] is None
            assert results[2] == vectors[1]
            assert results[3] == vectors[0]
            assert isinstance(results[0], sdk.Vector)
            assert (
                await asyncio.wait_for(delete.process_batch(["dense", "missing", "dense"]), 5) == [None] * 3
            )
        finally:
            await asyncio.gather(upsert.stop(), fetch.stop(), delete.stop())
    assert [request[:2] for request in requests] == [
        ("POST", "/vectors/upsert"),
        ("GET", "/vectors/fetch"),
        ("POST", "/vectors/delete"),
    ]
    assert requests[0][3] == {
        "namespace": "article space",
        "vectors": [
            {"id": "dense", "values": [0.2, 0.8], "metadata": {"label": "stored"}},
            {"id": "sparse", "values": [], "sparseValues": {"indices": [9], "values": [0.7]}},
        ],
    }
    assert requests[1][2] == {"ids": ["dense", "missing", "sparse"], "namespace": ["article space"]}
    assert requests[2][3] == {"ids": ["dense", "missing"], "namespace": "article space"}
    assert all(request[4][b"api-key"] == b"local-test-key" for request in requests)


@pytest.mark.asyncio
async def test_real_sdk_http_error_is_preserved_for_each_queued_request(pinecone_server):
    host, requests = pinecone_server
    async with sdk.AsyncIndex(host=host, api_key="local-test-key", timeout=2) as index:
        batcher = AsyncPineconeFetchBatcher(index=index, max_batch_size=2)
        try:
            results = await asyncio.wait_for(
                asyncio.gather(batcher.process("rejected"), batcher.process("dense"), return_exceptions=True),
                5,
            )
            assert all(isinstance(result, sdk.ApiError) and result.status_code == 400 for result in results)
        finally:
            await batcher.stop()
    assert len(requests) == 1


@pytest.mark.asyncio
async def test_invalid_vector_id_is_rejected_before_sending(pinecone_server):
    host, requests = pinecone_server
    async with sdk.AsyncIndex(host=host, api_key="local-test-key", timeout=2) as index:
        batcher = AsyncPineconeUpsertBatcher(index=index)
        with pytest.raises(ValueError, match="ASCII"):
            await batcher.process_batch([sdk.Vector(id="", values=[1])])
    assert requests == []


@pytest.mark.asyncio
async def test_upsert_size_rejection_is_propagated_without_hidden_bulk_splitting(pinecone_server):
    host, requests = pinecone_server
    async with sdk.AsyncIndex(host=host, api_key="local-test-key", timeout=2) as index:
        batcher = AsyncPineconeUpsertBatcher(index=index, max_batch_size=2)
        try:
            results = await asyncio.wait_for(
                asyncio.gather(
                    batcher.process(sdk.Vector(id="oversized", values=[1])),
                    batcher.process(sdk.Vector(id="peer", values=[2])),
                    return_exceptions=True,
                ),
                5,
            )
            assert all(isinstance(result, sdk.PayloadTooLargeError) for result in results)
        finally:
            await batcher.stop()
    assert len(requests) == 1


@pytest.mark.asyncio
async def test_fetch_rejects_mismatched_vector_ids_and_allows_reuse(pinecone_server):
    host, requests = pinecone_server
    async with sdk.AsyncIndex(host=host, api_key="local-test-key", timeout=2) as index:
        batcher = AsyncPineconeFetchBatcher(index=index)
        with pytest.raises(RuntimeError, match="vector ID"):
            await batcher.process_batch(["mismatched", "missing", "mismatched"])
        dense, missing = await batcher.process_batch(["dense", "missing"])
        assert dense.id == "dense"
        assert missing is None
    assert [request[2]["ids"] for request in requests] == [["mismatched", "missing"], ["dense", "missing"]]


@pytest.mark.asyncio
async def test_cancellation_after_upsert_submission_preserves_peer_and_index(pinecone_server, upsert_gate):
    host, requests = pinecone_server
    received, release = upsert_gate
    async with sdk.AsyncIndex(host=host, api_key="local-test-key", timeout=5) as index:
        batcher = AsyncPineconeUpsertBatcher(index=index, max_batch_size=2, max_queue_time=1)
        first, peer = [
            asyncio.create_task(batcher.process(sdk.Vector(id=identifier, values=[1.0])))
            for identifier in ("held", "peer")
        ]
        try:
            async with asyncio.timeout(10):
                await received.wait()
                first.cancel()
                with pytest.raises(asyncio.CancelledError):
                    await first
                assert not peer.done()
                release.set()
                assert await peer is None
                await batcher.stop()
                # The application can still use the same SDK client after shutdown.
                await index.delete(ids=["held", "peer"])
        finally:
            release.set()
            await batcher.stop(force=True, timeout=5)
            await asyncio.gather(first, peer, return_exceptions=True)

    assert [request[1] for request in requests] == ["/vectors/upsert", "/vectors/delete"]
    assert [vector["id"] for vector in requests[0][3]["vectors"]] == ["held", "peer"]


@pytest.mark.asyncio
async def test_partial_upsert_count_fails_all_callers_without_replaying_writes(pinecone_server):
    host, requests = pinecone_server
    async with sdk.AsyncIndex(host=host, api_key="local-test-key", timeout=2) as index:
        async with AsyncPineconeUpsertBatcher(index=index, max_batch_size=2, max_queue_time=1) as batcher:

            async def submit(*ids):
                return await asyncio.gather(
                    *(batcher.process(sdk.Vector(id=identifier, values=[1.0])) for identifier in ids),
                    return_exceptions=True,
                )

            async with asyncio.timeout(10):
                results = await submit("partial", "peer")
                assert all(isinstance(error, RuntimeError) and "1 of 2" in str(error) for error in results)
                assert await submit("next", "last") == [None, None]

    assert [[v["id"] for v in request[3]["vectors"]] for request in requests] == [
        ["partial", "peer"],
        ["next", "last"],
    ]


@pytest.mark.asyncio
async def test_fetch_and_delete_preserve_literal_ids_and_namespace_in_sdk_requests(pinecone_server):
    host, requests = pinecone_server
    namespace = "team + QA"
    ids = ["dense", "a+b", "a b", "a%2Bb", "doc/1?x=5&ids=sparse#part", "z" * 512]
    repeated = [*ids, "a+b", "dense"]
    async with sdk.AsyncIndex(host=host, api_key="local-test-key", timeout=2) as index:
        fetch = AsyncPineconeFetchBatcher(index=index, namespace=namespace)
        delete = AsyncPineconeDeleteBatcher(index=index, namespace=namespace)
        async with asyncio.timeout(10):
            results = await fetch.process_batch(repeated)
            assert results[0].id == results[-1].id == "dense"
            assert results[1:-1] == [None] * (len(repeated) - 2)
            assert await delete.process_batch(repeated) == [None] * len(repeated)

    # Fetch uses URL query parameters, while delete sends a JSON body.
    assert len(requests) == 2
    assert requests[0][2] == {"ids": ids, "namespace": [namespace]}
    assert requests[1][3] == {"ids": ids, "namespace": namespace}


@pytest.mark.asyncio
async def test_concurrent_upsert_failure_does_not_cancel_an_earlier_dispatch(pinecone_server, upsert_gate):
    host, requests = pinecone_server
    received, release = upsert_gate
    async with sdk.AsyncIndex(host=host, api_key="local-test-key", timeout=10) as index:
        batcher = AsyncPineconeUpsertBatcher(index=index, concurrency=2, max_batch_size=2, max_queue_time=1)

        def submit(*ids):
            return asyncio.gather(
                *(batcher.process(sdk.Vector(id=identifier, values=[1.0])) for identifier in ids),
                return_exceptions=True,
            )

        first = submit("held", "first-peer")
        try:
            async with asyncio.timeout(10):
                await received.wait()
                errors = await submit("rejected", "second-peer")
                assert all(isinstance(error, sdk.ApiError) and error.status_code == 400 for error in errors)
                assert not first.done()
                release.set()
                assert await first == [None, None]
        finally:
            release.set()
            await batcher.stop(force=True, timeout=5)
            await asyncio.gather(first, return_exceptions=True)

    assert [[v["id"] for v in request[3]["vectors"]] for request in requests] == [
        ["held", "first-peer"],
        ["rejected", "second-peer"],
    ]


@pytest.mark.asyncio
async def test_forced_stop_releases_the_only_connection_on_a_borrowed_index(pinecone_server, upsert_gate):
    host, requests = pinecone_server
    received, release = upsert_gate
    async with sdk.AsyncIndex(
        host=host, api_key="local-test-key", timeout=15, connection_pool_maxsize=1
    ) as index:
        batcher = AsyncPineconeUpsertBatcher(index=index, max_batch_size=2, max_queue_time=1)
        tasks = [
            asyncio.create_task(batcher.process(sdk.Vector(id=identifier, values=[1.0])))
            for identifier in ("interrupted", "peer")
        ]
        try:
            async with asyncio.timeout(10):
                await received.wait()
                await batcher.stop(force=True)
                results = await asyncio.gather(*tasks, return_exceptions=True)
                assert all(isinstance(error, asyncio.CancelledError) for error in results)

                # The server is still holding the first request. Reuse requires a free pool slot.
                await index.delete(ids=["other"])
        finally:
            release.set()
            await batcher.stop(force=True, timeout=5)
            await asyncio.gather(*tasks, return_exceptions=True)

    assert [request[1] for request in requests] == ["/vectors/upsert", "/vectors/delete"]
    assert requests[1][3]["ids"] == ["other"]
