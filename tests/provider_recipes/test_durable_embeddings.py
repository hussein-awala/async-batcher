from __future__ import annotations

import json
from concurrent.futures import ThreadPoolExecutor

import pytest
from examples.recipes.durable_embeddings import Identity, Spool, deliver_pending, stage_file
from examples.recipes.support import Document
from tests.provider_recipes import test_cohere_pinecone as provider_helpers

providers = provider_helpers.providers


@pytest.mark.asyncio
@pytest.mark.parametrize("partial", [False, True])
async def test_local_provider_clients_replay_incomplete_delivery_without_reembedding(
    tmp_path, providers, partial
):
    from async_batcher.pinecone import AsyncPineconeUpsertBatcher

    path = tmp_path / "input.jsonl"
    path.write_text("".join(json.dumps({"id": str(i), "text": f"document {i}"}) + "\n" for i in range(3)))
    identity = Identity(
        "cohere", "explicit-test-v4", "pinned-revision", "identity", "search_document", 3, "test-index/tenant"
    )
    spool = Spool(tmp_path / "spool.sqlite", "job", identity)
    async with provider_helpers.clients(providers) as (client, index):
        embedder = provider_helpers.CohereEmbedder(client, model=identity.model, dimension=identity.dimension)

        class Model:
            async def embed(self, texts):
                return [
                    vector.values
                    for vector in await embedder.embed(
                        [Document(str(i), text) for i, text in enumerate(texts)]
                    )
                ]

        # Delivery already forms a batch. Reuse the adapter's native acknowledgement check.
        writer = AsyncPineconeUpsertBatcher(index=index, namespace="tenant")

        class Sink:
            lose_ack = not partial

            async def upsert(self, records):
                await writer.process_batch(
                    [provider_helpers.sdk.Vector(id=r.id, values=r.values) for r in records]
                )
                if self.lose_ack:
                    raise ConnectionError("Caller lost acknowledgement after provider write")
                return [record.id for record in records]

        model, sink = Model(), Sink()
        with ThreadPoolExecutor(max_workers=2) as pool:
            await stage_file(path, spool, model, executor=pool)
            if partial:
                providers["write_limit"] = 1
            error, message = (
                (RuntimeError, "1 of 3") if partial else (ConnectionError, "lost acknowledgement")
            )
            with pytest.raises(error, match=message):
                await deliver_pending(spool, sink, executor=pool)
            first_payload = [r[2] for r in providers["requests"] if r[1] == "/vectors/upsert"][0]
            assert len(providers["stored"]) == (1 if partial else 3)
            assert spool.counts()["pending_vectors"] == 3
            providers.pop("write_limit", None)
            sink.lose_ack = False
            await stage_file(path, spool, model, executor=pool)
            await deliver_pending(spool, sink, executor=pool)
        upserts = [r[2] for r in providers["requests"] if r[1] == "/vectors/upsert"]
        assert upserts == [first_payload, first_payload]
        assert sum(r[1] == "/v2/embed" for r in providers["requests"]) == 1
        assert set(providers["stored"]) == {"0", "1", "2"}
        assert spool.counts()["pending_vectors"] == 0
        assert not client.is_closed
