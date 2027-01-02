from __future__ import annotations

import asyncio
import json

import pytest

httpx2 = pytest.importorskip("httpx2")
pytest.importorskip("langchain_core")

from async_batcher.embeddings import CohereEmbeddings  # noqa: E402
from async_batcher.langchain import BatchedEmbeddings  # noqa: E402
from langchain_core.embeddings import Embeddings  # noqa: E402
from langchain_core.vectorstores import InMemoryVectorStore  # noqa: E402

TOPICS = ("timer", "battery", "strap")


class Provider:
    """Place a query and a document about the same topic in the same direction."""

    def __init__(self):
        self.calls = []

    def __call__(self, request):
        body = json.loads(request.content)
        self.calls.append((body["input_type"], body["texts"]))
        vectors = [[1.0 if topic in text else 0.0 for topic in TOPICS] for text in body["texts"]]
        return httpx2.Response(200, json={"embeddings": {"float": vectors}})


def client_for(provider):
    return httpx2.AsyncClient(
        base_url="https://example.invalid", transport=httpx2.MockTransport(provider), trust_env=False
    )


@pytest.mark.asyncio
async def test_vector_store_indexes_documents_and_batches_concurrent_searches():
    provider = Provider()
    texts = ["Set the timer.", "Replace the battery.", "Clean the strap."]
    async with client_for(provider) as client:
        encoder = CohereEmbeddings(client=client, model="embed-v4.0", dimensions=3, max_rows=3)
        async with encoder.session(max_queue_time=5) as session:
            embeddings = BatchedEmbeddings(session)
            assert isinstance(embeddings, Embeddings)
            store = InMemoryVectorStore(embeddings)
            await store.aadd_texts(texts)
            found = await asyncio.gather(*(store.asimilarity_search(topic, k=1) for topic in TOPICS))
    assert [documents[0].page_content for documents in found] == texts
    roles = [role for role, _ in provider.calls]
    assert roles == ["search_document", "search_query"]
    assert sorted(provider.calls[1][1]) == sorted(TOPICS)


@pytest.mark.asyncio
async def test_sync_methods_fail_clearly_without_a_request():
    provider = Provider()
    async with client_for(provider) as client:
        encoder = CohereEmbeddings(client=client, model="embed-v4.0", dimensions=3)
        async with encoder.session() as session:
            embeddings = BatchedEmbeddings(session)
            with pytest.raises(NotImplementedError, match="aembed_query"):
                embeddings.embed_query("timer")
            with pytest.raises(NotImplementedError, match="aembed_documents"):
                embeddings.embed_documents(["timer"])
        with pytest.raises(RuntimeError, match="closed"):
            await embeddings.aembed_query("timer")
    assert provider.calls == []
