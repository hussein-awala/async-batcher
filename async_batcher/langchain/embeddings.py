"""Adapt an embedding session to LangChain's ``Embeddings`` interface."""

from __future__ import annotations

from typing import TYPE_CHECKING, NoReturn

from langchain_core.embeddings import Embeddings

if TYPE_CHECKING:
    from async_batcher.embeddings import EmbeddingSession


class BatchedEmbeddings(Embeddings):
    """Send LangChain's async query and document calls to one open ``EmbeddingSession``.

    The caller opens and closes the session. Synchronous methods raise, because a session
    belongs to one event loop and blocking that loop would stop its own requests.
    """

    def __init__(self, session: EmbeddingSession) -> None:
        self._session = session

    async def aembed_query(self, text: str) -> list[float]:
        """Embed one search query, sharing a request with other waiting queries."""
        return await self._session.embed_query(text)

    async def aembed_documents(self, texts: list[str]) -> list[list[float]]:
        """Embed documents in input order."""
        return await self._session.embed_documents(texts)

    def embed_query(self, text: str) -> NoReturn:
        """Raise, because only the async interface is supported."""
        raise NotImplementedError("Use aembed_query, or an async method of your vector store")

    def embed_documents(self, texts: list[str]) -> NoReturn:
        """Raise, because only the async interface is supported."""
        raise NotImplementedError("Use aembed_documents, or an async method of your vector store")
