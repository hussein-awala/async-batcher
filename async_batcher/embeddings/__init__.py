"""Batch query and document embeddings for Voyage, Cohere and Gemini over a caller-owned HTTP client."""

from __future__ import annotations

from async_batcher.embeddings._base import EmbeddingSession, TextEmbeddings
from async_batcher.embeddings.cohere import CohereEmbeddings
from async_batcher.embeddings.gemini import GeminiEmbeddings
from async_batcher.embeddings.voyage import VoyageEmbeddings

__all__ = [
    "CohereEmbeddings",
    "EmbeddingSession",
    "GeminiEmbeddings",
    "TextEmbeddings",
    "VoyageEmbeddings",
]
