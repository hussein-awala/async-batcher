"""Gemini API text embeddings through a caller-owned HTTP client."""

from __future__ import annotations

from dataclasses import dataclass
from typing import Any

from async_batcher.embeddings._base import Role, TextEmbeddings

# Each model needs its own way to mark queries and documents, so an unknown one is rejected.
# The values are safe byte sizes under the documented 2,048 and 8,192 token limits.
_INPUT_BYTES = {"gemini-embedding-001": 2_000, "gemini-embedding-2": 8_000}


@dataclass(frozen=True, slots=True, kw_only=True)
class GeminiEmbeddings(TextEmbeddings):
    """Use ``gemini-embedding-001`` or ``gemini-embedding-2`` for both sides of retrieval.

    Vectors are returned as sent. Normalize ``gemini-embedding-001`` vectors below 3,072
    dimensions yourself when the index expects unit vectors.
    """

    model: str

    def _check_models(self) -> None:
        if type(self.model) is not str or self.model not in _INPUT_BYTES:
            raise ValueError("Unsupported Gemini embedding model")

    def _max_rows(self) -> int:
        return 96

    def _safe_input_bytes(self) -> int:
        return _INPUT_BYTES[self.model]

    def _request(self, texts: list[str], role: Role) -> tuple[str, dict[str, Any]]:
        config: dict[str, Any] = {"autoTruncate": False, "outputDimensionality": self.dimensions}
        prefix = ""
        if self.model == "gemini-embedding-001":
            config["taskType"] = "RETRIEVAL_QUERY" if role == "query" else "RETRIEVAL_DOCUMENT"
        else:
            # Gemini Embedding 2 reads the task from the text instead of taskType.
            prefix = "task: search result | query: " if role == "query" else "title: none | text: "
        requests = [
            {
                "model": f"models/{self.model}",
                "content": {"parts": [{"text": prefix + text}]},
                "embedContentConfig": config,
            }
            for text in texts
        ]
        return f"/v1beta/models/{self.model}:batchEmbedContents", {"requests": requests}

    def _vectors(self, payload: dict[str, Any], texts: list[str]) -> object:
        # The API documents the same order as the request and returns no identifiers.
        return [row["values"] for row in payload["embeddings"]]
