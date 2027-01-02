"""Cohere text embeddings through a caller-owned HTTP client."""

from __future__ import annotations

from dataclasses import dataclass
from typing import Any

from async_batcher.embeddings._base import Role, TextEmbeddings, require_model


@dataclass(frozen=True, slots=True, kw_only=True)
class CohereEmbeddings(TextEmbeddings):
    """Use one Cohere model that accepts ``output_dimension``, such as ``embed-v4.0`` or newer."""

    model: str

    def _check_models(self) -> None:
        require_model(self.model)

    def _max_rows(self) -> int:
        return 96

    def _safe_input_bytes(self) -> int:
        return 100_000  # Embed 4 and 5 accept 128,000 tokens per text.

    def _request(self, texts: list[str], role: Role) -> tuple[str, dict[str, Any]]:
        return "/v2/embed", {
            "model": self.model,
            "texts": texts,
            "input_type": "search_query" if role == "query" else "search_document",
            "embedding_types": ["float"],
            "output_dimension": self.dimensions,
            "truncate": "NONE",
        }

    def _vectors(self, payload: dict[str, Any], texts: list[str]) -> object:
        # Vectors are positional. The echoed texts are the only evidence of their order.
        if "texts" in payload and payload["texts"] != texts:
            raise ValueError("Unexpected Cohere text order")
        return payload["embeddings"]["float"]
