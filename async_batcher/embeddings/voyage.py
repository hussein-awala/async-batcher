"""Voyage text embeddings through a caller-owned HTTP client."""

from __future__ import annotations

from dataclasses import dataclass
from typing import Any

from async_batcher.embeddings._base import Role, TextEmbeddings, require_model

# Voyage documents vectors from these models as compatible with each other.
_COMPATIBLE = frozenset(("voyage-4-large", "voyage-4", "voyage-4-lite"))


@dataclass(frozen=True, slots=True, kw_only=True)
class VoyageEmbeddings(TextEmbeddings):
    """Use one Voyage model on both sides, or two different models from the Voyage 4 family."""

    query_model: str
    document_model: str

    def _check_models(self) -> None:
        require_model(self.query_model)
        require_model(self.document_model)
        if self.query_model != self.document_model and not (
            {self.query_model, self.document_model} <= _COMPATIBLE
        ):
            raise ValueError("Different query and document models must both be Voyage 4 models")

    def _max_rows(self) -> int:
        return 1_000

    def _safe_input_bytes(self) -> int:
        return 30_000  # Voyage 4 accepts 32,000 tokens per text.

    def _request(self, texts: list[str], role: Role) -> tuple[str, dict[str, Any]]:
        return "/v1/embeddings", {
            "input": texts,
            "model": self.query_model if role == "query" else self.document_model,
            "input_type": role,
            "output_dimension": self.dimensions,
            "truncation": False,
        }

    def _vectors(self, payload: dict[str, Any], texts: list[str]) -> object:
        rows = {}
        for row in payload["data"]:
            index = row["index"]
            if type(index) is not int or index in rows:
                raise ValueError("Invalid or repeated embedding index")
            rows[index] = row["embedding"]
        if len(rows) != len(texts):
            raise ValueError("Expected one embedding per text")
        # Trust the explicit index over the array position. A gap raises KeyError.
        return [rows[index] for index in range(len(texts))]
