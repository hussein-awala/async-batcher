"""Small, pinned local encoder for the retrieval and benchmark examples."""

from __future__ import annotations

import hashlib
from typing import TYPE_CHECKING

if TYPE_CHECKING:
    from pathlib import Path

REVISION = "1110a243fdf4706b3f48f1d95db1a4f5529b4d41"
FILES = {
    "tokenizer.json": "be50c3628f2bf5bb5e3a7f17b1f74611b2561a3a27eeab05e5aa30f411572037",
    "model.onnx": "6fd5d72fe4589f189f8ebc006442dbb529bb7ce38f8082112682524616046452",
}


class MiniLMEncoder:
    """CPU inference over all-MiniLM-L6-v2. Keep synchronous work off the service loop."""

    dimensions = 384
    max_tokens = 256  # Includes the tokenizer's special tokens.

    def __init__(self, path: Path) -> None:
        for name, digest in FILES.items():
            with (path / name).open("rb") as stream:
                if hashlib.file_digest(stream, "sha256").hexdigest() != digest:
                    raise ValueError(f"Expected {name} from revision {REVISION}")

        import onnxruntime as ort
        from tokenizers import Tokenizer

        self.tokenizer = Tokenizer.from_file(str(path / "tokenizer.json"))
        self.tokenizer.no_padding()
        self.tokenizer.no_truncation()
        options = ort.SessionOptions()
        options.intra_op_num_threads = 2
        options.inter_op_num_threads = 1
        options.add_session_config_entry("session.intra_op.allow_spinning", "0")
        self.session = ort.InferenceSession(
            str(path / "model.onnx"), sess_options=options, providers=["CPUExecutionProvider"]
        )

    def tokenize(self, text: str) -> tuple[int, ...]:
        if not text.strip():
            raise ValueError("Text must contain at least one non-whitespace character")
        ids = tuple(self.tokenizer.encode(text).ids)
        if len(ids) > self.max_tokens:
            raise ValueError("Input exceeds the model limit, split it before encoding")
        return ids

    def encode_many(self, inputs: list[tuple[int, ...]]) -> list[tuple[float, ...]]:
        """Mask padding, mean-pool each row and return independent unit vectors."""
        import numpy as np

        if not inputs or any(not 1 <= len(row) <= self.max_tokens for row in inputs):
            raise ValueError("Expected nonempty token rows within the model limit")
        size = self.tokenizer.get_vocab_size()
        if any(type(token) is not int or not 0 <= token < size for row in inputs for token in row):
            raise ValueError("Invalid token ID for this vocabulary")
        ids = np.zeros((len(inputs), max(map(len, inputs))), dtype=np.int64)
        mask = np.zeros_like(ids)
        for i, row in enumerate(inputs):
            ids[i, : len(row)] = row
            mask[i, : len(row)] = 1
        (hidden,) = self.session.run(
            None, {"input_ids": ids, "attention_mask": mask, "token_type_ids": np.zeros_like(ids)}
        )
        if hidden.shape != (*ids.shape, self.dimensions):
            raise ValueError("Unexpected MiniLM output shape")
        pooled = (hidden * mask[:, :, None].astype(np.float32)).sum(1) / mask.sum(1, keepdims=True)
        norms = np.linalg.norm(pooled, axis=1, keepdims=True)
        if not np.isfinite(norms).all() or (norms == 0).any():
            raise ValueError("Invalid MiniLM embedding")
        return [tuple(vector) for vector in (pooled / norms).tolist()]

    # This MiniLM export is symmetric. Keep the two roles explicit for other encoders.
    encode_documents = encode_many
    encode_queries = encode_many
