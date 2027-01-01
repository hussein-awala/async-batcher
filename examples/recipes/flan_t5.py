"""Small CPU generator for the local RAG demo. All inputs and weights are local."""

from __future__ import annotations

import hashlib
from typing import TYPE_CHECKING

if TYPE_CHECKING:
    from pathlib import Path

REVISION = "311454e83bc784267fd7eef5940ee854144abbec"
FILES = {
    "encoder_model_quantized.onnx": "968ce399b8dcdfd4c36833db51e9f78f327f7272ee9e2777fc2b3c8693208e90",
    "decoder_model_quantized.onnx": "7f090cbd1281a9c896a070b424ceb18df45da6e78d16895a14c72387708db216",
    "tokenizer.json": "d7af4599a1914d04aaf44839418757f40ccca4c78033edeba369484978378335",
}


class FlanT5:
    """Greedy decoding for short, independent answers with the pinned FLAN-T5 small export."""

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

        def session(part):
            filename = path / f"{part}_model_quantized.onnx"
            return ort.InferenceSession(
                str(filename), sess_options=options, providers=["CPUExecutionProvider"]
            )

        self.encoder = session("encoder")
        self.decoder = session("decoder")

    def generate(self, question: str, passage: str) -> str:
        """Use only the current caller's question and highest-ranked passage."""
        import numpy as np

        if not question.strip() or not passage.strip():
            raise ValueError("A question and one source passage are required")
        ids = self.tokenizer.encode(f"question: {question} context: {passage}").ids
        if len(ids) > 512:
            raise ValueError("Input exceeds the example's 512-token limit")
        tokens = np.array([ids], dtype=np.int64)
        mask = np.ones_like(tokens)
        (memory,) = self.encoder.run(["last_hidden_state"], {"input_ids": tokens, "attention_mask": mask})
        output = [self.tokenizer.token_to_id("<pad>")]
        for _ in range(32):
            (logits,) = self.decoder.run(
                ["logits"],
                {
                    "input_ids": np.array([output], dtype=np.int64),
                    "encoder_attention_mask": mask,
                    "encoder_hidden_states": memory,
                },
            )
            next_id = int(np.argmax(logits[0, -1]))
            if next_id == self.tokenizer.token_to_id("</s>"):
                return self.tokenizer.decode(output[1:], skip_special_tokens=True).strip()
            output.append(next_id)
        raise RuntimeError("Generation did not finish in 32 tokens")
