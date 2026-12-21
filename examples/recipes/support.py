from __future__ import annotations

import asyncio
import json
import sys
from collections import Counter
from dataclasses import asdict, dataclass, field
from pathlib import Path
from typing import TYPE_CHECKING

if TYPE_CHECKING:
    from collections.abc import AsyncIterator

    from async_batcher import AsyncBatcher, BatchEvent


@dataclass(frozen=True)
class Document:
    id: str
    text: str


class JSONLRecordError(ValueError):
    """A payload-free failure at the beginning of a record (zero-based byte offset)."""

    def __init__(self, path: Path, offset: int, reason: str):
        self.path, self.offset, self.reason = path, offset, reason
        super().__init__(f"{path}: byte {offset}: {reason}")


@dataclass
class BatchMeasurements:
    # Sizes are bounded by the count/pending limits; no per-item data is retained.
    sizes: Counter = field(default_factory=Counter)

    def observe(self, event: BatchEvent) -> None:
        self.sizes[event.size] += 1

    def report(self, batcher: AsyncBatcher) -> dict:
        return {
            "stats": asdict(batcher.stats()),
            "batch_size_histogram": dict(sorted(self.sizes.items())),
        }


def _aliases(left: Path, right: Path) -> bool:
    return left == right or (left.exists() and right.exists() and left.samefile(right))


def check_sqlite_output(source: Path | str, database: Path | str, *additional: Path | str) -> None:
    # SQLite can replace or delete these files even on the first connection.
    source = Path(source).resolve()
    reserved = []
    for output in (database, *additional):
        path = Path(output).resolve()
        files = [Path(f"{path}{suffix}").resolve() for suffix in ("", "-wal", "-shm", "-journal")]
        for file in files:
            if _aliases(source, file):
                raise ValueError("The SQLite output must be separate from the JSONL input")
            if any(_aliases(file, other) for other in reserved):
                raise ValueError("SQLite outputs and their journal files must be separate")
        reserved.extend(files)


def valid_document_id(value: object) -> bool:
    # SQLite length() stops at the first NUL, even in a nonempty string.
    return isinstance(value, str) and bool(value) and "\x00" not in value


def document_cost(document: Document, *, include_id: bool = True) -> int:
    # Validate direct streams before admission, even when only text counts toward the budget.
    if not valid_document_id(document.id) or not isinstance(document.text, str):
        raise ValueError("Document needs a nonempty string id without NUL and string text")
    id_size = len(document.id.encode("utf-8"))
    return len(document.text.encode("utf-8")) + (id_size if include_id else 0)


def unique_json_fields(pairs):
    # The default JSON decoder silently keeps only the last value for each key.
    fields = dict(pairs)
    if len(fields) != len(pairs):
        raise ValueError("Duplicate JSON field")
    return fields


def decode_jsonl(line: bytes):
    value = json.loads(line.decode("utf-8"), object_pairs_hook=unique_json_fields)
    # JSON escapes can produce lone surrogates even from entirely ASCII input.
    # Catch them before the document reaches SQLite or a model client.
    if isinstance(value, dict):
        for key in ("id", "text"):
            if isinstance(value.get(key), str):
                value[key].encode("utf-8")
    return value


def check_reader_limits(chunk_size: int, max_line_bytes: int) -> None:
    for name, value in (("chunk_size", chunk_size), ("max_line_bytes", max_line_bytes)):
        if isinstance(value, bool) or not isinstance(value, int) or value < 1:
            raise ValueError(f"{name} must be a positive integer")
    # readline needs one extra byte to distinguish oversized lines.
    if max_line_bytes >= sys.maxsize:
        raise ValueError("max_line_bytes must be smaller than sys.maxsize")


def _read_chunk(path: Path, offset: int, chunk_size: int, max_line_bytes: int):
    documents = []
    # Open, read and close on the same worker. Cancellation cannot close a handle
    # while a background read is still using it.
    with path.open("rb") as stream:
        stream.seek(offset)
        for _ in range(chunk_size):
            start = stream.tell()
            line = stream.readline(max_line_bytes + 1)
            if not line:
                break
            if len(line) > max_line_bytes:
                raise JSONLRecordError(path, start, f"JSONL record exceeds {max_line_bytes} bytes")
            try:
                value = decode_jsonl(line)
            except (ValueError, RecursionError):
                # Decoder exceptions may retain or display source contents. Do not
                # expose them through the normal exception traceback chain.
                raise JSONLRecordError(path, start, "Invalid UTF-8 JSON record") from None
            if not isinstance(value, dict) or set(value) != {"id", "text"}:
                raise JSONLRecordError(path, start, "Each JSONL record must contain exactly id and text")
            if not isinstance(value["id"], str) or not isinstance(value["text"], str):
                raise JSONLRecordError(path, start, "JSONL id and text must be strings")
            if not valid_document_id(value["id"]):
                raise JSONLRecordError(path, start, "JSONL id must be nonempty and contain no NUL")
            documents.append(Document(**value))
        return documents, stream.tell()


async def read_jsonl(
    path: Path, *, chunk_size: int = 32, max_line_bytes: int = 65536
) -> AsyncIterator[Document]:
    """Read bounded chunks from a local file that is not modified during import."""
    check_reader_limits(chunk_size, max_line_bytes)
    offset = 0
    while True:
        documents, offset = await asyncio.to_thread(_read_chunk, path, offset, chunk_size, max_line_bytes)
        if not documents:
            return
        for document in documents:
            yield document


async def demo_documents(count: int) -> AsyncIterator[Document]:
    for index in range(count):
        yield Document(str(index), f"Demonstration document {index}")
