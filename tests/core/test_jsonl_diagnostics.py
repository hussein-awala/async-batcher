from __future__ import annotations

import sys
import traceback

import pytest
from examples.recipes.rejected_import import read_rows
from examples.recipes.resumable_sqlite import CheckpointWriter, Source, read_chunk
from examples.recipes.support import JSONLRecordError, read_jsonl


@pytest.mark.asyncio
@pytest.mark.parametrize("resumable", [False, True])
@pytest.mark.parametrize(
    "bad",
    [b'{"private":"DO-NOT-LOG"}\n', b'{"text":"DO-NOT-LOG",}\n', b"\xffDO-NOT-LOG\n", b"DO-NOT-LOG" * 12],
)
async def test_invalid_record_reports_filename_and_utf8_byte_start_without_payload(tmp_path, resumable, bad):
    path = tmp_path / "documents.jsonl"
    prefix = '{"id":"one","text":"été 🌎"}\r\n'.encode()
    path.write_bytes(prefix + bad)
    with pytest.raises(JSONLRecordError) as caught:
        if resumable:
            read_chunk(Source.inspect(path), 0, max_line_bytes=64)
        else:
            await anext(read_jsonl(path, max_line_bytes=64))
    error = caught.value
    assert error.path == path
    assert error.offset == len(prefix)
    assert str(path) in str(error)
    assert f"byte {len(prefix)}" in str(error)
    rendered = "".join(traceback.format_exception(error))
    assert "DO-NOT-LOG" not in rendered
    assert "JSONDecodeError" not in rendered
    assert "UnicodeDecodeError" not in rendered


@pytest.mark.asyncio
async def test_diagnostics_keep_absolute_byte_offsets_across_chunks_and_no_final_newline(tmp_path):
    path = tmp_path / "rows.jsonl"
    prefix = b'{"id":"one","text":"ok"}\n'
    path.write_bytes(prefix + b'{"id":1,"text":"secret"}')
    source = read_jsonl(path, chunk_size=1)
    assert (await anext(source)).id == "one"
    with pytest.raises(JSONLRecordError, match="must be strings") as caught:
        await anext(source)
    assert caught.value.offset == len(prefix)


@pytest.mark.asyncio
@pytest.mark.parametrize("resumable", [False, True])
@pytest.mark.parametrize(
    "bad",
    [
        b'{"id":"\\udc00","text":"DO-NOT-LOG"}',
        b'{"id":"a","text":"DO-NOT-LOG\\ud800"}',
        b'{"id":"","text":"DO-NOT-LOG"}',
        b'{"id":"a","\\u0069d":"b","text":"DO-NOT-LOG"}',
        b'{"id":"a","text":"DO-NOT-LOG","text":"b"}',
        b'{"id":"\\u0000bad","text":"DO-NOT-LOG"}',
        b"[" * 2000 + b'"DO-NOT-LOG"',
    ],
)
async def test_invalid_document_fails_at_its_byte_offset_before_storage(tmp_path, resumable, bad):
    path = tmp_path / "documents.jsonl"
    prefix = '{"id":"one","text":"été 🌎"}\r\n'.encode()
    path.write_bytes(prefix + bad)
    with pytest.raises(JSONLRecordError) as caught:
        if resumable:
            read_chunk(Source.inspect(path), 0)
        else:
            await anext(read_jsonl(path))
    assert caught.value.offset == len(prefix)
    assert caught.value.path == path
    rendered = "".join(traceback.format_exception(caught.value))
    assert "DO-NOT-LOG" not in rendered
    assert "UnicodeEncodeError" not in rendered
    assert "RecursionError" not in rendered


@pytest.mark.parametrize(
    "recipe, options",
    [
        ("sqlite_stream", ["--database", "alias.sqlite"]),
        ("embedding_vectors", ["--database", "alias.sqlite"]),
        ("resumable_sqlite", ["--database", "alias.sqlite", "--job-id", "job"]),
        ("rejected_import", ["--database", "alias.sqlite", "--run-id", "run"]),
        ("durable_embeddings", ["--spool", "alias.sqlite", "--sink", "sink.sqlite", "--job-id", "job"]),
        ("durable_embeddings", ["--spool", "spool.sqlite", "--sink", "alias.sqlite", "--job-id", "job"]),
    ],
)
def test_sqlite_outputs_cannot_overwrite_the_jsonl_input(tmp_path, monkeypatch, recipe, options):
    from importlib import import_module

    monkeypatch.chdir(tmp_path)
    source = tmp_path / "input.jsonl"
    source.touch()
    (tmp_path / "alias.sqlite").hardlink_to(source)
    monkeypatch.setattr("sys.argv", [recipe, "--input", "input.jsonl", *options])
    with pytest.raises(ValueError, match="JSONL input"):
        import_module(f"examples.recipes.{recipe}").main()
    assert source.read_bytes() == b""
    assert not (tmp_path / "sink.sqlite").exists()


@pytest.mark.parametrize("suffix", ["-wal", "-shm", "-journal"])
@pytest.mark.parametrize("linked", [False, True])
def test_sqlite_sidecars_cannot_replace_input(tmp_path, suffix, linked):
    database = tmp_path / "import.sqlite"
    sidecar = tmp_path / f"import.sqlite{suffix}"
    source = tmp_path / "input.jsonl" if linked else sidecar
    content = b'{"id":"a","text":"keep"}\n'
    source.write_bytes(content)
    if linked:
        sidecar.hardlink_to(source)

    writer = CheckpointWriter(database, "job", Source.inspect(source))
    with pytest.raises(ValueError, match="JSONL input"):
        writer.initialize()
    assert not database.exists()
    assert sidecar.read_bytes() == source.read_bytes() == content


def test_distinct_string_database_path_is_accepted(tmp_path):
    source = tmp_path / "input.jsonl"
    source.touch()
    writer = CheckpointWriter(str(tmp_path / "db"), "job", Source.inspect(source))
    assert writer.initialize() == (0, 0)


@pytest.mark.parametrize(
    "spool,sink",
    [("db", "db-wal"), ("db-journal", "db"), ("db", "db")],
)
def test_durable_outputs_must_be_separate_before_opening_either_database(tmp_path, monkeypatch, spool, sink):
    from examples.recipes.durable_embeddings import main

    monkeypatch.chdir(tmp_path)
    source = tmp_path / "input.jsonl"
    source.touch()
    monkeypatch.setattr(
        sys, "argv", ["demo", "--input", source.name, "--spool", spool, "--sink", sink, "--job-id", "job"]
    )
    with pytest.raises(ValueError, match="SQLite outputs"):
        main()
    assert list(tmp_path.iterdir()) == [source]


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "name,value",
    [
        ("chunk_size", True),
        ("chunk_size", 1.5),
        ("chunk_size", 0),
        ("max_line_bytes", True),
        ("max_line_bytes", 1.5),
        ("max_line_bytes", 0),
        ("max_line_bytes", sys.maxsize),
    ],
)
async def test_invalid_reader_limits_fail_before_opening_the_input(tmp_path, name, value):
    path = tmp_path / "input.jsonl"
    path.write_bytes(b'{"id":"a","text":"valid"}\n')
    source = Source.inspect(path)
    path.unlink()
    options = {name: value}
    with pytest.raises(ValueError, match=name):
        await anext(read_jsonl(path, **options))
    for reader in (read_chunk, read_rows):
        with pytest.raises(ValueError, match=name):
            reader(source, 0, **options)
