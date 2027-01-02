# Keep a RAG index up to date

Documents change after they are indexed. The [index recipe](../examples/recipes/rag_index.py) applies edits
and deletions to a vector store, embeds only text it has not embedded before, and can be killed at any
step and resumed. It is an example to copy, not part of the installed package. Its
[Qdrant store](../examples/recipes/rag_index_qdrant.py) runs offline or against a server.

For a one-time import of an unchanging file, the [durable handoff](durable-embeddings.md) is simpler.

## Run without credentials

From the matching [recipe checkout](installation.md#run-the-repository-recipes):

```bash
uv sync --locked --no-default-groups --extra qdrant --python 3.12
uv run --no-sync python -m examples.recipes.rag_index_qdrant
```

The demo indexes two tenants, edits one document and deletes the other tenant's documents. It embeds seven
paragraphs, then only the two that the edit added or changed. It counts hashed words, which is **not a
semantic embedding**. Add `--url http://127.0.0.1:6333` to use a
[local server](qdrant-retrieval.md#test-against-a-real-server).

## Use it in an application

```python
from examples.recipes.durable_embeddings import Identity
from examples.recipes.rag_index import Indexer, SourceDocument
from examples.recipes.rag_index_qdrant import QdrantStore


async def update(model, client, share, scope, edited_text):
    identity = Identity("voyage", "voyage-4", "2026-01", "none", "document", 1024, "manuals-v1")
    async with Indexer(
        "manifest.sqlite", identity, model, QdrantStore(client, "manuals-v1"), capacity=share
    ) as index:
        await index.resume()  # Finish what an earlier process left undone.
        await index.put([SourceDocument(scope, "help", "handbook", edited_text, title="Handbook")])
        await index.delete(scope, "help", ["old-guide"])
```

`model` has an async `embed(texts) -> list[list[float]]`. Call `QdrantStore.create(dimension)` once per
collection. It adds the keyword indexes and refuses searches without a tenant filter.

| Method | Effect |
| --- | --- |
| `put(documents)` | Adds or replaces these documents |
| `delete(scope, catalog, ids)` | Removes these documents |
| `replace_catalog(scope, catalog, documents)` | Applies a complete listing and removes what it leaves out. If the listing raises, nothing is removed, and the documents listed so far are applied by the next change |
| `resume()` | Finishes earlier changes |
| `reconcile(scope, catalog)` | Compares the store with the manifest and repairs differences |

Authorize each scope and catalog first. Search the same collection with
[`text_retrieval_groups`](qdrant-retrieval.md#match-an-existing-collection) and
`payload_fields=["document_id", "title", "text"]` to cite sources.

## What is paid for

Each paragraph is one chunk, and paragraphs longer than `max_chars` are cut between words. The point ID comes
from the scope, catalog, document ID and chunk text. Inserting a paragraph therefore leaves the other IDs and
any stored citations alone.

| Change | Embedded again | Points written |
| --- | --- | --- |
| None | Nothing | None |
| One edited paragraph | That paragraph | That chunk, and the old one is deleted |
| One inserted paragraph | That paragraph | That chunk and the later ones, whose position changed |
| New title | Nothing | Every chunk of the document |
| Deleted document restored | Its text, unless the scope still uses it elsewhere | Every chunk |

Saved vectors are reused only inside one scope, and one embedding request never mixes scopes. Sharing them
between tenants could reveal through cost or timing that someone else has the same text.

The model, revision, preprocessing, dimension, destination and `max_chars` are bound to the manifest. To change
one, build a new collection with a new manifest, then switch your searches to it.

## Share limits with live searches

Pass a [capacity share](shared-capacity.md) so that imports leave room for searches. The demo gives imports
three of four calls. Only embedding calls use the share. If it has a unit limit, units are UTF-8 bytes.

## Recovery

Every change is saved to a local SQLite manifest before any remote call. The remaining steps then run in this
order: remove deleted documents, embed and save new text, store new chunks, remove replaced chunks.

Each document of a `put` is saved on its own, and the removals of one `delete` or `replace_catalog` are saved
together. If a call is interrupted before all its changes are saved, repeat the call after `resume()`.

| Interrupted | After `resume()` |
| --- | --- |
| Before an embedding reply is saved | That text is embedded again, and **may be paid for twice** |
| After it is saved | No further call for that text |
| After a store write, before it is recorded | The same points are written again |
| Between storing new chunks and removing old ones | The old ones are removed. Until then searches can find both |
| After a delete, before it is recorded | The same delete runs again |

A write that timed out can still reach the server later and bring back an old chunk. Run `reconcile` after
timeouts. It compares point IDs and a hash of the payload, without model calls, and does not detect a changed vector.

Tests kill a child process after each step and compare the result with a fresh index, in the core suite and
against a strict Qdrant 1.21.0 server.

## Limits

- One process owns a manifest. A second one fails with "database is locked". Share the work by giving each
  process its own scopes, manifest and catalogs.
- Changes run one at a time. One text that the model always rejects stops the changes after it, until you fix or
  delete that document. Deletions of whole documents still
  go through, even though the call reports the model's error.
- Updates are not atomic for searches, and versions are not compared. Apply changes to a document in order.
- The manifest holds document text and vectors, so protect it like the source. A finished deletion also clears
  the text from the manifest and its write-ahead log. Backups, vector store snapshots and freed disk blocks
  can still hold it.
- Leaving the context waits for the running change, even if the exit is cancelled. Set timeouts on your clients.
- `reconcile` keeps every point ID of the catalog in memory.
