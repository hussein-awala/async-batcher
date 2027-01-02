from __future__ import annotations

import importlib
import sys

# Fail explicitly when a selected extra or Keras backend is absent. Otherwise
# importorskip could make an incorrectly provisioned adapter job appear green.
MODULES = {
    "kafka": ("aiokafka",),
    "aws": ("aioboto3",),
    "sqlalchemy": ("sqlalchemy", "aiosqlite"),
    "scylla": ("cassandra.cluster",),
    "mongodb": ("pymongo",),
    "keras": ("jax", "keras"),
    "sklearn": ("sklearn",),
    "pinecone": ("pinecone",),
    "openai": ("openai", "httpx2"),
    "embeddings": ("httpx2",),
    "langchain": ("httpx2", "langchain_core", "numpy"),
    "qdrant": ("qdrant_client",),
    "opentelemetry": ("opentelemetry.sdk.metrics", "opentelemetry.exporter.prometheus"),
}

if __name__ == "__main__":
    for name in MODULES[sys.argv[1]]:
        module = importlib.import_module(name)
        print(f"Imported {name}: {getattr(module, '__version__', 'available')}")
