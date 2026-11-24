"""MongoDB connection helper and sink persisting Ground-Truth Manifest counts."""

from __future__ import annotations

from datetime import datetime, timezone
import os
import time
from typing import Any

from src.simulator.catalog import ManifestEntry


def connect_mongo_from_env(max_attempts: int = 30) -> tuple[Any, Any]:
    """Connect to MongoDB using environment settings with bounded retry backoff."""
    from pymongo import MongoClient

    host = os.getenv("MONGO_HOST", "mongodb")
    port = int(os.getenv("MONGO_PORT", "27017"))
    user = os.getenv("MONGO_INITDB_ROOT_USERNAME", "root")
    password = os.getenv("MONGO_INITDB_ROOT_PASSWORD", "changeme_mongo")
    db_name = os.getenv("MONGO_DB", "greenhouse_raw")

    delay = 1.0
    for attempt in range(1, max_attempts + 1):
        client = MongoClient(
            host=host,
            port=port,
            username=user,
            password=password,
            authSource="admin",
            serverSelectionTimeoutMS=3000,
        )
        try:
            client.admin.command("ping")
            return client, client[db_name]
        except Exception as exc:
            client.close()
            if attempt >= max_attempts:
                raise
            print(f"Waiting for MongoDB {host}:{port} ({exc})", flush=True)
            time.sleep(delay)
            delay = min(delay * 2.0, 5.0)

    raise RuntimeError(f"Unable to connect to MongoDB {host}:{port}")


def ensure_manifest_indexes(collection: Any) -> None:
    """Create query indexes on dirty_injection_manifest idempotently."""
    collection.create_index([("source", 1), ("window_start", -1)])


class MongoManifestSink:
    """Writes Ground-Truth Manifest entries to MongoDB dirty_injection_manifest collection."""

    def __init__(self, collection: Any, client: Any = None) -> None:
        self._collection = collection
        self._client = client

    @classmethod
    def from_env(cls) -> "MongoManifestSink":
        """Connect using container env variables and ensure manifest indexes."""
        coll_name = os.getenv("MONGO_COLLECTION_MANIFEST", "dirty_injection_manifest")
        client, db = connect_mongo_from_env()
        collection = db[coll_name]
        ensure_manifest_indexes(collection)
        return cls(collection=collection, client=client)

    def write_manifest(self, entries: list[ManifestEntry]) -> None:
        """Persist non-empty Ground-Truth Manifest entries to MongoDB."""
        if not entries:
            return
        written_at = datetime.now(timezone.utc)
        docs = [
            {
                "run_id": entry.run_id,
                "source": entry.source,
                "dirty_type": entry.dirty_type,
                "zone_id": entry.zone_id,
                "injected_count": entry.injected_count,
                "window_start": entry.window_start,
                "window_end": entry.window_end,
                "written_at": written_at,
            }
            for entry in entries
        ]
        self._collection.insert_many(docs)

    def close(self) -> None:
        if self._client is not None:
            self._client.close()
