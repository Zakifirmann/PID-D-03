"""MongoDB sink persisting Ground-Truth Manifest counts separately from Telemetry Readings."""

from __future__ import annotations

from datetime import datetime, timezone
import os
import time
from typing import Any

from src.simulator.catalog import ManifestEntry


class MongoManifestSink:
    """Writes Ground-Truth Manifest entries to MongoDB dirty_injection_manifest collection."""

    def __init__(self, collection: Any, client: Any = None) -> None:
        self._collection = collection
        self._client = client

    @classmethod
    def from_env(cls) -> "MongoManifestSink":
        from pymongo import MongoClient

        host = os.getenv("MONGO_HOST", "mongodb")
        port = int(os.getenv("MONGO_PORT", "27017"))
        user = os.getenv("MONGO_INITDB_ROOT_USERNAME", "root")
        password = os.getenv("MONGO_INITDB_ROOT_PASSWORD", "changeme_mongo")
        db_name = os.getenv("MONGO_DB", "greenhouse_raw")
        coll_name = os.getenv("MONGO_COLLECTION_MANIFEST", "dirty_injection_manifest")

        delay = 1.0
        while True:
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
                collection = client[db_name][coll_name]
                collection.create_index([("source", 1), ("window_start", -1)])
                return cls(collection=collection, client=client)
            except Exception as exc:
                client.close()
                print(f"Waiting for MongoDB manifest sink {host}:{port} ({exc})", flush=True)
                time.sleep(delay)
                delay = min(delay * 2.0, 5.0)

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
