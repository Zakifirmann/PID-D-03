"""Kafka-to-MongoDB raw storage consumer preserving all Telemetry Readings verbatim."""

from __future__ import annotations

from datetime import datetime, timezone
import os
import signal
import time
from typing import Any
from kafka import KafkaConsumer
from pymongo import MongoClient

from src.bridge.transform import build_raw_mongo_document


def ensure_mongo_indexes(
    db: Any,
    readings_collection: str,
    manifest_collection: str,
) -> None:
    """Create required query indexes on raw MongoDB collections idempotently."""
    readings = db[readings_collection]
    readings.create_index([("zone_id", 1), ("ingested_at", -1)])
    readings.create_index([("source", 1), ("ingested_at", -1)])

    manifest = db[manifest_collection]
    manifest.create_index([("source", 1), ("window_start", -1)])


def _connect_mongo_with_retry() -> tuple[MongoClient, Any]:
    host = os.getenv("MONGO_HOST", "mongodb")
    port = int(os.getenv("MONGO_PORT", "27017"))
    user = os.getenv("MONGO_INITDB_ROOT_USERNAME", "root")
    password = os.getenv("MONGO_INITDB_ROOT_PASSWORD", "changeme_mongo")
    db_name = os.getenv("MONGO_DB", "greenhouse_raw")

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
            return client, client[db_name]
        except Exception as exc:
            client.close()
            print(f"Waiting for MongoDB {host}:{port} ({exc})", flush=True)
            time.sleep(delay)
            delay = min(delay * 2.0, 5.0)


def _connect_consumer_with_retry(bootstrap_servers: str, topic: str, group_id: str) -> KafkaConsumer:
    delay = 1.0
    while True:
        try:
            return KafkaConsumer(
                topic,
                bootstrap_servers=bootstrap_servers,
                group_id=group_id,
                auto_offset_reset="earliest",
                enable_auto_commit=True,
            )
        except Exception as exc:
            print(f"Waiting for Kafka consumer {bootstrap_servers} ({exc})", flush=True)
            time.sleep(delay)
            delay = min(delay * 2.0, 5.0)


def run_consumer() -> None:
    """Consume raw Telemetry Readings from Kafka and insert them unmodified into MongoDB."""
    bootstrap = os.getenv("KAFKA_BOOTSTRAP_SERVERS", "kafka:29092")
    topic_raw = os.getenv("KAFKA_TOPIC_RAW", "greenhouse.telemetry.raw")
    readings_coll_name = os.getenv("MONGO_COLLECTION_READINGS", "sensor_readings")
    manifest_coll_name = os.getenv("MONGO_COLLECTION_MANIFEST", "dirty_injection_manifest")
    batch_size = int(os.getenv("MONGO_BATCH_SIZE", "25"))

    mongo_client, db = _connect_mongo_with_retry()
    ensure_mongo_indexes(db, readings_coll_name, manifest_coll_name)
    readings_coll = db[readings_coll_name]

    consumer = _connect_consumer_with_retry(bootstrap, topic_raw, "greenhouse-raw-mongo-consumer")

    running = True

    def _stop_handler(_signum: int, _frame: object) -> None:
        nonlocal running
        running = False

    signal.signal(signal.SIGTERM, _stop_handler)
    signal.signal(signal.SIGINT, _stop_handler)

    pending: list[dict[str, Any]] = []
    last_flush = time.monotonic()

    print(f"Mongo consumer started: topic={topic_raw} -> {db.name}.{readings_coll_name}", flush=True)

    try:
        while running:
            records_by_tp = consumer.poll(timeout_ms=500, max_records=batch_size)
            now_utc = datetime.now(timezone.utc)
            for tp_messages in records_by_tp.values():
                for msg in tp_messages:
                    pending.append(build_raw_mongo_document(msg.value, ingested_at=now_utc, source="live"))

            if pending and (len(pending) >= batch_size or (time.monotonic() - last_flush) >= 1.0):
                readings_coll.insert_many(pending)
                pending.clear()
                last_flush = time.monotonic()
    finally:
        if pending:
            readings_coll.insert_many(pending)
        consumer.close()
        mongo_client.close()


if __name__ == "__main__":
    run_consumer()
