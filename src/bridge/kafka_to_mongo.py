"""Kafka-to-MongoDB raw storage consumer preserving all Telemetry Readings verbatim."""

from __future__ import annotations

from datetime import datetime, timezone
import os
import signal
import time
from typing import Any
from kafka import KafkaConsumer
from pymongo import MongoClient

from src.bridge.retry import retry_with_backoff
from src.bridge.transform import build_raw_mongo_document


def ensure_mongo_indexes(db: Any, readings_collection: str) -> None:
    """Create required query indexes on raw sensor_readings collection idempotently."""
    readings = db[readings_collection]
    readings.create_index([("zone_id", 1), ("ingested_at", -1)])
    readings.create_index([("source", 1), ("ingested_at", -1)])


def _connect_mongo() -> tuple[MongoClient, Any]:
    host = os.getenv("MONGO_HOST", "mongodb")
    port = int(os.getenv("MONGO_PORT", "27017"))
    user = os.getenv("MONGO_INITDB_ROOT_USERNAME", "root")
    password = os.getenv("MONGO_INITDB_ROOT_PASSWORD", "changeme_mongo")
    db_name = os.getenv("MONGO_DB", "greenhouse_raw")

    def _connect() -> tuple[MongoClient, Any]:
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
        except Exception:
            client.close()
            raise

    return retry_with_backoff(f"MongoDB {host}:{port}", _connect)


def _flush_pending(readings_coll: Any, consumer: Any, pending: list[dict[str, Any]]) -> None:
    """Insert pending raw readings into MongoDB and commit Kafka offsets."""
    if not pending:
        return
    readings_coll.insert_many(pending)
    consumer.commit()
    pending.clear()


def run_consumer() -> None:
    """Consume raw Telemetry Readings from Kafka and insert them unmodified into MongoDB."""
    bootstrap = os.getenv("KAFKA_BOOTSTRAP_SERVERS", "kafka:29092")
    topic_raw = os.getenv("KAFKA_TOPIC_RAW", "greenhouse.telemetry.raw")
    readings_coll_name = os.getenv("MONGO_COLLECTION_READINGS", "sensor_readings")
    batch_size = int(os.getenv("MONGO_BATCH_SIZE", "25"))

    mongo_client, db = _connect_mongo()
    ensure_mongo_indexes(db, readings_coll_name)
    readings_coll = db[readings_coll_name]

    consumer = retry_with_backoff(
        f"Kafka consumer {bootstrap}",
        lambda: KafkaConsumer(
            topic_raw,
            bootstrap_servers=bootstrap,
            group_id="greenhouse-raw-mongo-consumer",
            auto_offset_reset="earliest",
            enable_auto_commit=False,
        ),
    )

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
            batches_by_tp = consumer.poll(timeout_ms=500, max_records=batch_size)
            now_utc = datetime.now(timezone.utc)
            for tp_messages in batches_by_tp.values():
                for msg in tp_messages:
                    pending.append(build_raw_mongo_document(msg.value, ingested_at=now_utc, source="live"))

            if pending and (len(pending) >= batch_size or (time.monotonic() - last_flush) >= 1.0):
                _flush_pending(readings_coll, consumer, pending)
                last_flush = time.monotonic()
    finally:
        if pending:
            try:
                _flush_pending(readings_coll, consumer, pending)
            except Exception as exc:
                print(f"Final flush failed during shutdown: {exc}", flush=True)
        try:
            consumer.close()
        except Exception:
            pass
        try:
            mongo_client.close()
        except Exception:
            pass


if __name__ == "__main__":
    run_consumer()
