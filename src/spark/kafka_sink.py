"""Kafka recommendation publisher with startup retry and synchronous future verification (Python 3.8+)."""

from __future__ import annotations

import json
from typing import Any, Sequence

from src.spark.db import _retry_until_ready
from src.spark.dosing_rules import DosingRecommendation


def build_kafka_producer(bootstrap_servers: str) -> Any:
    """Create a KafkaProducer with retry backoff until broker metadata is reachable."""
    from kafka import KafkaProducer

    servers = [s.strip() for s in bootstrap_servers.split(",") if s.strip()]
    return _retry_until_ready(
        f"Kafka producer {','.join(servers)}",
        lambda: KafkaProducer(
            bootstrap_servers=servers,
            acks="all",
            retries=3,
        ),
    )


def publish_recommendations(
    producer: Any,
    topic: str,
    recommendations: Sequence[DosingRecommendation],
    timeout_seconds: float = 5.0,
) -> None:
    """Publish Dosing Recommendation messages keyed by Zone and await all broker futures."""
    if not recommendations:
        return

    futures = [
        producer.send(
            topic,
            key=rec.zone_id.encode("utf-8"),
            value=json.dumps(rec.to_dict()).encode("utf-8"),
        )
        for rec in recommendations
    ]
    producer.flush(timeout=timeout_seconds)
    for future in futures:
        future.get(timeout=timeout_seconds)
