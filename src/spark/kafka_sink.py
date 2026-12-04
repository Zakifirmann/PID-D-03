"""Kafka recommendation publisher with startup retry and synchronous future verification (Python 3.8+)."""

from __future__ import annotations

import json
from typing import Any, Optional, Sequence, Tuple

from src.spark.db import _retry_until_ready
from src.spark.dosing_rules import DosingRecommendation
from src.spark.processor import AlertEvent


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


def _publish_messages(
    producer: Any,
    topic: str,
    messages: Sequence[Tuple[bytes, bytes]],
    timeout_seconds: float = 5.0,
) -> int:
    if not messages:
        return 0
    futures = [
        producer.send(topic, key=key, value=payload)
        for key, payload in messages
    ]
    producer.flush(timeout=timeout_seconds)
    for future in futures:
        future.get(timeout=timeout_seconds)
    return len(messages)


def publish_recommendations(
    producer: Any,
    topic: str,
    recommendations: Sequence[DosingRecommendation],
    timeout_seconds: float = 5.0,
) -> None:
    """Publish Dosing Recommendation messages keyed by Zone and await all broker futures."""
    messages = [
        (rec.zone_id.encode("utf-8"), json.dumps(rec.to_dict()).encode("utf-8"))
        for rec in recommendations
    ]
    _publish_messages(producer, topic, messages, timeout_seconds=timeout_seconds)


def publish_alerts(
    producer: Any,
    topic: str,
    alerts: Sequence[AlertEvent],
    severity_filter: Optional[str] = "high",
    timeout_seconds: float = 5.0,
) -> int:
    """Publish Alert events keyed by Zone to Kafka and await all broker futures."""
    messages = [
        (alert.zone_id.encode("utf-8"), json.dumps(alert.to_dict()).encode("utf-8"))
        for alert in alerts
        if severity_filter is None or alert.severity == severity_filter
    ]
    return _publish_messages(producer, topic, messages, timeout_seconds=timeout_seconds)
