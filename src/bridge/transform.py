"""Pure passthrough helpers for MQTT -> Kafka -> MongoDB raw ingestion."""

from __future__ import annotations

from datetime import datetime, timezone
import json
from typing import Any


def extract_kafka_key(raw_bytes: bytes) -> tuple[str, bytes]:
    """Extract zone_id as Kafka partition key while leaving raw bytes unmodified."""
    try:
        parsed = json.loads(raw_bytes.decode("utf-8"))
        if isinstance(parsed, dict) and isinstance(parsed.get("zone_id"), str) and parsed["zone_id"]:
            return parsed["zone_id"], raw_bytes
    except (UnicodeDecodeError, json.JSONDecodeError):
        pass
    return "unknown", raw_bytes


def partition_for_zone(zone_id: str, num_partitions: int = 3) -> int:
    """Map zone_id deterministically across Kafka partitions while keeping per-Zone order."""
    if zone_id.startswith("BED-"):
        suffix = zone_id.removeprefix("BED-")
        if suffix.isdigit():
            return (int(suffix) - 1) % num_partitions
    return sum(zone_id.encode("utf-8")) % num_partitions


def build_raw_mongo_document(
    raw_bytes: bytes,
    ingested_at: datetime | None = None,
    source: str = "live",
) -> dict[str, Any]:
    """Build raw MongoDB document preserving all original Telemetry Reading fields verbatim."""
    ingested_ts = (ingested_at or datetime.now(timezone.utc)).astimezone(timezone.utc)
    doc: dict[str, Any] | None = None
    try:
        parsed = json.loads(raw_bytes.decode("utf-8"))
        if isinstance(parsed, dict):
            doc = dict(parsed)
    except (UnicodeDecodeError, json.JSONDecodeError):
        pass

    if doc is None:
        doc = {"raw_text": raw_bytes.decode("utf-8", errors="replace")}

    doc["ingested_at"] = ingested_ts
    doc["source"] = source
    return doc
