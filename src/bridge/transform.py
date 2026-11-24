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


def build_raw_mongo_document(
    raw_bytes: bytes,
    ingested_at: datetime | None = None,
    source: str = "live",
) -> dict[str, Any]:
    """Build raw MongoDB document preserving all original Telemetry Reading fields verbatim."""
    utc_now = (ingested_at or datetime.now(timezone.utc)).astimezone(timezone.utc)
    try:
        parsed = json.loads(raw_bytes.decode("utf-8"))
        if isinstance(parsed, dict):
            doc = dict(parsed)
        else:
            doc = {"raw_text": raw_bytes.decode("utf-8", errors="replace")}
    except (UnicodeDecodeError, json.JSONDecodeError):
        doc = {"raw_text": raw_bytes.decode("utf-8", errors="replace")}

    doc["ingested_at"] = utc_now
    doc["source"] = source
    return doc
