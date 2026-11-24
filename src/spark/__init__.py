"""Spark Structured Streaming pure-Python processing and runtime package."""

from src.spark.dosing_rules import (
    CooldownStore,
    DosingRecommendation,
    InMemoryCooldownStore,
    evaluate_dosing_recommendations,
)
from src.spark.processor import (
    PHYSICAL_BOUNDS,
    AlertEvent,
    CleanedReading,
    CropThresholds,
    OutOfRangeMinute,
    RollingWindowStore,
    ZoneWindowAggregate,
    compute_out_of_range_minutes,
    compute_window_aggregates,
    evaluate_alerts,
    parse_timestamp_to_utc,
    sanitize_reading_inflight,
)

__all__ = [
    "PHYSICAL_BOUNDS",
    "AlertEvent",
    "CleanedReading",
    "CooldownStore",
    "CropThresholds",
    "DosingRecommendation",
    "InMemoryCooldownStore",
    "OutOfRangeMinute",
    "RollingWindowStore",
    "ZoneWindowAggregate",
    "compute_out_of_range_minutes",
    "compute_window_aggregates",
    "evaluate_alerts",
    "evaluate_dosing_recommendations",
    "parse_timestamp_to_utc",
    "sanitize_reading_inflight",
]
