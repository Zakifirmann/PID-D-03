"""Shared pure-Python Dosing Recommendation evaluator and Cooldown enforcement (Python 3.8+)."""

from __future__ import annotations

from dataclasses import dataclass
from datetime import datetime, timedelta, timezone
from typing import Any, Dict, Iterable, List, Optional, Protocol, Sequence, Tuple

from src.spark.processor import CleanedReading, CropThresholds


@dataclass(frozen=True)
class _DosingRuleSpec:
    """Table-driven rule parameters for pH and EC Dosing Recommendation synthesis."""

    metric_name: str
    min_field: str
    max_field: str
    low_type: str
    high_type: str
    dose_scale_ml: float
    min_dose_ml: float
    max_dose_ml: float


_DOSING_RULES: Tuple[_DosingRuleSpec, ...] = (
    _DosingRuleSpec(
        metric_name="ph",
        min_field="ph_min",
        max_field="ph_max",
        low_type="ph_up",
        high_type="ph_down",
        dose_scale_ml=50.0,
        min_dose_ml=5.0,
        max_dose_ml=250.0,
    ),
    _DosingRuleSpec(
        metric_name="ec_ms_cm",
        min_field="ec_min",
        max_field="ec_max",
        low_type="add_nutrient",
        high_type="add_water",
        dose_scale_ml=250.0,
        min_dose_ml=10.0,
        max_dose_ml=1000.0,
    ),
)


def normalize_utc(ts: datetime) -> datetime:
    """Interpret naive datetimes as UTC and convert aware datetimes to UTC."""
    if ts.tzinfo is None:
        return ts.replace(tzinfo=timezone.utc)
    return ts.astimezone(timezone.utc)


@dataclass(frozen=True)
class DosingRecommendation:
    """Traceable 10-minute rolling Dosing Recommendation targeting a Zone's pump Device."""

    rec_id: str
    zone_id: str
    pump_device_id: str
    recommendation_type: str
    trigger_metric: str
    trigger_avg_value: float
    threshold_min: float
    threshold_max: float
    sample_count: int
    window_start: datetime
    window_end: datetime
    recommended_dose_ml: float
    cooldown_until: datetime
    created_at: datetime

    def to_dict(self) -> Dict[str, Any]:
        """Serialize all 14 traceability columns into JSON-compatible primitives."""
        return {
            "rec_id": self.rec_id,
            "zone_id": self.zone_id,
            "pump_device_id": self.pump_device_id,
            "recommendation_type": self.recommendation_type,
            "trigger_metric": self.trigger_metric,
            "trigger_avg_value": self.trigger_avg_value,
            "threshold_min": self.threshold_min,
            "threshold_max": self.threshold_max,
            "sample_count": self.sample_count,
            "window_start": normalize_utc(self.window_start).isoformat(),
            "window_end": normalize_utc(self.window_end).isoformat(),
            "recommended_dose_ml": self.recommended_dose_ml,
            "cooldown_until": normalize_utc(self.cooldown_until).isoformat(),
            "created_at": normalize_utc(self.created_at).isoformat(),
        }


class CooldownStore(Protocol):
    """Persistence contract for per-(zone_id, recommendation_type) Cooldown windows."""

    def get_cooldown_until(self, zone_id: str, recommendation_type: str) -> Optional[datetime]:
        """Return UTC Cooldown expiry timestamp, or None if no Cooldown is active."""
        ...

    def set_cooldown_until(
        self,
        zone_id: str,
        recommendation_type: str,
        cooldown_until: datetime,
    ) -> None:
        """Persist the UTC Cooldown expiry timestamp for (zone_id, recommendation_type)."""
        ...


class InMemoryCooldownStore:
    """In-memory CooldownStore implementation for deterministic Seam testing."""

    def __init__(self) -> None:
        self._state: Dict[Tuple[str, str], datetime] = {}

    def get_cooldown_until(self, zone_id: str, recommendation_type: str) -> Optional[datetime]:
        """Return stored UTC Cooldown expiry timestamp for (zone_id, recommendation_type)."""
        return self._state.get((zone_id, recommendation_type))

    def set_cooldown_until(
        self,
        zone_id: str,
        recommendation_type: str,
        cooldown_until: datetime,
    ) -> None:
        """Store UTC Cooldown expiry timestamp for (zone_id, recommendation_type)."""
        self._state[(zone_id, recommendation_type)] = normalize_utc(cooldown_until)


def _compute_dose_ml(deviation: float, rule: _DosingRuleSpec) -> float:
    raw_dose = abs(deviation) * rule.dose_scale_ml
    bounded = min(rule.max_dose_ml, max(rule.min_dose_ml, raw_dose))
    return round(bounded, 2)


def _build_rec_id(zone_id: str, recommendation_type: str, window_end: datetime) -> str:
    stamp = normalize_utc(window_end).strftime("%Y%m%dT%H%M%SZ")
    return f"REC-{zone_id}-{recommendation_type}-{stamp}"


def _evaluate_zone_rule(
    zone_id: str,
    zone_readings: Sequence[CleanedReading],
    thresholds: CropThresholds,
    rule: _DosingRuleSpec,
    pump_device_id: str,
    window_start: datetime,
    window_end: datetime,
    cooldown_minutes: int,
    cooldown_store: CooldownStore,
    commit_cooldown: bool = True,
) -> Optional[DosingRecommendation]:
    values = [
        float(reading.metrics[rule.metric_name])
        for reading in zone_readings
        if rule.metric_name in reading.metrics
    ]
    if not values:
        return None

    avg_value = round(sum(values) / len(values), 3)
    threshold_min = float(getattr(thresholds, rule.min_field))
    threshold_max = float(getattr(thresholds, rule.max_field))

    if avg_value < threshold_min:
        rec_type = rule.low_type
        deviation = threshold_min - avg_value
    elif avg_value > threshold_max:
        rec_type = rule.high_type
        deviation = avg_value - threshold_max
    else:
        return None

    active_until = cooldown_store.get_cooldown_until(zone_id, rec_type)
    if active_until is not None and window_end < normalize_utc(active_until):
        return None

    cooldown_until = window_end + timedelta(minutes=cooldown_minutes)
    if commit_cooldown:
        cooldown_store.set_cooldown_until(zone_id, rec_type, cooldown_until)

    return DosingRecommendation(
        rec_id=_build_rec_id(zone_id, rec_type, window_end),
        zone_id=zone_id,
        pump_device_id=pump_device_id,
        recommendation_type=rec_type,
        trigger_metric=rule.metric_name,
        trigger_avg_value=avg_value,
        threshold_min=round(threshold_min, 3),
        threshold_max=round(threshold_max, 3),
        sample_count=len(values),
        window_start=window_start,
        window_end=window_end,
        recommended_dose_ml=_compute_dose_ml(deviation, rule),
        cooldown_until=cooldown_until,
        created_at=window_end,
    )


def commit_recommendation_cooldowns(
    recommendations: Sequence[DosingRecommendation],
    cooldown_store: CooldownStore,
) -> None:
    """Persist Cooldown expiry windows only after downstream sinks succeed."""
    for rec in recommendations:
        cooldown_store.set_cooldown_until(
            rec.zone_id,
            rec.recommendation_type,
            rec.cooldown_until,
        )


def evaluate_dosing_recommendations(
    readings: Iterable[CleanedReading],
    thresholds_by_zone: Dict[str, CropThresholds],
    cooldown_store: CooldownStore,
    now_utc: Optional[datetime] = None,
    window_minutes: int = 10,
    cooldown_minutes: int = 15,
    pump_devices_by_zone: Optional[Dict[str, str]] = None,
    commit_cooldown: bool = True,
) -> List[DosingRecommendation]:
    """Evaluate 10-minute rolling nutrient readings against Crop thresholds with Cooldown."""
    reading_list = [r for r in readings if r.device_type == "nutrient"]
    if not reading_list:
        return []

    window_end = normalize_utc(
        now_utc if now_utc is not None else max(r.event_time_utc for r in reading_list)
    )
    window_start = window_end - timedelta(minutes=window_minutes)
    pumps = pump_devices_by_zone or {}

    by_zone: Dict[str, List[CleanedReading]] = {}
    for reading in reading_list:
        event_ts = normalize_utc(reading.event_time_utc)
        if window_start <= event_ts <= window_end:
            by_zone.setdefault(reading.zone_id, []).append(reading)

    recommendations: List[DosingRecommendation] = []
    for zone_id, zone_readings in sorted(by_zone.items()):
        thresholds = thresholds_by_zone.get(zone_id)
        if thresholds is None:
            continue
        pump_device_id = pumps.get(zone_id, f"{zone_id}-PUMP-1")
        for rule in _DOSING_RULES:
            rec = _evaluate_zone_rule(
                zone_id=zone_id,
                zone_readings=zone_readings,
                thresholds=thresholds,
                rule=rule,
                pump_device_id=pump_device_id,
                window_start=window_start,
                window_end=window_end,
                cooldown_minutes=cooldown_minutes,
                cooldown_store=cooldown_store,
                commit_cooldown=commit_cooldown,
            )
            if rec is not None:
                recommendations.append(rec)

    return recommendations
