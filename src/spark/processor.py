"""Pure-Python stream normalization, sanitization, alerts, and windowed metrics (Python 3.8+ compatible)."""

from __future__ import annotations

from dataclasses import dataclass
from datetime import datetime, timedelta, timezone
from typing import Any, Dict, Iterable, List, Optional, Sequence, Tuple


PHYSICAL_BOUNDS: Dict[str, Tuple[float, float]] = {
    "ph": (0.0, 14.0),
    "ec_ms_cm": (0.0, 10.0),
    "water_temp_c": (0.0, 50.0),
    "air_temp_c": (0.0, 60.0),
    "humidity_pct": (0.0, 100.0),
    "light_lux": (0.0, 150000.0),
}

PUMP_DOSE_BOUNDS: Tuple[float, float] = (0.0, 10000.0)

_ALERT_THRESHOLD_FIELDS: Dict[str, Tuple[str, str]] = {
    "ph": ("ph_min", "ph_max"),
    "ec_ms_cm": ("ec_min", "ec_max"),
    "water_temp_c": ("water_temp_min", "water_temp_max"),
    "air_temp_c": ("air_temp_min", "air_temp_max"),
    "humidity_pct": ("humidity_min", "humidity_max"),
}

_SEVERITY_RANK: Dict[str, int] = {
    "medium": 1,
    "high": 2,
}


def normalize_utc(ts: datetime) -> datetime:
    """Interpret naive datetimes as UTC and convert aware datetimes to UTC."""
    if ts.tzinfo is None:
        return ts.replace(tzinfo=timezone.utc)
    return ts.astimezone(timezone.utc)


def _alert_deviation(observed: float, low: float, high: float) -> float:
    if observed < low:
        return low - observed
    if observed > high:
        return observed - high
    return 0.0


@dataclass(frozen=True)
class AlertEvent:
    """Real-time threshold breach Alert against a Zone's Crop bounds."""

    alert_id: str
    zone_id: str
    device_id: str
    crop_code: str
    metric_name: str
    observed_value: float
    threshold_min: float
    threshold_max: float
    severity: str
    triggered_at: datetime

    def to_dict(self) -> Dict[str, Any]:
        """Serialize all Alert fields into JSON-compatible primitives."""
        return {
            "alert_id": self.alert_id,
            "zone_id": self.zone_id,
            "device_id": self.device_id,
            "crop_code": self.crop_code,
            "metric_name": self.metric_name,
            "observed_value": self.observed_value,
            "threshold_min": self.threshold_min,
            "threshold_max": self.threshold_max,
            "severity": self.severity,
            "triggered_at": normalize_utc(self.triggered_at).isoformat(),
        }


@dataclass(frozen=True)
class ZoneWindowAggregate:
    """Windowed 5-minute or 30-minute Zone telemetry aggregate."""

    zone_id: str
    window_size_min: int
    window_start: datetime
    window_end: datetime
    avg_ph: Optional[float]
    avg_ec: Optional[float]
    avg_water_temp: Optional[float]
    avg_air_temp: Optional[float]
    avg_humidity: Optional[float]
    avg_light_lux: Optional[float]
    sample_count: int


@dataclass(frozen=True)
class OutOfRangeMinute:
    """Minute-level pH/EC threshold status for Out-of-Range Duration KPI."""

    zone_id: str
    bucket_minute: datetime
    ph_out_of_range: bool
    ec_out_of_range: bool


@dataclass(frozen=True)
class CropThresholds:
    """Optimal nutrient and climate thresholds for a Zone's Crop loaded from MySQL."""

    zone_id: str
    crop_code: str
    ph_min: float
    ph_max: float
    ec_min: float
    ec_max: float
    water_temp_min: float
    water_temp_max: float
    air_temp_min: float
    air_temp_max: float
    humidity_min: float
    humidity_max: float


@dataclass(frozen=True)
class CleanedReading:
    """Normalized Telemetry Reading ready for real-time aggregation and Alert evaluation."""

    device_id: str
    device_type: str
    zone_id: str
    event_time_utc: datetime
    metrics: Dict[str, Any]
    was_inconsistent_ts: bool


def parse_timestamp_to_utc(raw_ts: Any) -> Tuple[Optional[datetime], bool]:
    """Normalize epoch seconds/ms, ISO UTC Z, or offset strings into UTC datetime.

    Returns (utc_datetime, was_inconsistent_ts).
    """
    if raw_ts is None or isinstance(raw_ts, bool):
        return None, True

    if isinstance(raw_ts, (int, float)):
        try:
            seconds = float(raw_ts) / 1000.0 if abs(float(raw_ts)) >= 1e11 else float(raw_ts)
            return datetime.fromtimestamp(seconds, tz=timezone.utc), True
        except (OSError, OverflowError, ValueError):
            return None, True

    if isinstance(raw_ts, str):
        text = raw_ts.strip()
        if not text:
            return None, True
        if text.isdigit():
            return parse_timestamp_to_utc(int(text))
        is_canonical_utc = text.endswith("Z")
        iso_candidate = text[:-1] + "+00:00" if is_canonical_utc else text
        try:
            parsed = datetime.fromisoformat(iso_candidate)
        except ValueError:
            return None, True
        if parsed.tzinfo is None:
            parsed = parsed.replace(tzinfo=timezone.utc)
            return parsed, True
        return parsed.astimezone(timezone.utc), (not is_canonical_utc)

    return None, True


def sanitize_reading_inflight(raw_reading: Dict[str, Any]) -> Optional[CleanedReading]:
    """Validate timestamp and filter out-of-range or null metrics without mutating raw input."""
    if not isinstance(raw_reading, dict):
        return None

    device_id = raw_reading.get("device_id")
    device_type = raw_reading.get("device_type")
    zone_id = raw_reading.get("zone_id")
    raw_data = raw_reading.get("data")
    if not (isinstance(device_id, str) and isinstance(device_type, str) and isinstance(zone_id, str)):
        return None
    if not isinstance(raw_data, dict):
        return None

    event_time_utc, was_inconsistent = parse_timestamp_to_utc(raw_reading.get("timestamp"))
    if event_time_utc is None:
        return None

    cleaned_metrics: Dict[str, Any] = {}
    if device_type == "pump":
        pump_on = raw_data.get("pump_on")
        dose_ml = raw_data.get("dose_ml")
        if isinstance(pump_on, bool):
            cleaned_metrics["pump_on"] = pump_on
        if (
            isinstance(dose_ml, (int, float))
            and not isinstance(dose_ml, bool)
            and PUMP_DOSE_BOUNDS[0] <= float(dose_ml) <= PUMP_DOSE_BOUNDS[1]
        ):
            cleaned_metrics["dose_ml"] = float(dose_ml)
    else:
        for metric, value in raw_data.items():
            if metric not in PHYSICAL_BOUNDS or value is None or isinstance(value, bool):
                continue
            if not isinstance(value, (int, float)):
                continue
            val = float(value)
            low, high = PHYSICAL_BOUNDS[metric]
            if low <= val <= high:
                cleaned_metrics[metric] = val

    if not cleaned_metrics:
        return None

    return CleanedReading(
        device_id=device_id,
        device_type=device_type,
        zone_id=zone_id,
        event_time_utc=event_time_utc,
        metrics=cleaned_metrics,
        was_inconsistent_ts=was_inconsistent,
    )


def evaluate_alerts(
    readings: Iterable[CleanedReading],
    thresholds_by_zone: Dict[str, CropThresholds],
) -> List[AlertEvent]:
    """Evaluate nutrient and climate readings against dynamic Crop thresholds."""
    alerts_by_id: Dict[str, AlertEvent] = {}

    for reading in readings:
        thresholds = thresholds_by_zone.get(reading.zone_id)
        if thresholds is None or reading.device_type == "pump":
            continue
        bucket_minute = reading.event_time_utc.replace(second=0, microsecond=0)

        for metric, value in reading.metrics.items():
            bounds_attrs = _ALERT_THRESHOLD_FIELDS.get(metric)
            if bounds_attrs is None or not isinstance(value, (int, float)):
                continue
            low = float(getattr(thresholds, bounds_attrs[0]))
            high = float(getattr(thresholds, bounds_attrs[1]))
            val = float(value)
            if low <= val <= high:
                continue

            span = max(high - low, 0.01)
            deviation = (low - val) if val < low else (val - high)
            severity = "high" if deviation > 0.25 * span else "medium"
            alert_id = f"{reading.device_id}:{metric}:{bucket_minute.strftime('%Y%m%d%H%M')}"
            existing = alerts_by_id.get(alert_id)
            if existing is not None:
                existing_rank = _SEVERITY_RANK.get(existing.severity, 0)
                new_rank = _SEVERITY_RANK.get(severity, 0)
                existing_dev = _alert_deviation(
                    existing.observed_value, existing.threshold_min, existing.threshold_max
                )
                if existing_rank > new_rank or (existing_rank == new_rank and existing_dev > deviation):
                    continue
            alerts_by_id[alert_id] = AlertEvent(
                alert_id=alert_id,
                zone_id=reading.zone_id,
                device_id=reading.device_id,
                crop_code=thresholds.crop_code,
                metric_name=metric,
                observed_value=round(val, 3),
                threshold_min=low,
                threshold_max=high,
                severity=severity,
                triggered_at=reading.event_time_utc,
            )

    return sorted(alerts_by_id.values(), key=lambda a: (a.triggered_at, a.alert_id))


def _floor_utc_window(ts_utc: datetime, window_minutes: int) -> datetime:
    floored_min = (ts_utc.minute // window_minutes) * window_minutes
    return ts_utc.replace(minute=floored_min, second=0, microsecond=0)


def _mean_or_none(values: List[float], digits: int) -> Optional[float]:
    if not values:
        return None
    return round(sum(values) / len(values), digits)


def compute_window_aggregates(
    readings: Iterable[CleanedReading],
    window_sizes_min: Sequence[int] = (5, 30),
    active_keys: Optional[Iterable[Tuple[str, int, datetime]]] = None,
) -> List[ZoneWindowAggregate]:
    """Compute aligned windowed averages per Zone for all requested window sizes."""
    allowed_keys = set(active_keys) if active_keys is not None else None
    grouped: Dict[Tuple[str, int, datetime], List[CleanedReading]] = {}

    for reading in readings:
        if reading.device_type == "pump":
            continue
        for win_min in window_sizes_min:
            win_start = _floor_utc_window(reading.event_time_utc, win_min)
            key = (reading.zone_id, win_min, win_start)
            if allowed_keys is not None and key not in allowed_keys:
                continue
            grouped.setdefault(key, []).append(reading)

    results: List[ZoneWindowAggregate] = []
    for (zone_id, win_min, win_start), bucket in sorted(grouped.items()):
        ph_vals = [float(r.metrics["ph"]) for r in bucket if "ph" in r.metrics]
        ec_vals = [float(r.metrics["ec_ms_cm"]) for r in bucket if "ec_ms_cm" in r.metrics]
        water_vals = [float(r.metrics["water_temp_c"]) for r in bucket if "water_temp_c" in r.metrics]
        air_vals = [float(r.metrics["air_temp_c"]) for r in bucket if "air_temp_c" in r.metrics]
        hum_vals = [float(r.metrics["humidity_pct"]) for r in bucket if "humidity_pct" in r.metrics]
        lux_vals = [float(r.metrics["light_lux"]) for r in bucket if "light_lux" in r.metrics]

        results.append(
            ZoneWindowAggregate(
                zone_id=zone_id,
                window_size_min=win_min,
                window_start=win_start,
                window_end=win_start + timedelta(minutes=win_min),
                avg_ph=_mean_or_none(ph_vals, 3),
                avg_ec=_mean_or_none(ec_vals, 3),
                avg_water_temp=_mean_or_none(water_vals, 2),
                avg_air_temp=_mean_or_none(air_vals, 2),
                avg_humidity=_mean_or_none(hum_vals, 2),
                avg_light_lux=_mean_or_none(lux_vals, 2),
                sample_count=len(bucket),
            )
        )
    return results


def compute_out_of_range_minutes(
    readings: Iterable[CleanedReading],
    thresholds_by_zone: Dict[str, CropThresholds],
    active_buckets: Optional[Iterable[Tuple[str, datetime]]] = None,
) -> List[OutOfRangeMinute]:
    """Compute minute-bucket Out-of-Range Duration flags for pH and EC per Zone."""
    allowed_buckets = set(active_buckets) if active_buckets is not None else None
    by_zone_min: Dict[Tuple[str, datetime], List[CleanedReading]] = {}
    for reading in readings:
        if reading.device_type != "nutrient":
            continue
        bucket_min = reading.event_time_utc.replace(second=0, microsecond=0)
        key = (reading.zone_id, bucket_min)
        if allowed_buckets is not None and key not in allowed_buckets:
            continue
        by_zone_min.setdefault(key, []).append(reading)

    results: List[OutOfRangeMinute] = []
    for (zone_id, bucket_min), bucket in sorted(by_zone_min.items()):
        thresholds = thresholds_by_zone.get(zone_id)
        if thresholds is None:
            continue
        mean_ph = _mean_or_none([float(r.metrics["ph"]) for r in bucket if "ph" in r.metrics], 6)
        mean_ec = _mean_or_none([float(r.metrics["ec_ms_cm"]) for r in bucket if "ec_ms_cm" in r.metrics], 6)
        ph_out = mean_ph is not None and (mean_ph < thresholds.ph_min or mean_ph > thresholds.ph_max)
        ec_out = mean_ec is not None and (mean_ec < thresholds.ec_min or mean_ec > thresholds.ec_max)

        results.append(
            OutOfRangeMinute(
                zone_id=zone_id,
                bucket_minute=bucket_min,
                ph_out_of_range=ph_out,
                ec_out_of_range=ec_out,
            )
        )
    return results


def filter_future_skew_readings(
    readings: Iterable[CleanedReading],
    now_utc: datetime,
    max_future_skew_minutes: int = 5,
) -> List[CleanedReading]:
    """Drop readings whose timestamps exceed now_utc + max_future_skew_minutes."""
    max_allowed_ts = normalize_utc(now_utc) + timedelta(minutes=max_future_skew_minutes)
    return [
        reading
        for reading in readings
        if normalize_utc(reading.event_time_utc) <= max_allowed_ts
    ]


class RollingWindowStore:
    """In-memory deduplicating sliding buffer for rolling 5/10/30-minute windows."""

    def __init__(self, retention_minutes: int = 60, max_future_skew_minutes: int = 5) -> None:
        self.retention_minutes = retention_minutes
        self.max_future_skew_minutes = max_future_skew_minutes
        self._items: Dict[Tuple[str, datetime, str], CleanedReading] = {}

    def add_and_prune(
        self,
        new_readings: Iterable[CleanedReading],
        now_utc: Optional[datetime] = None,
    ) -> List[CleanedReading]:
        """Insert cleaned readings, deduplicate, prune expired entries, and return retained list."""
        filtered = (
            filter_future_skew_readings(
                new_readings,
                now_utc=now_utc,
                max_future_skew_minutes=self.max_future_skew_minutes,
            )
            if now_utc is not None
            else new_readings
        )
        for reading in filtered:
            dedup_key = (reading.device_id, reading.event_time_utc, reading.device_type)
            self._items.setdefault(dedup_key, reading)

        if not self._items:
            return []

        max_ts = max(r.event_time_utc for r in self._items.values())
        cutoff = max_ts - timedelta(minutes=self.retention_minutes)
        self._items = {
            k: v for k, v in self._items.items() if v.event_time_utc >= cutoff
        }
        return sorted(self._items.values(), key=lambda r: (r.event_time_utc, r.device_id))
