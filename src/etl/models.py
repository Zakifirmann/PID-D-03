"""Shared domain dataclasses and constants for Batch ETL and Star Schema loading."""

from __future__ import annotations

from dataclasses import dataclass
from datetime import date, datetime
from typing import Dict, List, Optional, Tuple

from src.spark.dosing_rules import DosingRecommendation, normalize_utc
from src.spark.processor import AlertEvent, CropThresholds

DIRTY_TYPES: Tuple[str, ...] = (
    "inconsistent_timestamp",
    "duplicate_message",
    "out_of_range",
    "null_value",
)

REMEDIATION_STRATEGIES: Dict[str, str] = {
    "inconsistent_timestamp": "normalize_to_utc_iso8601",
    "duplicate_message": "deduplicate_by_device_ts_type_keep_first",
    "out_of_range": "quarantine_from_analytics",
    "null_value": "impute_zone_hour_median_or_quarantine_all_null",
}


def time_key_from_utc(ts_utc: datetime) -> int:
    """Compute YYYYMMDDHH integer surrogate key from a UTC timestamp."""
    ts = normalize_utc(ts_utc)
    return ts.year * 1_000_000 + ts.month * 10_000 + ts.day * 100 + ts.hour


@dataclass(frozen=True)
class MasterCrop:
    """Master Crop threshold entry synchronized from MySQL greenhouse_master."""

    crop_code: str
    crop_name: str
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
class MasterZone:
    """Master Zone entry synchronized from MySQL greenhouse_master."""

    zone_id: str
    zone_name: str
    crop_code: str
    reservoir_capacity_l: float


@dataclass(frozen=True)
class MasterDevice:
    """Master Device entry synchronized from MySQL greenhouse_master."""

    device_id: str
    device_type: str
    zone_id: str
    installed_at: datetime


@dataclass(frozen=True)
class MasterCatalog:
    """Complete MySQL master reference snapshot for dimensions and rule evaluation."""

    crops: Tuple[MasterCrop, ...]
    zones: Tuple[MasterZone, ...]
    devices: Tuple[MasterDevice, ...]

    def thresholds_by_zone(self) -> Dict[str, CropThresholds]:
        """Build Zone -> CropThresholds mapping compatible with shared Spark evaluators."""
        crops_by_code = {c.crop_code: c for c in self.crops}
        result: Dict[str, CropThresholds] = {}
        for zone in self.zones:
            crop = crops_by_code.get(zone.crop_code)
            if crop is None:
                continue
            result[zone.zone_id] = CropThresholds(
                zone_id=zone.zone_id,
                crop_code=crop.crop_code,
                ph_min=crop.ph_min,
                ph_max=crop.ph_max,
                ec_min=crop.ec_min,
                ec_max=crop.ec_max,
                water_temp_min=crop.water_temp_min,
                water_temp_max=crop.water_temp_max,
                air_temp_min=crop.air_temp_min,
                air_temp_max=crop.air_temp_max,
                humidity_min=crop.humidity_min,
                humidity_max=crop.humidity_max,
            )
        return result

    def pump_devices_by_zone(self) -> Dict[str, str]:
        """Return deterministic Zone -> pump device_id mapping."""
        pumps: Dict[str, str] = {}
        for dev in sorted(self.devices, key=lambda d: d.device_id):
            if dev.device_type == "pump":
                pumps.setdefault(dev.zone_id, dev.device_id)
        return pumps

    def zone_to_crop_code(self) -> Dict[str, str]:
        """Return Zone -> crop_code mapping."""
        return {zone.zone_id: zone.crop_code for zone in self.zones}


@dataclass(frozen=True)
class DimensionKeys:
    """Surrogate primary key lookups returned after dimension synchronization."""

    crops: Dict[str, int]
    zones: Dict[str, int]
    devices: Dict[str, int]


@dataclass(frozen=True)
class DimTimeRow:
    """Hourly time dimension row matching dim_time."""

    time_key: int
    full_timestamp_utc: datetime
    date: date
    year: int
    month: int
    day: int
    hour: int
    day_of_week: int
    is_daytime: bool


@dataclass(frozen=True)
class DqAuditRow:
    """Single row in dq_audit_summary reconciling injected vs detected counts."""

    run_id: str
    source: str
    dirty_type: str
    injected_count: int
    detected_count: int
    remediation_strategy: str
    detection_rate_pct: float
    audited_at: datetime


@dataclass(frozen=True)
class HourlyZoneFact:
    """Aggregated hourly Zone metrics matching fact_zone_hourly."""

    zone_id: str
    time_key: int
    avg_ph: Optional[float]
    min_ph: Optional[float]
    max_ph: Optional[float]
    avg_ec: Optional[float]
    avg_water_temp: Optional[float]
    avg_air_temp: Optional[float]
    avg_humidity: Optional[float]
    avg_light_lux: Optional[float]
    total_dose_ml: float
    pump_active_minutes: int
    out_of_range_minutes_ph: int
    out_of_range_minutes_ec: int
    reading_count: int


@dataclass(frozen=True)
class StarSchemaBundle:
    """Transformed dimensions and facts ready for idempotent warehouse upsert."""

    dim_time_rows: List[DimTimeRow]
    hourly_facts: List[HourlyZoneFact]
    alerts: List[AlertEvent]
    recommendations: List[DosingRecommendation]


@dataclass(frozen=True)
class EtlRunSummary:
    """Structured execution outcome across dimensions, facts, and Data Quality Audit."""

    dim_counts: Dict[str, int]
    fact_counts: Dict[str, int]
    dq_audit_rows: List[DqAuditRow]
    cleaned_rows_by_source: Dict[str, int]
    quarantined_rows_by_source: Dict[str, int]
